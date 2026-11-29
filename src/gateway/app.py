"""FastAPI HTTP surface of the material gateway."""

from __future__ import annotations

import os

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.concurrency import run_in_threadpool

from .cache import ByteCache
from .errors import GatewayError, MidStreamAbort
from .service import Service
from .upstream import UpstreamClient
from .volumes import Download, PackageDownload, VolumeStore

CHUNK = 64 * 1024


async def _json_object(request: Request) -> dict:
    try:
        payload = await request.json()
    except Exception:
        raise GatewayError(400, "request body must be JSON")
    if not isinstance(payload, dict):
        raise GatewayError(400, "request body must be a JSON object")
    return payload


def _stream_recall_guarded(lease: Download):
    """Stream a pinned product while enforcing live delivery recall.

    Recall rules are re-evaluated before every body chunk: once registration
    returns successfully, a hit prevents any new body chunk from being handed
    to the HTTP layer, and the generator simply stops with the declared
    Content-Length unmet, so the client observes an incomplete transfer.  This
    check is an in-memory read, so a slow client cannot delay rule activation;
    revoking a rule later cannot restart a response that recall stopped.
    """
    store = lease.store
    project = lease.project
    items = lease.items
    while True:
        if store.transfer_hits_recall(project, items):
            return
        chunk = lease.fh.read(CHUNK)
        if not chunk:
            return
        # Re-check after reading: a rule registered while this chunk was being
        # read still takes effect before the next one is yielded.
        if store.transfer_hits_recall(project, items):
            return
        yield chunk


def _stream_package_item(lease: PackageDownload):
    """Stream one pinned manifest item and mark it delivered only if whole.

    Same live-recall guard as a volume download, but the generator counts the
    bytes it actually handed to the HTTP layer.  ``delivery_completed`` is set
    only when the entire pinned body was yielded and recall did not intervene;
    a client disconnect or a recall hit leaves it false, so the durable
    delivery record stays pending and a retry can still finish it.
    """
    store = lease.store
    project = lease.project
    items = lease.items
    total = lease.product.length
    while True:
        if store.transfer_hits_recall(project, items):
            return
        chunk = lease.fh.read(CHUNK)
        if not chunk:
            if lease.sent == total:
                lease.delivery_completed = True
            return
        if store.transfer_hits_recall(project, items):
            return
        lease.sent += len(chunk)
        yield chunk


class VolumeDownloadResponse(StreamingResponse):
    """Streams a pinned product file and always releases its lease.

    Starlette cancels the body iterator on client disconnect and does not
    guarantee the generator's ``finally`` runs, so the response overrides
    ``__call__`` and releases the lease in a real ``finally``.  The same
    pinned file object is used for the whole response, so a concurrent
    replacement can neither change the chosen version nor unlink its bytes.
    Recall rules are enforced between chunks by the guarded generator.
    """

    def __init__(self, lease: Download, headers: dict[str, str]) -> None:
        self._lease = lease
        super().__init__(_stream_recall_guarded(lease), status_code=200,
                         headers=headers,
                         media_type="application/octet-stream")

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._lease.release()


class PackageItemDownloadResponse(StreamingResponse):
    """Streams one pinned package item and settles its delivery record.

    The delivery outcome is committed on every exit path, including client
    disconnect and recall interruption, so an unfinished transfer is never
    silently recorded as delivered.
    """

    def __init__(self, lease: PackageDownload, headers: dict[str, str]) -> None:
        self._lease = lease
        super().__init__(_stream_package_item(lease), status_code=200,
                         headers=headers,
                         media_type="application/octet-stream")

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            try:
                self._lease.store.finish_package_download(self._lease)
            finally:
                self._lease.release()


def create_app(service: Service, volumes: VolumeStore | None = None) -> FastAPI:
    app = FastAPI(title="HTTP material gateway", version="1.0")
    app.state.service = service

    @app.exception_handler(GatewayError)
    async def _gateway_error(_: Request, exc: GatewayError):
        return JSONResponse(
            status_code=exc.status,
            content={"error": exc.message},
            headers=exc.extra_headers or None,
        )

    @app.get("/healthz")
    async def healthz():
        return {"ok": True}

    @app.api_route("/audio/{rid}", methods=["GET", "HEAD"])
    def audio(rid: str, request: Request):
        h = request.headers
        prepared = service.prepare(
            rid,
            range_header=h.get("range"),
            if_none_match=h.get("if-none-match"),
            if_range=h.get("if-range"),
            head_only=request.method == "HEAD",
        )
        if request.method == "HEAD" or prepared.status in (304,):
            # HEAD pins the version and returns headers without fetching or
            # emitting any body; 304 likewise has no body.
            return Response(status_code=prepared.status,
                            headers=prepared.headers)
        boundary = service.multipart_boundary(prepared)

        def generator():
            try:
                yield from service.stream(rid, prepared, boundary)
            except MidStreamAbort:
                # Deliberately stop now: the declared Content-Length stays
                # unmet, so the caller observes an interrupted transfer.
                return

        return StreamingResponse(
            generator(),
            status_code=prepared.status,
            headers=prepared.headers,
            media_type=prepared.content_type,
        )

    @app.get("/control/cache")
    async def cache_overview(rid: str | None = None):
        metas = []
        if rid is None:
            rows = service.cache._conn.execute(
                "SELECT rid, etag, length, content_type FROM resources"
            ).fetchall()
            metas = [dict(zip(("rid", "etag", "length", "content_type"), r))
                     for r in rows]
        else:
            m = service.cache.get_meta(rid)
            if m is None:
                return JSONResponse({"error": "unknown resource"},
                                    status_code=404)
            metas = [dict(rid=m.rid, etag=m.etag, length=m.length,
                          content_type=m.content_type)]
        out = []
        for m in metas:
            out.append({**m, "coverage": service.cache.coverage(m["etag"])})
        return {"resources": out}

    @app.get("/control/metrics")
    async def metrics():
        return {"buffers": service.budget.metrics()}

    # Test-only fault injection endpoint (documented as such; useful for the
    # automated demo and manual checks).
    @app.post("/control/abort")
    async def arm_abort(payload: dict):
        rid = payload["rid"]
        service.aborts.arm(rid, int(payload.get("after_bytes", 0)))
        return {"armed": {"rid": rid,
                          "after_bytes": int(payload.get("after_bytes", 0))}}

    @app.delete("/control/abort")
    async def clear_abort(rid: str | None = None):
        service.aborts.clear(rid)
        return {"armed": None}

    # ------------------------------------------------------------------ volumes
    # Project-scoped routes keep names and quotas isolated between projects.
    if volumes is not None:
        _register_volume_routes(app, volumes)

    return app


def _register_volume_routes(app: FastAPI, store: VolumeStore) -> None:
    @app.get("/projects/{project}/volumes")
    async def list_volumes(project: str):
        return await run_in_threadpool(store.project_info, project)

    @app.put("/projects/{project}/quota")
    async def set_quota(project: str, request: Request):
        try:
            payload = await request.json()
        except Exception:
            raise GatewayError(400, "request body must be JSON")
        if not isinstance(payload, dict):
            raise GatewayError(400, "request body must be a JSON object")
        return await run_in_threadpool(
            store.set_quota, project, payload.get("quota"))

    @app.get("/projects/{project}/volumes/{name}")
    async def volume_status(project: str, name: str):
        info = await run_in_threadpool(store.volume_info, project, name)
        return info.as_dict()

    @app.post("/projects/{project}/volumes/{name}/productions",
              status_code=202)
    async def submit_production(project: str, name: str, request: Request):
        try:
            payload = await request.json()
        except Exception:
            raise GatewayError(400, "request body must be JSON")
        if not isinstance(payload, dict):
            raise GatewayError(400, "request body must be a JSON object")
        job, created = await run_in_threadpool(
            store.submit, project, name, payload.get("base_version"),
            payload.get("request_key"), payload.get("items"))
        # 202 for a newly accepted job, 200 for the original of a replay.
        return JSONResponse(job.as_dict(), status_code=202 if created else 200)

    @app.get("/projects/{project}/jobs/{job_id}")
    async def job_status(project: str, job_id: str):
        job = await run_in_threadpool(store.get_job, project, job_id)
        return job.as_dict()

    @app.post("/projects/{project}/jobs/{job_id}/cancel")
    async def cancel_job(project: str, job_id: str):
        job = await run_in_threadpool(store.cancel, project, job_id)
        return job.as_dict()

    # --------------------------------------------------------- delivery recall
    @app.post("/projects/{project}/recall-rules", status_code=201)
    async def register_recall(project: str, request: Request):
        try:
            payload = await request.json()
        except Exception:
            raise GatewayError(400, "request body must be JSON")
        rule = await run_in_threadpool(
            store.register_recall, project, payload)
        return JSONResponse(rule.as_dict(), status_code=201)

    @app.get("/projects/{project}/recall-rules")
    async def list_recall_rules(project: str, include_revoked: str = "true"):
        # Query params arrive as strings; accept the usual boolean spellings.
        active_only = str(include_revoked).lower() in ("0", "false", "no")
        rules = await run_in_threadpool(
            store.list_recall_rules, project, not active_only)
        return {"project": project,
                "rules": [rule.as_dict() for rule in rules]}

    @app.delete("/projects/{project}/recall-rules/{rule_id}")
    async def revoke_recall(project: str, rule_id: str):
        rule = await run_in_threadpool(store.revoke_recall, project, rule_id)
        return rule.as_dict()

    @app.api_route("/projects/{project}/volumes/{name}/download",
                   methods=["GET", "HEAD"])
    async def download(project: str, name: str, request: Request):
        lease: Download = await run_in_threadpool(
            store.open_download, project, name)
        product = lease.product
        headers = {
            "ETag": f'"{product.version}"',
            "Content-Length": str(product.length),
            "Accept-Ranges": "none",
            "Content-Type": "application/octet-stream",
            "X-Product-Version": str(product.version),
        }
        if request.method == "HEAD":
            lease.close()
            return Response(status_code=200, headers=headers)
        return VolumeDownloadResponse(lease, headers)

    # ------------------------------------------------------- delivery packages
    @app.post("/projects/{project}/packages/{name}")
    async def create_package(project: str, name: str, request: Request):
        payload = await _json_object(request)
        view, created = await run_in_threadpool(
            store.create_package, project, name, payload.get("request_key"),
            payload.get("volumes", []))
        return JSONResponse(view, status_code=201 if created else 200)

    @app.get("/projects/{project}/packages")
    async def list_packages(project: str):
        return await run_in_threadpool(store.list_packages, project)

    @app.get("/projects/{project}/packages/{name}")
    async def package_status(project: str, name: str,
                             deliverer: str | None = None):
        return await run_in_threadpool(
            store.get_package, project, name, deliverer)

    @app.post("/projects/{project}/packages/{name}/volumes")
    async def add_package_volumes(project: str, name: str, request: Request):
        payload = await _json_object(request)
        return await run_in_threadpool(
            store.add_package_volumes, project, name, payload.get("volumes"))

    @app.delete("/projects/{project}/packages/{name}/volumes/{volume}")
    async def remove_package_volume(project: str, name: str, volume: str):
        return await run_in_threadpool(
            store.remove_package_volume, project, name, volume)

    @app.post("/projects/{project}/packages/{name}/seal")
    async def seal_package(project: str, name: str):
        return await run_in_threadpool(store.seal_package, project, name)

    @app.post("/projects/{project}/packages/{name}/claim", status_code=200)
    async def claim_package(project: str, name: str, request: Request):
        payload = await _json_object(request)
        return await run_in_threadpool(
            store.claim_package, project, name, payload.get("deliverer"))

    @app.get("/projects/{project}/packages/{name}/deliveries")
    async def package_deliveries(project: str, name: str, deliverer: str):
        return await run_in_threadpool(
            store.package_deliveries, project, name, deliverer)

    @app.api_route("/projects/{project}/packages/{name}/items/{volume}",
                   methods=["GET", "HEAD"])
    async def package_item(project: str, name: str, volume: str,
                           request: Request, deliverer: str | None = None):
        deliverer = deliverer or request.headers.get("x-deliverer")
        lease: PackageDownload = await run_in_threadpool(
            store.open_package_item, project, name, volume, deliverer)
        product = lease.product
        headers = {
            "ETag": f'"{product.version}"',
            "Content-Length": str(product.length),
            "Accept-Ranges": "none",
            "Content-Type": "application/octet-stream",
            "X-Product-Version": str(product.version),
            "X-Package-Item": volume,
            "X-Delivery-Id": lease.delivery.id,
            "X-Delivery-State": lease.delivery.state,
        }
        if request.method == "HEAD":
            lease.close()
            return Response(status_code=200, headers=headers)
        return PackageItemDownloadResponse(lease, headers)

    # Test-only hooks: let the demo interrupt production/publication at a
    # deterministic point.  Documented as test-only like /control/abort.
    @app.post("/control/publish-pause")
    async def arm_publish_pause():
        store.publish_pause.arm()
        return {"armed": True}

    @app.get("/control/publish-pause")
    async def publish_pause_state():
        return {"reached": store.publish_pause.entered}

    @app.delete("/control/publish-pause")
    async def disarm_publish_pause():
        store.publish_pause.disarm()
        return {"armed": False}

    @app.post("/control/production-pause")
    async def arm_production_pause(payload: dict):
        store.production_pause.arm(int(payload.get("after_bytes", 0)))
        return {"armed": int(payload.get("after_bytes", 0))}

    @app.get("/control/production-pause")
    async def production_pause_state():
        return {"reached": store.production_pause.entered,
                "persisted": store.production_pause.persisted}

    @app.delete("/control/production-pause")
    async def disarm_production_pause():
        store.production_pause.disarm()
        return {"armed": None}


def build_default_app(upstream_host: str, upstream_port: int,
                      db_path: str, blob_dir: str,
                      volume_db: str | None = None,
                      volume_dir: str | None = None,
                      project_quota: int | None = None) -> FastAPI:
    cache = ByteCache(db_path=db_path, blob_dir=blob_dir)
    upstream = UpstreamClient(upstream_host, upstream_port)
    service = Service(upstream, cache)
    base = os.path.dirname(os.path.abspath(db_path))
    volumes = VolumeStore(
        db_path=volume_db or os.path.join(base, "volumes.sqlite3"),
        data_dir=volume_dir or os.path.join(base, "volumes"),
        upstream=upstream,
        **({} if project_quota is None else {"default_quota": project_quota}))
    return create_app(service, volumes)
