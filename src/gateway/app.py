"""FastAPI HTTP surface of the material gateway."""

from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

from .cache import ByteCache
from .service import GatewayError, MidStreamAbort, Service
from .upstream import UpstreamClient


def create_app(service: Service) -> FastAPI:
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

    return app


def build_default_app(upstream_host: str, upstream_port: int,
                      db_path: str, blob_dir: str) -> FastAPI:
    cache = ByteCache(db_path=db_path, blob_dir=blob_dir)
    upstream = UpstreamClient(upstream_host, upstream_port)
    service = Service(upstream, cache)
    return create_app(service)
