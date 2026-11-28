"""Run the gateway:  python -m gateway --help"""

from __future__ import annotations

import argparse

import uvicorn

from .app import build_default_app


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="HTTP material gateway")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--upstream-host", default="127.0.0.1")
    ap.add_argument("--upstream-port", type=int, default=8081)
    ap.add_argument("--db", default="runtime/gateway/cache.sqlite3")
    ap.add_argument("--blob-dir", default="runtime/gateway/blobs")
    ap.add_argument("--volume-db", default=None,
                    help="SQLite file for volumes/jobs (default: next to --db)")
    ap.add_argument("--volume-dir", default=None,
                    help="product/staging directory (default: next to --db)")
    ap.add_argument("--project-quota", type=int, default=None,
                    help="default retention quota per project in bytes "
                         "(default 1 GiB)")
    args = ap.parse_args(argv)

    app = build_default_app(args.upstream_host, args.upstream_port,
                            args.db, args.blob_dir,
                            volume_db=args.volume_db,
                            volume_dir=args.volume_dir,
                            project_quota=args.project_quota)
    print(f"gateway on http://{args.host}:{args.port} -> "
          f"upstream {args.upstream_host}:{args.upstream_port} "
          f"(db {args.db}, blobs {args.blob_dir})", flush=True)
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
