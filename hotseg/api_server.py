"""HTTP directory API process.

Single long-lived process (the PID that must remain unchanged across
old<->new switches).  Routes:

Client contract
---------------
POST /v1/segments                 create segment (idempotent by request_id)
GET  /v1/segments/<no>            fetch segment (unknown -> 404)
POST /v1/segments/<no>/cancel     cancel unsealed segment (idempotent repeat)
GET  /v1/volumes/<id>             volume quota state (unknown volume -> 422)

Operations / cutover
--------------------
GET  /healthz
GET  /admin/state
POST /admin/seed
POST /admin/sync
POST /admin/switch
POST /admin/reconcile
GET  /admin/consistency
GET  /admin/mq/stats?side=old|new
POST /admin/mq/hold
GET  /admin/mq/hold?side=...
POST /admin/mq/release-hold
POST /admin/sealer/control
GET  /admin/sealer/stats?side=...
"""

from __future__ import annotations

import argparse
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, urlparse

from .service import DirectoryService, ServiceError
from .util import get_logger

log = get_logger("api")


class HotsegHTTPServer(ThreadingHTTPServer):
    # Default socketserver backlog is 5; the acceptance burst opens dozens of
    # simultaneous connections while the load generator is active.  A small
    # backlog makes the kernel drop/retransmit SYNs (~1 s RTO) which would
    # blow the 300 ms latency budget for the unlucky few.
    request_queue_size = 256
    daemon_threads = True


def make_handler(service: DirectoryService):
    class Handler(BaseHTTPRequestHandler):
        server_version = "HotsegDirectory/1.0"
        protocol_version = "HTTP/1.1"

        # ---------------------------------------------------------------- utils
        def log_message(self, fmt: str, *args: Any) -> None:
            log.info("%s - %s", self.address_string(), fmt % args)

        def _send_json(self, status: int, payload: Any,
                        headers: Optional[Dict[str, str]] = None) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            for key, value in (headers or {}).items():
                self.send_header(key, str(value))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _read_json(self) -> Any:
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length <= 0:
                return None
            if length > 8 * 1024 * 1024:
                raise ServiceError(413, "payload_too_large", "request body too large")
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ServiceError(422, "invalid_json",
                                   f"request body is not valid JSON: {exc}") from exc

        def _query(self) -> Dict[str, str]:
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            return {k: v[-1] for k, v in qs.items()}

        def _dispatch(self, method: str) -> None:
            started = time.perf_counter()
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            query = self._query()
            body: Any = None
            if method in ("POST", "PUT", "PATCH"):
                try:
                    body = self._read_json()
                except ServiceError as exc:
                    self._error(exc)
                    return
            try:
                status, payload, headers = self._route(method, path, query, body)
                self._send_json(status, payload, headers)
                log.info("%s %s -> %d (%.1f ms)", method, path, status,
                         (time.perf_counter() - started) * 1000)
            except ServiceError as exc:
                self._error(exc)
                log.warning("%s %s -> %d %s (%.1f ms): %s", method, path,
                            exc.status, exc.code,
                            (time.perf_counter() - started) * 1000, exc.message)
            except Exception as exc:  # noqa: BLE001
                log.exception("unhandled error on %s %s", method, path)
                self._send_json(500, {"ok": False, "error": "internal_error",
                                      "detail": f"{type(exc).__name__}: {exc}"})

        def _error(self, exc: ServiceError) -> None:
            payload = {"ok": False, "error": exc.code, "message": exc.message}
            if exc.extra:
                payload["details"] = exc.extra
            self._send_json(exc.status, payload)

        # ---------------------------------------------------------------- routes
        def _route(self, method: str, path: str, query: Dict[str, str],
                   body: Any) -> tuple[int, Any, Dict[str, str]]:
            # Health / state
            if path == "/healthz" and method == "GET":
                return 200, service.health(), {}
            if path == "/admin/state" and method == "GET":
                return 200, service.state(), {}

            # Client API
            if path == "/v1/segments" and method == "POST":
                result = service.create_segment(body)
                return 200, result["body"], result["headers"]

            if path.startswith("/v1/segments/"):
                tail = path[len("/v1/segments/"):]
                parts = [p for p in tail.split("/") if p]
                if len(parts) == 1 and method == "GET":
                    result = service.get_segment(parts[0])
                    return 200, result["body"], result["headers"]
                if len(parts) == 2 and parts[1] == "cancel" and method == "POST":
                    result = service.cancel_segment(parts[0])
                    return 200, result["body"], result["headers"]
                raise ServiceError(404, "not_found", f"unknown route {path}")

            if path.startswith("/v1/volumes/") and method == "GET":
                vid = path[len("/v1/volumes/"):].strip("/")
                result = service.get_volume(vid)
                return 200, result["body"], result["headers"]

            # Admin: seed / sync / switch / reconcile / consistency
            if path == "/admin/seed" and method == "POST":
                return 200, {"ok": True, **service.admin_seed(body)}, {}
            if path == "/admin/sync" and method == "POST":
                return 200, {"ok": True, **service.admin_sync(body or {})}, {}
            if path == "/admin/switch" and method == "POST":
                return 200, {"ok": True, **service.switch(body or {})}, {}
            if path == "/admin/reconcile" and method == "POST":
                return 200, {"ok": True, **service.admin_reconcile(body or {})}, {}
            if path == "/admin/consistency" and method == "GET":
                return 200, {"ok": True, **service.consistency()}, {}
            if path == "/admin/db/segment" and method == "GET":
                side = query.get("side", "old")
                try:
                    no = int(query.get("segment_no", "0"))
                except ValueError:
                    raise ServiceError(422, "invalid_params",
                                       "segment_no must be an integer")
                return 200, {"ok": True, "segment":
                             service.admin_get_segment(side, no)}, {}
            if path == "/admin/db/volume" and method == "GET":
                side = query.get("side", "old")
                vid = query.get("volume_id", "")
                return 200, {"ok": True, "volume":
                             service.admin_get_volume(side, vid)}, {}

            # MQ admin proxies
            if path == "/admin/mq/stats" and method == "GET":
                side = query.get("side", "old")
                return 200, {"ok": True, "side": side,
                              "stats": service.mq_stats(side)}, {}
            if path == "/admin/mq/hold" and method == "POST":
                side = (body or {}).get("side", "old")
                match = (body or {}).get("match") or {}
                return 200, {"ok": True, "rule": service.mq_hold_add(side, match)}, {}
            if path == "/admin/mq/hold" and method == "GET":
                side = query.get("side", "old")
                return 200, {"ok": True, "side": side,
                              "hold": service.mq_hold_status(side)}, {}
            if path == "/admin/mq/release-hold" and method == "POST":
                side = (body or {}).get("side", "old")
                selector = (body or {}).get("selector") or {}
                return 200, {"ok": True, **service.mq_hold_release(side, selector)}, {}
            if path == "/admin/mq/inspect" and method == "GET":
                side = query.get("side", "old")
                rid = query.get("request_id") or None
                raw_no = query.get("segment_no")
                no = int(raw_no) if raw_no else None
                return 200, {"ok": True, "side": side,
                              "inspection": service.mq_inspect(side, rid, no)}, {}
            if path == "/admin/mq/pause" and method == "POST":
                side = (body or {}).get("side", "old")
                paused = bool((body or {}).get("paused", True))
                return 200, {"ok": True, "state":
                             service.mq_set_paused(side, paused)}, {}

            # Sealer admin proxies
            if path == "/admin/sealer/control" and method == "POST":
                side = (body or {}).get("side", "old")
                return 200, {"ok": True, **service.sealer_control(side, body)}, {}
            if path == "/admin/sealer/stats" and method == "GET":
                side = query.get("side", "old")
                return 200, {"ok": True, "stats": service.sealer_stats(side)}, {}
            if path == "/admin/sealer/outcome" and method == "GET":
                side = query.get("side", "old")
                try:
                    no = int(query.get("segment_no", "0"))
                except ValueError:
                    raise ServiceError(422, "invalid_params",
                                       "segment_no must be an integer")
                return 200, {"ok": True,
                              "outcome": service.sealer_outcome(side, no)}, {}

            raise ServiceError(404, "not_found", f"no route for {method} {path}")

        # HTTP verb entry points
        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def do_HEAD(self) -> None:  # noqa: N802
            self._dispatch("HEAD")

    return Handler


def build_service_from_env() -> DirectoryService:
    return DirectoryService(
        old_db=os.environ.get("HOTSEG_OLD_DB", "/data/old/old.db"),
        new_db=os.environ.get("HOTSEG_NEW_DB", "/data/new/new.db"),
        old_mq=os.environ.get("HOTSEG_OLD_MQ", "mq-old:9100"),
        new_mq=os.environ.get("HOTSEG_NEW_MQ", "mq-new:9100"),
        sealer_admin={
            "old": os.environ.get("HOTSEG_SEALER_OLD_URL",
                                   "http://sealer-old:19111"),
            "new": os.environ.get("HOTSEG_SEALER_NEW_URL",
                                   "http://sealer-new:19112"),
        },
    )


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Hot-segment directory API")
    parser.add_argument("--host", default=os.environ.get("HOTSEG_API_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int,
                        default=int(os.environ.get("HOTSEG_API_PORT", "8080")))
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)
    import logging
    logging.getLogger().setLevel(getattr(logging, args.log_level.upper(), logging.INFO))

    service = build_service_from_env()
    handler = make_handler(service)
    server = HotsegHTTPServer((args.host, args.port), handler)
    log.info("directory API pid=%s listening on %s:%s (active=%s)",
             os.getpid(), args.host, args.port, service.active)
    log.info("old db=%s mq=%s | new db=%s mq=%s",
             service.stores["old"].path,
             f"{service.mqs['old'].host}:{service.mqs['old'].port}",
             service.stores["new"].path,
             f"{service.mqs['new'].host}:{service.mqs['new'].port}")
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
