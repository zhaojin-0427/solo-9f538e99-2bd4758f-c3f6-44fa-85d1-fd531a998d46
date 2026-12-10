"""Independent sealing endpoint (one per side).

Consumes that side's queue, persists segments via the storage layer (the
"落盘" step is represented by the sealed transition + a sealed record; the
payload digest/bytes are the persisted artifact), marks them sealed and
releases the volume quota.  Every transition is conditional, so redelivery
and fence-cancelled tasks are safe.

A tiny admin HTTP server exposes /healthz, /stats and POST /control
({"paused": true/false}) used by the cutover scenario to create a
deterministic backlog window.
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Deque, Dict, Optional
from urllib.parse import parse_qs, urlparse

from . import QUEUE_NAME
from .db import Store
from .mq_client import MQClient, MQError
from .util import get_logger

log = get_logger("sealer")


class Sealer:
    def __init__(self, side: str, db_path: str, mq_host: str, mq_port: int,
                 consumer: Optional[str] = None, poll_ms: int = 500):
        self.side = side
        self.store = Store(db_path, name=f"db-{side}")
        self.mq = MQClient(mq_host, mq_port)
        self.consumer = consumer or f"sealer-{side}"
        self.poll_ms = poll_ms
        self.paused = threading.Event()
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.counters = {
            "sealed": 0,
            "cancelled_skip": 0,
            "already_sealed": 0,
            "missing": 0,
            "other_skip": 0,
            "errors": 0,
            "fetched": 0,
            "acked": 0,
        }
        self.last_outcomes: Deque[Dict[str, Any]] = deque(maxlen=80)
        # Durable per-segment outcome so a specific held/fenced segment can be
        # verified even after the tail ring buffer has rolled over.
        self.outcome_map: Dict[int, str] = {}

    def stats(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "side": self.side,
                "consumer": self.consumer,
                "paused": self.paused.is_set(),
                "counters": dict(self.counters),
                "last_outcomes": list(self.last_outcomes),
                "pid": __import__("os").getpid(),
                "ts": time.time(),
            }

    def set_paused(self, paused: bool) -> None:
        if paused:
            self.paused.set()
        else:
            self.paused.clear()
        log.info("[%s] consumption paused=%s", self.side, paused)

    def _record(self, outcome: Dict[str, Any]) -> None:
        result = outcome.get("result", "unknown")
        with self.lock:
            self.counters["fetched"] += 1
            if result in self.counters:
                self.counters[result] += 1
            elif result.startswith("skip_"):
                self.counters["other_skip"] += 1
            no = outcome.get("segment_no")
            if no is not None:
                self.outcome_map[int(no)] = result
            self.last_outcomes.append({
                "segment_no": outcome.get("segment_no"),
                "result": result,
                "volume_id": outcome.get("volume_id"),
                "bytes": outcome.get("bytes"),
                "at": time.time(),
            })

    def outcome_for(self, segment_no: int) -> Optional[str]:
        with self.lock:
            return self.outcome_map.get(int(segment_no))

    def process_one(self, msg: Dict[str, Any], delivery: str) -> None:
        segment_no = msg.get("segment_no")
        try:
            outcome = self.store.seal_segment(int(segment_no))
            self._record(outcome)
            self.mq.ack(delivery)
            with self.lock:
                self.counters["acked"] += 1
            if outcome.get("result") == "sealed":
                log.info("[%s] sealed segment %s bytes=%s volume=%s",
                         self.side, segment_no, msg.get("bytes"),
                         msg.get("volume_id"))
            else:
                log.info("[%s] segment %s not sealed: %s (quota untouched)",
                         self.side, segment_no, outcome.get("result"))
        except Exception as exc:  # noqa: BLE001
            with self.lock:
                self.counters["errors"] += 1
            log.exception("[%s] failed sealing %s: %s", self.side, segment_no, exc)
            try:
                self.mq.nack(delivery, requeue=True)
            except MQError:
                pass
            time.sleep(0.2)

    def _worker_loop(self, worker_id: int) -> None:
        log.info("[%s] worker %d started", self.side, worker_id)
        while not self.stop_event.is_set():
            if self.paused.is_set():
                time.sleep(0.1)
                continue
            try:
                item = self.mq.fetch(self.consumer, QUEUE_NAME,
                                     timeout_ms=max(200, self.poll_ms))
            except MQError as exc:
                log.warning("[%s] w%d fetch error: %s", self.side, worker_id, exc)
                time.sleep(0.5)
                continue
            if item is None:
                continue
            self.process_one(item["message"], item["delivery"])

    def run(self, workers: int = 1) -> None:
        log.info("[%s] sealer started consumer=%s workers=%d db=%s mq=%s:%s",
                 self.side, self.consumer, workers, self.store.path,
                 self.mq.host, self.mq.port)
        threads = [
            threading.Thread(target=self._worker_loop, args=(i,),
                             name=f"{self.consumer}-w{i}", daemon=True)
            for i in range(max(1, workers))
        ]
        for thread in threads:
            thread.start()
        try:
            while not self.stop_event.is_set():
                time.sleep(0.2)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop_event.set()
            for thread in threads:
                thread.join(timeout=15)
        log.info("[%s] sealer stopping", self.side)

    def stop(self) -> None:
        self.stop_event.set()


def build_admin_server(sealer: Sealer, host: str, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:  # quiet
            return

        def _send(self, status: int, payload: Dict[str, Any]) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                self._send(200, {"ok": True, "side": sealer.side,
                                 "paused": sealer.paused.is_set(),
                                 "pid": __import__("os").getpid()})
            elif parsed.path == "/stats":
                self._send(200, sealer.stats())
            elif parsed.path == "/outcome":
                qs = parse_qs(parsed.query)
                raw = qs.get("segment_no", [""])[0]
                try:
                    no = int(raw)
                except (TypeError, ValueError):
                    self._send(422, {"ok": False,
                                     "error": "segment_no must be an integer"})
                    return
                result = sealer.outcome_for(no)
                self._send(200, {"ok": True, "side": sealer.side,
                                 "segment_no": no, "result": result})
            else:
                self._send(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?")[0]
            if path == "/control":
                length = int(self.headers.get("Content-Length", 0))
                try:
                    body = json.loads(self.rfile.read(length) or b"{}")
                except json.JSONDecodeError:
                    self._send(400, {"ok": False, "error": "bad json"})
                    return
                if "paused" in body:
                    sealer.set_paused(bool(body["paused"]))
                self._send(200, {"ok": True, "paused": sealer.paused.is_set(),
                                 "stats": sealer.stats()})
            else:
                self._send(404, {"ok": False, "error": "not found"})

    class AdminServer(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True
        request_queue_size = 128

    server = AdminServer((host, port), Handler)
    return server


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Hot-segment sealing worker")
    parser.add_argument("--side", required=True, choices=["old", "new"])
    parser.add_argument("--db-path", required=True)
    parser.add_argument("--mq-host", required=True)
    parser.add_argument("--mq-port", type=int, required=True)
    parser.add_argument("--admin-host", default="0.0.0.0")
    parser.add_argument("--admin-port", type=int, required=True)
    parser.add_argument("--poll-ms", type=int, default=500)
    parser.add_argument("--workers", type=int, default=4,
                        help="concurrent sealing workers per side")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    sealer = Sealer(args.side, args.db_path, args.mq_host, args.mq_port,
                    poll_ms=args.poll_ms)
    admin = build_admin_server(sealer, args.admin_host, args.admin_port)
    admin_thread = threading.Thread(target=admin.serve_forever,
                                    name=f"sealer-admin-{args.side}", daemon=True)
    admin_thread.start()
    log.info("[%s] admin on %s:%s", args.side, args.admin_host, args.admin_port)

    try:
        sealer.run(args.workers)
    except KeyboardInterrupt:
        pass
    finally:
        sealer.stop()
        admin.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
