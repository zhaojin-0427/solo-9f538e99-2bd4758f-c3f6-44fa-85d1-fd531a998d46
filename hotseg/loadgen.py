"""Concurrent hot-segment load generator (the 并发压测端).

Continuously issues a realistic mixed workload against the directory API:
  * create segments with fresh request ids (and random positive byte counts
    and digests),
  * retry previously created requests with the SAME request id + parameters
    and verify the original segment number is returned,
  * cancel previously created segments (repeated cancels included),
  * fetch segment / volume state.

It records per-status counters, full latency samples and retry-match
results, writes a live status file and a final JSON report.  Runs until
``--duration`` elapses or SIGTERM/SIGINT arrives (the scenario orchestrator
drives phase boundaries by terminating it).
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import threading
import time
import uuid
from collections import defaultdict
from typing import Any, Dict, List, Optional

from .util import HttpClient, atomic_write_json, get_logger, sha256_hex

log = get_logger("loadgen")


class LoadGenerator:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.client = HttpClient(args.base_url, timeout=15.0)
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.counters: Dict[str, int] = defaultdict(int)
        self.status_counts: Dict[str, int] = defaultdict(int)
        self.latencies_ms: List[float] = []
        self.created: List[Dict[str, Any]] = []
        self.retry_matches = 0
        self.retry_mismatches: List[Dict[str, Any]] = []
        self.cancel_outcomes: Dict[str, int] = defaultdict(int)
        self.started_at = time.time()
        self.run_id = args.run_id or uuid.uuid4().hex[:12]
        self._status_thread: Optional[threading.Thread] = None

    # ------------------------------------------------------------ reporting
    def _record_latency(self, ms: float) -> None:
        with self.lock:
            self.latencies_ms.append(ms)

    def _bump(self, key: str) -> None:
        with self.lock:
            self.counters[key] += 1

    def _bump_status(self, status: int) -> None:
        with self.lock:
            self.status_counts[str(status)] += 1

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            lat = sorted(self.latencies_ms)
            def pct(p: float) -> float:
                if not lat:
                    return 0.0
                idx = min(len(lat) - 1, int(round(p * (len(lat) - 1))))
                return round(lat[idx], 3)
            return {
                "run_id": self.run_id,
                "elapsed_s": round(time.time() - self.started_at, 2),
                "stopping": self.stop_event.is_set(),
                "actions": dict(self.counters),
                "http_status": dict(self.status_counts),
                "created_tracked": len(self.created),
                "retry_matches": self.retry_matches,
                "retry_mismatches": len(self.retry_mismatches),
                "cancel_outcomes": dict(self.cancel_outcomes),
                "latency_ms": {
                    "count": len(lat),
                    "min": round(lat[0], 3) if lat else 0,
                    "p50": pct(0.50),
                    "p95": pct(0.95),
                    "p99": pct(0.99),
                    "max": round(lat[-1], 3) if lat else 0,
                    "mean": round(sum(lat) / len(lat), 3) if lat else 0,
                },
            }

    def write_status(self) -> None:
        if self.args.status_file:
            try:
                atomic_write_json(self.args.status_file, self.snapshot())
            except OSError as exc:
                log.warning("status write failed: %s", exc)

    def write_report(self) -> str:
        snap = self.snapshot()
        snap["args"] = {k: v for k, v in vars(self.args).items()
                        if k not in ("status_file", "report")}
        snap["retry_mismatch_samples"] = self.retry_mismatches[:20]
        path = self.args.report or os.path.join(
            "/tmp", f"loadgen-report-{self.run_id}.json")
        atomic_write_json(path, snap)
        return path

    # -------------------------------------------------------------- actions
    def _timed_request(self, method: str, path: str,
                       body: Optional[Dict[str, Any]] = None
                       ) -> tuple[int, Any, float]:
        started = time.perf_counter()
        try:
            status, payload = self.client.request(method, path, body=body)
        except ConnectionError as exc:
            ms = (time.perf_counter() - started) * 1000
            self._record_latency(ms)
            self._bump("connection_errors")
            log.warning("request error %s %s: %s", method, path, exc)
            return 0, {"error": str(exc)}, ms
        ms = (time.perf_counter() - started) * 1000
        self._record_latency(ms)
        self._bump_status(status)
        return status, payload, ms

    def action_create(self, worker_id: int) -> None:
        self._bump("create")
        vid = random.choice(self.args.volumes)
        num_bytes = random.randint(self.args.min_bytes, self.args.max_bytes)
        request_id = f"{self.run_id}-w{worker_id}-{uuid.uuid4().hex[:10]}"
        digest = sha256_hex(f"{request_id}:{num_bytes}")
        body = {"request_id": request_id, "volume_id": vid,
                "bytes": num_bytes, "digest": digest}
        status, payload, _ = self._timed_request("POST", "/v1/segments", body)
        if status == 200 and isinstance(payload, dict) and "segment_no" in payload:
            with self.lock:
                self.created.append({
                    "request_id": request_id, "volume_id": vid,
                    "bytes": num_bytes, "digest": digest,
                    "segment_no": payload["segment_no"],
                })
        elif status in (409, 422):
            self._bump(f"create_{status}")
        else:
            self._bump("create_unexpected")

    def action_retry(self) -> None:
        with self.lock:
            sample = random.choice(self.created) if self.created else None
        if sample is None:
            self.action_create(0)
            return
        self._bump("retry")
        body = {"request_id": sample["request_id"],
                "volume_id": sample["volume_id"],
                "bytes": sample["bytes"], "digest": sample["digest"]}
        status, payload, _ = self._timed_request("POST", "/v1/segments", body)
        if status == 200 and isinstance(payload, dict) \
                and payload.get("segment_no") == sample["segment_no"]:
            with self.lock:
                self.retry_matches += 1
        else:
            with self.lock:
                self.retry_mismatches.append({
                    "request_id": sample["request_id"],
                    "expected": sample["segment_no"],
                    "status": status, "payload": payload})
            self._bump("retry_mismatch")

    def action_cancel(self) -> None:
        with self.lock:
            sample = random.choice(self.created) if self.created else None
        if sample is None:
            self.action_create(0)
            return
        self._bump("cancel")
        no = sample["segment_no"]
        status, payload, _ = self._timed_request(
            "POST", f"/v1/segments/{no}/cancel")
        key = f"cancel_{status}"
        with self.lock:
            self.cancel_outcomes[key] += 1
        if status == 200 and isinstance(payload, dict):
            self._bump("cancel_ok")
            if payload.get("idempotent"):
                self._bump("cancel_idempotent_repeat")
        elif status == 409:
            self._bump("cancel_already_sealed")
        elif status == 404:
            self._bump("cancel_404")
        else:
            self._bump("cancel_unexpected")

    def action_get(self) -> None:
        with self.lock:
            sample = random.choice(self.created) if self.created else None
        if sample is None:
            self.action_create(0)
            return
        self._bump("get")
        self._timed_request("GET", f"/v1/segments/{sample['segment_no']}")

    def worker(self, worker_id: int) -> None:
        # Weighted mix: writes dominate; retries/cancels/get keep pressure.
        while not self.stop_event.is_set():
            roll = random.random()
            if roll < 0.60:
                self.action_create(worker_id)
            elif roll < 0.78:
                self.action_retry()
            elif roll < 0.93:
                self.action_cancel()
            else:
                self.action_get()
            if self.args.qps_per_worker > 0:
                self.stop_event.wait(1.0 / self.args.qps_per_worker)

    def _status_loop(self) -> None:
        while not self.stop_event.wait(1.0):
            self.write_status()

    def run(self) -> int:
        log.info("loadgen run=%s base=%s concurrency=%d volumes=%s duration=%s",
                 self.run_id, self.args.base_url, self.args.concurrency,
                 self.args.volumes, self.args.duration)
        threads = [threading.Thread(target=self.worker, args=(i,),
                                    name=f"load-w{i}", daemon=True)
                   for i in range(self.args.concurrency)]
        self._status_thread = threading.Thread(target=self._status_loop,
                                              name="load-status", daemon=True)
        self._status_thread.start()
        for t in threads:
            t.start()

        if self.args.duration and self.args.duration > 0:
            if self.stop_event.wait(self.args.duration):
                pass
        else:
            while not self.stop_event.is_set():
                time.sleep(0.2)
        self.stop_event.set()
        for t in threads:
            t.join(timeout=10)
        self.write_status()
        path = self.write_report()
        snap = self.snapshot()
        log.info("loadgen finished report=%s", path)
        log.info("summary: actions=%s status=%s latency=%s retry_match=%d "
                 "mismatch=%d cancels=%s",
                 snap["actions"], snap["http_status"], snap["latency_ms"],
                 snap["retry_matches"], snap["retry_mismatches"],
                 snap["cancel_outcomes"])
        return 0 if snap["retry_mismatches"] == 0 else 2


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Hot-segment concurrent load generator")
    p.add_argument("--base-url", default=os.environ.get("HOTSEG_API_BASE",
                                                       "http://127.0.0.1:18080"))
    p.add_argument("--concurrency", type=int, default=16)
    p.add_argument("--duration", type=float, default=0,
                   help="seconds; 0 = run until SIGTERM")
    p.add_argument("--volumes", type=str, default="vol-1,vol-2",
                   help="comma-separated volume ids to write")
    p.add_argument("--min-bytes", type=int, default=1000)
    p.add_argument("--max-bytes", type=int, default=200000)
    p.add_argument("--qps-per-worker", type=float, default=0)
    p.add_argument("--status-file", default="")
    p.add_argument("--report", default="")
    p.add_argument("--run-id", default="")
    return p.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    args.volumes = [v.strip() for v in args.volumes.split(",") if v.strip()]
    gen = LoadGenerator(args)

    def _handle(signum: int, frame: Any) -> None:  # noqa: ANN401
        log.info("received signal %s, stopping", signum)
        gen.stop_event.set()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    return gen.run()


if __name__ == "__main__":
    raise SystemExit(main())
