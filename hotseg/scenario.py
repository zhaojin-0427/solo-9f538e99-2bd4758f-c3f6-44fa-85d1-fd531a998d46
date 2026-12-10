"""End-to-end acceptance scenario for the hot-segment cutover system.

Implements the exact scenario from the task statement against a running
directory API (native topology or Docker Compose):

  1. Seed the OLD database with quota-bearing volumes and hot segments.
  2. Start the concurrent load generator (writes / retries / cancels).
  3. Deterministic contract suite: 422 / 404 / 409 mappings, idempotency,
     quota overflow side effects, duplicate cancel.
  4. Arm a queue hold for a dedicated victim segment, create it on the OLD
     side and verify the single task is withheld in the OLD queue.
  5. Pause the OLD sealer and create a known batch of un-cancelled OLD
     segments so a deterministic backlog exists.
  6. Run the ~2s old->new catch-up sync under load, then switch the single
     directory PID to the NEW side.
  7. Measure the 300 ms SLA with a concurrent compliant burst on NEW.
  8. Cancel the held victim via NEW: verify the cross-side fence cancels it
     on OLD and refunds exactly once.
  9. Pause NEW sealer, fill the drama volume quota with NEW segments to the
     exact limit, and prove an over-quota write is 409 with no enqueue.
 10. Resume OLD sealer and release the held task: the fenced victim must not
     revive and must not double-refund; the known OLD batch seals and refunds.
 11. Switch back to OLD under continued load (same PID), SLA burst again.
 12. Stop the load, drain both queues, reconcile to a fixed point and assert
     both databases agree on every volume's unsealed bytes and all records.

Writes a JSON + Markdown verification report and exits non-zero if any
check fails.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import subprocess
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from .util import HttpClient, atomic_write_json, get_logger, sha256_hex

log = get_logger("scenario")

DRAMA_VOL = "vol-drama"
QUOTA_VOL = "vol-q"
LOAD_VOLUMES = "vol-1,vol-2"
VICTIM_BYTES = 3_000_000
DRAMA_QUOTA = 10_000_000
KEEP_BATCH = 12
KEEP_BYTES = 250_000
SLA_BURST = 32
SLA_BYTES = 10_000


class CheckBook:
    def __init__(self) -> None:
        self.checks: List[Dict[str, Any]] = []

    def check(self, name: str, ok: bool, detail: Any = "",
             critical: bool = True) -> bool:
        record = {"name": name, "ok": bool(ok), "critical": critical,
                  "detail": detail if isinstance(detail, (str, int, float, bool,
                                                          type(None)))
                  else json.dumps(detail, ensure_ascii=False, sort_keys=True)[:4000]}
        self.checks.append(record)
        flag = "PASS" if ok else ("FAIL" if critical else "WARN")
        log.info("[%s] %s %s", flag, name,
                 "" if ok else f"-> {record['detail']}")
        return bool(ok)

    @property
    def failed(self) -> List[Dict[str, Any]]:
        return [c for c in self.checks if c["critical"] and not c["ok"]]


class Scenario:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.api = HttpClient(args.base_url, timeout=20.0)
        self.book = CheckBook()
        self.run_id = args.run_id
        self.started = time.time()
        self.metrics: Dict[str, Any] = {}
        self.ids: Dict[str, Any] = {}
        self.load_proc: Optional[subprocess.Popen] = None
        self.load_report: Optional[Dict[str, Any]] = None
        self.report_dir = args.report_dir
        os.makedirs(self.report_dir, exist_ok=True)
        self.runtime_dir = args.runtime_dir or self.report_dir
        os.makedirs(self.runtime_dir, exist_ok=True)
        quick = args.quick
        self.timing = {
            "load_ramp": 2.0 if quick else 6.0,
            "catchup_s": 0.8 if quick else 2.0,
            "switchback_catchup": 0.5 if quick else 1.5,
            "switchback_load": 3.0 if quick else 6.0,
            "drain_timeout": 20.0 if quick else 45.0,
            "hold_timeout": 20.0,
            "segment_timeout": 20.0 if quick else 40.0,
        }

    # ------------------------------------------------------------- primitives
    def call(self, method: str, path: str, body: Any = None,
             timeout: Optional[float] = None) -> Tuple[int, Any]:
        try:
            return self.api.request(method, path, body=body, timeout=timeout)
        except ConnectionError as exc:
            self.book.check(f"API reachable {method} {path}", False, str(exc))
            raise

    def expect(self, name: str, method: str, path: str, body: Any = None,
                expected: int = 200) -> Tuple[int, Dict[str, Any]]:
        status, payload = self.call(method, path, body)
        ok = status == expected and isinstance(payload, dict)
        self.book.check(name, ok, {"expected": expected, "status": status,
                                   "payload": payload})
        return status, payload if isinstance(payload, dict) else {}

    def wait_until(self, desc: str, predicate: Callable[[], Any],
                   timeout: Optional[float] = None, interval: float = 0.25
                   ) -> Any:
        timeout = timeout or self.timing["segment_timeout"]
        deadline = time.monotonic() + timeout
        last: Any = None
        while time.monotonic() < deadline:
            try:
                last = predicate()
                if last:
                    return last
            except Exception as exc:  # noqa: BLE001
                last = exc
            time.sleep(interval)
        self.book.check(desc, False, f"timed out after {timeout}s; last={last!r}")
        return None

    def consistency(self) -> Dict[str, Any]:
        _, payload = self.call("GET", "/admin/consistency", timeout=90)
        return payload

    def admin_segment(self, consistency: Dict[str, Any], side: str,
                      no: int) -> Optional[Dict[str, Any]]:
        rows = consistency.get(side, {}).get("segments", [])
        for row in rows:
            if int(row["segment_no"]) == int(no):
                return row
        return None

    def db_segment(self, side: str, no: int) -> Optional[Dict[str, Any]]:
        _, payload = self.call(
            "GET", f"/admin/db/segment?side={side}&segment_no={int(no)}",
            timeout=15)
        return payload.get("segment")

    def db_volume(self, side: str, vid: str) -> Optional[Dict[str, Any]]:
        from urllib.parse import quote
        _, payload = self.call(
            "GET", f"/admin/db/volume?side={side}&volume_id={quote(vid)}",
            timeout=15)
        return payload.get("volume")

    def admin_volume(self, consistency: Dict[str, Any], side: str,
                     vid: str) -> Optional[Dict[str, Any]]:
        for vol in consistency.get(side, {}).get("volumes", []):
            if vol["volume_id"] == vid:
                return vol
        return None

    def mq_stats(self, side: str) -> Dict[str, Any]:
        _, payload = self.call("GET", f"/admin/mq/stats?side={side}")
        return payload["stats"]

    def queue_depths(self, side: str) -> Dict[str, int]:
        stats = self.mq_stats(side)
        q = stats["queues"].get("segments", {})
        return {k: int(q.get(k, 0)) for k in
                ("ready_len", "held_len", "inflight_len", "published", "acked")}

    def mq_request_messages(self, side: str, request_id: str) -> List[Dict[str, Any]]:
        _, payload = self.call(
            "GET",
            f"/admin/mq/inspect?side={side}&request_id={request_id}")
        return payload.get("inspection", {}).get("matches", [])

    def sealer_stats(self, side: str) -> Dict[str, Any]:
        _, payload = self.call("GET", f"/admin/sealer/stats?side={side}")
        return payload["stats"]

    def sealer_outcome(self, side: str, segment_no: int) -> Optional[str]:
        _, payload = self.call(
            "GET",
            f"/admin/sealer/outcome?side={side}&segment_no={int(segment_no)}")
        return payload.get("outcome", {}).get("result")

    def set_sealer_paused(self, side: str, paused: bool) -> None:
        status, payload = self.call("POST", "/admin/sealer/control",
                                    {"side": side, "paused": paused})
        self.book.check(f"sealer {side} paused={paused}",
                        status == 200 and payload.get("paused") == paused,
                        {"status": status, "payload": payload})

    def set_mq_paused(self, side: str, paused: bool) -> None:
        status, payload = self.call("POST", "/admin/mq/pause",
                                    {"side": side, "paused": paused})
        state = payload.get("state", {})
        self.book.check(f"{side} queue delivery paused={paused}",
                        status == 200 and state.get("paused") == paused,
                        {"status": status, "state": state})

    # ------------------------------------------------------------- phases
    def phase_preflight(self) -> None:
        log.info("== phase 0: preflight ==")
        status, health = self.expect("GET /healthz", "GET", "/healthz",
                                     expected=200)
        self.pid_first = health.get("pid")
        self.book.check("directory API reports a PID", isinstance(self.pid_first, int),
                        self.pid_first)
        _, state = self.expect("GET /admin/state (initial)", "GET",
                               "/admin/state", expected=200)
        self.book.check("initial active side is old",
                        state.get("active_side") == "old", state.get("active_side"))
        for side in ("old", "new"):
            reachable = state.get("sides", {}).get(side, {}).get("mq_reachable")
            self.book.check(f"{side} MQ reachable from API", reachable is True,
                            state.get("sides", {}).get(side))

    def phase_contract_suite(self) -> None:
        log.info("== phase 1: contract / error-code suite ==")
        run = self.run_id

        # Gate OLD queue delivery at the broker for the whole deterministic
        # contract suite so quota occupations created here stay unsealed (no
        # consumer race) and the "rejected write enqueues nothing" checks are
        # exact.  The gate is atomic at the queue, unlike pausing a worker
        # mid-fetch.  Delivery is resumed and the tasks settled at phase end.
        self.set_mq_paused("old", True)

        # --- 422 invalid parameters -------------------------------------
        bad_bodies = [
            ("bytes zero", {"request_id": f"{run}-bad-0", "volume_id": "vol-1",
                            "bytes": 0, "digest": "d"}),
            ("bytes negative", {"request_id": f"{run}-bad-1", "volume_id": "vol-1",
                               "bytes": -5, "digest": "d"}),
            ("bytes string", {"request_id": f"{run}-bad-2", "volume_id": "vol-1",
                              "bytes": "100", "digest": "d"}),
            ("bytes bool", {"request_id": f"{run}-bad-3", "volume_id": "vol-1",
                            "bytes": True, "digest": "d"}),
            ("missing bytes", {"request_id": f"{run}-bad-4", "volume_id": "vol-1",
                               "digest": "d"}),
            ("missing digest", {"request_id": f"{run}-bad-5", "volume_id": "vol-1",
                                "bytes": 10}),
            ("missing request_id", {"volume_id": "vol-1", "bytes": 10,
                                    "digest": "d"}),
            ("empty request_id", {"request_id": "  ", "volume_id": "vol-1",
                                 "bytes": 10, "digest": "d"}),
        ]
        for name, body in bad_bodies:
            status, payload = self.call("POST", "/v1/segments", body)
            self.book.check(f"422 for {name}", status == 422,
                             {"status": status, "error": payload.get("error")})

        status, payload = self.call("POST", "/v1/segments", {
            "request_id": f"{run}-unknown-vol", "volume_id": "vol-does-not-exist",
            "bytes": 10, "digest": "d"})
        self.book.check("unknown volume create -> 422",
                        status == 422 and payload.get("error") == "unknown_volume",
                        {"status": status, "payload": payload})

        status, payload = self.call("GET", "/v1/volumes/vol-does-not-exist")
        self.book.check("unknown volume GET -> 422",
                        status == 422 and payload.get("error") == "unknown_volume",
                        {"status": status, "payload": payload})

        status, _ = self.call("GET", "/v1/segments/99999999")
        self.book.check("unknown segment GET -> 404", status == 404, status)
        status, payload = self.call("POST", "/v1/segments/99999999/cancel")
        self.book.check("unknown segment cancel -> 404",
                        status == 404 and payload.get("error") == "segment_not_found",
                        {"status": status})
        status, _ = self.call("GET", "/v1/segments/abc")
        self.book.check("malformed segment number -> 422", status == 422, status)
        status, _ = self.call("POST", "/v1/segments/0/cancel")
        self.book.check("zero segment number cancel -> 422", status == 422, status)

        # --- idempotency: same request + same params -> original result --
        idem_rid = f"{run}-idem"
        body_a = {"request_id": idem_rid, "volume_id": QUOTA_VOL,
                  "bytes": 100_000, "digest": sha256_hex("idem-a")}
        st1, r1 = self.expect("idempotent create A", "POST", "/v1/segments",
                              body_a, 200)
        idem_no = r1.get("segment_no")
        st2, r2 = self.expect("retry same request+params returns original",
                              "POST", "/v1/segments", body_a, 200)
        self.book.check("replay segment_no identical",
                        r2.get("segment_no") == idem_no and idem_no is not None,
                        {"first": idem_no, "replay": r2.get("segment_no")})

        _, state_before_conflict = self.call("GET", "/admin/state")
        seq_before = state_before_conflict["sides"]["old"]["segment_seq"]
        mq_before = self.queue_depths("old")["published"]
        body_b = dict(body_a, bytes=200_000, digest=sha256_hex("idem-b"))
        status, payload = self.call("POST", "/v1/segments", body_b)
        self.book.check("same request id different params -> 409",
                        status == 409 and payload.get("error") == "request_id_conflict",
                        {"status": status, "payload": payload})
        _, state_after_conflict = self.call("GET", "/admin/state")
        seq_after = state_after_conflict["sides"]["old"]["segment_seq"]
        mq_after = self.queue_depths("old")["published"]
        self.book.check("conflict allocates no segment number",
                        seq_after == seq_before, {"before": seq_before,
                                                  "after": seq_after})
        self.book.check("conflict enqueues nothing",
                        mq_after == mq_before, {"before": mq_before,
                                                "after": mq_after})

        # --- quota: sealer is paused so occupancy is deterministic -------
        vol = self.api.request("GET", f"/v1/volumes/{QUOTA_VOL}")[1]
        self.book.check("vol-q initial occupied by idem segment (100000)",
                        vol.get("unsealed_bytes") == 100_000, vol)

        over_rid = f"{run}-over"
        over_body = {"request_id": over_rid, "volume_id": QUOTA_VOL,
                     "bytes": 2_000_000, "digest": "over"}
        status, payload = self.call("POST", "/v1/segments", over_body)
        over_msgs = self.mq_request_messages("old", over_rid)
        vol = self.api.request("GET", f"/v1/volumes/{QUOTA_VOL}")[1]
        self.book.check("over-quota create -> 409 quota_exceeded",
                        status == 409 and payload.get("error") == "quota_exceeded",
                        {"status": status, "payload": payload})
        self.book.check("over-quota does not occupy quota",
                        vol.get("unsealed_bytes") == 100_000, vol)
        self.book.check("over-quota does not enqueue",
                        over_msgs == [], {"messages": over_msgs})

        # Exact fill to the limit, then one byte over -> 409.
        fill_rid = f"{run}-qfill"
        status, rfill = self.call("POST", "/v1/segments", {
            "request_id": fill_rid, "volume_id": QUOTA_VOL,
            "bytes": 900_000, "digest": "qfill"})
        self.book.check("exact remaining quota create -> 200",
                        status == 200 and rfill.get("segment_no") is not None,
                        {"status": status, "payload": rfill})
        qfill_no = rfill.get("segment_no")
        vol = self.api.request("GET", f"/v1/volumes/{QUOTA_VOL}")[1]
        self.book.check("vol-q now exactly full (1000000)",
                        vol.get("unsealed_bytes") == 1_000_000, vol)
        qover_rid = f"{run}-qover1"
        status, payload = self.call("POST", "/v1/segments", {
            "request_id": qover_rid, "volume_id": QUOTA_VOL,
            "bytes": 1, "digest": "x"})
        qover_msgs = self.mq_request_messages("old", qover_rid)
        self.book.check("one byte over full quota -> 409",
                        status == 409 and payload.get("error") == "quota_exceeded",
                        {"status": status})
        self.book.check("rejected overflow enqueues nothing",
                        qover_msgs == [], {"messages": qover_msgs})
        self.ids["qfill_no"] = qfill_no
        self.ids["idem_no"] = idem_no

        # --- cancel already sealed -> 409 (seed v1 segments drained) -----
        cons = self.consistency()
        sealed_seed = None
        for seg in cons["old"]["segments"]:
            if seg["status"] == "sealed" and str(seg["request_id"]).startswith(run):
                sealed_seed = seg["segment_no"]
                break
        # Seed ids are prefixed with run id by the seed endpoint.
        if sealed_seed is None:
            for seg in cons["old"]["segments"]:
                if seg["status"] == "sealed":
                    sealed_seed = seg["segment_no"]
                    break
        self.book.check("a sealed seed segment exists for 409 cancel test",
                        sealed_seed is not None, {"sealed_seed": sealed_seed})
        if sealed_seed is not None:
            status, payload = self.call(
                "POST", f"/v1/segments/{sealed_seed}/cancel")
            self.book.check("cancel already-sealed segment -> 409",
                            status == 409
                            and payload.get("error") == "segment_already_sealed",
                            {"status": status, "payload": payload})

        # --- duplicate cancel is idempotent and refunds once -------------
        dc_rid = f"{run}-dupcancel"
        status, rdc = self.call("POST", "/v1/segments", {
            "request_id": dc_rid, "volume_id": "vol-1",
            "bytes": 50_000, "digest": "dupcancel"})
        dc_no = rdc.get("segment_no")
        self.book.check("dedicated cancel-test segment created",
                        status == 200 and dc_no is not None, rdc)
        st_c1, c1 = self.call("POST", f"/v1/segments/{dc_no}/cancel")
        st_c2, c2 = self.call("POST", f"/v1/segments/{dc_no}/cancel")
        self.book.check("first cancel -> 200 refunds 50000",
                        st_c1 == 200 and c1.get("status") == "cancelled"
                        and c1.get("refunded_bytes") == 50_000
                        and c1.get("idempotent") is False, c1)
        self.book.check("repeat cancel -> 200 idempotent no second refund",
                        st_c2 == 200 and c2.get("status") == "cancelled"
                        and c2.get("idempotent") is True
                        and c2.get("refunded_bytes") == 0, c2)
        self.ids["dupcancel_no"] = dc_no

        # Resume OLD queue delivery: the paused-window tasks (incl. q fills and
        # the cancelled dup-cancel task) resolve through the conditional guard.
        self.set_mq_paused("old", False)
        self.wait_until("old queue drains contract-suite tasks",
                        lambda: self._old_contract_tasks_settled(
                            [idem_no, qfill_no, dc_no]),
                        timeout=self.timing["segment_timeout"])

    def _old_contract_tasks_settled(self, nos: List[Optional[int]]) -> bool:
        dup_no = self.ids.get("dupcancel_no")
        for no in nos:
            if no is None:
                continue
            row = self.db_segment("old", int(no))
            if row is None:
                return False
            expected = "cancelled" if int(no) == int(dup_no or -1) else "sealed"
            if row["status"] != expected:
                return False
        return True

    # ------------------------------------------------------------- load
    def start_load(self) -> None:
        log.info("== phase 2: start concurrent load generator ==")
        run = self.run_id
        status_file = os.path.join(self.runtime_dir, f"load-status-{run}.json")
        report_file = os.path.join(self.report_dir, f"loadgen-report-{run}.json")
        log_file = os.path.join(self.runtime_dir, f"loadgen-{run}.log")
        env = dict(os.environ)
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        env["PYTHONPATH"] = repo_root + os.pathsep + env.get("PYTHONPATH", "")
        log_fh = open(log_file, "wb")
        cmd = [sys.executable, "-m", "hotseg.loadgen",
               "--base-url", self.args.base_url,
               "--concurrency", str(self.args.load_concurrency),
               "--duration", "0",
               "--volumes", LOAD_VOLUMES,
               "--min-bytes", "2000", "--max-bytes", "40000",
               "--status-file", status_file,
               "--report", report_file,
               "--run-id", f"{run}-load"]
        self.load_proc = subprocess.Popen(
            cmd, cwd=repo_root, env=env, stdout=log_fh,
            stderr=subprocess.STDOUT, start_new_session=True)
        self.ids["load_status_file"] = status_file
        self.ids["load_report_file"] = report_file
        self.ids["load_log"] = log_file
        self.book.check("load generator process started",
                        self.load_proc.poll() is None,
                        {"pid": self.load_proc.pid, "cmd": " ".join(cmd)})

        def load_has_traffic() -> bool:
            try:
                with open(status_file, "r", encoding="utf-8") as fh:
                    snap = json.load(fh)
                return snap.get("actions", {}).get("create", 0) >= 100
            except (OSError, json.JSONDecodeError):
                return False
        self.wait_until("load generator produced >=100 creates",
                        load_has_traffic, timeout=20.0)
        time.sleep(self.timing["load_ramp"])

    def stop_load(self) -> None:
        log.info("== stopping load generator ==")
        if self.load_proc is None:
            return
        self.load_proc.terminate()
        try:
            self.load_proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            self.load_proc.kill()
            self.load_proc.wait(timeout=10)
        report_file = self.ids.get("load_report_file")
        if report_file and os.path.exists(report_file):
            with open(report_file, "r", encoding="utf-8") as fh:
                self.load_report = json.load(fh)
            self.metrics["loadgen"] = self.load_report
            self.book.check("loadgen retries all matched original segment numbers",
                            self.load_report.get("retry_mismatches", 0) == 0,
                            {"matches": self.load_report.get("retry_matches"),
                             "mismatches": self.load_report.get("retry_mismatches")})
            lat = self.load_report.get("latency_ms", {})
            log.info("loadgen latency: %s", lat)

    # ------------------------------------------------------------- drama
    def phase_cutover_drama(self) -> None:
        log.info("== phase 3: hold victim, sync, switch, cancel, fill ==")
        run = self.run_id
        victim_rid = f"{run}-victim"
        self.ids["victim_rid"] = victim_rid

        _, state = self.call("GET", "/admin/state")
        seq_old_baseline = state["sides"]["old"]["segment_seq"]
        self.ids["seq_old_baseline"] = seq_old_baseline

        # Arm the queue-level hold BEFORE creating the victim so the broker
        # parks exactly that one task when the old sealer dequeues it.
        status, payload = self.call("POST", "/admin/mq/hold", {
            "side": "old", "match": {"request_id": victim_rid}})
        self.book.check("armed targeted hold rule on old queue",
                        status == 200 and payload.get("rule", {}).get("id"),
                        payload)

        status, hv = self.call("POST", "/v1/segments", {
            "request_id": victim_rid, "volume_id": DRAMA_VOL,
            "bytes": VICTIM_BYTES, "digest": sha256_hex("hotseg-victim")})
        h_no = hv.get("segment_no")
        self.ids["h_no"] = h_no
        self.book.check("victim segment created on OLD",
                        status == 200 and isinstance(h_no, int),
                        {"status": status, "payload": hv})
        self.book.check("victim number advances old global sequence",
                        isinstance(h_no, int) and h_no > seq_old_baseline,
                        {"h_no": h_no, "baseline": seq_old_baseline})

        def victim_held() -> Optional[Dict[str, Any]]:
            _, hold = self.call("GET", "/admin/mq/hold?side=old")
            for item in hold.get("hold", {}).get("held", []):
                if item["payload"].get("request_id") == victim_rid:
                    return item
            return None
        held_item = self.wait_until("victim task withheld in OLD queue",
                                     victim_held,
                                     timeout=self.timing["hold_timeout"])
        self.book.check("held task is exactly the victim segment",
                        held_item is not None
                        and held_item["payload"].get("segment_no") == h_no,
                        held_item)

        # Gate OLD queue delivery after the victim is safely parked so the
        # known keep-batch accumulates deterministically in the ready queue
        # (atomic broker gate; no in-flight fetch can sneak a keep segment).
        self.set_mq_paused("old", True)
        time.sleep(0.3)

        keep_nos: List[int] = []
        for i in range(KEEP_BATCH):
            rid = f"{run}-keep-{i:02d}"
            status, payload = self.call("POST", "/v1/segments", {
                "request_id": rid, "volume_id": "vol-1",
                "bytes": KEEP_BYTES, "digest": sha256_hex(rid)})
            if status == 200 and isinstance(payload.get("segment_no"), int):
                keep_nos.append(payload["segment_no"])
            else:
                self.book.check(f"keep-batch segment {i} created", False,
                                 {"status": status, "payload": payload})
        self.ids["keep_nos"] = keep_nos
        self.book.check(f"created all {KEEP_BATCH} un-cancelled OLD segments",
                        len(keep_nos) == KEEP_BATCH,
                        {"created": len(keep_nos)})

        old_depths_pre = self.queue_depths("old")
        self.ids["old_depths_pre_switch"] = old_depths_pre

        # ---- catch-up sync window (~2 s) while load continues -----------
        t0 = time.perf_counter()
        status, sync = self.call("POST", "/admin/sync",
                                  {"direction": "old->new",
                                   "seconds": self.timing["catchup_s"]},
                                  timeout=120)
        sync_ms = round((time.perf_counter() - t0) * 1000, 1)
        self.metrics["catchup_old_new"] = {"response": sync, "elapsed_ms": sync_ms}
        passes = sync.get("result", {}).get("passes")
        self.book.check("old->new catch-up sync ran repeated passes",
                        status == 200 and isinstance(passes, int) and passes >= 1,
                        {"passes": passes, "elapsed_ms": sync_ms})

        # ---- switch to NEW; PID must stay identical ---------------------
        pid_before = self.pid_first
        t0 = time.perf_counter()
        status, sw = self.call("POST", "/admin/switch",
                               {"to": "new", "catchup_seconds": 0},
                               timeout=120)
        switch_ms = round((time.perf_counter() - t0) * 1000, 1)
        self.metrics["switch_old_new"] = {"response": sw, "elapsed_ms": switch_ms}
        self.book.check("switch old->new returned 200", status == 200,
                        {"status": status, "sw": sw})
        self.book.check("active side is now new", sw.get("switched_to") == "new", sw)
        self.book.check("directory PID unchanged across switch",
                        sw.get("pid") == pid_before,
                        {"pid_before": pid_before, "pid_after": sw.get("pid")})
        self.ids["cut_old_seq"] = sw.get("source_seq_after")
        self.ids["new_seq_after_switch"] = sw.get("target_seq_after")
        self.book.check("new sequence floor >= old HWM (no number collision)",
                        int(sw.get("target_seq_after", 0))
                        >= int(sw.get("source_seq_after", 0)), sw)

        # ---- SLA burst on the NEW side ---------------------------------
        sla_samples = self._sla_burst("new", run, burst=SLA_BURST)
        self.metrics["sla_burst_new"] = sla_samples
        self.book.check(f"all {SLA_BURST} compliant NEW requests returned 200",
                        sla_samples["ok_count"] == SLA_BURST, sla_samples)
        self.book.check(f"compliant requests succeeded within "
                        f"{self.args.sla_ms} ms (max)",
                        sla_samples["max_ms"] < self.args.sla_ms,
                        {k: sla_samples[k] for k in
                         ("min_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms")})
        self.ids["sla_new_nos"] = sla_samples["segment_nos"][:5]

        # ---- victim is visible on NEW as unsealed (synced) -------------
        status, hv_get = self.call("GET", f"/v1/segments/{h_no}")
        self.book.check("victim readable via NEW API and still unsealed",
                        status == 200 and hv_get.get("status") == "unsealed",
                        {"status": status, "body": hv_get})

        cons = self.consistency()
        old_h = self.admin_segment(cons, "old", h_no)
        new_h = self.admin_segment(cons, "new", h_no)
        old_drama = self.admin_volume(cons, "old", DRAMA_VOL)
        new_drama = self.admin_volume(cons, "new", DRAMA_VOL)
        self.book.check("victim replicated to NEW as unsealed",
                        new_h is not None and new_h["status"] == "unsealed", new_h)
        self.book.check("OLD drama quota still holds victim before cancel",
                        old_drama is not None
                        and int(old_drama["unsealed_bytes"]) == VICTIM_BYTES,
                        old_drama)
        self.book.check("NEW drama quota mirrored victim occupation",
                        new_drama is not None
                        and int(new_drama["unsealed_bytes"]) == VICTIM_BYTES,
                        new_drama)

        # ---- cancel the held segment via the NEW side -------------------
        status, cancel = self.call("POST", f"/v1/segments/{h_no}/cancel")
        self.metrics["victim_cancel"] = cancel
        self.book.check("cancel held victim via NEW -> 200 refunds 3MB",
                        status == 200 and cancel.get("status") == "cancelled"
                        and cancel.get("refunded_bytes") == VICTIM_BYTES
                        and cancel.get("idempotent") is False, cancel)
        fence = cancel.get("fence") or {}
        self.book.check("cancel fence propagated to OLD side",
                        fence.get("side") == "old"
                        and fence.get("outcome") in ("cancelled",
                                                      "already_cancelled"),
                        fence)
        status, cancel2 = self.call("POST", f"/v1/segments/{h_no}/cancel")
        self.book.check("repeat victim cancel via NEW is idempotent",
                        status == 200 and cancel2.get("idempotent") is True
                        and cancel2.get("refunded_bytes") == 0, cancel2)

        cons = self.consistency()
        old_h = self.admin_segment(cons, "old", h_no)
        new_h = self.admin_segment(cons, "new", h_no)
        old_drama = self.admin_volume(cons, "old", DRAMA_VOL)
        new_drama = self.admin_volume(cons, "new", DRAMA_VOL)
        self.book.check("OLD victim row is cancelled by fence (not sealed)",
                        old_h is not None and old_h["status"] == "cancelled", old_h)
        self.book.check("NEW victim row is cancelled",
                        new_h is not None and new_h["status"] == "cancelled", new_h)
        self.book.check("OLD drama quota released exactly by fence",
                        old_drama is not None
                        and int(old_drama["unsealed_bytes"]) == 0, old_drama)
        self.book.check("NEW drama quota released by cancel",
                        new_drama is not None
                        and int(new_drama["unsealed_bytes"]) == 0, new_drama)
        self.book.check("OLD quota counters internally consistent after fence",
                        not cons["old"]["counter_issues"],
                        cons["old"]["counter_issues"])

        pre_release_outcome = self.sealer_outcome("old", h_no)
        self.book.check("OLD sealer has not processed held victim before release",
                        pre_release_outcome is None,
                        {"outcome": pre_release_outcome})

        # ---- fill NEW drama quota with NEW segments to the exact limit --
        # Gate NEW queue delivery so the fill segments stay unsealed and the
        # quota-full / overflow assertions are deterministic.
        self.set_mq_paused("new", True)
        time.sleep(0.2)
        vol = self.api.request("GET", f"/v1/volumes/{DRAMA_VOL}")[1]
        self.book.check("NEW drama free quota is full 10MB after victim cancel",
                        int(vol.get("available_bytes", -1)) == DRAMA_QUOTA, vol)

        f1_rid = f"{run}-fill-1"
        f2_rid = f"{run}-fill-2"
        status, f1 = self.call("POST", "/v1/segments", {
            "request_id": f1_rid, "volume_id": DRAMA_VOL,
            "bytes": 4_000_000, "digest": sha256_hex(f1_rid)})
        status2, f2 = self.call("POST", "/v1/segments", {
            "request_id": f2_rid, "volume_id": DRAMA_VOL,
            "bytes": 6_000_000, "digest": sha256_hex(f2_rid)})
        f1_no, f2_no = f1.get("segment_no"), f2.get("segment_no")
        self.ids["fill_nos"] = [f1_no, f2_no]
        self.book.check("new fill segments (4MB+6MB) accepted",
                        status == 200 and status2 == 200
                        and isinstance(f1_no, int) and isinstance(f2_no, int),
                        {"f1": f1, "f2": f2})
        self.book.check("NEW segment numbers continue past OLD cut HWM",
                        isinstance(f1_no, int)
                        and f1_no > int(self.ids["cut_old_seq"])
                        and f2_no > f1_no,
                        {"cut_old_seq": self.ids["cut_old_seq"],
                         "f1": f1_no, "f2": f2_no})
        vol = self.api.request("GET", f"/v1/volumes/{DRAMA_VOL}")[1]
        self.book.check("NEW drama quota is fully occupied by new segments",
                        int(vol.get("unsealed_bytes")) == DRAMA_QUOTA
                        and int(vol.get("available_bytes")) == 0, vol)

        fill_over_rid = f"{run}-fill-over"
        status, over = self.call("POST", "/v1/segments", {
            "request_id": fill_over_rid, "volume_id": DRAMA_VOL,
            "bytes": 1, "digest": "fill-over"})
        fill_over_msgs = self.mq_request_messages("new", fill_over_rid)
        vol = self.api.request("GET", f"/v1/volumes/{DRAMA_VOL}")[1]
        self.book.check("fill overflow -> 409 quota_exceeded",
                        status == 409
                        and over.get("error") == "quota_exceeded",
                        {"status": status, "over": over})
        self.book.check("fill overflow leaves quota full (no occupation)",
                        int(vol.get("unsealed_bytes")) == DRAMA_QUOTA, vol)
        self.book.check("fill overflow enqueues no task",
                        fill_over_msgs == [], {"messages": fill_over_msgs})
        cons = self.consistency()
        self.book.check("overflow request has no segment record",
                        all(s["request_id"] != fill_over_rid
                            for s in cons["new"]["segments"]))

        # ---- release OLD queue: reopen delivery + release broker hold ---
        log.info("== phase 4: release OLD queue hold ==")
        self.set_mq_paused("old", False)
        status, rel = self.call("POST", "/admin/mq/release-hold", {
            "side": "old", "selector": {"request_id": victim_rid}})
        released = rel.get("released", [])
        self.book.check("old held victim task released exactly once",
                        status == 200 and len(released) == 1
                        and released[0]["payload"].get("segment_no") == h_no,
                        rel)

        # Victim must resolve as cancelled-skip in the OLD sealer.
        def victim_resolved_old() -> bool:
            return self.sealer_outcome("old", h_no) == "cancelled_skip"
        self.wait_until("OLD sealer resolved held victim as cancelled_skip",
                        victim_resolved_old,
                        timeout=self.timing["segment_timeout"])
        h_outcome = self.sealer_outcome("old", h_no)
        self.book.check("held victim never sealed on OLD (no revival)",
                        h_outcome == "cancelled_skip",
                        {"sealer_outcome": h_outcome})

        def victim_final_rows() -> bool:
            row = self.db_segment("old", h_no)
            return row is not None and row["status"] == "cancelled"
        self.wait_until("OLD victim row stays cancelled after queue drain",
                        victim_final_rows, timeout=self.timing["segment_timeout"])
        old_drama_after = self.db_volume("old", DRAMA_VOL)
        self.book.check("OLD drama unsealed bytes still 0 after release "
                        "(no double refund)",
                        old_drama_after is not None
                        and int(old_drama_after["unsealed_bytes"]) == 0,
                        old_drama_after)

        # The known un-cancelled keep batch must seal and refund on OLD.
        def keep_batch_sealed() -> bool:
            for no in keep_nos:
                row = self.db_segment("old", int(no))
                if row is None or row["status"] != "sealed":
                    return False
            return True
        self.wait_until("all keep-batch OLD segments sealed",
                        keep_batch_sealed,
                        timeout=self.timing["segment_timeout"])
        cons = self.consistency()
        keep_rows = [self.admin_segment(cons, "old", int(no))
                     for no in keep_nos]
        self.book.check("every un-cancelled keep segment sealed on OLD",
                        all(r and r["status"] == "sealed" for r in keep_rows),
                        {"sealed": sum(1 for r in keep_rows if r and
                                        r["status"] == "sealed"),
                         "total": len(keep_nos)})

        # Contract-suite paused-window tasks settle correctly too.
        self.wait_until("contract q-fill segments sealed on OLD",
                        lambda: self._old_contract_tasks_settled(
                            [self.ids.get("idem_no"), self.ids.get("qfill_no"),
                             self.ids.get("dupcancel_no")]),
                        timeout=self.timing["segment_timeout"])

        # NEW queue delivery reopens so the fill segments and SLA burst drain.
        self.set_mq_paused("new", False)

    def _sla_burst(self, side: str, run: str, burst: int) -> Dict[str, Any]:
        samples: List[float] = []
        nos: List[int] = []
        ok_count = 0
        errors: List[Any] = []

        def one(i: int) -> Tuple[int, float, Any]:
            rid = f"{run}-sla-{side}-{i}-{uuid4()}"
            body = {"request_id": rid, "volume_id": "vol-1",
                    "bytes": SLA_BYTES, "digest": sha256_hex(rid)}
            t0 = time.perf_counter()
            try:
                status, payload = self.api.request("POST", "/v1/segments",
                                                   body=body, timeout=10)
            except ConnectionError as exc:
                return 0, (time.perf_counter() - t0) * 1000, str(exc)
            ms = (time.perf_counter() - t0) * 1000
            return status, ms, payload

        with concurrent.futures.ThreadPoolExecutor(max_workers=burst) as pool:
            futs = [pool.submit(one, i) for i in range(burst)]
            for fut in concurrent.futures.as_completed(futs):
                status, ms, payload = fut.result()
                samples.append(ms)
                if status == 200 and isinstance(payload, dict) \
                        and isinstance(payload.get("segment_no"), int):
                    ok_count += 1
                    nos.append(payload["segment_no"])
                else:
                    errors.append({"status": status, "payload": payload})
        samples.sort()

        def pct(p: float) -> float:
            return round(samples[min(len(samples) - 1,
                                    int(round(p * (len(samples) - 1))))], 3) \
                if samples else 0.0
        return {"ok_count": ok_count, "burst": burst,
                "min_ms": round(samples[0], 3) if samples else 0,
                "p50_ms": pct(0.5), "p95_ms": pct(0.95),
                "p99_ms": pct(0.99),
                "max_ms": round(samples[-1], 3) if samples else 0,
                "segment_nos": sorted(nos), "errors": errors[:5]}

    # ------------------------------------------------------------- switch back
    def phase_switch_back_and_drain(self) -> None:
        log.info("== phase 5: switch back to OLD under load, then drain ==")
        run = self.run_id
        status, sync = self.call("POST", "/admin/sync", {
            "direction": "new->old",
            "seconds": self.timing["switchback_catchup"]}, timeout=120)
        self.metrics["catchup_new_old"] = sync
        self.book.check("new->old catch-up sync ok", status == 200,
                        {"status": status, "passes": sync.get("result", {})
                         .get("passes")})

        t0 = time.perf_counter()
        status, sw_back = self.call("POST", "/admin/switch",
                                    {"to": "old", "catchup_seconds": 0},
                                    timeout=120)
        self.metrics["switch_new_old"] = {"response": sw_back,
                                          "elapsed_ms": round(
                                              (time.perf_counter() - t0) * 1000, 1)}
        self.book.check("switch back to OLD -> 200", status == 200, sw_back)
        self.book.check("active side restored to old",
                        sw_back.get("switched_to") == "old", sw_back)
        self.book.check("directory PID still unchanged after switch-back",
                        sw_back.get("pid") == self.pid_first,
                        {"first": self.pid_first, "back": sw_back.get("pid")})
        self.ids["switchback_old_seq_after"] = sw_back.get("target_seq_after")

        sla_old = self._sla_burst("old", run, burst=SLA_BURST)
        self.metrics["sla_burst_old"] = sla_old
        self.book.check(f"all {SLA_BURST} switch-back OLD requests -> 200",
                        sla_old["ok_count"] == SLA_BURST, sla_old)
        self.book.check(f"switch-back compliant requests < "
                        f"{self.args.sla_ms} ms (max)",
                        sla_old["max_ms"] < self.args.sla_ms,
                        {k: sla_old[k] for k in
                         ("p50_ms", "p95_ms", "p99_ms", "max_ms")})
        if sla_old["segment_nos"]:
            self.book.check("post-switch-back OLD numbers continue sequence",
                            min(sla_old["segment_nos"])
                            > int(self.ids["switchback_old_seq_after"]),
                            {"seq_floor": self.ids["switchback_old_seq_after"],
                             "first_nos": sla_old["segment_nos"][:3]})

        time.sleep(self.timing["switchback_load"])
        self.stop_load()

        # Full drain of both independent queues.
        for side in ("old", "new"):
            def drained(side: str = side) -> bool:
                d = self.queue_depths(side)
                return d["ready_len"] == 0 and d["held_len"] == 0 \
                    and d["inflight_len"] == 0
            self.wait_until(f"{side} queue fully drained", drained,
                            timeout=self.timing["drain_timeout"])
            depths = self.queue_depths(side)
            self.metrics[f"final_depths_{side}"] = depths
            self.book.check(f"{side} queue empty after drain",
                            depths["ready_len"] == 0
                            and depths["held_len"] == 0
                            and depths["inflight_len"] == 0, depths)
            stats = self.sealer_stats(side)
            self.metrics[f"sealer_final_{side}"] = {
                "counters": stats.get("counters"),
                "paused": stats.get("paused")}
            self.book.check(f"{side} sealer not paused at end",
                            stats.get("paused") is False,
                            stats.get("paused"))

        # Fixed-point bidirectional reconciliation.
        status, rec = self.call("POST", "/admin/reconcile",
                                {"max_rounds": 12}, timeout=240)
        self.metrics["reconcile"] = {k: v for k, v in rec.items()
                                     if k not in ("old", "new")}
        self.book.check("reconcile reached equality", rec.get("equal") is True,
                        {"rounds": rec.get("rounds"),
                         "changes": rec.get("changes_applied"),
                         "volume_diffs": rec.get("volume_diffs"),
                         "segment_diffs": rec.get("segment_diffs")[:10],
                         "merge_conflicts": rec.get("merge_conflicts")})

        cons = self.consistency()
        self.metrics["consistency_final"] = {
            "equal": cons["equal"], "counts": cons["counts"],
            "volume_diffs": cons["volume_diffs"],
            "segment_diffs": cons["segment_diffs"][:20],
            "old_seq": cons["old"]["seq"], "new_seq": cons["new"]["seq"],
            "old_volumes": cons["old"]["volumes"],
            "new_volumes": cons["new"]["volumes"],
        }
        self.book.check("FINAL: both DBs per-volume unsealed bytes identical",
                        not cons["volume_diffs"], cons["volume_diffs"][:10])
        self.book.check("FINAL: both DBs all segment records identical",
                        not cons["segment_diffs"],
                        [d for d in cons["segment_diffs"] if d.get("field")][:10])
        self.book.check("FINAL: no quota counter integrity issues on either DB",
                        not cons["old"]["counter_issues"]
                        and not cons["new"]["counter_issues"],
                        {"old": cons["old"]["counter_issues"],
                         "new": cons["new"]["counter_issues"]})
        self.book.check("FINAL: segment counts match",
                        cons["counts"]["old_segments"]
                        == cons["counts"]["new_segments"], cons["counts"])
        self.book.check("FINAL: sequence high-water marks agree and cover max no",
                        cons["old"]["seq"] == cons["new"]["seq"]
                        and cons["old"]["seq"]
                        >= max((s["segment_no"] for s in cons["old"]["segments"]),
                               default=0),
                        {"old_seq": cons["old"]["seq"],
                         "new_seq": cons["new"]["seq"]})

        # Targeted final-state invariants for the drama.
        h_no = self.ids.get("h_no")
        oh = self.admin_segment(cons, "old", h_no)
        nh = self.admin_segment(cons, "new", h_no)
        self.book.check("FINAL victim cancelled on BOTH databases",
                        oh and nh and oh["status"] == "cancelled"
                        and nh["status"] == "cancelled",
                        {"old": oh and oh["status"], "new": nh and nh["status"]})
        for no in self.ids.get("fill_nos", []):
            orow = self.admin_segment(cons, "old", no)
            nrow = self.admin_segment(cons, "new", no)
            self.book.check(f"FINAL fill segment {no} identical/sealed",
                            orow and nrow and orow["status"] == "sealed"
                            and nrow["status"] == "sealed"
                            and orow == nrow,
                            {"old": orow and orow["status"],
                             "new": nrow and nrow["status"]})
        for no in self.ids.get("keep_nos", []):
            orow = self.admin_segment(cons, "old", no)
            nrow = self.admin_segment(cons, "new", no)
            self.book.check(f"FINAL keep segment {no} sealed on both",
                            orow and nrow and orow["status"] == "sealed"
                            and nrow["status"] == "sealed",
                            {"old": orow and orow["status"],
                             "new": nrow and nrow["status"]})

        status, health = self.call("GET", "/healthz")
        self.pid_last = health.get("pid")
        self.book.check("final directory PID equals initial PID",
                        self.pid_last == self.pid_first,
                        {"first": self.pid_first, "last": self.pid_last})
        _, state = self.call("GET", "/admin/state")
        self.book.check("exactly two switch records (old->new, new->old)",
                        state.get("switch_count") == 2,
                        {"switch_count": state.get("switch_count")})

    # ------------------------------------------------------------- report
    def write_reports(self) -> Tuple[str, str, bool]:
        finished = time.time()
        passed = not self.book.failed
        report = {
            "run_id": self.run_id,
            "base_url": self.args.base_url,
            "started_at": time.strftime("%Y-%m-%d %H:%M:%S",
                                        time.localtime(self.started)),
            "finished_at": time.strftime("%Y-%m-%d %H:%M:%S",
                                         time.localtime(finished)),
            "duration_s": round(finished - self.started, 2),
            "environment": {
                "python": sys.version.split()[0],
                "platform": sys.platform,
                "pid_first": getattr(self, "pid_first", None),
                "pid_last": getattr(self, "pid_last", None),
            },
            "sla_ms": self.args.sla_ms,
            "passed": passed,
            "checks_total": len(self.book.checks),
            "checks_passed": sum(1 for c in self.book.checks if c["ok"]),
            "checks_failed": len(self.book.failed),
            "ids": self.ids,
            "metrics": self.metrics,
            "checks": self.book.checks,
        }
        json_path = os.path.join(self.report_dir,
                                 f"scenario-report-{self.run_id}.json")
        atomic_write_json(json_path, report)
        latest = os.path.join(self.report_dir, "scenario-report-latest.json")
        atomic_write_json(latest, report)

        md_path = os.path.join(self.report_dir,
                               f"VERIFICATION-{self.run_id}.md")
        lines = [
            f"# Hot-segment cutover verification — {self.run_id}",
            "",
            f"- Result: **{'PASS' if passed else 'FAIL'}** "
            f"({report['checks_passed']}/{report['checks_total']} checks passed)",
            f"- Base URL: `{self.args.base_url}`",
            f"- Duration: {report['duration_s']}s; Python {report['environment']['python']} on {report['environment']['platform']}",
            f"- Directory PID: {report['environment']['pid_first']} → "
            f"{report['environment']['pid_last']} (must be identical)",
            f"- SLA threshold: {self.args.sla_ms} ms for compliant requests",
            "",
            "## Key measurements",
            "",
        ]
        for key in ("sla_burst_new", "sla_burst_old"):
            m = self.metrics.get(key)
            if m:
                lines.append(
                    f"- {key}: ok={m['ok_count']}/{m['burst']} "
                    f"p50={m['p50_ms']}ms p95={m['p95_ms']}ms "
                    f"p99={m['p99_ms']}ms max={m['max_ms']}ms")
        lg = self.load_report or self.metrics.get("loadgen")
        if lg:
            lat = lg.get("latency_ms", {})
            lines.append(
                f"- loadgen: actions={lg.get('actions')} "
                f"http={lg.get('http_status')} "
                f"retry_matches={lg.get('retry_matches')} "
                f"mismatches={lg.get('retry_mismatches')} "
                f"latency p50={lat.get('p50')}ms p95={lat.get('p95')}ms "
                f"p99={lat.get('p99')}ms max={lat.get('max')}ms")
        cons = self.metrics.get("consistency_final", {})
        if cons:
            lines.append(
                f"- final consistency: equal={cons.get('equal')} "
                f"counts={cons.get('counts')} seq "
                f"old={cons.get('old_seq')} new={cons.get('new_seq')}")
            for vol in cons.get("old_volumes", []):
                lines.append(
                    f"  - volume `{vol['volume_id']}` quota={vol['quota_bytes']} "
                    f"unsealed(old)={vol['unsealed_bytes']}")
            new_vols = {v["volume_id"]: v for v in cons.get("new_volumes", [])}
            for vol in cons.get("old_volumes", []):
                nv = new_vols.get(vol["volume_id"], {})
                lines.append(
                    f"    - new side unsealed={nv.get('unsealed_bytes')} "
                    f"match={nv.get('unsealed_bytes') == vol['unsealed_bytes']}")
        lines += ["", "## Checks", "",
                  "| # | Check | Result | Detail |",
                  "|---|-------|--------|--------|"]
        for i, c in enumerate(self.book.checks, 1):
            detail = str(c["detail"]).replace("|", "\\|").replace("\n", " ")
            if len(detail) > 220:
                detail = detail[:217] + "..."
            lines.append(f"| {i} | {c['name']} | "
                         f"{'✅ PASS' if c['ok'] else '❌ FAIL'} | {detail} |")
        with open(md_path, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
        # Stable pointer to the newest markdown.
        latest_md = os.path.join(self.report_dir, "VERIFICATION-latest.md")
        with open(latest_md, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
        log.info("reports written: %s , %s", json_path, md_path)
        return json_path, md_path, passed

    # ------------------------------------------------------------- main run
    def run(self) -> int:
        try:
            self.phase_preflight()
            self.phase_seed()
            self.phase_contract_suite()
            self.start_load()
            self.phase_cutover_drama()
            self.phase_switch_back_and_drain()
        except Exception as exc:  # noqa: BLE001
            log.exception("scenario aborted: %s", exc)
            self.book.check("scenario completed without abort", False,
                            f"{type(exc).__name__}: {exc}")
            try:
                self.stop_load()
            except Exception:  # noqa: BLE001
                pass
        finally:
            try:
                if self.load_proc is not None and self.load_proc.poll() is None:
                    self.stop_load()
            except Exception:  # noqa: BLE001
                pass
            json_path, md_path, passed = self.write_reports()
        print("\n" + "=" * 78)
        print(f"SCENARIO RESULT: {'PASS' if passed else 'FAIL'} "
              f"({sum(1 for c in self.book.checks if c['ok'])}/"
              f"{len(self.book.checks)} checks)")
        print(f"JSON report: {json_path}")
        print(f"Markdown:    {md_path}")
        if not passed:
            print("Failed checks:")
            for c in self.book.failed:
                print(f"  - {c['name']}: {c['detail']}")
        print("=" * 78)
        return 0 if passed else 1

    def phase_seed(self) -> None:
        log.info("== phase 1b: seed OLD volumes and hot segments ==")
        run = self.run_id
        seed_body = {
            "side": "old",
            "request_prefix": run,
            "volumes": [
                {
                    # Large load volumes: the background stress workload and
                    # the SLA bursts share these; their quotas are deliberately
                    # far above any plausible in-flight occupation so quota
                    # arithmetic never interferes with the dedicated drama
                    # volumes (vol-drama / vol-q), which use exact small quotas.
                    "volume_id": "vol-1",
                    "quota_bytes": 2_000_000_000,
                    "segments": [
                        {"request_id": "seed-v1-a", "bytes": 1_000_000,
                         "digest": sha256_hex("seed-v1-a"), "enqueue": True},
                        {"request_id": "seed-v1-b", "bytes": 2_000_000,
                         "digest": sha256_hex("seed-v1-b"), "enqueue": True},
                        {"request_id": "seed-v1-c", "bytes": 3_000_000,
                         "digest": sha256_hex("seed-v1-c"), "enqueue": True},
                    ],
                },
                {
                    "volume_id": "vol-2",
                    "quota_bytes": 1_000_000_000,
                    "segments": [
                        {"request_id": "seed-v2-a", "bytes": 1_200_000,
                         "digest": sha256_hex("seed-v2-a"), "enqueue": False},
                        {"request_id": "seed-v2-b", "bytes": 1_300_000,
                         "digest": sha256_hex("seed-v2-b"), "enqueue": False},
                    ],
                },
                {"volume_id": DRAMA_VOL, "quota_bytes": DRAMA_QUOTA,
                 "segments": []},
                {"volume_id": QUOTA_VOL, "quota_bytes": 1_000_000,
                 "segments": []},
            ],
        }
        status, seed = self.expect("seed OLD volumes + hot segments",
                                   "POST", "/admin/seed", seed_body, 200)
        self.metrics["seed"] = {
            "segments_created": seed.get("segments_created"),
            "enqueued": seed.get("enqueued"),
        }
        self.book.check("seed created 5 segments and enqueued 3",
                        seed.get("segments_created") == 5
                        and seed.get("enqueued") == 3,
                        {"created": seed.get("segments_created"),
                         "enqueued": seed.get("enqueued")})

        # Wait for the three enqueued seed tasks to seal before the suite.
        def seeds_drained() -> bool:
            d = self.queue_depths("old")
            stats = self.sealer_stats("old")
            return (d["ready_len"] == 0 and d["inflight_len"] == 0
                    and stats["counters"].get("sealed", 0) >= 3)
        self.wait_until("enqueued seed segments sealed on OLD", seeds_drained,
                        timeout=15.0)
        cons = self.consistency()
        v2 = self.admin_volume(cons, "old", "vol-2")
        self.book.check("non-enqueued vol-2 hot segments occupy 2.5MB",
                        v2 is not None and int(v2["unsealed_bytes"]) == 2_500_000,
                        v2)


def uuid4() -> str:
    import uuid
    return uuid.uuid4().hex[:8]


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    p = argparse.ArgumentParser(description="Hot-segment cutover acceptance scenario")
    p.add_argument("--base-url",
                   default=os.environ.get("HOTSEG_API_BASE",
                                          "http://127.0.0.1:18080"))
    p.add_argument("--report-dir",
                   default=os.environ.get("HOTSEG_REPORT_DIR",
                                          os.path.join(repo_root, "results")))
    p.add_argument("--runtime-dir", default="",
                   help="dir for loadgen status/logs (defaults to report dir)")
    p.add_argument("--run-id", default="")
    p.add_argument("--quick", action="store_true",
                   help="shortened timing for smoke runs")
    p.add_argument("--load-concurrency", type=int, default=10)
    p.add_argument("--sla-ms", type=float, default=300.0)
    return p.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    if not args.run_id:
        args.run_id = "scn-" + time.strftime("%Y%m%d-%H%M%S")
    if not args.runtime_dir:
        args.runtime_dir = args.report_dir
    scenario = Scenario(args)
    return scenario.run()


if __name__ == "__main__":
    raise SystemExit(main())
