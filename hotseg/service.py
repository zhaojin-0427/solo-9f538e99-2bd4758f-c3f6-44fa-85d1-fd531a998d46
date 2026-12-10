"""Directory service: the single PID that owns client traffic routing and
orchestrates old/new database + queue cutover.

The process stays alive across every switch (the HTTP server is never
restarted); ``active`` is an in-process routing pointer flipped under a
write barrier after catch-up replication.  The service holds independent
handles to BOTH sides so it can (a) replicate during catch-up and
(b) propagate cancel fences to the inactive side.
"""

from __future__ import annotations

import os
import threading
import time
from typing import Any, Dict, Optional

from . import QUEUE_NAME
from .db import (
    RequestConflictError,
    SegmentAlreadySealedError,
    SegmentNotFoundError,
    Store,
    StoreError,
    UnknownVolumeError,
    QuotaExceededError,
)
from .mq_client import MQClient, MQError
from .sync import build_consistency, catch_up, reconcile, replicate_pass
from .util import HttpClient, get_logger
from .validate import ClientValidationError, parse_create_body, parse_segment_no

log = get_logger("directory")

SIDES = ("old", "new")


class ServiceError(Exception):
    def __init__(self, status: int, code: str, message: str,
                 extra: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra or {}


class DirectoryService:
    def __init__(self, *, old_db: str, new_db: str,
                 old_mq: str, new_mq: str,
                 sealer_admin: Optional[Dict[str, str]] = None):
        self.pid = os.getpid()
        self.started_at = time.time()
        self.stores: Dict[str, Store] = {
            "old": Store(old_db, "old"),
            "new": Store(new_db, "new"),
        }
        old_host, old_port = self._split_addr(old_mq)
        new_host, new_port = self._split_addr(new_mq)
        self.mqs: Dict[str, MQClient] = {
            "old": MQClient(old_host, old_port),
            "new": MQClient(new_host, new_port),
        }
        self.sealer_admin = sealer_admin or {}
        self.sealer_http = {
            side: HttpClient(url, timeout=8.0)
            for side, url in self.sealer_admin.items()
        }
        self.active = "old"
        # Serializes client write transactions with the switch barrier so the
        # final catch-up pass cannot miss a committed sequence allocation.
        self.write_lock = threading.RLock()
        self.switch_history = []

    @staticmethod
    def _split_addr(addr: str):
        if ":" not in addr:
            raise ValueError(f"expected host:port, got {addr!r}")
        host, port_s = addr.rsplit(":", 1)
        return host, int(port_s)

    # ------------------------------------------------------------- introspection
    def state(self) -> Dict[str, Any]:
        sides = {}
        for side in SIDES:
            store = self.stores[side]
            mq = self.mqs[side]
            sides[side] = {
                "db_path": store.path,
                "segment_seq": store.get_seq(),
                "mq": f"{mq.host}:{mq.port}",
                "mq_reachable": mq.ping(),
                "volumes": len(store.list_volumes()),
                "segments": len(store.list_segments()),
            }
        return {
            "pid": self.pid,
            "active_side": self.active,
            "uptime_seconds": round(time.time() - self.started_at, 3),
            "sides": sides,
            "switch_count": len(self.switch_history),
        }

    def health(self) -> Dict[str, Any]:
        return {"ok": True, "pid": self.pid, "active_side": self.active}

    def _resolve_side(self, side: str) -> str:
        if side not in SIDES:
            raise ServiceError(422, "invalid_side",
                               f"side must be one of {SIDES}, got {side!r}")
        return side

    # ------------------------------------------------------------- client API
    def create_segment(self, body: Any) -> Dict[str, Any]:
        try:
            request_id, volume_id, num_bytes, digest = parse_create_body(body)
        except ClientValidationError as exc:
            raise ServiceError(422, exc.code, exc.message) from exc

        # The barrier lock only covers routing + the database transaction.
        # MQ publishing happens after commit/lock release: the switch barrier
        # only needs every committed sequence allocation to be replicated, and
        # publishing outside the lock keeps the SLA path free of broker fsync
        # contention from unrelated transactions.
        with self.write_lock:
            side = self.active
            store = self.stores[side]
            try:
                outcome = store.create_segment(
                    request_id=request_id, volume_id=volume_id,
                    num_bytes=num_bytes, digest=digest)
            except UnknownVolumeError as exc:
                raise ServiceError(422, exc.code, str(exc)) from exc
            except QuotaExceededError as exc:
                raise ServiceError(409, exc.code, str(exc)) from exc
            except RequestConflictError as exc:
                raise ServiceError(409, exc.code, str(exc)) from exc
            except StoreError as exc:
                raise ServiceError(exc.status, exc.code, str(exc)) from exc
            response = outcome["response"]
            replayed = outcome["replay"]

        if not replayed:
            message = {
                "segment_no": response["segment_no"],
                "request_id": request_id,
                "volume_id": volume_id,
                "bytes": num_bytes,
                "digest": digest,
                "created_at": time.time(),
            }
            self._publish_with_retry(side, message)
        return {
            "body": response,
            "headers": {"X-Idempotent-Replay": "1" if replayed else "0",
                        "X-Served-By": f"hotseg-api-pid-{self.pid}",
                        "X-Side": side},
        }

    def _publish_with_retry(self, side: str, message: Dict[str, Any],
                            attempts: int = 4) -> None:
        last: Optional[Exception] = None
        for attempt in range(attempts):
            try:
                self.mqs[side].publish(message, QUEUE_NAME)
                return
            except MQError as exc:
                last = exc
                log.warning("publish to %s mq failed (attempt %d): %s",
                            side, attempt + 1, exc)
                time.sleep(0.05 * (attempt + 1))
        raise ServiceError(503, "queue_unavailable",
                           f"segment {message.get('segment_no')} committed but "
                           f"could not be enqueued to {side}: {last}")

    def get_segment(self, raw_no: Any) -> Dict[str, Any]:
        try:
            segment_no = parse_segment_no(raw_no)
        except ClientValidationError as exc:
            raise ServiceError(422, exc.code, exc.message) from exc
        seg = self.stores[self.active].get_segment(segment_no)
        if seg is None:
            raise ServiceError(404, "segment_not_found",
                               f"unknown segment {segment_no} on active side "
                               f"{self.active!r}")
        return {"body": seg, "headers": {"X-Side": self.active}}

    def cancel_segment(self, raw_no: Any) -> Dict[str, Any]:
        try:
            segment_no = parse_segment_no(raw_no)
        except ClientValidationError as exc:
            raise ServiceError(422, exc.code, exc.message) from exc

        with self.write_lock:
            side = self.active
            store = self.stores[side]
            try:
                result = store.cancel_segment(segment_no)
            except SegmentNotFoundError as exc:
                raise ServiceError(404, exc.code, str(exc)) from exc
            except SegmentAlreadySealedError as exc:
                raise ServiceError(409, exc.code, str(exc)) from exc
            except StoreError as exc:
                raise ServiceError(exc.status, exc.code, str(exc)) from exc

        # Cross-side fence propagation happens after the active transaction
        # commits and leaves the barrier critical section; the conditional
        # cancel on the inactive store is itself exactly-once safe.
        fence: Optional[Dict[str, Any]] = None
        if not result.get("idempotent"):
            other = "new" if side == "old" else "old"
            try:
                fence_result = self.stores[other].cancel_segment(segment_no)
                fence = {
                    "side": other,
                    "outcome": "cancelled" if not fence_result.get("idempotent")
                    else "already_cancelled",
                    "refunded_bytes": fence_result.get("refunded_bytes", 0),
                }
            except SegmentAlreadySealedError:
                # The inactive-side sealer won the race and physically
                # sealed the task; reconcile converges the records.
                fence = {"side": other, "outcome": "already_sealed"}
            except SegmentNotFoundError:
                fence = {"side": other, "outcome": "missing"}
            except Exception as exc:  # noqa: BLE001
                fence = {"side": other, "outcome": "error", "error": str(exc)}
                log.error("fence propagation to %s failed: %s", other, exc)

        body = dict(result)
        body["fence"] = fence
        return {"body": body,
                "headers": {"X-Side": side, "X-Fence":
                            fence["outcome"] if fence else "n/a"}}

    def get_volume(self, raw_vid: Any) -> Dict[str, Any]:
        volume_id = str(raw_vid)
        vol = self.stores[self.active].get_volume(volume_id)
        if vol is None:
            raise ServiceError(422, "unknown_volume",
                                f"unknown volume {volume_id!r}")
        body = dict(vol)
        body["available_bytes"] = int(vol["quota_bytes"]) - int(vol["unsealed_bytes"])
        body["side"] = self.active
        return {"body": body, "headers": {"X-Side": self.active}}

    # ------------------------------------------------------------- admin/seed
    def admin_seed(self, payload: Any) -> Dict[str, Any]:
        if not isinstance(payload, dict):
            raise ServiceError(422, "invalid_payload", "body must be an object")
        side = self._resolve_side(payload.get("side", "old"))
        prefix = str(payload.get("request_prefix", "seed"))
        volumes = payload.get("volumes")
        if not isinstance(volumes, list) or not volumes:
            raise ServiceError(422, "invalid_payload",
                                "volumes must be a non-empty list")
        store = self.stores[side]
        summary = {"side": side, "volumes": [], "segments_created": 0,
                   "segments_replayed": 0, "enqueued": 0}
        for vspec in volumes:
            if not isinstance(vspec, dict):
                raise ServiceError(422, "invalid_payload", "volume spec must be object")
            vid = vspec.get("volume_id")
            quota = vspec.get("quota_bytes")
            if not isinstance(vid, str) or not vid.strip():
                raise ServiceError(422, "invalid_payload", "volume_id required")
            if not isinstance(quota, int) or isinstance(quota, bool) or quota <= 0:
                raise ServiceError(422, "invalid_payload",
                                   "quota_bytes must be positive integer")
            store.ensure_volume(vid, quota)
            vinfo = {"volume_id": vid, "quota_bytes": quota, "segments": []}
            for sspec in vspec.get("segments", []) or []:
                rid = sspec.get("request_id")
                if not isinstance(rid, str) or not rid.strip():
                    raise ServiceError(422, "invalid_payload",
                                        "seed segment request_id required")
                rid = f"{prefix}-{rid}" if not rid.startswith(prefix + "-") else rid
                num_bytes = sspec.get("bytes")
                digest = sspec.get("digest", f"seed-digest-{rid}")
                if not isinstance(num_bytes, int) or isinstance(num_bytes, bool) \
                        or num_bytes <= 0:
                    raise ServiceError(422, "invalid_payload",
                                        "seed bytes must be positive integer")
                outcome = store.create_segment(
                    request_id=rid, volume_id=vid, num_bytes=num_bytes,
                    digest=str(digest))
                resp = outcome["response"]
                entry = {"request_id": rid, **resp,
                         "replay": outcome["replay"]}
                if outcome["replay"]:
                    summary["segments_replayed"] += 1
                else:
                    summary["segments_created"] += 1
                    if sspec.get("enqueue", True):
                        self._publish_with_retry(side, {
                            "segment_no": resp["segment_no"],
                            "request_id": rid, "volume_id": vid,
                            "bytes": num_bytes, "digest": digest,
                            "created_at": time.time(), "seed": True,
                        })
                        summary["enqueued"] += 1
                vinfo["segments"].append(entry)
            summary["volumes"].append(vinfo)
        summary["volume_state"] = [v for v in store.list_volumes()
                                   if v["volume_id"] in
                                   {v["volume_id"] for v in summary["volumes"]}]
        return summary

    # ------------------------------------------------------------- cutover ops
    def admin_sync(self, payload: Any) -> Dict[str, Any]:
        direction = (payload or {}).get("direction", "old->new")
        seconds = float((payload or {}).get("seconds", 0.5))
        if direction == "old->new":
            result = catch_up(self.stores["old"], self.stores["new"], seconds)
        elif direction == "new->old":
            result = catch_up(self.stores["new"], self.stores["old"], seconds)
        elif direction == "both":
            result = {
                "old_to_new": catch_up(self.stores["old"], self.stores["new"], seconds),
                "new_to_old": catch_up(self.stores["new"], self.stores["old"], seconds),
            }
        else:
            raise ServiceError(422, "invalid_direction",
                               "direction must be old->new, new->old or both")
        return {"direction": direction, "result": result, "pid": self.pid}

    def switch(self, payload: Any) -> Dict[str, Any]:
        payload = payload or {}
        target = self._resolve_side(payload.get("to", "new"))
        catchup_seconds = float(payload.get("catchup_seconds", 0.0))
        started = time.perf_counter()
        source = self.active
        pre_seq = self.stores[source].get_seq()

        catchup_info = None
        if source != target and catchup_seconds > 0:
            catchup_info = catch_up(self.stores[source], self.stores[target],
                                    catchup_seconds)

        barrier_pass = None
        with self.write_lock:
            if source != target:
                # Final barrier pass: every client write that committed on the
                # source before we acquired the lock is now replicated, and the
                # destination sequence floor is advanced past the source HWM.
                barrier_pass = replicate_pass(
                    self.stores[source], self.stores[target])
                self.stores[target].set_seq_floor(
                    max(pre_seq, self.stores[source].get_seq(),
                        barrier_pass["seq_floor"]))
                self.active = target
            record = {
                "at": time.time(), "from": source, "to": target,
                "pid": self.pid,
            }
            self.switch_history.append(record)

        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
        log.info("switch %s -> %s (pid=%s, %.1f ms)", source, target,
                 self.pid, elapsed_ms)
        return {
            "switched_from": source,
            "switched_to": self.active,
            "pid": self.pid,
            "elapsed_ms": elapsed_ms,
            "catchup": catchup_info,
            "barrier_pass": barrier_pass,
            "source_seq_before": pre_seq,
            "source_seq_after": self.stores[source].get_seq(),
            "target_seq_after": self.stores[target].get_seq(),
            "active_side": self.active,
        }

    def admin_reconcile(self, payload: Any) -> Dict[str, Any]:
        max_rounds = int((payload or {}).get("max_rounds", 8))
        return reconcile(self.stores, max_rounds=max_rounds)

    def consistency(self) -> Dict[str, Any]:
        return build_consistency(self.stores)

    def admin_get_segment(self, side: str, segment_no: int) -> Optional[Dict[str, Any]]:
        side = self._resolve_side(side)
        return self.stores[side].get_segment(segment_no)

    def admin_get_volume(self, side: str, volume_id: str) -> Optional[Dict[str, Any]]:
        side = self._resolve_side(side)
        return self.stores[side].get_volume(volume_id)

    # --------------------------------------------------------- MQ/sealer proxy
    def mq_stats(self, side: str) -> Dict[str, Any]:
        side = self._resolve_side(side)
        return self.mqs[side].stats()

    def mq_hold_add(self, side: str, match: Dict[str, Any]) -> Dict[str, Any]:
        side = self._resolve_side(side)
        return self.mqs[side].add_hold_rule(match)

    def mq_hold_status(self, side: str) -> Dict[str, Any]:
        side = self._resolve_side(side)
        return self.mqs[side].hold_status()

    def mq_hold_release(self, side: str, selector: Dict[str, Any]) -> Dict[str, Any]:
        side = self._resolve_side(side)
        released = self.mqs[side].release_hold(selector or {})
        return {"released": released}

    def mq_inspect(self, side: str, request_id: Optional[str] = None,
                   segment_no: Optional[int] = None) -> Dict[str, Any]:
        side = self._resolve_side(side)
        return self.mqs[side].inspect(request_id=request_id, segment_no=segment_no)

    def mq_set_paused(self, side: str, paused: bool) -> Dict[str, Any]:
        side = self._resolve_side(side)
        return self.mqs[side].set_queue_paused(paused)

    def sealer_control(self, side: str, body: Dict[str, Any]) -> Dict[str, Any]:
        side = self._resolve_side(side)
        client = self.sealer_http.get(side)
        if client is None:
            raise ServiceError(503, "sealer_admin_unconfigured",
                               f"sealer admin URL for {side} not configured")
        status, payload = client.request("POST", "/control", body=body, timeout=8)
        if status != 200 or not isinstance(payload, dict):
            raise ServiceError(502, "sealer_control_failed",
                                f"sealer {side} returned {status}: {payload!r}")
        return payload

    def sealer_stats(self, side: str) -> Dict[str, Any]:
        side = self._resolve_side(side)
        client = self.sealer_http.get(side)
        if client is None:
            raise ServiceError(503, "sealer_admin_unconfigured",
                               f"sealer admin URL for {side} not configured")
        status, payload = client.request("GET", "/stats", timeout=8)
        if status != 200 or not isinstance(payload, dict):
            raise ServiceError(502, "sealer_stats_failed",
                                f"sealer {side} returned {status}: {payload!r}")
        return payload

    def sealer_outcome(self, side: str, segment_no: int) -> Dict[str, Any]:
        side = self._resolve_side(side)
        client = self.sealer_http.get(side)
        if client is None:
            raise ServiceError(503, "sealer_admin_unconfigured",
                               f"sealer admin URL for {side} not configured")
        status, payload = client.request(
            "GET", f"/outcome?segment_no={int(segment_no)}", timeout=8)
        if status != 200 or not isinstance(payload, dict):
            raise ServiceError(502, "sealer_outcome_failed",
                                f"sealer {side} returned {status}: {payload!r}")
        return payload
