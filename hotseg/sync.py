"""Catch-up replication and bidirectional reconciliation between the two
independent databases.

Cutover protocol
----------------
* While side A is active, repeated idempotent ``replicate_pass`` runs
  A -> B (the "catch-up / 追平" window).  The destination sequence floor is
  advanced to the source high-water mark so the post-switch allocator can
  never hand out a colliding segment number.
* The switch endpoint takes the service write barrier and runs one final
  pass before flipping the routing pointer.
* After queues drain, ``reconcile`` merges both directions with a monotonic
  status policy and rebuilds quota counters from segment rows, yielding the
  exact per-volume unsealed bytes and identical segment records required by
  the acceptance scenario.
"""

from __future__ import annotations

import time
from typing import Any, Dict, List, Tuple

from .db import STATUS_RANK, Store


def _signature(store: Store) -> Dict[str, Any]:
    return {
        "seq": store.get_seq(),
        "volumes": sorted(
            (v["volume_id"], int(v["quota_bytes"]), int(v["unsealed_bytes"]))
            for v in store.list_volumes()
        ),
        "segments": sorted(
            (
                int(s["segment_no"]), s["volume_id"], s["request_id"],
                int(s["bytes"]), s["digest"], s["status"],
            )
            for s in store.list_segments()
        ),
    }


def replicate_pass(src: Store, dst: Store) -> Dict[str, int]:
    """Copy all volumes / request log / segment rows src -> dst idempotently.

    Segment lifecycle status is merged monotonically (never downgraded): a
    destination row that has already reached a more advanced state (e.g. the
    inactive side's sealer sealed a task after the source replica's snapshot)
    must not be regressed by a stale source row.  This is the core protection
    against in-flight segments being lost or reprocessed during cutover.
    """
    src_volumes = src.list_volumes()
    src_segments = src.list_segments()
    src_requests = src.list_request_log()
    src_seq = src.get_seq()
    src_max_no = max((int(s["segment_no"]) for s in src_segments), default=0)
    merged = 0
    skipped_advanced = 0

    with dst.connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for vol in src_volumes:
            dst.upsert_volume_row(conn, vol)
        for req in src_requests:
            dst.upsert_request_row(conn, req)
        for seg in src_segments:
            existing = conn.execute(
                "SELECT status FROM segments WHERE segment_no=?",
                (int(seg["segment_no"]),)).fetchone()
            if existing is not None and STATUS_RANK.get(existing["status"], 0) \
                    > STATUS_RANK.get(seg["status"], 0):
                # Local lifecycle outcome is more advanced; keep it.
                skipped_advanced += 1
                continue
            dst.upsert_segment_row(conn, seg)
            merged += 1
        floor = max(src_seq, src_max_no)
        conn.execute("UPDATE meta SET value = MAX(value, ?) WHERE key='segment_seq'",
                     (floor,))
        dst.recompute_counters(conn)
        conn.execute("COMMIT")

    return {
        "volumes_copied": len(src_volumes),
        "segments_copied": len(src_segments),
        "segments_merged": merged,
        "segments_skipped_advanced": skipped_advanced,
        "requests_copied": len(src_requests),
        "seq_floor": floor,
    }


def catch_up(src: Store, dst: Store, budget_seconds: float,
             poll_interval: float = 0.1) -> Dict[str, Any]:
    """Run repeated full idempotent passes for ``budget_seconds``."""
    deadline = time.monotonic() + max(0.0, budget_seconds)
    passes = 0
    last: Dict[str, int] = {}
    while True:
        last = replicate_pass(src, dst)
        passes += 1
        if time.monotonic() >= deadline:
            break
        time.sleep(poll_interval)
    dst_seq = dst.get_seq()
    return {
        "passes": passes,
        "budget_seconds": budget_seconds,
        "last_pass": last,
        "dst_seq": dst_seq,
    }


def _canonical_segment(a: Dict[str, Any], b: Dict[str, Any]) -> Dict[str, Any]:
    """Merge two rows for the same segment_no into the canonical record."""
    base = dict(a) if STATUS_RANK.get(a["status"], 0) >= STATUS_RANK.get(b["status"], 0) else dict(b)
    # Keep the most advanced terminal status.
    if STATUS_RANK.get(b["status"], 0) > STATUS_RANK.get(base["status"], 0):
        base = dict(b)
    # Preserve any timestamps present on either side.
    for key in ("created_at", "sealed_at", "cancelled_at", "updated_at"):
        candidates = [x.get(key) for x in (a, b) if x.get(key)]
        if candidates:
            base[key] = max(candidates) if key != "created_at" else min(candidates)
    return base


def reconcile(stores: Dict[str, Store], max_rounds: int = 8) -> Dict[str, Any]:
    """Bidirectional merge to a fixed point; rebuild counters on both sides."""
    old = stores["old"]
    new = stores["new"]
    rounds = 0
    changes_total = 0
    conflicts: List[Dict[str, Any]] = []

    for rounds in range(1, max_rounds + 1):
        old_segs = {int(s["segment_no"]): s for s in old.list_segments()}
        new_segs = {int(s["segment_no"]): s for s in new.list_segments()}

        old_writes: List[Dict[str, Any]] = []
        new_writes: List[Dict[str, Any]] = []

        # Union of segment records with monotonic status merge.
        for no in sorted(set(old_segs) | set(new_segs)):
            a = old_segs.get(no)
            b = new_segs.get(no)
            if a is not None and b is not None:
                immutable = ("volume_id", "request_id", "bytes", "digest")
                for key in immutable:
                    if a.get(key) != b.get(key):
                        conflicts.append({
                            "segment_no": no, "field": key,
                            "old": a.get(key), "new": b.get(key),
                        })
                canonical = _canonical_segment(a, b)
                if _row_differs(a, canonical):
                    old_writes.append(canonical)
                if _row_differs(b, canonical):
                    new_writes.append(canonical)
            elif a is not None:
                new_writes.append(a)
            else:
                old_writes.append(b)  # type: ignore[arg-type]

        # Union of volumes.
        old_vols = {v["volume_id"]: v for v in old.list_volumes()}
        new_vols = {v["volume_id"]: v for v in new.list_volumes()}
        for vid, vol in old_vols.items():
            if vid not in new_vols:
                new_writes_vol = vol
                with new.connection() as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    new.upsert_volume_row(conn, new_writes_vol)
                    conn.execute("COMMIT")
                changes_total += 1
            elif int(new_vols[vid]["quota_bytes"]) != int(vol["quota_bytes"]):
                conflicts.append({"volume_id": vid, "field": "quota_bytes",
                                  "old": vol["quota_bytes"],
                                  "new": new_vols[vid]["quota_bytes"]})
        for vid, vol in new_vols.items():
            if vid not in old_vols:
                with old.connection() as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    old.upsert_volume_row(conn, vol)
                    conn.execute("COMMIT")
                changes_total += 1

        # Union of request logs (idempotency records must survive cuts).
        old_reqs = old.list_request_log()
        new_reqs = new.list_request_log()
        with new.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for req in old_reqs:
                new.upsert_request_row(conn, req)
            conn.execute("COMMIT")
        with old.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for req in new_reqs:
                old.upsert_request_row(conn, req)
            conn.execute("COMMIT")

        # Bulk segment merges, one transaction per side.
        if old_writes:
            with old.connection() as conn:
                conn.execute("BEGIN IMMEDIATE")
                for row in old_writes:
                    old.upsert_segment_row(conn, row)
                conn.execute("COMMIT")
        if new_writes:
            with new.connection() as conn:
                conn.execute("BEGIN IMMEDIATE")
                for row in new_writes:
                    new.upsert_segment_row(conn, row)
                conn.execute("COMMIT")
        changes = len(old_writes) + len(new_writes)
        changes_total += changes

        # Sequence high-water marks and counter rebuild on both sides.
        max_no = max(set(old_segs) | set(new_segs), default=0)
        old.set_seq_floor(max(old.get_seq(), max_no))
        new.set_seq_floor(max(new.get_seq(), max_no))
        old.recompute_counters()
        new.recompute_counters()

        if changes == 0:
            break

    report = build_consistency(stores)
    report.update({
        "rounds": rounds,
        "changes_applied": changes_total,
        "merge_conflicts": conflicts,
    })
    return report


def _row_differs(row: Dict[str, Any], canonical: Dict[str, Any]) -> bool:
    for key in ("volume_id", "request_id", "bytes", "digest", "status",
                "sealed_at", "cancelled_at"):
        if row.get(key) != canonical.get(key):
            return True
    return False


def build_consistency(stores: Dict[str, Store]) -> Dict[str, Any]:
    """Read-only oracle: compare per-volume counters and all segment rows."""
    old = stores["old"]
    new = stores["new"]

    old_vols = {v["volume_id"]: v for v in old.list_volumes()}
    new_vols = {v["volume_id"]: v for v in new.list_volumes()}
    volume_diffs: List[Dict[str, Any]] = []
    for vid in sorted(set(old_vols) | set(new_vols)):
        a = old_vols.get(vid)
        b = new_vols.get(vid)
        if a is None or b is None:
            volume_diffs.append({"volume_id": vid, "problem": "missing_on_one_side",
                                 "old": a, "new": b})
            continue
        for field in ("quota_bytes", "unsealed_bytes"):
            if int(a[field]) != int(b[field]):
                volume_diffs.append({"volume_id": vid, "field": field,
                                     "old": a[field], "new": b[field]})
        # Counter must equal the segment sum on each side.
        for side_name, store, vol in (("old", old, a), ("new", new, b)):
            issues = store.counter_integrity()
            for issue in issues:
                if issue["volume_id"] == vid:
                    volume_diffs.append({"volume_id": vid, "side": side_name,
                                         "field": "counter_integrity", **issue})

    old_segs = {int(s["segment_no"]): s for s in old.list_segments()}
    new_segs = {int(s["segment_no"]): s for s in new.list_segments()}
    segment_diffs: List[Dict[str, Any]] = []
    comparable_fields = ("segment_no", "volume_id", "request_id", "bytes",
                         "digest", "status")
    for no in sorted(set(old_segs) | set(new_segs)):
        a = old_segs.get(no)
        b = new_segs.get(no)
        if a is None or b is None:
            segment_diffs.append({"segment_no": no, "problem": "missing_on_one_side"})
            continue
        for field in comparable_fields:
            if a.get(field) != b.get(field):
                segment_diffs.append({"segment_no": no, "field": field,
                                     "old": a.get(field), "new": b.get(field)})

    equal = not volume_diffs and not segment_diffs
    return {
        "equal": equal,
        "volume_diffs": volume_diffs,
        "segment_diffs": segment_diffs,
        "old": {
            "seq": old.get_seq(),
            "volumes": old.list_volumes(),
            "segments": old.list_segments(),
            "counter_issues": old.counter_integrity(),
        },
        "new": {
            "seq": new.get_seq(),
            "volumes": new.list_volumes(),
            "segments": new.list_segments(),
            "counter_issues": new.counter_integrity(),
        },
        "counts": {
            "old_segments": len(old_segs),
            "new_segments": len(new_segs),
            "old_volumes": len(old_vols),
            "new_volumes": len(new_vols),
        },
    }
