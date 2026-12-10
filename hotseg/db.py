"""Storage layer for one side (old or new) of the directory system.

Each side owns an independent SQLite database file.  All lifecycle state
transitions are conditional UPDATEs inside ``BEGIN IMMEDIATE`` transactions,
which makes quota occupation / refund exactly-once safe under concurrency,
message redelivery and cross-side fencing.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional

from .util import params_hash

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO meta(key, value) VALUES ('segment_seq', 0);

CREATE TABLE IF NOT EXISTS volumes (
    volume_id       TEXT PRIMARY KEY,
    quota_bytes     INTEGER NOT NULL CHECK (quota_bytes > 0),
    unsealed_bytes  INTEGER NOT NULL DEFAULT 0 CHECK (unsealed_bytes >= 0),
    created_at      TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP)
);

CREATE TABLE IF NOT EXISTS segments (
    segment_no   INTEGER PRIMARY KEY,
    volume_id    TEXT NOT NULL,
    request_id   TEXT NOT NULL,
    bytes        INTEGER NOT NULL CHECK (bytes > 0),
    digest       TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('unsealed','sealed','cancelled')),
    created_at   TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP),
    sealed_at    TEXT,
    cancelled_at TEXT,
    updated_at   TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP),
    FOREIGN KEY (volume_id) REFERENCES volumes(volume_id)
);
CREATE INDEX IF NOT EXISTS idx_segments_volume_status
    ON segments(volume_id, status);
CREATE UNIQUE INDEX IF NOT EXISTS uq_segments_request
    ON segments(request_id);

CREATE TABLE IF NOT EXISTS request_log (
    request_id    TEXT PRIMARY KEY,
    params_hash   TEXT NOT NULL,
    segment_no    INTEGER,
    response_json TEXT NOT NULL,
    created_at    TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP)
);
"""


class StoreError(Exception):
    status = 500
    code = "store_error"


class UnknownVolumeError(StoreError):
    status = 422
    code = "unknown_volume"


class QuotaExceededError(StoreError):
    status = 409
    code = "quota_exceeded"


class RequestConflictError(StoreError):
    status = 409
    code = "request_id_conflict"


class SegmentNotFoundError(StoreError):
    status = 404
    code = "segment_not_found"


class SegmentAlreadySealedError(StoreError):
    status = 409
    code = "segment_already_sealed"


class SeedConflictError(StoreError):
    status = 409
    code = "seed_conflict"


# Status ordering used by bidirectional reconciliation.  Sealing is the
# irreversible physical action (segment persisted to disk), so in a raced
# cross-side merge a sealed record is canonical over a later cancel that
# targeted a stale replica.  The held victim in the acceptance scenario is
# fenced before its task is released, so both sides agree on cancelled.
STATUS_RANK = {"unsealed": 0, "cancelled": 1, "sealed": 2}


class Store:
    """One independent database.  A fresh connection per unit of work."""

    def __init__(self, path: str, name: str = "side"):
        self.path = os.path.abspath(path)
        self.name = name
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        self._init_lock = threading.Lock()
        self.init_schema()

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        # journal_mode=WAL is a persistent database property set once in
        # init_schema; these remaining pragmas are per-connection.
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            yield conn
        finally:
            conn.close()

    def init_schema(self) -> None:
        with self._init_lock, self.connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA)

    # ------------------------------------------------------------------ meta
    def get_seq(self, conn: Optional[sqlite3.Connection] = None) -> int:
        if conn is not None:
            row = conn.execute(
                "SELECT value FROM meta WHERE key='segment_seq'"
            ).fetchone()
            return int(row["value"]) if row else 0
        with self.connection() as c:
            return self.get_seq(c)

    def set_seq_floor(self, value: int, conn: Optional[sqlite3.Connection] = None) -> int:
        """Advance segment_seq to at least ``value`` (never move backwards)."""
        sql = "UPDATE meta SET value = MAX(value, ?) WHERE key='segment_seq'"
        if conn is not None:
            conn.execute(sql, (int(value),))
            return self.get_seq(conn)
        with self.connection() as c:
            c.execute("BEGIN IMMEDIATE")
            c.execute(sql, (int(value),))
            result = self.get_seq(c)
            c.execute("COMMIT")
            return result

    # --------------------------------------------------------------- volumes
    def get_volume(self, volume_id: str) -> Optional[Dict[str, Any]]:
        with self.connection() as conn:
            row = conn.execute(
                "SELECT volume_id, quota_bytes, unsealed_bytes, created_at "
                "FROM volumes WHERE volume_id=?",
                (str(volume_id),),
            ).fetchone()
            return dict(row) if row else None

    def ensure_volume(self, volume_id: str, quota_bytes: int) -> Dict[str, Any]:
        volume_id = str(volume_id)
        quota_bytes = int(quota_bytes)
        if quota_bytes <= 0:
            raise ValueError("quota_bytes must be a positive integer")
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT quota_bytes FROM volumes WHERE volume_id=?", (volume_id,)
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO volumes(volume_id, quota_bytes, unsealed_bytes) "
                    "VALUES (?, ?, 0)",
                    (volume_id, quota_bytes),
                )
            elif int(row["quota_bytes"]) != quota_bytes:
                conn.execute("ROLLBACK")
                raise SeedConflictError(
                    f"volume {volume_id!r} already has quota "
                    f"{row['quota_bytes']}, refusing to reset to {quota_bytes}"
                )
            conn.execute("COMMIT")
        vol = self.get_volume(volume_id)
        assert vol is not None
        return vol

    def list_volumes(self) -> List[Dict[str, Any]]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT volume_id, quota_bytes, unsealed_bytes, created_at "
                "FROM volumes ORDER BY volume_id"
            ).fetchall()
            return [dict(r) for r in rows]

    # -------------------------------------------------------------- segments
    def get_segment(self, segment_no: int) -> Optional[Dict[str, Any]]:
        with self.connection() as conn:
            row = conn.execute(
                "SELECT segment_no, volume_id, request_id, bytes, digest, "
                "status, created_at, sealed_at, cancelled_at, updated_at "
                "FROM segments WHERE segment_no=?",
                (int(segment_no),),
            ).fetchone()
            return dict(row) if row else None

    def list_segments(self) -> List[Dict[str, Any]]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT segment_no, volume_id, request_id, bytes, digest, "
                "status, created_at, sealed_at, cancelled_at, updated_at "
                "FROM segments ORDER BY segment_no"
            ).fetchall()
            return [dict(r) for r in rows]

    def list_request_log(self) -> List[Dict[str, Any]]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT request_id, params_hash, segment_no, response_json, "
                "created_at FROM request_log ORDER BY request_id"
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------- client write API
    def create_segment(
        self,
        *,
        request_id: str,
        volume_id: str,
        num_bytes: int,
        digest: str,
    ) -> Dict[str, Any]:
        """Create a segment, occupy quota and allocate a global sequence no.

        Returns ``{"response": <canonical client body>, "replay": bool}``.
        Raises the domain ``StoreError`` subclasses on business failures.
        """
        volume_id = str(volume_id)
        num_bytes = int(num_bytes)
        phash = params_hash(request_id, volume_id, num_bytes, digest)

        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                existing = conn.execute(
                    "SELECT params_hash, response_json FROM request_log "
                    "WHERE request_id=?",
                    (request_id,),
                ).fetchone()
                if existing is not None:
                    if existing["params_hash"] != phash:
                        conn.execute("ROLLBACK")
                        raise RequestConflictError(
                            f"request_id {request_id!r} was already used with "
                            "different parameters"
                        )
                    response = json.loads(existing["response_json"])
                    conn.execute("COMMIT")
                    return {"response": response, "replay": True}

                vol = conn.execute(
                    "SELECT quota_bytes, unsealed_bytes FROM volumes "
                    "WHERE volume_id=?",
                    (volume_id,),
                ).fetchone()
                if vol is None:
                    conn.execute("ROLLBACK")
                    raise UnknownVolumeError(f"unknown volume {volume_id!r}")

                # Atomic quota guard: the occupation and the segment insert are
                # one transaction, so an over-quota attempt never occupies and
                # never allocates a (rolled-back) segment number.
                quota_cur = conn.execute(
                    "UPDATE volumes SET unsealed_bytes = unsealed_bytes + ? "
                    "WHERE volume_id=? AND unsealed_bytes + ? <= quota_bytes",
                    (num_bytes, volume_id, num_bytes),
                )
                if quota_cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    raise QuotaExceededError(
                        f"volume {volume_id!r} quota exceeded: "
                        f"need {num_bytes}, used {vol['unsealed_bytes']}, "
                        f"quota {vol['quota_bytes']}"
                    )

                seq_row = conn.execute(
                    "UPDATE meta SET value = value + 1 "
                    "WHERE key='segment_seq' RETURNING value"
                ).fetchone()
                segment_no = int(seq_row["value"])

                conn.execute(
                    "INSERT INTO segments "
                    "(segment_no, volume_id, request_id, bytes, digest, status) "
                    "VALUES (?, ?, ?, ?, ?, 'unsealed')",
                    (segment_no, volume_id, request_id, num_bytes, digest),
                )
                response = {
                    "segment_no": segment_no,
                    "request_id": request_id,
                    "volume_id": volume_id,
                    "bytes": num_bytes,
                    "digest": digest,
                    "status": "unsealed",
                }
                conn.execute(
                    "INSERT INTO request_log "
                    "(request_id, params_hash, segment_no, response_json) "
                    "VALUES (?, ?, ?, ?)",
                    (request_id, phash, segment_no,
                     json.dumps(response, ensure_ascii=False, sort_keys=True)),
                )
                conn.execute("COMMIT")
                return {"response": response, "replay": False}
            except StoreError:
                raise
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    def cancel_segment(self, segment_no: int) -> Dict[str, Any]:
        """Cancel an unsealed segment and release its quota exactly once."""
        segment_no = int(segment_no)
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            seg = conn.execute(
                "SELECT segment_no, volume_id, bytes, status FROM segments "
                "WHERE segment_no=?",
                (segment_no,),
            ).fetchone()
            if seg is None:
                conn.execute("ROLLBACK")
                raise SegmentNotFoundError(f"unknown segment {segment_no}")

            if seg["status"] == "cancelled":
                conn.execute("COMMIT")
                return {
                    "segment_no": segment_no,
                    "volume_id": seg["volume_id"],
                    "status": "cancelled",
                    "refunded_bytes": 0,
                    "idempotent": True,
                }
            if seg["status"] == "sealed":
                conn.execute("ROLLBACK")
                raise SegmentAlreadySealedError(
                    f"segment {segment_no} is already sealed"
                )

            cur = conn.execute(
                "UPDATE segments SET status='cancelled', "
                "cancelled_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP "
                "WHERE segment_no=? AND status='unsealed'",
                (segment_no,),
            )
            if cur.rowcount != 1:
                # Concurrent transition won the race; re-read and classify.
                fresh = conn.execute(
                    "SELECT status FROM segments WHERE segment_no=?",
                    (segment_no,),
                ).fetchone()
                conn.execute("ROLLBACK")
                if fresh is not None and fresh["status"] == "sealed":
                    raise SegmentAlreadySealedError(
                        f"segment {segment_no} became sealed concurrently"
                    )
                return {
                    "segment_no": segment_no,
                    "volume_id": seg["volume_id"],
                    "status": "cancelled",
                    "refunded_bytes": 0,
                    "idempotent": True,
                }

            refund = int(seg["bytes"])
            vol_cur = conn.execute(
                "UPDATE volumes SET unsealed_bytes = unsealed_bytes - ? "
                "WHERE volume_id=? AND unsealed_bytes >= ?",
                (refund, seg["volume_id"], refund),
            )
            if vol_cur.rowcount != 1:
                # Counter invariant broken; roll back the status change too.
                conn.execute("ROLLBACK")
                raise StoreError(
                    f"quota counter for {seg['volume_id']} would go negative"
                )
            conn.execute("COMMIT")
            return {
                "segment_no": segment_no,
                "volume_id": seg["volume_id"],
                "status": "cancelled",
                "refunded_bytes": refund,
                "idempotent": False,
            }

    def seal_segment(self, segment_no: int) -> Dict[str, Any]:
        """Sealer-side transition: seal an unsealed segment and refund quota.

        Conditional update means duplicate / redelivered seal tasks are no-ops
        and never refund twice; a fence-cancelled segment is never revived.
        """
        segment_no = int(segment_no)
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            seg = conn.execute(
                "SELECT segment_no, volume_id, bytes, status FROM segments "
                "WHERE segment_no=?",
                (segment_no,),
            ).fetchone()
            if seg is None:
                conn.execute("COMMIT")
                return {"result": "missing", "segment_no": segment_no}

            if seg["status"] == "sealed":
                conn.execute("COMMIT")
                return {"result": "already_sealed", "segment_no": segment_no}
            if seg["status"] == "cancelled":
                # Fence / cancel-before-seal won: discard the task, do NOT
                # seal and do NOT refund (the cancel path already refunded).
                conn.execute("COMMIT")
                return {"result": "cancelled_skip", "segment_no": segment_no,
                        "volume_id": seg["volume_id"], "bytes": int(seg["bytes"])}

            cur = conn.execute(
                "UPDATE segments SET status='sealed', "
                "sealed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP "
                "WHERE segment_no=? AND status='unsealed'",
                (segment_no,),
            )
            if cur.rowcount != 1:
                fresh = conn.execute(
                    "SELECT status FROM segments WHERE segment_no=?",
                    (segment_no,),
                ).fetchone()
                conn.execute("COMMIT")
                return {
                    "result": f"skip_{fresh['status'] if fresh else 'missing'}",
                    "segment_no": segment_no,
                }

            refund = int(seg["bytes"])
            conn.execute(
                "UPDATE volumes SET unsealed_bytes = unsealed_bytes - ? "
                "WHERE volume_id=? AND unsealed_bytes >= ?",
                (refund, seg["volume_id"], refund),
            )
            conn.execute("COMMIT")
            return {
                "result": "sealed",
                "segment_no": segment_no,
                "volume_id": seg["volume_id"],
                "bytes": refund,
            }

    # ------------------------------------------------------- sync / reconcile
    def upsert_volume_row(self, conn: sqlite3.Connection, row: Dict[str, Any]) -> None:
        conn.execute(
            "INSERT INTO volumes(volume_id, quota_bytes, unsealed_bytes, created_at) "
            "VALUES (?, ?, ?, ?) "
            "ON CONFLICT(volume_id) DO UPDATE SET "
            "quota_bytes=excluded.quota_bytes, created_at=excluded.created_at",
            (row["volume_id"], int(row["quota_bytes"]),
             int(row.get("unsealed_bytes", 0)), row.get("created_at") or None),
        )

    def upsert_segment_row(self, conn: sqlite3.Connection, s: Dict[str, Any]) -> None:
        conn.execute(
            "INSERT INTO segments "
            "(segment_no, volume_id, request_id, bytes, digest, status, "
            " created_at, sealed_at, cancelled_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(segment_no) DO UPDATE SET "
            "volume_id=excluded.volume_id, request_id=excluded.request_id, "
            "bytes=excluded.bytes, digest=excluded.digest, "
            "status=excluded.status, created_at=excluded.created_at, "
            "sealed_at=excluded.sealed_at, cancelled_at=excluded.cancelled_at, "
            "updated_at=excluded.updated_at",
            (int(s["segment_no"]), s["volume_id"], s["request_id"],
             int(s["bytes"]), s["digest"], s["status"],
             s.get("created_at"), s.get("sealed_at"),
             s.get("cancelled_at"), s.get("updated_at")),
        )

    def upsert_request_row(self, conn: sqlite3.Connection, r: Dict[str, Any]) -> None:
        conn.execute(
            "INSERT INTO request_log "
            "(request_id, params_hash, segment_no, response_json, created_at) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(request_id) DO UPDATE SET "
            "params_hash=excluded.params_hash, segment_no=excluded.segment_no, "
            "response_json=excluded.response_json",
            (r["request_id"], r["params_hash"], r.get("segment_no"),
             r["response_json"], r.get("created_at")),
        )

    def recompute_counters(self, conn: Optional[sqlite3.Connection] = None) -> Dict[str, int]:
        """Rebuild every volume's unsealed_bytes from its unsealed segments."""
        sql = (
            "UPDATE volumes SET unsealed_bytes = COALESCE("
            "(SELECT SUM(bytes) FROM segments "
            " WHERE segments.volume_id = volumes.volume_id "
            " AND status='unsealed'), 0)"
        )
        if conn is not None:
            conn.execute(sql)
            return {r["volume_id"]: int(r["unsealed_bytes"])
                    for r in conn.execute(
                        "SELECT volume_id, unsealed_bytes FROM volumes")}
        with self.connection() as c:
            c.execute("BEGIN IMMEDIATE")
            c.execute(sql)
            rows = c.execute("SELECT volume_id, unsealed_bytes FROM volumes").fetchall()
            c.execute("COMMIT")
            return {r["volume_id"]: int(r["unsealed_bytes"]) for r in rows}

    def counter_integrity(self) -> List[Dict[str, Any]]:
        """Return volumes whose stored counter disagrees with segment sum."""
        issues = []
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT v.volume_id, v.quota_bytes, v.unsealed_bytes AS stored, "
                "COALESCE((SELECT SUM(bytes) FROM segments s "
                " WHERE s.volume_id=v.volume_id AND s.status='unsealed'),0) AS computed, "
                "(SELECT COUNT(*) FROM segments s WHERE s.volume_id=v.volume_id) AS seg_count "
                "FROM volumes v ORDER BY v.volume_id"
            ).fetchall()
            for r in rows:
                if int(r["stored"]) != int(r["computed"]):
                    issues.append(dict(r))
        return issues
