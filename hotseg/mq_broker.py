"""Durable independent message-queue broker for one side of the system.

A self-contained TCP JSON-frame broker with:
  * FIFO ready queue, in-flight delivery tracking and ack/nack,
  * append-only WAL replay for durability,
  * targeted message holds (``hold`` rules keyed by segment_no/request_id)
    used by the cutover acceptance scenario to withhold exactly one task,
  * admin stats / hold / release RPCs.

Each side (old/new) runs its own broker process/container with its own data
directory and port; the two brokers never share state.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
import uuid
from collections import deque
from typing import Any, Deque, Dict, List, Optional

from .codec import recv_frame, send_frame
from .util import get_logger

log = get_logger("mq-broker")


class QueueState:
    def __init__(self, name: str):
        self.name = name
        self.ready: Deque[Dict[str, Any]] = deque()
        self.held: Dict[str, Dict[str, Any]] = {}          # msg_id -> message
        self.inflight: Dict[str, str] = {}                # delivery_id -> msg_id
        self.messages: Dict[str, Dict[str, Any]] = {}     # msg_id -> message
        self.paused = False                                # delivery gate
        self.published = 0
        self.acked = 0
        self.requeued = 0
        self.held_count = 0


class Broker:
    def __init__(self, name: str, data_dir: str):
        self.name = name
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.log_path = os.path.join(data_dir, "queue.wal.jsonl")
        self._fh = open(self.log_path, "a", encoding="utf-8", buffering=1)
        self.cond = threading.Condition(threading.RLock())
        self.queues: Dict[str, QueueState] = {}
        self.rules: Dict[str, Dict[str, Any]] = {}
        self._replay()

    # ------------------------------------------------------------- WAL / replay
    def _append(self, event: Dict[str, Any]) -> None:
        event["ts"] = time.time()
        self._fh.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def _replay(self) -> None:
        if not os.path.exists(self.log_path):
            return
        with open(self.log_path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                self._apply(event, persist=False)
        log.info("[%s] replayed WAL: queues=%s rules=%d",
                 self.name,
                 {q: len(st.ready) for q, st in self.queues.items()},
                 len(self.rules))

    def _queue(self, name: str) -> QueueState:
        q = self.queues.get(name)
        if q is None:
            q = QueueState(name)
            self.queues[name] = q
        return q

    def _apply(self, ev: Dict[str, Any], persist: bool = True) -> None:
        kind = ev.get("ev")
        if kind == "enq":
            q = self._queue(ev["queue"])
            msg = {"id": ev["id"], "payload": ev["payload"],
                   "enqueued_at": ev.get("ts", time.time()), "attempts": 0}
            q.messages[msg["id"]] = msg
            q.ready.append(msg)
            q.published += 1
        elif kind == "ack":
            q = self._queue(ev["queue"])
            q.acked += 1
            q.inflight.pop(ev.get("delivery", ""), None)
            q.messages.pop(ev["id"], None)
        elif kind == "requeue":
            q = self._queue(ev["queue"])
            msg = q.messages.get(ev["id"])
            q.inflight.pop(ev.get("delivery", ""), None)
            if msg is not None:
                msg["attempts"] += 1
                q.requeued += 1
                q.ready.appendleft(msg)
        elif kind == "hold":
            q = self._queue(ev["queue"])
            msg = q.messages.get(ev["id"])
            if msg is not None:
                self._move_to_held(q, msg, rule_id=ev.get("rule_id"))
        elif kind == "release":
            q = self._queue(ev["queue"])
            msg = q.held.pop(ev["id"], None)
            if msg is not None:
                q.ready.appendleft(msg)
        elif kind == "rule_add":
            self.rules[ev["rule"]["id"]] = ev["rule"]
        elif kind == "rule_clear":
            self.rules.pop(ev["rule_id"], None)

    # ------------------------------------------------------------------ ops
    def publish(self, queue: str, payload: Dict[str, Any]) -> str:
        with self.cond:
            msg_id = f"m-{uuid.uuid4().hex[:16]}"
            event = {"ev": "enq", "queue": queue, "id": msg_id, "payload": payload}
            self._append(event)
            self._apply(event, persist=False)
            self.cond.notify_all()
            return msg_id

    def _rule_matches(self, payload: Dict[str, Any], rule: Dict[str, Any]) -> bool:
        if rule.get("fired"):
            return False
        match = rule.get("match") or {}
        for key, expected in match.items():
            if payload.get(key) != expected:
                return False
        return bool(match)

    def _move_to_held(self, q: QueueState, msg: Dict[str, Any],
                      rule_id: Optional[str] = None) -> None:
        q.held[msg["id"]] = msg
        q.held_count += 1
        if rule_id and rule_id in self.rules:
            self.rules[rule_id]["fired"] = True

    def _pop_deliverable(self, q: QueueState) -> Optional[Dict[str, Any]]:
        while q.ready:
            msg = q.ready.popleft()
            matched_rule = None
            for rule in self.rules.values():
                if rule.get("queue", q.name) == q.name and self._rule_matches(msg["payload"], rule):
                    matched_rule = rule
                    break
            if matched_rule is not None:
                event = {"ev": "hold", "queue": q.name, "id": msg["id"],
                         "rule_id": matched_rule["id"]}
                self._append(event)
                self._move_to_held(q, msg, matched_rule["id"])
                log.info("[%s] held message %s (segment_no=%s request_id=%s) "
                         "under rule %s",
                         self.name, msg["id"],
                         msg["payload"].get("segment_no"),
                         msg["payload"].get("request_id"),
                         matched_rule["id"])
                continue
            return msg
        return None

    def fetch(self, queue: str, consumer: str, timeout_ms: int) -> Optional[Dict[str, Any]]:
        deadline = time.monotonic() + max(0, timeout_ms) / 1000.0
        with self.cond:
            q = self._queue(queue)
            while True:
                # Atomic delivery gate: while paused no message is handed to
                # any consumer, eliminating the pause-vs-in-flight race.
                if q.paused:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return None
                    self.cond.wait(min(remaining, 0.2))
                    continue
                msg = self._pop_deliverable(q)
                if msg is not None:
                    delivery = f"d-{uuid.uuid4().hex[:16]}"
                    q.inflight[delivery] = msg["id"]
                    return {"delivery": delivery, "msg_id": msg["id"],
                            "message": msg["payload"], "consumer": consumer,
                            "attempts": msg["attempts"]}
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self.cond.wait(min(remaining, 1.0))

    def set_queue_paused(self, queue: str, paused: bool) -> Dict[str, Any]:
        with self.cond:
            q = self._queue(queue)
            q.paused = bool(paused)
            self.cond.notify_all()
            log.info("[%s] queue %s delivery paused=%s", self.name, queue, paused)
            return {"queue": queue, "paused": q.paused,
                    "ready_len": len(q.ready), "held_len": len(q.held)}

    def ack(self, queue: str, delivery: str) -> bool:
        with self.cond:
            q = self._queue(queue)
            msg_id = q.inflight.get(delivery)
            if msg_id is None:
                return False
            event = {"ev": "ack", "queue": queue, "id": msg_id,
                     "delivery": delivery}
            self._append(event)
            self._apply(event, persist=False)
            return True

    def nack(self, queue: str, delivery: str, requeue: bool = True) -> bool:
        with self.cond:
            q = self._queue(queue)
            msg_id = q.inflight.get(delivery)
            if msg_id is None:
                return False
            event = {"ev": "requeue", "queue": queue, "id": msg_id,
                     "delivery": delivery}
            self._append(event)
            self._apply(event, persist=False)
            return True

    def add_hold_rule(self, queue: str, match: Dict[str, Any]) -> Dict[str, Any]:
        if not isinstance(match, dict) or not match:
            raise ValueError("hold match must be a non-empty object")
        if not any(k in match for k in ("segment_no", "request_id", "msg_id")):
            raise ValueError("hold match must target segment_no, request_id or msg_id")
        with self.cond:
            rule = {"id": f"r-{uuid.uuid4().hex[:12]}", "queue": queue,
                    "match": match, "fired": False,
                    "created_at": time.time()}
            event = {"ev": "rule_add", "rule": rule}
            self._append(event)
            self._apply(event, persist=False)
            return dict(rule)

    def hold_status(self) -> Dict[str, Any]:
        with self.cond:
            held = []
            for qname, q in self.queues.items():
                for msg in q.held.values():
                    held.append({"queue": qname, "msg_id": msg["id"],
                                 "payload": msg["payload"]})
            return {"rules": list(self.rules.values()), "held": held}

    def release_hold(self, selector: Dict[str, Any]) -> List[Dict[str, Any]]:
        released = []
        with self.cond:
            for qname, q in list(self.queues.items()):
                for msg_id, msg in list(q.held.items()):
                    payload = msg["payload"]
                    if self._matches_selector(payload, msg_id, selector):
                        event = {"ev": "release", "queue": qname, "id": msg_id}
                        self._append(event)
                        self._apply(event, persist=False)
                        released.append({"queue": qname, "msg_id": msg_id,
                                         "payload": payload})
                        # Clear any fired rule for this target.
                        for rid, rule in list(self.rules.items()):
                            if rule.get("fired") and self._rule_matches(payload, {
                                **rule, "fired": False}):
                                self._append({"ev": "rule_clear", "rule_id": rid})
                                self.rules.pop(rid, None)
            self.cond.notify_all()
        return released

    @staticmethod
    def _matches_selector(payload: Dict[str, Any], msg_id: str,
                          selector: Dict[str, Any]) -> bool:
        if selector.get("all"):
            return True
        if selector.get("msg_id") and msg_id == selector["msg_id"]:
            return True
        for key in ("segment_no", "request_id"):
            if key in selector and payload.get(key) == selector[key]:
                return True
        return False

    def clear_rules(self) -> None:
        with self.cond:
            for rid in list(self.rules):
                self._append({"ev": "rule_clear", "rule_id": rid})
                self.rules.pop(rid, None)

    def inspect(self, queue: str, request_id: Optional[str] = None,
                segment_no: Optional[int] = None) -> Dict[str, Any]:
        """Find live (ready/held/inflight) messages matching a correlation."""
        matches: List[Dict[str, Any]] = []
        with self.cond:
            q = self._queue(queue)

            def consider(location: str, msg: Dict[str, Any],
                         delivery: Optional[str] = None) -> None:
                payload = msg.get("payload") or {}
                if request_id is not None and payload.get("request_id") != request_id:
                    return
                if segment_no is not None and payload.get("segment_no") != segment_no:
                    return
                entry = {"location": location, "msg_id": msg.get("id"),
                         "payload": payload}
                if delivery is not None:
                    entry["delivery"] = delivery
                matches.append(entry)

            for msg in list(q.ready):
                consider("ready", msg)
            for msg in q.held.values():
                consider("held", msg)
            for delivery, msg_id in q.inflight.items():
                msg = q.messages.get(msg_id)
                if msg is not None:
                    consider("inflight", msg, delivery)
        return {"matches": matches, "count": len(matches)}

    def stats(self) -> Dict[str, Any]:
        with self.cond:
            queues = {}
            for name, q in self.queues.items():
                queues[name] = {
                    "paused": q.paused,
                    "ready_len": len(q.ready),
                    "held_len": len(q.held),
                    "inflight_len": len(q.inflight),
                    "published": q.published,
                    "acked": q.acked,
                    "requeued": q.requeued,
                    "held_total": q.held_count,
                }
            return {"broker": self.name, "queues": queues,
                    "rules": list(self.rules.values()),
                    "held": [{"queue": qn, "msg_id": m["id"], "payload": m["payload"]}
                             for qn, q in self.queues.items()
                             for m in q.held.values()]}


class BrokerHandler:
    def __init__(self, broker: Broker):
        self.broker = broker

    def handle(self, req: Dict[str, Any]) -> Dict[str, Any]:
        op = req.get("op")
        try:
            if op == "ping":
                return {"ok": True, "broker": self.broker.name, "ts": time.time()}
            if op == "publish":
                msg_id = self.broker.publish(req["queue"], req.get("message") or {})
                return {"ok": True, "msg_id": msg_id}
            if op == "fetch":
                msg = self.broker.fetch(
                    req["queue"], req.get("consumer", "anonymous"),
                    int(req.get("timeout_ms", 1000)))
                if msg is None:
                    return {"ok": False, "code": "empty"}
                return {"ok": True, **msg}
            if op == "ack":
                ok = self.broker.ack(req["queue"], req["delivery"])
                return {"ok": ok}
            if op == "nack":
                ok = self.broker.nack(req["queue"], req["delivery"],
                                      bool(req.get("requeue", True)))
                return {"ok": ok}
            if op == "stats":
                return {"ok": True, "stats": self.broker.stats()}
            if op == "hold_rule":
                rule = self.broker.add_hold_rule(req["queue"], req.get("match") or {})
                return {"ok": True, "rule": rule}
            if op == "hold_status":
                return {"ok": True, "hold": self.broker.hold_status()}
            if op == "release_hold":
                released = self.broker.release_hold(req.get("selector") or {})
                return {"ok": True, "released": released}
            if op == "clear_rules":
                self.broker.clear_rules()
                return {"ok": True}
            if op == "inspect":
                return {"ok": True, "inspection": self.broker.inspect(
                    req["queue"], request_id=req.get("request_id"),
                    segment_no=req.get("segment_no"))}
            if op == "pause_queue":
                return {"ok": True, "state": self.broker.set_queue_paused(
                    req["queue"], bool(req.get("paused", True)))}
            return {"ok": False, "error": f"unknown op {op!r}"}
        except (KeyError, ValueError) as exc:
            return {"ok": False, "error": f"bad request: {exc}"}
        except Exception as exc:  # noqa: BLE001 - broker must answer, not die
            log.exception("broker op %s failed", op)
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def serve(host: str, port: int, name: str, data_dir: str) -> None:
    import socketserver

    broker = Broker(name, data_dir)
    handler = BrokerHandler(broker)

    class _Server(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True
        request_queue_size = 256

    class _Handler(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            try:
                while True:
                    try:
                        req = recv_frame(self.request)
                    except (ConnectionError, OSError):
                        return
                    resp = handler.handle(req)
                    try:
                        send_frame(self.request, resp)
                    except (ConnectionError, OSError):
                        return
            except Exception:  # noqa: BLE001
                log.exception("connection handler crashed")

    server = _Server((host, port), _Handler)
    actual_port = server.server_address[1]
    log.info("[%s] MQ broker listening on %s:%s (data=%s)", name, host,
             actual_port, data_dir)
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Hot-segment durable MQ broker")
    parser.add_argument("--name", required=True, help="side name (old/new)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--data-dir", required=True)
    args = parser.parse_args(argv)
    serve(args.host, args.port, args.name, args.data_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
