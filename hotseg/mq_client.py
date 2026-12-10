"""Client for the hot-segment queue broker wire protocol."""

from __future__ import annotations

import socket
from typing import Any, Dict, Optional

from .codec import recv_frame, send_frame
from . import QUEUE_NAME


class MQError(RuntimeError):
    pass


class MQClient:
    def __init__(self, host: str, port: int, timeout: float = 15.0):
        self.host = host
        self.port = int(port)
        self.timeout = timeout

    def call(self, request: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout or self.timeout)
        try:
            sock.connect((self.host, self.port))
            send_frame(sock, request)
            response = recv_frame(sock)
        except (OSError, ConnectionError) as exc:
            raise MQError(f"MQ call {request.get('op')} to {self.host}:{self.port} failed: {exc}") from exc
        finally:
            try:
                sock.close()
            except OSError:
                pass
        if not response.get("ok", False):
            raise MQError(f"MQ op {request.get('op')} rejected: {response.get('error')}")
        return response

    def ping(self) -> bool:
        try:
            return bool(self.call({"op": "ping"}, timeout=3.0).get("ok"))
        except MQError:
            return False

    def publish(self, message: Dict[str, Any], queue: str = QUEUE_NAME) -> str:
        resp = self.call({"op": "publish", "queue": queue, "message": message})
        return str(resp["msg_id"])

    def fetch(self, consumer: str, queue: str = QUEUE_NAME,
              timeout_ms: int = 1000) -> Optional[Dict[str, Any]]:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(max(2.0, timeout_ms / 1000.0 + 2.0))
        try:
            sock.connect((self.host, self.port))
            send_frame(sock, {"op": "fetch", "queue": queue,
                              "consumer": consumer, "timeout_ms": timeout_ms})
            resp = recv_frame(sock)
        except (OSError, ConnectionError) as exc:
            raise MQError(f"fetch from {self.host}:{self.port} failed: {exc}") from exc
        finally:
            try:
                sock.close()
            except OSError:
                pass
        if not resp.get("ok"):
            if resp.get("code") == "empty":
                return None
            raise MQError(f"fetch rejected: {resp.get('error')}")
        return resp

    def ack(self, delivery: str, queue: str = QUEUE_NAME) -> None:
        self.call({"op": "ack", "queue": queue, "delivery": delivery})

    def nack(self, delivery: str, queue: str = QUEUE_NAME, requeue: bool = True) -> None:
        self.call({"op": "nack", "queue": queue, "delivery": delivery,
                   "requeue": requeue})

    def stats(self) -> Dict[str, Any]:
        return self.call({"op": "stats"})["stats"]

    def add_hold_rule(self, match: Dict[str, Any], queue: str = QUEUE_NAME) -> Dict[str, Any]:
        return self.call({"op": "hold_rule", "queue": queue, "match": match})["rule"]

    def hold_status(self) -> Dict[str, Any]:
        return self.call({"op": "hold_status"})["hold"]

    def release_hold(self, selector: Dict[str, Any]) -> list:
        return self.call({"op": "release_hold", "selector": selector})["released"]

    def clear_rules(self) -> None:
        self.call({"op": "clear_rules"})

    def inspect(self, request_id: Optional[str] = None,
                segment_no: Optional[int] = None,
                queue: str = QUEUE_NAME) -> Dict[str, Any]:
        req: Dict[str, Any] = {"op": "inspect", "queue": queue}
        if request_id is not None:
            req["request_id"] = request_id
        if segment_no is not None:
            req["segment_no"] = segment_no
        return self.call(req)["inspection"]

    def set_queue_paused(self, paused: bool, queue: str = QUEUE_NAME) -> Dict[str, Any]:
        return self.call({"op": "pause_queue", "queue": queue,
                          "paused": bool(paused)})["state"]
