"""Length-prefixed JSON frame codec used by the queue broker wire protocol.

Frame layout: 4 byte big-endian unsigned length followed by UTF-8 JSON.
The codec is deliberately dependency free so the same implementation runs
inside the Python Docker image and in the native verification harness.
"""

from __future__ import annotations

import json
import socket
import struct
from typing import Any, Dict

MAX_FRAME_BYTES = 32 * 1024 * 1024  # 32 MiB, ample for segment digests/batches
_HEADER = struct.Struct(">I")


class FrameError(RuntimeError):
    pass


def encode_frame(obj: Dict[str, Any]) -> bytes:
    payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_FRAME_BYTES:
        raise FrameError(f"frame too large: {len(payload)}")
    return _HEADER.pack(len(payload)) + payload


def _recvn(sock: socket.socket, size: int) -> bytes:
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("peer closed connection mid-frame")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def send_frame(sock: socket.socket, obj: Dict[str, Any]) -> None:
    sock.sendall(encode_frame(obj))


def recv_frame(sock: socket.socket) -> Dict[str, Any]:
    header = _recvn(sock, _HEADER.size)
    (length,) = _HEADER.unpack(header)
    if length == 0 or length > MAX_FRAME_BYTES:
        raise FrameError(f"illegal frame length: {length}")
    payload = _recvn(sock, length)
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FrameError(f"invalid JSON frame: {exc}") from exc
    if not isinstance(data, dict):
        raise FrameError("frame payload must be a JSON object")
    return data
