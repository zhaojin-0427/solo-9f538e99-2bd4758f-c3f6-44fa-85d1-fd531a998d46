"""Request parameter validation with the API's 422 contract."""

from __future__ import annotations

from typing import Any, Dict, Tuple


class ClientValidationError(ValueError):
    def __init__(self, message: str, code: str = "invalid_params"):
        super().__init__(message)
        self.message = message
        self.code = code


def _is_positive_int(value: Any) -> bool:
    # bool is a subclass of int in Python; reject it explicitly.
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def parse_create_body(body: Any) -> Tuple[str, str, int, str]:
    if not isinstance(body, dict):
        raise ClientValidationError("request body must be a JSON object")

    request_id = body.get("request_id")
    if not isinstance(request_id, str) or not request_id.strip():
        raise ClientValidationError("request_id must be a non-empty string")
    request_id = request_id.strip()
    if len(request_id) > 128:
        raise ClientValidationError("request_id must be at most 128 characters")

    volume_id = body.get("volume_id")
    if isinstance(volume_id, bool) or volume_id is None or (
        isinstance(volume_id, str) and not volume_id.strip()
    ):
        raise ClientValidationError("volume_id is required")
    if isinstance(volume_id, int):
        if volume_id <= 0:
            raise ClientValidationError("volume_id must be a positive number or string")
        volume_id_s = str(volume_id)
    elif isinstance(volume_id, str):
        volume_id_s = volume_id.strip()
        if len(volume_id_s) > 64:
            raise ClientValidationError("volume_id must be at most 64 characters")
    else:
        raise ClientValidationError("volume_id must be a string or integer")

    num_bytes = body.get("bytes")
    if not _is_positive_int(num_bytes):
        raise ClientValidationError(
            "bytes must be a positive integer (bytes count)", code="invalid_bytes"
        )
    if num_bytes > 10**15:
        raise ClientValidationError("bytes exceeds the supported maximum")

    digest = body.get("digest")
    if not isinstance(digest, str) or not digest.strip():
        raise ClientValidationError("digest must be a non-empty string")
    digest = digest.strip()
    if len(digest) > 256:
        raise ClientValidationError("digest must be at most 256 characters")

    return request_id, volume_id_s, int(num_bytes), digest


def parse_segment_no(raw: Any) -> int:
    """Parse a path segment number; malformed values are 422."""
    if isinstance(raw, bool):
        raise ClientValidationError("segment number must be a positive integer")
    if isinstance(raw, int):
        value = raw
    elif isinstance(raw, str) and raw.strip().isdigit():
        value = int(raw.strip())
    else:
        raise ClientValidationError("segment number must be a positive integer")
    if value <= 0:
        raise ClientValidationError("segment number must be a positive integer")
    return value
