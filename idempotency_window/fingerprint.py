"""Canonical payload fingerprints and stable downstream effect identifiers."""

from __future__ import annotations

import hashlib
import json
from typing import Any

MAX_BUSINESS_KEY_BYTES = 256


def validate_business_key(business_key: str, max_bytes: int = MAX_BUSINESS_KEY_BYTES) -> None:
    if not isinstance(business_key, str) or not business_key:
        raise ValueError("business_key must be a non-empty string")
    encoded_length = len(business_key.encode("utf-8"))
    if encoded_length > max_bytes:
        raise ValueError(
            f"business_key is {encoded_length} bytes; limit is {max_bytes} bytes"
        )


def canonical_payload_bytes(payload: Any) -> bytes:
    """Return a type-tagged canonical encoding for JSON-like payloads."""
    if isinstance(payload, (bytes, bytearray, memoryview)):
        return b"binary\x00" + bytes(payload)
    if isinstance(payload, str):
        return b"text\x00" + payload.encode("utf-8")
    if payload is None:
        return b"null"
    if isinstance(payload, bool):
        return b"bool:" + (b"true" if payload else b"false")
    if isinstance(payload, int):
        return b"int:" + str(payload).encode("ascii")
    if isinstance(payload, float):
        return b"float:" + repr(payload).encode("ascii")
    if isinstance(payload, (dict, list, tuple)):
        try:
            encoded = json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
        except (TypeError, ValueError) as exc:
            raise TypeError("payload must be JSON-compatible") from exc
        return b"json\x00" + encoded.encode("utf-8")
    raise TypeError(f"unsupported payload type: {type(payload.__name__)}")


def payload_digest(payload: Any) -> str:
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()


def stable_effect_id(business_key: str, digest: str) -> str:
    """Derive the irreversible effect token from identity, not attempt/region."""
    validate_business_key(business_key)
    raw = business_key.encode("utf-8") + b"\x00" + digest.encode("ascii")
    return "eff_" + hashlib.sha256(raw).hexdigest()[:32]
