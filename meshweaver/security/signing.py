"""Ed25519 signing helpers for task requests."""

import base64
import json
import math
from pathlib import Path
import struct

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)


def generate_signing_key():
    """Generate an Ed25519 private key."""
    return Ed25519PrivateKey.generate()


def serialize_private_key(private_key):
    """Return an unencrypted PEM encoding of an Ed25519 private key."""
    if not isinstance(private_key, Ed25519PrivateKey):
        raise TypeError("private_key must be an Ed25519 private key")
    return private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def public_key_to_text(public_key):
    """Encode an Ed25519 public key as base64 raw key bytes."""
    if isinstance(public_key, Ed25519PrivateKey):
        public_key = public_key.public_key()
    if not isinstance(public_key, Ed25519PublicKey):
        raise TypeError("public_key must be an Ed25519 public key")
    raw = public_key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    return base64.b64encode(raw).decode("ascii")


def load_signing_key(value):
    """Load a private key object or PEM-encoded Ed25519 private key."""
    if isinstance(value, Ed25519PrivateKey):
        return value
    if isinstance(value, (str, Path)):
        value = Path(value).read_bytes()
    if not isinstance(value, bytes):
        raise TypeError("signing_key must be an Ed25519 key or PEM file path")
    key = serialization.load_pem_private_key(value, password=None)
    if not isinstance(key, Ed25519PrivateKey):
        raise ValueError("signing key must use Ed25519")
    return key


def load_public_key(value):
    """Load an Ed25519 public key from base64 raw bytes."""
    if isinstance(value, Ed25519PublicKey):
        return value
    if not isinstance(value, str):
        raise TypeError("public key must be a base64 string")
    raw = base64.b64decode(value.encode("ascii"), validate=True)
    return Ed25519PublicKey.from_public_bytes(raw)


def load_trusted_peers(path):
    """Load a JSON list of trusted base64-encoded public keys."""
    entries = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(entries, list):
        raise ValueError("trusted peers file must contain a JSON list of public keys")
    trusted = set()
    for entry in entries:
        key = load_public_key(entry)
        trusted.add(public_key_to_text(key))
    return frozenset(trusted)


def _validate_fields(payload, timestamp, nonce):
    if not isinstance(payload, bytes):
        raise TypeError("payload must be bytes")
    if (
        not isinstance(timestamp, (int, float))
        or isinstance(timestamp, bool)
        or not _is_finite_number(timestamp)
    ):
        raise ValueError("timestamp must be a finite number")
    if not isinstance(nonce, str) or not nonce or len(nonce) > 256:
        raise ValueError("nonce must be a non-empty string of at most 256 characters")


def _is_finite_number(value):
    try:
        return math.isfinite(value)
    except (OverflowError, TypeError, ValueError):
        return False


def _signed_message(payload, public_key, timestamp, nonce):
    metadata = json.dumps(
        {
            "public_key": public_key,
            "timestamp": timestamp,
            "nonce": nonce,
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return (
        b"MeshWeaver task request v1\0"
        + struct.pack(">I", len(metadata))
        + metadata
        + struct.pack(">Q", len(payload))
        + payload
    )


def sign_task(private_key, payload, timestamp, nonce):
    """Return public-key and signature fields for a task request."""
    private_key = load_signing_key(private_key)
    _validate_fields(payload, timestamp, nonce)
    public_key = public_key_to_text(private_key.public_key())
    signature = private_key.sign(
        _signed_message(payload, public_key, timestamp, nonce)
    )
    return {
        "public_key": public_key,
        "timestamp": timestamp,
        "nonce": nonce,
        "signature": base64.b64encode(signature).decode("ascii"),
    }


def verify_task(payload, public_key, timestamp, nonce, signature):
    """Return whether a task signature matches its payload and metadata."""
    try:
        _validate_fields(payload, timestamp, nonce)
        if not isinstance(signature, str):
            return False
        key = load_public_key(public_key)
        raw_signature = base64.b64decode(signature.encode("ascii"), validate=True)
        key.verify(
            raw_signature,
            _signed_message(payload, public_key, timestamp, nonce),
        )
        return True
    except (InvalidSignature, TypeError, ValueError, UnicodeEncodeError):
        return False
