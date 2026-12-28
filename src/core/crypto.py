"""Zero-dependency authenticated encryption for webhook signing secrets at rest.

Uses Encrypt-then-MAC with domain-separated HMAC-SHA256 subkeys, a 16-byte random nonce,
HMAC-SHA256 counter-mode keystream XOR, and constant-time MAC verification.
"""

import base64
import hashlib
import hmac
import secrets

from src.core.config import get_settings

ENC_PREFIX = "enc:v1:"
_NONCE_BYTES = 16
_TAG_BYTES = 32


def _derive_subkeys(master_key: str) -> tuple[bytes, bytes]:
    raw_master = hashlib.sha256(master_key.encode("utf-8")).digest()
    enc_key = hmac.new(raw_master, b"ledger-webhook-enc-v1", hashlib.sha256).digest()
    mac_key = hmac.new(raw_master, b"ledger-webhook-mac-v1", hashlib.sha256).digest()
    return enc_key, mac_key


def _keystream(enc_key: bytes, nonce: bytes, length: int) -> bytes:
    blocks: list[bytes] = []
    total = 0
    counter = 0
    while total < length:
        msg = nonce + counter.to_bytes(8, "big")
        block = hmac.new(enc_key, msg, hashlib.sha256).digest()
        blocks.append(block)
        total += len(block)
        counter += 1
    return b"".join(blocks)[:length]


def _xor_bytes(a: bytes, b: bytes) -> bytes:
    return bytes(x ^ y for x, y in zip(a, b, strict=True))


def _b64e(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _b64d(text: str) -> bytes:
    padding = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + padding)


def encrypt_secret(plaintext: str, key: str | None = None) -> str:
    """Encrypt ``plaintext`` when an encryption key is configured; otherwise return unchanged."""
    master = key if key is not None else get_settings().webhook_secret_encryption_key
    if not master:
        return plaintext
    enc_key, mac_key = _derive_subkeys(master)
    nonce = secrets.token_bytes(_NONCE_BYTES)
    data = plaintext.encode("utf-8")
    ciphertext = _xor_bytes(data, _keystream(enc_key, nonce, len(data)))
    tag = hmac.new(mac_key, b"enc:v1:" + nonce + ciphertext, hashlib.sha256).digest()
    return f"{ENC_PREFIX}{_b64e(nonce)}.{_b64e(ciphertext)}.{_b64e(tag)}"


def decrypt_secret(stored: str, key: str | None = None) -> str:
    """Decrypt an ``enc:v1:...`` secret; pass through legacy plaintext values unchanged."""
    if not stored.startswith(ENC_PREFIX):
        return stored
    master = key if key is not None else get_settings().webhook_secret_encryption_key
    if not master:
        raise RuntimeError(
            "WEBHOOK_SECRET_ENCRYPTION_KEY is required to decrypt stored webhook secret"
        )
    parts = stored[len(ENC_PREFIX) :].split(".")
    if len(parts) != 3:
        raise ValueError("malformed encrypted webhook secret")
    try:
        nonce = _b64d(parts[0])
        ciphertext = _b64d(parts[1])
        tag = _b64d(parts[2])
    except Exception as exc:
        raise ValueError("invalid base64 encoding in encrypted webhook secret") from exc
    if len(nonce) != _NONCE_BYTES or len(tag) != _TAG_BYTES:
        raise ValueError("invalid nonce or authentication tag length")

    enc_key, mac_key = _derive_subkeys(master)
    expected_tag = hmac.new(mac_key, b"enc:v1:" + nonce + ciphertext, hashlib.sha256).digest()
    if not hmac.compare_digest(expected_tag, tag):
        raise ValueError("encrypted webhook secret failed authentication check")

    plaintext = _xor_bytes(ciphertext, _keystream(enc_key, nonce, len(ciphertext)))
    return plaintext.decode("utf-8")
