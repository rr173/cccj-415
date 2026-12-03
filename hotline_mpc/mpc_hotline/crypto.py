"""Simulated cryptographic primitives (stdlib only).

The task explicitly permits libraries and simulated keys.  No third-party
crypto library is available in this environment, so this module provides:

  * SecureChannel -- point-to-point confidential + authenticated channel
    built on a pre-shared key (PSK).  Encryption is a SHA-256 keystream in
    CTR-like mode (stream construction, keystream block =
    H(PSK || nonce || counter)); authentication is HMAC-SHA256 over
    ciphertext + nonce (encrypt-then-MAC).
  * NotaryKey / NotaryVerifier -- a stand-in for an asymmetric signature:
    the master holds one per-verifier signing key, each other node holds
    the corresponding verifier key.  A single corrupted node therefore
    cannot mint a seal notice that convinces anyone else.

These primitives are intentionally small and explicitly *simulated*; they
provide the confidentiality / authenticity / unforgeability properties the
protocol argument relies on, without claiming production-grade crypto.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os

MAC_SIZE = 32
NONCE_SIZE = 16
KEY_SIZE = 32


def random_key() -> bytes:
    return os.urandom(KEY_SIZE)


def _keystream_block(psk: bytes, nonce: bytes, counter: int) -> bytes:
    return hashlib.sha256(psk + nonce + counter.to_bytes(8, "big")).digest()


def _xor_stream(psk: bytes, nonce: bytes, data: bytes) -> bytes:
    out = bytearray(len(data))
    pos = 0
    counter = 0
    while pos < len(data):
        block = _keystream_block(psk, nonce, counter)
        chunk = data[pos : pos + len(block)]
        for j, byte in enumerate(chunk):
            out[pos + j] = byte ^ block[j]
        pos += len(block)
        counter += 1
    return bytes(out)


def mac_bytes(key: bytes, *parts: bytes) -> bytes:
    h = hmac.new(key, digestmod=hashlib.sha256)
    for part in parts:
        h.update(part)
    return h.digest()


def encrypt(psk: bytes, plaintext: bytes) -> bytes:
    nonce = os.urandom(NONCE_SIZE)
    ciphertext = _xor_stream(psk, nonce, plaintext)
    tag = mac_bytes(psk, nonce, ciphertext)
    return nonce + tag + ciphertext


def decrypt(psk: bytes, blob: bytes) -> bytes:
    if len(blob) < NONCE_SIZE + MAC_SIZE:
        raise ValueError("ciphertext too short")
    nonce = blob[:NONCE_SIZE]
    tag = blob[NONCE_SIZE : NONCE_SIZE + MAC_SIZE]
    ciphertext = blob[NONCE_SIZE + MAC_SIZE :]
    expected = mac_bytes(psk, nonce, ciphertext)
    if not hmac.compare_digest(tag, expected):
        raise ValueError("authentication failed")
    return _xor_stream(psk, nonce, ciphertext)


class SecureChannel:
    """Pairwise confidential channel keyed by a pre-shared symmetric key."""

    def __init__(self, psk: bytes):
        self._psk = psk

    def seal(self, obj: dict) -> bytes:
        return encrypt(self._psk, json.dumps(obj, sort_keys=True).encode())

    def open(self, blob: bytes) -> dict:
        return json.loads(decrypt(self._psk, blob).decode())


class NotaryKey:
    """Master-side signing (simulated) key for one verifier."""

    def __init__(self, key: bytes):
        self._key = key

    def sign(self, message: bytes) -> bytes:
        return mac_bytes(self._key, message)


class NotaryVerifier:
    """Verifier-side key matching exactly one notary key."""

    def __init__(self, key: bytes):
        self._key = key

    def verify(self, message: bytes, signature: bytes) -> bool:
        return hmac.compare_digest(mac_bytes(self._key, message), signature)
