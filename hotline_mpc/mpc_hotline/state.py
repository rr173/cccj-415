"""Persistent node state and append-only, hash-chained audit logs."""

from __future__ import annotations

import json
import os
import threading
import time

from .net import json_atomic_write
from .pki import FIELD_MOD, canonical, digest

GENESIS = "00" * 32


def modp(value: int) -> int:
    return value % FIELD_MOD


class NodeStore:
    """File-backed state; every mutating event lands in the audit log."""

    def __init__(self, state_dir: str):
        self.state_dir = state_dir
        self.state_path = os.path.join(state_dir, "state.json")
        self.log_path = os.path.join(state_dir, "audit.log")
        # Handoff RPC threads and the MPC handler threads share one store;
        # serialise file writes and hash-chain appends so two events can
        # never compute the same prev_hash or interleave a tmp file.
        self._save_lock = threading.RLock()
        self._audit_lock = threading.RLock()
        if os.path.exists(self.state_path):
            with open(self.state_path) as f:
                self.state = json.load(f)
        else:
            self.state = {"windows": {}}
            self._persist()

    def _persist(self) -> None:
        with self._save_lock:
            json_atomic_write(self.state_path, self.state)

    # ------------------------------------------------------------------
    def window(self, window_id: str) -> dict:
        return self.state["windows"].setdefault(window_id, {})

    def has_window(self, window_id: str) -> bool:
        return window_id in self.state["windows"]

    def save(self) -> None:
        self._persist()

    # ------------------------------------------------------------------
    def audit(self, event: str, details: dict) -> dict:
        with self._audit_lock:
            prev = GENESIS
            if os.path.exists(self.log_path):
                with open(self.log_path, "rb") as f:
                    try:
                        f.seek(-4096, os.SEEK_END)
                    except OSError:
                        f.seek(0)
                    tail = f.read().decode().strip().splitlines()
                if tail:
                    prev = json.loads(tail[-1])["entry_hash"]
            entry = {
                "ts": time.time(),
                "node": details.pop("node", None),
                "event": event,
                "details": details,
                "prev_hash": prev,
            }
            entry["entry_hash"] = digest(entry)
            with open(self.log_path, "a") as f:
                f.write(json.dumps(entry, sort_keys=True) + "\n")
                f.flush()
                os.fsync(f.fileno())
            return entry

    def read_audit(self) -> list[dict]:
        with self._audit_lock:
            if not os.path.exists(self.log_path):
                return []
            with open(self.log_path) as f:
                entries = [json.loads(line) for line in f if line.strip()]
            # Verify the hash chain on every read: tampering is detectable.
            prev = GENESIS
            for entry in entries:
                body = {k: v for k, v in entry.items() if k != "entry_hash"}
                if entry["prev_hash"] != prev or digest(body) != entry["entry_hash"]:
                    raise ValueError("audit log chain broken")
                prev = entry["entry_hash"]
            return entries


def verify_seal(verifier, seal: dict, verifier_id: str) -> bool:
    """Check the master's notarized seal notice against its content."""
    if verifier is None:
        return False
    base = {
        "window_id": seal["window_id"],
        "members": seal["members"],
    }
    # seal_hash commits to (window, members); the signature covers the
    # full notice including that hash.  Each verifier has its own key,
    # so it looks up its personal signature.
    if digest(base) != seal["seal_hash"]:
        return False
    notice = dict(base)
    notice["seal_hash"] = seal["seal_hash"]
    signature_hex = seal.get("signatures", {}).get(verifier_id)
    if signature_hex is None:
        return False
    return verifier.verify(canonical(notice), bytes.fromhex(signature_hex))
