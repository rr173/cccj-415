"""Master station: declares the sealed participant set for each window.

It learns *only* the set of participant identities -- never counts,
shares, masks or totals.  The seal notice is notarized with a distinct
per-verifier key, so no single other node can forge a seal that convinces
a third party.
"""

from __future__ import annotations

from .crypto import NotaryKey
from .net import RpcError, RpcServer
from .pki import HOTLINES, MASTER, MasterContext, canonical, digest
from .state import NodeStore


class MasterNode:
    def __init__(self, ctx: MasterContext):
        self.ctx = ctx
        self.store = NodeStore(ctx.state_dir)
        self.server = RpcServer(ctx, self.handle)

    def _window(self, window_id: str) -> dict:
        w = self.store.window(window_id)
        w.setdefault("seal", None)
        return w

    def handle(self, peer: str, method: str, params: dict) -> dict:
        handler = {
            "PING": self._ping,
            "GET_STATUS": self._get_status,
            "GET_AUDIT": self._get_audit,
            "CLOSE_WINDOW": self._close_window,
            "GET_SEAL": self._get_seal,
        }.get(method)
        if handler is None:
            raise RpcError(f"unknown method {method}")
        return handler(peer, params)

    def _ping(self, peer, params):
        return {"node": MASTER, "role": "master"}

    def _get_status(self, peer, params):
        return {
            wid: {"members": w["seal"]["members"] if w["seal"] else None}
            for wid, w in self.store.state["windows"].items()
        }

    def _get_audit(self, peer, params):
        return {"entries": self.store.read_audit()}

    def _notarize(self, notice: dict) -> dict:
        signatures = {}
        for verifier, notary in self.ctx.notary_keys.items():
            signatures[verifier] = notary.sign(canonical(notice)).hex()
        return {
            "window_id": notice["window_id"],
            "members": notice["members"],
            "seal_hash": notice["seal_hash"],
            "signatures": signatures,
            "issuer": MASTER,
        }

    def _close_window(self, peer, params):
        window_id = params["window_id"]
        members = sorted(params["members"])
        if len(set(members)) < 2:
            raise RpcError("at least two participants required")
        if any(m not in HOTLINES for m in members):
            raise RpcError("unknown hotline in set")
        w = self._window(window_id)
        if w["seal"] is not None:
            if w["seal"]["members"] == members:
                return {"idempotent": True, "seal": w["seal"]}
            self.store.audit("CLOSE_REJECTED_ALT_SET", {
                "node": MASTER, "window_id": window_id,
                "existing": w["seal"]["members"], "attempted": members,
            })
            raise RpcError("window already closed with a different set")
        notice = {
            "window_id": window_id,
            "members": members,
            "seal_hash": None,
        }
        notice["seal_hash"] = digest(
            {k: v for k, v in notice.items() if k != "seal_hash"})
        seal = self._notarize(notice)
        w["seal"] = seal
        self.store.save()
        self.store.audit("WINDOW_CLOSED", {
            "node": MASTER, "window_id": window_id,
            "members": members, "seal_hash": seal["seal_hash"],
        })
        return {"idempotent": False, "seal": seal}

    def _get_seal(self, peer, params):
        window_id = params["window_id"]
        if not self.store.has_window(window_id):
            raise RpcError("unknown window")
        w = self.store.window(window_id)
        if w["seal"] is None:
            raise RpcError("window not closed")
        return {"seal": w["seal"]}
