"""Statistics machine node: share acceptor, aggregator and publisher.

Privacy invariant: this machine's entire disk plus every message it ever
received contains, per hotline, only one additive share -- a value uniform
over the field and independent of that hotline's count.  In fallback mode
the additional z_i values each contain a fresh pairwise mask unknown to
this machine, so they are likewise uniform on their own.

Publication discipline:
  * a window is bound to the master's notarized seal hash;
  * at most one publication exists per window, identical on every query;
  * shares after sealing are rejected, conflicting duplicates rejected;
  * a second set / second seal for the same window is rejected, so two
    set-specific results that could be subtracted can never be produced.
"""

from __future__ import annotations

from .net import RpcClient, RpcError, RpcServer
from .pki import FIELD_MOD, HOTLINES, NodeContext, digest
from .state import NodeStore, modp, verify_seal


class StatNode:
    def __init__(self, ctx: NodeContext):
        self.ctx = ctx
        self.me = ctx.node_id
        self.peer = "S2" if self.me == "S1" else "S1"
        self.store = NodeStore(ctx.state_dir)
        self.rpc = RpcClient(ctx)
        self.server = RpcServer(ctx, self.handle)

    def _window(self, window_id: str) -> dict:
        w = self.store.window(window_id)
        w.setdefault("shares", {})        # hotline -> {"share","sha","stage"}
        w.setdefault("seal", None)
        w.setdefault("publication", None)
        w.setdefault("fallback", None)
        return w

    def handle(self, peer: str, method: str, params: dict) -> dict:
        handler = {
            "PING": self._ping,
            "GET_STATUS": self._get_status,
            "GET_AUDIT": self._get_audit,
            "GET_PUBLICATION": self._get_publication,
            "SHARE": self._share,
            "SEAL": self._seal,
            "PARTIAL": self._partial,
            "PUBLISH": self._publish,
            "FALLBACK_PUBLISH": self._fallback_publish,
        }.get(method)
        if handler is None:
            raise RpcError(f"unknown method {method}")
        return handler(peer, params)

    # ------------------------------------------------------------------
    def _ping(self, peer, params):
        return {"node": self.me, "role": "stat"}

    def _get_status(self, peer, params):
        out = {}
        for window_id, w in self.store.state["windows"].items():
            out[window_id] = {
                "shares": {
                    h: {"sha": rec["sha"], "stage": rec["stage"]}
                    for h, rec in w["shares"].items()
                },
                "sealed": w["seal"] is not None,
                "published": w["publication"] is not None,
                "fallback": w["fallback"] is not None,
            }
        return out

    def _get_audit(self, peer, params):
        return {"entries": self.store.read_audit()}

    def _get_publication(self, peer, params):
        window_id = params["window_id"]
        if not self.store.has_window(window_id):
            raise RpcError("unknown window")
        w = self.store.window(window_id)
        if w["publication"] is None:
            return {"published": False}
        return {"published": True, "publication": w["publication"]}

    # ------------------------------------------------------------------
    def _share(self, peer, params):
        if peer not in HOTLINES:
            raise RpcError("only hotlines submit shares")
        window_id = params["window_id"]
        hotline = params["hotline"]
        if hotline != peer:
            raise RpcError("identity mismatch")
        share = int(params["share"])
        if not 0 <= share < FIELD_MOD:
            raise RpcError("share out of field")
        w = self._window(window_id)
        if w["seal"] is not None:
            self.store.audit("SHARE_REJECTED_LATE", {
                "node": self.me, "window_id": window_id,
                "hotline": hotline, "reason": "window_sealed",
            })
            raise RpcError("window already sealed; late share rejected")
        record = {"share": share, "sha": digest(share), "stage": "pre_seal"}
        existing = w["shares"].get(hotline)
        if existing is not None:
            if existing["sha"] == record["sha"]:
                self.store.audit("SHARE_DUP_ACK", {
                    "node": self.me, "window_id": window_id,
                    "hotline": hotline,
                })
                return {"status": "duplicate_identical",
                        "sha": record["sha"]}
            self.store.audit("SHARE_REJECTED_CONFLICT", {
                "node": self.me, "window_id": window_id,
                "hotline": hotline,
                "existing_sha": existing["sha"],
                "new_sha": record["sha"],
            })
            raise RpcError("conflicting share from hotline; rejected")
        w["shares"][hotline] = record
        self.store.save()
        self.store.audit("SHARE_ACCEPTED", {
            "node": self.me, "window_id": window_id,
            "hotline": hotline, "sha": record["sha"],
        })
        return {"status": "accepted", "sha": record["sha"]}

    def _seal(self, peer, params):
        seal = params["seal"]
        if not verify_seal(self.ctx.notary, seal, self.ctx.node_id):
            self.store.audit("SEAL_REJECTED", {
                "node": self.me, "window_id": seal.get("window_id"),
                "reason": "bad_notary",
            })
            raise RpcError("seal notary verification failed")
        window_id = seal["window_id"]
        members = seal["members"]
        if len(set(members)) < 2 or any(m not in HOTLINES for m in members):
            raise RpcError("invalid member set")
        w = self._window(window_id)
        if w["seal"] is not None:
            if w["seal"]["seal_hash"] == seal["seal_hash"]:
                return {"idempotent": True}
            self.store.audit("SEAL_REJECTED_ALT_SET", {
                "node": self.me, "window_id": window_id,
                "existing": w["seal"]["seal_hash"],
                "attempted": seal["seal_hash"],
            })
            raise RpcError("window already sealed to a different set")
        w["seal"] = seal
        # Non-members never enter the computation; their pre-seal shares
        # stay on disk for auditing and are explicitly excluded here.
        excluded = [h for h in w["shares"] if h not in members]
        self.store.save()
        self.store.audit("SEAL_ACCEPTED", {
            "node": self.me, "window_id": window_id,
            "members": members, "excluded_non_members": excluded,
            "member_shares_present": [
                h for h in members if h in w["shares"]
            ],
        })
        return {"accepted": True, "excluded_non_members": excluded}

    # ------------------------------------------------------------------
    def _member_shares(self, w: dict, members: list[str]) -> list[int]:
        missing = [h for h in members if h not in w["shares"]]
        if missing:
            raise RpcError(f"missing shares from {missing}")
        return [w["shares"][h]["share"] for h in sorted(members)]

    def _partial(self, peer, params):
        if peer != self.peer:
            raise RpcError("partial sums are machine-to-machine only")
        window_id = params["window_id"]
        w = self.store.window(window_id)
        if w["seal"] is None:
            raise RpcError("window not sealed")
        members = w["seal"]["members"]
        total = sum(self._member_shares(w, members)) % FIELD_MOD
        self.store.audit("PARTIAL_SERVED", {
            "node": self.me, "window_id": window_id, "to": peer,
        })
        # Only the aggregate leaves this machine; individual shares don't.
        return {"partial": total}

    def _publication_record(self, window_id, seal, total, mode, evidence):
        record = {
            "window_id": window_id,
            "members": sorted(seal["members"]),
            "seal_hash": seal["seal_hash"],
            "total": total,
            "mode": mode,
            "publisher": self.me,
            "evidence": evidence,
        }
        record["result_id"] = digest({
            "window_id": window_id,
            "seal_hash": seal["seal_hash"],
            "total": total,
        })
        return record

    def _publish(self, peer, params):
        window_id = params["window_id"]
        seal_attempt = params.get("seal")
        w = self.store.window(window_id)
        if w["seal"] is None:
            raise RpcError("window not sealed")
        seal = w["seal"]
        if seal_attempt is not None and \
                seal_attempt.get("seal_hash") != seal["seal_hash"]:
            self.store.audit("PUBLISH_REJECTED_ALT_SET", {
                "node": self.me, "window_id": window_id,
            })
            raise RpcError("refusing to publish a different set for window")
        if w["publication"] is not None:
            return {"idempotent": True, "publication": w["publication"]}

        members = seal["members"]
        own_partial = sum(self._member_shares(w, members)) % FIELD_MOD
        # The other machine's partial sum: one RPC, aggregate only.
        remote = self.rpc.call(self.peer, "PARTIAL",
                               {"window_id": window_id})
        other_partial = int(remote["partial"]) % FIELD_MOD
        total = (own_partial + other_partial) % FIELD_MOD
        record = self._publication_record(
            window_id, seal, total, "dual_machine",
            {"own_partial": own_partial, "peer_partial": other_partial,
             "peer": self.peer})
        w["publication"] = record
        self.store.save()
        self.store.audit("PUBLISHED", {
            "node": self.me, "window_id": window_id,
            "members": record["members"], "total": total,
            "mode": record["mode"], "result_id": record["result_id"],
        })
        return {"idempotent": False, "publication": record}

    def _fallback_publish(self, peer, params):
        if peer not in HOTLINES:
            raise RpcError("fallback is driven by member hotlines")
        window_id = params["window_id"]
        dead_stat = params["dead_stat"]
        seal = params["seal"]
        if dead_stat != self.peer:
            raise RpcError("fallback only valid for the dead machine")
        if not verify_seal(self.ctx.notary, seal, self.ctx.node_id):
            raise RpcError("seal notary verification failed")
        w = self.store.window(window_id)
        if w["seal"] is None:
            raise RpcError("window not sealed on this machine")
        if w["seal"]["seal_hash"] != seal["seal_hash"]:
            self.store.audit("FALLBACK_REJECTED_ALT_SET", {
                "node": self.me, "window_id": window_id,
            })
            raise RpcError("seal does not match the window's sealed set")
        if w["publication"] is not None:
            return {"idempotent": True, "publication": w["publication"]}

        members = seal["members"]
        # Prove the peer is actually permanently gone.
        probe = self.rpc.call_raw(self.peer, "PING", {})
        if probe["ok"]:
            raise RpcError("peer machine is alive; fallback not permitted")

        z_values = {}
        for hotline in sorted(members):
            reply = self.rpc.call(hotline, "FALLBACK_COLLECT", {
                "window_id": window_id, "dead_stat": dead_stat,
                "seal": seal,
            })
            z_values[hotline] = int(reply["z"])
        masked_share_sum = sum(z_values.values()) % FIELD_MOD
        own_partial = sum(self._member_shares(w, members)) % FIELD_MOD
        total = (own_partial + masked_share_sum) % FIELD_MOD
        w["fallback"] = {"dead_stat": dead_stat, "z": z_values}
        record = self._publication_record(
            window_id, seal, total, "single_machine_fallback",
            {"dead_stat": dead_stat,
             "masked_share_sum": masked_share_sum,
             "own_partial": own_partial,
             "z_sha": {h: digest(v) for h, v in z_values.items()}})
        w["publication"] = record
        self.store.save()
        self.store.audit("FALLBACK_PUBLISHED", {
            "node": self.me, "window_id": window_id,
            "members": record["members"], "total": total,
            "dead_stat": dead_stat, "result_id": record["result_id"],
        })
        return {"idempotent": False, "publication": record}
