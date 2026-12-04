"""Hotline node: holds the private count, speaks additive secret sharing.

Round 1 (before sealing):
    x_i is split into r_i1, r_i2 with r_i1 + r_i2 == x_i (mod p).  Each
    share goes to exactly one statistics machine over its pairwise
    confidential channel.

Fallback round (only after a machine is dead and the master seal is known):
    Hotlines exchange fresh pairwise masks m_ij over hotline-to-hotline
    confidential channels.  For pair i<j, i subtracts m_ij and j adds it,
    so masks cancel in the aggregate.  Each hotline hands the surviving
    machine only z_i = r_i,dead + mask terms, never its raw count.
"""

from __future__ import annotations

import secrets

from .callback import CALLBACK_METHODS, CallbackScheduler
from .handoff import HANDOFF_METHODS, HandoffManager
from .merge import MERGE_METHODS, MergeManager
from .net import RpcClient, RpcError, RpcServer
from .pki import FIELD_MOD, HOTLINES, NodeContext, digest, load_input
from .state import NodeStore, modp, verify_seal


class HotlineNode:
    def __init__(self, ctx: NodeContext):
        self.ctx = ctx
        self.store = NodeStore(ctx.state_dir)
        self.rpc = RpcClient(ctx)
        # Callback work-order handoff flow shares this node's independent
        # persisted state and the same three-station cluster.
        self.handoffs = HandoffManager(ctx, self.store, self.rpc)
        # Appointment-based callbacks: the station books a slot seat and the
        # simulated endpoint places the call; work slots stay in handoffs.
        self.callbacks = CallbackScheduler(ctx, self.store, self.rpc,
                                          self.handoffs)
        self.handoffs.callbacks = self.callbacks
        # One appeal may have been opened as several tickets at different
        # stations; the merge manager folds them into a single master
        # ticket while keeping every original id resolvable.
        self.merges = MergeManager(ctx, self.store, self.rpc, self.handoffs)
        self.handoffs.merges = self.merges
        self.server = RpcServer(
            ctx, self.handle,
            lock_free_methods={"DRIVE_FALLBACK"}
            | set(HANDOFF_METHODS) | set(CALLBACK_METHODS)
            | set(MERGE_METHODS))

    # ------------------------------------------------------------------
    def handle(self, peer: str, method: str, params: dict) -> dict:
        if method in HANDOFF_METHODS:
            return self.handoffs.handle(peer, method, params)
        if method in CALLBACK_METHODS:
            return self.callbacks.handle(peer, method, params)
        if method in MERGE_METHODS:
            return self.merges.handle(peer, method, params)
        handler = {
            "PING": self._ping,
            "GET_STATUS": self._get_status,
            "START_WINDOW": self._start_window,
            "DISPATCH_SHARES": self._dispatch_shares,
            "MASK_REQUEST": self._mask_request,
            "SEAL": self._seal,
            "FALLBACK_COLLECT": self._fallback_collect,
            "DRIVE_FALLBACK": self._drive_fallback,
            "TEST_RESEND_SHARE": self._test_resend_share,
        }.get(method)
        if handler is None:
            raise RpcError(f"unknown method {method}")
        return handler(peer, params)

    # ------------------------------------------------------------------
    def _window(self, window_id: str) -> dict:
        w = self.store.window(window_id)
        w.setdefault("shares", {})        # stat id -> share value
        w.setdefault("sent", {})          # stat id -> "delivered"|"pending"
        w.setdefault("seals", [])
        w.setdefault("masks", {})         # "A-B" -> mask held by this node
        w.setdefault("fallback", {})      # dead stat id -> z value
        return w

    def _ping(self, peer, params):
        reply = {"node": self.ctx.node_id, "role": "hotline"}
        if self.callbacks is not None:
            reply["callback_clock"] = (
                self.store.state.get("callback", {})
                .get("last_endpoint_now"))
        return reply

    def _get_status(self, peer, params):
        window_id = params.get("window_id")
        if window_id is None:
            return {"windows": list(self.store.state["windows"].keys())}
        if not self.store.has_window(window_id):
            return {"known": False}
        w = self.store.window(window_id)
        # Never expose the raw input or share values over a status query.
        return {
            "known": True,
            "sent": dict(w["sent"]),
            "sealed": len(w["seals"]) > 0,
            "fallback_done": list(w["fallback"].keys()),
        }

    def _start_window(self, peer, params):
        window_id = params["window_id"]
        if self.store.has_window(window_id):
            return {"window_id": window_id, "idempotent": True}
        count = load_input(self.ctx.state_dir)  # local file only
        r_s1 = secrets.randbelow(FIELD_MOD)
        r_s2 = modp(count - r_s1)
        w = self._window(window_id)
        w["input"] = count          # retained locally, never transmitted
        w["shares"] = {"S1": r_s1, "S2": r_s2}
        self.store.save()
        self.store.audit("WINDOW_STARTED", {
            "node": self.ctx.node_id, "window_id": window_id,
            "input_retained_locally": True,
        })
        return {"window_id": window_id, "idempotent": False}

    def _dispatch_shares(self, peer, params):
        window_id = params["window_id"]
        if not self.store.has_window(window_id):
            raise RpcError("unknown window")
        w = self.store.window(window_id)
        results = {}
        for stat_id in ("S1", "S2"):
            if w["sent"].get(stat_id) == "delivered":
                results[stat_id] = "already_delivered"
                continue
            payload = {
                "window_id": window_id,
                "hotline": self.ctx.node_id,
                "share": w["shares"][stat_id],
            }
            reply = self.rpc.call_raw(stat_id, "SHARE", payload)
            if reply["ok"]:
                w["sent"][stat_id] = "delivered"
                results[stat_id] = "delivered"
            else:
                # Keep the share locally; a crashed machine is handled by
                # the fallback protocol after sealing.
                w["sent"][stat_id] = "pending"
                results[stat_id] = f"pending ({reply['error']})"
        self.store.save()
        self.store.audit("SHARES_DISPATCHED", {
            "node": self.ctx.node_id, "window_id": window_id,
            "results": results,
        })
        return results

    def _mask_request(self, peer, params):
        """Higher-id hotline fetches the pair mask from the lower-id peer.

        Request/reply only: the mask comes back inside this reply, so the
        server never opens a second connection while holding its lock.
        The lower-id peer is the sole generator for its pair masks.
        """
        window_id = params["window_id"]
        pair = params["pair"]
        a, b = sorted(pair.split("-"))
        if (self.ctx.node_id, peer) != (a, b):
            raise RpcError("only the lower-id peer answers mask requests")
        w = self._window(window_id)
        key = f"{a}-{b}"
        if key not in w["masks"]:
            mask = secrets.randbelow(FIELD_MOD)
            w["masks"][key] = mask
            self.store.save()
            self.store.audit("MASK_GENERATED", {
                "node": self.ctx.node_id, "window_id": window_id,
                "pair": key,
            })
        return {"mask": w["masks"][key]}

    def _seal(self, peer, params):
        seal = params["seal"]
        if not verify_seal(self.ctx.notary, seal, self.ctx.node_id):
            self.store.audit("SEAL_REJECTED", {
                "node": self.ctx.node_id,
                "window_id": seal.get("window_id"), "reason": "bad_notary",
            })
            raise RpcError("seal notary verification failed")
        window_id = seal["window_id"]
        w = self._window(window_id)
        if any(s["seal_hash"] == seal["seal_hash"] for s in w["seals"]):
            return {"idempotent": True}
        if w["seals"]:
            raise RpcError("conflicting seal for window")
        w["seals"].append(seal)
        self.store.save()
        self.store.audit("SEAL_ACCEPTED", {
            "node": self.ctx.node_id, "window_id": window_id,
            "members": seal["members"],
            "self_in_set": self.ctx.node_id in seal["members"],
        })
        return {"accepted": True}

    def _ensure_masks(self, w: dict, window_id: str, members: list[str]) -> None:
        """Pairwise mask agreement: lower id generates, higher id fetches.

        No server ever makes an outbound call while answering one: the
        higher-id member asks and receives the mask in the same reply.
        """
        me = self.ctx.node_id
        ordered = sorted(members)
        for other in ordered:
            if other == me:
                continue
            a, b = sorted((me, other))
            key = f"{a}-{b}"
            if key in w["masks"]:
                continue
            if me == a:
                # Lower id generates and keeps the pair mask locally; it
                # hands the value out only when the peer requests it.
                w["masks"][key] = secrets.randbelow(FIELD_MOD)
                self.store.audit("MASK_GENERATED", {
                    "node": me, "window_id": window_id, "pair": key,
                })
            else:
                reply = self.rpc.call(a, "MASK_REQUEST", {
                    "window_id": window_id, "pair": key,
                })
                w["masks"][key] = int(reply["mask"]) % FIELD_MOD
                self.store.audit("MASK_RECEIVED", {
                    "node": me, "window_id": window_id,
                    "pair": key, "from": a,
                })
        self.store.save()

    def _fallback_collect(self, peer, params):
        seal = params["seal"]
        dead_stat = params["dead_stat"]
        if dead_stat not in ("S1", "S2"):
            raise RpcError("bad dead stat")
        if not verify_seal(self.ctx.notary, seal, self.ctx.node_id):
            raise RpcError("seal notary verification failed")
        window_id = seal["window_id"]
        members = sorted(seal["members"])
        if self.ctx.node_id not in members:
            raise RpcError("hotline is not a member of the sealed set")
        if peer not in ("S1", "S2") or peer == dead_stat:
            raise RpcError("fallback must be driven by the surviving stat")
        w = self._window(window_id)
        if not any(s["seal_hash"] == seal["seal_hash"] for s in w["seals"]):
            w["seals"].append(seal)
        if dead_stat in w["fallback"]:
            self.store.audit("FALLBACK_DUP_REQUEST", {
                "node": self.ctx.node_id, "window_id": window_id,
                "dead_stat": dead_stat,
            })
            return {"z": w["fallback"][dead_stat], "idempotent": True}

        self._ensure_masks(w, window_id, members)
        w = self.store.window(window_id)
        me = self.ctx.node_id
        z = w["shares"][dead_stat]
        for other in members:
            if other == me:
                continue
            a, b = sorted((me, other))
            key = f"{a}-{b}"
            mask = w["masks"][key]
            if me == a:                       # lower id subtracts
                z = modp(z - mask)
            else:                             # higher id adds
                z = modp(z + mask)
        w["fallback"][dead_stat] = z
        self.store.save()
        self.store.audit("FALLBACK_Z_PRODUCED", {
            "node": me, "window_id": window_id,
            "dead_stat": dead_stat,
            "members": members,
        })
        return {"z": z, "idempotent": False}

    def _drive_fallback(self, peer, params):
        """A member hotline asks the surviving stat to run the fallback.

        The driver only forwards the seal; the stat machine remains the
        security boundary and re-verifies the notary and set binding.
        """
        seal = params["seal"]
        dead_stat = params["dead_stat"]
        if not verify_seal(self.ctx.notary, seal, self.ctx.node_id):
            raise RpcError("seal notary verification failed")
        if self.ctx.node_id not in seal["members"]:
            raise RpcError("only member hotlines drive fallback")
        survivor = "S2" if dead_stat == "S1" else "S1"
        reply = self.rpc.call_raw(survivor, "FALLBACK_PUBLISH", {
            "window_id": seal["window_id"],
            "dead_stat": dead_stat,
            "seal": seal,
        })
        if not reply["ok"]:
            raise RpcError(f"surviving stat refused: {reply['error']}")
        return reply["result"]

    def _test_resend_share(self, peer, params):
        """Drill-only: this hotline itself (re)sends a share to a stat.

        Optional ``override`` lets the drill send a conflicting value, so
        the stat machine's duplicate/conflict/late rules can be exercised
        with an authentic hotline identity.
        """
        window_id = params["window_id"]
        stat_id = params["stat_id"]
        if stat_id not in ("S1", "S2"):
            raise RpcError("bad stat id")
        w = self.store.window(window_id)
        share = int(params.get("override", w["shares"][stat_id]))
        if not 0 <= share < FIELD_MOD:
            raise RpcError("share out of field")
        reply = self.rpc.call_raw(stat_id, "SHARE", {
            "window_id": window_id,
            "hotline": self.ctx.node_id,
            "share": share,
        })
        if not reply["ok"]:
            # Surface the stat machine's refusal as this RPC's failure so
            # call_raw/call classify it correctly.
            raise RpcError(reply.get("error", "stat rejected share"))
        return reply["result"]
