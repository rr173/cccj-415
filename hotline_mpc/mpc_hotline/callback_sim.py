"""Simulated outbound-call endpoint (identity ``X``), independently runnable.

``run_node.py <cluster> X`` starts it as its own long-lived process with
its own durable state directory (``<cluster>/x/state.json`` + hash-chained
``audit.log``).  It replaces the telephony system: tickets only ever carry
synthetic numbers and never touch a real phone line.  It is *not* part of
the hourly MPC statistics pipeline and no callback data ever reaches
S1/S2/M.

Discipline implemented here
---------------------------
* ``CALL_SUBMIT`` is keyed by ``reservation_id`` and content-bound.  The
  caller must present the reservation's content hash; the same id with a
  different hash is refused (``CONTENT_MISMATCH``) and a durable rejection
  receipt is recorded.  Re-sending identical content is idempotent and
  returns the original receipt.
* The receipt's ``accepted_at`` is the simulated endpoint's *receipt time*
  and is the only authority for "was this call actually placed": once a
  receipt exists, the station's due-execution window is measured from that
  timestamp, not from the (fault-prone) station clock.
* A reservation can produce at most one outplaced call: after a receipt
  exists every further submit returns that same receipt with
  ``idempotent=True``.  ``dispatched`` / ``answered`` are set once and
  can never be rewritten.
* ``SET_FAULTS`` / ``CLEAR_FAULTS`` let an operator simulate an outage
  (endpoint refuses new receipts, keeps the receipts it already has) and a
  deliberately lost receipt (``DROP_RECEIPT_QUERY`` answers "not found"
  for one reservation while the receipt stays durable on disk).  Reboots
  keep everything: the endpoint is just a restarted process reading its
  own state file.
"""

from __future__ import annotations

import os
import time

from .net import RpcError, RpcServer
from .pki import CALLBACK, HOTLINES, NodeContext, digest
from .state import NodeStore

# RPC method names handled by the simulated endpoint.  All run lock-free in
# the TCP server; the endpoint has its own lock and never calls out.
CALLBACK_METHODS = frozenset({
    "PING",
    "GET_STATUS",
    "CALL_SUBMIT",
    "CALL_QUERY",
    "CALL_RECEIPTS",
    "SET_FAULTS",
    "CLEAR_FAULTS",
})

E_CONTENT = "CONTENT_MISMATCH"
E_LOST = "RECEIPT_LOST"
E_BAD_PARAMS = "BAD_PARAMS"


def callback_content_sha(reservation_id: str, station: str, ticket_id: str,
                         slot_id: str, dest_number: str) -> str:
    """Content binding for one outbound call (synthetic number only)."""
    return digest({
        "reservation_id": reservation_id,
        "station": station,
        "ticket_id": ticket_id,
        "slot_id": slot_id,
        "dest_number": dest_number,
    })


class CallbackSimNode:
    """Simulated outbound-call endpoint with a durable receipt log."""

    def __init__(self, ctx: NodeContext):
        self.ctx = ctx
        self.me = ctx.node_id
        self.store = NodeStore(ctx.state_dir)
        state = self.store.state
        state.setdefault("receipts", {})
        state.setdefault("rejections", {})
        state.setdefault("faults", {"refuse_submit": False,
                                    "drop_query": [], "reason": None,
                                    "answered": False})
        state.setdefault("clock", None)   # simulated time override, if any
        self.store.save()
        # Endpoint-local lock; RPC methods run lock-free in the TCP server.
        import threading
        self.lock = threading.RLock()
        self.server = RpcServer(ctx, self.handle,
                                lock_free_methods=set(CALLBACK_METHODS))

    # ------------------------------------------------------------------
    def _audit(self, event: str, details: dict) -> None:
        details = dict(details)
        details["node"] = self.me
        self.store.audit(event, details)

    def _save(self) -> None:
        self.store.save()

    # ------------------------------------------------------------------
    def handle(self, peer: str, method: str, params: dict) -> dict:
        if method not in CALLBACK_METHODS:
            raise RpcError(f"unknown callback-sim method {method}")
        fn = {
            "PING": self._ping,
            "GET_STATUS": self._status,
            "CALL_SUBMIT": self._submit,
            "CALL_QUERY": self._query,
            "CALL_RECEIPTS": self._receipts,
            "SET_FAULTS": self._set_faults,
            "CLEAR_FAULTS": self._clear_faults,
        }[method]
        return fn(peer, params)

    def _ping(self, peer: str, p: dict) -> dict:
        return {"node": self.me, "role": "callback_sim"}

    def _status(self, peer: str, p: dict) -> dict:
        # The receipt clock is public to the three stations / operator; it
        # carries no ticket data, so it is safe on any authenticated peer.
        with self.lock:
            return {
                "node": self.me,
                "role": "callback_sim",
                "now": self._now(),
                "clock_overridden": self.store.state.get("clock") is not None,
                "receipts": len(self.store.state["receipts"]),
                "faults": dict(self.store.state["faults"]),
            }

    def _now(self) -> float:
        """Endpoint clock; the only authority for call receipt times.

        A drill operator may pin it (``SET_FAULTS {"clock": t}``) so
        appointment windows can be reproduced without sleeping.
        """
        return float(self.store.state.get("clock") or time.time())

    # ------------------------------------------------------------------
    def _require_ops(self, peer: str) -> None:
        if peer != "OPS":
            raise RpcError(f"operator command requires OPS channel, got {peer}")

    def _public_receipt(self, r: dict) -> dict:
        return {
            "reservation_id": r["reservation_id"],
            "station": r["station"],
            "ticket_id": r["ticket_id"],
            "slot_id": r["slot_id"],
            "dest_number": r["dest_number"],
            "content_sha": r["content_sha"],
            "accepted_at": r["accepted_at"],
            "dispatched": r["dispatched"],
            "dispatched_at": r.get("dispatched_at"),
            "answered": r["answered"],
            "answered_at": r.get("answered_at"),
            "attempts": r.get("attempts", 1),
            "slot_id": r.get("slot_id"),
            "note": r.get("note"),
        }

    def _submit(self, peer: str, p: dict) -> dict:
        if peer in HOTLINES:
            if str(p.get("station", "")) != peer:
                raise RpcError(f"BAD_PEER: station identity does not match channel")
        elif peer != "OPS":
            raise RpcError(f"only hotline stations submit calls, got {peer}")
        rid = str(p.get("reservation_id", ""))
        sha = str(p.get("content_sha", ""))
        if not rid or not sha:
            raise RpcError(f"{E_BAD_PARAMS}: reservation_id and content_sha required")
        with self.lock:
            faults = self.store.state["faults"]
            existing = self.store.state["receipts"].get(rid)
            if existing is not None:
                if existing["content_sha"] != sha:
                    rejection = {
                        "reservation_id": rid,
                        "station": str(p.get("station", "")),
                        "presented_sha": sha,
                        "bound_sha": existing["content_sha"],
                        "at": self._now(),
                        "reason": E_CONTENT,
                    }
                    self.store.state["rejections"][rid] = rejection
                    self._save()
                    self._audit("CALL_SUBMIT_CONTENT_MISMATCH", {
                        "reservation_id": rid,
                        "bound_sha": existing["content_sha"],
                        "presented_sha": sha})
                    raise RpcError(
                        f"{E_CONTENT}: reservation {rid} is already bound to "
                        f"different call content; same id with different "
                        f"content is rejected")
                # Same id + same content: idempotent, never dials twice.
                self._audit("CALL_SUBMIT_IDEMPOTENT", {
                    "reservation_id": rid})
                out = self._public_receipt(existing)
                out["idempotent"] = True
                return out
            if faults.get("refuse_submit"):
                # No receipt is recorded.  The endpoint is merely unable to
                # take the call right now; this says nothing about whether
                # the reservation was ever dialled.
                self._audit("CALL_SUBMIT_REFUSED_OUTAGE", {
                    "reservation_id": rid,
                    "reason": faults.get("reason")})
                raise RpcError(
                    "SIM_UNAVAILABLE: simulated endpoint is in an outage; "
                    "no receipt recorded, the reservation remains undecided")
            now = self._now()
            slot_start = p.get("slot_start")
            slot_end = p.get("slot_end")
            if slot_start is not None and slot_end is not None:
                # The endpoint decides whether the call is within its own
                # appointment window [start, end).  A refusal here means no
                # receipt and no dial, so the station may release the seat.
                if not (float(slot_start) <= now < float(slot_end)):
                    self._audit("CALL_OUT_OF_WINDOW", {
                        "reservation_id": rid,
                        "endpoint_now": now,
                        "slot_start": float(slot_start),
                        "slot_end": float(slot_end)})
                    raise RpcError(
                        f"OUT_OF_WINDOW: endpoint time {now} is outside "
                        f"[{slot_start}, {slot_end}); call not placed and no "
                        f"receipt recorded")
            receipt_answered = bool(p.get("answered",
                                          faults.get("answered", False)))
            receipt = {
                "reservation_id": rid,
                "station": str(p.get("station", "")),
                "ticket_id": str(p.get("ticket_id", "")),
                "slot_id": str(p.get("slot_id", "")),
                "dest_number": str(p.get("dest_number", "")),
                "content_sha": sha,
                "accepted_at": now,
                "dispatched": True,
                "dispatched_at": now,
                "answered": receipt_answered,
                "answered_at": now if receipt_answered else None,
                "attempts": 1,
                "note": "simulated outbound call; synthetic number only",
            }
            self.store.state["receipts"][rid] = receipt
            self._save()
            self._audit("CALL_RECEIVED", {
                "reservation_id": rid, "station": receipt["station"],
                "ticket_id": receipt["ticket_id"],
                "slot_id": receipt["slot_id"],
                "accepted_at": now, "answered": receipt["answered"]})
            if p.get("_crash_after_receipt"):
                # Drill: the receipt is durable but the reply never leaves
                # this process (write-then-restart on the endpoint side).
                os._exit(137)
            out = self._public_receipt(receipt)
            out["idempotent"] = False
            return out

    def _query(self, peer: str, p: dict) -> dict:
        if peer not in HOTLINES and peer != "OPS":
            raise RpcError(f"receipt query requires a station or OPS channel, got {peer}")
        rid = str(p.get("reservation_id", ""))
        with self.lock:
            faults = self.store.state["faults"]
            if rid in faults.get("drop_query", []):
                # Simulated lost receipt: the durable record is untouched,
                # so this answer must never be read as "never dialled".
                self._audit("CALL_QUERY_DROPPED", {
                    "reservation_id": rid})
                return {"found": False, "reason": E_LOST, "reservation_id": rid}
            receipt = self.store.state["receipts"].get(rid)
            if receipt is None:
                return {"found": False, "reason": "not_found",
                        "reservation_id": rid}
            out = self._public_receipt(receipt)
            out["found"] = True
            out["reason"] = None
            return out

    def _receipts(self, peer: str, p: dict) -> dict:
        if peer not in HOTLINES and peer != "OPS":
            raise RpcError(f"receipt listing requires a station or OPS channel, got {peer}")
        with self.lock:
            station_filter = p.get("station")
            receipts = [
                self._public_receipt(r)
                for r in self.store.state["receipts"].values()
                if not station_filter or r.get("station") == station_filter
            ]
            rejected = []
            for r in self.store.state["rejections"].values():
                if not station_filter or r.get("station") == station_filter:
                    rejected.append(dict(r))
            return {
                "station": self.me,
                "count": len(receipts),
                "receipts": receipts,
                "rejections": rejected,
                "faults": dict(self.store.state["faults"]),
            }

    # ------------------------------------------------------------------
    # Drill controls (OPS only)
    # ------------------------------------------------------------------
    def _set_faults(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        with self.lock:
            faults = self.store.state["faults"]
            if "refuse_submit" in p:
                faults["refuse_submit"] = bool(p["refuse_submit"])
            if "drop_query" in p:
                faults["drop_query"] = [str(x) for x in p["drop_query"]]
            if "reason" in p:
                faults["reason"] = p["reason"]
            if "clock" in p:
                self.store.state["clock"] = (None if p["clock"] is None
                                             else float(p["clock"]))
            if "answered" in p:
                faults["answered"] = bool(p["answered"])
            self._save()
            self._audit("FAULTS_SET", {
                "faults": dict(faults),
                "clock": self.store.state.get("clock")})
            return {"faults": dict(faults),
                    "clock": self.store.state.get("clock")}

    def _clear_faults(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        with self.lock:
            self.store.state["faults"] = {"refuse_submit": False,
                                          "drop_query": [], "reason": None,
                                          "answered": False}
            self._save()
            self._audit("FAULTS_CLEARED", {})
            return {"faults": dict(self.store.state["faults"])}


__all__ = ["CallbackSimNode", "CALLBACK_METHODS",
           "callback_content_sha", "CALLBACK"]
