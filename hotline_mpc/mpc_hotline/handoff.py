"""Callback work-order handoff flow between the three hotline stations.

The three hotline nodes A/B/C are the *stations* (站点).  Each station keeps
its own independent persistent state in its NodeStore (``state.json`` plus
the hash-chained ``audit.log``).  A callback ticket has no content beyond a
unique id; the hourly MPC statistics pipeline never touches these records.

Domain rules implemented here
----------------------------
* Each station has a configurable capacity = max number of *unfinished
  tickets it is currently responsible for*.  Locally created tickets and
  tickets accepted from another station share that one ledger.
* Only the station holding a ticket's current local ownership may initiate a
  handoff for it or mark it complete (enforced on every RPC).
* At most one unfinished handoff per ticket (``active_handoff`` pointer and
  a CAS-guarded handoff record).
* While a handoff is pending at the origin the ticket cannot be completed
  there, but its quota entry is kept (the slot is still reserved).
* The receiver's officer decides confirm/reject.  Confirm is an atomic
  check-and-occupy against the receiver's ledger: if the last slot was
  taken by a concurrent local create (or anything else), confirm is
  explicitly refused with ``CAPACITY_FULL`` and the handoff ends rejected.
* Reject / successful withdraw return the ticket to the origin; the
  receiver never held a ledger entry for an undecided offer, and any stale
  placeholder is reconciled/released.
* Confirm success transfers ownership: the origin releases its ledger entry,
  the receiver reserves one; the receiver may complete or forward to a third
  station (a brand-new handoff id; old handoff records can never influence
  it).  Completion releases the owning station's entry.

Failure semantics
-----------------
Every cross-station transition is keyed by the immutable ``handoff_id`` and
bound to a content hash (same id + different content is refused).  The
receiver's handoff mirror is the decision authority and only moves
``offered -> confirmed | rejected | withdrawn`` once; terminal records are
immutable and replays are idempotent.  Therefore confirm-vs-withdraw races
have exactly one winner, late duplicate/stale messages are no-ops, and a
lost reply is never interpreted as rejection: ``RESUME_HANDOFF`` with the
original id pulls the durable outcome, converges both stations and cleans
up ledger placeholders.  Resending the same operation never reserves or
releases a slot twice (ledger keys are ticket ids and every transition is
CAS + keyed).

All RPC methods in this module are registered *lock-free* in the TCP server:
the manager uses its own lock for state critical sections and never holds it
across an outbound RPC, which avoids cross-station callback deadlocks
(confirm pushes to the origin while a withdraw from the origin may be in
flight).
"""

from __future__ import annotations

import json
import os
import secrets
import threading
import time

from .net import RpcError, json_atomic_write
from .pki import HOTLINES, digest

# RPC method names handled by the handoff manager.  The TCP server runs all
# of them without its global lock (see module docstring).
HANDOFF_METHODS = frozenset({
    "TICKET_CREATE",
    "TICKET_LIST",
    "TICKET_GET",
    "TICKET_COMPLETE",
    "QUOTA_GET",
    "CAPACITY_SET",
    "HANDOFF_REQUEST",
    "HANDOFF_CONFIRM",
    "HANDOFF_REJECT",
    "HANDOFF_WITHDRAW",
    "HANDOFF_RESUME",
    "HANDOFF_GET",
    "HANDOFF_SYNC",
    "HANDOFF_OFFER",
    "HANDOFF_OUTCOME",
})

DEFAULT_CAPACITY = 5

# Ticket record statuses that occupy a station's quota.
COUNTED_STATUSES = {"open", "handoff_pending", "active"}
# Terminal / non-counting local ticket statuses.
NON_COUNTED_STATUSES = {
    "offered",     # incoming offer not yet decided (receiver mirror)
    "declined",    # receiver rejected the offer
    "withdrawn",   # offer withdrawn by origin before decision
    "transferred", # origin copy after a confirmed handoff (slot released)
    "done",        # completed (slot returned)
}

# Error-code prefixes carried in RpcError messages (the wire reply only has
# a string, so callers classify on the ``CODE:`` prefix).
E_CAPACITY = "CAPACITY_FULL"
E_NOT_OWNER = "NOT_OWNER"
E_UNKNOWN_TICKET = "UNKNOWN_TICKET"
E_UNKNOWN_HO = "UNKNOWN_HANDOFF"
E_CONTENT = "CONTENT_MISMATCH"
E_BAD_PEER = "BAD_PEER"
E_BAD_STATE = "BAD_STATE"
E_PENDING = "HANDOFF_PENDING"
E_TERMINAL = "HANDOFF_TERMINAL"
E_BAD_PARAMS = "BAD_PARAMS"
E_CALLBACK_ACTIVE = "CALLBACK_ACTIVE"
E_MERGE_PENDING = "MERGE_PENDING"


def make_error(code: str, message: str) -> RpcError:
    return RpcError(f"{code}: {message}")


def error_code(error: str | None) -> str | None:
    """First error code in the message (server errors may nest one)."""
    if not error:
        return None
    for piece in error.split(":"):
        code = piece.strip()
        if code and " " not in code:
            return code
    return error.split(":", 1)[0].strip() or None


def write_capacity_file(state_dir: str, capacity: int) -> None:
    """Persist a station's configured capacity next to its keys/state."""
    if not isinstance(capacity, int) or capacity < 0:
        raise ValueError("capacity must be a non-negative int")
    os.makedirs(state_dir, exist_ok=True)
    json_atomic_write(os.path.join(state_dir, "capacity.json"),
                      {"capacity": capacity})


def read_capacity_file(state_dir: str) -> int | None:
    path = os.path.join(state_dir, "capacity.json")
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return int(json.load(f)["capacity"])


def new_handoff_id(station: str) -> str:
    return f"HO-{station}-{secrets.token_hex(5).upper()}"


def new_ticket_id(station: str) -> str:
    return f"T-{station}-{int(time.time() * 1000) % 100000:05d}-" \
           f"{secrets.token_hex(2).upper()}"


def quota_invariants(state: dict, station: str) -> dict:
    """Offline/online audit of the quota ledger against ticket records."""
    quota = state.get("quota", {})
    entries = quota.get("entries", {})
    capacity = int(quota.get("capacity", DEFAULT_CAPACITY))
    tickets = state.get("tickets", {})
    problems: list[str] = []
    if len(entries) > capacity:
        problems.append(
            f"occupied {len(entries)} exceeds capacity {capacity}")
    for tid, entry in entries.items():
        t = tickets.get(tid)
        if t is None:
            problems.append(f"ledger entry for missing ticket {tid}")
            continue
        if t.get("status") not in COUNTED_STATUSES:
            problems.append(
                f"ledger entry {tid} but ticket status={t.get('status')} "
                f"is not counted")
        if t.get("owner") != station:
            problems.append(
                f"ledger entry {tid} but ticket owner={t.get('owner')}")
    for tid, t in tickets.items():
        if t.get("status") in COUNTED_STATUSES and tid not in entries:
            problems.append(f"counted ticket {tid} has no ledger entry")
    return {
        "station": station,
        "capacity": capacity,
        "occupied": len(entries),
        "free": capacity - len(entries),
        "problems": problems,
        "ok": not problems,
    }


class HandoffManager:
    """Per-station handoff state machine and quota ledger."""

    def __init__(self, ctx, store, rpc):
        self.ctx = ctx
        self.me = ctx.node_id
        self.store = store
        self.rpc = rpc
        self.lock = threading.RLock()
        # Set by HotlineNode once the callback scheduler exists; directly
        # constructed managers (tests) simply have no callbacks attached.
        self.callbacks = None
        # Likewise for the multi-ticket merge coordinator (merge.py).
        self.merges = None

        state = store.state
        state.setdefault("tickets", {})
        state.setdefault("handoffs", {})
        quota = state.setdefault("quota", {})
        quota.setdefault("capacity", DEFAULT_CAPACITY)
        quota.setdefault("entries", {})
        cap_file = read_capacity_file(ctx.state_dir)
        if cap_file is not None:
            if cap_file < 0:
                raise ValueError("capacity.json invalid")
            quota["capacity"] = cap_file
        store.save()

    # ------------------------------------------------------------------
    # small helpers (all callers hold self.lock for read-modify-write)
    # ------------------------------------------------------------------
    @property
    def tickets(self) -> dict:
        return self.store.state["tickets"]

    @property
    def handoffs(self) -> dict:
        return self.store.state["handoffs"]

    @property
    def quota(self) -> dict:
        return self.store.state["quota"]

    def _now(self) -> float:
        return time.time()

    def _audit(self, event: str, details: dict) -> None:
        details = dict(details)
        details["node"] = self.me
        self.store.audit(event, details)

    def _save(self) -> None:
        self.store.save()

    def _content_sha(self, tid: str, content: str, frm: str, to: str) -> str:
        return digest({"ticket_id": tid, "content": content,
                       "from": frm, "to": to})

    def _quota_snapshot_locked(self) -> dict:
        entries = self.quota["entries"]
        cap = int(self.quota["capacity"])
        return {
            "station": self.me,
            "capacity": cap,
            "occupied": len(entries),
            "free": cap - len(entries),
            "entries": {tid: dict(e) for tid, e in entries.items()},
        }

    def _public_ticket(self, t: dict | None) -> dict | None:
        if t is None:
            return None
        return {
            "ticket_id": t["ticket_id"],
            "content": t.get("content", t["ticket_id"]),
            "created_by": t.get("created_by"),
            "origin": t.get("origin"),
            "owner": t.get("owner"),
            "status": t["status"],
            "active_handoff": t.get("active_handoff"),
            "created_at": t.get("created_at"),
            "completed_at": t.get("completed_at"),
            "transferred_to": t.get("transferred_to"),
            # Merge pointers are part of every ticket view so an original
            # number always answers "which master now, which ids came in".
            "root_id": t.get("root_id", t["ticket_id"]),
            "merged_into": t.get("merged_into"),
            "merged_ids": list(t.get("merged_ids", [])),
            "merge_ids": list(t.get("merge_ids", [])),
        }

    def _public_ho(self, ho: dict | None) -> dict | None:
        if ho is None:
            return None
        phase = ho["phase"]
        withdraw = ho.get("withdraw") or {}
        offer = ho.get("offer") or {}
        decision = ho.get("decision")
        if phase == "pending":
            if withdraw.get("requested"):
                state = "withdraw_pending"
            elif offer.get("delivered"):
                state = "pending_confirmation"
            else:
                state = "pending_delivery"
        else:
            state = phase
        return {
            "handoff_id": ho["handoff_id"],
            "ticket_id": ho["ticket_id"],
            "content_sha": ho["content_sha"],
            "role": ho.get("role"),
            "from": ho["from"],
            "to": ho["to"],
            "phase": phase,
            "state": state,
            "outcome": phase if phase in ("confirmed", "rejected",
                                           "withdrawn") else None,
            "created_at": ho.get("created_at"),
            "offer": dict(offer),
            "decision": dict(decision) if decision else None,
            "withdraw": dict(withdraw) if withdraw else None,
            "outcome_push": dict(ho.get("outcome_push") or {}),
            "history": list(ho.get("history", [])),
        }

    def _require_ops(self, peer: str) -> None:
        if peer != "OPS":
            raise make_error(E_BAD_PEER,
                            f"operator command requires OPS channel, got {peer}")

    def _check_merge_blocks_locked(self, t: dict, action: str) -> None:
        """A ticket claimed by an undecided unsettled merge is frozen."""
        if self.merges is None:
            return
        reason = self.merges.blocking_reason_locked(t["ticket_id"])
        if reason is not None:
            self._audit("TICKET_BLOCKED_BY_MERGE", {
                "ticket_id": t["ticket_id"], "action": action,
                "reason": reason})
            raise make_error(
                E_MERGE_PENDING,
                f"cannot {action} ticket {t['ticket_id']}: {reason}. "
                f"Resume the merge with its original id once every station "
                f"is reachable; other tickets are unaffected")

    def _check_callback_blocks_locked(self, t: dict, action: str) -> None:
        """A ticket whose callback can still dial / is undecided is locked.

        Other tickets on the same station are unaffected.
        """
        if self.callbacks is None:
            return
        tid = t["ticket_id"]
        reason = self.callbacks.blocking_reason_locked(tid)
        if reason is not None:
            self._audit("TICKET_BLOCKED_BY_CALLBACK", {
                "ticket_id": tid, "action": action, "reason": reason})
            raise make_error(
                E_CALLBACK_ACTIVE,
                f"cannot {action} ticket {tid}: {reason}. Wait for the "
                f"call to be placed and its result known (or cancel an "
                f"undialled reservation); other tickets are unaffected")

    def _require_hotline_peer(self, peer: str) -> str:
        if peer not in HOTLINES:
            raise make_error(E_BAD_PEER, f"peer {peer} is not a hotline station")
        return peer

    def _add_history(self, ho: dict, event: str, **detail) -> None:
        entry = {"at": self._now(), "event": event}
        entry.update(detail)
        ho.setdefault("history", []).append(entry)

    def _release_entry_locked(self, tid: str) -> dict | None:
        """Idempotent ledger release; returns the removed entry or None."""
        return self.quota["entries"].pop(tid, None)

    def _reconcile_ledger_locked(self) -> dict:
        """Make the ledger exactly match counted ticket records.

        Removes stale placeholders (tickets that are done/transferred/
        declined/withdrawn/offered or missing) and repairs missing entries
        for counted tickets.  This is the crash-recovery 'cleanup temporary
        occupancy' step; every action is idempotent.
        """
        removed, added = [], []
        for tid, entry in list(self.quota["entries"].items()):
            t = self.tickets.get(tid)
            if t is None or t.get("status") not in COUNTED_STATUSES \
                    or t.get("owner") != self.me:
                self.quota["entries"].pop(tid, None)
                removed.append({"ticket_id": tid,
                               "reason": (t or {}).get("status", "missing"),
                               "entry": entry})
        for tid, t in self.tickets.items():
            if t.get("status") in COUNTED_STATUSES and \
                    t.get("owner") == self.me and tid not in self.quota["entries"]:
                self.quota["entries"][tid] = {
                    "reason": "repaired", "at": self._now(),
                    "handoff_id": t.get("active_handoff")}
                added.append(tid)
        if removed or added:
            self._audit("QUOTA_LEDGER_RECONCILED", {
                "removed": removed, "added": added,
                "occupied": len(self.quota["entries"]),
                "capacity": self.quota["capacity"]})
            self._save()
        return {"removed": removed, "added": added,
                "quota": self._quota_snapshot_locked(),
                "invariants": quota_invariants(self.store.state, self.me)}

    # ------------------------------------------------------------------
    # RPC entry point
    # ------------------------------------------------------------------
    def handle(self, peer: str, method: str, params: dict) -> dict:
        handler = {
            "TICKET_CREATE": self._create_ticket,
            "TICKET_LIST": self._list_tickets,
            "TICKET_GET": self._get_ticket,
            "TICKET_COMPLETE": self._complete_ticket,
            "QUOTA_GET": self._quota_get,
            "CAPACITY_SET": self._capacity_set,
            "HANDOFF_REQUEST": self._request_handoff,
            "HANDOFF_CONFIRM": self._confirm,
            "HANDOFF_REJECT": self._reject,
            "HANDOFF_RESUME": self._resume,
            "HANDOFF_GET": self._get_handoff,
            "HANDOFF_SYNC": self._sync,
            "HANDOFF_OFFER": self._offer,
            "HANDOFF_OUTCOME": self._outcome,
            "HANDOFF_WITHDRAW": self._withdraw,
        }.get(method)
        if handler is None:
            raise RpcError(f"unknown handoff method {method}")
        return handler(peer, params)

    # ------------------------------------------------------------------
    # Operator: tickets and quota
    # ------------------------------------------------------------------
    def _create_ticket(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        tid = str(p.get("ticket_id") or new_ticket_id(self.me))
        content = str(p.get("content") or tid)
        with self.lock:
            existing = self.tickets.get(tid)
            if existing is not None:
                # Idempotent retry of the same creation.  The ticket content
                # is its unique number, so same id always means same content.
                return {"ticket": self._public_ticket(existing),
                        "quota": self._quota_snapshot_locked(),
                        "idempotent": True}
            cap = int(self.quota["capacity"])
            if len(self.quota["entries"]) >= cap:
                self._audit("TICKET_CREATE_CAPACITY_FULL", {
                    "ticket_id": tid, "capacity": cap,
                    "occupied": len(self.quota["entries"])})
                raise make_error(
                    E_CAPACITY,
                    f"station {self.me} at capacity {cap}; "
                    f"cannot create {tid}")
            now = self._now()
            ticket = {
                "ticket_id": tid,
                "content": content,
                "created_by": self.me,
                "origin": self.me,
                "owner": self.me,
                "status": "open",
                "active_handoff": None,
                "created_at": now,
                "completed_at": None,
                "handoffs": [],
                "history": [{"at": now, "event": "TICKET_CREATED",
                             "by": peer}],
            }
            self.tickets[tid] = ticket
            self.quota["entries"][tid] = {
                "reason": "local_create", "at": now, "handoff_id": None}
            self._save()
            self._audit("TICKET_CREATED", {
                "ticket_id": tid, "content": content,
                "occupied": len(self.quota["entries"]),
                "capacity": cap})
            return {"ticket": self._public_ticket(ticket),
                    "quota": self._quota_snapshot_locked(),
                    "idempotent": False}

    def _list_tickets(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        with self.lock:
            return {
                "station": self.me,
                "tickets": [self._public_ticket(t)
                            for t in self.tickets.values()],
                "quota": self._quota_snapshot_locked(),
            }

    def _get_ticket(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        tid = str(p.get("ticket_id", ""))
        with self.lock:
            t = self.tickets.get(tid)
            if t is None:
                return {"known": False, "ticket_id": tid, "station": self.me}
            hos = [self._public_ho(self.handoffs[hid])
                   for hid in t.get("handoffs", [])
                   if hid in self.handoffs]
            return {"known": True, "station": self.me,
                    "ticket": self._public_ticket(t),
                    "handoffs": hos,
                    "quota": self._quota_snapshot_locked()}

    def _complete_ticket(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        tid = str(p.get("ticket_id", ""))
        with self.lock:
            t = self.tickets.get(tid)
            if t is None:
                raise make_error(E_UNKNOWN_TICKET, f"station {self.me} has no ticket {tid}")
            if t.get("status") == "done":
                return {"ticket": self._public_ticket(t),
                        "quota": self._quota_snapshot_locked(),
                        "idempotent": True}
            if t.get("owner") != self.me:
                raise make_error(
                    E_NOT_OWNER,
                    f"ticket {tid} is owned by {t.get('owner')}, "
                    f"station {self.me} cannot complete it")
            if t.get("status") == "handoff_pending":
                raise make_error(
                    E_PENDING,
                    f"ticket {tid} has an unfinished handoff "
                    f"{t.get('active_handoff')}; origin cannot complete it "
                    f"until the outcome is known")
            self._check_callback_blocks_locked(t, "complete")
            self._check_merge_blocks_locked(t, "complete")
            if t.get("status") not in ("open", "active"):
                raise make_error(E_BAD_STATE,
                                 f"ticket {tid} status={t.get('status')} "
                                 f"is not completable")
            now = self._now()
            t["status"] = "done"
            t["completed_at"] = now
            t["active_handoff"] = None
            t.setdefault("history", []).append(
                {"at": now, "event": "TICKET_COMPLETED", "by": peer})
            removed = self._release_entry_locked(tid)
            self._save()
            self._audit("TICKET_COMPLETED", {
                "ticket_id": tid, "by": self.me,
                "ledger_entry_released": removed is not None,
                "occupied": len(self.quota["entries"])})
            return {"ticket": self._public_ticket(t),
                    "quota": self._quota_snapshot_locked(),
                    "idempotent": False}

    def _quota_get(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        with self.lock:
            inv = quota_invariants(self.store.state, self.me)
            return {"quota": self._quota_snapshot_locked(),
                    "invariants": inv}

    def _capacity_set(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        try:
            cap = int(p["capacity"])
        except (KeyError, TypeError, ValueError):
            raise make_error(E_BAD_PARAMS, "capacity must be an integer")
        if cap < 0:
            raise make_error(E_BAD_PARAMS, "capacity must be >= 0")
        with self.lock:
            old = int(self.quota["capacity"])
            self.quota["capacity"] = cap
            write_capacity_file(self.ctx.state_dir, cap)
            self._save()
            self._audit("CAPACITY_CHANGED", {"old": old, "new": cap,
                                             "by": peer,
                                             "occupied": len(self.quota["entries"])})
            return {"quota": self._quota_snapshot_locked()}

    def _get_handoff(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        hid = str(p.get("handoff_id", ""))
        with self.lock:
            ho = self.handoffs.get(hid)
            if ho is None:
                return {"known": False, "handoff_id": hid, "station": self.me}
            t = self.tickets.get(ho["ticket_id"])
            return {"known": True, "station": self.me,
                    "handoff": self._public_ho(ho),
                    "ticket": self._public_ticket(t),
                    "quota": self._quota_snapshot_locked()}

    # ------------------------------------------------------------------
    # Operator: origin initiates a handoff
    # ------------------------------------------------------------------
    def _request_handoff(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        tid = str(p.get("ticket_id", ""))
        to = str(p.get("to", ""))
        if to not in HOTLINES or to == self.me:
            raise make_error(E_BAD_PARAMS,
                             f"bad target station {to!r}; choose one of {HOTLINES}")
        hid = str(p.get("handoff_id") or new_handoff_id(self.me))
        with self.lock:
            t = self.tickets.get(tid)
            if t is None:
                raise make_error(E_UNKNOWN_TICKET,
                                 f"only a ticket owned by {self.me} can be "
                                 f"handed off; no local ticket {tid}")
            existing = self.handoffs.get(hid)
            if existing is not None:
                sha = self._content_sha(tid, t.get("content", tid),
                                        self.me, to)
                if existing["content_sha"] != sha or \
                        existing["ticket_id"] != tid or \
                        existing["to"] != to:
                    self._audit("HANDOFF_ID_CONTENT_MISMATCH", {
                        "handoff_id": hid, "ticket_id": tid,
                        "reason": "same handoff id reused with different content"})
                    raise make_error(
                        E_CONTENT,
                        f"handoff id {hid} is already bound to different "
                        f"content ({existing['ticket_id']} -> "
                        f"{existing['from']}->{existing['to']}); "
                        f"same id with different content is rejected")
                # Retry of the same request: converge delivery below.
                ho = existing
                replay = True
            else:
                if t.get("owner") != self.me:
                    raise make_error(E_NOT_OWNER,
                                     f"ticket {tid} owner is {t.get('owner')}")
                if t.get("status") == "done":
                    raise make_error(E_BAD_STATE,
                                     f"ticket {tid} already completed")
                if t.get("status") == "handoff_pending" or \
                        t.get("active_handoff"):
                    raise make_error(
                        E_PENDING,
                        f"ticket {tid} already has an unfinished handoff "
                        f"{t.get('active_handoff')}; one at a time")
                self._check_callback_blocks_locked(t, "hand off")
                self._check_merge_blocks_locked(t, "hand off")
                if t.get("status") not in ("open", "active"):
                    raise make_error(E_BAD_STATE,
                                     f"ticket {tid} status={t.get('status')} "
                                     f"cannot be handed off")
                sha = self._content_sha(tid, t.get("content", tid),
                                        self.me, to)
                now = self._now()
                ho = {
                    "handoff_id": hid,
                    "ticket_id": tid,
                    "content_sha": sha,
                    "from": self.me,
                    "to": to,
                    "role": "origin",
                    "phase": "pending",
                    "created_at": now,
                    "offer": {"delivered": False, "at": None, "error": None},
                    "decision": None,
                    "withdraw": None,
                    "outcome_push": {"delivered": False, "at": None,
                                     "error": None},
                    "history": [{"at": now, "event": "HANDOFF_REQUESTED",
                                 "by": peer, "to": to}],
                }
                self.handoffs[hid] = ho
                t["status"] = "handoff_pending"
                t["active_handoff"] = hid
                t.setdefault("handoffs", []).append(hid)
                entry = self.quota["entries"].get(tid)
                if entry is not None:
                    # Same slot, now earmarked for the outgoing handoff.
                    entry["reason"] = "outgoing_pending"
                    entry["handoff_id"] = hid
                self._save()
                self._audit("HANDOFF_REQUESTED", {
                    "handoff_id": hid, "ticket_id": tid, "to": to,
                    "quota_kept_at_origin": True,
                    "occupied": len(self.quota["entries"])})
                replay = False

        # Deliver the offer.  This call is deliberately outside the manager
        # lock; a failure leaves the handoff durably pending (never rejected).
        offer_params = {
            "handoff_id": hid,
            "ticket_id": tid,
            "content": t.get("content", tid),
            "content_sha": ho["content_sha"],
            "from": self.me,
            "to": to,
            "ticket_created_at": t.get("created_at"),
        }
        reply = self.rpc.call_raw(to, "HANDOFF_OFFER", offer_params,
                                  timeout=6.0)
        with self.lock:
            if reply["ok"]:
                ho["offer"] = {"delivered": True, "at": self._now(),
                               "error": None}
                self._add_history(ho, "OFFER_DELIVERED", to=to)
                self._audit("HANDOFF_OFFER_DELIVERED",
                            {"handoff_id": hid, "to": to})
            else:
                ho["offer"] = {"delivered": False, "at": self._now(),
                               "error": reply.get("error")}
                self._add_history(ho, "OFFER_DELIVERY_FAILED",
                                  error=reply.get("error"))
                self._audit("HANDOFF_OFFER_DELIVERY_FAILED", {
                    "handoff_id": hid, "to": to,
                    "error": reply.get("error")})
            self._save()
            return {
                "handoff": self._public_ho(ho),
                "ticket": self._public_ticket(self.tickets[tid]),
                "quota": self._quota_snapshot_locked(),
                "delivery_ok": reply["ok"],
                "delivery_error": reply.get("error"),
                "idempotent_replay": replay,
                "message": ("pending_confirmation" if reply["ok"]
                            else "pending_delivery: peer unreachable; "
                                 "resume with the original handoff id"),
            }

    # ------------------------------------------------------------------
    # Receiver officer: confirm / reject
    # ------------------------------------------------------------------
    def _confirm(self, peer: str, p: dict) -> dict:
        return self._decide(peer, p, accept=True)

    def _reject(self, peer: str, p: dict) -> dict:
        return self._decide(peer, p, accept=False)

    def _decide(self, peer: str, p: dict, accept: bool) -> dict:
        self._require_ops(peer)
        hid = str(p.get("handoff_id", ""))
        reason = str(p.get("reason") or
                     ("officer_confirm" if accept else "officer_reject"))
        crash_after_commit = bool(p.get("_crash_after_commit"))
        push_payload: dict | None = None
        fatal: tuple[str, str] | None = None
        result: dict = {}
        with self.lock:
            ho = self.handoffs.get(hid)
            if ho is None:
                raise make_error(E_UNKNOWN_HO,
                                 f"station {self.me} has no handoff {hid}")
            if ho.get("role") != "receiver" or ho.get("to") != self.me:
                raise make_error(E_BAD_PEER,
                                 f"station {self.me} is not the receiver of "
                                 f"handoff {hid}")
            phase = ho["phase"]
            if phase in ("confirmed", "rejected", "withdrawn"):
                # Idempotent replay of a decision already durable here.
                return {
                    "handoff": self._public_ho(ho),
                    "quota": self._quota_snapshot_locked(),
                    "idempotent": True,
                    "decision": phase,
                    "message": f"handoff already {phase}",
                }
            if phase != "offered":
                raise make_error(E_BAD_STATE,
                                 f"handoff {hid} phase={phase} not decidable")
            tid = ho["ticket_id"]
            now = self._now()
            t = self.tickets.get(tid)
            if accept:
                cap = int(self.quota["capacity"])
                occupied = len(self.quota["entries"])
                if tid not in self.quota["entries"] and occupied >= cap:
                    # The last slot is gone (e.g. a concurrent local create
                    # won the atomic check).  Explicit capacity rejection:
                    # the handoff settles rejected and the ticket goes back.
                    ho["phase"] = "rejected"
                    ho["decision"] = {"outcome": "reject",
                                      "reason": "capacity_full",
                                      "at": now, "by": peer}
                    self._add_history(ho, "CONFIRM_REFUSED_CAPACITY",
                                      capacity=cap, occupied=occupied)
                    if t is not None and t.get("status") == "offered":
                        t["status"] = "declined"
                    self._save()
                    self._audit("HANDOFF_CONFIRM_CAPACITY_FULL", {
                        "handoff_id": hid, "ticket_id": tid,
                        "capacity": cap, "occupied": occupied,
                        "competitor": "concurrent quota claimant"})
                    push_payload = self._outcome_payload(ho)
                    fatal = (E_CAPACITY,
                             f"receiver {self.me} has no free quota "
                             f"(capacity={cap}, occupied={occupied}); "
                             f"handoff {hid} explicitly rejected")
                else:
                    # Atomic accept: ticket mirror becomes owned here and the
                    # ledger keyed by ticket id reserves exactly one slot.
                    if t is None:
                        t = {"ticket_id": tid,
                             "content": ho.get("content", tid),
                             "created_by": ho["from"],
                             "origin": ho["from"]}
                        self.tickets[tid] = t
                    t.update({
                        "content": ho.get("content", t.get("content", tid)),
                        "created_by": t.get("created_by", ho["from"]),
                        "origin": t.get("origin", ho["from"]),
                        "owner": self.me,
                        "status": "active",
                        "active_handoff": None,
                        "completed_at": None,
                        "accepted_handoff": hid,
                        "accepted_at": now,
                    })
                    t.setdefault("handoffs", []).append(hid)
                    t.setdefault("history", []).append(
                        {"at": now, "event": "TICKET_ACCEPTED",
                         "handoff_id": hid, "by": peer})
                    self.quota["entries"][tid] = {
                        "reason": "handoff_accept", "handoff_id": hid,
                        "from": ho["from"], "at": now}
                    ho["phase"] = "confirmed"
                    ho["decision"] = {"outcome": "confirm", "reason": reason,
                                      "at": now, "by": peer}
                    self._add_history(ho, "CONFIRMED", by=peer)
                    self._save()  # durable commit (atomic + fsync)
                    self._audit("HANDOFF_CONFIRMED", {
                        "handoff_id": hid, "ticket_id": tid,
                        "from": ho["from"], "to": self.me,
                        "occupied": len(self.quota["entries"]),
                        "capacity": cap})
                    self._audit("QUOTA_RESERVE", {
                        "ticket_id": tid, "handoff_id": hid,
                        "reason": "handoff_accept",
                        "occupied": len(self.quota["entries"])})
                    push_payload = self._outcome_payload(ho)
                    result = {
                        "handoff": self._public_ho(ho),
                        "ticket": self._public_ticket(t),
                        "quota": self._quota_snapshot_locked(),
                        "idempotent": False, "decision": "confirmed",
                    }
                    if crash_after_commit:
                        # Simulate "write committed, reply not yet sent, then
                        # restart": the process dies immediately; the disk
                        # record above is the settled outcome to resume from.
                        os._exit(137)
            else:
                ho["phase"] = "rejected"
                ho["decision"] = {"outcome": "reject", "reason": reason,
                                  "at": now, "by": peer}
                self._add_history(ho, "REJECTED", reason=reason, by=peer)
                if t is not None and t.get("status") == "offered":
                    t["status"] = "declined"
                    t.setdefault("history", []).append(
                        {"at": now, "event": "OFFER_DECLINED",
                         "handoff_id": hid, "reason": reason})
                removed = self._release_entry_locked(tid)
                self._save()
                self._audit("HANDOFF_REJECTED", {
                    "handoff_id": hid, "ticket_id": tid,
                    "reason": reason, "ledger_released": removed is not None})
                if removed is not None:
                    self._audit("QUOTA_RELEASE", {
                        "ticket_id": tid, "handoff_id": hid,
                        "reason": "reject_cleanup"})
                push_payload = self._outcome_payload(ho)
                result = {
                    "handoff": self._public_ho(ho),
                    "ticket": self._public_ticket(t),
                    "quota": self._quota_snapshot_locked(),
                    "idempotent": False, "decision": "rejected",
                }

        # Best-effort outcome push to the origin, outside the manager lock.
        if push_payload is not None:
            self._push_outcome(push_payload, ho["from"])
        if fatal is not None:
            raise make_error(fatal[0], fatal[1])
        return result

    def _outcome_payload(self, ho: dict) -> dict:
        outcome = ho["phase"]
        return {
            "handoff_id": ho["handoff_id"],
            "ticket_id": ho["ticket_id"],
            "content_sha": ho["content_sha"],
            "outcome": outcome,
            "reason": (ho.get("decision") or {}).get("reason"),
            "at": (ho.get("decision") or {}).get("at", self._now()),
            "from": self.me,
            "to": ho["from"],
        }

    def _push_outcome(self, payload: dict, origin: str) -> None:
        reply = self.rpc.call_raw(origin, "HANDOFF_OUTCOME", payload,
                                  timeout=6.0)
        with self.lock:
            ho = self.handoffs.get(payload["handoff_id"])
            if ho is None:
                return
            ho["outcome_push"] = {
                "delivered": bool(reply.get("ok")),
                "at": self._now(),
                "error": None if reply.get("ok") else reply.get("error"),
            }
            if reply.get("ok"):
                self._add_history(ho, "OUTCOME_PUSHED",
                                  outcome=payload["outcome"])
            else:
                self._add_history(ho, "OUTCOME_PUSH_FAILED",
                                  error=reply.get("error"))
            self._save()

    # ------------------------------------------------------------------
    # Operator: origin withdraws (applied through the receiver CAS)
    # ------------------------------------------------------------------
    def _withdraw(self, peer: str, p: dict) -> dict:
        # Same method name is used by the receiver-side peer message; the
        # caller identity decides the path.
        if peer in HOTLINES:
            return self._withdraw_message(peer, p)
        self._require_ops(peer)
        hid = str(p.get("handoff_id", ""))
        with self.lock:
            ho = self.handoffs.get(hid)
            if ho is None:
                raise make_error(E_UNKNOWN_HO,
                                 f"station {self.me} has no handoff {hid}")
            if ho.get("role") != "origin":
                raise make_error(E_BAD_PEER,
                                 f"handoff {hid} is not originated by {self.me}")
            if ho["phase"] in ("confirmed", "rejected", "withdrawn"):
                return {
                    "handoff": self._public_ho(ho),
                    "quota": self._quota_snapshot_locked(),
                    "idempotent": True,
                    "withdraw_effective": ho["phase"] == "withdrawn",
                    "message": f"handoff already {ho['phase']}",
                }
            now = self._now()
            ho["withdraw"] = {"requested": True, "requested_at": now,
                              "at": None, "by": peer, "status": "requested"}
            self._add_history(ho, "WITHDRAW_REQUESTED", by=peer)
            self._save()
            self._audit("HANDOFF_WITHDRAW_REQUESTED",
                        {"handoff_id": hid, "ticket_id": ho["ticket_id"],
                         "to": ho["to"]})
            payload = {
                "handoff_id": hid,
                "ticket_id": ho["ticket_id"],
                "content_sha": ho["content_sha"],
                "from": self.me,
                "to": ho["to"],
            }
            target = ho["to"]

        reply = self.rpc.call_raw(target, "HANDOFF_WITHDRAW", payload,
                                  timeout=6.0)
        with self.lock:
            ho = self.handoffs[hid]
            if not reply["ok"]:
                # No reply is NOT a rejection: keep the request outstanding
                # and let RESUME with the same id converge later.
                ho["withdraw"]["status"] = "unanswered"
                ho["withdraw"]["error"] = reply.get("error")
                self._add_history(ho, "WITHDRAW_NO_REPLY",
                                  error=reply.get("error"))
                self._save()
                self._audit("HANDOFF_WITHDRAW_UNANSWERED", {
                    "handoff_id": hid, "error": reply.get("error")})
                return {
                    "handoff": self._public_ho(ho),
                    "quota": self._quota_snapshot_locked(),
                    "state": "withdraw_pending",
                    "delivery_ok": False,
                    "delivery_error": reply.get("error"),
                    "message": "withdraw request unanswered; not a "
                               "rejection; resume with the original id",
                }
            remote = reply["result"]
            remote_outcome = remote.get("outcome")
            self._apply_remote_terminal_locked(
                ho, remote_outcome,
                reason=remote.get("reason") or "withdraw",
                withdraw=True)
            ho["withdraw"]["at"] = self._now()
            ho["withdraw"]["status"] = "settled"
            ho["withdraw"]["remote_idempotent"] = bool(
                remote.get("idempotent"))
            self._save()
            self._audit("HANDOFF_WITHDRAW_SETTLED", {
                "handoff_id": hid, "remote_outcome": remote_outcome,
                "effective": ho["phase"] == "withdrawn"})
            return {
                "handoff": self._public_ho(ho),
                "ticket": self._public_ticket(self.tickets.get(ho["ticket_id"])),
                "quota": self._quota_snapshot_locked(),
                "withdraw_effective": ho["phase"] == "withdrawn",
                "collision_lost": ho["phase"] == "confirmed",
                "remote_idempotent": bool(remote.get("idempotent")),
            }

    def _withdraw_message(self, peer: str, p: dict) -> dict:
        """Receiver-side CAS for an origin withdraw request."""
        self._require_hotline_peer(peer)
        hid = str(p.get("handoff_id", ""))
        with self.lock:
            ho = self.handoffs.get(hid)
            if ho is None:
                # The offer may never have been delivered (partition).  Record
                # a durable withdrawn tombstone so the original id resolves
                # and any later offer replay cannot revive the handoff.
                tid = str(p.get("ticket_id", ""))
                sha = str(p.get("content_sha", ""))
                now = self._now()
                ho = {
                    "handoff_id": hid, "ticket_id": tid, "content_sha": sha,
                    "from": peer, "to": self.me, "role": "receiver",
                    "phase": "withdrawn", "created_at": now,
                    "offer": {"delivered": False, "at": None,
                              "error": "offer never received"},
                    "decision": None,
                    "withdraw": {"at": now, "by": peer,
                                 "status": "tombstone"},
                    "outcome_push": {"delivered": False},
                    "history": [{"at": now, "event": "WITHDRAW_TOMBSTONE"}],
                }
                self.handoffs[hid] = ho
                t = self.tickets.get(tid)
                if t is None:
                    t = {"ticket_id": tid, "content": tid,
                         "created_by": peer, "origin": peer}
                    self.tickets[tid] = t
                t.update({"owner": None, "status": "withdrawn"})
                self._save()
                self._audit("HANDOFF_WITHDRAWN_TOMBSTONE",
                             {"handoff_id": hid, "ticket_id": tid, "by": peer})
                return {"outcome": "withdrawn", "idempotent": False,
                        "tombstone": True}
            if peer != ho["from"]:
                raise make_error(E_BAD_PEER,
                                 f"withdraw for {hid} must come from {ho['from']}")
            if p.get("content_sha") and p["content_sha"] != ho["content_sha"]:
                raise make_error(E_CONTENT,
                                 f"handoff {hid} content hash mismatch")
            phase = ho["phase"]
            if phase == "offered":
                now = self._now()
                ho["phase"] = "withdrawn"
                ho["withdraw"] = {"at": now, "by": peer,
                                  "status": "accepted"}
                self._add_history(ho, "WITHDRAWN", by=peer)
                t = self.tickets.get(ho["ticket_id"])
                if t is not None and t.get("status") == "offered":
                    t["status"] = "withdrawn"
                    t["owner"] = None
                    t.setdefault("history", []).append(
                        {"at": now, "event": "OFFER_WITHDRAWN",
                         "handoff_id": hid})
                removed = self._release_entry_locked(ho["ticket_id"])
                self._save()
                self._audit("HANDOFF_WITHDRAWN", {
                    "handoff_id": hid, "ticket_id": ho["ticket_id"],
                    "ledger_released": removed is not None})
                return {"outcome": "withdrawn", "idempotent": False,
                        "quota": self._quota_snapshot_locked()}
            # Terminal at the receiver: the CAS already decided.  Replays and
            # colliding late withdraws observe the immutable winner.
            return {"outcome": phase, "idempotent": True,
                    "quota": self._quota_snapshot_locked(),
                    "note": f"receiver handoff already {phase}"}

    # ------------------------------------------------------------------
    # Peer: offer delivery and outcome push
    # ------------------------------------------------------------------
    def _offer(self, peer: str, p: dict) -> dict:
        self._require_hotline_peer(peer)
        hid = str(p.get("handoff_id", ""))
        tid = str(p.get("ticket_id", ""))
        sha = str(p.get("content_sha", ""))
        frm = str(p.get("from", ""))
        to = str(p.get("to", ""))
        if frm != peer or to != self.me:
            raise make_error(E_BAD_PEER,
                             "offer envelope identity does not match channel")
        with self.lock:
            ho = self.handoffs.get(hid)
            if ho is not None:
                if ho["content_sha"] != sha or ho["ticket_id"] != tid:
                    self._audit("HANDOFF_ID_CONTENT_MISMATCH", {
                        "handoff_id": hid, "ticket_id": tid,
                        "at_receiver": self.me})
                    raise make_error(E_CONTENT,
                                     f"handoff id {hid} reused with different "
                                     f"content at receiver {self.me}")
                # Same offer resend: idempotent.  A terminal handoff must
                # never be revived by a late/replayed offer.
                return {"accepted": True, "idempotent": True,
                        "phase": ho["phase"],
                        "outcome": ho["phase"]
                        if ho["phase"] in ("confirmed", "rejected",
                                           "withdrawn") else None}
            now = self._now()
            content = str(p.get("content") or tid)
            ho = {
                "handoff_id": hid,
                "ticket_id": tid,
                "content_sha": sha,
                "from": frm,
                "to": self.me,
                "role": "receiver",
                "phase": "offered",
                "created_at": now,
                "offer": {"delivered": True, "at": now, "error": None},
                "decision": None,
                "withdraw": None,
                "outcome_push": {"delivered": False},
                "history": [{"at": now, "event": "OFFER_RECEIVED",
                             "from": frm}],
            }
            self.handoffs[hid] = ho
            t = self.tickets.get(tid)
            if t is None:
                t = {
                    "ticket_id": tid, "content": content,
                    "created_by": frm, "origin": frm, "owner": None,
                    "status": "offered", "active_handoff": hid,
                    "created_at": p.get("ticket_created_at", now),
                    "completed_at": None, "handoffs": [hid],
                    "history": [{"at": now, "event": "TICKET_OFFERED",
                                 "from": frm}],
                }
                self.tickets[tid] = t
            else:
                t["status"] = "offered"
                t["active_handoff"] = hid
                t.setdefault("handoffs", []).append(hid)
            self._save()
            self._audit("HANDOFF_OFFER_RECEIVED", {
                "handoff_id": hid, "ticket_id": tid, "from": frm,
                "note": "no quota occupied until confirm"})
            return {"accepted": True, "idempotent": False,
                    "phase": "offered"}

    def _outcome(self, peer: str, p: dict) -> dict:
        self._require_hotline_peer(peer)
        hid = str(p.get("handoff_id", ""))
        outcome = str(p.get("outcome", ""))
        if outcome not in ("confirmed", "rejected", "withdrawn"):
            raise make_error(E_BAD_PARAMS, f"bad outcome {outcome!r}")
        with self.lock:
            ho = self.handoffs.get(hid)
            if ho is None or ho.get("role") != "origin":
                raise make_error(E_UNKNOWN_HO,
                                 f"origin station {self.me} has no handoff {hid}")
            if peer != ho["to"]:
                raise make_error(E_BAD_PEER,
                                 f"outcome for {hid} must come from {ho['to']}")
            if p.get("content_sha") and p["content_sha"] != ho["content_sha"]:
                raise make_error(E_CONTENT, "outcome content hash mismatch")
            if ho["phase"] in ("confirmed", "rejected", "withdrawn"):
                same = ho["phase"] == outcome
                self._add_history(ho, "OUTCOME_DUPLICATE_IGNORED",
                                   incoming=outcome, local=ho["phase"],
                                   same=same)
                self._save()
                self._audit("HANDOFF_OUTCOME_DUPLICATE", {
                    "handoff_id": hid, "incoming": outcome,
                    "local": ho["phase"], "same": same})
                return {"applied": False, "idempotent": True,
                        "phase": ho["phase"], "same_outcome": same}
            self._apply_remote_terminal_locked(
                ho, outcome, reason=p.get("reason"),
                withdraw=(outcome == "withdrawn"))
            self._save()
            return {"applied": True, "idempotent": False,
                    "phase": ho["phase"],
                    "ticket": self._public_ticket(
                        self.tickets.get(ho["ticket_id"]))}

    def _apply_remote_terminal_locked(self, ho: dict, outcome: str,
                                     reason: str | None,
                                     withdraw: bool) -> None:
        """Converge the origin copy to the receiver's durable decision."""
        tid = ho["ticket_id"]
        now = self._now()
        t = self.tickets.get(tid)
        if outcome == "confirmed":
            ho["phase"] = "confirmed"
            ho["decision"] = {"outcome": "confirm",
                               "reason": reason or "receiver_confirm",
                               "at": now}
            self._add_history(ho, "OUTCOME_APPLIED_CONFIRMED",
                               from_peer=ho["to"])
            if t is not None:
                t["status"] = "transferred"
                t["owner"] = ho["to"]
                t["transferred_to"] = ho["to"]
                t["active_handoff"] = None
                t.setdefault("history", []).append(
                    {"at": now, "event": "OWNERSHIP_TRANSFERRED",
                     "to": ho["to"], "handoff_id": ho["handoff_id"]})
            # Origin releases its reserved slot exactly once (keyed pop).
            removed = self._release_entry_locked(tid)
            self._audit("HANDOFF_OUTCOME_APPLIED", {
                "handoff_id": ho["handoff_id"], "outcome": "confirmed",
                "ticket_id": tid, "slot_released": removed is not None,
                "occupied": len(self.quota["entries"])})
            if removed is not None:
                self._audit("QUOTA_RELEASE", {
                    "ticket_id": tid, "handoff_id": ho["handoff_id"],
                    "reason": "handoff_confirmed"})
        elif outcome == "rejected":
            ho["phase"] = "rejected"
            ho["decision"] = {"outcome": "reject",
                              "reason": reason or "receiver_reject",
                              "at": now}
            self._add_history(ho, "OUTCOME_APPLIED_REJECTED",
                              reason=reason)
            if t is not None:
                t["status"] = "open"
                t["owner"] = self.me
                t["active_handoff"] = None
                t.setdefault("history", []).append(
                    {"at": now, "event": "TICKET_RETURNED",
                     "reason": reason, "handoff_id": ho["handoff_id"]})
            # The origin slot was never released; make sure the ledger key
            # exists (it does) and is back to a plain local reservation.
            if tid not in self.quota["entries"]:
                self.quota["entries"][tid] = {
                    "reason": "local_create", "at": now,
                    "handoff_id": None}
            else:
                self.quota["entries"][tid]["reason"] = "local_create"
                self.quota["entries"][tid]["handoff_id"] = None
            self._audit("HANDOFF_OUTCOME_APPLIED", {
                "handoff_id": ho["handoff_id"], "outcome": "rejected",
                "ticket_id": tid, "ticket_returned_to_origin": True})
        else:  # withdrawn
            ho["phase"] = "withdrawn"
            ho["withdraw"] = ho.get("withdraw") or {}
            ho["withdraw"].setdefault("at", now)
            self._add_history(ho, "OUTCOME_APPLIED_WITHDRAWN")
            if t is not None:
                t["status"] = "open"
                t["owner"] = self.me
                t["active_handoff"] = None
                t.setdefault("history", []).append(
                    {"at": now, "event": "TICKET_RETURNED_AFTER_WITHDRAW",
                     "handoff_id": ho["handoff_id"]})
            if tid not in self.quota["entries"]:
                self.quota["entries"][tid] = {
                    "reason": "local_create", "at": now,
                    "handoff_id": None}
            else:
                self.quota["entries"][tid]["reason"] = "local_create"
                self.quota["entries"][tid]["handoff_id"] = None
            self._audit("HANDOFF_OUTCOME_APPLIED", {
                "handoff_id": ho["handoff_id"], "outcome": "withdrawn",
                "ticket_id": tid, "ticket_returned_to_origin": True})

    # ------------------------------------------------------------------
    # Recovery: sync (pull) and resume (converge by original handoff id)
    # ------------------------------------------------------------------
    def _sync(self, peer: str, p: dict) -> dict:
        self._require_hotline_peer(peer)
        hid = str(p.get("handoff_id", ""))
        with self.lock:
            ho = self.handoffs.get(hid)
            t = self.tickets.get(ho["ticket_id"]) if ho else None
            return {
                "station": self.me,
                "handoff": self._public_ho(ho) if ho else None,
                "ticket": self._public_ticket(t),
                "quota": self._quota_snapshot_locked(),
                "invariants": quota_invariants(self.store.state, self.me),
            }

    def _resume(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        hid = str(p.get("handoff_id", ""))
        with self.lock:
            ho = self.handoffs.get(hid)
            if ho is None:
                return {"known": False, "handoff_id": hid, "station": self.me}
            is_origin = ho.get("role") == "origin"
            counterpart = ho["to"] if is_origin else ho["from"]
            withdraw_requested = bool((ho.get("withdraw") or {}).get("requested"))
            local_snapshot = self._public_ho(ho)

        peer_reply = None
        redelivered_offer = False
        redrove_withdraw = False
        if is_origin and withdraw_requested and \
                local_snapshot["phase"] == "pending":
            # Re-drive the withdraw CAS; idempotent at the receiver.
            with self.lock:
                sha = self.handoffs[hid]["content_sha"]
                tid = self.handoffs[hid]["ticket_id"]
            peer_reply = self.rpc.call_raw(counterpart, "HANDOFF_WITHDRAW", {
                "handoff_id": hid, "ticket_id": tid,
                "content_sha": sha, "from": self.me, "to": counterpart},
                timeout=6.0)
            redrove_withdraw = True
        else:
            peer_reply = self.rpc.call_raw(counterpart, "HANDOFF_SYNC",
                                           {"handoff_id": hid}, timeout=6.0)
            # If the receiver never saw the offer (partition during request),
            # re-deliver it with the same id/content instead of settling blind.
            if peer_reply["ok"] and \
                    peer_reply["result"].get("handoff") is None and is_origin \
                    and local_snapshot["phase"] == "pending":
                with self.lock:
                    h = self.handoffs[hid]
                    t = self.tickets[h["ticket_id"]]
                    offer_params = {
                        "handoff_id": hid, "ticket_id": h["ticket_id"],
                        "content": t.get("content", h["ticket_id"]),
                        "content_sha": h["content_sha"],
                        "from": self.me, "to": counterpart,
                        "ticket_created_at": t.get("created_at")}
                offer_reply = self.rpc.call_raw(
                    counterpart, "HANDOFF_OFFER", offer_params, timeout=6.0)
                redelivered_offer = offer_reply["ok"]
                if offer_reply["ok"]:
                    peer_reply = self.rpc.call_raw(
                        counterpart, "HANDOFF_SYNC",
                        {"handoff_id": hid}, timeout=6.0)

        with self.lock:
            ho = self.handoffs[hid]
            sync_info = None
            if peer_reply is not None and peer_reply.get("ok"):
                if redrove_withdraw:
                    remote_outcome = peer_reply["result"].get("outcome")
                    if ho["phase"] == "pending":
                        self._apply_remote_terminal_locked(
                            ho, remote_outcome,
                            reason="resume_withdraw_redrive",
                            withdraw=(remote_outcome == "withdrawn"))
                    ho["withdraw"] = ho.get("withdraw") or {}
                    ho["withdraw"]["status"] = "settled_on_resume"
                else:
                    remote_ho = peer_reply["result"].get("handoff")
                    sync_info = {
                        "station": peer_reply["result"].get("station"),
                        "phase": (remote_ho or {}).get("phase"),
                        "quota": peer_reply["result"].get("quota"),
                    }
                    if redelivered_offer and ho["phase"] == "pending":
                        # The offer was re-delivered successfully during this
                        # resume; refresh the local delivery marker so the
                        # handoff is observable as pending confirmation.
                        ho["offer"] = {"delivered": True,
                                       "at": self._now(), "error": None}
                        self._add_history(ho, "OFFER_REDELIVERED_ON_RESUME",
                                          to=counterpart)
                        self._audit("HANDOFF_OFFER_REDELIVERED", {
                            "handoff_id": hid, "to": counterpart})
                    # The receiver is the decision authority.  Converge a
                    # still-pending origin copy to its durable outcome.
                    if ho["role"] == "origin" and ho["phase"] == "pending" \
                            and remote_ho is not None and \
                            remote_ho["phase"] in ("confirmed", "rejected",
                                                   "withdrawn"):
                        self._apply_remote_terminal_locked(
                            ho, remote_ho["phase"],
                            reason=(remote_ho.get("decision") or {}).get("reason"),
                            withdraw=(remote_ho["phase"] == "withdrawn"))
                self._save()
            elif peer_reply is not None:
                sync_info = {"unreachable": peer_reply.get("error")}

            reconciliation = self._reconcile_ledger_locked()
            self._save()
            return {
                "resumed": True,
                "station": self.me,
                "handoff": self._public_ho(ho),
                "ticket": self._public_ticket(self.tickets.get(ho["ticket_id"])),
                "quota_local": self._quota_snapshot_locked(),
                "quota_peer": (sync_info or {}).get("quota"),
                "peer_sync": sync_info,
                "redelivered_offer": redelivered_offer,
                "redrove_withdraw": redrove_withdraw,
                "reconciliation": reconciliation,
                "communication_ok": bool(
                    peer_reply is not None and peer_reply.get("ok")),
                "message": ("converged to durable outcome"
                            if peer_reply is not None and peer_reply.get("ok")
                            else "peer still unreachable; local state kept; "
                                 "retry RESUME with the same handoff id"),
            }
