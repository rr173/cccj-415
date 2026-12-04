"""Appointment-based callback scheduling on top of the handoff station.

Each hotline station (A/B/C) can book an outbound callback appointment for
a ticket it is currently handling.  The actual dial is performed by the
simulated outbound-call endpoint ``X`` (``callback_sim.py``), which issues
a durable, queryable receipt.  This module owns:

  * per-station **appointment slots** with a UTC window ``[start, end)``
    and a maximum number of callbacks;
  * one **effective appointment** per ticket at a time;
  * two strictly separate ledgers: the ticket work slot (the existing
    ``state.quota`` ledger in ``handoff.py``) and the appointment seat
    (counted per slot here).  Booking takes a slot seat without touching
    the work slot; completing the ticket through an answered call returns
    the work slot.
  * due execution, rescheduling, cancellation, expiry and recovery.

Rules implemented
-----------------
* A booking occupies one seat of its slot immediately.  The endpoint
  decides whether a call is actually placed; a placed call (answered or
  not) permanently *uses* that seat.  Cancelling a reservation that was
  never placed returns its seat.
* Only one effective reservation per ticket.  A second booking while one
  is live/undecided is refused.
* Rescheduling is only allowed before the original slot starts.  The
  move is atomic: check the target seat, release the old seat, allocate
  the new one, and update the ticket binding in one locked commit.  If the
  target is full the original reservation is left completely untouched.
  The old reservation id becomes a terminal tombstone pointing at the new
  id, which is the only live reservation afterwards.
* ``execute due`` processes every currently due reservation of this
  station.  Whether a call is on time is decided by the **endpoint's
  receipt time** within ``[start, end)`` (start inclusive, end exclusive);
  the endpoint refuses submissions outside its own window with
  ``OUT_OF_WINDOW`` and records no receipt (so no seat is used).
* A reservation is dialled at most once: the endpoint keys receipts by
  reservation id and returns the same receipt for a resend, and the
  station only ever submits while the reservation is ``reserved``.
* Answered -> the ticket is completed and its work slot returned.
  No answer -> the ticket stays open and can be booked again.
* While a reservation can still be dialled (``reserved``) or its outcome
  is undecided (``dialing_uncertain``), the station may not manually
  complete or hand off that ticket.  Other tickets are unaffected.
* Endpoint unreachable, or a receipt query answered with
  ``RECEIPT_LOST`` / a dropped reply, never proves "not dialled": the
  reservation stays undecided, its seat stays held, and neither
  cancellation nor expiry happens.  Recovery re-queries the endpoint with
  the *original* reservation id.  An authoritative ``not_found`` from a
  healthy endpoint (which never loses receipts) does prove the call was
  not placed and allows a retry or expiry.
* Cancellation and dial are serialized by the station lock: the dial
  first marks the reservation ``dialing`` (durably) and only then calls
  out, so a successful cancel always precedes any possible dial and a
  late execution of that id cannot dial it.  If the dial may already have
  landed, cancel is refused.
* Replays are idempotent and content-bound: same reservation id with
  different ticket/slot/number is refused at both the station and the
  endpoint; stale receipts for old ids never affect a new booking.

All RPC methods are registered lock-free in the TCP server and take the
shared station manager lock only for local state, never across an outbound
call.
"""

from __future__ import annotations

import json
import os
import secrets
import threading
import time

from .callback_sim import callback_content_sha
from .net import RpcError, json_atomic_write
from .pki import CALLBACK, digest

CALLBACK_METHODS = frozenset({
    "CALLBACK_SLOT_SET",
    "CALLBACK_SLOTS_GET",
    "CALLBACK_RESERVE",
    "CALLBACK_RESCHEDULE",
    "CALLBACK_CANCEL",
    "CALLBACK_EXECUTE_DUE",
    "CALLBACK_RESUME",
    "CALLBACK_GET",
    "CALLBACK_STATUS",
})

# Reservations that still hold a live seat and can still be dialled or are
# undecided.  These also block manual completion / handoff of the ticket.
EFFECTIVE_STATES = frozenset({"reserved", "dialing", "dialing_uncertain"})
# Reservations whose call was actually placed (seat permanently used).
PLACED_STATES = frozenset({"placed_answered", "placed_no_answer"})
TERMINAL_STATES = frozenset({"cancelled", "expired", "rescheduled"})

E_CAPACITY = "CAPACITY_FULL"
E_NOT_OWNER = "NOT_OWNER"
E_UNKNOWN_TICKET = "UNKNOWN_TICKET"
E_UNKNOWN_RES = "UNKNOWN_RESERVATION"
E_UNKNOWN_SLOT = "UNKNOWN_SLOT"
E_CONTENT = "CONTENT_MISMATCH"
E_BAD_PARAMS = "BAD_PARAMS"
E_BAD_PEER = "BAD_PEER"
E_CALLBACK_EXISTS = "CALLBACK_EXISTS"
E_SLOT_PAST = "SLOT_PAST"
E_RESCHEDULE_TOO_LATE = "RESCHEDULE_TOO_LATE"
E_DISPATCHED = "CALLBACK_DISPATCHED"
E_DIAL_UNCERTAIN = "DIAL_UNCERTAIN"
E_SUPERSEDED = "RESERVATION_SUPERSEDED"
E_ENDPOINT = "ENDPOINT_UNAVAILABLE"
E_OUTSIDE = "OUTSIDE_WINDOW"
E_SLOT_LOCKED = "SLOT_LOCKED"
E_PENDING_HANDOFF = "HANDOFF_PENDING"

_ERR_CODE_PREFIXES = {
    "OUT_OF_WINDOW": E_OUTSIDE,
    "SIM_UNAVAILABLE": E_ENDPOINT,
    "CONTENT_MISMATCH": E_CONTENT,
    "RECEIPT_LOST": "RECEIPT_LOST",
}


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


def new_reservation_id(station: str) -> str:
    return f"RB-{station}-{secrets.token_hex(4).upper()}"


def utc_iso(epoch: float | None) -> str | None:
    """Render an epoch second as an ISO-8601 UTC timestamp."""
    if epoch is None:
        return None
    import datetime
    return datetime.datetime.fromtimestamp(
        float(epoch), tz=datetime.timezone.utc).isoformat().replace(
            "+00:00", "Z")


def read_slots_file(state_dir: str) -> list[dict] | None:
    path = os.path.join(state_dir, "slots.json")
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return list(json.load(f).get("slots", []))


def write_slots_file(state_dir: str, slots: list[dict]) -> None:
    os.makedirs(state_dir, exist_ok=True)
    json_atomic_write(os.path.join(state_dir, "slots.json"),
                      {"slots": slots})


def slot_ledger(slots: dict, reservations: dict) -> dict:
    """Per-slot seat accounting derived from reservation states."""
    out = {}
    for slot_id, slot in slots.items():
        reserved = 0
        used = 0
        for r in reservations.values():
            if r.get("slot_id") != slot_id:
                continue
            if r.get("state") in ("reserved", "dialing", "dialing_uncertain"):
                reserved += 1
            elif r.get("state") in PLACED_STATES:
                used += 1
        max_calls = int(slot.get("max", 0))
        out[slot_id] = {
            "slot_id": slot_id,
            "start": slot.get("start"),
            "end": slot.get("end"),
            "max": max_calls,
            "reserved": reserved,
            "used": used,
            "occupied": reserved + used,
            "remaining": max_calls - reserved - used,
        }
    return out


def callback_invariants(state: dict) -> dict:
    cb = state.get("callback", {})
    slots = cb.get("slots", {})
    reservations = cb.get("reservations", {})
    problems = []
    ledger = slot_ledger(slots, reservations)
    for slot_id, l in ledger.items():
        if l["occupied"] > l["max"]:
            problems.append(
                f"slot {slot_id} occupied {l['occupied']} > max {l['max']}")
        if l["remaining"] < 0:
            problems.append(f"slot {slot_id} negative remaining")
    for rid, r in reservations.items():
        if r.get("state") in EFFECTIVE_STATES and \
                r.get("slot_id") not in slots:
            problems.append(f"reservation {rid} references unknown slot")
        if r.get("state") in EFFECTIVE_STATES and r.get("ticket_id") \
                not in state.get("tickets", {}):
            problems.append(f"reservation {rid} references unknown ticket")
    # At most one effective reservation per ticket, and the binding must
    # point at it.
    eff_by_ticket: dict[str, str] = {}
    for rid, r in reservations.items():
        if r.get("state") in EFFECTIVE_STATES:
            tid = r.get("ticket_id")
            if tid in eff_by_ticket:
                problems.append(
                    f"ticket {tid} has two effective reservations "
                    f"{eff_by_ticket[tid]} and {rid}")
            eff_by_ticket[tid] = rid
    binds = cb.get("ticket_bind", {})
    for tid, rid in binds.items():
        if rid not in reservations or \
                reservations[rid].get("state") not in EFFECTIVE_STATES:
            problems.append(f"ticket_bind {tid} -> non-effective {rid}")
    for tid, rid in eff_by_ticket.items():
        if binds.get(tid) != rid:
            problems.append(
                f"ticket {tid} effective reservation {rid} not bound")
    return {"ok": not problems, "problems": problems, "slots": ledger}


class CallbackScheduler:
    """Per-station callback appointments, seats, execution and recovery."""

    def __init__(self, ctx, store, rpc, handoffs):
        self.ctx = ctx
        self.me = ctx.node_id
        self.store = store
        self.rpc = rpc
        self.handoffs = handoffs
        # Every critical section uses the station's single manager lock so
        # ticket/quota/callback state can be committed atomically together.
        self.lock = handoffs.lock

        state = store.state
        cb = state.setdefault("callback", {})
        cb.setdefault("slots", {})
        cb.setdefault("reservations", {})
        cb.setdefault("ticket_bind", {})
        cb.setdefault("last_endpoint_now", None)
        # A slot configured on disk wins at boot (like capacity.json).
        slots_file = read_slots_file(ctx.state_dir)
        if slots_file is not None:
            for slot in slots_file:
                if slot.get("slot_id"):
                    cb["slots"][slot["slot_id"]] = {
                        "slot_id": slot["slot_id"],
                        "start": float(slot["start"]),
                        "end": float(slot["end"]),
                        "max": int(slot["max"]),
                        "updated_at": slot.get("updated_at"),
                    }
        # A process that died while its dial was in flight cannot know
        # whether the endpoint took the call; treat it as undecided, never
        # as "not dialled".
        normalized = []
        for r in cb["reservations"].values():
            if r.get("state") == "dialing":
                r["state"] = "dialing_uncertain"
                normalized.append(r["reservation_id"])
        store.save()
        self.reconcile()
        if normalized:
            with self.lock:
                self._save()
            self._audit("CALLBACK_RESERVATIONS_NORMALIZED",
                        {"to_uncertain": normalized})

    # ------------------------------------------------------------------
    # helpers (callers hold self.lock for mutation)
    # ------------------------------------------------------------------
    @property
    def cb(self) -> dict:
        return self.store.state["callback"]

    def _now(self) -> float:
        return time.time()

    def _audit(self, event: str, details: dict) -> None:
        details = dict(details)
        details["node"] = self.me
        self.store.audit(event, details)

    def _save(self) -> None:
        self.store.save()

    def _endpoint_call(self, method: str, params: dict,
                       timeout: float = 6.0) -> dict:
        return self.rpc.call_raw(CALLBACK, method, params, timeout=timeout)

    def _endpoint_now(self) -> tuple[float | None, str | None]:
        """Endpoint's own clock is the authority for slot timing."""
        reply = self._endpoint_call("GET_STATUS", {})
        if not reply.get("ok"):
            return None, reply.get("error") or "unreachable"
        now = reply["result"].get("now")
        if now is None:
            return None, "endpoint did not report a clock"
        with self.lock:
            self.cb["last_endpoint_now"] = float(now)
            self._save()
        return float(now), None

    def _endpoint_now_locked(self) -> tuple[float | None, str | None]:
        """Same as _endpoint_now but safe under the (reentrant) station lock.

        The endpoint never calls back into a station, so this cannot deadlock.
        """
        return self._endpoint_now()

    def _effective_rid_locked(self, tid: str) -> str | None:
        rid = self.cb["ticket_bind"].get(tid)
        if rid is not None:
            r = self.cb["reservations"].get(rid)
            if r is not None and r.get("state") in EFFECTIVE_STATES:
                return rid
        for rid, r in self.cb["reservations"].items():
            if r.get("ticket_id") == tid and r.get("state") in EFFECTIVE_STATES:
                return rid
        return None

    def blocking_reason_locked(self, tid: str) -> str | None:
        """Why this ticket may not be completed/handed off (or None)."""
        rid = self._effective_rid_locked(tid)
        if rid is None:
            return None
        r = self.cb["reservations"][rid]
        return (f"ticket {tid} has callback reservation {rid} "
                f"in state {r['state']}; result not settled")

    def _public_res(self, r: dict) -> dict:
        out = {
            "reservation_id": r["reservation_id"],
            "station": r.get("station", self.me),
            "ticket_id": r.get("ticket_id"),
            "slot_id": r.get("slot_id"),
            "slot_start": r.get("slot_start"),
            "slot_end": r.get("slot_end"),
            "dest_number": r.get("dest_number"),
            "content_sha": r.get("content_sha"),
            "state": r.get("state"),
            "created_at": r.get("created_at"),
            "updated_at": r.get("updated_at"),
            "attempt": r.get("attempt"),
            "receipt": r.get("receipt"),
            "superseded_by": r.get("superseded_by"),
            "rescheduled_from": r.get("rescheduled_from"),
            "last_query": r.get("last_query"),
        }
        out["slot_start_utc"] = utc_iso(r.get("slot_start"))
        out["slot_end_utc"] = utc_iso(r.get("slot_end"))
        out["effective"] = r.get("state") in EFFECTIVE_STATES
        out["blocks_ticket"] = r.get("state") in EFFECTIVE_STATES
        out["seat"] = ("held" if r.get("state") in ("reserved", "dialing",
                                                    "dialing_uncertain")
                       else "used" if r.get("state") in PLACED_STATES
                       else "free")
        return out

    def _slot_or_error(self, slot_id: str) -> dict:
        slot = self.cb["slots"].get(slot_id)
        if slot is None:
            raise make_error(E_UNKNOWN_SLOT,
                             f"station {self.me} has no callback slot {slot_id}")
        return slot

    def _seats_locked(self, slot_id: str) -> dict:
        return slot_ledger(self.cb["slots"], self.cb["reservations"])[slot_id]

    def _ticket_for_booking_locked(self, tid: str) -> dict:
        t = self.handoffs.tickets.get(tid)
        if t is None:
            raise make_error(E_UNKNOWN_TICKET,
                             f"station {self.me} has no ticket {tid}")
        if t.get("owner") != self.me:
            raise make_error(E_NOT_OWNER,
                             f"ticket {tid} is owned by {t.get('owner')}")
        if t.get("status") == "handoff_pending" or t.get("active_handoff"):
            raise make_error(E_PENDING_HANDOFF,
                             f"ticket {tid} has an unfinished handoff; "
                             f"book the callback once it is settled")
        if t.get("status") not in ("open", "active"):
            raise make_error("BAD_STATE",
                             f"ticket {tid} status={t.get('status')} "
                             f"cannot book a callback")
        merges = getattr(self.handoffs, "merges", None)
        if merges is not None:
            reason = merges.blocking_reason_locked(tid)
            if reason is not None:
                raise make_error(
                    E_PENDING_HANDOFF,
                    f"ticket {tid} cannot book a callback: {reason}")
        return t

    # ------------------------------------------------------------------
    # recover: rebuild binding, audit seats
    # ------------------------------------------------------------------
    def reconcile(self) -> dict:
        with self.lock:
            cb = self.cb
            removed, repaired = [], []
            live = {}
            for rid, r in cb["reservations"].items():
                if r.get("state") in EFFECTIVE_STATES:
                    tid = r.get("ticket_id")
                    if tid in live:
                        # Never expected (all mutations are serialized), but
                        # keep at most the newest effective reservation.
                        keep, drop = live[tid], rid
                        if r.get("created_at", 0) < \
                                cb["reservations"][keep].get("created_at", 0):
                            keep, drop = rid, keep
                        cb["reservations"][drop]["state"] = "cancelled"
                        cb["reservations"][drop]["updated_at"] = self._now()
                        self._audit("CALLBACK_DUPLICATE_EFFECTIVE_CANCELLED",
                                    {"kept": keep, "dropped": drop})
                        live[tid] = keep
                        continue
                    live[tid] = rid
            old_bind = dict(cb.get("ticket_bind", {}))
            cb["ticket_bind"] = dict(live)
            for tid, rid in old_bind.items():
                if cb["ticket_bind"].get(tid) != rid:
                    removed.append({"ticket_id": tid, "reservation_id": rid})
            for tid, rid in cb["ticket_bind"].items():
                if old_bind.get(tid) != rid:
                    repaired.append({"ticket_id": tid, "reservation_id": rid})
            self._save()
            inv = callback_invariants(self.store.state)
            if removed or repaired:
                self._audit("CALLBACK_LEDGER_RECONCILED", {
                    "removed": removed, "repaired": repaired,
                    "invariants": inv})
            return {"removed": removed, "repaired": repaired,
                    "invariants": inv}

    # ------------------------------------------------------------------
    # RPC entry
    # ------------------------------------------------------------------
    def handle(self, peer: str, method: str, params: dict) -> dict:
        if method not in CALLBACK_METHODS:
            raise RpcError(f"unknown callback method {method}")
        fn = {
            "CALLBACK_SLOT_SET": self._slot_set,
            "CALLBACK_SLOTS_GET": self._slots_get,
            "CALLBACK_RESERVE": self._reserve,
            "CALLBACK_RESCHEDULE": self._reschedule,
            "CALLBACK_CANCEL": self._cancel,
            "CALLBACK_EXECUTE_DUE": self._execute_due,
            "CALLBACK_RESUME": self._resume,
            "CALLBACK_GET": self._get,
            "CALLBACK_STATUS": self._status,
        }[method]
        return fn(peer, params)

    def _require_ops(self, peer: str) -> None:
        if peer != "OPS":
            raise make_error(E_BAD_PEER,
                             f"operator command requires OPS channel, got {peer}")

    # ------------------------------------------------------------------
    # Operator: slots
    # ------------------------------------------------------------------
    def _slot_set(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        try:
            slot_id = str(p["slot_id"])
            start = float(p["start"])
            end = float(p["end"])
            max_calls = int(p["max"])
        except (KeyError, TypeError, ValueError):
            raise make_error(E_BAD_PARAMS,
                             "slot_id, start, end (epoch) and max required")
        if not slot_id or start >= end or max_calls < 0:
            raise make_error(E_BAD_PARAMS,
                             "need start < end and max >= 0")
        with self.lock:
            old = self.cb["slots"].get(slot_id)
            if old is not None and any(
                    r.get("slot_id") == slot_id
                    and r.get("state") is not None
                    for r in self.cb["reservations"].values()) and \
                    (float(old["start"]) != start
                     or float(old["end"]) != end
                     or int(old["max"]) != max_calls):
                raise make_error(
                    E_SLOT_LOCKED,
                    f"slot {slot_id} already has reservations; a slot's "
                    f"window/limit cannot be redefined in place")
            if old is None or int(old.get("max", 0)) != max_calls:
                seats = slot_ledger(self.cb["slots"],
                                    self.cb["reservations"]).get(slot_id)
                if seats is not None and seats["occupied"] > max_calls:
                    raise make_error(
                        E_CAPACITY,
                        f"slot {slot_id} would overflow: occupied "
                        f"{seats['occupied']} > max {max_calls}")
            now = self._now()
            self.cb["slots"][slot_id] = {
                "slot_id": slot_id, "start": start, "end": end,
                "max": max_calls, "updated_at": now,
            }
            self._save()
            write_slots_file(self.ctx.state_dir,
                             [dict(v) for v in self.cb["slots"].values()])
            self._audit("CALLBACK_SLOT_SET", {
                "slot_id": slot_id, "start": start, "end": end,
                "max": max_calls})
            return {"slot": dict(self.cb["slots"][slot_id]),
                    "slots": self._slots_view_locked()}

    def _slots_view_locked(self) -> list[dict]:
        ledger = slot_ledger(self.cb["slots"], self.cb["reservations"])
        out = []
        for sid in sorted(self.cb["slots"]):
            slot = dict(self.cb["slots"][sid])
            slot.update({k: ledger[sid][k] for k in
                         ("reserved", "used", "occupied", "remaining")})
            slot["start_utc"] = utc_iso(slot["start"])
            slot["end_utc"] = utc_iso(slot["end"])
            out.append(slot)
        return out

    def _slots_get(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        with self.lock:
            return {"station": self.me,
                    "slots": self._slots_view_locked(),
                    "invariants": callback_invariants(self.store.state)}

    # ------------------------------------------------------------------
    # Operator: reserve
    # ------------------------------------------------------------------
    def _reserve(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        tid = str(p.get("ticket_id", ""))
        slot_id = str(p.get("slot_id", ""))
        rid = str(p.get("reservation_id")
                  or new_reservation_id(self.me))
        dest = str(p.get("dest_number") or f"SYN-{tid}")
        sha = callback_content_sha(rid, self.me, tid, slot_id, dest)
        with self.lock:
            existing = self.cb["reservations"].get(rid)
            if existing is not None:
                if existing["content_sha"] != sha:
                    self._audit("CALLBACK_RESERVATION_ID_MISMATCH", {
                        "reservation_id": rid,
                        "bound_sha": existing["content_sha"],
                        "presented_sha": sha})
                    raise make_error(
                        E_CONTENT,
                        f"reservation id {rid} is already bound to different "
                        f"content; same id with different content is refused")
                if existing["state"] in TERMINAL_STATES:
                    # A cancelled/expired/rescheduled id is a tombstone; it
                    # must never be revived as a fresh booking (that would
                    # bypass the seat checks and let a stale id race a new
                    # one).
                    raise make_error(
                        E_SUPERSEDED,
                        f"reservation id {rid} is terminal "
                        f"(state={existing['state']}); book again with a new "
                        f"reservation id")
                return {"reservation": self._public_res(existing),
                        "slot": self._seats_locked(existing["slot_id"]),
                        "quota": self.handoffs._quota_snapshot_locked(),
                        "idempotent": True}
            # Ticket eligibility (including an undecided merge freeze) is
            # checked before any slot lookup, so a frozen ticket is refused
            # with the merge reason rather than an unrelated slot error.
            t = self._ticket_for_booking_locked(tid)
            slot = self._slot_or_error(slot_id)
            if self._effective_rid_locked(tid) is not None:
                raise make_error(
                    E_CALLBACK_EXISTS,
                    f"ticket {tid} already has an effective callback "
                    f"reservation {self._effective_rid_locked(tid)}; one at "
                    f"a time")
            now, err = self._endpoint_now()
            if now is None:
                # Timing cannot be established without the endpoint; using
                # only a cached clock is recorded so the operator knows.
                now = self.cb.get("last_endpoint_now")
                if now is None:
                    raise make_error(
                        E_ENDPOINT,
                        f"endpoint clock unavailable ({err}); cannot "
                        f"establish whether slot {slot_id} is still in the "
                        f"future")
            if now >= float(slot["end"]):
                raise make_error(E_SLOT_PAST,
                                 f"slot {slot_id} already ended at "
                                 f"{slot['end']}; not bookable")
            seats = self._seats_locked(slot_id)
            if seats["occupied"] >= seats["max"]:
                raise make_error(
                    E_CAPACITY,
                    f"slot {slot_id} is full ({seats['occupied']}/"
                    f"{seats['max']}); reservation not created")
            now_ts = self._now()
            res = {
                "reservation_id": rid,
                "station": self.me,
                "ticket_id": tid,
                "slot_id": slot_id,
                "slot_start": float(slot["start"]),
                "slot_end": float(slot["end"]),
                "dest_number": dest,
                "content_sha": sha,
                "state": "reserved",
                "created_at": now_ts,
                "updated_at": now_ts,
                "attempt": None,
                "receipt": None,
                "superseded_by": None,
                "rescheduled_from": None,
                "history": [{"at": now_ts, "event": "RESERVED",
                             "by": peer, "slot_id": slot_id}],
            }
            self.cb["reservations"][rid] = res
            self.cb["ticket_bind"][tid] = rid
            self._save()
            self._audit("CALLBACK_RESERVED", {
                "reservation_id": rid, "ticket_id": tid,
                "slot_id": slot_id, "seat": seats["occupied"] + 1,
                "max": seats["max"],
                "work_slot_occupied":
                    len(self.handoffs.quota["entries"]),
                "note": "work slot and callback seat are separate ledgers"})
            return {"reservation": self._public_res(res),
                    "slot": self._seats_locked(slot_id),
                    "quota": self.handoffs._quota_snapshot_locked(),
                    "idempotent": False}

    # ------------------------------------------------------------------
    # Operator: reschedule
    # ------------------------------------------------------------------
    def _reschedule(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        rid = str(p.get("reservation_id", ""))
        new_slot_id = str(p.get("slot_id", ""))
        new_rid = str(p.get("new_reservation_id") or "")
        with self.lock:
            res = self.cb["reservations"].get(rid)
            if res is None:
                raise make_error(E_UNKNOWN_RES,
                                 f"station {self.me} has no reservation {rid}")
            state = res["state"]
            if state == "rescheduled":
                if new_rid and res.get("superseded_by") == new_rid:
                    target = self.cb["reservations"].get(new_rid)
                    if target is not None and \
                            target.get("slot_id") == new_slot_id:
                        return {"reservation": self._public_res(target),
                                "old_reservation": self._public_res(res),
                                "slot": self._seats_locked(new_slot_id),
                                "quota": self.handoffs._quota_snapshot_locked(),
                                "idempotent": True}
                raise make_error(
                    E_SUPERSEDED,
                    f"reservation {rid} was already rescheduled to "
                    f"{res.get('superseded_by')}; the old id is terminal")
            if state in ("dialing", "dialing_uncertain"):
                # A dial may already be in flight at the endpoint; moving
                # the booking would leave two live ids.  Refuse and let the
                # operator resolve the original id first.
                raise make_error(
                    E_DIAL_UNCERTAIN,
                    f"reservation {rid} state={state}; its call may already "
                    f"have been placed, so it cannot be rescheduled until "
                    f"the endpoint receipt is known")
            if state != "reserved":
                raise make_error(
                    "RESERVATION_NOT_MOVABLE",
                    f"reservation {rid} state={state}; only a reserved, "
                    f"undialled appointment can be rescheduled")
            if not new_rid:
                new_rid = new_reservation_id(self.me)
            if new_rid == rid:
                raise make_error(E_BAD_PARAMS,
                                 "new reservation id must differ from the old")
            dest = res["dest_number"]
            new_sha = callback_content_sha(new_rid, self.me,
                                           res["ticket_id"], new_slot_id, dest)
            existing_new = self.cb["reservations"].get(new_rid)
            if existing_new is not None:
                if existing_new.get("rescheduled_from") == rid and \
                        existing_new.get("slot_id") == new_slot_id:
                    return {"reservation": self._public_res(existing_new),
                            "old_reservation": self._public_res(res),
                            "slot": self._seats_locked(new_slot_id),
                            "quota": self.handoffs._quota_snapshot_locked(),
                            "idempotent": True}
                self._audit("CALLBACK_RESERVATION_ID_MISMATCH", {
                    "reservation_id": new_rid,
                    "presented_sha": new_sha,
                    "bound_sha": existing_new.get("content_sha")})
                raise make_error(
                    E_CONTENT,
                    f"reservation id {new_rid} is already bound to different "
                    f"content")
            if new_slot_id == res["slot_id"]:
                raise make_error(E_BAD_PARAMS,
                                 "reschedule target must be a different slot")
            new_slot = self._slot_or_error(new_slot_id)
            now, err = self._endpoint_now()
            if now is None:
                # Timing is decided by the endpoint's receipt clock; without
                # it we cannot prove "before the original slot starts", so
                # the move is refused rather than made blind.
                raise make_error(
                    E_ENDPOINT,
                    f"endpoint clock unavailable ({err}); cannot verify that "
                    f"the original slot {res['slot_id']} has not started")
            if now >= float(res["slot_start"]):
                raise make_error(
                    E_RESCHEDULE_TOO_LATE,
                    f"original slot {res['slot_id']} already started at "
                    f"{res['slot_start']}; rescheduling is only allowed "
                    f"before the original slot begins")
            if now >= float(new_slot["end"]):
                raise make_error(E_SLOT_PAST,
                                 f"target slot {new_slot_id} already ended")
            seats_new = self._seats_locked(new_slot_id)
            seats_old = self._seats_locked(res["slot_id"])
            if seats_new["occupied"] >= seats_new["max"]:
                # Atomic failure: nothing changed on either side.
                self._audit("CALLBACK_RESCHEDULE_CAPACITY_FULL", {
                    "old_reservation_id": rid, "new_slot_id": new_slot_id,
                    "occupied": seats_new["occupied"],
                    "max": seats_new["max"],
                    "original_kept": True})
                raise make_error(
                    E_CAPACITY,
                    f"target slot {new_slot_id} is full "
                    f"({seats_new['occupied']}/{seats_new['max']}); original "
                    f"reservation {rid} in {res['slot_id']} was kept unchanged")
            now_ts = self._now()
            new_res = {
                "reservation_id": new_rid,
                "station": self.me,
                "ticket_id": res["ticket_id"],
                "slot_id": new_slot_id,
                "slot_start": float(new_slot["start"]),
                "slot_end": float(new_slot["end"]),
                "dest_number": dest,
                "content_sha": new_sha,
                "state": "reserved",
                "created_at": res["created_at"],
                "updated_at": now_ts,
                "attempt": None,
                "receipt": None,
                "superseded_by": None,
                "rescheduled_from": rid,
                "history": [{"at": now_ts, "event": "RESCHEDULED_IN",
                             "by": peer, "from_reservation_id": rid,
                             "from_slot_id": res["slot_id"]}],
            }
            self.cb["reservations"][new_rid] = new_res
            res["state"] = "rescheduled"
            res["superseded_by"] = new_rid
            res["updated_at"] = now_ts
            res.setdefault("history", []).append(
                {"at": now_ts, "event": "RESCHEDULED_OUT",
                 "to_reservation_id": new_rid, "to_slot_id": new_slot_id})
            self.cb["ticket_bind"][res["ticket_id"]] = new_rid
            self._save()
            self._audit("CALLBACK_RESCHEDULED", {
                "old_reservation_id": rid, "new_reservation_id": new_rid,
                "ticket_id": res["ticket_id"],
                "old_slot": seats_old, "new_slot": seats_new,
                "old_reservation_terminal": "rescheduled"})
            return {"reservation": self._public_res(new_res),
                    "old_reservation": self._public_res(res),
                    "slot": self._seats_locked(new_slot_id),
                    "old_slot": self._seats_locked(res["slot_id"]),
                    "quota": self.handoffs._quota_snapshot_locked(),
                    "idempotent": False}

    # ------------------------------------------------------------------
    # Operator: cancel
    # ------------------------------------------------------------------
    def _cancel(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        rid = str(p.get("reservation_id", ""))
        with self.lock:
            res = self.cb["reservations"].get(rid)
            if res is None:
                raise make_error(E_UNKNOWN_RES,
                                 f"station {self.me} has no reservation {rid}")
            state = res["state"]
            if state == "cancelled":
                return {"reservation": self._public_res(res),
                        "slot": self._seats_locked(res["slot_id"]),
                        "quota": self.handoffs._quota_snapshot_locked(),
                        "idempotent": True, "seat_returned": False}
            if state in PLACED_STATES:
                self._audit("CALLBACK_CANCEL_REFUSED_DISPATCHED", {
                    "reservation_id": rid, "state": state})
                raise make_error(
                    E_DISPATCHED,
                    f"reservation {rid} was already dialled (state={state}); "
                    f"a placed call uses its slot seat regardless of answer "
                    f"and cannot be cancelled")
            if state in ("dialing", "dialing_uncertain"):
                self._audit("CALLBACK_CANCEL_REFUSED_UNCERTAIN", {
                    "reservation_id": rid, "state": state})
                raise make_error(
                    E_DIAL_UNCERTAIN,
                    f"reservation {rid} may already have been dialled "
                    f"(state={state}); query the endpoint with the original "
                    f"reservation id before cancelling")
            if state in ("expired", "rescheduled"):
                return {"reservation": self._public_res(res),
                        "slot": self._seats_locked(res["slot_id"]),
                        "quota": self.handoffs._quota_snapshot_locked(),
                        "idempotent": True, "seat_returned": False,
                        "note": f"reservation already {state}; old id is "
                                f"terminal"}
            if state != "reserved":
                raise make_error("BAD_STATE",
                                 f"reservation {rid} state={state}")
            now_ts = self._now()
            res["state"] = "cancelled"
            res["updated_at"] = now_ts
            res.setdefault("history", []).append(
                {"at": now_ts, "event": "CANCELLED", "by": peer})
            if self.cb["ticket_bind"].get(res["ticket_id"]) == rid:
                del self.cb["ticket_bind"][res["ticket_id"]]
            self._save()
            self._audit("CALLBACK_CANCELLED", {
                "reservation_id": rid, "ticket_id": res["ticket_id"],
                "slot_id": res["slot_id"], "seat_returned": True,
                "dialled": False})
            return {"reservation": self._public_res(res),
                    "slot": self._seats_locked(res["slot_id"]),
                    "quota": self.handoffs._quota_snapshot_locked(),
                    "idempotent": False, "seat_returned": True}

    # ------------------------------------------------------------------
    # Dial + settle primitives
    # ------------------------------------------------------------------
    def _query_receipt(self, rid: str) -> dict:
        reply = self._endpoint_call("CALL_QUERY",
                                    {"reservation_id": rid})
        if not reply.get("ok"):
            return {"status": "unreachable", "error": reply.get("error"),
                    "receipt": None}
        result = reply["result"]
        if result.get("found"):
            return {"status": "found", "receipt": result, "error": None}
        reason = result.get("reason")
        if reason == "RECEIPT_LOST":
            return {"status": "lost", "receipt": None,
                    "error": "RECEIPT_LOST"}
        return {"status": "not_found", "receipt": None,
                "error": reason or "not_found"}

    def _apply_receipt_locked(self, res: dict, receipt: dict,
                              source: str) -> dict:
        """Record a durable endpoint receipt and settle both ledgers."""
        rid = res["reservation_id"]
        accepted_at = receipt.get("accepted_at")
        slot_start, slot_end = res["slot_start"], res["slot_end"]
        in_window = (accepted_at is not None
                     and float(slot_start) <= float(accepted_at) < float(slot_end))
        res["receipt"] = {
            "reservation_id": rid,
            "accepted_at": accepted_at,
            "dispatched": bool(receipt.get("dispatched")),
            "dispatched_at": receipt.get("dispatched_at"),
            "answered": bool(receipt.get("answered")),
            "answered_at": receipt.get("answered_at"),
            "in_slot_window": in_window,
            "source": source,
        }
        if not receipt.get("dispatched"):
            # A receipt that exists but the endpoint says it never dialled
            # (not produced by this endpoint) - keep undecided.
            return {"settled": False, "reason": "receipt_not_dispatched"}
        if not in_window:
            # The endpoint only accepts calls inside the reservation's own
            # window, so a receipt stamped outside it is anomalous: settle
            # the call (the seat is used) but flag it loudly.
            res.setdefault("anomalies", []).append(
                {"kind": "receipt_outside_slot",
                 "accepted_at": accepted_at,
                 "slot_start": slot_start, "slot_end": slot_end,
                 "source": source})
            self._audit("CALLBACK_RECEIPT_OUTSIDE_SLOT", {
                "reservation_id": rid, "accepted_at": accepted_at,
                "slot_start": slot_start, "slot_end": slot_end})
        res["state"] = "placed_answered" if receipt.get("answered") \
            else "placed_no_answer"
        res["updated_at"] = self._now()
        res.setdefault("history", []).append({
            "at": res["updated_at"], "event": "CALL_PLACED",
            "answered": res["state"] == "placed_answered",
            "accepted_at": accepted_at, "in_slot_window": in_window,
            "source": source})
        if self.cb["ticket_bind"].get(res["ticket_id"]) == rid:
            del self.cb["ticket_bind"][res["ticket_id"]]
        completed = False
        if res["state"] == "placed_answered":
            completed = self._complete_ticket_on_answer_locked(res)
        self._save()
        self._audit("CALLBACK_PLACED", {
            "reservation_id": rid, "ticket_id": res["ticket_id"],
            "slot_id": res["slot_id"], "answered": receipt.get("answered"),
            "accepted_at": accepted_at,
            "accepted_at_in_slot": in_window,
            "seat_used": True,
            "ticket_completed": completed,
            "work_slot_released": completed,
            "source": source})
        return {"settled": True, "answered": receipt.get("answered"),
                "state": res["state"], "ticket_completed": completed,
                "seat_used": True}

    def _complete_ticket_on_answer_locked(self, res: dict) -> bool:
        tid = res["ticket_id"]
        t = self.handoffs.tickets.get(tid)
        if t is None:
            self._audit("CALLBACK_TICKET_MISSING", {
                "ticket_id": tid,
                "reservation_id": res["reservation_id"]})
            return False
        if t.get("owner") != self.me or t.get("status") not in ("open",
                                                                "active"):
            # Stale receipt must never affect a ticket that has moved on.
            self._audit("CALLBACK_COMPLETION_SKIPPED", {
                "ticket_id": tid, "owner": t.get("owner"),
                "status": t.get("status"),
                "reservation_id": res["reservation_id"]})
            return False
        now_ts = self._now()
        t["status"] = "done"
        t["completed_at"] = now_ts
        t["active_handoff"] = None
        t.setdefault("history", []).append({
            "at": now_ts, "event": "TICKET_COMPLETED_BY_CALLBACK",
            "reservation_id": res["reservation_id"]})
        removed = self.handoffs._release_entry_locked(tid)
        self._audit("CALLBACK_TICKET_COMPLETED", {
            "ticket_id": tid, "reservation_id": res["reservation_id"],
            "work_slot_released": removed is not None,
            "occupied": len(self.handoffs.quota["entries"]),
            "note": "callback seat and work slot are separate ledgers"})
        return True

    def _dial(self, rid: str, now: float, crash_after_commit,
              endpoint_crash_after_receipt: bool = False) -> dict:
        with self.lock:
            res = self.cb["reservations"].get(rid)
            if res is None:
                raise make_error(E_UNKNOWN_RES, f"no reservation {rid}")
            if res["state"] != "reserved":
                return {"reservation": self._public_res(res),
                        "action": "skip",
                        "reason": f"state {res['state']} is not dialable"}
            # Durable pre-dial mark: a cancel that arrives after this point
            # can no longer succeed, so a successful cancel always means
            # the call was never sent.
            res["state"] = "dialing"
            res["attempt"] = {"at": self._now(), "endpoint_now": now,
                              "attempts": (res.get("attempt") or {})
                              .get("attempts", 0) + 1}
            res["updated_at"] = self._now()
            res.setdefault("history", []).append(
                {"at": res["updated_at"], "event": "DIAL_ATTEMPT"})
            self._save()
            self._audit("CALLBACK_DIAL_ATTEMPT", {
                "reservation_id": rid, "slot_id": res["slot_id"],
                "attempt": res["attempt"]["attempts"]})
            payload = {
                "reservation_id": rid,
                "content_sha": res["content_sha"],
                "station": self.me,
                "ticket_id": res["ticket_id"],
                "slot_id": res["slot_id"],
                "dest_number": res["dest_number"],
                "slot_start": res["slot_start"],
                "slot_end": res["slot_end"],
            }
            if endpoint_crash_after_receipt:
                payload["_crash_after_receipt"] = True
        reply = self._endpoint_call("CALL_SUBMIT", payload)
        if reply.get("ok") and crash_after_commit == "lose_reply":
            # Drill: the endpoint took the call, but this station dies before
            # it records/acks the receipt.  Disk still says "dialing", so a
            # restart must treat the outcome as undecided, not "not dialled".
            os._exit(137)
        with self.lock:
            res = self.cb["reservations"][rid]
            if reply.get("ok"):
                settled = self._apply_receipt_locked(
                    res, reply["result"], "submit_reply")
                out = {"reservation": self._public_res(res),
                       "action": "placed", "settled": settled}
                self._save()
                if crash_after_commit is True:
                    # Drill: state committed to disk, reply never sent.
                    os._exit(137)
                return out
            code = error_code(reply.get("error"))
            if code in ("OUT_OF_WINDOW", E_OUTSIDE):
                # The endpoint refused before dialling (authoritative, no
                # receipt).  If its clock still says "too early", the
                # reservation stays dialable; otherwise the slot has ended
                # and the seat returns.
                late_now, _ = self._endpoint_now_locked()
                if late_now is None:
                    late_now = now
                if self.cb["ticket_bind"].get(res["ticket_id"]) != rid:
                    # A reschedule replaced this id while the dial was in
                    # flight: the old id must not be dialled again, and its
                    # seat was already handed back by the move.
                    res["state"] = "expired"
                    res["updated_at"] = self._now()
                    res["attempt"]["error"] = reply.get("error")
                    self._save()
                    self._audit("CALLBACK_STALE_DIAL_REFUSED", {
                        "reservation_id": rid,
                        "superseded_by": res.get("superseded_by")})
                    return {"reservation": self._public_res(res),
                            "action": "superseded",
                            "reason": reply.get("error")}
                if late_now < float(res["slot_start"]):
                    res["state"] = "reserved"
                    res["updated_at"] = self._now()
                    res["attempt"]["error"] = reply.get("error")
                    res.setdefault("history", []).append(
                        {"at": res["updated_at"], "event": "DIAL_TOO_EARLY",
                         "error": reply.get("error")})
                    self._save()
                    self._audit("CALLBACK_DIAL_TOO_EARLY", {
                        "reservation_id": rid,
                        "endpoint_now": late_now, "seat_kept": True})
                    return {"reservation": self._public_res(res),
                            "action": "too_early",
                            "reason": reply.get("error")}
                res["state"] = "expired"
                res["updated_at"] = self._now()
                res["attempt"]["error"] = reply.get("error")
                res.setdefault("history", []).append(
                    {"at": res["updated_at"],
                     "event": "REFUSED_OUTSIDE_WINDOW"})
                if self.cb["ticket_bind"].get(res["ticket_id"]) == rid:
                    del self.cb["ticket_bind"][res["ticket_id"]]
                self._save()
                self._audit("CALLBACK_REFUSED_OUTSIDE_WINDOW", {
                    "reservation_id": rid, "error": reply.get("error"),
                    "seat_returned": True})
                return {"reservation": self._public_res(res),
                        "action": "refused_outside_window",
                        "reason": reply.get("error")}
            if code in ("SIM_UNAVAILABLE", "CONTENT_MISMATCH"):
                # Explicit refusal, no receipt, no dial: keep the seat and
                # let a later execution pass retry the same id.
                res["state"] = "reserved"
                res["updated_at"] = self._now()
                res["attempt"]["error"] = reply.get("error")
                res.setdefault("history", []).append(
                    {"at": res["updated_at"], "event": "DIAL_REFUSED",
                     "error": reply.get("error")})
                self._save()
                self._audit("CALLBACK_DIAL_REFUSED", {
                    "reservation_id": rid, "error": reply.get("error"),
                    "seat_kept": True})
                return {"reservation": self._public_res(res),
                        "action": "refused_retryable",
                        "reason": reply.get("error")}
            # Unreachable / dropped reply / any ambiguity: the call may have
            # been taken.  Never conclude "not dialled" from this.
            res["state"] = "dialing_uncertain"
            res["updated_at"] = self._now()
            res["attempt"]["error"] = reply.get("error")
            res.setdefault("history", []).append(
                {"at": res["updated_at"], "event": "DIAL_UNCERTAIN",
                 "error": reply.get("error")})
            self._save()
            self._audit("CALLBACK_DIAL_UNCERTAIN", {
                "reservation_id": rid, "error": reply.get("error"),
                "seat_kept": True,
                "note": "no conclusion without an endpoint receipt"})
            return {"reservation": self._public_res(res),
                    "action": "undecided",
                    "reason": reply.get("error")}

    def _expire_locked(self, res: dict, now: float, source: str) -> dict:
        res["state"] = "expired"
        res["updated_at"] = self._now()
        res.setdefault("history", []).append(
            {"at": res["updated_at"], "event": "EXPIRED",
             "endpoint_now": now, "source": source})
        if self.cb["ticket_bind"].get(res["ticket_id"]) == \
                res["reservation_id"]:
            del self.cb["ticket_bind"][res["ticket_id"]]
        self._save()
        self._audit("CALLBACK_EXPIRED", {
            "reservation_id": res["reservation_id"],
            "ticket_id": res["ticket_id"],
            "slot_id": res["slot_id"],
            "seat_returned": True, "dialled": False, "source": source})
        return {"reservation": self._public_res(res),
                "action": "expired", "seat_returned": True}

    def _resolve_locked(self, rid: str, now: float | None,
                        allow_expire: bool) -> dict:
        """Query the endpoint for an undecided reservation and settle."""
        with self.lock:
            res = self.cb["reservations"].get(rid)
            if res is None:
                raise make_error(E_UNKNOWN_RES, f"no reservation {rid}")
            state = res["state"]
            if state in PLACED_STATES:
                return {"reservation": self._public_res(res),
                        "action": "already_settled", "idempotent": True}
            if state in ("cancelled", "expired", "rescheduled"):
                return {"reservation": self._public_res(res),
                        "action": "terminal", "idempotent": True}
            if state == "dialing":
                # This very process is inside an outbound submit for the
                # reservation (execute requests are not serialized with
                # each other).  Querying now would race its reply; report
                # in-flight instead of guessing.
                return {"reservation": self._public_res(res),
                        "action": "in_flight", "idempotent": True}
        query = self._query_receipt(rid)
        with self.lock:
            res = self.cb["reservations"][rid]
            res["last_query"] = {"status": query["status"],
                                 "at": self._now(),
                                 "error": query.get("error")}
            if query["status"] == "found":
                settled = self._apply_receipt_locked(
                    res, query["receipt"], "receipt_query")
                self._audit("CALLBACK_RECEIPT_RECOVERED", {
                    "reservation_id": rid,
                    "state": res["state"],
                    "answered": settled.get("answered")})
                return {"reservation": self._public_res(res),
                        "action": "settled_from_receipt",
                        "settled": settled, "idempotent": False}
            if query["status"] in ("unreachable", "lost"):
                # The whole point: no conclusion from a missing answer.
                self._save()
                self._audit("CALLBACK_RECOVERY_INCONCLUSIVE", {
                    "reservation_id": rid, "query": query["status"],
                    "state": state,
                    "note": "no cancel, expiry or not-dialled verdict"})
                return {"reservation": self._public_res(res),
                        "action": "inconclusive", "query": query["status"],
                        "message": "endpoint did not produce an answer; "
                                   "reservation and seat kept; retry with "
                                   "the original reservation id"}
            # Authoritative not_found from a healthy endpoint.
            if state == "reserved":
                self._save()
                return {"reservation": self._public_res(res),
                        "action": "not_dialled", "query": "not_found",
                        "message": "endpoint has no receipt; reservation "
                                   "may still be executed in its window"}
            # Was dialling-uncertain: the endpoint proves no receipt.
            if allow_expire and now is not None and \
                    now >= float(res["slot_end"]):
                out = self._expire_locked(res, now, "resume_not_found")
                self._audit("CALLBACK_RECOVERY_NOT_PLACED_EXPIRED", {
                    "reservation_id": rid})
                out["query"] = "not_found"
                return out
            res["state"] = "reserved"
            res["updated_at"] = self._now()
            res.setdefault("history", []).append({
                "at": res["updated_at"],
                "event": "RECOVERED_NOT_DIALLED"})
            self._save()
            self._audit("CALLBACK_RECOVERED_NOT_PLACED", {
                "reservation_id": rid,
                "message": "endpoint reports no receipt; reservation is "
                           "dialable again within its window"})
            return {"reservation": self._public_res(res),
                    "action": "not_dialled_recovered", "query": "not_found"}

    # ------------------------------------------------------------------
    # Operator: execute due
    # ------------------------------------------------------------------
    def _execute_due(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        only_rid = p.get("reservation_id")
        crash_after_commit = p.get("_crash_after_commit") or False
        if crash_after_commit == "endpoint_restart":
            # Drill: the endpoint must be killed after its durable receipt;
            # no reply reaches this station.
            crash_after_commit = "endpoint_restart"
        now, err = self._endpoint_now()
        with self.lock:
            inv = callback_invariants(self.store.state)
        if now is None:
            self._audit("CALLBACK_EXECUTE_DEFERRED", {
                "reason": "endpoint_unreachable", "error": err})
            return {
                "station": self.me, "endpoint_now": None,
                "endpoint_error": err,
                "processed": [],
                "invariants": inv,
                "message": "endpoint unreachable; no reservation is "
                           "executed, expired or cancelled; nothing concluded",
            }
        with self.lock:
            candidates = sorted(
                (r for r in self.cb["reservations"].values()
                 if r.get("state") in EFFECTIVE_STATES
                 and (only_rid is None
                      or r["reservation_id"] == only_rid)),
                key=lambda r: (r.get("created_at", 0),
                               r["reservation_id"]))
        processed = []
        crash_marker = None
        for res in candidates:
            rid = res["reservation_id"]
            with self.lock:
                res = self.cb["reservations"].get(rid)
                if res is None:
                    continue
                state = res["state"]
                start = float(res["slot_start"])
                end = float(res["slot_end"])
                if state in ("dialing", "dialing_uncertain"):
                    action = "resolve"
                elif now < start:
                    processed.append({
                        "reservation": self._public_res(res),
                        "action": "not_due",
                        "reason": f"slot starts at {start}; endpoint now "
                                  f"{now}"})
                    continue
                elif now >= end:
                    action = "expire"
                else:
                    action = "dial"
            if action == "resolve":
                out = self._resolve_locked(rid, now, allow_expire=True)
            elif action == "expire":
                # Confirm no receipt exists before declaring "never dialled".
                out = self._resolve_locked(rid, now, allow_expire=True)
                if out.get("action") == "not_dialled" and \
                        self.cb["reservations"][rid].get("state") == "reserved":
                    with self.lock:
                        out = self._expire_locked(
                            self.cb["reservations"][rid], now,
                            "execute_slot_ended")
            else:
                out = self._dial(
                    rid, now,
                    "lose_reply" if crash_after_commit == "lose_reply"
                    else False,
                    endpoint_crash_after_receipt=(
                        crash_after_commit == "endpoint_restart"))
                if crash_after_commit is True and \
                        out.get("action") == "placed":
                    crash_marker = {"reservation": out["reservation"],
                                    "action": "placed"}
            processed.append(out)
        with self.lock:
            inv = callback_invariants(self.store.state)
            slots = self._slots_view_locked()
        self._audit("CALLBACK_EXECUTE_DONE", {
            "endpoint_now": now,
            "actions": {p.get("reservation", {}).get("reservation_id"):
                        p.get("action") for p in processed}})
        if crash_marker is not None:
            # Drill: the batch's durable writes are complete but the reply
            # never leaves the station; a restart must still see the placed
            # call (and its seat/work-slot effects) on disk.
            os._exit(137)
        return {"station": self.me, "endpoint_now": now,
                "processed": processed, "slots": slots,
                "quota": self.handoffs._quota_snapshot_locked(),
                "invariants": inv}

    # ------------------------------------------------------------------
    # Operator: resume one reservation with its original id
    # ------------------------------------------------------------------
    def _resume(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        rid = str(p.get("reservation_id", ""))
        with self.lock:
            if rid not in self.cb["reservations"]:
                raise make_error(E_UNKNOWN_RES,
                                 f"station {self.me} has no reservation {rid}")
        now, err = self._endpoint_now()
        out = self._resolve_locked(rid, now, allow_expire=True)
        with self.lock:
            out["station"] = self.me
            out["endpoint_now"] = now
            out["endpoint_error"] = err
            out["slot"] = self._seats_locked(
                self.cb["reservations"][rid]["slot_id"])
            out["ticket"] = self.handoffs._public_ticket(
                self.handoffs.tickets.get(out["reservation"]["ticket_id"]))
            out["blocking"] = self.blocking_reason_locked(
                out["reservation"]["ticket_id"])
            out["quota"] = self.handoffs._quota_snapshot_locked()
            out["invariants"] = callback_invariants(self.store.state)
        return out

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------
    def _get(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        rid = str(p.get("reservation_id", ""))
        with self.lock:
            res = self.cb["reservations"].get(rid)
            if res is None:
                return {"known": False, "reservation_id": rid,
                        "station": self.me}
            ticket = self.handoffs.tickets.get(res["ticket_id"])
            return {
                "known": True, "station": self.me,
                "reservation": self._public_res(res),
                "ticket": self.handoffs._public_ticket(ticket),
                "slot": self._seats_locked(res["slot_id"]),
                "quota": self.handoffs._quota_snapshot_locked(),
                "blocking": self.blocking_reason_locked(res["ticket_id"]),
                "receipt": res.get("receipt"),
            }

    def _status(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        now, err = self._endpoint_now()
        with self.lock:
            reservations = sorted(
                (self._public_res(r)
                 for r in self.cb["reservations"].values()),
                key=lambda r: (r.get("created_at") or 0,
                               r["reservation_id"]))
            return {
                "station": self.me,
                "endpoint_now": now,
                "endpoint_error": err,
                "clock_source": "simulated_outbound_endpoint",
                "slots": self._slots_view_locked(),
                "reservations": reservations,
                "ticket_bind": dict(self.cb["ticket_bind"]),
                "work_quota": self.handoffs._quota_snapshot_locked(),
                "invariants": callback_invariants(self.store.state),
                "ledgers": {
                    "work_slot": {
                        "capacity": self.handoffs.quota["capacity"],
                        "occupied": len(self.handoffs.quota["entries"]),
                    },
                    "callback_seats": {
                        sid: {"reserved": s["reserved"], "used": s["used"],
                              "max": s["max"]}
                        for sid, s in slot_ledger(
                            self.cb["slots"],
                            self.cb["reservations"]).items()},
                },
            }
