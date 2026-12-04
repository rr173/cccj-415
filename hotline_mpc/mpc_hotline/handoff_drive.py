"""Operator-side conveniences for driving the handoff flow over the real
authenticated TCP service (OPS identity by default; any hotline identity
can be used to simulate a station-to-station message).

These helpers only speak the existing length-prefixed secure-channel RPC;
they never touch node state directly except the offline disk readers used
for post-crash verification.
"""

from __future__ import annotations

import json
import os

from .callback_sim import callback_content_sha  # noqa: F401 (re-exported)
from .handoff import error_code, quota_invariants
from .merge import merge_content_sha, normalize_participants
from .net import RpcClient
from .pki import CALLBACK, HOTLINES, NodeContext


class HandoffOps:
    def __init__(self, cluster_dir: str, identity: str = "OPS"):
        self.dir = cluster_dir
        self.identity = identity
        self.client = RpcClient(NodeContext(cluster_dir, identity))

    # -- low level -------------------------------------------------------
    def raw(self, station: str, method: str, params: dict | None = None,
            timeout: float = 8.0) -> dict:
        return self.client.call_raw(station, method, params or {},
                                     timeout=timeout)

    def call(self, station: str, method: str, params: dict | None = None,
             timeout: float = 8.0) -> dict:
        return self.client.call(station, method, params or {}, timeout=timeout)

    @staticmethod
    def code(reply: dict) -> str | None:
        if reply.get("ok"):
            return None
        return error_code(reply.get("error"))

    # -- ticket / quota --------------------------------------------------
    def create(self, station: str, ticket_id: str | None = None,
                content: str | None = None) -> dict:
        params = {}
        if ticket_id is not None:
            params["ticket_id"] = ticket_id
        if content is not None:
            params["content"] = content
        return self.raw(station, "TICKET_CREATE", params)

    def list_tickets(self, station: str) -> dict:
        return self.raw(station, "TICKET_LIST", {})

    def get_ticket(self, station: str, ticket_id: str) -> dict:
        return self.raw(station, "TICKET_GET", {"ticket_id": ticket_id})

    def complete(self, station: str, ticket_id: str) -> dict:
        return self.raw(station, "TICKET_COMPLETE", {"ticket_id": ticket_id})

    def quota(self, station: str) -> dict:
        return self.raw(station, "QUOTA_GET", {})

    def set_capacity(self, station: str, capacity: int) -> dict:
        return self.raw(station, "CAPACITY_SET", {"capacity": capacity})

    # -- handoff lifecycle ------------------------------------------------
    def request(self, station: str, ticket_id: str, to: str,
                handoff_id: str | None = None) -> dict:
        params = {"ticket_id": ticket_id, "to": to}
        if handoff_id is not None:
            params["handoff_id"] = handoff_id
        return self.raw(station, "HANDOFF_REQUEST", params)

    def confirm(self, station: str, handoff_id: str,
                crash_after_commit: bool = False,
                timeout: float = 8.0) -> dict:
        params = {"handoff_id": handoff_id}
        if crash_after_commit:
            params["_crash_after_commit"] = True
        return self.raw(station, "HANDOFF_CONFIRM", params, timeout=timeout)

    def reject(self, station: str, handoff_id: str,
               reason: str = "officer_reject") -> dict:
        return self.raw(station, "HANDOFF_REJECT",
                        {"handoff_id": handoff_id, "reason": reason})

    def withdraw(self, station: str, handoff_id: str) -> dict:
        return self.raw(station, "HANDOFF_WITHDRAW",
                        {"handoff_id": handoff_id})

    def resume(self, station: str, handoff_id: str) -> dict:
        return self.raw(station, "HANDOFF_RESUME",
                        {"handoff_id": handoff_id}, timeout=12.0)

    def get_handoff(self, station: str, handoff_id: str) -> dict:
        return self.raw(station, "HANDOFF_GET", {"handoff_id": handoff_id})

    def sync(self, station: str, handoff_id: str) -> dict:
        return self.raw(station, "HANDOFF_SYNC", {"handoff_id": handoff_id})

    def ping(self, station: str) -> dict:
        return self.raw(station, "PING", {}, timeout=2.0)

    # -- multi-ticket merge ---------------------------------------------
    def merge_submit(self, station: str, master_id: str, participants,
                     merge_id: str | None = None,
                     crash_after_commit=None) -> dict:
        params = {"master_id": master_id,
                  "participants": participants}
        if merge_id is not None:
            params["merge_id"] = merge_id
        if crash_after_commit:
            params["_crash_after_commit"] = crash_after_commit
        return self.raw(station, "MERGE_SUBMIT", params, timeout=12.0)

    def merge_resume(self, station: str, merge_id: str,
                     timeout: float = 12.0) -> dict:
        return self.raw(station, "MERGE_RESUME", {"merge_id": merge_id},
                        timeout=timeout)

    def merge_status(self, station: str, merge_id: str) -> dict:
        return self.raw(station, "MERGE_STATUS", {"merge_id": merge_id})

    def merge_ticket(self, station: str, ticket_id: str) -> dict:
        return self.raw(station, "MERGE_TICKET", {"ticket_id": ticket_id})

    def merge_sync(self, station: str, merge_id: str) -> dict:
        return self.raw(station, "MERGE_SYNC", {"merge_id": merge_id})

    # -- callback appointments ------------------------------------------
    def slot_set(self, station: str, slot_id: str, start: float, end: float,
                 max_calls: int) -> dict:
        return self.raw(station, "CALLBACK_SLOT_SET", {
            "slot_id": slot_id, "start": start, "end": end,
            "max": max_calls})

    def slots(self, station: str) -> dict:
        return self.raw(station, "CALLBACK_SLOTS_GET", {})

    def reserve(self, station: str, ticket_id: str, slot_id: str,
                reservation_id: str | None = None,
                dest_number: str | None = None) -> dict:
        params = {"ticket_id": ticket_id, "slot_id": slot_id}
        if reservation_id is not None:
            params["reservation_id"] = reservation_id
        if dest_number is not None:
            params["dest_number"] = dest_number
        return self.raw(station, "CALLBACK_RESERVE", params)

    def reschedule(self, station: str, reservation_id: str, slot_id: str,
                   new_reservation_id: str | None = None) -> dict:
        params = {"reservation_id": reservation_id, "slot_id": slot_id}
        if new_reservation_id is not None:
            params["new_reservation_id"] = new_reservation_id
        return self.raw(station, "CALLBACK_RESCHEDULE", params)

    def cancel(self, station: str, reservation_id: str) -> dict:
        return self.raw(station, "CALLBACK_CANCEL",
                        {"reservation_id": reservation_id})

    def execute_due(self, station: str,
                    reservation_id: str | None = None,
                    crash_after_commit=False,
                    timeout: float = 12.0) -> dict:
        """``crash_after_commit`` is a drill hook: ``True`` means "die after
        the durable commit, before replying"; the string ``"lose_reply"``
        means "the endpoint took the call, but die before recording it"."""
        params = {}
        if reservation_id is not None:
            params["reservation_id"] = reservation_id
        if crash_after_commit:
            params["_crash_after_commit"] = crash_after_commit
        return self.raw(station, "CALLBACK_EXECUTE_DUE", params,
                        timeout=timeout)

    def resume_callback(self, station: str, reservation_id: str,
                        timeout: float = 12.0) -> dict:
        return self.raw(station, "CALLBACK_RESUME",
                        {"reservation_id": reservation_id}, timeout=timeout)

    def get_reservation(self, station: str, reservation_id: str) -> dict:
        return self.raw(station, "CALLBACK_GET",
                        {"reservation_id": reservation_id})

    def callback_status(self, station: str, timeout: float = 12.0) -> dict:
        return self.raw(station, "CALLBACK_STATUS", {}, timeout=timeout)

    # -- simulated outbound endpoint (X) --------------------------------
    def endpoint_status(self) -> dict:
        return self.raw(CALLBACK, "GET_STATUS", {}, timeout=5.0)

    def endpoint_now(self) -> dict:
        return self.raw(CALLBACK, "GET_STATUS", {}, timeout=5.0)

    def set_endpoint_faults(self, **faults) -> dict:
        return self.raw(CALLBACK, "SET_FAULTS", faults)

    def clear_endpoint_faults(self) -> dict:
        return self.raw(CALLBACK, "CLEAR_FAULTS", {})

    def receipts(self, station: str | None = None) -> dict:
        params = {"station": station} if station else {}
        return self.raw(CALLBACK, "CALL_RECEIPTS", params)

    def endpoint_query(self, reservation_id: str) -> dict:
        return self.raw(CALLBACK, "CALL_QUERY",
                        {"reservation_id": reservation_id})


# ----------------------------------------------------------------------
# Offline / cross-station query aggregation
# ----------------------------------------------------------------------
def station_state(cluster_dir: str, station: str) -> dict:
    path = os.path.join(cluster_dir, station.lower(), "state.json")
    with open(path) as f:
        return json.load(f)


def station_quota_on_disk(cluster_dir: str, station: str) -> dict:
    state = station_state(cluster_dir, station)
    return quota_invariants(state, station)


def station_callback_on_disk(cluster_dir: str, station: str) -> dict:
    from .callback import callback_invariants
    state = station_state(cluster_dir, station)
    return callback_invariants(state)


def query_ticket_all(cluster_dir: str, ticket_id: str,
                     identity: str = "OPS") -> dict:
    ops = HandoffOps(cluster_dir, identity)
    out = {}
    for s in HOTLINES:
        out[s] = ops.get_ticket(s, ticket_id)
    return out


def query_handoff_all(cluster_dir: str, handoff_id: str,
                      identity: str = "OPS") -> dict:
    ops = HandoffOps(cluster_dir, identity)
    out = {}
    for s in HOTLINES:
        out[s] = ops.get_handoff(s, handoff_id)
    return out


def summarize_merge_views(views: dict) -> dict:
    """Synthesize the merge outcome and master set across stations."""
    known = {s: v["result"] for s, v in views.items()
             if v.get("ok") and v.get("result", {}).get("known")}
    merges = {s: r.get("merge") for s, r in known.items()}
    phase = None
    sources = []
    for s, rec in merges.items():
        if rec and rec.get("phase") in ("committed", "aborted"):
            phase = rec["phase"]
            sources.append(s)
    master = None
    for rec in merges.values():
        if rec and rec.get("master_id"):
            master = rec["master_id"]
            break
    pending = sorted(s for s, r in known.items()
                     if r.get("phase") == "prepared")
    return {
        "known_at": sorted(known),
        "outcome": phase,
        "outcome_known_at": sources,
        "master_id": master,
        "pending_at": pending,
        "records": merges,
    }


def merge_ticket_all(cluster_dir: str, ticket_id: str,
                     identity: str = "OPS") -> dict:
    ops = HandoffOps(cluster_dir, identity)
    out = {}
    for s in HOTLINES:
        out[s] = ops.merge_ticket(s, ticket_id)
    return out


def merge_ticket_resolve(cluster_dir: str, ticket_id: str,
                         identity: str = "OPS") -> dict:
    """Resolve an original number to its current master and full member set.

    Follows tombstone/master pointers through however many later merges
    happened.  A station whose current master is not settled, or an
    unreachable station that could hold a pointer, makes the answer
    explicitly ``pending``: a partial id set is never returned.
    """
    ops = HandoffOps(cluster_dir, identity)

    def views_of(tid):
        return {s: ops.merge_ticket(s, tid) for s in HOTLINES}

    seen, chain = set(), []
    cur = ticket_id
    while cur not in seen:
        seen.add(cur)
        views = views_of(cur)
        unreachable = sorted(s for s, v in views.items() if not v.get("ok"))
        if unreachable:
            return {"ticket_id": ticket_id, "chain": chain,
                    "known_at": [], "unreachable_at": unreachable,
                    "master_id": None, "ticket_ids": None, "pending": True,
                    "pending_at": unreachable, "views": views,
                    "message": "cannot confirm yet: station unreachable"}
        masters = {}
        tombstones = []
        for s, v in views.items():
            r = v["result"]
            if not r.get("known"):
                continue
            if r.get("status") == "merged":
                tombstones.append(r)
                continue
            if preempted_undecided(r):
                return {"ticket_id": ticket_id, "chain": chain,
                        "known_at": sorted({x for x, y in
                                            views.items() if y.get("ok")}),
                        "unreachable_at": [], "master_id": None,
                        "ticket_ids": None, "pending": True,
                        "pending_at": [s], "views": views,
                        "message": "cannot confirm yet: a merge involving "
                                   "this number is undecided; retry after "
                                   "MERGE_RESUME"}
            if r.get("local_master"):
                masters[s] = r
        if len(masters) > 1:
            return {"ticket_id": ticket_id, "chain": chain,
                    "known_at": sorted(masters), "unreachable_at": [],
                    "master_id": None, "ticket_ids": None, "pending": True,
                    "pending_at": sorted(masters), "views": views,
                    "message": "stations disagree about the current master"}
        if masters:
            station, info = next(iter(masters.items()))
            full = sorted(set(info.get("ticket_ids") or []) | {cur})
            for step in chain:
                for extra in (step.get("add") or []):
                    if extra not in full:
                        full.append(extra)
            return {"ticket_id": ticket_id, "chain": chain,
                    "known_at": sorted(masters), "unreachable_at": [],
                    "master_id": cur, "ticket_ids": sorted(full),
                    "master_at": station, "pending": False,
                    "pending_at": [], "views": views,
                    "message": "current master resolved"}
        roots = {r.get("root_id") for r in tombstones if r.get("root_id")}
        if not roots:
            return {"ticket_id": ticket_id, "chain": chain,
                    "known_at": [], "unreachable_at": [],
                    "master_id": None, "ticket_ids": None, "pending": False,
                    "pending_at": [], "views": views,
                    "message": "no station currently knows this number"}
        if len(roots) > 1:
            return {"ticket_id": ticket_id, "chain": chain,
                    "known_at": [], "unreachable_at": [],
                    "master_id": None, "ticket_ids": None, "pending": True,
                    "pending_at": ["pointer conflict"], "views": views,
                    "message": "stations disagree about the master pointer"}
        nxt = roots.pop()
        chain.append({"from": cur, "to": nxt})
        cur = nxt
    return {"ticket_id": ticket_id, "chain": chain,
            "known_at": [], "unreachable_at": [],
            "master_id": None, "ticket_ids": None, "pending": True,
            "pending_at": ["pointer loop"], "views": {},
            "message": "master pointer loop detected"}


def preempted_undecided(view: dict) -> bool:
    """True when this station's own view still has a live merge decision."""
    return bool(view.get("pending"))


def summarize_merge_ticket(views: dict, ticket_id: str | None = None) -> dict:
    """Synthesize per-station views of one original number (offline)."""
    known = {s: v["result"] for s, v in views.items()
             if v.get("ok") and v.get("result", {}).get("known")}
    unreachable = sorted(s for s, v in views.items() if not v.get("ok"))
    master = None
    master_at = []
    full = None
    pending = []
    statuses = {}
    for s, r in known.items():
        if r.get("pending"):
            pending.append(s)
        statuses[s] = {"status": r.get("status"),
                       "root_id": r.get("root_id"),
                       "authoritative": r.get("authoritative"),
                       "ticket_ids": r.get("ticket_ids")}
        if r.get("local_master") and r.get("ticket_ids"):
            master = r.get("ticket_id")
            full = r.get("ticket_ids")
            master_at.append(s)
        elif r.get("local_master"):
            master = r.get("ticket_id")
            master_at.append(s)
    return {
        "known_at": sorted(known),
        "unreachable_at": unreachable,
        "master_id": master,
        "master_at": master_at,
        "ticket_ids": sorted(full) if full else None,
        "pending": bool(pending or unreachable),
        "pending_at": sorted(pending),
        "statuses": statuses,
    }


def summarize_handoff_views(views: dict) -> dict:
    """Synthesize the global outcome from per-station HANDOFF_GET replies."""
    known = {s: v.get("result", {}) for s, v in views.items()
             if v.get("ok") and v.get("result", {}).get("known")}
    records = {s: r["handoff"] for s, r in known.items()}
    tickets = {s: r.get("ticket") for s, r in known.items()}
    outcome = None
    outcome_sources = []
    for s, ho in records.items():
        if ho.get("outcome"):
            outcome = ho["outcome"]
            outcome_sources.append(s)
    owner = None
    for t in tickets.values():
        if t and t.get("status") in ("active", "open", "handoff_pending") \
                and t.get("owner"):
            owner = t["owner"]
    return {
        "known_at": sorted(known),
        "outcome": outcome,
        "outcome_known_at": outcome_sources,
        "current_owner": owner,
        "records": records,
        "tickets": tickets,
    }
