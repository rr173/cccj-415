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
