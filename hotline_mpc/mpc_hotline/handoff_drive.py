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

from .handoff import error_code, quota_invariants
from .net import RpcClient
from .pki import HOTLINES, NodeContext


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
