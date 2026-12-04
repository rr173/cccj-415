"""Multi-ticket merging (归并) for the callback work-order stations.

One real appeal can be opened as several synthetic tickets at different
stations.  A duty officer merges them into a single *master* ticket which
stays where it is and keeps being processed; every other ticket becomes
terminal (``merged``) and returns its station's work-quota slot.  Every
ticket, handoff and callback keeps its original id and its full history.

Protocol
--------
A merge is submitted to the station of the designated master ticket with a
globally unique ``merge_id``, the master id and the current station of every
participant.  The master station coordinates:

1. **prepare** (every involved station): each station validates its own
   participant tickets (each must be the current, counted, locally owned
   master ticket, with no unfinished handoff and no callback that can still
   dial or is undecided) and durably records the merge as ``prepared``.
   Preparing blocks completion, handoff and new callback bookings of those
   tickets but changes no ticket disposition and releases no quota.  If a
   station explicitly refuses, the coordinator aborts the merge at every
   prepared station; nothing is merged.  An unreachable station is never a
   refusal: the merge remains undecided and ``MERGE_RESUME`` settles it.
2. **commit** (coordinator first, then every involved station): the
   coordinator durably flips its own record to ``committed`` (the global
   decision point) and applies its local ticket changes in the same atomic
   state write.  It then pushes the commit to every station hosting a
   participant or an absorbed member.  Each station applies it idempotently:
   the master stays owned and counted; every other ticket becomes ``merged``
   (terminal) and its ledger entry is released; ids absorbed by earlier
   merges are re-pointed at the new master and receive the full member set.

A commit that is durable at the coordinator but not yet acknowledged at a
participant is *unsettled*: until a station applies the commit, its prepared
tickets and quota slots stay frozen, so conflicting completions, handoffs or
bookings cannot overtake the merge.  ``MERGE_RESUME`` with the original id
re-pushes the commit, converges every station and marks the merge settled.

The record is bound to ``H(master, sorted[(ticket, station), ...])``; the
same merge id with different participants, stations or master is refused.
Replays return the stored outcome.  All RPC methods are registered
lock-free in the TCP server; the manager takes the shared station lock only
for local state and never holds it across an outbound call.
"""

from __future__ import annotations

import os
import secrets
import time

from .net import RpcError
from .pki import HOTLINES, digest

MERGE_METHODS = frozenset({
    "MERGE_SUBMIT",
    "MERGE_PREPARE",
    "MERGE_COMMIT",
    "MERGE_ABORT",
    "MERGE_SYNC",
    "MERGE_ABSORBED",
    "MERGE_RESUME",
    "MERGE_STATUS",
    "MERGE_TICKET",
})

E_BAD_PEER = "BAD_PEER"
E_BAD_PARAMS = "BAD_PARAMS"
E_CONTENT = "MERGE_CONTENT_MISMATCH"
E_CONFLICT = "MERGE_CONFLICT"
E_PENDING = "MERGE_PENDING"
E_NOT_MASTER = "NOT_MASTER"
E_UNKNOWN_MERGE = "MERGE_UNKNOWN"
E_UNKNOWN_TICKET = "UNKNOWN_TICKET"
E_CALLBACK_ACTIVE = "CALLBACK_ACTIVE"
E_HANDOFF_PENDING = "HANDOFF_PENDING"
E_MERGED = "TICKET_MERGED"

MERGED = "merged"


def make_error(code: str, message: str) -> RpcError:
    return RpcError(f"{code}: {message}")


def error_code(error: str | None) -> str | None:
    if not error:
        return None
    for piece in error.split(":"):
        code = piece.strip()
        if code and " " not in code:
            return code
    return error.split(":", 1)[0].strip() or None


def new_merge_id(station: str) -> str:
    return f"MG-{station}-{secrets.token_hex(5).upper()}"


def normalize_participants(participants) -> list[tuple[str, str]]:
    """Validate and normalise an operator-supplied (ticket, station) list."""
    if not isinstance(participants, list):
        raise make_error(E_BAD_PARAMS, "participants must be a list")
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for item in participants:
        if isinstance(item, dict):
            tid = item.get("ticket_id")
            station = item.get("station")
        elif isinstance(item, (list, tuple)) and len(item) == 2:
            tid, station = item
        else:
            raise make_error(E_BAD_PARAMS, f"bad participant entry {item!r}")
        tid = str(tid or "")
        station = str(station or "").upper()
        if not tid or station not in HOTLINES:
            raise make_error(
                E_BAD_PARAMS,
                f"participant {tid!r} needs a ticket id and a station in "
                f"{HOTLINES}")
        if tid in seen:
            raise make_error(E_BAD_PARAMS,
                             f"ticket {tid} listed twice in one merge")
        seen.add(tid)
        out.append((tid, station))
    if not out:
        raise make_error(E_BAD_PARAMS,
                         "at least one participant ticket is required")
    return out


def merge_content_sha(master_id: str,
                      participants: list[tuple[str, str]]) -> str:
    return digest({"master_id": master_id,
                   "participants": [[t, s] for t, s in
                                    sorted(participants)]})


def merge_invariants(state: dict, station: str) -> dict:
    """Structural check: merge pointers, statuses and the quota ledger."""
    merges = state.get("merges", {})
    tickets = state.get("tickets", {})
    entries = state.get("quota", {}).get("entries", {})
    claims = state.get("merge_claims", {})
    problems: list[str] = []
    for mid, rec in merges.items():
        phase = rec.get("phase")
        local = [tid for tid, st in rec.get("participants", [])
                 if st == station]
        if phase == "prepared":
            for tid in local:
                if tid not in tickets:
                    # A refused prepare for a mis-reported station leaves
                    # a prepared record naming a ticket this station never
                    # had; it holds no claim and nothing is occupied.
                    if claims.get(tid) == mid:
                        problems.append(
                            f"prepared merge {mid} ticket {tid} missing "
                            f"but claimed")
                    continue
                if claims.get(tid) == mid and \
                        tickets[tid].get("status") not in ("open", "active"):
                    problems.append(
                        f"prepared merge {mid} claims {tid} in status "
                        f"{tickets[tid].get('status')}")
        if phase == "committed":
            master = rec.get("master_id")
            local_master = master in local
            for tid in local:
                t = tickets.get(tid)
                if t is None:
                    problems.append(f"merge {mid} ticket {tid} missing")
                    continue
                if local_master and tid == master:
                    if t.get("status") == MERGED:
                        problems.append(
                            f"merge {mid} master {master} is merged")
                    if tid not in entries:
                        problems.append(
                            f"merge {mid} master {master} lost its quota")
                elif t.get("status") != MERGED:
                    problems.append(
                        f"merge {mid} member {tid} status={t.get('status')}")
                if tid in entries and not (local_master and tid == master):
                    problems.append(
                        f"merge {mid} member {tid} still occupies quota")
            for tid, st in rec.get("members", []):
                if st != station:
                    continue
                t = tickets.get(tid)
                if t is not None and t.get("status") == MERGED and \
                        t.get("root_id") != master:
                    problems.append(
                        f"merge {mid} absorbed {tid} root="
                        f"{t.get('root_id')} expected {master}")
            mt = tickets.get(master)
            if local_master and mt is not None:
                want = {p[0] for p in rec.get("participants", [])
                        if p[0] != master} | \
                    {m[0] for m in rec.get("members", [])
                     if m[0] != master}
                have = set(mt.get("merged_ids", []))
                if want != have:
                    problems.append(
                        f"merge {mid} master {master} merged_ids={sorted(have)}"
                        f" expected {sorted(want)}")
    for tid, t in tickets.items():
        if t.get("status") == MERGED and tid in entries:
            problems.append(f"merged ticket {tid} still occupies quota")
        if t.get("status") == MERGED and not t.get("merged_into"):
            problems.append(f"merged ticket {tid} has no master pointer")
    for tid, mid in claims.items():
        rec = merges.get(mid)
        if rec is None:
            problems.append(f"claim {tid} references missing merge {mid}")
        elif rec.get("phase") in ("committed", "aborted") and \
                rec.get("master_id") != tid:
            problems.append(
                f"stale claim {tid} after merge {mid} is {rec['phase']}")
    return {"station": station, "ok": not problems, "problems": problems}


# ----------------------------------------------------------------------
# Helpers shared by the manager and the operator-side aggregation
# ----------------------------------------------------------------------
_REFUSAL_CODES = {
    E_CONFLICT, E_MERGED, E_CALLBACK_ACTIVE, E_HANDOFF_PENDING,
    E_PENDING, E_UNKNOWN_TICKET, E_CONTENT, E_BAD_PARAMS, E_NOT_MASTER,
}




def _is_refusal(error: str | None) -> bool:
    """True when the peer gave an explicit refusal (vs. no answer)."""
    code = error_code(error)
    if code is None:
        return False
    return code in _REFUSAL_CODES or code.startswith("MERGE_") \
        or code in ("NOT_OWNER", "BAD_STATE", "CAPACITY_FULL")


class MergeManager:
    """Per-station merge coordinator / participant state machine.

    Arbitration rule (single, deterministic, symmetric):
    every merge claim on a ticket carries the *preemptable* flag of the
    merge that owns it.  A younger merge never blocks an older one: when a
    merge finds a ticket claimed by a strictly older merge, it yields
    (that other merge runs first).  When it finds a ticket claimed by a
    strictly younger merge, it preempts that claim (the younger merge will
    see the claim gone and report itself as the loser).  "Older" is the
    merge's creation tick: an integer sequence allocated at submission.
    Ties cannot happen because (station, tick) pairs are unique, and the
    tick is compared as (tick, merge_id) for total determinism.

    A merge that loses is *never* committed; its record stays prepared and
    the operator is told to resume after the winner settles.  On resume the
    winner's ticket is already merged, so the loser's prepare either sees
    ``TICKET_MERGED`` (superseded) or proceeds if its master survived.
    """

    def __init__(self, ctx, store, rpc, handoffs):
        self.ctx = ctx
        self.me = ctx.node_id
        self.store = store
        self.rpc = rpc
        self.handoffs = handoffs
        self.callbacks = handoffs.callbacks
        self.lock = handoffs.lock

        state = store.state
        state.setdefault("merges", {})
        state.setdefault("merge_claims", {})
        state.setdefault("merge_tick", 0)
        store.save()
        self._audit("MERGE_STATE_LOADED", {
            "merges": len(state["merges"]),
            "claims": len(state["merge_claims"]),
            "unsettled": sorted(
                mid for mid, rec in state["merges"].items()
                if rec.get("phase") == "prepared"
                or (rec.get("phase") == "committed"
                    and rec.get("role") == "coordinator"
                    and not rec.get("settled"))),
        })

    # ------------------------------------------------------------------
    @property
    def merges(self) -> dict:
        return self.store.state["merges"]

    @property
    def claims(self) -> dict:
        return self.store.state["merge_claims"]

    def _now(self) -> float:
        return time.time()

    def _audit(self, event: str, details: dict) -> None:
        details = dict(details)
        details["node"] = self.me
        self.store.audit(event, details)

    def _save(self) -> None:
        self.store.save()

    def _require_ops(self, peer: str) -> None:
        if peer != "OPS":
            raise make_error(E_BAD_PEER,
                             f"operator command requires OPS channel, "
                             f"got {peer}")

    def _require_hotline(self, peer: str) -> None:
        if peer not in HOTLINES:
            raise make_error(E_BAD_PEER,
                             f"peer {peer} is not a hotline station")

    def _new_tick(self) -> int:
        """Globally comparable submission tick (same host: one clock)."""
        tick = time.time_ns()
        self.store.state["merge_tick"] = tick
        return tick

    # ------------------------------------------------------------------
    # Public views
    # ------------------------------------------------------------------
    def _public_merge(self, rec: dict) -> dict:
        phase = rec.get("phase")
        return {
            "merge_id": rec["merge_id"],
            "phase": phase,
            "outcome": phase if phase in ("committed", "aborted") else None,
            "role": rec.get("role"),
            "tick": rec.get("tick"),
            "master_id": rec.get("master_id"),
            "master_station": rec.get("master_station"),
            "content_sha": rec.get("content_sha"),
            "participants": [list(x) for x in
                             rec.get("participants", [])],
            "members": [list(x) for x in rec.get("members", [])],
            "settled": bool(rec.get("settled")),
            "prepared_at": rec.get("prepared_at"),
            "committed_at": rec.get("committed_at"),
            "aborted_at": rec.get("aborted_at"),
            "reason": rec.get("reason"),
            "syncs": {s: dict(v) for s, v in
                      (rec.get("syncs") or {}).items()},
            "history": list(rec.get("history", [])),
        }

    def _public_ticket(self, tid: str) -> dict | None:
        t = self.handoffs.tickets.get(tid)
        if t is None:
            return None
        return self.handoffs._public_ticket(t)

    def blocking_reason_locked(self, tid: str) -> str | None:
        """Why a ticket cannot be completed/handed off/booked right now."""
        claimed_by = self.claims.get(tid)
        if claimed_by is not None:
            return (f"ticket {tid} is prepared for merge {claimed_by}; "
                    f"the merge is not settled")
        t = self.handoffs.tickets.get(tid)
        root = t.get("root_id", tid) if t else tid
        for mid, rec in self.merges.items():
            if rec.get("role") != "coordinator" or rec.get("settled"):
                continue
            ids = {x[0] for x in rec.get("participants", [])} | \
                  {x[0] for x in rec.get("members", [])}
            if tid not in ids and root not in ids:
                continue
            if rec.get("phase") == "committed":
                return (f"merge {mid} is committed here but not yet "
                        f"confirmed at every station")
            if rec.get("phase") == "prepared":
                return f"merge {mid} is prepared and not yet decided"
        return None

    def merge_state_fingerprint_locked(self, participants) -> str:
        """Hash of the dispositions a merge decision is bound to."""
        basis = {}
        cb = self.store.state.get("callback", {})
        for tid, station in participants:
            t = self.handoffs.tickets.get(tid)
            if t is None:
                basis[tid] = {"present": False, "station": station}
                continue
            reserve = (cb.get("ticket_bind") or {}).get(tid)
            res = (cb.get("reservations") or {}).get(reserve) or {}
            basis[tid] = {
                "present": True, "station": station,
                "status": t.get("status"), "owner": t.get("owner"),
                "active_handoff": t.get("active_handoff"),
                "root_id": t.get("root_id", tid),
                "callback": [reserve, res.get("state")],
            }
        return digest({"participants": [[t, s] for t, s in
                                        sorted(participants)],
                       "basis": basis})

    def _unsettled_for_ticket_locked(self, tid: str) -> list[str]:
        t = self.handoffs.tickets.get(tid)
        root = t.get("root_id", tid) if t else tid
        out: set[str] = set()
        for mid, rec in self.merges.items():
            ids = {x[0] for x in rec.get("participants", [])} | \
                  {x[0] for x in rec.get("members", [])}
            if tid not in ids and root not in ids:
                continue
            claimed_here = (rec.get("phase") == "prepared" and
                            any(self.claims.get(x[0]) == mid
                                for x in rec.get("participants", [])
                                if x[1] == self.me))
            if rec.get("role") == "participant" and \
                    rec.get("phase") == "prepared":
                # A participant mirror can stay prepared forever after its
                # coordinator yielded; it is not an undecided decision here
                # once no claim is held.  pending is reported by the
                # coordinator instead.
                claimed_here = False
            if claimed_here:
                out.add(mid)
            elif rec.get("phase") == "committed" and \
                    rec.get("role") == "coordinator" and \
                    not rec.get("settled"):
                out.add(mid)
        return sorted(out)

    # ------------------------------------------------------------------
    # Local validation / primitives
    # ------------------------------------------------------------------
    def _check_ticket_for_merge_locked(self, tid: str, mid: str,
                                       tick: int = 0,
                                       defer: bool = True) -> None:
        t = self.handoffs.tickets.get(tid)
        if t is None:
            raise make_error(E_UNKNOWN_TICKET,
                             f"station {self.me} has no ticket {tid}")
        if t.get("status") == MERGED:
            raise make_error(
                E_MERGED,
                f"ticket {tid} was already merged into {t.get('merged_into')}"
                f"; it is terminal and cannot participate again")
        if t.get("status") == "done":
            raise make_error(E_CONFLICT,
                             f"ticket {tid} is already completed")
        if t.get("owner") != self.me:
            raise make_error(
                E_CONFLICT,
                f"ticket {tid} is owned by {t.get('owner')}, not {self.me}; "
                f"only its current station can merge it")
        if t.get("status") == "handoff_pending" or t.get("active_handoff"):
            raise make_error(
                E_HANDOFF_PENDING,
                f"ticket {tid} has an unfinished handoff "
                f"{t.get('active_handoff')}; settle it before merging")
        if t.get("status") not in ("open", "active"):
            raise make_error(
                E_CONFLICT,
                f"ticket {tid} status={t.get('status')} cannot be merged")
        if self.callbacks is not None:
            reason = self.callbacks.blocking_reason_locked(tid)
            if reason is not None:
                raise make_error(
                    E_CALLBACK_ACTIVE,
                    f"ticket {tid} cannot be merged: {reason}")
        holder = self.claims.get(tid)
        if holder is not None and holder != mid:
            other = self.merges.get(holder)
            mine = (int(tick or 0), str(mid))
            theirs = self._tick_key(holder, other or {})
            if other is None or \
                    other.get("phase") in ("aborted", "committed"):
                self.claims.pop(tid, None)
            elif mine < theirs:
                # This merge is strictly older: preempt the younger claim.
                # The younger merge sees the claim gone before its commit
                # and reports itself superseded (never commits over us).
                self.claims.pop(tid, None)
            elif self._serial_pair(mid, holder):
                self.claims.pop(tid, None)
            else:
                # Strictly younger: yield the ticket to the older merge.
                raise make_error(
                    "MERGE_OLDER",
                    f"ticket {tid} is claimed by older merge {holder} "
                    f"(station {other.get('merge_station')}); resume after "
                    f"that merge settles")

    def _serial_pair(self, mid: str, other_mid: str) -> bool:
        a = self.merges.get(mid) or {}
        b = self.merges.get(other_mid) or {}
        return a.get("serial_peer") == other_mid or \
            b.get("serial_peer") == mid

    def _older(self, rec_mid: str, rec: dict) -> bool:
        """True when merge id ``rec_mid`` sorts before ``rec``."""
        mine = self.merges.get(rec_mid) or {}
        return self._tick_key(rec_mid, mine) < self._tick_key(
            rec.get("merge_id", ""), rec)

    @staticmethod
    def _tick_key(mid: str, rec: dict) -> tuple[int, str]:
        return (int(rec.get("tick") or 0), str(mid))

    def _absorbed_for_locked(self, tid: str) -> list[list[str]]:
        """Ids already absorbed into this current master (this station's view)."""
        out: list[list[str]] = []
        for rec in self.merges.values():
            if rec.get("master_id") != tid or \
                    rec.get("phase") != "committed":
                continue
            for member_tid, station in rec.get("members", []):
                if member_tid == tid:
                    continue
                entry = [member_tid, station]
                if entry not in out:
                    out.append(entry)
        return out

    def _local_prepare_locked(self, mid: str, sha: str, master_id: str,
                              master_station: str, master_merge_station: str,
                              participants: list[tuple[str, str]],
                              role: str, tick: int) -> dict:
        local = [tid for tid, st in participants if st == self.me]
        if master_station == self.me and master_id not in local:
            raise make_error(
                E_NOT_MASTER,
                f"station {self.me} is the master station but ticket "
                f"{master_id} is not reported here")
        absorbed: dict[str, list[list[str]]] = {}
        for tid in local:
            self._check_ticket_for_merge_locked(tid, mid, tick)
            absorbed[tid] = self._absorbed_for_locked(tid)
        now = self._now()
        rec = self.merges.get(mid)
        if rec is None:
            rec = {
                "merge_id": mid, "content_sha": sha,
                "master_id": master_id,
                "master_station": master_station,
                "merge_station": master_merge_station,
                "tick": tick,
                "participants": [[t, s] for t, s in participants],
                "role": role, "phase": "prepared",
                "members": [], "settled": False,
                "prepared_at": now, "committed_at": None,
                "aborted_at": None, "reason": None,
                "syncs": {},
                "history": [{"at": now, "event": "MERGE_PREPARED",
                             "tick": tick}],
            }
            self.merges[mid] = rec
        for tid in local:
            self.claims[tid] = mid
        rec.setdefault("claimed_locally", [])
        for tid in local:
            if tid not in rec["claimed_locally"]:
                rec["claimed_locally"].append(tid)
        self._save()
        self._audit("MERGE_PREPARED", {
            "merge_id": mid, "master_id": master_id,
            "local_participants": local,
            "absorbed": absorbed,
            "quota_unchanged": True,
            "note": "ticket dispositions and quota slots unchanged"})
        return absorbed

    def _local_commit_locked(self, rec: dict,
                             members: list[list[str]]) -> dict:
        mid = rec["merge_id"]
        master = rec["master_id"]
        local_ids = [tid for tid, st in rec.get("participants", [])
                     if st == self.me]
        # Serialize the local decision against any claim preemption that
        # landed after our prepare round: re-check claims under the same
        # lock that applies the commit.  This is the station-local CAS that
        # makes the two-sided race equivalent to a serial order.
        for tid in local_ids:
            if tid not in rec.get("claimed_locally", []):
                continue
            holder = self.claims.get(tid)
            if holder == mid:
                continue
            other = self.merges.get(holder) if holder else None
            if other is not None and other.get("phase") == "committed":
                raise make_error(
                    E_MERGED,
                    f"ticket {tid} was claimed and merged by earlier "
                    f"merge {holder}; merge {mid} is superseded")
            if holder is None:
                # The younger claim was preempted and nobody re-claimed it:
                # the deterministic order already gave us this ticket.
                self.claims[tid] = mid
                continue
            raise make_error(
                E_PENDING,
                f"ticket {tid} was preempted by an undecided earlier merge "
                f"{holder}; merge {mid} must wait")
        # A decision can never fold in a master that an earlier merge has
        # absorbed already: that would create two masters for one appeal.
        mt = self.handoffs.tickets.get(master) or {}
        if master in local_ids and mt.get("status") == MERGED:
            raise make_error(
                E_MERGED,
                f"master ticket {master} was already merged into "
                f"{mt.get('merged_into')}; merge {mid} is superseded")
        now = self._now()
        released: list[str] = []
        repointed: list[str] = []
        first_commit = rec.get("phase") != "committed"
        if first_commit:
            rec["members"] = [[str(t), str(s)] for t, s in members]
            rec["phase"] = "committed"
            rec["committed_at"] = now
            rec.setdefault("history", []).append(
                {"at": now, "event": "MERGE_COMMITTED"})
            if rec.get("role") == "coordinator":
                rec["settled"] = False
        for tid in local_ids:
            if tid != master:
                self._mark_merged_locked(tid, master, mid)
                if self.handoffs._release_entry_locked(tid) is not None:
                    released.append(tid)
        # Re-point ids absorbed by earlier merges to the new master.
        for tid, station in rec.get("members", []):
            if station != self.me or tid == master:
                continue
            t = self.handoffs.tickets.get(tid)
            if t is None or t.get("status") != MERGED:
                continue
            if t.get("root_id") != master:
                old_root = t.get("root_id")
                t["root_id"] = master
                t["merged_into"] = master
                t["merge_id"] = mid
                t["repointed_to"] = master
                t.setdefault("history", []).append(
                    {"at": now, "event": "MERGE_ROOT_REPOINTED",
                     "from": old_root, "to": master, "merge_id": mid})
                repointed.append(tid)
        t = self.handoffs.tickets.get(master)
        if t is not None and rec.get("master_station") == self.me:
            t["root_id"] = master
            t["merged_into"] = None
            member_ids = [m[0] for m in rec.get("members", [])
                          if m[0] != master]
            t["merged_ids"] = sorted(set(t.get("merged_ids", []))
                                     | set(member_ids))
            merge_ids = t.setdefault("merge_ids", [])
            if mid not in merge_ids:
                merge_ids.append(mid)
            t.setdefault("history", []).append(
                {"at": now, "event": "MERGE_ABSORBED", "merge_id": mid,
                 "absorbed_ids": sorted(member_ids)})
        for tid, station in rec.get("participants", []):
            if station == self.me and self.claims.get(tid) == mid:
                self.claims.pop(tid, None)
            tt = self.handoffs.tickets.get(tid)
            if tt is not None:
                tt.pop("claims_cancelled_by", None)
        if rec.get("role") == "participant" and rec.get("phase") == "committed":
            rec["settled"] = True
        self._save()
        if first_commit:
            self._audit("MERGE_COMMITTED", {
                "merge_id": mid, "master_id": master,
                "master_station": rec.get("master_station"),
                "released_quota": released, "repointed": repointed,
                "occupied": len(self.handoffs.quota["entries"]),
                "capacity": self.handoffs.quota["capacity"]})
        return {"released_quota": released, "repointed": repointed}

    def _apply_winner_locked(self, rec: dict, winner_mid: str) -> None:
        w = self.merges.get(winner_mid)
        if w is None or w.get("phase") != "committed":
            return
        if self.store.state.get("merge_apply", {}).get(rec["merge_id"]):
            return
        local = [tid for tid, st in rec.get("participants", [])
                 if st == self.me]
        members = [list(x) for x in w.get("members", [])]
        for tid in local:
            if tid != w["master_id"] and [tid, self.me] not in members:
                members.append([tid, self.me])
        try:
            out = self._local_commit_locked(w, members)
        except RpcError as exc:
            # The winner's master may itself have moved on; that is a
            # later serial merge's concern.
            self._audit("MERGE_WINNER_APPLY_SKIPPED", {
                "merge_id": rec["merge_id"], "winner": winner_mid,
                "error": str(exc)})
            return
        self.store.state.setdefault("merge_apply", {})[
            rec["merge_id"]] = winner_mid
        self._save()
        self._audit("MERGE_WINNER_APPLIED", {
            "merge_id": rec["merge_id"], "winner": winner_mid,
            "released_quota": out.get("released_quota")})

    def _mark_merged_locked(self, tid: str, master: str, mid: str) -> None:
        t = self.handoffs.tickets.get(tid)
        if t is None:
            return
        t["status"] = MERGED
        t["merged_into"] = master
        t["root_id"] = master
        t["merge_id"] = mid
        t["merged_at"] = self._now()
        t["active_handoff"] = None
        t.setdefault("history", []).append(
            {"at": t["merged_at"], "event": "TICKET_MERGED",
             "merge_id": mid, "master_id": master})

    def _local_abort_locked(self, rec: dict, reason: str,
                            release: bool = True) -> dict:
        mid = rec["merge_id"]
        if rec.get("phase") == "committed":
            return {"merge_id": mid, "phase": "committed",
                    "idempotent": True,
                    "note": "merge already committed; abort is a no-op"}
        rec["phase"] = "aborted"
        rec["aborted_at"] = self._now()
        rec["reason"] = reason
        rec.setdefault("history", []).append(
            {"at": rec["aborted_at"], "event": "MERGE_ABORTED",
             "reason": reason})
        if release:
            for tid, station in rec.get("participants", []):
                if station == self.me and self.claims.get(tid) == mid:
                    self.claims.pop(tid, None)
                tt = self.handoffs.tickets.get(tid)
                if tt is not None and tt.get("claims_cancelled_by") == mid:
                    tt.pop("claims_cancelled_by", None)
        self._save()
        self._audit("MERGE_ABORTED", {
            "merge_id": mid, "reason": reason,
            "quota_unchanged": True,
            "occupied": len(self.handoffs.quota["entries"])})
        return {"merge_id": mid, "phase": "aborted", "reason": reason,
                "quota": self.handoffs._quota_snapshot_locked()}

    # ------------------------------------------------------------------
    # RPC entry
    # ------------------------------------------------------------------
    def handle(self, peer: str, method: str, params: dict) -> dict:
        fn = {
            "MERGE_SUBMIT": self._submit,
            "MERGE_PREPARE": self._prepare,
            "MERGE_COMMIT": self._commit,
            "MERGE_ABORT": self._abort,
            "MERGE_SYNC": self._sync,
            "MERGE_ABSORBED": self._absorbed_query,
            "MERGE_RESUME": self._resume,
            "MERGE_STATUS": self._status,
            "MERGE_TICKET": self._ticket,
        }.get(method)
        if fn is None:
            raise RpcError(f"unknown merge method {method}")
        return fn(peer, params)

    # ------------------------------------------------------------------
    # Operator: submit
    # ------------------------------------------------------------------
    def _submit(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        mid = str(p.get("merge_id") or new_merge_id(self.me))
        master = str(p.get("master_id") or "")
        if not master:
            raise make_error(E_BAD_PARAMS,
                             "master_id is required (the ticket to keep)")
        participants = normalize_participants(p.get("participants"))
        station_of = dict(participants)
        if master not in station_of:
            raise make_error(
                E_BAD_PARAMS,
                f"master ticket {master} must be listed with its station")
        if station_of[master] != self.me:
            raise make_error(
                E_NOT_MASTER,
                f"master ticket {master} is at station "
                f"{station_of[master]}; submit the merge there")
        sha = merge_content_sha(master, participants)
        crash_after = p.get("_crash_after_commit")
        with self.lock:
            existing = self.merges.get(mid)
            if existing is not None:
                if existing.get("content_sha") != sha:
                    self._audit("MERGE_ID_CONTENT_MISMATCH", {
                        "merge_id": mid,
                        "bound_sha": existing.get("content_sha"),
                        "presented_sha": sha})
                    raise make_error(
                        E_CONTENT,
                        f"merge id {mid} is already bound to different "
                        f"participants/stations/master; same id with "
                        f"different content is refused")
                if existing.get("phase") in ("committed", "aborted"):
                    return self._replay_result_locked(existing)
            else:
                tick = self._new_tick()
                self._local_prepare_locked(
                    mid, sha, master, self.me, self.me, participants,
                    "coordinator", tick)
                self.merges[mid]["save_absorbed"] = True
                self.merges[mid]["absorbed"] = {}
                self._save()
                self._audit("MERGE_SUBMIT_RECEIVED", {
                    "merge_id": mid, "master_id": master,
                    "tick": tick,
                    "participants": [[t, s] for t, s in participants]})
        return self._drive(mid, crash_after_commit=crash_after)

    def _drive(self, mid: str, crash_after_commit=None) -> dict:
        with self.lock:
            rec = self.merges[mid]
            if rec.get("phase") == "committed":
                return self._resume_committed(mid)
            if rec.get("phase") == "aborted" and rec.get("superseded_by"):
                # The winner's decision already exists: report it as the
                # outcome of this merge instead of a generic refusal.  The
                # earlier merge id remains resolvable through it.
                sup = self.merges.get(rec["superseded_by"]) or {}
                out = self._replay_result_locked(rec)
                out["superseded_by"] = rec["superseded_by"]
                out["master_id"] = sup.get("master_id")
                out["master_station"] = sup.get("master_station")
                return out
            if rec.get("phase") == "aborted":
                return self._replay_result_locked(rec)
            if rec.get("abort_reason"):
                self._local_abort_locked(rec, rec["abort_reason"])
                return self._replay_result_locked(rec)
            participants = [tuple(x) for x in rec["participants"]]
            master = rec["master_id"]
            # A local participant folded in by another merge's commit means
            # this merge lost the ordering: it is superseded, not re-driven.
            for tid, station in rec["participants"]:
                if station != self.me:
                    continue
                tt = self.handoffs.tickets.get(tid) or {}
                if tt.get("status") == MERGED and \
                        tid not in {m[0] for m in rec.get("members", [])}:
                    reason = (f"ticket {tid} was already merged into "
                              f"{tt.get('merged_into')}; merge {mid} is "
                              f"superseded")
                    rec["abort_reason"] = reason
                    self._local_abort_locked(rec, reason)
                    self._audit("MERGE_SUPERSEDED", {
                        "merge_id": mid, "ticket": tid,
                        "root": tt.get("merged_into")})
                    return self._replay_result_locked(rec)
            if not rec.get("basis") or rec.get("basis_released"):
                rec["basis"] = self.merge_state_fingerprint_locked(
                    participants)
                rec["basis_released"] = False
            basis = rec["basis"]
            if not rec.get("sent_to"):
                rec["sent_to"] = sorted(
                    {st for _, st in participants} - {self.me})
            sent_to = list(rec["sent_to"])
            tick = rec.get("tick")
            self._save()

        others = sorted({st for _, st in participants} - {self.me})
        params = {
            "merge_id": mid, "content_sha": rec["content_sha"],
            "master_id": master, "master_station": self.me,
            "participants": [[t, s] for t, s in participants],
            "tick": tick,
        }
        syncs: dict[str, dict] = {}
        absorbed_by_participant: dict[str, list[list[str]]] = {}
        pending: list[str] = []
        refused: list[dict] = []
        # Inherit ids absorbed by earlier merges, wherever their records
        # live (a participant ticket may have moved stations meanwhile).
        if rec.get("save_absorbed"):
            all_ids = [t for t, _ in participants]
            for tid in all_ids:
                absorbed_by_participant[tid] = self._absorbed_for_locked(tid)
            for station in sorted(set(HOTLINES) - {self.me}):
                reply = self.rpc.call_raw(station, "MERGE_ABSORBED",
                                          {"tickets": all_ids}, timeout=6.0)
                if not reply.get("ok"):
                    continue
                for tid, items in (reply.get("result", {}).get("absorbed")
                                   or {}).items():
                    bucket = absorbed_by_participant.setdefault(tid, [])
                    for entry in items:
                        pair = [str(entry[0]), str(entry[1])]
                        if pair not in bucket:
                            bucket.append(pair)
        for station in sent_to:
            reply = self.rpc.call_raw(station, "MERGE_PREPARE", params,
                                      timeout=8.0)
            now = self._now()
            res = (reply.get("result") or {}) if reply.get("ok") else {}
            phase = res.get("phase")
            if reply.get("ok") and phase == "committed":
                syncs[station] = {"ok": True, "phase": "committed",
                                  "at": now, "error": None}
                continue
            if reply.get("ok") and phase == "refused":
                err = str(res.get("error") or "refused")
                code = error_code(err)
                if code == E_PENDING or code == "MERGE_OLDER":
                    pending.append(station)
                    syncs[station] = {"ok": False,
                                      "phase": "blocked", "at": now,
                                      "error": err}
                else:
                    syncs[station] = {"ok": False, "phase": "refused",
                                      "at": now, "error": err}
                    refused.append({"station": station, "error": err,
                                    "code": code})
                continue
            if reply.get("ok"):
                syncs[station] = {"ok": True, "phase": "prepared",
                                  "at": now, "error": None}
                for tid, items in (res.get("absorbed") or {}).items():
                    bucket = absorbed_by_participant.setdefault(tid, [])
                    for entry in items:
                        pair = [str(entry[0]), str(entry[1])]
                        if pair not in bucket:
                            bucket.append(pair)
            elif _is_refusal(reply.get("error")):
                code = error_code(reply.get("error"))
                if code in (E_PENDING, "MERGE_OLDER"):
                    pending.append(station)
                    syncs[station] = {"ok": False, "phase": "blocked",
                                      "at": now,
                                      "error": reply.get("error")}
                else:
                    syncs[station] = {"ok": False, "phase": "refused",
                                      "at": now,
                                      "error": reply.get("error")}
                    refused.append({"station": station,
                                    "error": reply.get("error"),
                                    "code": code})
            else:
                pending.append(station)
                syncs[station] = {"ok": False, "phase": "unknown",
                                  "at": now, "error": reply.get("error")}
        with self.lock:
            rec = self.merges[mid]
            rec["syncs"].update(syncs)
            bucket = rec.setdefault("absorbed", {})
            for tid, items in absorbed_by_participant.items():
                existing = bucket.setdefault(tid, [])
                for entry in items:
                    pair = [str(entry[0]), str(entry[1])]
                    if pair not in existing:
                        existing.append(pair)
            self._save()
        if refused:
            self._abort_after_refusal(
                mid, refused,
                [s for s, v in syncs.items() if v.get("phase") == "prepared"])
            raise AssertionError("unreachable")  # pragma: no cover
        if pending:
            with self.lock:
                out = self._public_merge(self.merges[mid])
            return {"merge": out, "merge_id": mid, "phase": "prepared",
                    "pending": True, "pending_stations": pending,
                    "syncs": syncs, "committed": False,
                    "message": "prepare is not confirmed at "
                               f"{pending}; the merge is undecided, "
                               "nothing was merged and every quota slot is "
                               "unchanged. Retry with the original merge id"}
        with self.lock:
            rec = self.merges[mid]
            # If this station's own claim on a participant was preempted
            # by an older merge's prepare, that older merge owns it.  Only
            # an *already committed* older decision may supersede us; a
            # mere claim preemption leaves us waiting (never committed
            # over it).
            lost = [tid for tid, st in participants
                    if st == self.me and self.claims.get(tid) != mid]
            if not lost:
                for tid, st in participants:
                    if st != self.me:
                        continue
                    check_done = self.claims.get(tid) == mid
                    if not check_done:
                        lost.append(tid)
            if lost:
                # A participant no longer carries our claim.  It can only
                # be superseded by an *already committed* older merge.
                holders = {self.claims.get(t) for t in lost
                           if self.claims.get(t)}
                # If the preemptor released too, look for any committed
                # merge that covers these participants (the winner).
                covering = [
                    m for m, r in self.merges.items()
                    if r.get("phase") == "committed" and
                    set(lost) <= {x[0] for x in
                                  r.get("participants", [])} |
                                 {x[0] for x in r.get("members", [])}
                    and m != mid]
                winner = (sorted(holders)[0] if holders
                          else (sorted(covering)[0] if covering else None))
                candidate = self.merges.get(winner) if winner else None
                if candidate is None or \
                        candidate.get("phase") != "committed":
                    return {"merge": self._public_merge(rec),
                            "merge_id": mid, "phase": "prepared",
                            "pending": True, "syncs": syncs,
                            "committed": False, "yielded": True,
                            "pending_stations": [winner]
                            if winner else [],
                            "message": "an earlier merge still holds this "
                                       "ticket; retry with the original "
                                       "merge id once it settles"}
                rec["superseded_by"] = winner
                reason = (f"merge {mid} lost its participant claim to "
                          f"merge {winner}, which already committed; "
                          f"this merge is superseded and not committed")
                rec["abort_reason"] = reason
                self._local_abort_locked(rec, reason)
                # The winner's decision is authoritative: re-apply it here
                # so the losing station also sees the member's terminal
                # state and its quota release (idempotent).
                self._apply_winner_locked(rec, winner)
                self._audit("MERGE_SUPERSEDED_CLAIM", {
                    "merge_id": mid, "winner": winner,
                    "lost": sorted(lost)})
            now_fp = self.merge_state_fingerprint_locked(participants)
            unchanged = basis == now_fp
            if not unchanged:
                self._audit("MERGE_BASIS_STALE", {"merge_id": mid})
        if lost:
            with self.lock:
                rec = self.merges[mid]
                out = self._replay_result_locked(rec)
                out["superseded_by"] = None
            return out
        if not unchanged:
            self._abort_basis_stale(
                mid, [s for s, v in syncs.items()
                      if v.get("phase") == "prepared"])
            raise AssertionError("unreachable")  # pragma: no cover
        return self._commit_all(mid, crash_after_commit=crash_after_commit)

    # ------------------------------------------------------------------
    # Commit / outcome
    # ------------------------------------------------------------------
    def _members_for_locked(self, rec: dict) -> list[list[str]]:
        master = rec["master_id"]
        members: list[list[str]] = []
        for tid, station in rec.get("participants", []):
            if tid != master and [tid, station] not in members:
                members.append([tid, station])
        for tid, items in (rec.get("absorbed") or {}).items():
            for member_tid, station in items:
                if member_tid == master:
                    continue
                if [member_tid, station] not in members:
                    members.append([member_tid, station])
        return members

    def _commit_all(self, mid: str, crash_after_commit=None) -> dict:
        with self.lock:
            rec = self.merges[mid]
            members = self._members_for_locked(rec)
            rec["members"] = members
            try:
                committed = self._local_commit_locked(rec, members)
            except RpcError as exc:
                code = error_code(str(exc))
                if code == E_MERGED:
                    reason = str(exc)
                    rec["abort_reason"] = reason
                    self._local_abort_locked(rec, reason)
                    self._audit("MERGE_COMMIT_SUPERSEDED", {
                        "merge_id": mid, "reason": reason})
                    return self._replay_result_locked(rec)
                reason = (f"merge {mid} cannot commit: {exc}; an earlier "
                          f"merge holds a participant")
                return {"merge": self._public_merge(rec),
                        "merge_id": mid, "phase": "prepared",
                        "pending": True, "committed": False,
                        "message": reason + ". Retry with the original "
                                   "merge id once that merge settles"}
        self._audit("MERGE_DECISION", {
            "merge_id": mid, "master_id": rec["master_id"],
            "members": members, "decision": "commit",
            "at": "coordinator durable commit"})
        if crash_after_commit:
            os._exit(137)
        targets = sorted(
            ({st for _, st in rec.get("participants", [])} |
             {st for _, st in members}) - {self.me})
        push = self._push_commit(mid, targets)
        return self._commit_result(mid, committed, push)

    def _push_commit(self, mid: str, targets) -> dict:
        with self.lock:
            rec = self.merges[mid]
            params = self._commit_params(rec)
        syncs = {}
        for station in targets:
            reply = self.rpc.call_raw(station, "MERGE_COMMIT", params,
                                      timeout=8.0)
            syncs[station] = {
                "ok": bool(reply.get("ok")),
                "at": self._now(),
                "phase": (reply.get("result") or {}).get("phase")
                if reply.get("ok") else "unknown",
                "error": reply.get("error")}
        with self.lock:
            rec = self.merges[mid]
            rec["syncs"].update(syncs)
            if rec.get("phase") == "committed" and \
                    rec.get("role") == "coordinator":
                rec["settled"] = all(
                    ((rec.get("syncs") or {}).get(s) or {})
                    .get("phase") == "committed"
                    for s in targets)
            self._save()
        return syncs

    def _commit_params(self, rec: dict) -> dict:
        return {
            "merge_id": rec["merge_id"],
            "content_sha": rec["content_sha"],
            "master_id": rec["master_id"],
            "master_station": rec["master_station"],
            "merge_station": rec.get("merge_station"),
            "tick": rec.get("tick"),
            "participants": [list(x) for x in rec["participants"]],
            "members": [list(x) for x in rec.get("members", [])],
        }

    def _commit_result(self, mid: str, committed: dict,
                       push: dict | None) -> dict:
        with self.lock:
            rec = self.merges[mid]
            out = self._public_merge(rec)
            targets = sorted(
                ({st for _, st in rec.get("participants", [])} |
                 {st for _, st in rec.get("members", [])}) - {self.me})
            pending = sorted(s for s in targets
                             if ((rec.get("syncs") or {}).get(s) or {})
                             .get("phase") != "committed")
            master_ticket = self._public_ticket(rec["master_id"])
            quota = self.handoffs._quota_snapshot_locked()
        return {
            "merge": out, "merge_id": mid, "phase": "committed",
            "settled": bool(rec.get("settled")), "pending": False,
            "pending_stations": pending,
            "master_id": rec["master_id"],
            "master_station": rec["master_station"],
            "members": [list(x) for x in rec.get("members", [])],
            "members_ticket_ids": [x[0] for x in rec.get("members", [])],
            "released_quota": committed.get("released_quota", []),
            "repointed": committed.get("repointed", []),
            "master_ticket": master_ticket,
            "quota": quota,
            "syncs": {s: dict(v) for s, v in
                      (rec.get("syncs") or {}).items()},
            "message": ("merge committed and acknowledged by every station"
                        if rec.get("settled") else
                        "merge committed at the master station; not yet "
                        "acknowledged by every station -- resume with the "
                        "original merge id"),
        }

    def _abort_after_refusal(self, mid: str, refused, prepared) -> None:
        first = refused[0]
        reason = f"station {first['station']} refused: {first.get('error')}"
        with self.lock:
            rec = self.merges[mid]
            rec["refusals"] = refused
            rec["abort_reason"] = reason
            self._local_abort_locked(rec, reason)
        self._abort_remotes(mid, prepared, reason)
        self._audit("MERGE_REFUSED", {
            "merge_id": mid, "refused_by": first["station"],
            "refusals": refused, "reason": reason, "outcome": "aborted",
            "ticket_dispositions_unchanged": True,
            "quota_unchanged": True})
        raise make_error(
            first.get("code") or E_CONFLICT,
            f"merge {mid} aborted: {reason}. Every ticket keeps its "
            f"previous disposition and quota slot")

    def _abort_basis_stale(self, mid: str, prepared) -> None:
        reason = ("participants changed after prepare (late completion, "
                  "handoff or callback booking); merge not committed")
        with self.lock:
            rec = self.merges[mid]
            rec["refusals"] = [{"station": self.me, "error": reason,
                                "code": E_CONFLICT}]
            rec["abort_reason"] = reason
            self._local_abort_locked(rec, reason)
        self._abort_remotes(mid, prepared, reason)
        self._audit("MERGE_ABORTED_STALE_BASIS", {
            "merge_id": mid, "reason": reason})
        raise make_error(
            E_CONFLICT,
            f"merge {mid} aborted: {reason}. Every ticket keeps its "
            f"previous disposition and quota slot")

    def _abort_remotes(self, mid: str, stations, reason: str) -> dict:
        syncs = {}
        for station in stations:
            reply = self.rpc.call_raw(station, "MERGE_ABORT", {
                "merge_id": mid, "reason": reason}, timeout=8.0)
            syncs[station] = {"ok": bool(reply.get("ok")),
                              "at": self._now(),
                              "phase": (reply.get("result") or {})
                              .get("phase") if reply.get("ok") else None,
                              "error": reply.get("error")}
        with self.lock:
            rec = self.merges.get(mid)
            if rec is not None:
                rec["syncs"].update(syncs)
                self._save()
        return syncs

    def _replay_result_locked(self, rec: dict) -> dict:
        out = self._public_merge(rec)
        if rec.get("phase") == "committed":
            return {
                "merge": out, "merge_id": rec["merge_id"],
                "phase": "committed", "settled": bool(rec.get("settled")),
                "pending": False, "idempotent": True,
                "master_id": rec["master_id"],
                "master_station": rec["master_station"],
                "members": [list(x) for x in rec.get("members", [])],
                "members_ticket_ids": [x[0] for x in
                                       rec.get("members", [])],
                "master_ticket": self._public_ticket(rec["master_id"]),
                "quota": self.handoffs._quota_snapshot_locked(),
                "message": "replay of the same merge id: stored outcome "
                           "returned; nothing changed",
            }
        return {"merge": out, "merge_id": rec["merge_id"],
                "phase": "aborted", "reason": rec.get("reason"),
                "idempotent": True,
                "quota": self.handoffs._quota_snapshot_locked(),
                "message": "replay of the same merge id: this merge was "
                           "refused; nothing changed"}

    # ------------------------------------------------------------------
    # Participant RPCs
    # ------------------------------------------------------------------
    def _prepare(self, peer: str, p: dict) -> dict:
        self._require_hotline(peer)
        mid = str(p.get("merge_id", ""))
        sha = str(p.get("content_sha", ""))
        master = str(p.get("master_id", ""))
        master_station = str(p.get("master_station", ""))
        merge_station = str(p.get("merge_station", master_station))
        try:
            tick = int(p.get("tick") or 0)
        except (TypeError, ValueError):
            tick = 0
        participants = normalize_participants(p.get("participants"))
        if master_station not in HOTLINES or \
                sha != merge_content_sha(master, participants):
            raise make_error(
                E_CONTENT,
                f"prepare for {mid}: content hash does not bind the "
                f"presented participants")
        with self.lock:
            rec = self.merges.get(mid)
            if rec is not None:
                if rec.get("content_sha") != sha:
                    raise make_error(
                        E_CONTENT,
                        f"merge id {mid} reused with different content at "
                        f"station {self.me}")
                phase = rec.get("phase")
                if phase == "committed":
                    return {"phase": "committed", "idempotent": True,
                            "absorbed": {}}
                if phase == "aborted":
                    return {"phase": "refused",
                            "error": rec.get("abort_reason")
                            or f"merge {mid} aborted",
                            "idempotent": True, "absorbed": {}}
                absorbed = {}
                for tid, st in rec.get("participants", []):
                    if st == self.me:
                        absorbed[tid] = self._absorbed_for_locked(tid)
                return {"phase": "prepared", "idempotent": True,
                        "absorbed": absorbed}
            try:
                absorbed = self._local_prepare_locked(
                    mid, sha, master, master_station, merge_station,
                    participants, "participant", tick)
            except RpcError as exc:
                code = error_code(str(exc))
                if code != E_MERGED:
                    self.merges.setdefault(mid, {
                        "merge_id": mid, "content_sha": sha,
                        "master_id": master,
                        "master_station": master_station,
                        "merge_station": merge_station,
                        "tick": tick,
                        "participants": [[t, s] for t, s in participants],
                        "role": "participant", "phase": "prepared",
                        "members": [], "settled": False,
                        "prepared_at": self._now(),
                        "committed_at": None, "aborted_at": None,
                        "reason": None, "syncs": {}, "history": [],
                    })
                    self.merges[mid]["abort_reason"] = \
                        f"station {self.me} refused: {exc}"
                self._save()
                self._audit("MERGE_PREPARE_REFUSED", {
                    "merge_id": mid, "error": str(exc),
                    "station": self.me})
                return {"phase": "refused", "error": str(exc),
                        "code": code, "idempotent": False,
                        "absorbed": {}}
            if p.get("_crash_after_prepare"):
                os._exit(137)
            return {"phase": "prepared", "idempotent": False,
                    "absorbed": absorbed,
                    "quota": self.handoffs._quota_snapshot_locked()}

    def _commit(self, peer: str, p: dict) -> dict:
        self._require_hotline(peer)
        mid = str(p.get("merge_id", ""))
        sha = str(p.get("content_sha", ""))
        master = str(p.get("master_id", ""))
        master_station = str(p.get("master_station", ""))
        try:
            tick = int(p.get("tick") or 0)
        except (TypeError, ValueError):
            tick = 0
        participants = normalize_participants(p.get("participants"))
        members = p.get("members") or []
        if sha != merge_content_sha(master, participants):
            raise make_error(E_CONTENT,
                             f"commit for {mid}: content hash mismatch")
        if not isinstance(members, list) or any(
                not (isinstance(m, (list, tuple)) and len(m) == 2)
                for m in members):
            raise make_error(E_BAD_PARAMS, "bad members list")
        members = [[str(m[0]), str(m[1]).upper()] for m in members]
        if any(st not in HOTLINES for _, st in members):
            raise make_error(E_BAD_PARAMS,
                             "members contain an unknown station")
        with self.lock:
            rec = self.merges.get(mid)
            if rec is not None and rec.get("content_sha") != sha:
                raise make_error(
                    E_CONTENT,
                    f"merge id {mid} reused with different content at "
                    f"station {self.me}")
            if rec is not None and rec.get("phase") == "aborted" and \
                    not rec.get("claim_yielded"):
                raise make_error(
                    E_MERGED,
                    f"merge {mid} was aborted at {self.me}; a commit cannot "
                    f"revive it")
            if rec is None:
                rec = {
                    "merge_id": mid, "content_sha": sha,
                    "master_id": master,
                    "master_station": master_station,
                    "merge_station": p.get("merge_station"),
                    "tick": int(p.get("tick") or 0),
                    "role": "participant", "phase": "prepared",
                    "members": [], "settled": False,
                    "prepared_at": self._now(),
                    "committed_at": None, "aborted_at": None,
                    "reason": None, "syncs": {},
                    "history": [{"at": self._now(),
                                 "event": "MERGE_COMMIT_RECEIVED"}],
                }
                self.merges[mid] = rec
            if rec is not None and not rec.get("tick") and tick:
                rec["tick"] = tick
            if rec.get("claim_yielded") and rec.get("phase") == "aborted":
                # A yielded loser only released its claims; the deciding
                # merge is authoritative and must still be applied here.
                rec["phase"] = "prepared"
                rec["claim_yielded"] = False
                rec["abort_reason"] = None
            was = rec.get("committed_at")
            all_members = list(members)
            for tid, st in rec.get("participants", []):
                if st == self.me and tid != master and \
                        [tid, st] not in all_members:
                    all_members.append([tid, st])
            out = self._local_commit_locked(rec, all_members)
            out["phase"] = "committed"
            out["idempotent"] = was is not None
            out["absorbed_ids"] = [m[0] for m in all_members
                                   if m[0] != master]
            out["quota"] = self.handoffs._quota_snapshot_locked()
            self._audit("MERGE_COMMIT_APPLIED", {
                "merge_id": mid, "master_id": master,
                "released_quota": out.get("released_quota"),
                "repointed": out.get("repointed"),
                "idempotent": out["idempotent"]})
        return out

    def _abort(self, peer: str, p: dict) -> dict:
        self._require_hotline(peer)
        mid = str(p.get("merge_id", ""))
        reason = str(p.get("reason") or "coordinator_abort")
        with self.lock:
            rec = self.merges.get(mid)
            if rec is None:
                raise make_error(E_UNKNOWN_MERGE,
                                 f"station {self.me} has no merge {mid}")
            out = self._local_abort_locked(rec, reason)
        return out

    def _sync(self, peer: str, p: dict) -> dict:
        self._require_hotline(peer)
        mid = str(p.get("merge_id", ""))
        with self.lock:
            rec = self.merges.get(mid)
            return {
                "station": self.me,
                "known": rec is not None,
                "merge": self._public_merge(rec) if rec else None,
                "master_ticket": self._public_ticket(
                    rec["master_id"]) if rec else None,
                "quota": self.handoffs._quota_snapshot_locked(),
                "invariants": merge_invariants(self.store.state, self.me),
            }

    def _absorbed_query(self, peer: str, p: dict) -> dict:
        """Committed membership this station knows for given ticket ids."""
        self._require_hotline(peer)
        tids = [str(t) for t in (p.get("tickets") or [])]
        with self.lock:
            out = {tid: self._absorbed_for_locked(tid) for tid in tids}
            return {"station": self.me, "absorbed": out}

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------
    def _resume(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        mid = str(p.get("merge_id", ""))
        with self.lock:
            rec = self.merges.get(mid)
            if rec is None:
                return {"known": False, "merge_id": mid,
                        "station": self.me}
            if rec.get("role") != "coordinator":
                if rec.get("claim_yielded") and \
                        rec.get("phase") == "aborted":
                    rec["phase"] = "prepared"
                    rec["claim_yielded"] = False
                    rec["abort_reason"] = None
                    self._save()
                return {"known": True, "merge_id": mid,
                        "role": "participant",
                        "phase": rec.get("phase"),
                        "merge": self._public_merge(rec),
                        "quota": self.handoffs._quota_snapshot_locked(),
                        "message": "this station only mirrors the merge; "
                                   "resume at the master station"}
            if rec.get("claim_yielded") and rec.get("phase") == "aborted":
                rec["phase"] = "prepared"
                rec["claim_yielded"] = False
                rec["abort_reason"] = None
                self._save()
            if rec.get("claimed_by_winner"):
                winner = self.merges.get(rec["claimed_by_winner"]) or {}
                if winner.get("phase") != "committed":
                    return {"known": True, "merge_id": mid,
                            "phase": "prepared", "pending": True,
                            "yielded": True,
                            "pending_stations":
                                [rec["claimed_by_winner"]],
                            "merge": self._public_merge(rec),
                            "quota": self.handoffs
                            ._quota_snapshot_locked(),
                            "message": "this merge yielded to "
                                       f"{rec['claimed_by_winner']}; its "
                                       "outcome is not known yet. Retry "
                                       "with the original merge id"}
                rec["superseded_by"] = rec["claimed_by_winner"]
                rec["abort_reason"] = ("an earlier merge decided this "
                                       "appeal first")
                self._local_abort_locked(rec, rec["abort_reason"])
                sup = self.merges[rec["claimed_by_winner"]]
                return {"known": True, "merge_id": mid,
                        "phase": "aborted", "settled": True,
                        "superseded_by": rec["claimed_by_winner"],
                        "master_id": sup.get("master_id"),
                        "master_station": sup.get("master_station"),
                        "merge": self._public_merge(rec),
                        "message": "an earlier merge decided this appeal "
                                  "first; its master is reported"}
        return self._drive(mid)

    def _resume_committed(self, mid: str) -> dict:
        with self.lock:
            rec = self.merges[mid]
            members = self._members_for_locked(rec)
            rec["members"] = members
            targets = sorted(
                ({st for _, st in rec.get("participants", [])} |
                 {st for _, st in members}) - {self.me})
            self._save()
        push = self._push_commit(mid, targets)
        return self._commit_result(mid, {}, push)

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------
    def _status(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        mid = str(p.get("merge_id", ""))
        with self.lock:
            rec = self.merges.get(mid)
            if rec is None:
                return {"known": False, "merge_id": mid,
                        "station": self.me}
            return {"known": True, "station": self.me,
                    "merge": self._public_merge(rec),
                    "quota": self.handoffs._quota_snapshot_locked(),
                    "invariants": merge_invariants(
                        self.store.state, self.me)}

    def _ticket(self, peer: str, p: dict) -> dict:
        self._require_ops(peer)
        tid = str(p.get("ticket_id", ""))
        with self.lock:
            t = self.handoffs.tickets.get(tid)
            if t is None:
                return {"known": False, "ticket_id": tid,
                        "station": self.me}
            recs = [mid for mid, rec in self.merges.items()
                    if tid in {x[0] for x in rec.get("participants", [])} or
                    tid in {x[0] for x in rec.get("members", [])}]
            unsettled = self._unsettled_for_ticket_locked(tid)
            status = t.get("status")
            root = t.get("root_id", tid)
            local_master = (status in ("open", "active", "handoff_pending")
                            and t.get("owner") == self.me) or \
                status == "done"
            return {
                "known": True, "station": self.me,
                "ticket_id": tid,
                "ticket": self._public_ticket(tid),
                "status": status,
                "owner": t.get("owner"),
                "root_id": root,
                "local_master": local_master,
                "authoritative": bool(local_master or status == MERGED),
                "ticket_ids": sorted(set([tid]) |
                                     set(t.get("merged_ids", [])))
                if local_master else None,
                "pending": bool(unsettled),
                "unsettled_merges": unsettled,
                "merge_ids": sorted(recs),
                "merges": [self._public_merge(self.merges[m])
                           for m in sorted(recs)],
            }

    # ------------------------------------------------------------------
    # Offline / cross-station aggregation helpers
    # ------------------------------------------------------------------
    def ticket_view_locked(self, tid: str) -> dict | None:
        """Single-station view used by the resolver (OPS query path)."""
        return self._ticket("OPS", {"ticket_id": tid})
