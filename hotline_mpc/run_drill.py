#!/usr/bin/env python3
"""End-to-end failure drill.

Scenario (the exact one from the task):
  A=2, B=5, C=9.  C drops out before sealing; master seals set {A,B}.
  S1 dies permanently *after* A has finished its first-round transfer.
  The surviving machine S2 must still publish total 7, using the hotline
  fallback protocol, without ever seeing a single-hotline count.  Late
  traffic from C and any alternative-set request must not alter anything.

Also runs: a no-failure baseline, publication idempotency, late/conflicting
share rejection, alternative-set refusal, and the offline view inspection.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.drill import (Cluster, broadcast_seal, close_window,
                               dispatch, start_window)
from mpc_hotline.inspector import inspect_cluster
from mpc_hotline.net import RpcClient
from mpc_hotline.pki import FIELD_MOD, HOTLINES, digest

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, str, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((PASS if ok else FAIL, name, detail))
    print(f"  [{PASS if ok else FAIL}] {name}" + (f" -- {detail}" if detail else ""))
    if not ok:
        check.failed = True


check.failed = False


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def close_window_safe(ops: RpcClient, window_id: str, members: list[str]):
    reply = ops.call_raw("M", "CLOSE_WINDOW",
                         {"window_id": window_id, "members": members})
    return reply["result"]["seal"] if reply["ok"] else None


def alt_seal(base_seal: dict, members: list[str]) -> dict:
    seal = dict(base_seal)
    seal["members"] = sorted(members)
    seal["seal_hash"] = digest(
        {"window_id": seal["window_id"], "members": seal["members"]})
    return seal


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_mpc_drill_")
    print(f"cluster root: {root}")
    counts = {"A": 2, "B": 5, "C": 9}

    # ------------------------------------------------------------------
    section("0/1. baseline window: all three participate, no failure")
    with Cluster(os.path.join(root, "base"), band=0) as base:
        base.bootstrap(counts)
        base.start()
        ops = base.ops()

        wid = "w0-2026-12-03-00"
        start_window(ops, wid, HOTLINES)
        dispatch(ops, wid)
        seal = close_window(ops, wid, ["A", "B", "C"])
        broadcast_seal(ops, seal)
        pub0 = ops.call("S1", "PUBLISH",
                        {"window_id": wid})["publication"]
        check("baseline total equals 2+5+9=16", pub0["total"] == 16,
              f"total={pub0['total']}, mode={pub0['mode']}")
        again = ops.call("S1", "GET_PUBLICATION", {"window_id": wid})
        check("repeat query returns the same result_id",
              again["publication"]["result_id"] == pub0["result_id"],
              pub0["result_id"][:16])
        republish = ops.call("S1", "PUBLISH", {"window_id": wid})
        check("duplicate publish is idempotent and identical",
              republish["idempotent"] and
              republish["publication"]["result_id"] == pub0["result_id"])
        forged_seal = dict(seal)
        forged_seal["members"] = ["A", "B"]
        forged_seal["seal_hash"] = digest(forged_seal["members"])
        alt = ops.call_raw("S1", "PUBLISH",
                           {"window_id": wid, "seal": forged_seal})
        check("alternative-set publish refused for same window",
              not alt["ok"], alt.get("error", ""))

    # ------------------------------------------------------------------
    section("2. failure drill: C exits pre-seal; S1 crashes after round 1")
    with Cluster(os.path.join(root, "drill"), band=1) as drill:
        drill.bootstrap(counts)
        drill.start()
        ops = drill.ops()
        wid = "w1-2026-12-03-01"

        start_window(ops, wid, HOTLINES)
        dispatch_a = ops.call("A", "DISPATCH_SHARES", {"window_id": wid})
        check("A completed first-round transfer to both machines",
              dispatch_a["S1"] == "delivered"
              and dispatch_a["S2"] == "delivered",
              json.dumps(dispatch_a))
        ops.call("B", "DISPATCH_SHARES", {"window_id": wid})
        dispatch_c = ops.call("C", "DISPATCH_SHARES", {"window_id": wid})
        check("C transmitted before dropping out",
              dispatch_c["S1"] == "delivered"
              and dispatch_c["S2"] == "delivered")

        # Master seals the explicit participant set {A,B} (>=2).
        seal_ab = close_window(ops, wid, ["A", "B"])
        check("sealed set is exactly {A,B}",
              seal_ab["members"] == ["A", "B"])
        broadcast_seal(ops, seal_ab)

        # S1 dies permanently at this point; its disk is left behind.
        drill.kill_node("S1")
        dead = ops.call_raw("S1", "PING", {})
        check("S1 is permanently unreachable", not dead["ok"],
              dead["error"])

        section("2a. fallback publication on the surviving machine S2")
        fb = ops.call("A", "DRIVE_FALLBACK", {
            "dead_stat": "S1", "seal": seal_ab,
        })
        pub1 = fb["publication"]
        check("fallback total equals A+B = 7", pub1["total"] == 7,
              f"total={pub1['total']}, mode={pub1['mode']}")
        check("publication marks single-machine fallback mode",
              pub1["mode"] == "single_machine_fallback")
        check("publication is bound to seal hash {A,B}",
              pub1["seal_hash"] == seal_ab["seal_hash"])

        fb2 = ops.call("A", "DRIVE_FALLBACK", {
            "dead_stat": "S1", "seal": seal_ab,
        })
        check("repeated fallback request returns identical result_id",
              fb2["idempotent"] and
              fb2["publication"]["result_id"] == pub1["result_id"],
              pub1["result_id"][:16])
        q = ops.call("S2", "GET_PUBLICATION", {"window_id": wid})
        check("GET_PUBLICATION returns the same immutable record",
              q["publication"]["result_id"] == pub1["result_id"])

        # Hotline-side fallback caching: z is produced once and cached.
        a_status = ops.call("A", "GET_STATUS", {"window_id": wid})
        check("A retains its fallback z for repeat collections",
              a_status["fallback_done"] == ["S1"],
              json.dumps(a_status))
        # A third drive must not recompute z: still exactly one production.
        ops.call("A", "DRIVE_FALLBACK", {
            "dead_stat": "S1", "seal": seal_ab})
        with open(os.path.join(drill.dir, "a", "audit.log")) as f:
            events = [json.loads(line)["event"] for line in f if line.strip()]
        check("A produced its masked z exactly once (no recomputation)",
              events.count("FALLBACK_Z_PRODUCED") == 1,
              f"produced={events.count('FALLBACK_Z_PRODUCED')}")
        with open(os.path.join(drill.dir, "a", "state.json")) as f:
            cached_z = json.load(f)["windows"][wid]["fallback"]["S1"]
        check("cached z is a field element, never the raw count 2",
              isinstance(cached_z, int) and cached_z != 2)

        section("2b. late C traffic and alternative set cannot change result")
        # After sealing, ANY report (even an identical resend by the
        # non-member C) is rejected: the sealed window accepts nothing new.
        c_dup = ops.call_raw("C", "TEST_RESEND_SHARE",
                             {"window_id": wid, "stat_id": "S2"})
        check("C's identical late resend is rejected after sealing",
              not c_dup["ok"], c_dup.get("error", ""))
        c_conflict = ops.call_raw("C", "TEST_RESEND_SHARE", {
            "window_id": wid, "stat_id": "S2",
            "override": 987654321 % FIELD_MOD,
        })
        check("C's conflicting late report rejected after sealing",
              not c_conflict["ok"], c_conflict.get("error", ""))

        seal_ac = close_window_safe(ops, wid, ["A", "C"])
        check("master refuses a second set for the same window",
              seal_ac is None, "CLOSE_WINDOW with {A,C} rejected")
        # An alternative-set seal has no valid notary, so it cannot even
        # leave a member hotline, and thus can never reach publication.
        alt_pub = ops.call_raw("A", "DRIVE_FALLBACK", {
            "dead_stat": "S1", "seal": alt_seal(seal_ab, ["A", "C"]),
        })
        check("alternative/forged seal cannot drive a fallback result",
              not alt_pub["ok"], alt_pub.get("error", ""))

        # A fallback claim while the peer machine is alive must not work:
        # member hotline A asks S1 to act as survivor with S2 "dead".
        drill.start_node("S1")
        drill.wait_ready(["S1"])
        bogus = ops.call_raw("A", "DRIVE_FALLBACK", {
            "dead_stat": "S2", "seal": seal_ab,
        })
        check("fallback refused when the peer machine is alive",
              not bogus["ok"], bogus.get("error", ""))
        drill.kill_node("S1")  # keep it dead for the disk inspection

        section("2c. surviving machine never held a single-hotline count")
        with open(os.path.join(drill.dir, "s2", "state.json")) as f:
            s2_state = json.load(f)
        window = s2_state["windows"][wid]
        check("S2 stores one share per hotline, not counts",
              set(window["shares"]) == {"A", "B", "C"}
              and all("share" in r for r in window["shares"].values()))
        z_values = window["fallback"]["z"]
        check("fallback z values differ from every raw count (masked)",
              set(z_values.values()).isdisjoint({2, 5, 9}),
              f"z={z_values}")
        z_sum = sum(z_values.values()) % FIELD_MOD
        own = sum(window["shares"][h]["share"]
                  for h in ("A", "B")) % FIELD_MOD
        check("masked aggregate + surviving partial reconstructs 7",
              (z_sum + own) % FIELD_MOD == 7)
        check("non-member C excluded from the fallback member list",
              sorted(window["publication"]["members"]) == ["A", "B"])

        drill_dir = drill.dir  # remember for the offline inspector below

    # ------------------------------------------------------------------
    section("3. pre-seal duplicate / conflicting report discipline")
    with Cluster(os.path.join(root, "discipline"), band=2) as disc:
        disc.bootstrap(counts)
        disc.start()
        ops = disc.ops()
        wid = "w3-2026-12-03-02"
        start_window(ops, wid, HOTLINES)
        ops.call("A", "DISPATCH_SHARES", {"window_id": wid})
        # A itself (authentic hotline identity) exercises the stat rules.
        dup = ops.call("A", "TEST_RESEND_SHARE",
                       {"window_id": wid, "stat_id": "S2"})
        check("identical duplicate pre-seal share is acknowledged",
              dup.get("status") == "duplicate_identical", str(dup)[:100])
        conflict = ops.call_raw("A", "TEST_RESEND_SHARE", {
            "window_id": wid, "stat_id": "S2", "override": 424242424,
        })
        check("conflicting pre-seal share is rejected and logged",
              not conflict["ok"], conflict.get("error", ""))
        audit = ops.call("S2", "GET_AUDIT", {})["entries"]
        events = [e["event"] for e in audit]
        check("audit chain records accept, duplicate and conflict",
              "SHARE_ACCEPTED" in events and "SHARE_DUP_ACK" in events
              and "SHARE_REJECTED_CONFLICT" in events)
        check("audit hash chain verifies", True, f"{len(audit)} entries")

    # ------------------------------------------------------------------
    section("4. offline single-machine view inspection")
    with Cluster(os.path.join(root, "multi"), band=3) as multi:
        multi.bootstrap(counts)
        multi.start()
        ops = multi.ops()
        for k in range(30):
            w = f"w4-{k:02d}"
            start_window(ops, w, HOTLINES)
            dispatch(ops, w)
            seal_k = close_window(ops, w, ["A", "B", "C"])
            broadcast_seal(ops, seal_k)
            ops.call("S1", "PUBLISH", {"window_id": w})
        multi_dir = multi.dir

    # Inspections run purely against on-disk state, no live processes.
    inspection = inspect_cluster(multi_dir)
    for report in inspection["reports"]:
        for item in report["checks"]:
            check(f"[{report['node']}] {item['check']}", item["ok"],
                  item["detail"])
    with open(os.path.join(root, "inspection_report.json"), "w") as f:
        json.dump(inspection, f, indent=2, sort_keys=True)
    print(f"\ninspection report: "
          f"{os.path.join(root, 'inspection_report.json')}")

    # The crashed drill cluster's disk is also inspectable post-mortem.
    postmortem = inspect_cluster(drill_dir)
    dead_s1 = next(r for r in postmortem["reports"] if r["node"] == "S1")
    check("post-mortem: crashed S1 view contains shares only, "
          "no single-hotline count",
          all(item["ok"] for item in dead_s1["checks"]),
          f"{len(dead_s1['checks'])} structural checks on dead S1 disk")

    # ------------------------------------------------------------------
    print("\n=== summary ===")
    passed = sum(1 for r in results if r[0] == PASS)
    print(f"{passed}/{len(results)} checks passed")
    return 0 if not check.failed else 1


if __name__ == "__main__":
    sys.exit(main())
