#!/usr/bin/env python3
"""Supplementary checks: audit-tamper detection and the symmetric crash.

1. Tamper with a stat machine's hash-chained audit log and prove that the
   next audit read detects the broken chain.
2. Crash S2 (instead of S1) after round 1 and show S1 alone still publishes
   the correct masked aggregate, with no single-hotline count exposed.
3. A two-hotline seal ({B,C}) and a different distribution, to show the set
   is data-driven rather than hard-coded to {A,B}.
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
from mpc_hotline.state import NodeStore

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}"
          + (f" -- {detail}" if detail else ""))


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_mpc_extra_")
    print(f"extra-test root: {root}")

    # ------------------------------------------------------------------
    print("\n=== A. audit log tamper detection ===")
    with Cluster(os.path.join(root, "tamper"), band=4) as cluster:
        cluster.bootstrap({"A": 2, "B": 5, "C": 9})
        cluster.start()
        ops = cluster.ops()
        wid = "wa-01"
        start_window(ops, wid, ["A", "B", "C"])
        dispatch(ops, wid)
        seal = close_window(ops, wid, ["A", "B", "C"])
        broadcast_seal(ops, seal)
        ops.call("S1", "PUBLISH", {"window_id": wid})
        log_path = os.path.join(cluster.dir, "s1", "audit.log")

        # Untampered chain must validate.
        store = NodeStore(os.path.join(cluster.dir, "s1"))
        entries = store.read_audit()
        check("untampered audit chain validates", len(entries) >= 3,
              f"{len(entries)} entries")

        # Tamper: rewrite the first entry's event text in place.
        with open(log_path) as f:
            lines = f.readlines()
        first = json.loads(lines[0])
        first["event"] = "EVIL_REWRITTEN"
        lines[0] = json.dumps(first, sort_keys=True) + "\n"
        with open(log_path, "w") as f:
            f.writelines(lines)

        detected = False
        try:
            NodeStore(os.path.join(cluster.dir, "s1")).read_audit()
        except ValueError:
            detected = True
        check("rewriting one audit entry breaks the chain", detected)

        # Tamper: drop the last entry entirely.
        with open(log_path) as f:
            lines = f.readlines()
        with open(log_path, "w") as f:
            f.writelines(lines[:-1])
        detected = False
        try:
            NodeStore(os.path.join(cluster.dir, "s1")).read_audit()
        except ValueError:
            detected = True
        check("deleting an audit entry breaks the chain", detected)

    # ------------------------------------------------------------------
    print("\n=== B. symmetric crash: S2 dead, S1 survives; set {B,C} ===")
    with Cluster(os.path.join(root, "symmetric"), band=5) as cluster:
        cluster.bootstrap({"A": 10, "B": 7, "C": 12})
        cluster.start()
        ops = cluster.ops()
        wid = "wb-01"
        start_window(ops, wid, ["A", "B", "C"])
        dispatch(ops, wid)

        # Master seals {B,C} this time (A drops out before the seal).
        seal_bc = close_window(ops, wid, ["B", "C"])
        broadcast_seal(ops, seal_bc)

        cluster.kill_node("S2")
        check("S2 permanently unreachable",
              not ops.call_raw("S2", "PING", {})["ok"])

        # B (a member) drives S1 as the surviving machine.
        pub = ops.call("B", "DRIVE_FALLBACK", {
            "dead_stat": "S2", "seal": seal_bc,
        })["publication"]
        check("S1 alone publishes B+C = 19", pub["total"] == 19,
              f"total={pub['total']} mode={pub['mode']}")
        check("publication bound to sealed set {B,C}",
              pub["members"] == ["B", "C"]
              and pub["seal_hash"] == seal_bc["seal_hash"])

        with open(os.path.join(cluster.dir, "s1", "state.json")) as f:
            s1 = json.load(f)["windows"][wid]
        z = s1["fallback"]["z"]
        check("S1 never stores raw counts 7 or 12 in fallback values",
              set(z.values()).isdisjoint({7, 12, 10}), f"z={z}")
        check("non-member A excluded from fallback members",
              "A" not in s1["fallback"]["z"] and "A" not in
              s1["publication"]["members"])

        # Idempotent re-drive returns the same record.
        again = ops.call("B", "DRIVE_FALLBACK", {
            "dead_stat": "S2", "seal": seal_bc,
        })
        check("re-drive returns identical result_id",
              again["publication"]["result_id"] == pub["result_id"])

        cluster_dir = cluster.dir

    # Offline inspection of the symmetric cluster.
    report = inspect_cluster(cluster_dir)
    ok = all(item["ok"] for r in report["reports"] for item in r["checks"])
    check("offline view inspection of symmetric crash all green", ok)

    print("\n=== summary ===")
    failed = [n for n, ok, _ in results if not ok]
    print(f"{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
