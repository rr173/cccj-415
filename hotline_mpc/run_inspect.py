#!/usr/bin/env python3
"""Standalone single-machine view inspector.

Usage:
    python3 -I run_inspect.py <cluster_dir>

Reads only on-disk state (no live processes required) and prints the
privacy/audit report for both statistics machines and the master.
"""

from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.inspector import inspect_cluster


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: python3 -I run_inspect.py <cluster_dir>", file=sys.stderr)
        return 2
    report = inspect_cluster(sys.argv[1])
    total = 0
    failed = 0
    for node_report in report["reports"]:
        node = node_report["node"]
        checks = node_report["checks"]
        bad = [c for c in checks if not c["ok"]]
        total += len(checks)
        failed += len(bad)
        print(f"\n[{node}] {len(checks) - len(bad)}/{len(checks)} checks ok")
        for item in checks:
            mark = "ok  " if item["ok"] else "FAIL"
            print(f"  {mark} {item['check']} -- {item['detail']}")
    print(f"\noverall: {total - failed}/{total} checks passed")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
