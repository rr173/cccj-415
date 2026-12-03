#!/usr/bin/env python3
"""Start one real cluster node as a long-lived service process.

Usage:
    python3 -I run_node.py <cluster_dir> <node_id>

``node_id`` is one of A, B, C (the three hotline stations that host the
callback handoff flow), S1, S2 (statistics machines) or M (master).  Each
node keeps its own state directory ``<cluster_dir>/<node_id lower>/``.

This wrapper exists so the service can be started with an absolute script
path from any working directory (isolated mode ``-I`` does not add the
current directory to ``sys.path`` for ``-m``).
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.node import main  # noqa: E402

if __name__ == "__main__":
    main()
