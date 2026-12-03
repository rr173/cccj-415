"""Entry point: python -m mpc_hotline.node <cluster_dir> <node_id>."""

from __future__ import annotations

import signal
import sys
import threading
import time

from .callback_sim import CallbackSimNode
from .hotline import HotlineNode
from .master import MasterNode
from .pki import CALLBACK, HOTLINES, STATS, MasterContext, NodeContext
from .stat import StatNode


def main() -> None:
    if len(sys.argv) != 3:
        print("usage: python -m mpc_hotline.node <cluster_dir> <node_id>",
              file=sys.stderr)
        sys.exit(2)
    cluster_dir, node_id = sys.argv[1], sys.argv[2]

    if node_id in HOTLINES:
        node = HotlineNode(NodeContext(cluster_dir, node_id))
    elif node_id in STATS:
        node = StatNode(NodeContext(cluster_dir, node_id))
    elif node_id == "M":
        node = MasterNode(MasterContext(cluster_dir))
    elif node_id == CALLBACK:
        node = CallbackSimNode(NodeContext(cluster_dir, CALLBACK))
    else:
        print(f"unknown node {node_id}", file=sys.stderr)
        sys.exit(2)

    stopped = threading.Event()

    def shutdown(signum, frame):
        stopped.set()
        node.server.close()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    threading.Thread(target=node.server.serve_forever, daemon=True).start()
    print(f"{node_id} listening on {node.ctx.addresses[node_id]}", flush=True)
    while not stopped.is_set():
        time.sleep(0.2)


if __name__ == "__main__":
    main()
