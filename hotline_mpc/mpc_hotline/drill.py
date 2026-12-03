"""Test driver: cluster lifecycle and the failure-drill orchestration."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time

from .net import RpcClient, RpcError, json_atomic_write
from .pki import HOTLINES, OPS, NodeContext, setup_pki

HERE = os.path.dirname(os.path.abspath(__file__))
SERVER_NODES = HOTLINES + ["S1", "S2", "M"]


class Cluster:
    def __init__(self, cluster_dir: str, band: int = 0):
        self.dir = cluster_dir
        self.band = band
        self.procs: dict[str, subprocess.Popen] = {}

    def __enter__(self) -> "Cluster":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.shutdown()

    # ------------------------------------------------------------------
    def bootstrap(self, counts: dict[str, int]) -> None:
        setup_pki(self.dir, self.band)
        for hotline, count in counts.items():
            path = os.path.join(self.dir, hotline.lower(), "input.json")
            json_atomic_write(path, {"count": count})

    def start(self, nodes=None) -> None:
        nodes = nodes or SERVER_NODES
        for node_id in nodes:
            self.start_node(node_id)
        self.wait_ready(nodes)

    def reap(self, node_id: str) -> None:
        """Drop a dead process entry so a restart can bind its port."""
        proc = self.procs.pop(node_id, None)
        if proc is not None:
            try:
                proc.wait(timeout=0.5)
            except Exception:  # noqa: BLE001 - still running is not expected
                pass

    def start_node(self, node_id: str) -> None:
        if node_id not in self.procs:
            self.reap(node_id)
        log = open(os.path.join(self.dir, f"{node_id.lower()}.out"), "a")
        project = os.path.dirname(HERE)
        launcher = (
            "import sys; "
            f"sys.path.insert(0, {project!r}); "
            "from mpc_hotline.node import main; main()"
        )
        proc = subprocess.Popen(
            [sys.executable, "-I", "-c", launcher, self.dir, node_id],
            cwd=project, stdout=log, stderr=log,
        )
        self.procs[node_id] = proc

    def stop_node(self, node_id: str) -> None:
        proc = self.procs.pop(node_id)
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    def kill_node(self, node_id: str) -> None:
        """Hard kill: simulates permanent crash; disk state remains."""
        proc = self.procs.pop(node_id)
        proc.kill()
        proc.wait()

    def wait_ready(self, nodes=None, timeout: float = 10.0) -> None:
        nodes = nodes or list(self.procs)
        ops = RpcClient(NodeContext(self.dir, OPS))
        deadline = time.time() + timeout
        pending = set(nodes)
        while pending and time.time() < deadline:
            for node_id in list(pending):
                if ops.call_raw(node_id, "PING", {}, timeout=2)["ok"]:
                    pending.discard(node_id)
            time.sleep(0.1)
        if pending:
            raise TimeoutError(f"nodes not ready: {sorted(pending)}")

    def ops(self) -> RpcClient:
        return RpcClient(NodeContext(self.dir, OPS))

    def shutdown(self) -> None:
        for node_id in list(self.procs):
            self.stop_node(node_id)


def start_window(ops: RpcClient, window_id: str, participants: list[str]) -> None:
    for hotline in HOTLINES:
        ops.call(hotline, "START_WINDOW", {"window_id": window_id})


def dispatch(ops: RpcClient, window_id: str, hotlines=None) -> dict:
    hotlines = hotlines or HOTLINES
    results = {}
    for hotline in hotlines:
        results[hotline] = ops.call(
            hotline, "DISPATCH_SHARES", {"window_id": window_id})
    return results


def close_window(ops: RpcClient, window_id: str, members: list[str]) -> dict:
    return ops.call("M", "CLOSE_WINDOW",
                    {"window_id": window_id, "members": members})["seal"]


def broadcast_seal(ops: RpcClient, seal: dict, targets=None) -> None:
    targets = targets or (HOTLINES + ["S1", "S2"])
    for node_id in targets:
        reply = ops.call_raw(node_id, "SEAL", {"seal": seal})
        if not reply["ok"]:
            raise RpcError(f"seal rejected by {node_id}: {reply['error']}")
