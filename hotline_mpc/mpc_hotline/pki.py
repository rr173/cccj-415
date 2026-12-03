"""Cluster registry: simulated PKI, pairwise PSKs, node addresses.

Each node gets an isolated state directory.  The registry directory holds
only *public* key material (other nodes' PSKs are handed out through the
per-node key files, which live in that node's private state directory).
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass

from .crypto import NotaryKey, NotaryVerifier, SecureChannel, random_key

HOTLINES = ["A", "B", "C"]
STATS = ["S1", "S2"]
MASTER = "M"
# OPS is the test/operations driver identity; it never hosts a server and
# holds no protocol secrets beyond pairwise channel keys.
OPS = "OPS"
# X is the independently runnable simulated outbound-call endpoint.  It
# keeps its own durable receipt log and is never touched by the hourly
# statistics pipeline.  Appended last so existing node addresses stay put.
CALLBACK = "X"
ALL_NODES = HOTLINES + STATS + [MASTER, OPS, CALLBACK]
# Each cluster instance is isolated in its own directory and gets an
# explicit port band, so parallel drills never collide.
BASE_PORT = 47000
PORT_BAND = 100
MAX_BANDS = 180  # keep 47000 + 180*100 + node index below 65536

# Mersenne prime; far above 3 * max_count (30000), so every integer sum
# encountered in the protocol has a unique representative.
FIELD_MOD = 2**31 - 1
MAX_COUNT = 10000


def canonical(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()


def digest(obj) -> str:
    return hashlib.sha256(canonical(obj)).hexdigest()


def address_of(node_id: str, cluster_dir: str) -> tuple[str, int]:
    with open(os.path.join(cluster_dir, "registry", "band.json")) as f:
        band = int(json.load(f)["band"])
    if not 0 <= band < MAX_BANDS:
        raise ValueError("port band out of range")
    return ("127.0.0.1",
            BASE_PORT + band * PORT_BAND + ALL_NODES.index(node_id))


@dataclass
class NodeMaterial:
    node_id: str
    state_dir: str
    psks: dict  # peer_id -> psk hex
    notary_verifier: str | None  # hex key for verifying master seals


def setup_pki(cluster_dir: str, band: int = 0) -> None:
    if not 0 <= band < MAX_BANDS:
        raise ValueError("port band out of range")
    os.makedirs(cluster_dir, exist_ok=True)
    registry_dir = os.path.join(cluster_dir, "registry")
    os.makedirs(registry_dir, exist_ok=True)
    with open(os.path.join(registry_dir, "band.json"), "w") as f:
        json.dump({"band": band}, f)

    # Pairwise PSKs: one independent shared secret per unordered node pair.
    pair_keys: dict[str, str] = {}
    for i, u in enumerate(ALL_NODES):
        for v in ALL_NODES[i + 1 :]:
            pair_keys[f"{u}-{v}"] = random_key().hex()

    # Master notary keys, one per verifier (each non-master node gets its own).
    notary_keys = {n: random_key().hex() for n in ALL_NODES if n != MASTER}

    addresses = {n: list(address_of(n, cluster_dir)) for n in ALL_NODES}
    with open(os.path.join(registry_dir, "addresses.json"), "w") as f:
        json.dump(addresses, f, indent=2, sort_keys=True)
    with open(os.path.join(registry_dir, "pair_keys.json"), "w") as f:
        json.dump(pair_keys, f, indent=2, sort_keys=True)
    with open(os.path.join(registry_dir, "notary_keys.json"), "w") as f:
        json.dump(notary_keys, f, indent=2, sort_keys=True)

    for node_id in ALL_NODES:
        node_dir = os.path.join(cluster_dir, node_id.lower())
        os.makedirs(node_dir, exist_ok=True)
        psks = {}
        for pair, key_hex in pair_keys.items():
            u, v = pair.split("-")
            if u == node_id:
                psks[v] = key_hex
            elif v == node_id:
                psks[u] = key_hex
        material = {
            "node_id": node_id,
            "psks": psks,
            "notary_verifier": notary_keys.get(node_id),
        }
        with open(os.path.join(node_dir, "keys.json"), "w") as f:
            json.dump(material, f, indent=2, sort_keys=True)


class NodeContext:
    """Everything a node process knows: identity, channels, verifier."""

    def __init__(self, cluster_dir: str, node_id: str):
        self.node_id = node_id
        self.cluster_dir = cluster_dir
        self.state_dir = os.path.join(cluster_dir, node_id.lower())
        with open(os.path.join(self.state_dir, "keys.json")) as f:
            material = json.load(f)
        self._channels = {
            peer: SecureChannel(bytes.fromhex(key_hex))
            for peer, key_hex in material["psks"].items()
        }
        if material.get("notary_verifier"):
            self.notary = NotaryVerifier(
                bytes.fromhex(material["notary_verifier"])
            )
        else:
            self.notary = None
        with open(os.path.join(cluster_dir, "registry", "addresses.json")) as f:
            addresses = json.load(f)
        self.addresses = {k: tuple(v) for k, v in addresses.items()}

    def channel(self, peer: str) -> SecureChannel:
        return self._channels[peer]


class MasterContext(NodeContext):
    """Master additionally holds the per-verifier notary (signing) keys."""

    def __init__(self, cluster_dir: str):
        super().__init__(cluster_dir, MASTER)
        with open(
            os.path.join(cluster_dir, "registry", "notary_keys.json")
        ) as f:
            raw = json.load(f)
        self.notary_keys = {
            verifier: NotaryKey(bytes.fromhex(key_hex))
            for verifier, key_hex in raw.items()
        }


def load_input(node_dir: str) -> int:
    """Hotline counts are read exclusively from a local file."""
    with open(os.path.join(node_dir, "input.json")) as f:
        data = json.load(f)
    value = int(data["count"])
    if not 0 <= value <= MAX_COUNT:
        raise ValueError("count out of range")
    return value
