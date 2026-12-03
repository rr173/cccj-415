"""Length-prefixed TCP transport wrapped in pairwise secure channels."""

from __future__ import annotations

import json
import os
import socket
import struct
import threading

from .pki import NodeContext

MAX_FRAME = 1 << 20


def _send_frame(sock: socket.socket, data: bytes) -> None:
    sock.sendall(struct.pack("!I", len(data)) + data)


def _recv_exactly(sock: socket.socket, n: int) -> bytes:
    chunks = []
    remaining = n
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("connection closed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _recv_frame(sock: socket.socket) -> bytes:
    header = _recv_exactly(sock, 4)
    (length,) = struct.unpack("!I", header)
    if length == 0 or length > MAX_FRAME:
        raise ValueError("bad frame length")
    return _recv_exactly(sock, length)


class RpcClient:
    """One short-lived authenticated RPC call per connection."""

    def __init__(self, ctx: NodeContext):
        self.ctx = ctx

    def call(self, peer: str, method: str, params: dict, timeout: float = 8.0):
        addr = self.ctx.addresses[peer]
        envelope = {"from": self.ctx.node_id, "to": peer,
                    "method": method, "params": params}
        blob = self.ctx.channel(peer).seal(envelope)
        with socket.create_connection(addr, timeout=timeout) as sock:
            sock.settimeout(timeout)
            _send_frame(sock, blob)
            reply_blob = _recv_frame(sock)
        reply = self.ctx.channel(peer).open(reply_blob)
        if not reply.get("ok", False):
            raise RpcError(reply.get("error", "unknown error"), reply)
        return reply.get("result", {})

    def call_raw(self, peer: str, method: str, params: dict,
                 timeout: float = 8.0) -> dict:
        """Like call() but returns the full reply envelope (no exception)."""
        try:
            result = self.call(peer, method, params, timeout)
            return {"ok": True, "result": result}
        except RpcError as exc:
            return {"ok": False, "error": str(exc), "reply": exc.reply}
        except (OSError, ConnectionError, ValueError) as exc:
            return {"ok": False, "error": f"unreachable: {exc}"}


class RpcError(Exception):
    def __init__(self, message: str, reply: dict | None = None):
        super().__init__(message)
        self.reply = reply or {}


class RpcServer:
    """Threaded per-connection server; handlers run under a node lock.

    Methods listed in ``lock_free_methods`` are pure orchestration (only
    outbound RPCs, no local state mutation) and run without the global
    node lock, which prevents cross-node callback deadlocks.
    """

    def __init__(self, ctx: NodeContext, handler, lock_free_methods=()):
        self.ctx = ctx
        self.handler = handler
        self.lock_free_methods = set(lock_free_methods)
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(ctx.addresses[ctx.node_id])
        self._sock.listen(16)
        self._lock = threading.RLock()
        self._running = True

    @property
    def lock(self):
        return self._lock

    def serve_forever(self) -> None:
        while self._running:
            try:
                conn, _ = self._sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,),
                             daemon=True).start()

    def _handle(self, conn: socket.socket) -> None:
        peer_id = None
        try:
            blob = _recv_frame(conn)
            with conn:
                # We cannot know the sender until decryption succeeds.
                envelope = None
                for candidate, channel in self.ctx._channels.items():
                    try:
                        candidate_env = channel.open(blob)
                    except Exception:
                        continue
                    if candidate_env.get("to") == self.ctx.node_id:
                        envelope = candidate_env
                        peer_id = candidate
                        break
                if envelope is None:
                    raise ValueError("unauthenticated sender")
                if envelope["method"] in self.lock_free_methods:
                    # Orchestration-only method: holds no node lock so it
                    # can make outbound RPCs without callback deadlock.
                    try:
                        result = self.handler(
                            peer_id, envelope["method"],
                            envelope.get("params", {}))
                        reply = {"ok": True, "result": result}
                    except RpcError as exc:
                        reply = {"ok": False, "error": str(exc)}
                    except Exception as exc:  # pragma: no cover - defensive
                        import traceback
                        traceback.print_exc()
                        reply = {"ok": False, "error": f"server: {exc}"}
                else:
                    with self._lock:
                        try:
                            result = self.handler(
                                peer_id, envelope["method"],
                                envelope.get("params", {}))
                            reply = {"ok": True, "result": result}
                        except RpcError as exc:
                            reply = {"ok": False, "error": str(exc)}
                        except Exception as exc:  # pragma: no cover - defensive
                            import traceback
                            traceback.print_exc()
                            reply = {"ok": False, "error": f"server: {exc}"}
                _send_frame(conn, self.ctx.channel(peer_id).seal(reply))
        except (OSError, ConnectionError, ValueError):
            return

    def close(self) -> None:
        self._running = False
        try:
            self._sock.close()
        except OSError:
            pass


def json_atomic_write(path: str, obj) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
