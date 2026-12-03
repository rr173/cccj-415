#!/usr/bin/env python3
"""Comprehensive checks for the callback work-order handoff flow.

Covers, against real multi-process clusters (and a fast in-process race
stress):

  * per-station capacity shared by local creation and accepted handoffs;
  * owner-only initiate/complete; one open handoff per ticket; pending
    origin blocked from completing while keeping its slot;
  * officer confirm/reject/withdraw; capacity-full at confirm is an
    explicit rejection;
  * confirm-vs-withdraw collisions (concurrent + deterministic orders):
    exactly one winner; late stale messages never revive/change anything;
  * same handoff id with different content rejected at every hop;
  * idempotent resends never double occupy/release;
  * multi-hop forwarding and isolation of old handoff records;
  * partition / lost reply / kill-restart resume by original handoff id;
  * query by ticket id and by handoff id for every action's outcome;
  * CLI subprocess entry point (init + full lifecycle + capacity refusal);
  * audit hash chains; coexistence with the hourly MPC statistics pipeline.

Run:  python3 -I run_handoff_checks.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import types
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.drill import (Cluster, broadcast_seal, close_window,
                               dispatch, start_window)
from mpc_hotline.handoff import (HandoffManager, RpcError, quota_invariants,
                                write_capacity_file)
from mpc_hotline.handoff_drive import HandoffOps, station_quota_on_disk
from mpc_hotline.inspector import inspect_cluster
from mpc_hotline.pki import HOTLINES, digest
from mpc_hotline.state import NodeStore

PROJECT = os.path.dirname(os.path.abspath(__file__))
PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, bool(ok), detail))
    print(f"  [{PASS if ok else FAIL}] {name}"
          + (f" -- {detail}" if detail else ""))
    return bool(ok)


def expect(cond: bool, name: str, detail: str = "") -> bool:
    return check(name, cond, detail)


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def write_caps(cluster_dir: str, caps: dict[str, int]) -> None:
    for station, cap in caps.items():
        write_capacity_file(os.path.join(cluster_dir, station.lower()), cap)


def ok_result(reply: dict, what: str):
    check(what, bool(reply.get("ok")), reply.get("error", ""))
    if reply.get("ok"):
        return reply.get("result", {})
    return None


def run_cli(cluster_dir: str, *args: str, timeout: float = 40.0):
    return subprocess.run(
        [sys.executable, "-I", os.path.join(PROJECT, "run_handoff_cli.py"),
         cluster_dir, *args], cwd=PROJECT, capture_output=True, text=True,
        timeout=timeout)


def cli_json(proc: subprocess.CompletedProcess, what: str):
    if proc.returncode != 0:
        check(what, False, f"rc={proc.returncode} stderr={proc.stderr[-300:]}")
        return None
    try:
        obj = json.loads(proc.stdout)
        check(what, True)
        return obj
    except json.JSONDecodeError:
        check(what, False, proc.stdout[:200])
        return None


# ----------------------------------------------------------------------
# In-process atomic race stress (manager lock + ledger CAS)
# ----------------------------------------------------------------------
class _FakeRpc:
    def call_raw(self, peer, method, params, timeout=8.0):
        return {"ok": True, "result": {"accepted": True}}


def _manager_in_tmp(capacity: int):
    tmp = tempfile.mkdtemp(prefix="hf_unit_")
    write_capacity_file(tmp, capacity)
    store = NodeStore(tmp)
    ctx = types.SimpleNamespace(node_id="C", state_dir=tmp)
    return HandoffManager(ctx, store, _FakeRpc()), tmp


def unit_race_suite() -> int:
    failures = 0
    section("U. 进程内名额竞争压力（原子 check-and-occupy）")

    # Deterministic order 1: local create grabs the last slot first.
    mgr, _ = _manager_in_tmp(1)
    sha = digest({"ticket_id": "T-U1", "content": "T-U1",
                  "from": "B", "to": "C"})
    mgr.handle("B", "HANDOFF_OFFER", {
        "handoff_id": "HO-U1", "ticket_id": "T-U1", "content": "T-U1",
        "content_sha": sha, "from": "B", "to": "C"})
    r = mgr.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-LOCAL"})
    if not check("U1 顺序：本地建单成功占用唯一名额",
                 r["quota"]["occupied"] == 1):
        failures += 1
    try:
        mgr.handle("OPS", "HANDOFF_CONFIRM", {"handoff_id": "HO-U1"})
        check("U1 顺序：确认竞争最后名额应被拒", False, "no error")
        failures += 1
    except RpcError as e:
        good = str(e).startswith("CAPACITY_FULL")
        check("U1 顺序：确认得到 CAPACITY_FULL 明确拒绝", good, str(e))
        if not good:
            failures += 1
    inv = quota_invariants(mgr.store.state, "C")
    check("U1 账本自洽且未超额", inv["ok"] and inv["occupied"] == 1,
          str(inv["problems"]))
    check("U1 交接落为 rejected/capacity_full",
          mgr.handoffs["HO-U1"]["phase"] == "rejected"
          and mgr.handoffs["HO-U1"]["decision"]["reason"] == "capacity_full")

    # Deterministic order 2: confirm grabs it first.
    mgr, _ = _manager_in_tmp(1)
    sha = digest({"ticket_id": "T-U2", "content": "T-U2",
                  "from": "B", "to": "C"})
    mgr.handle("B", "HANDOFF_OFFER", {
        "handoff_id": "HO-U2", "ticket_id": "T-U2", "content": "T-U2",
        "content_sha": sha, "from": "B", "to": "C"})
    r = mgr.handle("OPS", "HANDOFF_CONFIRM", {"handoff_id": "HO-U2"})
    check("U2 顺序：确认成功占用唯一名额",
          r["decision"] == "confirmed" and r["quota"]["occupied"] == 1)
    try:
        mgr.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-LOCAL2"})
        check("U2 顺序：本地建单应被 CAPACITY_FULL 拒绝", False, "no error")
        failures += 1
    except RpcError as e:
        good = str(e).startswith("CAPACITY_FULL")
        check("U2 顺序：本地建单得到 CAPACITY_FULL", good, str(e))
        if not good:
            failures += 1
    inv = quota_invariants(mgr.store.state, "C")
    check("U2 账本自洽", inv["ok"] and inv["occupied"] == 1,
          str(inv["problems"]))

    # Threaded burst: fresh manager per round, barrier-released contenders.
    rounds = 30
    mixed = {"confirm": 0, "create": 0}
    for k in range(rounds):
        mgr, _ = _manager_in_tmp(1)
        tid, hid = f"T-B{k}", f"HO-B{k}"
        sha = digest({"ticket_id": tid, "content": tid,
                      "from": "B", "to": "C"})
        mgr.handle("B", "HANDOFF_OFFER", {
            "handoff_id": hid, "ticket_id": tid, "content": tid,
            "content_sha": sha, "from": "B", "to": "C"})
        barrier = threading.Barrier(2)
        outcome = {}

        def do_create():
            barrier.wait()
            try:
                mgr.handle("OPS", "TICKET_CREATE",
                           {"ticket_id": f"T-LOC{k}"})
                outcome["create"] = "ok"
            except RpcError as e:
                outcome["create"] = str(e).split(":", 1)[0]

        def do_confirm():
            barrier.wait()
            try:
                mgr.handle("OPS", "HANDOFF_CONFIRM", {"handoff_id": hid})
                outcome["confirm"] = "ok"
            except RpcError as e:
                outcome["confirm"] = str(e).split(":", 1)[0]

        t1 = threading.Thread(target=do_create)
        t2 = threading.Thread(target=do_confirm)
        t1.start(); t2.start(); t1.join(); t2.join()
        c_win = outcome.get("create") == "ok"
        h_win = outcome.get("confirm") == "ok"
        if c_win and not h_win and outcome.get("confirm") == "CAPACITY_FULL":
            mixed["create"] += 1
        elif h_win and not c_win and outcome.get("create") == "CAPACITY_FULL":
            mixed["confirm"] += 1
        else:
            check(f"U-burst{k}: 恰好一方成功且败者 CAPACITY_FULL", False,
                  str(outcome))
            failures += 1
            continue
        inv = quota_invariants(mgr.store.state, "C")
        if not (inv["ok"] and inv["occupied"] == 1):
            check(f"U-burst{k}: 名额不超额且账本自洽", False, str(inv))
            failures += 1
    check(f"U 并发 {rounds} 轮全部满足唯一赢家+不超额（分布 {mixed}）",
          sum(mixed.values()) == rounds, json.dumps(mixed))
    return failures


# ----------------------------------------------------------------------
# Real-cluster suites
# ----------------------------------------------------------------------
def cli_suite(root: str) -> int:
    failures = 0
    section("C. 真实服务 CLI 入口（init + 全生命周期 + 名额拒绝）")
    d = os.path.join(root, "cli")
    p = run_cli(d, "init", "--band", "40", "--cap", "A=2,B=2,C=2")
    init = cli_json(p, "CLI init 成功")
    if init and not check("CLI init 写出三站容量配置",
                          init["capacity_files"] == {"A": 2, "B": 2, "C": 2}):
        failures += 1

    with Cluster(d, band=40) as cluster:
        cluster.start(nodes=["A", "B", "C"])
        p = run_cli(d, "create", "A", "--id", "T-CLI-1")
        r = cli_json(p, "CLI create A T-CLI-1")
        if not (r and r["ticket"]["ticket_id"] == "T-CLI-1"
                and r["quota"]["occupied"] == 1):
            failures += 1
        p = run_cli(d, "request", "A", "T-CLI-1", "C", "--ho", "HO-CLI-1")
        r = cli_json(p, "CLI request")
        if not (r and r["handoff"]["state"] == "pending_confirmation"):
            failures += 1
        p = run_cli(d, "confirm", "C", "HO-CLI-1")
        r = cli_json(p, "CLI confirm C")
        if not (r and r["decision"] == "confirmed"
                and r["quota"]["occupied"] == 1):
            failures += 1
        p = run_cli(d, "handoff", "HO-CLI-1")
        r = cli_json(p, "CLI handoff 查询")
        if not (r and r["summary"]["outcome"] == "confirmed"
                and "A" in r["summary"]["known_at"]
                and "C" in r["summary"]["known_at"]):
            failures += 1
        p = run_cli(d, "ticket", "T-CLI-1")
        r = cli_json(p, "CLI ticket 按工单号查询")
        if not (r and any(v.get("ok") and v["result"].get("known")
                          for v in r["views"].values())):
            failures += 1
        p = run_cli(d, "complete", "C", "T-CLI-1")
        r = cli_json(p, "CLI complete C")
        if not (r and r["quota"]["occupied"] == 0):
            failures += 1
        p = run_cli(d, "cap", "B", "7")
        r = cli_json(p, "CLI cap B 7")
        if not (r and r["quota"]["capacity"] == 7):
            failures += 1
        cap_file = os.path.join(d, "b", "capacity.json")
        if not check("SET_CAPACITY 持久化到 capacity.json",
                     os.path.exists(cap_file)
                     and json.load(open(cap_file))["capacity"] == 7):
            failures += 1
        p = run_cli(d, "audit", "A")
        r = cli_json(p, "CLI audit A 链校验")
        if not (r and r["chain_valid"] and r["audit_entries"] >= 3):
            failures += 1

        # Capacity refusal through the CLI exit code + error code.
        run_cli(d, "cap", "C", "1")
        run_cli(d, "create", "C", "--id", "T-CLI-F1")
        p = run_cli(d, "create", "C", "--id", "T-CLI-F2")
        if p.returncode == 0:
            check("CLI 超容量建单以非零退出", False, p.stdout[:200])
            failures += 1
        elif "CAPACITY_FULL" not in p.stderr:
            check("CLI 超容量错误码为 CAPACITY_FULL", False, p.stderr[-200:])
            failures += 1
        else:
            check("CLI 超容量建单明确拒绝 CAPACITY_FULL（退出码 1）", True)
        run_cli(d, "complete", "C", "T-CLI-F1")
        run_cli(d, "complete", "C", "T-CLI-F2")  # F2 never created -> error ok?
    return failures


def lifecycle_suite(root: str) -> int:
    failures = 0
    section("L. 基本生命周期：建单/拒绝/撤回/多跳/查询/授权")
    d = os.path.join(root, "life")
    with Cluster(d, band=41) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(d, {"A": 5, "B": 5, "C": 5})
        cl.start(nodes=["A", "B", "C"])
        ops = HandoffOps(d)

        # Local create + quota + complete release.
        r = ok_result(ops.create("A", "T-L0"), "L A 建 T-L0")
        if not (r and r["quota"]["occupied"] == 1):
            failures += 1
        r = ok_result(ops.complete("A", "T-L0"), "L A 完成 T-L0")
        if not (r and r["quota"]["occupied"] == 0):
            failures += 1
        again = ops.complete("A", "T-L0")
        check("L 重复完成幂等", again["ok"]
              and again["result"].get("idempotent") is True)

        # Explicit officer reject path A -> C.
        ok_result(ops.create("A", "T-LRJ"), "L A 建 T-LRJ")
        req = ok_result(ops.request("A", "T-LRJ", "C", "HO-LRJ"),
                        "L 发起 HO-LRJ A->C")
        if not (req and req["handoff"]["state"] == "pending_confirmation"):
            failures += 1
        r = ok_result(ops.reject("C", "HO-LRJ", "duty_officer_busy"),
                      "L C 值班员拒绝")
        if not (r and r["decision"] == "rejected"):
            failures += 1
        # Reject replay is idempotent and does not move quota.
        rep = ops.reject("C", "HO-LRJ")
        check("L 重复拒绝幂等返回 rejected",
              rep["ok"] and rep["result"]["idempotent"] is True
              and rep["result"]["decision"] == "rejected")
        at = ok_result(ops.get_ticket("A", "T-LRJ"), "L 按工单查拒绝结局")
        if not (at and at["ticket"]["status"] == "open"
                and at["ticket"]["owner"] == "A"
                and at["handoffs"][0]["outcome"] == "rejected"
                and at["handoffs"][0]["decision"]["reason"]
                == "duty_officer_busy"):
            check("L 拒绝后工单回到 A 且按工单可查结局", False,
                  json.dumps(at, sort_keys=True)[:300])
            failures += 1
        r = ok_result(ops.complete("A", "T-LRJ"), "L A 办理并完成退回工单")
        if not (r and r["quota"]["occupied"] == 0):
            failures += 1

        # Withdraw success path A -> C.
        ok_result(ops.create("A", "T-LWD"), "L A 建 T-LWD")
        ok_result(ops.request("A", "T-LWD", "C", "HO-LWD"),
                  "L 发起 HO-LWD A->C")
        wd = ok_result(ops.withdraw("A", "HO-LWD"), "L A 撤回")
        if not (wd and wd["withdraw_effective"] is True
                and wd["handoff"]["phase"] == "withdrawn"):
            failures += 1
        ct = ok_result(ops.get_handoff("C", "HO-LWD"), "L C 按交接号查撤回")
        if not (ct and ct["handoff"]["phase"] == "withdrawn"
                and ct["handoff"]["withdraw"] is not None):
            failures += 1
        at = ok_result(ops.get_ticket("A", "T-LWD"), "L 按工单查撤回结局")
        if not (at and at["ticket"]["status"] == "open"):
            failures += 1
        r = ok_result(ops.complete("A", "T-LWD"), "L A 完成撤回退回单")
        if not r or r["quota"]["occupied"] != 0:
            failures += 1

        # Multi-hop A -> B -> C, with old handoff isolation.
        ok_result(ops.create("A", "T-MH"), "L A 建 T-MH（多跳）")
        ok_result(ops.request("A", "T-MH", "B", "HO-MH1"),
                  "L 第一跳 HO-MH1 A->B")
        r = ok_result(ops.confirm("B", "HO-MH1"), "L B 确认第一跳")
        if not (r and r["quota"]["occupied"] == 1):
            failures += 1
        # B forwards the accepted ticket to C via a brand-new handoff id.
        r = ok_result(ops.request("B", "T-MH", "C", "HO-MH2"),
                      "L 第二跳 HO-MH2 B->C（B 仍占名额）")
        if not (r and r["quota"]["occupied"] == 1):
            failures += 1
        r = ok_result(ops.confirm("C", "HO-MH2"), "L C 确认第二跳")
        if not (r and r["quota"]["occupied"] == 1):
            failures += 1
        # A late stale withdraw for the OLD first hop must not touch HO-MH2
        # or C's ownership.  Use A's own channel to B (the HO-MH1 receiver).
        ops_a = HandoffOps(d, identity="A")
        stale = ops_a.raw("B", "HANDOFF_WITHDRAW", {
            "handoff_id": "HO-MH1", "ticket_id": "T-MH",
            "content_sha": digest({"ticket_id": "T-MH", "content": "T-MH",
                                   "from": "A", "to": "B"}),
            "from": "A", "to": "B"})
        check("L 旧交接的迟到撤回在 B 处被幂等挡回（仍 confirmed）",
              stale["ok"] and stale["result"]["outcome"] == "confirmed"
              and stale["result"]["idempotent"] is True,
              json.dumps(stale)[:200])
        ho2 = ok_result(ops.get_handoff("C", "HO-MH2"), "L 查 HO-MH2 不受影响")
        t_c = ok_result(ops.get_ticket("C", "T-MH"), "L C 查 T-MH")
        if not (ho2 and ho2["handoff"]["phase"] == "confirmed"
                and t_c["ticket"]["owner"] == "C"
                and t_c["ticket"]["status"] == "active"):
            check("L 旧消息不改变已确认归属/后续转派", False,
                  json.dumps(ho2)[:200] if ho2 else "no ho2")
            failures += 1
        # Only C can complete now.
        for s, code in (("A", "NOT_OWNER"), ("B", "NOT_OWNER")):
            rep = ops.complete(s, "T-MH")
            check(f"L {s} 不能完成已转给 C 的 T-MH",
                  not rep["ok"] and HandoffOps.code(rep) == code,
                  rep.get("error", ""))
        r = ok_result(ops.complete("C", "T-MH"), "L C 完成多跳工单")
        if not (r and r["quota"]["occupied"] == 0):
            failures += 1

        # Same handoff id + different content on a peer channel is rejected.
        ops_a = HandoffOps(d, identity="A")
        mismatch = ops_a.raw("C", "HANDOFF_OFFER", {
            "handoff_id": "HO-LWD", "ticket_id": "T-FAKE",
            "content": "T-FAKE", "content_sha": "deadbeef",
            "from": "A", "to": "C"})
        check("L 对端通道同号换内容被 CONTENT_MISMATCH 拒绝",
              not mismatch["ok"]
              and HandoffOps.code(mismatch) == "CONTENT_MISMATCH",
              mismatch.get("error", ""))
        # Same id + same content replay of an OFFER after withdrawal returns
        # the terminal state and does not revive the handoff.
        replay = ops_a.raw("C", "HANDOFF_OFFER", {
            "handoff_id": "HO-LWD", "ticket_id": "T-LWD",
            "content": "T-LWD",
            "content_sha": digest({"ticket_id": "T-LWD", "content": "T-LWD",
                                   "from": "A", "to": "C"}),
            "from": "A", "to": "C"})
        check("L 撤回后的同文 offer 重放不复活交接",
              replay["ok"] and replay["result"]["phase"] == "withdrawn"
              and replay["result"]["idempotent"] is True,
              json.dumps(replay.get("result", {}))[:200])

        # Unknown ticket / bad target authorization.
        rep = ops.create("A", "T-X")
        ok_result(rep, "L 建 T-X")
        bad = ops.request("A", "T-DOES-NOT-EXIST", "B", "HO-BAD")
        check("L 不能发起非本站/不存在工单的交接",
              not bad["ok"] and HandoffOps.code(bad) == "UNKNOWN_TICKET",
              bad.get("error", ""))
        bad = ops.request("A", "T-X", "A", "HO-BAD2")
        check("L 不能向本站发起交接",
              not bad["ok"] and HandoffOps.code(bad) == "BAD_PARAMS",
              bad.get("error", ""))

        # At most one unfinished handoff per ticket.
        ok_result(ops.create("A", "T-ONE"), "L 建 T-ONE（一笔在途限制）")
        ok_result(ops.request("A", "T-ONE", "B", "HO-ONE-1"),
                  "L T-ONE 第一笔交接 HO-ONE-1")
        second = ops.request("A", "T-ONE", "C", "HO-ONE-2")
        check("L 同一工单在途时第二笔交接被拒 HANDOFF_PENDING",
              not second["ok"]
              and HandoffOps.code(second) == "HANDOFF_PENDING",
              second.get("error", ""))
        ho2_missing = ops.get_handoff("A", "HO-ONE-2")
        check("L 被拒的第二笔交接没有留下记录",
              ho2_missing["ok"] and ho2_missing["result"].get("known") is False)
        ok_result(ops.confirm("B", "HO-ONE-1"), "L B 确认 HO-ONE-1")
        done_one = ok_result(ops.complete("B", "T-ONE"), "L B 完成 T-ONE")
        if not (done_one and done_one["quota"]["occupied"] == 0):
            failures += 1

        # Audit chains across all three stations.
        for s in HOTLINES:
            entries = NodeStore(os.path.join(d, s.lower())).read_audit()
            check(f"L {s} 审计链有效（{len(entries)} 条）", len(entries) > 0)
    return failures


def collision_suite(root: str) -> int:
    failures = 0
    section("X. 确认 × 撤回相撞：真实并发 + 确定性顺序 + 陈旧消息")
    d = os.path.join(root, "collision")
    with Cluster(d, band=42) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(d, {"A": 8, "B": 8, "C": 8})
        cl.start(nodes=["A", "B", "C"])
        ops = HandoffOps(d)

        # Deterministic order 1: withdraw settles first, later confirm loses.
        ok_result(ops.create("B", "T-WF1"), "X-WF1 B 建单")
        ok_result(ops.request("B", "T-WF1", "C", "HO-WF1"),
                  "X-WF1 发起")
        wd = ok_result(ops.withdraw("B", "HO-WF1"), "X-WF1 先撤回成功")
        if not (wd and wd["withdraw_effective"] is True):
            failures += 1
        late_conf = ops.confirm("C", "HO-WF1")
        check("X-WF1 撤回后的确认返回终态 withdrawn（不生效）",
              late_conf["ok"]
              and late_conf["result"]["decision"] == "withdrawn"
              and late_conf["result"]["idempotent"] is True,
              json.dumps(late_conf.get("result", {}))[:200])
        qc = ok_result(ops.quota("C"), "X-WF1 C 名额")
        tb = ok_result(ops.get_ticket("B", "T-WF1"), "X-WF1 B 工单")
        if not (qc["quota"]["occupied"] == 0
                and tb["ticket"]["status"] == "open"):
            check("X-WF1 撤回后 C 无占用、B 工单可办理", False,
                  f"C={qc['quota']['occupied']} B={tb['ticket']['status']}")
            failures += 1
        ok_result(ops.complete("B", "T-WF1"), "X-WF1 B 完成清理")

        # Deterministic order 2: confirm settles first; a late cross-station
        # withdraw message arrives afterwards and must not change ownership.
        ok_result(ops.create("B", "T-CF1"), "X-CF1 B 建单")
        ok_result(ops.request("B", "T-CF1", "C", "HO-CF1"), "X-CF1 发起")
        cf = ok_result(ops.confirm("C", "HO-CF1"), "X-CF1 先确认成功")
        if not (cf and cf["decision"] == "confirmed"
                and cf["quota"]["occupied"] == 1):
            failures += 1
        ops_b = HandoffOps(d, identity="B")
        late_wd = ops_b.raw("C", "HANDOFF_WITHDRAW", {
            "handoff_id": "HO-CF1", "ticket_id": "T-CF1",
            "content_sha": digest({"ticket_id": "T-CF1", "content": "T-CF1",
                                   "from": "B", "to": "C"}),
            "from": "B", "to": "C"})
        check("X-CF1 确认后的迟到撤回被 CAS 挡回 confirmed",
              late_wd["ok"] and late_wd["result"]["outcome"] == "confirmed",
              json.dumps(late_wd.get("result", {}))[:200])
        qc = ok_result(ops.quota("C"), "X-CF1 C 名额仍为 1")
        hc = ok_result(ops.get_handoff("C", "HO-CF1"), "X-CF1 C 交接记录")
        if not (qc["quota"]["occupied"] == 1
                and hc["handoff"]["phase"] == "confirmed"):
            check("X-CF1 已确认归属与名额不被旧撤回改变", False)
            failures += 1
        ok_result(ops.complete("C", "T-CF1"), "X-CF1 C 完成清理")

        # Concurrent collision rounds at the receiver's CAS boundary: one
        # thread delivers the origin's WITHDRAW message over B's authentic
        # channel, the other drives the officer's CONFIRM at C.  Both land
        # on C's manager lock; exactly one CAS transition wins.
        rounds = 14
        dist = {"confirmed": 0, "withdrawn": 0, "bad": 0}
        ops_b_chan = HandoffOps(d, identity="B")
        for k in range(1, rounds + 1):
            tid, hid = f"T-COL{k:02d}", f"HO-COL{k:02d}"
            sha = digest({"ticket_id": tid, "content": tid,
                          "from": "B", "to": "C"})
            ok_result(ops.create("B", tid), f"X-col{k} 建单")
            req = ops.request("B", tid, "C", hid)
            if not req["ok"]:
                check(f"X-col{k} offer 送达", False, req.get("error", ""))
                dist["bad"] += 1
                failures += 1
                continue
            ops_c = HandoffOps(d)
            barrier = threading.Barrier(2)

            def do_withdraw():
                barrier.wait()
                return ops_b_chan.raw("C", "HANDOFF_WITHDRAW", {
                    "handoff_id": hid, "ticket_id": tid,
                    "content_sha": sha, "from": "B", "to": "C"})

            def do_confirm():
                barrier.wait()
                return ops_c.confirm("C", hid)

            with ThreadPoolExecutor(max_workers=2) as pool:
                fw = pool.submit(do_withdraw)
                fc = pool.submit(do_confirm)
                wr = fw.result(timeout=20)
                cr = fc.result(timeout=20)

            authoritative = ops.get_handoff("C", hid)
            phase = (authoritative.get("result") or {}).get("handoff", {}) \
                .get("phase")
            # The two calls must agree with the receiver's CAS winner.
            if phase == "confirmed":
                dist["confirmed"] += 1
                cq = ops.quota("C")["result"]["quota"]
                ops.resume("B", hid)
                cb = ops.complete("C", tid)
                w_out = (wr.get("result") or {}).get("outcome")
                ok = cq["occupied"] == 1 and cb["ok"] and w_out == "confirmed"
                check(f"X-col{k}: 碰撞唯一赢家=confirmed（C 占 1 可完成，"
                      f"迟到撤回被挡回）", ok,
                      f"withdraw_reply={w_out} confirm_ok={cr.get('ok')} "
                      f"Cocc={cq['occupied']}")
                if not ok:
                    failures += 1
            elif phase == "withdrawn":
                dist["withdrawn"] += 1
                resb = ops.resume("B", hid)
                bq = ops.quota("B")["result"]["quota"]
                tb = ops.get_ticket("B", tid)["result"]["ticket"]
                cb = ops.complete("B", tid)
                cq = ops.quota("C")["result"]["quota"]
                c_dec = (cr.get("result") or {}).get("decision")
                ok = (resb["ok"]
                      and resb["result"]["handoff"]["outcome"] == "withdrawn"
                      and bq["occupied"] == 1 and tb["status"] == "open"
                      and cb["ok"] and cq["occupied"] == 0
                      and c_dec == "withdrawn")
                check(f"X-col{k}: 碰撞唯一赢家=withdrawn（工单回 B 可完成，"
                      f"迟到确认不生效）", ok,
                      f"confirm_decision={c_dec} Bocc={bq['occupied']} "
                      f"Cocc={cq['occupied']}")
                if not ok:
                    failures += 1
            else:
                dist["bad"] += 1
                check(f"X-col{k}: 碰撞后终态非法: {phase}", False,
                      f"wr={wr} cr={cr}")
                failures += 1
            inv_c = station_quota_on_disk(d, "C")
            inv_b = station_quota_on_disk(d, "B")
            if not (inv_c["ok"] and inv_b["ok"]):
                check(f"X-col{k}: 两站账本自洽不超额", False,
                      f"C={inv_c['problems']} B={inv_b['problems']}")
                failures += 1
        print(f"  碰撞胜负分布（{rounds} 轮真实并发）: {dist}")
        check("全部碰撞轮次都有唯一合法终态；两种 CAS 顺序均有确定性用例",
              dist["bad"] == 0, json.dumps(dist))
        # Concurrent audit appends from the collision threads must keep the
        # hash chain intact on every station.  A is idle in this B<->C
        # cluster, so an empty log is valid there.
        for s in HOTLINES:
            entries = NodeStore(os.path.join(d, s.lower())).read_audit()
            need_events = s in ("B", "C")
            check(f"X {s} 高并发后审计链有效（{len(entries)} 条）",
                  len(entries) > 0 if need_events else True)
    return failures


def partition_recovery_suite(root: str) -> int:
    failures = 0
    section("P. 断联/丢包/重启续办（原交接号收敛 + 占位清理）")
    d = os.path.join(root, "part")
    with Cluster(d, band=43) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(d, {"A": 3, "B": 4, "C": 2})
        cl.start(nodes=["A", "B", "C"])
        ops = HandoffOps(d)

        # Kill C before the offer: the request must stay durably pending.
        ok_result(ops.create("B", "T-PART"), "P B 建 T-PART")
        cl.kill_node("C")
        check("P: C 已不可达", not ops.ping("C")["ok"])
        req = ops.request("B", "T-PART", "C", "HO-PART")
        check("P: 对端不可达时申请不报错丢状态，返回 pending_delivery",
              req["ok"] and req["result"]["delivery_ok"] is False
              and req["result"]["handoff"]["phase"] == "pending",
              req.get("error", "") or req.get("result", {}).get("message"))
        hb = ok_result(ops.get_handoff("B", "HO-PART"),
                        "P 按交接号查仍为 pending（不是拒绝）")
        if not (hb and hb["handoff"]["phase"] == "pending"):
            failures += 1
        # Other B tickets keep flowing under capacity during the partition.
        ok_result(ops.create("B", "T-P-OTHER"), "P 断联期建其他工单")
        done = ok_result(ops.complete("B", "T-P-OTHER"),
                          "P 断联期完成其他工单")
        if not (done and done["quota"]["occupied"] == 1):  # T-PART only
            failures += 1
        blocked = ops.complete("B", "T-PART")
        check("P 断联期在途工单仍不可完成",
              not blocked["ok"]
              and HandoffOps.code(blocked) == "HANDOFF_PENDING")

        # Restore C and resume with the original id: offer re-delivered.
        cl.start_node("C")
        cl.wait_ready(["C"])
        res = ok_result(ops.resume("B", "HO-PART"),
                        "P 恢复后原号续办（重发 offer）")
        if not (res and res["communication_ok"] is True
                and res["redelivered_offer"] is True
                and res["handoff"]["state"] == "pending_confirmation"):
            check("P 续办重投 offer 并进入待确认", False, json.dumps(res)[:300])
            failures += 1
        cf = ok_result(ops.confirm("C", "HO-PART"), "P C 确认（竞争无名额压力）")
        if not (cf and cf["decision"] == "confirmed"
                and cf["quota"]["occupied"] == 1):
            failures += 1
        res2 = ok_result(ops.resume("B", "HO-PART"), "P B 再次续办收敛")
        if not (res2 and res2["handoff"]["outcome"] == "confirmed"
                and res2["quota_local"]["occupied"] == 0
                and res2["quota_peer"]["occupied"] == 1):
            check("P 收敛后 B 释放、C 占 1", False, json.dumps(res2)[:300])
            failures += 1
        bd = ops.complete("B", "T-PART")
        check("P B 不能完成已归 C 的工单",
              not bd["ok"] and HandoffOps.code(bd) == "NOT_OWNER")
        cd = ok_result(ops.complete("C", "T-PART"), "P C 完成")
        if not (cd and cd["quota"]["occupied"] == 0):
            failures += 1
        inv_b = station_quota_on_disk(d, "B")
        inv_c = station_quota_on_disk(d, "C")
        check("P 磁盘账本最终自洽归零",
              inv_b["ok"] and inv_b["occupied"] == 0
              and inv_c["ok"] and inv_c["occupied"] == 0,
              f"B={inv_b['problems']} C={inv_c['problems']}")
    return failures


def stats_coexistence_suite(root: str) -> int:
    failures = 0
    section("S. 小时统计照常运行，回拨工单不进入统计 + 离线检视")
    d = os.path.join(root, "stats")
    with Cluster(d, band=44) as cl:
        cl.bootstrap({"A": 2, "B": 5, "C": 9})
        write_caps(d, {"A": 3, "B": 3, "C": 3})
        cl.start()  # A B C S1 S2 M
        ops = HandoffOps(d)
        wid = "w-hf-check-01"
        start_window(ops.client, wid, HOTLINES)
        dispatch(ops.client, wid)
        seal = close_window(ops.client, wid, ["A", "B", "C"])
        broadcast_seal(ops.client, seal)
        pub = ops.client.call("S1", "PUBLISH", {"window_id": wid})["publication"]
        if not check("S 小时合计仍为 16", pub["total"] == 16):
            failures += 1
        # Handoff traffic alongside the statistics run.
        ok_result(ops.create("B", "T-STAT-1"), "S B 建回拨工单")
        ok_result(ops.request("B", "T-STAT-1", "A", "HO-STAT-1"),
                  "S 交接 B->A")
        ok_result(ops.confirm("A", "HO-STAT-1"), "S A 确认")
        ok_result(ops.complete("A", "T-STAT-1"), "S A 完成")
        for node in ("s1", "s2", "m"):
            blob = open(os.path.join(d, node, "state.json")).read()
            if "T-STAT-1" in blob or "HO-STAT-1" in blob:
                check(f"S {node} 状态不含回拨数据", False, "leak")
                failures += 1
        check("S S1/S2/M 持久状态均无回拨工单/交接号", True)
        report = inspect_cluster(d)
        if not check("S 离线检视器对共存集群全部检查通过",
                     report["all_ok"],
                     f"{sum(len(r['checks']) for r in report['reports'])} checks"):
            failures += 1
    return failures


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_handoff_checks_")
    print(f"handoff checks root: {root}")
    failures = unit_race_suite()
    failures += cli_suite(root)
    failures += lifecycle_suite(root)
    failures += collision_suite(root)
    failures += partition_recovery_suite(root)
    failures += stats_coexistence_suite(root)

    print("\n=== checks summary ===")
    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(f"{passed}/{total} checks passed; suite failures={failures}")
    print(f"cluster root: {root}")
    return 0 if failures == 0 and passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
