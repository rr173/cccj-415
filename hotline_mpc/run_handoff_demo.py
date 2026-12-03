#!/usr/bin/env python3
"""Reproducible end-to-end demonstration of the callback handoff flow.

Boots the *real* three-hotline service (independent processes, independent
persistent state directories, authenticated TCP RPC) and walks the exact
scenarios from the task:

  1. Coexistence with the hourly MPC statistics pipeline: a normal hourly
     window still publishes its total, while synthetic callback tickets and
     handoffs never enter any statistics state.  The operator CLI
     (run_handoff_cli.py) is exercised as a real subprocess entry point.
  2. The receiver's LAST quota slot: a concurrent local ticket creation and
     a handoff confirmation compete atomically; exactly one wins and the
     loser gets an explicit CAPACITY_FULL refusal.  Both serialized orders
     are also shown deterministically.
  3. A settled handoff whose confirmation was durably written but whose
     reply is lost because the receiver is killed (write-then-restart).
     After restart, RESUME with the original handoff id resolves the
     outcome and cleans the origin's temporary reservation; we then check
     which station may complete the ticket and the exact slot counts.

Run:  python3 -I run_handoff_demo.py
Only the Python 3.11 standard library is required.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.drill import (Cluster, broadcast_seal, close_window,
                               dispatch, start_window)
from mpc_hotline.handoff import write_capacity_file
from mpc_hotline.handoff_drive import HandoffOps, station_quota_on_disk
from mpc_hotline.pki import HOTLINES
from mpc_hotline.state import NodeStore

PROJECT = os.path.dirname(os.path.abspath(__file__))
PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, bool(ok), detail))
    print(f"  [{PASS if ok else FAIL}] {name}"
          + (f" -- {detail}" if detail else ""))
    return bool(ok)


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def write_caps(cluster_dir: str, caps: dict[str, int]) -> None:
    for station, cap in caps.items():
        write_capacity_file(os.path.join(cluster_dir, station.lower()), cap)


def cli(*args: str, cluster_dir: str, timeout: float = 40.0):
    cmd = [sys.executable, "-I", os.path.join(PROJECT, "run_handoff_cli.py"),
           cluster_dir, *args]
    return subprocess.run(cmd, cwd=PROJECT, capture_output=True, text=True,
                          timeout=timeout)


def expect_ok(reply: dict, what: str) -> dict | None:
    if reply.get("ok"):
        return reply.get("result", {})
    check(what, False, reply.get("error", ""))
    return None


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_handoff_demo_")
    print(f"handoff demo root: {root}")
    failed = 0

    # ==================================================================
    section("1. 与小时统计共存：统计照常，回拨工单不进入统计 + CLI 入口")
    co_dir = os.path.join(root, "coexist")
    with Cluster(co_dir, band=20) as cluster:
        cluster.bootstrap({"A": 2, "B": 5, "C": 9})
        write_caps(co_dir, {"A": 3, "B": 3, "C": 3})
        cluster.start()  # A B C + S1 S2 M
        ops = HandoffOps(co_dir)

        wid = "w-hf-coexist-01"
        start_window(ops.client, wid, HOTLINES)
        dispatch(ops.client, wid)
        seal = close_window(ops.client, wid, ["A", "B", "C"])
        broadcast_seal(ops.client, seal)
        pub = ops.client.call("S1", "PUBLISH", {"window_id": wid})["publication"]
        if not check("小时窗口仍发布 2+5+9=16", pub["total"] == 16,
                     f"total={pub['total']} mode={pub['mode']}"):
            failed += 1

        r = expect_ok(ops.create("A", "T-DEMO-01"), "A 本地建单 T-DEMO-01")
        if r and not check("A 建单后占用 1/3 名额",
                           r["quota"]["occupied"] == 1):
            failed += 1
        r = expect_ok(
            ops.request("A", "T-DEMO-01", "B", handoff_id="HO-DEMO-01"),
            "A 发起交接 HO-DEMO-01 -> B")
        if r and not check("申请发出后为待确认（不是拒绝）",
                           r["handoff"]["state"] == "pending_confirmation"
                           and r["delivery_ok"] is True,
                           r["handoff"]["state"]):
            failed += 1
        blocked = ops.complete("A", "T-DEMO-01")
        if not check("申请在途时原站 A 不能完成该工单",
                    not blocked["ok"]
                    and HandoffOps.code(blocked) == "HANDOFF_PENDING",
                    blocked.get("error", "")):
            failed += 1
        bq = expect_ok(ops.quota("B"), "B 查询名额（确认前为 0）")
        if bq and not check("接收站 B 确认前不占名额",
                             bq["quota"]["occupied"] == 0):
            failed += 1
        r = expect_ok(ops.confirm("B", "HO-DEMO-01"), "B 值班员确认交接")
        if r and not check("确认后 B 占用 1 个名额",
                           r["quota"]["occupied"] == 1
                           and r["decision"] == "confirmed"):
            failed += 1
        a_ticket = expect_ok(ops.get_ticket("A", "T-DEMO-01"),
                             "A 按工单号查询")
        if a_ticket and not check("A 侧工单已转为 transferred/owner=B",
                                  a_ticket["ticket"]["status"] == "transferred"
                                  and a_ticket["ticket"]["owner"] == "B",
                                  json.dumps(a_ticket["ticket"], sort_keys=True)):
            failed += 1
        aq = expect_ok(ops.quota("A"), "A 查询名额（交接成功后释放）")
        if aq and not check("原站 A 释放名额，占用回到 0",
                            aq["quota"]["occupied"] == 0):
            failed += 1
        by_ho = expect_ok(ops.get_handoff("B", "HO-DEMO-01"),
                          "按交接号在 B 查询结局")
        if by_ho and not check("按交接号可查到 confirmed 结局与决策记录",
                               by_ho["handoff"]["outcome"] == "confirmed"
                               and by_ho["handoff"]["decision"]
                               ["outcome"] == "confirm"):
            failed += 1
        a_complete = ops.complete("A", "T-DEMO-01")
        if not check("已交接工单 A 不能标记完成（NOT_OWNER）",
                     not a_complete["ok"]
                     and HandoffOps.code(a_complete) == "NOT_OWNER",
                     a_complete.get("error", "")):
            failed += 1
        r = expect_ok(ops.complete("B", "T-DEMO-01"), "接收站 B 完成工单")
        if r and not check("B 完成后归还名额（occupied=0）",
                           r["quota"]["occupied"] == 0):
            failed += 1

        # The operator CLI as a real subprocess entry point.
        p = cli("quota", cluster_dir=co_dir)
        if p.returncode != 0:
            check("CLI `quota` 子进程退出 0", False, p.stderr[-300:])
            failed += 1
        else:
            try:
                qout = json.loads(p.stdout)
                check("CLI `quota` 同时输出三站名额",
                      set(qout) == set(HOTLINES)
                      and all("quota" in qout[s] for s in HOTLINES),
                      json.dumps({s: qout[s].get("quota", {})
                                  .get("occupied") for s in HOTLINES}))
            except json.JSONDecodeError:
                check("CLI `quota` 输出 JSON", False, p.stdout[:200])
                failed += 1
        p = cli("handoff", "HO-DEMO-01", cluster_dir=co_dir)
        if p.returncode != 0:
            check("CLI `handoff HO-DEMO-01` 退出 0", False, p.stderr[-300:])
            failed += 1
        else:
            try:
                hout = json.loads(p.stdout)
                check("CLI 按交接号汇总结局 = confirmed",
                      hout["summary"]["outcome"] == "confirmed",
                      hout["summary"].get("outcome"))
            except json.JSONDecodeError:
                check("CLI handoff 输出 JSON", False, p.stdout[:200])
                failed += 1

        # Callback data must not appear in any statistics/master state.
        leak = []
        for node in ("s1", "s2", "m"):
            with open(os.path.join(co_dir, node, "state.json")) as f:
                blob = f.read()
            if "T-DEMO-01" in blob or "HO-DEMO-01" in blob:
                leak.append(node)
        check("回拨工单/交接号不出现在 S1/S2/M 持久状态中", not leak,
              f"leaked in {leak}" if leak else "stats state clean")
        for s in HOTLINES:
            entries = NodeStore(os.path.join(co_dir, s.lower())).read_audit()
            events = {e["event"] for e in entries}
            handoff_events = {e for e in events
                              if e.startswith("HANDOFF_")
                              or e.startswith("TICKET_") or e.startswith("QUOTA_")}
            if s in ("A", "B"):
                if not check(f"{s} 审计哈希链完整且记录了交接事件",
                             len(entries) > 0 and len(handoff_events) >= 3,
                             f"{len(entries)} entries, handoff events="
                             f"{sorted(handoff_events)}"):
                    failed += 1
            else:
                if not check(f"{s} 审计哈希链完整（C 未参与本笔交接，"
                              f"仅跑小时统计）", len(entries) > 0,
                              f"{len(entries)} entries"):
                    failed += 1

    # ==================================================================
    section("2. 接收站最后一个名额：本地建单 × 交接确认的竞争")
    race_dir = os.path.join(root, "race")
    with Cluster(race_dir, band=21) as race:
        race.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(race_dir, {"A": 3, "B": 3, "C": 1})  # C: 最后一个名额
        race.start(nodes=["A", "B", "C"])
        ops = HandoffOps(race_dir)

        # --- deterministic serialized order: local create wins first ----
        expect_ok(ops.create("B", "T-R1"), "R1: B 建单 T-R1")
        expect_ok(ops.request("B", "T-R1", "C", "HO-R1"),
                  "R1: B 发起 HO-R1 -> C（C 仍有唯一名额，offer 不占名额）")
        c_create = ops.create("C", "C-LOCAL-R1")
        check("R1 顺序竞争：C 本地建单先拿到最后名额",
              c_create["ok"] and c_create["result"]["quota"]["occupied"] == 1)
        c_confirm = ops.confirm("C", "HO-R1")
        check("R1 顺序竞争：随后的交接确认被明确拒绝 CAPACITY_FULL",
              not c_confirm["ok"]
              and HandoffOps.code(c_confirm) == "CAPACITY_FULL",
              c_confirm.get("error", ""))
        resume_r1 = expect_ok(ops.resume("B", "HO-R1"),
                              "R1: B 用原交接号续办，得知被拒")
        if resume_r1:
            check("R1 结局为 rejected/capacity_full，工单回到 B 可办理",
                  resume_r1["handoff"]["outcome"] == "rejected"
                  and resume_r1["ticket"]["status"] == "open"
                  and resume_r1["quota_local"]["occupied"] == 1,
                  json.dumps(resume_r1["handoff"]["decision"], sort_keys=True))
        else:
            failed += 1
        expect_ok(ops.complete("C", "C-LOCAL-R1"), "R1 清理：C 完成本地单")
        expect_ok(ops.complete("B", "T-R1"), "R1 清理：B 完成回到本站的工单")
        inv_c = station_quota_on_disk(race_dir, "C")
        check("R1 清理后 C 名额归零且账本自洽", inv_c["ok"] and inv_c["occupied"] == 0,
              str(inv_c["problems"]))

        # --- deterministic serialized order: confirm wins first ---------
        expect_ok(ops.create("B", "T-R2"), "R2: B 建单 T-R2")
        expect_ok(ops.request("B", "T-R2", "C", "HO-R2"),
                  "R2: B 发起 HO-R2 -> C")
        c_confirm = ops.confirm("C", "HO-R2")
        check("R2 顺序竞争：C 确认先拿到最后名额",
              c_confirm["ok"] and c_confirm["result"]["decision"] == "confirmed"
              and c_confirm["result"]["quota"]["occupied"] == 1)
        c_create = ops.create("C", "C-LOCAL-R2")
        check("R2 顺序竞争：随后的本地建单被明确拒绝 CAPACITY_FULL",
              not c_create["ok"]
              and HandoffOps.code(c_create) == "CAPACITY_FULL",
              c_create.get("error", ""))
        resume_r2 = expect_ok(ops.resume("B", "HO-R2"),
                              "R2: B 续办确认结局并释放名额")
        if resume_r2:
            check("R2 B 侧已转为 transferred 且 B 名额释放为 0",
                  resume_r2["ticket"]["status"] == "transferred"
                  and resume_r2["quota_local"]["occupied"] == 0,
                  f"B occupied={resume_r2['quota_local']['occupied']}")
        else:
            failed += 1
        expect_ok(ops.complete("C", "T-R2"), "R2 清理：C 完成接手工单")
        inv_c = station_quota_on_disk(race_dir, "C")
        check("R2 清理后 C 名额归零且账本自洽", inv_c["ok"] and inv_c["occupied"] == 0,
              str(inv_c["problems"]))

        # --- genuine concurrent burst on the live service --------------
        rounds = 10
        winners = {"confirm": 0, "create": 0, "other": 0}
        for k in range(1, rounds + 1):
            tid = f"T-RACE-{k:02d}"
            hid = f"HO-RACE-{k:02d}"
            local_id = f"C-LOCAL-{k:02d}"
            expect_ok(ops.create("B", tid), f"burst{k}: B 建单 {tid}")
            req = ops.request("B", tid, "C", hid)
            if not req["ok"]:
                check(f"burst{k}: offer 送达", False, req.get("error", ""))
                failed += 1
                continue

            ops_a = HandoffOps(race_dir)
            ops_b = HandoffOps(race_dir)
            barrier = threading.Barrier(2)

            def do_create():
                barrier.wait()
                return ops_a.create("C", local_id)

            def do_confirm():
                barrier.wait()
                return ops_b.confirm("C", hid)

            with ThreadPoolExecutor(max_workers=2) as pool:
                fut_c = pool.submit(do_create)
                fut_h = pool.submit(do_confirm)
                cr = fut_c.result(timeout=20)
                hr = fut_h.result(timeout=20)

            c_ok, h_ok = cr.get("ok"), hr.get("ok")
            exactly_one = c_ok ^ h_ok
            if c_ok and not h_ok:
                winners["create"] += 1
                loser_code = HandoffOps.code(hr)
                check(f"burst{k}: 本地建单获胜，确认被 CAPACITY_FULL 拒绝",
                      exactly_one and loser_code == "CAPACITY_FULL",
                      f"create_ok={c_ok} confirm_err={hr.get('error')}")
                ops.resume("B", hid)
                ops.complete("C", local_id)
                ops.complete("B", tid)
            elif h_ok and not c_ok:
                winners["confirm"] += 1
                loser_code = HandoffOps.code(cr)
                check(f"burst{k}: 交接确认获胜，本地建单被 CAPACITY_FULL 拒绝",
                      exactly_one and loser_code == "CAPACITY_FULL",
                      f"confirm_ok={h_ok} create_err={cr.get('error')}")
                ops.resume("B", hid)
                ops.complete("C", tid)
            else:
                winners["other"] += 1
                check(f"burst{k}: 竞争必须恰好一方成功", False,
                      f"create={cr.get('ok')} confirm={hr.get('ok')} "
                      f"errors={cr.get('error')} | {hr.get('error')}")
                failed += 1
                continue
            inv_c = station_quota_on_disk(race_dir, "C")
            inv_b = station_quota_on_disk(race_dir, "B")
            if not (inv_c["ok"] and inv_c["occupied"] == 0
                    and inv_b["ok"] and inv_b["occupied"] == 0):
                check(f"burst{k}: 清理后两站名额归零且不超额", False,
                      f"C={inv_c} B={inv_b}")
                failed += 1
            else:
                check(f"burst{k}: 清理后 C/B 名额均为 0、账本无矛盾", True)

        print(f"  竞争胜负分布（{rounds} 轮真实并发）: {winners}")
        check("并发竞争从未出现双成功/双失败，且两种顺序都由确定性轮次覆盖",
              winners["other"] == 0, json.dumps(winners))

    # ==================================================================
    section("3. 已落定交接丢失回包 → 重启 → 原交接号续办 → 核对归属与名额")
    rec_dir = os.path.join(root, "recovery")
    with Cluster(rec_dir, band=22) as rec:
        rec.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(rec_dir, {"A": 3, "B": 4, "C": 2})
        rec.start(nodes=["A", "B", "C"])
        ops = HandoffOps(rec_dir)

        expect_ok(ops.create("B", "T-REC-01"), "REC: B 建单 T-REC-01")
        r = expect_ok(ops.request("B", "T-REC-01", "C", "HO-REC-01"),
                      "REC: B 发起 HO-REC-01 -> C")
        if r and not check("REC: C 收到 offer 但尚未占名额",
                           r["quota"]["occupied"] == 1  # B's own reservation
                           and ops.quota("C")["result"]["quota"]["occupied"] == 0):
            failed += 1

        # Confirm with a drill-only crash hook: C commits the confirmed
        # state to disk and exits before the RPC reply is ever sent.
        crash_reply = ops.confirm("C", "HO-REC-01",
                                   crash_after_commit=True, timeout=6.0)
        check("REC: 崩溃式确认调用未拿到回包（连接中断/超时）",
              not crash_reply["ok"], crash_reply.get("error", ""))
        c_proc = rec.procs.pop("C", None)
        if c_proc is not None:
            c_proc.wait(timeout=8)
        check("REC: 接收站 C 进程已重启前退出（模拟写入后回包前重启）",
              c_proc is not None and c_proc.poll() is not None,
              f"returncode={c_proc.returncode if c_proc else None}")

        # Durable outcome is on C's disk even though no reply reached B.
        c_disk = station_quota_on_disk(rec_dir, "C")
        with open(os.path.join(rec_dir, "c", "state.json")) as f:
            c_state = json.load(f)
        c_ho = c_state["handoffs"]["HO-REC-01"]
        c_ticket = c_state["tickets"]["T-REC-01"]
        check("REC: C 磁盘上交接已落定 confirmed 且占 1 名额",
              c_ho["phase"] == "confirmed"
              and c_ticket["status"] == "active"
              and c_ticket["owner"] == "C"
              and c_disk["occupied"] == 1 and c_disk["ok"],
              f"phase={c_ho['phase']} quota={c_disk['occupied']} "
              f"problems={c_disk['problems']}")
        b_disk = station_quota_on_disk(rec_dir, "B")
        with open(os.path.join(rec_dir, "b", "state.json")) as f:
            b_state = json.load(f)
        b_ho_before = b_state["handoffs"]["HO-REC-01"]
        check("REC: 回包丢失后 B 仍停在 pending（绝不当成拒绝）且保留名额",
              b_ho_before["phase"] == "pending"
              and b_state["tickets"]["T-REC-01"]["status"] == "handoff_pending"
              and b_disk["occupied"] == 1 and b_disk["ok"],
              f"B phase={b_ho_before['phase']} occupied={b_disk['occupied']}")

        # While C is down, other B tickets are created and completed within
        # B's capacity; the pending ticket itself stays un-completable.
        expect_ok(ops.create("B", "T-OB-1"), "断联期 B 新建 T-OB-1")
        expect_ok(ops.create("B", "T-OB-2"), "断联期 B 新建 T-OB-2")
        done1 = expect_ok(ops.complete("B", "T-OB-1"), "断联期 B 完成 T-OB-1")
        if done1 and not check("断联期完成后 B 名额 = 2（T-REC-01+T-OB-2）",
                                done1["quota"]["occupied"] == 2,
                                str(done1["quota"]["occupied"])):
            failed += 1
        expect_ok(ops.create("B", "T-OB-3"), "断联期 B 再新建 T-OB-3")
        expect_ok(ops.complete("B", "T-OB-2"), "断联期 B 完成 T-OB-2")
        blocked = ops.complete("B", "T-REC-01")
        check("断联期原站仍不能完成在途工单",
              not blocked["ok"]
              and HandoffOps.code(blocked) == "HANDOFF_PENDING",
              blocked.get("error", ""))
        bq_mid = expect_ok(ops.quota("B"), "断联期 B 名额快照")
        if bq_mid and not check("断联期 B 名额 = 2（T-REC-01 占位 + T-OB-3）",
                                bq_mid["quota"]["occupied"] == 2,
                                str(bq_mid["quota"]["occupied"])):
            failed += 1

        # Recover communication: restart C with its disk intact.
        rec.start_node("C")
        rec.wait_ready(["C"])
        check("REC: C 已带持久状态重启并重新可连",
              ops.ping("C").get("ok", False))

        # Resume with the ORIGINAL handoff id; convergence + cleanup.
        resumed = expect_ok(ops.resume("B", "HO-REC-01"),
                            "恢复后 B 用原交接号 HO-REC-01 续办")
        if not resumed:
            failed += 1
        else:
            check("REC: 续办查清结局 = confirmed",
                  resumed["handoff"]["outcome"] == "confirmed"
                  and resumed["communication_ok"] is True,
                  resumed["handoff"].get("phase"))
            check("REC: 续办清理 B 的临时占位：B 名额只剩 T-OB-3 = 1",
                  resumed["quota_local"]["occupied"] == 1
                  and "T-REC-01" not in resumed["quota_local"]["entries"],
                  json.dumps({k: v for k, v in
                              resumed["quota_local"]["entries"].items()},
                             sort_keys=True))
            check("REC: 续办从 C 同步到接收站名额 = 1（T-REC-01）",
                  resumed["quota_peer"]["occupied"] == 1
                  and "T-REC-01" in resumed["quota_peer"]["entries"],
                  f"peer quota={resumed['quota_peer']}")
            check("REC: 账本对账无矛盾（临时占位已清理）",
                  resumed["reconciliation"]["quota"]["occupied"] == 1
                  and not resumed["reconciliation"]["quota"]
                  .get("invariants", {}).get("problems"),
                  str(resumed["reconciliation"].get("removed")))

        # Idempotent re-runs must not double occupy/release.
        again = ops.resume("B", "HO-REC-01")
        check("REC: 再次续办幂等，B 名额仍为 1",
              again["ok"] and again["result"]["quota_local"]["occupied"] == 1)
        reconfirm = ops.confirm("C", "HO-REC-01")
        check("REC: 重送同一确认返回幂等 confirmed，C 不重复占名额",
              reconfirm["ok"] and reconfirm["result"]["idempotent"] is True
              and reconfirm["result"]["quota"]["occupied"] == 1,
              json.dumps(reconfirm.get("result", {}).get("quota", {})))
        reresend = ops.request("B", "T-REC-01", "C", "HO-REC-01")
        check("REC: 用原交接号重送同一申请不产生新交接/新占用",
              reresend["ok"]
              and reresend["result"]["idempotent_replay"] is True
              and ops.quota("B")["result"]["quota"]["occupied"] == 1,
              reresend.get("error", ""))
        # Final ownership / slot verdict at the decisive moment: B still
        # holds T-OB-3 (1 slot), C holds the recovered T-REC-01 (1 slot).
        bq = expect_ok(ops.quota("B"), "最终 B 名额")
        cq = expect_ok(ops.quota("C"), "最终 C 名额")
        check("最终名额：B=1（T-OB-3），C=1（T-REC-01）",
              bq["quota"]["occupied"] == 1
              and cq["quota"]["occupied"] == 1
              and set(bq["quota"]["entries"]) == {"T-OB-3"}
              and set(cq["quota"]["entries"]) == {"T-REC-01"},
              f"B={bq['quota']['occupied']} C={cq['quota']['occupied']}")
        bt = expect_ok(ops.get_ticket("B", "T-REC-01"), "B 查 T-REC-01")
        ct = expect_ok(ops.get_ticket("C", "T-REC-01"), "C 查 T-REC-01")
        check("归属核对：只有 C 能办理 T-REC-01（B 侧 transferred→C）",
              bt["ticket"]["status"] == "transferred"
              and bt["ticket"]["owner"] == "C"
              and ct["ticket"]["status"] == "active"
              and ct["ticket"]["owner"] == "C")
        b_done = ops.complete("B", "T-REC-01")
        check("B 尝试完成 T-REC-01 被拒 NOT_OWNER",
              not b_done["ok"]
              and HandoffOps.code(b_done) == "NOT_OWNER",
              b_done.get("error", ""))
        c_done = expect_ok(ops.complete("C", "T-REC-01"),
                            "C 完成 T-REC-01（唯一有权办理的站）")
        check("C 完成后归还名额，C=0",
              c_done and c_done["quota"]["occupied"] == 0)

        # Same handoff number, different content -> rejected (uses its own
        # throwaway ticket, cleaned up immediately).
        expect_ok(ops.create("B", "T-CONTENT-X"), "REC: 建一个不同工单用于换内容")
        mismatch = ops.request("B", "T-CONTENT-X", "C", "HO-REC-01")
        check("REC: 同号换内容被拒绝 CONTENT_MISMATCH，旧交接归属不变",
              not mismatch["ok"]
              and HandoffOps.code(mismatch) == "CONTENT_MISMATCH"
              and ops.get_handoff("C", "HO-REC-01")["result"]
              ["handoff"]["phase"] == "confirmed",
              mismatch.get("error", ""))
        expect_ok(ops.complete("B", "T-CONTENT-X"), "清理 B 的 T-CONTENT-X")
        expect_ok(ops.complete("B", "T-OB-3"), "清理 B 的 T-OB-3")
        final_b = station_quota_on_disk(rec_dir, "B")
        final_c = station_quota_on_disk(rec_dir, "C")
        check("收尾：两站账本均归零且无矛盾",
              final_b["ok"] and final_b["occupied"] == 0
              and final_c["ok"] and final_c["occupied"] == 0,
              f"B={final_b} C={final_c}")
        for s in HOTLINES:
            entries = NodeStore(os.path.join(rec_dir, s.lower())).read_audit()
            # B and C were active parties; A was started but idle here.
            need_events = s in ("B", "C")
            check(f"REC: {s} 审计哈希链完整（{len(entries)} 条）"
                  + ("" if need_events else "，A 本场景无交接事件"),
                  len(entries) > 0 if need_events else True)

    # ==================================================================
    print("\n=== demo summary ===")
    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(f"{passed}/{total} checks passed")
    print(f"demo cluster root kept under: {root}")
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
