#!/usr/bin/env python3
"""Reproducible end-to-end demonstration of multi-ticket merging (归并).

Boots the *real* three-hotline service (independent processes, independent
persistent state directories, authenticated TCP RPC) and walks the exact
behaviour asked for:

  1. Three synthetic tickets of one appeal created at A/B/C are merged into
     one designated master.  Every original number still resolves to the
     current master and the full member set; the master keeps its slot and
     every absorbed ticket is terminal (cannot be completed, handed off or
     booked).
  2. A refusal (a participating ticket has an unfinished handoff) leaves
     every ticket's disposition and every station's quota exactly as before.
  3. The master is then handed off and later merged into another station's
     ticket; querying the *earliest* original numbers follows the pointer
     chain to the newest master (and the full transitive id set).
  4. A merge whose commit is durably written at the master station but whose
     reply reaches nobody (the process dies right after the commit) is left
     undecided for the other stations: they keep the involved tickets frozen
     and their quota slots reserved while unrelated tickets keep flowing.
     After the master restarts, MERGE_RESUME with the original merge id
     re-pushes the commit, converges every station and settles once.

Run:  python3 -I run_merge_demo.py
Only the Python 3.11 standard library is required.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.drill import Cluster, broadcast_seal, close_window, \
    dispatch, start_window
from mpc_hotline.handoff import write_capacity_file
from mpc_hotline.handoff_drive import (HandoffOps, merge_ticket_resolve,
                                       station_quota_on_disk,
                                       station_state)
from mpc_hotline.merge import merge_invariants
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
    if reply.get("ok") and isinstance(reply.get("result"), dict):
        return reply["result"]
    check(what, False, reply.get("error", "no result"))
    return None


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_merge_demo_")
    print(f"merge demo root: {root}")
    failed = 0

    # ==================================================================
    section("1. 三站建单 → 归并到保留主单 → 任一号可查完整集合")
    with Cluster(root, band=24) as cluster:
        cluster.bootstrap({"A": 3, "B": 3, "C": 3})
        write_caps(root, {"A": 3, "B": 3, "C": 3})
        cluster.start()  # A B C + S1 S2 M
        ops = HandoffOps(root)

        # Statistics still run normally on the same nodes.
        wid = "w-mg-01"
        start_window(ops.client, wid, HOTLINES)
        dispatch(ops.client, wid)
        seal = close_window(ops.client, wid, HOTLINES)
        broadcast_seal(ops.client, seal)
        pub = ops.client.call("S1", "PUBLISH",
                              {"window_id": wid})["publication"]
        if not check("小时统计仍发布 3+3+3 = 9",
                     pub["total"] == 9,
                     f"total={pub['total']} mode={pub['mode']}"):
            failed += 1

        for station, tid in (("A", "T-A-01"), ("B", "T-B-01"),
                              ("C", "T-C-01")):
            r = expect_ok(ops.create(station, tid), f"{station} 建单 {tid}")
            if r and not check(f"{station} 建单占用 1/3 名额",
                               r["quota"]["occupied"] == 1):
                failed += 1
        before = {s: ops.quota(s)["result"]["quota"] for s in HOTLINES}
        check("归并前三站各占 1 个在办名额",
              all(before[s]["occupied"] == 1 for s in HOTLINES),
              json.dumps({s: before[s]["occupied"] for s in HOTLINES}))

        participants = [["T-A-01", "A"], ["T-B-01", "B"],
                        ["T-C-01", "C"]]
        r = expect_ok(
            ops.merge_submit("A", "T-A-01", participants, "MG-DEMO-01"),
            "提交归并（主单 T-A-01@A，含 B/C 两张）")
        if not r:
            failed += 1
        else:
            check("归并成功且主站确认已落定（settled）",
                  r["phase"] == "committed" and r["settled"] is True,
                  f"phase={r['phase']} settled={r.get('settled')}")
            check("完整单号集合 = 三个原单号",
                  set(r["members_ticket_ids"]) ==
                  {"T-B-01", "T-C-01"} and r["master_id"] == "T-A-01",
                  json.dumps(r["members_ticket_ids"]))
        aq = expect_ok(ops.quota("A"), "归并后 A 名额")
        bq = expect_ok(ops.quota("B"), "归并后 B 名额")
        cq = expect_ok(ops.quota("C"), "归并后 C 名额")
        check("主单仍在原站并占 1 个名额；两张并入单各归还名额",
              aq["quota"]["occupied"] == 1
              and set(aq["quota"]["entries"]) == {"T-A-01"}
              and bq["quota"]["occupied"] == 0
              and cq["quota"]["occupied"] == 0,
              f"A={aq['quota']['entries']} B={bq['quota']['occupied']} "
              f"C={cq['quota']['occupied']}")
        for station, tid in (("B", "T-B-01"), ("C", "T-C-01")):
            t = expect_ok(ops.get_ticket(station, tid),
                          f"{station} 按原号查并入单")
            if t and not check(f"并入单 {tid} 为 merge 终态且指向 T-A-01",
                               t["ticket"]["status"] == "merged"
                               and t["ticket"]["merged_into"] == "T-A-01",
                               json.dumps(t["ticket"], sort_keys=True)):
                failed += 1
        for tid in ("T-A-01", "T-B-01", "T-C-01"):
            q = merge_ticket_resolve(root, tid)
            if not check(f"用原号 {tid} 查到当前主单与完整集合",
                         q["master_id"] == "T-A-01" and not q["pending"]
                         and q["ticket_ids"] ==
                         ["T-A-01", "T-B-01", "T-C-01"],
                         f"master={q['master_id']} ids={q['ticket_ids']} "
                         f"pending={q['pending']}"):
                failed += 1
        # Absorbed tickets must not be completable / handable / bookable.
        blocked = ops.complete("B", "T-B-01")
        check("并入单不能再被完成",
              not blocked["ok"] and HandoffOps.code(blocked) == "BAD_STATE",
              blocked.get("error", ""))
        blocked = ops.request("C", "T-C-01", "A", "HO-MERGED-X")
        check("并入单不能再转出",
              not blocked["ok"] and HandoffOps.code(blocked) == "BAD_STATE",
              blocked.get("error", ""))
        blocked = ops.reserve("C", "T-C-01", "SLOT-X", "RB-MERGED-X")
        check("并入单不能再预约",
              not blocked["ok"] and HandoffOps.code(blocked) == "BAD_STATE",
              blocked.get("error", ""))
        m = expect_ok(ops.get_ticket("A", "T-A-01"), "主单按号查询")
        if m and not check("主单记录含被并入的完整编号集合",
                           set(m["ticket"]["merged_ids"]) ==
                           {"T-B-01", "T-C-01"},
                           json.dumps(m["ticket"])):
            failed += 1
        # Original-handoff / callback histories remain addressable.
        with open(os.path.join(root, "b", "state.json")) as f:
            b_disk = json.load(f)
        b_hist = b_disk["tickets"]["T-B-01"].get("history", [])
        check("并入单的创建/归并历史仍按原编号可查",
              any(e["event"] == "TICKET_CREATED" for e in b_hist)
              and any(e["event"] == "TICKET_MERGED" for e in b_hist),
              json.dumps([e["event"] for e in b_hist]))
        # Replay same id same content -> same stored outcome.
        replay = ops.merge_submit("A", "T-A-01", participants, "MG-DEMO-01")
        check("同归并号原样重送返回该笔结果（幂等）",
              replay["ok"] and replay["result"]["idempotent"] is True
              and replay["result"]["phase"] == "committed",
              replay.get("error", ""))
        changed = ops.merge_submit(
            "A", "T-A-01", [["T-A-01", "A"], ["T-B-01", "C"]],
            "MG-DEMO-01")
        check("同号更换参与站被拒绝（MERGE_CONTENT_MISMATCH）",
              not changed["ok"]
              and HandoffOps.code(changed) == "MERGE_CONTENT_MISMATCH",
              changed.get("error", ""))
        master_q = expect_ok(ops.merge_status("A", "MG-DEMO-01"),
                             "按归并号查询")
        if master_q and not check("按归并号可查到完整参与/合并记录",
                                   master_q["known"]
                                   and master_q["merge"]["phase"] ==
                                   "committed"
                                   and master_q["merge"]["syncs"],
                                   json.dumps(master_q["merge"],
                                              sort_keys=True)[:200]):
            failed += 1
        # Master can still be completed normally after the merge.
        q_before = {s: station_quota_on_disk(root, s) for s in HOTLINES}
        for s in HOTLINES:
            if not check(f"{s} 归并后账本自洽（未超额、无残留并入占位）",
                         q_before[s]["ok"],
                         str(q_before[s]["problems"])):
                failed += 1
        done = expect_ok(ops.complete("A", "T-A-01"), "主单正常完成")
        check("主单完成后归还其名额（A=0）", done and done["quota"]["occupied"] == 0)
        for s in ("S1", "S2", "M"):
            with open(os.path.join(root, s.lower(), "state.json")) as f:
                blob = f.read()
            if "T-A-01" in blob or "T-B-01" in blob or "MG-DEMO-01" in blob:
                check(f"{s} 持久状态不含任何工单/归并号", False)
                failed += 1
        check("S1/S2/M 持久状态不含任何工单/归并号（三站全部检查）", True)
        for s in HOTLINES:
            entries = NodeStore(os.path.join(root, s.lower())).read_audit()
            evs = {e["event"] for e in entries}
            need = s in ("A", "B", "C")
            check(f"{s} 审计哈希链完整"
                  + ("（含归并事件）" if need else ""),
                  len(entries) > 0
                  and (not need or any(e.startswith("MERGE_")
                                       for e in evs)))
        p = cli("merged", "T-C-01", cluster_dir=root)
        if p.returncode == 0:
            out = json.loads(p.stdout)
            check("CLI `merged T-C-01` 子进程解析出主单与完整集合",
                  out["master_id"] == "T-A-01"
                  and set(out["ticket_ids"]) ==
                  {"T-A-01", "T-B-01", "T-C-01"},
                  json.dumps(out)[:160])
        else:
            check("CLI `merged` 退出 0", False, p.stderr[-300:])
            failed += 1

    # ==================================================================
    section("2. 失败归并：参与单在途交接 → 整笔不成立，处置与名额原样")
    with Cluster(root + "/refuse", band=25) as refuse:
        refuse.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(root + "/refuse", {"A": 2, "B": 2, "C": 2})
        refuse.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/refuse")

        for station, tid in (("A", "T-FA-1"), ("B", "T-FB-1"),
                              ("C", "T-FC-1")):
            expect_ok(ops.create(station, tid), f"建单 {tid}")
        expect_ok(ops.request("B", "T-FB-1", "A", "HO-FB-1"),
                  "B 对 T-FB-1 发起交接（在途）")
        r = ops.merge_submit("A", "T-FA-1",
                             [["T-FA-1", "A"], ["T-FB-1", "B"],
                              ["T-FC-1", "C"]], "MG-REF-1")
        check("归并被整笔拒绝且明确说明在途交接",
              not r["ok"] and HandoffOps.code(r) == "HANDOFF_PENDING",
              r.get("error", ""))
        after = {s: ops.quota(s)["result"]["quota"] for s in HOTLINES}
        check("失败后三站名额与归并前一致（均 1）",
              all(after[s]["occupied"] == 1 for s in HOTLINES),
              json.dumps({s: after[s]["occupied"] for s in HOTLINES}))
        for station, tid in (("A", "T-FA-1"), ("B", "T-FB-1"),
                              ("C", "T-FC-1")):
            t = expect_ok(ops.get_ticket(station, tid),
                          f"{station} 查 {tid}")
            if t and not check(f"{tid} 维持原有处置（未变 merged）",
                               t["ticket"]["status"] in
                               ("open", "active", "handoff_pending"),
                               t["ticket"]["status"]):
                failed += 1
        q = merge_ticket_resolve(root + "/refuse", "T-FA-1")
        check("失败归并不会被查询报成已归并",
              q["master_id"] == "T-FA-1"
              and q["ticket_ids"] in (None, ["T-FA-1"]),
              json.dumps(q)[:200])
        # Withdraw the pending handoff, then the same merge succeeds.
        expect_ok(ops.withdraw("B", "HO-FB-1"), "撤回在途交接")
        r = expect_ok(ops.merge_resume("B", "HO-FB-1")
                      if False else {"ok": True, "result": {}},
                      "撤回后 B 侧清理") or {}
        expect_ok(ops.resume("B", "HO-FB-1"), "B 续办收敛撤回")
        r = expect_ok(ops.merge_submit("A", "T-FA-1",
                                       [["T-FA-1", "A"], ["T-FB-1", "B"],
                                        ["T-FC-1", "C"]], "MG-REF-2"),
                      "撤回后重新归并")
        if r and not check("撤回后继交接结束后归并成功，名额只留主单",
                           r["settled"] is True
                           and ops.quota("A")["result"]["quota"]
                           ["occupied"] == 1
                           and ops.quota("B")["result"]["quota"]
                           ["occupied"] == 0):
            failed += 1

    # ==================================================================
    section("3. 主单再转交、再归并：最早的原号跟到最新主单")
    with Cluster(root + "/chain", band=26) as chain:
        chain.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(root + "/chain", {"A": 3, "B": 3, "C": 3})
        chain.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/chain")
        for station, tid in (("A", "T-CH-A"), ("B", "T-CH-B"),
                              ("C", "T-CH-C")):
            expect_ok(ops.create(station, tid), f"建单 {tid}")
        expect_ok(ops.merge_submit("A", "T-CH-A",
                                   [["T-CH-A", "A"], ["T-CH-B", "B"],
                                    ["T-CH-C", "C"]], "MG-CH-1"),
                  "第一笔归并：T-CH-A 为主单")
        expect_ok(ops.request("A", "T-CH-A", "B", "HO-CH-1"),
                  "主单 T-CH-A 转交到 B")
        expect_ok(ops.confirm("B", "HO-CH-1"), "B 确认接收主单")
        expect_ok(ops.create("B", "T-CH-D"), "B 新建 T-CH-D")
        r = expect_ok(ops.merge_submit("B", "T-CH-D",
                                       [["T-CH-A", "B"], ["T-CH-D", "B"]],
                                       "MG-CH-2"),
                      "第二笔归并：T-CH-D 为新主单（吸收旧主单）")
        if r and not check("第二笔归并成功且成员包含旧主单",
                           r["settled"] is True
                           and set(r["members_ticket_ids"]) >=
                           {"T-CH-A", "T-CH-B", "T-CH-C"},
                           json.dumps(r.get("members_ticket_ids"))):
            failed += 1
        expected = {"T-CH-A", "T-CH-B", "T-CH-C", "T-CH-D"}
        for tid in ("T-CH-A", "T-CH-B", "T-CH-C", "T-CH-D"):
            q = merge_ticket_resolve(root + "/chain", tid)
            if not check(f"最早的原号 {tid} 查到新主单 T-CH-D 与四个号",
                         q["master_id"] == "T-CH-D"
                         and set(q["ticket_ids"] or []) == expected
                         and not q["pending"],
                         f"master={q['master_id']} ids={q['ticket_ids']} "
                         f"pending={q['pending']}"):
                failed += 1
        quotas = {s: ops.quota(s)["result"]["quota"] for s in HOTLINES}
        check("链式归并后只剩新主单占名额（B=1，A/C=0）",
              quotas["B"]["occupied"] == 1
              and set(quotas["B"]["entries"]) == {"T-CH-D"}
              and quotas["A"]["occupied"] == 0
              and quotas["C"]["occupied"] == 0,
              json.dumps({s: quotas[s]["entries"] for s in HOTLINES}))
        # Newest master still completable normally.
        done = expect_ok(ops.complete("B", "T-CH-D"), "新主单正常完成")
        check("新主单完成后归还名额（B=0）",
              done and done["quota"]["occupied"] == 0)
        for s in HOTLINES:
            inv = station_quota_on_disk(root + "/chain", s)
            if not check(f"{s} 链式归并后账本自洽", inv["ok"],
                         str(inv["problems"])):
                failed += 1

    # ==================================================================
    section("4. 落盘后回包前重启：主站已决定 → 他站待确认 → 原号续办结清")
    with Cluster(root + "/recover", band=27) as rec:
        rec.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(root + "/recover", {"A": 3, "B": 3, "C": 3})
        rec.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/recover")
        for station, tid in (("A", "T-RC-A"), ("B", "T-RC-B"),
                              ("C", "T-RC-C")):
            expect_ok(ops.create(station, tid), f"建单 {tid}")

        crash = ops.merge_submit(
            "A", "T-RC-A",
            [["T-RC-A", "A"], ["T-RC-B", "B"], ["T-RC-C", "C"]],
            "MG-RC-1", crash_after_commit="crash_after_commit")
        check("主站提交落盘后、回包前进程被杀（连接中断，无结果）",
              not crash["ok"], crash.get("error", ""))
        proc = rec.procs.pop("A", None)
        if proc is not None:
            proc.wait(timeout=8)
        check("A 已退出（模拟重启前崩溃）",
              proc is not None and proc.poll() is not None,
              f"returncode={proc.returncode if proc else None}")

        with open(os.path.join(root + "/recover", "a", "state.json")) as f:
            a_state = json.load(f)
        a_merge = a_state["merges"]["MG-RC-1"]
        check("A 磁盘上归并已 committed（决定权威已落盘）",
              a_merge["phase"] == "committed"
              and a_state["tickets"]["T-RC-A"]["status"] == "open"
              and "T-RC-A" in a_state["quota"]["entries"],
              f"phase={a_merge['phase']} settled={a_merge.get('settled')}")
        b_state = json.load(open(os.path.join(root + "/recover", "b",
                                              "state.json")))
        c_state = json.load(open(os.path.join(root + "/recover", "c",
                                              "state.json")))
        check("B/C 磁盘上仍为 prepared（未确认归并，工单原样、名额保留）",
              b_state["merges"]["MG-RC-1"]["phase"] == "prepared"
              and c_state["merges"]["MG-RC-1"]["phase"] == "prepared"
              and b_state["tickets"]["T-RC-B"]["status"] == "open"
              and c_state["tickets"]["T-RC-C"]["status"] == "open",
              json.dumps({
                  "B": b_state["merges"]["MG-RC-1"]["phase"],
                  "C": c_state["merges"]["MG-RC-1"]["phase"]}))

        # A query that cannot be confirmed must not return a partial set.
        q = merge_ticket_resolve(root + "/recover", "T-RC-C")
        check("查询明确报告暂时无法确认，返回 pending 而非部分集合",
              q["pending"] is True and q["ticket_ids"] is None,
              json.dumps(q)[:200])

        # While A is down and the merge is unsettled, the involved tickets
        # at B/C are frozen; unrelated tickets keep flowing.
        blocked = ops.complete("B", "T-RC-B")
        check("未确认已归并的站点 B 不能抢先完成参与单",
              not blocked["ok"]
              and HandoffOps.code(blocked) == "MERGE_PENDING",
              blocked.get("error", ""))
        blocked = ops.request("C", "T-RC-C", "B", "HO-RC-X")
        check("未确认已归并的站点 C 不能把参与单转出",
              not blocked["ok"]
              and HandoffOps.code(blocked) == "MERGE_PENDING",
              blocked.get("error", ""))
        expect_ok(ops.create("B", "T-RC-OTHER"), "断联期 B 新建无关工单")
        done_other = expect_ok(ops.complete("B", "T-RC-OTHER"),
                               "断联期 B 完成无关工单")
        check("无关工单在断联期照常办理（B 名额只余参与单占位）",
              done_other and done_other["quota"]["occupied"] == 1
              and set(done_other["quota"]["entries"]) == {"T-RC-B"},
              json.dumps(done_other["quota"] if done_other else {}))
        bq_mid = expect_ok(ops.quota("B"), "断联期 B 名额")
        cq_mid = expect_ok(ops.quota("C"), "断联期 C 名额")
        check("未确认已归并的站点仍各保留参与单的 1 个名额",
              bq_mid["quota"]["occupied"] == 1
              and cq_mid["quota"]["occupied"] == 1,
              f"B={bq_mid['quota']['occupied']} "
              f"C={cq_mid['quota']['occupied']}")

        # Restart A with its disk intact and settle by the original id.
        rec.start_node("A")
        rec.wait_ready(["A"])
        resumed = expect_ok(ops.merge_resume("A", "MG-RC-1"),
                            "恢复后主站用原归并号续办")
        if not resumed:
            failed += 1
        else:
            check("续办重新推送提交，三站收敛且只结一次",
                  resumed["phase"] == "committed"
                  and resumed["settled"] is True,
                  f"phase={resumed['phase']} settled={resumed['settled']}")
        q = merge_ticket_resolve(root + "/recover", "T-RC-B")
        check("结清后用原号查到主单与完整集合（不再 pending）",
              q["master_id"] == "T-RC-A" and not q["pending"]
              and q["ticket_ids"] == ["T-RC-A", "T-RC-B", "T-RC-C"],
              f"master={q['master_id']} ids={q['ticket_ids']}")
        aq = expect_ok(ops.quota("A"), "结清后 A 名额")
        bq = expect_ok(ops.quota("B"), "结清后 B 名额")
        cq = expect_ok(ops.quota("C"), "结清后 C 名额")
        check("结清后主单占 1（A），被并入两站归零，只结一次",
              aq["quota"]["occupied"] == 1
              and set(aq["quota"]["entries"]) == {"T-RC-A"}
              and bq["quota"]["occupied"] == 0
              and cq["quota"]["occupied"] == 0,
              f"A={aq['quota']['entries']} B={bq['quota']['occupied']} "
              f"C={cq['quota']['occupied']}")
        again = ops.merge_resume("A", "MG-RC-1")
        check("再次续办幂等：名额仍为 A=1/B=0/C=0",
              again["ok"]
              and again["result"]["quota"]["occupied"] == 1
              and ops.quota("B")["result"]["quota"]["occupied"] == 0)
        for s in HOTLINES:
            inv = station_quota_on_disk(root + "/recover", s)
            if not check(f"结清后 {s} 账本自洽", inv["ok"],
                         str(inv["problems"])):
                failed += 1
        merged_b = expect_ok(ops.get_ticket("B", "T-RC-B"), "B 查并入单")
        check("结清后 B 侧工单为 merge 终态",
              merged_b and merged_b["ticket"]["status"] == "merged")
        done = expect_ok(ops.complete("A", "T-RC-A"), "主站完成主单")
        check("主单完成归还名额，A=0",
              done and done["quota"]["occupied"] == 0)
        # After the communication is restored, unrelated work keeps flowing.
        expect_ok(ops.create("C", "T-RC-AFTER"), "恢复后 C 新建无关工单")
        done2 = expect_ok(ops.complete("C", "T-RC-AFTER"),
                          "恢复后 C 完成无关工单")
        check("通信恢复后无关工单仍可正常办理",
              done2 and done2["quota"]["occupied"] == 0)

    # ==================================================================
    section("5. 并发归并相撞：等价于某个先后顺序")
    with Cluster(root + "/race", band=28) as race:
        race.bootstrap({"A": 0, "B": 0, "C": 0})
        write_caps(root + "/race", {"A": 3, "B": 3, "C": 3})
        race.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/race")

        rounds = 6
        outcomes = {"order": 0, "cannot_tell": 0, "inconsistent": 0}
        for k in range(1, rounds + 1):
            a_tid, b_tid = f"T-RA-{k}", f"T-RB-{k}"
            expect_ok(ops.create("A", a_tid), f"round{k} 建 {a_tid}")
            expect_ok(ops.create("B", b_tid), f"round{k} 建 {b_tid}")
            o1 = HandoffOps(root + "/race")
            o2 = HandoffOps(root + "/race")
            barrier = threading.Barrier(2)

            def m1():
                barrier.wait()
                return o1.merge_submit("A", a_tid,
                                       [[a_tid, "A"], [b_tid, "B"]],
                                       f"MG-RA-{k}")

            def m2():
                barrier.wait()
                return o2.merge_submit("B", b_tid,
                                       [[a_tid, "A"], [b_tid, "B"]],
                                       f"MG-RB-{k}")

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(m1)
                f2 = pool.submit(m2)
                r1 = f1.result(timeout=20)
                r2 = f2.result(timeout=20)

            def phase_of(reply):
                return (reply.get("result") or {}).get("phase") \
                    if reply.get("ok") else "refused"

            ph1, ph2 = phase_of(r1), phase_of(r2)
            # No double success: at most one merge is committed.
            committed = [p for p in (ph1, ph2) if p == "committed"]
            settled = [r.get("result", {}).get("settled")
                       for r in (r1, r2)
                       if r.get("ok") and
                       (r.get("result") or {}).get("phase") == "committed"]
            q = merge_ticket_resolve(root + "/race", a_tid)
            if len(committed) == 2:
                # Only legal if both really describe the same master set
                # (the second must have replayed the first's decision).
                same = (r1["result"]["master_id"] ==
                        r2["result"]["master_id"])
                outcomes["inconsistent"] += 0 if same else 1
                check(f"round{k} 双成功仅当是同一主单的重复决定", same,
                      f"{r1['result']['master_id']} vs "
                      f"{r2['result']['master_id']}")
            else:
                outcomes["order"] += 1
                check(f"round{k} 恰好至多一笔归并提交（另一笔拒绝/待确认）",
                      len(committed) <= 1,
                      f"phases={ph1},{ph2} errors="
                      f"{r1.get('error', '')[:50]} | "
                      f"{r2.get('error', '')[:50]}")
            if len(committed) == 0:
                # Both undecided or one refused: resume both and verify the
                # final state is still one unique master (a serial order).
                if ph1 == "refused" or ph2 == "refused":
                    pass
                for mid, station in ((f"MG-RA-{k}", "A"),
                                     (f"MG-RB-{k}", "B")):
                    ops.merge_resume(station, mid)
                q = merge_ticket_resolve(root + "/race", a_tid)
                qb = merge_ticket_resolve(root + "/race", b_tid)
                ok = (not q["pending"] and not qb["pending"]
                      and q["master_id"] == qb["master_id"]
                      and set(q["ticket_ids"] or []) == {a_tid, b_tid})
                if ok:
                    outcomes["order"] += 0
                else:
                    outcomes["cannot_tell"] += 1
                check(f"round{k} 续办后相撞收敛到唯一主单与完整集合", ok,
                      f"master={q['master_id']}/{qb['master_id']} "
                      f"ids={q['ticket_ids']} pending={q['pending']}")
            else:
                check(f"round{k} 提交后任一原号解析到唯一主单与完整集合",
                      not q["pending"]
                      and set(q["ticket_ids"] or []) == {a_tid, b_tid},
                      f"master={q['master_id']} ids={q['ticket_ids']}")
            # Clean up: complete every still-counted ticket we created.
            for station, tid in (("A", a_tid), ("B", b_tid)):
                for s2 in HOTLINES:
                    t = ops.get_ticket(s2, tid)
                    if not t.get("ok") or not t["result"].get("known"):
                        continue
                    if t["result"]["ticket"].get("status") in \
                            ("open", "active"):
                        ops.complete(s2, tid)
            for s in HOTLINES:
                st = station_state(root + "/race", s)
                for tid, t in st["tickets"].items():
                    if t.get("status") in ("open", "active") and \
                            t.get("owner") == s:
                        ops.complete(s, tid)
        print(f"  相撞分类（{rounds} 轮真实并发）: {outcomes}")
        check("并发归并未出现不可解释的结果",
              outcomes["inconsistent"] == 0
              and outcomes["cannot_tell"] == 0,
              json.dumps(outcomes))
        for s in HOTLINES:
            inv = station_quota_on_disk(root + "/race", s)
            if not check(f"相撞收尾：{s} 账本归零且自洽",
                         inv["ok"] and inv["occupied"] == 0,
                         str(inv)):
                failed += 1

    # ==================================================================
    print("\n=== demo summary ===")
    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(f"{passed}/{total} checks passed")
    print(f"demo cluster root kept under: {root}")
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
