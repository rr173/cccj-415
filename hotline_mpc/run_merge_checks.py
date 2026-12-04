#!/usr/bin/env python3
"""Regression checks for multi-ticket merging (归并), on real clusters.

Covers:
  * named master + participant list validation (bad station, duplicates,
    non-master station, master omitted);
  * successful merge: master keeps its slot, each absorbed ticket releases
    its station's slot, absorbed tickets are terminal for complete/handoff/
    callback booking, every original number resolves to the master and the
    full id set;
  * same merge id replay returns the stored outcome; same id with another
    master/participants/stations is refused;
  * refusal paths: unfinished handoff, live/undecided callback, already
    completed ticket, a stolen report (wrong station), a ticket owned
    elsewhere -- every ticket and every slot unchanged;
  * a merge colliding with a completion (deterministic + concurrent forms);
  * re-merge after a handoff of the master; older ids follow the newest
    master transitively;
  * crash after the durable commit, before the reply: the other stations
    stay prepared/frozen with their slots held, an unconfirmed query says
    pending, unrelated work keeps flowing, resume by the original id
    converges and settles once;
  * the CLI (`merge`, `merge-resume`, `merged`, `merge-status`);
  * coexistence: the hourly MPC window still publishes, and S1/S2/M state
    contains no ticket or merge id.

Run:  python3 -I run_merge_checks.py
"""

from __future__ import annotations

import glob
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.drill import (Cluster, broadcast_seal, close_window,
                               dispatch, start_window)
from mpc_hotline.handoff import write_capacity_file
from mpc_hotline.handoff_drive import (HandoffOps, merge_ticket_resolve,
                                       station_quota_on_disk, station_state)
from mpc_hotline.merge import merge_invariants
from mpc_hotline.pki import HOTLINES
from mpc_hotline.state import NodeStore

PROJECT = os.path.dirname(os.path.abspath(__file__))
PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, bool, str]] = []
failures = 0


def check(name: str, ok: bool, detail: str = "") -> bool:
    global failures
    results.append((name, bool(ok), detail))
    if not ok:
        failures += 1
    print(f"  [{PASS if ok else FAIL}] {name}"
          + (f" -- {detail}" if detail else ""))
    return bool(ok)


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def cli(*args: str, cluster_dir: str, timeout: float = 40.0):
    cmd = [sys.executable, "-I",
           os.path.join(PROJECT, "run_handoff_cli.py"), cluster_dir, *args]
    return subprocess.run(cmd, cwd=PROJECT, capture_output=True, text=True,
                          timeout=timeout)


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_merge_checks_")
    print(f"merge checks root: {root}")

    # ==================================================================
    section("A. 参数校验 / 主单与参与单")
    with Cluster(root + "/a", band=30) as c:
        c.bootstrap({"A": 0, "B": 0, "C": 0})
        write_capacity_file(os.path.join(root + "/a", "a"), 3)
        write_capacity_file(os.path.join(root + "/a", "b"), 3)
        write_capacity_file(os.path.join(root + "/a", "c"), 3)
        c.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/a")
        ops.create("A", "T-1")
        r = ops.merge_submit("A", "T-1", [["T-1", "A"], ["T-1", "B"]],
                             "MG-BAD-1")
        check("同一张单重复列出被拒（BAD_PARAMS）",
              not r["ok"] and HandoffOps.code(r) == "BAD_PARAMS",
              r.get("error", ""))
        r = ops.merge_submit("A", "T-1", [["T-1", "Z"]], "MG-BAD-2")
        check("非法站点被拒（BAD_PARAMS）",
              not r["ok"] and HandoffOps.code(r) == "BAD_PARAMS",
              r.get("error", ""))
        ops.create("B", "T-2")
        r = ops.merge_submit("A", "T-2", [["T-2", "B"], ["T-1", "A"]],
                             "MG-BAD-3")
        check("主单不在提交站 → NOT_MASTER",
              not r["ok"] and HandoffOps.code(r) == "NOT_MASTER",
              r.get("error", ""))
        r = ops.merge_submit("A", "T-3", [["T-2", "B"], ["T-1", "A"]],
                             "MG-BAD-4")
        check("主单未在参与列表 → BAD_PARAMS",
              not r["ok"] and HandoffOps.code(r) == "BAD_PARAMS",
              r.get("error", ""))
        r = ops.merge_submit("A", "T-1", [["T-1", "A"]], "MG-DUP-1")
        check("单张归并（主单唯一）合法且落定",
              r["ok"] and r["result"]["settled"] is True,
              r.get("error", ""))
        q = merge_ticket_resolve(root + "/a", "T-1")
        check("单张归并后原号解析到自身",
              q["master_id"] == "T-1" and q["ticket_ids"] == ["T-1"],
              json.dumps(q)[:120])
        again = ops.merge_submit("A", "T-1", [["T-1", "A"]], "MG-DUP-1")
        check("同号同内容重送返回原结果（idempotent）",
              again["ok"] and again["result"]["idempotent"] is True)
        bad = ops.merge_submit("A", "T-1", [["T-1", "A"], ["T-2", "B"]],
                               "MG-DUP-1")
        check("同号换参与单被拒（MERGE_CONTENT_MISMATCH）",
              not bad["ok"]
              and HandoffOps.code(bad) == "MERGE_CONTENT_MISMATCH",
              bad.get("error", ""))
        ops.complete("A", "T-1")
        ops.complete("B", "T-2")
        invs = {s: station_quota_on_disk(root + "/a", s) for s in HOTLINES}
        check("参数失败路径不改变名额账本",
              all(v["ok"] and v["occupied"] == 0 for v in invs.values()),
              json.dumps({s: (v["occupied"], v["problems"])
                          for s, v in invs.items()}))

    # ==================================================================
    section("B. 成功归并：名额、终态、查询、历史")
    with Cluster(root + "/b", band=31) as c:
        c.bootstrap({"A": 4, "B": 4, "C": 4})
        for s in "abc":
            write_capacity_file(os.path.join(root + "/b", s), 4)
        c.start()
        c.start_node("X")
        c.wait_ready(["X"])
        ops = HandoffOps(root + "/b")
        wid = "w-mg-b"
        start_window(ops.client, wid, HOTLINES)
        dispatch(ops.client, wid)
        seal = close_window(ops.client, wid, HOTLINES)
        broadcast_seal(ops.client, seal)
        pub = ops.client.call("S1", "PUBLISH",
                              {"window_id": wid})["publication"]
        check("共存：小时合计仍为 12", pub["total"] == 12,
              str(pub["total"]))
        for s, t in (("A", "T-HA"), ("B", "T-HB"), ("C", "T-HC")):
            ops.create(s, t)
        ops.create("C", "T-HC-2")
        r = ops.merge_submit("A", "T-HA",
                             [["T-HA", "A"], ["T-HB", "B"],
                              ["T-HC", "C"], ["T-HC-2", "C"]],
                             "MG-H-1")
        check("三站四单归并成功且落定",
              r["ok"] and r["result"]["settled"] is True,
              r.get("error", ""))
        after = {s: ops.quota(s)["result"]["quota"] for s in HOTLINES}
        check("主站 1 个名额，并入站归还各名额",
              after["A"]["occupied"] == 1
              and after["B"]["occupied"] == 0
              and after["C"]["occupied"] == 0
              and set(after["A"]["entries"]) == {"T-HA"},
              json.dumps({s: after[s]["occupied"] for s in HOTLINES}))
        for s, t in (("B", "T-HB"), ("C", "T-HC"), ("C", "T-HC-2")):
            got = ops.get_ticket(s, t)["result"]["ticket"]
            check(f"{t} 为 merged 终态并指向 T-HA",
                  got["status"] == "merged"
                  and got["merged_into"] == "T-HA", got["status"])
        mt = ops.get_ticket("A", "T-HA")["result"]["ticket"]
        check("主单记录含全部被并入编号",
              set(mt["merged_ids"]) == {"T-HB", "T-HC", "T-HC-2"},
              json.dumps(mt.get("merged_ids")))
        check("主单保留自己的原编号与 owner",
              mt["ticket_id"] == "T-HA" and mt["owner"] == "A"
              and mt["root_id"] == "T-HA")
        for blocked_call in (
            lambda: ops.complete("B", "T-HB"),
            lambda: ops.request("C", "T-HC", "A", "HO-BLK-1"),
            lambda: ops.reserve("C", "T-HC", "SLOT-NONE", "RB-BLK-1"),
        ):
            res = blocked_call()
            check("并入单不能完成/转出/预约",
                  not res["ok"]
                  and HandoffOps.code(res) in ("BAD_STATE", "MERGE_PENDING"),
                  res.get("error", "")[:80])
        for tid in ("T-HA", "T-HB", "T-HC", "T-HC-2"):
            q = merge_ticket_resolve(root + "/b", tid)
            check(f"原号 {tid} 解析到主单与四个号",
                  q["master_id"] == "T-HA" and not q["pending"]
                  and set(q["ticket_ids"]) ==
                  {"T-HA", "T-HB", "T-HC", "T-HC-2"},
                  f"{q['master_id']} {q['ticket_ids']}")
        for s in HOTLINES:
            inv = station_quota_on_disk(root + "/b", s)
            st = station_state(root + "/b", s)
            check(f"{s} 合并后账本与归并不变量自洽",
                  inv["ok"] and merge_invariants(st, s)["ok"],
                  str(inv["problems"]) + str(merge_invariants(st, s)))
        # Master remains a normal ticket: book a callback, cancel it, then
        # complete normally.
        now = ops.endpoint_now()["result"]["now"]
        ops.slot_set("A", "SL-A", now, now + 600, 2)
        rb = ops.reserve("A", "T-HA", "SL-A", "RB-M1")
        check("主单可正常预约回拨",
              rb["ok"] and rb["result"]["reservation"]["state"] == "reserved")
        blocked = ops.merge_submit(
            "A", "T-HA", [["T-HA", "A"], ["T-HB", "B"]], "MG-BLK-2")
        check("主单有可拨出预约时归并被拒（CALLBACK_ACTIVE）",
              not blocked["ok"]
              and HandoffOps.code(blocked) == "CALLBACK_ACTIVE",
              blocked.get("error", ""))
        ops.cancel("A", "RB-M1")
        done = ops.complete("A", "T-HA")
        check("主单完成并归还名额",
              done["ok"] and done["result"]["quota"]["occupied"] == 0)
        for s in ("S1", "S2", "M"):
            blob = open(os.path.join(root + "/b", s.lower(),
                                     "state.json")).read()
            check(f"{s} 状态无工单/归并数据",
                  not any(x in blob for x in ("T-HA", "MG-H-1", "T-HB")))
        for s in HOTLINES:
            entries = NodeStore(os.path.join(root + "/b", s.lower())) \
                .read_audit()
            check(f"{s} 审计链完整且含归并事件",
                  any(e["event"].startswith("MERGE_") for e in entries))

    # ==================================================================
    section("C. 拒绝路径：每张单与每个名额原样")
    with Cluster(root + "/c", band=32) as c:
        c.bootstrap({"A": 0, "B": 0, "C": 0})
        for s in "abc":
            write_capacity_file(os.path.join(root + "/c", s), 3)
        c.start(nodes=["A", "B", "C", "X"])
        ops = HandoffOps(root + "/c")
        ops.create("A", "T-R-A")
        ops.create("B", "T-R-B")
        ops.create("C", "T-R-C")
        ops.request("B", "T-R-B", "A", "HO-R-1")
        r = ops.merge_submit("A", "T-R-A",
                             [["T-R-A", "A"], ["T-R-B", "B"],
                              ["T-R-C", "C"]], "MG-R-1")
        check("在途交接 → 整笔拒绝 HANDOFF_PENDING",
              not r["ok"] and HandoffOps.code(r) == "HANDOFF_PENDING",
              r.get("error", "")[:90])
        q = {s: ops.quota(s)["result"]["quota"]["occupied"]
             for s in HOTLINES}
        check("拒绝后三站名额保持原值 1", q == {"A": 1, "B": 1, "C": 1},
              json.dumps(q))
        for s, t in (("A", "T-R-A"), ("B", "T-R-B"), ("C", "T-R-C")):
            st = ops.get_ticket(s, t)["result"]["ticket"]["status"]
            check(f"{t} 未变为 merged", st != "merged", st)
        ops.withdraw("B", "HO-R-1")
        ops.resume("B", "HO-R-1")
        now = ops.endpoint_now()["result"]["now"]
        ops.raw("X", "SET_FAULTS", {"clock": now})
        ops.slot_set("C", "SL-C", now, now + 600, 2)
        ops.reserve("C", "T-R-C", "SL-C", "RB-R-1")
        r = ops.merge_submit("A", "T-R-A",
                             [["T-R-A", "A"], ["T-R-C", "C"]], "MG-R-2")
        check("可拨出预约 → CALLBACK_ACTIVE",
              not r["ok"] and HandoffOps.code(r) == "CALLBACK_ACTIVE",
              r.get("error", "")[:90])
        ops.cancel("C", "RB-R-1")
        ops.complete("C", "T-R-C")
        r = ops.merge_submit("A", "T-R-A",
                             [["T-R-A", "A"], ["T-R-C", "C"]], "MG-R-3")
        check("已完成工单 → MERGE_CONFLICT",
              not r["ok"] and HandoffOps.code(r) == "MERGE_CONFLICT",
              r.get("error", "")[:90])
        r = ops.merge_submit("A", "T-R-A",
                             [["T-R-A", "A"], ["T-R-B", "C"]], "MG-R-4")
        check("站别报错（B 的单报到 C）→ 未知/冲突拒绝",
              not r["ok"],
              r.get("error", "")[:90])
        q = {s: ops.quota(s)["result"]["quota"]["occupied"]
             for s in HOTLINES}
        check("多次失败后 A/B 各 1 名额，C 已归还", q ==
              {"A": 1, "B": 1, "C": 0}, json.dumps(q))
        r = ops.merge_submit("A", "T-R-A",
                             [["T-R-A", "A"], ["T-R-B", "B"]], "MG-R-5")
        check("障碍解除后同一参与集可成功归并",
              r["ok"] and r["result"]["settled"] is True,
              r.get("error", ""))
        check("成功后 A=1（主单）、B=0",
              ops.quota("A")["result"]["quota"]["occupied"] == 1
              and ops.quota("B")["result"]["quota"]["occupied"] == 0)
        for s in HOTLINES:
            st = station_state(root + "/c", s)
            check(f"C 段 {s} 归并不变量自洽",
                  merge_invariants(st, s)["ok"],
                  str(merge_invariants(st, s)["problems"]))

    # ==================================================================
    section("D. 主单转交后再归并：最早原号跟到最新主单")
    with Cluster(root + "/d", band=33) as c:
        c.bootstrap({"A": 0, "B": 0, "C": 0})
        for s in "abc":
            write_capacity_file(os.path.join(root + "/d", s), 3)
        c.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/d")
        for s, t in (("A", "T-D-A"), ("B", "T-D-B"), ("C", "T-D-C")):
            ops.create(s, t)
        r1 = ops.merge_submit("A", "T-D-A",
                              [["T-D-A", "A"], ["T-D-B", "B"],
                               ["T-D-C", "C"]], "MG-D-1")
        check("第一笔归并成功", r1["ok"] and r1["result"]["settled"])
        for s, t, to in (("A", "T-D-A", "B"),):
            ops.request(s, t, to, "HO-D-1")
            ops.confirm(to, "HO-D-1")
        check("主单转交后 B 持有 1 名额，A 释放",
              ops.quota("B")["result"]["quota"]["occupied"] == 1
              and ops.quota("A")["result"]["quota"]["occupied"] == 0)
        ops.create("B", "T-D-E")
        r2 = ops.merge_submit("B", "T-D-E",
                              [["T-D-A", "B"], ["T-D-E", "B"]], "MG-D-2")
        check("第二笔归并把旧主单并入新主单",
              r2["ok"] and r2["result"]["settled"]
              and set(r2["result"]["members_ticket_ids"]) >=
              {"T-D-A", "T-D-B", "T-D-C"},
              json.dumps(r2.get("result", {}).get("members_ticket_ids")))
        expected = {"T-D-A", "T-D-B", "T-D-C", "T-D-E"}
        for t in expected:
            q = merge_ticket_resolve(root + "/d", t)
            check(f"最早原号 {t} 解析到最新主单 T-D-E（四个号）",
                  q["master_id"] == "T-D-E" and not q["pending"]
                  and set(q["ticket_ids"] or []) == expected,
                  f"{q['master_id']} {q['ticket_ids']}")
        quota = {s: ops.quota(s)["result"]["quota"] for s in HOTLINES}
        check("链式归并后只剩新主单占名额",
              quota["B"]["occupied"] == 1
              and quota["A"]["occupied"] == 0
              and quota["C"]["occupied"] == 0)
        ops.complete("B", "T-D-E")
        for s in HOTLINES:
            inv = station_quota_on_disk(root + "/d", s)
            check(f"D 段 {s} 账本归零且自洽",
                  inv["ok"] and inv["occupied"] == 0, str(inv))
        p = cli("merged", "T-D-C", cluster_dir=root + "/d")
        check("CLI merged 解析最新主单 T-D-E",
              p.returncode == 0 and
              json.loads(p.stdout)["master_id"] == "T-D-E",
              p.stdout[:100] + p.stderr[:80])
        p = cli("merge-status", "MG-D-2", cluster_dir=root + "/d")
        check("CLI merge-status 三站聚合为 committed",
              p.returncode == 0 and
              json.loads(p.stdout)["summary"]["outcome"] == "committed",
              p.stdout[:100])
        p = cli("merge", "A", "T-D-A", "--ticket", "T-D-A@A",
                cluster_dir=root + "/d")
        check("CLI merge 对已完成主单明确拒绝",
              p.returncode != 0, p.stderr[:130])

    # ==================================================================
    section("E. 落盘后回包前重启：待确认 → 原号结清")
    with Cluster(root + "/e", band=34) as c:
        c.bootstrap({"A": 0, "B": 0, "C": 0})
        for s in "abc":
            write_capacity_file(os.path.join(root + "/e", s), 3)
        c.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/e")
        for s, t in (("A", "T-E-A"), ("B", "T-E-B"), ("C", "T-E-C")):
            ops.create(s, t)
        crash = ops.merge_submit("A", "T-E-A",
                                 [["T-E-A", "A"], ["T-E-B", "B"],
                                  ["T-E-C", "C"]], "MG-E-1",
                                 crash_after_commit="crash_after_commit")
        check("提交回包丢失（连接中断）", not crash["ok"])
        proc = c.procs.pop("A")
        proc.wait(timeout=8)
        check("A 在落盘后被杀（137）", proc.returncode == 137,
              str(proc.returncode))
        a = json.load(open(os.path.join(root + "/e", "a", "state.json")))
        check("A 磁盘已 committed（决定权威）",
              a["merges"]["MG-E-1"]["phase"] == "committed"
              and "T-E-A" in a["quota"]["entries"])
        b = json.load(open(os.path.join(root + "/e", "b", "state.json")))
        cst = json.load(open(os.path.join(root + "/e", "c", "state.json")))
        check("B/C 仍是 prepared，工单原样、名额保留",
              b["merges"]["MG-E-1"]["phase"] == "prepared"
              and cst["merges"]["MG-E-1"]["phase"] == "prepared"
              and b["tickets"]["T-E-B"]["status"] != "merged"
              and cst["tickets"]["T-E-C"]["status"] != "merged")
        q = merge_ticket_resolve(root + "/e", "T-E-B")
        check("未确认时查询报 pending，不返回部分集合",
              q["pending"] and q["ticket_ids"] is None, json.dumps(q)[:90])
        res = ops.complete("B", "T-E-B")
        check("B 不能抢先完成参与单（MERGE_PENDING）",
              not res["ok"] and HandoffOps.code(res) == "MERGE_PENDING",
              res.get("error", "")[:70])
        res = ops.request("C", "T-E-C", "A", "HO-E-X")
        check("C 不能抢先转出参与单（MERGE_PENDING）",
              not res["ok"] and HandoffOps.code(res) == "MERGE_PENDING",
              res.get("error", "")[:70])
        res = ops.reserve("B", "T-E-B", "SL-NONE", "RB-E-X")
        check("B 不能为参与单预约（HANDOFF_PENDING/MERGE_PENDING）",
              not res["ok"], res.get("error", "")[:70])
        ops.create("B", "T-E-OTHER")
        d = ops.complete("B", "T-E-OTHER")
        check("断联期无关工单可建可完成",
              d["ok"] and d["result"]["quota"]["occupied"] == 1
              and set(d["result"]["quota"]["entries"]) == {"T-E-B"},
              json.dumps(d.get("result", {}).get("quota", {})))
        check("参与站仍各保留 1 个名额",
              ops.quota("B")["result"]["quota"]["occupied"] == 1
              and ops.quota("C")["result"]["quota"]["occupied"] == 1)
        c.start_node("A")
        c.wait_ready(["A"])
        rr = ops.merge_resume("A", "MG-E-1")
        check("原号续办后 committed 且 settled",
              rr["ok"] and rr["result"]["phase"] == "committed"
              and rr["result"]["settled"] is True, rr.get("error", ""))
        q = merge_ticket_resolve(root + "/e", "T-E-C")
        check("结清后原号解析到主单与完整集合",
              q["master_id"] == "T-E-A" and not q["pending"]
              and set(q["ticket_ids"] or []) ==
              {"T-E-A", "T-E-B", "T-E-C"},
              f"{q['master_id']} {q['ticket_ids']}")
        check("结清后只有主站 A 占 1 名额",
              ops.quota("A")["result"]["quota"]["occupied"] == 1
              and ops.quota("B")["result"]["quota"]["occupied"] == 0
              and ops.quota("C")["result"]["quota"]["occupied"] == 0)
        again = ops.merge_resume("A", "MG-E-1")
        check("再次续办幂等，不重复结清",
              again["ok"]
              and again["result"]["quota"]["occupied"] == 1
              and ops.quota("B")["result"]["quota"]["occupied"] == 0)
        repeated = ops.merge_submit(
            "A", "T-E-A", [["T-E-A", "A"], ["T-E-B", "B"],
                            ["T-E-C", "C"]], "MG-E-1")
        check("结清后同号同内容重送返回该笔结果",
              repeated["ok"] and repeated["result"]["idempotent"] is True
              and repeated["result"]["phase"] == "committed")
        for s in HOTLINES:
            inv = station_quota_on_disk(root + "/e", s)
            st = station_state(root + "/e", s)
            check(f"E 段 {s} 结清后账本自洽",
                  inv["ok"] and merge_invariants(st, s)["ok"],
                  str(inv["problems"]))

    # ==================================================================
    section("F. 归并与完成/交互相撞")
    with Cluster(root + "/f", band=35) as c:
        c.bootstrap({"A": 0, "B": 0, "C": 0})
        for s in "abc":
            write_capacity_file(os.path.join(root + "/f", s), 3)
        c.start(nodes=["A", "B", "C"])
        ops = HandoffOps(root + "/f")
        # Deterministic: complete master first, merge later -> refused.
        ops.create("A", "T-F-A")
        ops.create("B", "T-F-B")
        ops.complete("A", "T-F-A")
        r = ops.merge_submit("A", "T-F-A", [["T-F-A", "A"], ["T-F-B", "B"]],
                             "MG-F-1")
        check("已完成工单参与归并被拒", not r["ok"],
              r.get("error", "")[:80])
        ops.complete("B", "T-F-B")
        # Deterministic: merge first, complete later -> merged is terminal.
        ops.create("A", "T-F-C")
        ops.create("B", "T-F-D")
        r = ops.merge_submit("A", "T-F-C", [["T-F-C", "A"], ["T-F-D", "B"]],
                             "MG-F-2")
        check("归并先完成后，原完成操作被拒",
              r["ok"] and not ops.complete("B", "T-F-D")["ok"])
        ops.complete("A", "T-F-C")
        # Concurrent merge x completion on the loser ticket.
        rounds = 5
        outcomes = {"merge": 0, "complete": 0, "other": 0}
        for k in range(rounds):
            a_t, b_t = f"T-FA-{k}", f"T-FB-{k}"
            ops.create("A", a_t)
            ops.create("B", b_t)
            o1, o2 = HandoffOps(root + "/f"), HandoffOps(root + "/f")
            barrier = threading.Barrier(2)

            def do_merge():
                barrier.wait()
                return o1.merge_submit("A", a_t,
                                       [[a_t, "A"], [b_t, "B"]],
                                       f"MG-FC-{k}")

            def do_complete():
                barrier.wait()
                return o2.complete("B", b_t)

            with ThreadPoolExecutor(max_workers=2) as pool:
                fm = pool.submit(do_merge)
                fc = pool.submit(do_complete)
                mr = fm.result(timeout=20)
                cr = fc.result(timeout=20)
            m_ok = bool(mr.get("ok") and mr["result"]["settled"])
            c_ok = bool(cr.get("ok"))
            if m_ok and not c_ok:
                outcomes["merge"] += 1
            elif c_ok and not m_ok:
                outcomes["complete"] += 1
            else:
                outcomes["other"] += 1
            # Whatever the order, exactly one of the two facts is true:
            # either B's ticket merged, or it was completed.
            t = ops.get_ticket("B", b_t)
            status = (t.get("result", {}).get("ticket") or {}).get("status")
            check(f"F 并发{k}：结果等价于某顺序（合并→merged / 完成→done）",
                  (m_ok and status == "merged") or
                  (c_ok and status == "done") or
                  (not m_ok and not c_ok and status in ("open", "active")),
                  f"merge={m_ok} complete={c_ok} status={status}")
            st = station_state(root + "/f", "B")
            check(f"F 并发{k}：B 账本无矛盾",
                  merge_invariants(st, "B")["ok"],
                  str(merge_invariants(st, "B")["problems"]))
            for s in HOTLINES:
                st2 = station_state(root + "/f", s)
                for tid, rec in st2["tickets"].items():
                    if rec.get("status") in ("open", "active") and \
                            rec.get("owner") == s:
                        ops.complete(s, tid)
        print(f"  相撞分布: {outcomes}")
        check("并发相撞没有不可解释结果", outcomes["other"] == 0,
              json.dumps(outcomes))
        for s in HOTLINES:
            inv = station_quota_on_disk(root + "/f", s)
            check(f"F 段收尾 {s} 名额归零", inv["ok"] and inv["occupied"] == 0,
                  str(inv))

    # ==================================================================
    # ==================================================================
    print("\n=== checks summary ===")
    passed = sum(1 for _, ok, _ in results if ok)
    print(f"{passed}/{len(results)} checks passed; suite failures={failures}")
    print(f"cluster root: {root}")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
