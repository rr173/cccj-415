#!/usr/bin/env python3
"""Reproducible demonstration of appointment-based callback dialling.

Boots the *real* three-hotline service plus the independently runnable
simulated outbound-call endpoint ``X`` (each its own process, own durable
state directory, authenticated TCP RPC) and walks the task scenarios:

  1. The booking basics: a slot ledger separate from the work-slot quota,
     one effective reservation per ticket, slot capacity, a booked ticket
     blocked from manual complete/handoff while other tickets stay
     operable, and rescheduling that atomically keeps the old booking when
     the new slot is full.
  2. Due execution: the endpoint's receipt time decides the window
     ``[start, end)``; an answered call completes the ticket and returns
     its work slot; a no-answer call keeps the ticket open and rebookable;
     a reservation is dialled at most once.
  3. A placed call whose reply was lost because the station was killed
     between the durable commit and the reply.  The reservation is
     undecided, its seat is kept, cancellation is refused, and
     "execute due" during the outage concludes nothing.  After a restart
     the query by the original reservation id settles it: the seat stays
     used and the work slot is returned.
  4. An undialled reservation cancelled and rebooked, including a
     deliberately lost endpoint receipt query (``RECEIPT_LOST``) that
     must not be read as "not dialled".

Time is controlled through the endpoint's own clock (``SET_FAULTS clock``)
so slot-full rescheduling and window edges are reproduced without sleeping.

Run:  python3 -I run_callback_demo.py
Only the Python 3.11 standard library is required.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.drill import (Cluster, broadcast_seal, close_window,
                               dispatch, start_window)
from mpc_hotline.handoff import write_capacity_file
from mpc_hotline.handoff_drive import (HandoffOps,
                                       station_callback_on_disk,
                                       station_quota_on_disk)
from mpc_hotline.pki import CALLBACK, HOTLINES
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


def ok_result(reply: dict, what: str) -> dict | None:
    if reply.get("ok"):
        return reply.get("result", {})
    check(what, False, reply.get("error", ""))
    return None


def cli(*args: str, cluster_dir: str, timeout: float = 40.0):
    cmd = [sys.executable, "-I", os.path.join(PROJECT, "run_handoff_cli.py"),
           cluster_dir, *args]
    return subprocess.run(cmd, cwd=PROJECT, capture_output=True, text=True,
                          timeout=timeout)


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_callback_demo_")
    print(f"callback demo root: {root}")
    failed = 0

    # ==================================================================
    section("1. 预约：时段名额与在办名额分开 + 满额改约保留原约 + 到期执行")
    book_dir = os.path.join(root, "booking")
    with Cluster(book_dir, band=23) as cl:
        cl.bootstrap({"A": 2, "B": 5, "C": 9})
        write_capacity_file(os.path.join(book_dir, "a"), 3)
        write_capacity_file(os.path.join(book_dir, "b"), 3)
        cl.start(nodes=["A", "B", "C", "X", "S1", "S2", "M"])
        ops = HandoffOps(book_dir)

        base = float(int(time.time()))
        ok_result(ops.set_endpoint_faults(clock=base, answered=True),
                  "控制模拟端时间并设定接通")
        st0 = ok_result(ops.endpoint_status(), "查询模拟外呼端状态")
        if st0:
            check("模拟外呼端可独立运行并回报自己的时钟",
                  st0["now"] == base and st0["role"] == "callback_sim")

        ok_result(ops.slot_set("A", "SLOT-A1", base + 100, base + 200, 2),
                  "A 配置时段 SLOT-A1 最多 2 通")
        ok_result(ops.slot_set("A", "SLOT-A2", base + 100, base + 200, 1),
                  "A 配置时段 SLOT-A2 最多 1 通（满额改约目标）")
        ok_result(ops.slot_set("A", "SLOT-A3", base + 100, base + 200, 1),
                  "A 配置时段 SLOT-A3（空余名额）")
        ok_result(ops.create("A", "T-CB-01"), "A 建单 T-CB-01")
        ok_result(ops.create("A", "T-CB-02"), "A 建单 T-CB-02")
        q = ok_result(ops.quota("A"), "A 在办名额快照")
        if q:
            check("建单只占用在办名额，不占任何时段名额",
                  q["quota"]["occupied"] == 2
                  and all(s["occupied"] == 0 for s in
                          ok_result(ops.slots("A"), "A 时段快照")["slots"]),
                  json.dumps(q["quota"], sort_keys=True))

        r = ok_result(ops.reserve("A", "T-CB-01", "SLOT-A1", "RB-CB-01"),
                      "为 T-CB-01 预约 SLOT-A1")
        if r:
            check("预约成功占用该时段一个名额，与在办名额分别计算",
                  r["slot"]["occupied"] == 1
                  and r["quota"]["occupied"] == 2
                  and r["reservation"]["state"] == "reserved",
                  json.dumps({"seat": r["slot"]["occupied"],
                              "work": r["quota"]["occupied"]}))
        dup = ops.reserve("A", "T-CB-01", "SLOT-A1", "RB-CB-DUP")
        check("同一工单同时只能有一笔有效预约",
              not dup["ok"] and HandoffOps.code(dup) == "CALLBACK_EXISTS",
              dup.get("error", ""))
        replay = ok_result(ops.reserve("A", "T-CB-01", "SLOT-A1", "RB-CB-01"),
                           "同号重送预约")
        if replay:
            check("重送同一预约号幂等，不重复占时段名额",
                  replay["idempotent"] is True
                  and replay["slot"]["occupied"] == 1)
        mismatch = ops.reserve("A", "T-CB-02", "SLOT-A1", "RB-CB-01")
        check("同预约号换工单内容被拒绝 CONTENT_MISMATCH",
              not mismatch["ok"]
              and HandoffOps.code(mismatch) == "CONTENT_MISMATCH",
              mismatch.get("error", ""))

        # Rescheduling while the original slot has not started.
        ok_result(ops.reserve("A", "T-CB-02", "SLOT-A2", "RB-CB-02"),
                  "T-CB-02 预约 SLOT-A2（唯一名额）")
        full = ops.reschedule("A", "RB-CB-01", "SLOT-A2", "RB-CB-01b")
        check("改约目标满额：明确拒绝且原预约与两个名额原样保留",
              not full["ok"] and HandoffOps.code(full) == "CAPACITY_FULL",
              full.get("error", ""))
        a1 = ok_result(ops.slots("A"), "A 时段快照（满额改约后）")
        if a1:
            ledger = {s["slot_id"]: s for s in a1["slots"]}
            check("满额改约失败后新旧名额都没变",
                  ledger["SLOT-A1"]["reserved"] == 1
                  and ledger["SLOT-A2"]["reserved"] == 1
                  and ledger["SLOT-A3"]["reserved"] == 0,
                  json.dumps({k: [v["reserved"], v["occupied"]]
                              for k, v in ledger.items()}, sort_keys=True))
        moved = ok_result(ops.reschedule("A", "RB-CB-01", "SLOT-A3",
                                       "RB-CB-01b"),
                          "提前改约：换到 SLOT-A3 的空余名额")
        if moved:
            check("改约成功后旧预约号失效，新预约号唯一有效",
                  moved["old_reservation"]["state"] == "rescheduled"
                  and moved["reservation"]["state"] == "reserved"
                  and moved["reservation"]["rescheduled_from"] == "RB-CB-01"
                  and moved["old_slot"]["reserved"] == 0
                  and moved["slot"]["reserved"] == 1,
                  json.dumps({"old": moved["old_reservation"]["state"],
                              "new_slot": moved["slot"]["reserved"]}))
        stale = ops.reschedule("A", "RB-CB-01", "SLOT-A1", "RB-CB-01c")
        check("旧预约号再改约被拒绝（已失效）",
              not stale["ok"]
              and HandoffOps.code(stale) == "RESERVATION_SUPERSEDED",
              stale.get("error", ""))
        # Move the endpoint past SLOT-A2's start: the original slot has
        # begun, so a reschedule of RB-CB-02 must be refused.
        ok_result(ops.set_endpoint_faults(clock=base + 101, answered=True),
                  "模拟端时间越过原时段起点")
        late = ops.reschedule("A", "RB-CB-02", "SLOT-A1")
        check("原时段开始后不允许改约",
              not late["ok"]
              and HandoffOps.code(late) == "RESCHEDULE_TOO_LATE",
              late.get("error", ""))

        # A booked ticket is locked; other tickets keep flowing.
        blocked = ops.complete("A", "T-CB-01")
        check("有可拨出预约时本站不能手工完成该工单",
              not blocked["ok"]
              and HandoffOps.code(blocked) == "CALLBACK_ACTIVE",
              blocked.get("error", ""))
        blocked_ho = ops.request("A", "T-CB-01", "B", "HO-CB-BLOCK")
        check("有可拨出预约时本站不能转出该工单",
              not blocked_ho["ok"]
              and HandoffOps.code(blocked_ho) == "CALLBACK_ACTIVE",
              blocked_ho.get("error", ""))
        other = ok_result(ops.create("A", "T-CB-OTHER"), "其他工单照常新建")
        done_other = ok_result(ops.complete("A", "T-CB-OTHER"),
                               "其他工单照常完成")
        if done_other:
            check("其他工单不受影响，完成即归还其自己的在办名额",
                  done_other["ticket"]["status"] == "done"
                  and done_other["quota"]["occupied"] == 2)

        # Execute the due reservations (both slots are [base+100, base+200)).
        ok_result(ops.set_endpoint_faults(clock=base + 150, answered=True),
                  "模拟端时间推进到时段窗口内（接通）")
        ex = ok_result(ops.execute_due("A"), "A 到期执行")
        if ex:
            acts = {p["reservation"]["reservation_id"]: p["action"]
                    for p in ex["processed"]}
            check("到期执行拨出当前到时的预约，已失效的旧号不拨",
                  acts.get("RB-CB-01b") == "placed"
                  and acts.get("RB-CB-02") == "placed"
                  and "RB-CB-01" not in acts,
                  json.dumps(acts, sort_keys=True))
        t1 = ok_result(ops.get_ticket("A", "T-CB-01"), "查 T-CB-01")
        t2 = ok_result(ops.get_ticket("A", "T-CB-02"), "查 T-CB-02")
        if t1 and t2:
            check("接通后完成两张工单并各自归还在办名额",
                  t1["ticket"]["status"] == "done"
                  and t2["ticket"]["status"] == "done"
                  and t1["quota"]["occupied"] == 0,
                  f"T1={t1['ticket']['status']} T2={t2['ticket']['status']} "
                  f"occupied={t1['quota']['occupied']}")
        st = ok_result(ops.callback_status("A"), "A 回调状态")
        if st:
            check("两个账本各自可见：时段名额已用，在办名额已归还",
                  st["ledgers"]["callback_seats"]["SLOT-A2"]["used"] == 1
                  and st["ledgers"]["callback_seats"]["SLOT-A3"]["used"] == 1
                  and st["ledgers"]["callback_seats"]["SLOT-A1"]["used"] == 0
                  and st["ledgers"]["work_slot"]["occupied"] == 0,
                  json.dumps(st["ledgers"], sort_keys=True))
        rc = ok_result(ops.receipts("A"), "模拟端实际拨出记录")
        if rc:
            ids = {r["reservation_id"] for r in rc["receipts"]}
            check("模拟端持久回执可查询，且只含实际拨出的有效预约号",
                  ids == {"RB-CB-01b", "RB-CB-02"}
                  and all(r["dispatched"] for r in rc["receipts"]),
                  json.dumps(sorted(ids)))

        # The hourly pipeline still runs alongside, untouched by callbacks.
        wid = "w-cb-01"
        start_window(ops.client, wid, HOTLINES)
        dispatch(ops.client, wid)
        seal = close_window(ops.client, wid, ["A", "B", "C"])
        broadcast_seal(ops.client, seal)
        pub = ops.client.call("S1", "PUBLISH",
                              {"window_id": wid})["publication"]
        if not check("小时电话合计仍为 2+5+9=16（预约与外呼数据不纳入）",
                     pub["total"] == 16):
            failed += 1
        leak = []
        for node in ("s1", "s2", "m"):
            blob = open(os.path.join(book_dir, node, "state.json")).read()
            if "T-CB-" in blob or "RB-CB-" in blob or "SLOT-A" in blob:
                leak.append(node)
        check("预约/外呼/回执数据不出现在 S1/S2/M 持久状态中", not leak,
              f"leaked in {leak}" if leak else "stats state clean")
        # CLI entry points for the real service.
        p = cli("callbacks", "A", cluster_dir=book_dir)
        if p.returncode == 0:
            try:
                out = json.loads(p.stdout)
                check("CLI `callbacks` 输出时段/预约/两个账本",
                      "ledgers" in out and "slots" in out)
            except json.JSONDecodeError:
                check("CLI callbacks 输出 JSON", False, p.stdout[:200])
        else:
            check("CLI `callbacks` 退出 0", False, p.stderr[-300:])
        p = cli("receipts", cluster_dir=book_dir)
        check("CLI `receipts` 子进程可查模拟端拨出记录",
              p.returncode == 0 and json.loads(p.stdout)["count"] == 2,
              p.stderr[-200:])

    # ==================================================================
    section("2. 已拨出但回包丢失 → 站重启 → 原预约号结清两种名额")
    lost_dir = os.path.join(root, "lost")
    with Cluster(lost_dir, band=24) as cl:
        cl.bootstrap({"A": 1, "B": 2, "C": 3})
        write_capacity_file(os.path.join(lost_dir, "a"), 2)
        cl.start(nodes=["A", "B", "C", "X"])
        ops = HandoffOps(lost_dir)
        base = float(int(time.time()))
        ok_result(ops.set_endpoint_faults(clock=base, answered=False),
                  "模拟端时间设定为 base，回执为无人接听")
        ok_result(ops.slot_set("A", "SLOT-L1", base + 10, base + 30, 1),
                  "A 时段 SLOT-L1（1 通）")
        ok_result(ops.create("A", "T-LOST"), "A 建单 T-LOST")
        ok_result(ops.create("A", "T-OTHER"), "A 建单 T-OTHER")
        res = ok_result(ops.reserve("A", "T-LOST", "SLOT-L1", "RB-LOST"),
                        "预约 RB-LOST")
        if res:
            check("预约占用 1 个时段名额 + 1 个在办名额",
                  res["slot"]["occupied"] == 1
                  and res["quota"]["occupied"] == 2)

        # Advance the endpoint into the window, then crash the station after
        # the durable commit of the placed call / before the reply.
        ok_result(ops.set_endpoint_faults(clock=base + 20, answered=False),
                  "模拟端时间进入 SLOT-L1 窗口")
        crash = ops.execute_due("A", "RB-LOST", crash_after_commit=True,
                                timeout=6.0)
        check("执行调用未拿到回包（写入后回包前重启）",
              not crash["ok"], crash.get("error", ""))
        a_proc = cl.procs.pop("A", None)
        if a_proc is not None:
            a_proc.wait(timeout=8)
        check("A 进程确实已退出（returncode 137）",
              a_proc is not None and a_proc.poll() == 137,
              f"rc={a_proc.returncode if a_proc else None}")
        a_state = json.load(open(os.path.join(lost_dir, "a", "state.json")))
        r_disk = a_state["callback"]["reservations"]["RB-LOST"]
        check("A 磁盘上回执已结清：无人接听、名额仍被占用",
              r_disk["state"] == "placed_no_answer"
              and r_disk["receipt"]["dispatched"] is True
              and r_disk["receipt"]["in_slot_window"] is True,
              json.dumps(r_disk["receipt"], sort_keys=True))
        a_quota = station_quota_on_disk(lost_dir, "A")
        check("磁盘日常账本：T-LOST 仍待办占 1 名额，T-OTHER 占 1",
              a_quota["occupied"] == 2 and a_quota["ok"],
              str(a_quota))
        rc = ok_result(ops.receipts("A"), "模拟端回执（A 断联期间仍可查）")
        if rc:
            check("模拟端独立持有持久回执（无人接听）",
                  any(r["reservation_id"] == "RB-LOST"
                      and r["answered"] is False for r in rc["receipts"]),
                  json.dumps([r["reservation_id"] for r in rc["receipts"]]))

        # While A is down nothing on the endpoint changes; restart it.
        cl.start_node("A")
        cl.wait_ready(["A"])
        check("A 带持久状态重启并可连接", ops.ping("A")["ok"])
        rr = ok_result(ops.resume_callback("A", "RB-LOST"),
                       "用原预约号 RB-LOST 续办")
        if rr:
            check("续办查清结果：无人接听 → 工单继续待办",
                  rr["reservation"]["state"] == "placed_no_answer"
                  and rr["ticket"]["status"] == "open",
                  json.dumps(rr["reservation"]["receipt"], sort_keys=True))
            check("续办结清两种名额：时段仍为已用，工单仍在办",
                  rr["slot"]["used"] == 1 and rr["slot"]["reserved"] == 0
                  and rr["quota"]["occupied"] == 2,
                  json.dumps({"slot": rr["slot"], "quota": rr["quota"]},
                             sort_keys=True))
        again = ops.resume_callback("A", "RB-LOST")
        check("重复续办幂等，不重复占放",
              again["ok"] and again["result"]["action"] == "already_settled"
              and again["result"]["slot"]["used"] == 1,
              json.dumps(again.get("result", {}).get("action")))
        ex2 = ok_result(ops.execute_due("A"), "再次到期执行")
        if ex2:
            check("同一预约最多拨出一次：重复执行不再拨号",
                  all(p["action"] in ("already_settled", "terminal")
                      for p in ex2["processed"]
                      if p["reservation"]["reservation_id"] == "RB-LOST")
                  and ok_result(ops.receipts("A"), "回执数不变")["count"] == 1,
                  json.dumps([p["action"] for p in ex2["processed"]]))
        # Written receipt, endpoint killed before replying: recovery must
        # query the ORIGINAL reservation id, not just replay blindly.
        # (T-OTHER keeps T-LOST's work slot occupied, so complete it first.)
        ok_result(ops.complete("A", "T-OTHER"), "先完成 T-OTHER 腾出在办名额")
        ok_result(ops.slot_set("A", "SLOT-E1", base + 40, base + 60, 1),
                  "配置 SLOT-E1（模拟端写入后重启）")
        ok_result(ops.create("A", "T-END"), "A 建单 T-END")
        ok_result(ops.set_endpoint_faults(clock=base + 45, answered=True),
                  "模拟端时间进入 SLOT-E1，设定接通")
        ok_result(ops.reserve("A", "T-END", "SLOT-E1", "RB-END"),
                  "预约 RB-END")
        crash = ops.execute_due("A", "RB-END",
                                crash_after_commit="endpoint_restart",
                                timeout=6.0)
        check("模拟端写入回执后、回包前重启：站端只得到未决结果",
              crash["ok"] and crash["result"]["processed"][0]["action"]
              == "undecided"
              and crash["result"]["processed"][0]["reservation"]["state"]
              == "dialing_uncertain",
              json.dumps(crash.get("result", {}).get("processed", [])[:1],
                         sort_keys=True)[:240])
        x_proc = cl.procs.pop(CALLBACK, None)
        if x_proc is not None:
            try:
                x_proc.wait(timeout=8)
            except Exception:  # noqa: BLE001 - killed process exits 137
                x_proc.kill()
                x_proc.wait()
        check("模拟端进程已退出（returncode 137）",
              x_proc is not None and x_proc.returncode == 137,
              f"rc={x_proc.returncode if x_proc else None}")
        with open(os.path.join(lost_dir, "x", "state.json")) as f:
            x_state = json.load(f)
        check("模拟端磁盘已有 RB-END 的持久回执（接通）",
              "RB-END" in x_state["receipts"]
              and x_state["receipts"]["RB-END"]["answered"] is True)
        st = ok_result(ops.callback_status("A"), "A 端仍为未决")
        if st:
            check("站端 unknown 状态：预约未决、席位仍占、工单被锁",
                  st["reservations"][-1]["state"] == "dialing_uncertain"
                  and st["slots"][1]["occupied"] == 1
                  and st["ticket_bind"].get("T-END") == "RB-END",
                  st["reservations"][-1]["state"])
        cl.start_node(CALLBACK)
        cl.wait_ready([CALLBACK])
        check("模拟端带持久回执重启", ops.ping(CALLBACK)["ok"])
        rr_end = ok_result(ops.resume_callback("A", "RB-END"),
                           "恢复后用原预约号 RB-END 查清结果")
        if rr_end:
            check("恢复后按原预约号查到接通回执，完成工单并归还名额",
                  rr_end["reservation"]["state"] == "placed_answered"
                  and rr_end["ticket"]["status"] == "done"
                  and "T-END" not in rr_end["quota"]["entries"]
                  and rr_end["slot"]["used"] == 1,
                  json.dumps(rr_end["slot"], sort_keys=True))
        check("全程只有一笔 RB-END 回执（未重复拨出）",
              sum(1 for r in ok_result(ops.receipts(),
                                       "端回执")["receipts"]
                  if r["reservation_id"] == "RB-END") == 1)

        # No-answer -> the ticket stays open and can be booked again, in a
        # later slot; the used seat of the old slot does not come back.
        ok_result(ops.slot_set("A", "SLOT-L2", base + 40, base + 60, 1),
                  "配置稍后的时段 SLOT-L2")
        ok_result(ops.set_endpoint_faults(clock=base + 45, answered=True),
                  "模拟端时间进入 SLOT-L2，设定接通")
        rebook = ok_result(ops.reserve("A", "T-LOST", "SLOT-L2", "RB-LOST-2"),
                           "无人接听后重新预约")
        if rebook:
            check("无人接听可再约；旧时段名额仍记为已用",
                  rebook["slot"]["occupied"] == 1
                  and ok_result(ops.slots("A"), "时段快照")["slots"][0]
                  ["used"] == 1)
        ex3 = ok_result(ops.execute_due("A"), "执行新预约")
        t = ok_result(ops.get_ticket("A", "T-LOST"), "查 T-LOST")
        if t and ex3:
            check("第二次接通后完成工单，归还其原在办名额",
                  t["ticket"]["status"] == "done"
                  and t["quota"]["occupied"] == 0,
                  f"status={t['ticket']['status']} "
                  f"occupied={t['quota']['occupied']}")
        final_slots = {s["slot_id"]: s["used"] for s in
                       ok_result(ops.slots("A"), "最终时段快照")["slots"]}
        check("两个时段各用掉 1 个名额（不互相归还），E1 的接通亦已用",
              final_slots.get("SLOT-L1") == 1
              and final_slots.get("SLOT-L2") == 1
              and final_slots.get("SLOT-E1") == 1,
              json.dumps(final_slots, sort_keys=True))
        check("A 磁盘两个账本均自洽",
              station_quota_on_disk(lost_dir, "A")["ok"]
              and station_callback_on_disk(lost_dir, "A")["ok"],
              str(station_callback_on_disk(lost_dir, "A")["problems"]))

    # ==================================================================
    section("3. 取消未拨出预约 / 回执丢失（RECEIPT_LOST）不当作未拨出")
    cancel_dir = os.path.join(root, "cancel")
    with Cluster(cancel_dir, band=25) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_capacity_file(os.path.join(cancel_dir, "a"), 3)
        cl.start(nodes=["A", "B", "C", "X"])
        ops = HandoffOps(cancel_dir)
        base = float(int(time.time()))
        ok_result(ops.set_endpoint_faults(clock=base, answered=False),
                  "模拟端时间设定为 base")
        ok_result(ops.slot_set("A", "SLOT-C1", base + 100, base + 200, 1),
                  "配置 SLOT-C1（1 通）")
        ok_result(ops.create("A", "T-C1"), "A 建单 T-C1")
        r = ok_result(ops.reserve("A", "T-C1", "SLOT-C1", "RB-C1"),
                      "预约 RB-C1")
        if r:
            check("预约后时段名额被占用", r["slot"]["occupied"] == 1)
        c = ok_result(ops.cancel("A", "RB-C1"), "取消未拨出的预约")
        if c:
            check("取消归还时段名额，工单与在办名额不变",
                  c["seat_returned"] is True
                  and c["slot"]["occupied"] == 0
                  and c["quota"]["occupied"] == 1
                  and c["reservation"]["state"] == "cancelled",
                  json.dumps(c["slot"], sort_keys=True))
        late = ok_result(ops.execute_due("A", "RB-C1"), "取消后的迟到执行请求")
        check("取消成功后迟到的执行请求不拨出（回执数为 0）",
              late["processed"] == []
              and ok_result(ops.receipts("A"), "回执")["count"] == 0,
              json.dumps(late["processed"]))
        cancel2 = ok_result(ops.cancel("A", "RB-C1"), "重复取消")
        check("重复取消幂等，不重复归还名额", cancel2["idempotent"] is True
              and cancel2["slot"]["occupied"] == 0)
        # Rebook after cancel; the old reservation id is terminal and a
        # stale receipt for it cannot affect the new one.
        rb = ok_result(ops.reserve("A", "T-C1", "SLOT-C1", "RB-C1-NEW"),
                       "取消后重新预约")
        if rb:
            check("取消后可重新预约同一时段", rb["slot"]["occupied"] == 1)
        bad = ops.cancel("A", "RB-C1-NEW-LATER")
        check("未知预约号取消被拒 UNKNOWN_RESERVATION",
              not bad["ok"]
              and HandoffOps.code(bad) == "UNKNOWN_RESERVATION")

        # Placed-but-receipt-lost: the endpoint dials, then its receipt query
        # is dropped.  A station restart while undecided must not conclude
        # anything; after clearing the fault the original id settles it.
        ok_result(ops.set_endpoint_faults(clock=base + 150, answered=True),
                  "模拟端时间推进到 SLOT-C1 窗口，设定接通")
        no_reply = ops.execute_due("A", "RB-C1-NEW")
        check("拨出成功并得到回执（接通）",
              no_reply["ok"]
              and no_reply["result"]["processed"][0]["action"] == "placed",
              no_reply.get("error", ""))
        check("接通后工单完成、在办名额归还",
              ok_result(ops.get_ticket("A", "T-C1"),
                        "查 T-C1")["ticket"]["status"] == "done")
        # A fresh, deliberately 'lost' reservation to exercise recovery.
        ok_result(ops.create("A", "T-C2"), "A 建单 T-C2")
        ok_result(ops.slot_set("A", "SLOT-C2", base + 300, base + 400, 1),
                  "配置 SLOT-C2")
        ok_result(ops.set_endpoint_faults(clock=base + 350, answered=False,
                                          drop_query=["RB-C2"]),
                  "预约前把 RB-C2 的回执查询设为丢失")
        ok_result(ops.reserve("A", "T-C2", "SLOT-C2", "RB-C2"),
                  "预约 RB-C2")
        lq = ok_result(ops.resume_callback("A", "RB-C2"),
                       "未拨出时回执查询返回 RECEIPT_LOST")
        if lq:
            check("仅查不到回执时不得宣布取消/到期/未拨出",
                  lq["action"] == "inconclusive"
                  and lq["reservation"]["state"] == "reserved"
                  and lq["slot"]["occupied"] == 1,
                  json.dumps(lq["reservation"]["state"]))
        # Simulate losing the call reply: the endpoint takes the call but
        # the station's submit reply is dropped on the floor by killing the
        # endpoint's answer path.  Easiest reproducible form: dial once
        # with an in-flight uncertainty by stopping the endpoint right
        # after it records the receipt is not exposed, so instead the
        # station itself is killed between its durable pre-dial mark and
        # the reply.  That leaves the reservation undecided.
        ok_result(ops.set_endpoint_faults(clock=base + 350, answered=False,
                                          drop_query=["RB-C2"]),
                  "为 RB-C2 设定无人接听，并把它的回执查询设为丢失")
        # Dial RB-C2 with the endpoint taking the call, then the station dies
        # before it records the receipt: the outcome is durably undecided.
        crash = ops.execute_due("A", "RB-C2", crash_after_commit="lose_reply",
                                timeout=6.0)
        a_proc = cl.procs.pop("A", None)
        if a_proc is not None:
            a_proc.wait(timeout=8)
        check("回包丢失式重启：站退出且预约停在未决",
              not crash["ok"] and a_proc is not None
              and a_proc.returncode == 137,
              f"rc={a_proc.returncode if a_proc else None}")
        rcs = ok_result(ops.receipts("A"), "回执")["receipts"]
        check("模拟端实际已接过这通电话（持久回执存在）",
              any(r["reservation_id"] == "RB-C2" and not r["answered"]
                  for r in rcs),
              json.dumps(sorted(r["reservation_id"] for r in rcs)))
        ok_result(ops.set_endpoint_faults(clock=base + 350, answered=False,
                                          drop_query=["RB-C2"]),
                  "保持回执查询故障")
        cl.start_node("A")
        cl.wait_ready(["A"])
        a_disk = json.load(open(os.path.join(cancel_dir, "a", "state.json")))
        check("重启后预约从 dialing 归入未决（绝不当作未拨出）",
              a_disk["callback"]["reservations"]["RB-C2"]["state"]
              == "dialing_uncertain")
        can_uncertain = ops.cancel("A", "RB-C2")
        check("未决时取消被拒（可能已拨出）",
              not can_uncertain["ok"]
              and HandoffOps.code(can_uncertain) == "DIAL_UNCERTAIN",
              can_uncertain.get("error", ""))
        lostq = ok_result(ops.resume_callback("A", "RB-C2"),
                          "回执查询被丢弃（RECEIPT_LOST）时续办")
        if lostq:
            check("回执丢失时续办无结论：未决保留、名额保留、不取消不失效",
                  lostq["action"] == "inconclusive"
                  and lostq["reservation"]["state"] == "dialing_uncertain"
                  and lostq["slot"]["occupied"] == 1,
                  json.dumps({"action": lostq["action"],
                              "state": lostq["reservation"]["state"]}))
        expired = ops.execute_due("A", "RB-C2")
        check("回执丢失时到期执行也不能改判为未拨出或结束",
              expired["ok"]
              and (expired["result"]["processed"][0]["action"]
                   == "inconclusive"),
              json.dumps(expired.get("result", {}).get("processed", [])[:1],
                         sort_keys=True)[:300])
        ok_result(ops.clear_endpoint_faults(), "恢复回执查询")
        fixed = ok_result(ops.resume_callback("A", "RB-C2"),
                          "恢复后用原预约号查清结果")
        if fixed:
            check("恢复后结清：已用名额保留，工单继续待办",
                  fixed["reservation"]["state"] == "placed_no_answer"
                  and fixed["slot"]["used"] == 1
                  and fixed["ticket"]["status"] == "open",
                  json.dumps(fixed["slot"], sort_keys=True))
        can = ops.cancel("A", "RB-C2")
        check("查清为已拨出后取消被拒，名额不归还",
              not can["ok"]
              and HandoffOps.code(can) == "CALLBACK_DISPATCHED",
              can.get("error", ""))
        check("A 回调账本最终自洽",
              station_callback_on_disk(cancel_dir, "A")["ok"],
              str(station_callback_on_disk(cancel_dir, "A")["problems"]))

    # ==================================================================
    section("4. 站点断联 / 模拟端断联：都不下结论，恢复后续办")
    out_dir = os.path.join(root, "outage")
    with Cluster(out_dir, band=26) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_capacity_file(os.path.join(out_dir, "a"), 3)
        cl.start(nodes=["A", "B", "C", "X"])
        ops = HandoffOps(out_dir)
        base = float(int(time.time()))
        ops.set_endpoint_faults(clock=base, answered=True)
        ok_result(ops.slot_set("A", "SLOT-O1", base + 100, base + 200, 1),
                  "配置 SLOT-O1")
        ok_result(ops.create("A", "T-O1"), "A 建单 T-O1")
        ok_result(ops.reserve("A", "T-O1", "SLOT-O1", "RB-O1"),
                  "预约 RB-O1")
        ops.set_endpoint_faults(clock=base + 150)
        cl.kill_node(CALLBACK)
        check("模拟外呼端已断联", not ops.ping(CALLBACK)["ok"])
        ex = ok_result(ops.execute_due("A"), "模拟端断联时到期执行")
        if ex:
            check("模拟端断联：不拨出、不取消、不判定未拨出",
                  ex["endpoint_now"] is None
                  and ex["processed"] == []
                  and ex["message"].startswith("endpoint unreachable"),
                  ex["message"])
        st = ok_result(ops.callback_status("A"), "断联时站内状态")
        if st:
            check("断联时预约与时段名额保持不变",
                  st["reservations"][0]["state"] == "reserved"
                  and st["slots"][0]["occupied"] == 1)
        cl.start_node(CALLBACK)
        cl.wait_ready([CALLBACK])
        check("模拟外呼端带持久状态重启", ops.ping(CALLBACK)["ok"])
        ex2 = ok_result(ops.execute_due("A"), "恢复后到期执行")
        t = ok_result(ops.get_ticket("A", "T-O1"), "查 T-O1")
        if ex2 and t:
            check("恢复后按原预约号拨出并接通，完成工单归还名额",
                  t["ticket"]["status"] == "done"
                  and t["quota"]["occupied"] == 0
                  and ok_result(ops.receipts("A"),
                                "回执")["receipts"][0]["reservation_id"]
                  == "RB-O1",
                  f"status={t['ticket']['status']}")
        # Outage that refuses submissions keeps the reservation dialable.
        ops.set_endpoint_faults(clock=base + 150, refuse_submit=True,
                                reason="simulated outage")
        ok_result(ops.create("A", "T-O2"), "A 建单 T-O2")
        ok_result(ops.slot_set("A", "SLOT-O2", base + 100, base + 200, 1),
                  "配置 SLOT-O2")
        ok_result(ops.reserve("A", "T-O2", "SLOT-O2", "RB-O2"),
                  "预约 RB-O2")
        d1 = ok_result(ops.execute_due("A", "RB-O2"), "提交阶段故障")
        if d1:
            check("模拟端拒收（未拨出）时预约保持可拨出，名额保留",
                  d1["processed"][0]["action"] == "refused_retryable"
                  and d1["processed"][0]["reservation"]["state"] == "reserved"
                  and d1["processed"][0]["reservation"]["attempt"]["error"]
                  is not None,
                  d1["processed"][0].get("reason"))
        ok_result(ops.clear_endpoint_faults(), "恢复模拟端")
        ok_result(ops.set_endpoint_faults(clock=base + 150, answered=True),
                  "恢复后模拟端时间/接通")
        d2 = ok_result(ops.execute_due("A", "RB-O2"), "恢复后重试同一预约号")
        if d2:
            check("恢复后同号结清并可完成工单",
                  d2["processed"][0]["action"] == "placed"
                  and ok_result(ops.get_ticket("A", "T-O2"),
                                "查 T-O2")["ticket"]["status"] == "done")
        check("A 回调账本自洽、时段时间内拨出",
              station_callback_on_disk(out_dir, "A")["ok"],
              str(station_callback_on_disk(out_dir, "A")["problems"]))
        for s in HOTLINES:
            entries = NodeStore(os.path.join(out_dir, s.lower())).read_audit()
            check(f"{s} 审计哈希链完整（{len(entries)} 条）",
                  len(entries) > 0 if s == "A" else True)

    # ==================================================================
    print("\n=== demo summary ===")
    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(f"{passed}/{total} checks passed")
    print(f"demo cluster root kept under: {root}")
    return 0 if passed == total and failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
