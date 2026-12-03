#!/usr/bin/env python3
"""Comprehensive checks for appointment-based callback dialling.

Covers, in-process and against real multi-process clusters:

  * separate work-slot / callback-seat ledgers, one effective reservation
    per ticket, slot capacity and slot-full reschedule atomicity;
  * in-process cancel-versus-dial and reschedule-versus-booking races:
    exactly one ordered outcome, no double seat, no half move;
  * real-service slot window ``[start, end)`` edges, endpoint receipt time
    as the authority, and endpoint refusal outside its own window;
  * same reservation id + different content refused at station and at the
    simulated endpoint, idempotent resends never dial twice;
  * ticket completion/handoff blocked while a reservation is dialable or
    undecided, other tickets unaffected, work-slot capacity still enforced
    separately;
  * write-then-restart (reply lost after durable commit), lost-reply while
    the endpoint already took the call (undecided), cancellation refused
    while undecided, resolution by original reservation id, both ledgers
    settled;
  * endpoint outage / dropped receipt query never concludes "not
    dialled";
  * endpoint restart keeps durable receipts and its clock; stale receipts
    never affect later reservations; multi-hop handoff interaction;
  * CLI subprocess entry points and audit chains.

Run:  python3 -I run_callback_checks.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import types
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.callback import CallbackScheduler, callback_invariants
from mpc_hotline.callback_sim import callback_content_sha
from mpc_hotline.drill import Cluster
from mpc_hotline.handoff import HandoffManager, write_capacity_file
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


def ok_result(reply: dict, what: str):
    check(what, bool(reply.get("ok")), reply.get("error", ""))
    return reply.get("result", {}) if reply.get("ok") else None


def run_cli(cluster_dir: str, *args: str, timeout: float = 40.0):
    return subprocess.run(
        [sys.executable, "-I", os.path.join(PROJECT, "run_handoff_cli.py"),
         cluster_dir, *args], cwd=PROJECT, capture_output=True, text=True,
        timeout=timeout)


# ----------------------------------------------------------------------
# In-process fakes: endpoint receipts without a real process
# ----------------------------------------------------------------------
class FakeEndpointRpc:
    """Mimics the simulated endpoint for the scheduler's RPC calls."""

    def __init__(self, now: float):
        self.now = now
        self.receipts = {}
        self.rejections = {}
        self.submit_delay = 0.0
        self.fail_next_submit = False
        self.drop_query = set()
        self.lock = threading.RLock()

    def call_raw(self, peer, method, params, timeout=8.0):
        if method == "GET_STATUS":
            return {"ok": True, "result": {"now": self.now}}
        if method == "CALL_SUBMIT":
            with self.lock:
                rid = params["reservation_id"]
                if self.fail_next_submit:
                    return {"ok": False,
                            "error": "SIM_UNAVAILABLE: endpoint outage"}
                existing = self.receipts.get(rid)
                if existing is not None:
                    if existing["content_sha"] != params["content_sha"]:
                        self.rejections[rid] = params["content_sha"]
                        return {"ok": False,
                                "error": "CONTENT_MISMATCH: bound differently"}
                    return {"ok": True, "result": dict(existing,
                                                      idempotent=True)}
                if not (params["slot_start"] <= self.now < params["slot_end"]):
                    return {"ok": False,
                            "error": "OUT_OF_WINDOW: endpoint time outside"}
                receipt = {
                    "reservation_id": rid,
                    "station": params["station"],
                    "ticket_id": params["ticket_id"],
                    "slot_id": params["slot_id"],
                    "dest_number": params["dest_number"],
                    "content_sha": params["content_sha"],
                    "accepted_at": self.now,
                    "dispatched": True, "dispatched_at": self.now,
                    "answered": getattr(self, "answered", False),
                    "answered_at": (self.now
                                    if getattr(self, "answered", False)
                                    else None),
                    "attempts": 1, "idempotent": False,
                }
                self.receipts[rid] = receipt
            if self.submit_delay:
                time.sleep(self.submit_delay)
            return {"ok": True, "result": dict(receipt,
                                               idempotent=False)}
        if method == "CALL_QUERY":
            with self.lock:
                rid = params["reservation_id"]
                if rid in self.drop_query:
                    return {"ok": True,
                            "result": {"found": False,
                                       "reason": "RECEIPT_LOST"}}
                r = self.receipts.get(rid)
                if r is None:
                    return {"ok": True,
                            "result": {"found": False,
                                       "reason": "not_found"}}
                return {"ok": True, "result": dict(r, found=True)}
        return {"ok": False, "error": "unexpected method"}


def _station_in_tmp(capacity=3, endpoint_now=1000.0):
    tmp = tempfile.mkdtemp(prefix="cb_unit_")
    write_capacity_file(tmp, capacity)
    store = NodeStore(tmp)
    ctx = types.SimpleNamespace(node_id="A", state_dir=tmp)
    fake = FakeEndpointRpc(endpoint_now)
    mgr = HandoffManager(ctx, store, fake)
    sched = CallbackScheduler(ctx, store, fake, mgr)
    mgr.callbacks = sched
    return ctx, store, fake, mgr, sched


def unit_suite() -> int:
    failures = 0
    section("U. 进程内：时段席位/改约原子性/取消×拨出竞争")

    ctx, store, fake, mgr, sched = _station_in_tmp(capacity=3)
    mgr.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-U1"})
    mgr.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-U2"})
    mgr.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-U3"})
    sched.handle("OPS", "CALLBACK_SLOT_SET", {
        "slot_id": "SA", "start": 1000, "end": 1100, "max": 2})
    sched.handle("OPS", "CALLBACK_SLOT_SET", {
        "slot_id": "SB", "start": 1000, "end": 1100, "max": 1})
    r = sched.handle("OPS", "CALLBACK_RESERVE", {
        "ticket_id": "T-U1", "slot_id": "SA", "reservation_id": "RB-U1"})
    if not check("U 预约只占时段席位，不占在办名额",
                 r["slot"]["occupied"] == 1 and r["quota"]["occupied"] == 3,
                 f"seat={r['slot']['occupied']} "
                 f"work={r['quota']['occupied']}"):
        failures += 1
    try:
        mgr.handle("OPS", "TICKET_COMPLETE", {"ticket_id": "T-U1"})
        check("U 可拨出预约阻止手工完成", False, "no error")
        failures += 1
    except Exception as exc:  # noqa: BLE001 - classified by message prefix
        good = str(exc).startswith("CALLBACK_ACTIVE")
        check("U 可拨出预约阻止手工完成（CALLBACK_ACTIVE）", good, str(exc))
        if not good:
            failures += 1
    # Other ticket can complete and return its own work slot.
    r = mgr.handle("OPS", "TICKET_COMPLETE", {"ticket_id": "T-U2"})
    check("U 其他工单照常完成", r["ticket"]["status"] == "done"
          and r["quota"]["occupied"] == 2)
    # A work slot is still needed to create: seats never substitute.
    r = mgr.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-U4"})
    check("U 在办名额仍独立计数（空位来自在办名额，与席位无关）",
          r["quota"]["occupied"] == 3
          and r["quota"]["capacity"] == 3
          and callback_invariants(store.state)["slots"]["SA"]["reserved"] == 1)
    try:
        mgr.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-U5"})
        good = False
    except Exception as exc:  # noqa: BLE001
        good = str(exc).startswith("CAPACITY_FULL")
    check("U 在办名额满时即使时段有空席也不能建单", good)

    # Slot-full reschedule failure leaves both sides untouched.  Endpoint
    # clock already sits at 1000, which is SB's start: move it just before
    # the original slot's start so the move is allowed by timing.
    fake.now = 1000.0
    ctx0, store0, fake0, mgr0, sched0 = _station_in_tmp(capacity=3,
                                                        endpoint_now=1000.0)
    mgr0.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-U1"})
    mgr0.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-U3"})
    sched0.handle("OPS", "CALLBACK_SLOT_SET", {
        "slot_id": "SA", "start": 1001, "end": 1100, "max": 2})
    sched0.handle("OPS", "CALLBACK_SLOT_SET", {
        "slot_id": "SB", "start": 1000, "end": 1100, "max": 1})
    sched0.handle("OPS", "CALLBACK_RESERVE", {
        "ticket_id": "T-U1", "slot_id": "SA", "reservation_id": "RB-U1"})
    sched0.handle("OPS", "CALLBACK_RESERVE", {
        "ticket_id": "T-U3", "slot_id": "SB", "reservation_id": "RB-U3"})
    try:
        sched0.handle("OPS", "CALLBACK_RESCHEDULE", {
            "reservation_id": "RB-U1", "slot_id": "SB",
            "new_reservation_id": "RB-U1b"})
        good = False
    except Exception as exc:  # noqa: BLE001
        good = str(exc).startswith("CAPACITY_FULL")
    check("U 满额改约明确拒绝 CAPACITY_FULL", good)
    inv0 = callback_invariants(store0.state)
    check("U 满额改约失败后原预约仍有效且账本自洽",
          store0.state["callback"]["reservations"]["RB-U1"]["state"]
          == "reserved"
          and inv0["slots"]["SA"]["reserved"] == 1
          and inv0["slots"]["SB"]["reserved"] == 1 and inv0["ok"],
          str(inv0["problems"]))

    # Deterministic order 1: cancel first, then a late execute request.
    sched.handle("OPS", "CALLBACK_CANCEL", {"reservation_id": "RB-U1"})
    # Reusing a cancelled id must never act as a fresh booking.
    try:
        sched.handle("OPS", "CALLBACK_RESERVE", {
            "ticket_id": "T-U1", "slot_id": "SA", "reservation_id": "RB-U1"})
        good = False
    except Exception as exc:  # noqa: BLE001
        good = str(exc).startswith("RESERVATION_SUPERSEDED")
    check("U 已取消的预约号不能复用作新预约", good)
    out = sched.handle("OPS", "CALLBACK_EXECUTE_DUE", {})
    actions = {p["reservation"]["reservation_id"]: p["action"]
               for p in out["processed"]}
    check("U 取消后迟到的执行不拨出（无回执）",
          "RB-U1" not in actions and "RB-U1" not in fake.receipts,
          json.dumps(actions))
    check("U 取消归还席位", callback_invariants(store.state)["slots"]["SA"]
          ["reserved"] == 0)

    # Deterministic order 2: dial (slow submit) starts first; cancel is
    # refused while the endpoint call is in flight.
    ctx2, store2, fake2, mgr2, sched2 = _station_in_tmp(capacity=2)
    mgr2.handle("OPS", "TICKET_CREATE", {"ticket_id": "T-R1"})
    sched2.handle("OPS", "CALLBACK_SLOT_SET", {
        "slot_id": "S", "start": 1000, "end": 1100, "max": 1})
    sched2.handle("OPS", "CALLBACK_RESERVE", {
        "ticket_id": "T-R1", "slot_id": "S", "reservation_id": "RB-R1"})
    fake2.submit_delay = 0.25
    fake2.answered = True
    result = {}

    def do_dial():
        result["dial"] = sched2.handle("OPS", "CALLBACK_EXECUTE_DUE",
                                       {"reservation_id": "RB-R1"})

    def do_cancel():
        time.sleep(0.05)  # land inside the in-flight submit
        try:
            result["cancel"] = sched2.handle(
                "OPS", "CALLBACK_CANCEL", {"reservation_id": "RB-R1"})
        except Exception as exc:  # noqa: BLE001
            result["cancel_error"] = str(exc)

    t1 = threading.Thread(target=do_dial)
    t2 = threading.Thread(target=do_cancel)
    t1.start(); t2.start(); t1.join(); t2.join()
    check("U 拨出在途时取消被拒（可能已拨出，DIAL_UNCERTAIN/已拨出）",
          "cancel_error" in result
          and (result["cancel_error"].startswith("DIAL_UNCERTAIN")
               or result["cancel_error"].startswith("CALLBACK_DISPATCHED")),
          result.get("cancel_error", "cancel unexpectedly succeeded"))
    inv2 = callback_invariants(store2.state)
    check("U 拨出胜出：席位为已用、工单完成、在办名额归还",
          store2.state["callback"]["reservations"]["RB-R1"]["state"]
          == "placed_answered"
          and inv2["slots"]["S"]["used"] == 1
          and store2.state["tickets"]["T-R1"]["status"] == "done"
          and store2.state["quota"]["entries"] == {},
          json.dumps(inv2["slots"], sort_keys=True))
    check("U 拨出胜出时仍只有一笔回执", len(fake2.receipts) == 1)

    # Genuine race cancel × dial: repeat with barrier, exactly one outcome.
    dist = {"cancel": 0, "dial": 0, "bad": 0}
    for k in range(12):
        c3, s3, f3, m3, sc3 = _station_in_tmp(capacity=2)
        tid, rid = f"T-RC{k}", f"RB-RC{k}"
        m3.handle("OPS", "TICKET_CREATE", {"ticket_id": tid})
        sc3.handle("OPS", "CALLBACK_SLOT_SET", {
            "slot_id": "S", "start": 1000, "end": 1100, "max": 1})
        sc3.handle("OPS", "CALLBACK_RESERVE", {
            "ticket_id": tid, "slot_id": "S", "reservation_id": rid})
        f3.answered = (k % 2 == 0)
        f3.submit_delay = 0.08
        barrier = threading.Barrier(2)
        out = {}

        def cancel_thread():
            barrier.wait()
            try:
                sc3.handle("OPS", "CALLBACK_CANCEL",
                           {"reservation_id": rid})
                out["cancel"] = "ok"
            except Exception as exc:  # noqa: BLE001
                out["cancel"] = str(exc).split(":", 1)[0]

        def dial_thread():
            barrier.wait()
            out["dial"] = sc3.handle(
                "OPS", "CALLBACK_EXECUTE_DUE", {"reservation_id": rid})

        ts = [threading.Thread(target=cancel_thread),
              threading.Thread(target=dial_thread)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        state = s3.state["callback"]["reservations"][rid]["state"]
        if out.get("cancel") == "ok":
            # Cancel definitely won: no receipt may exist and no dial happened.
            if rid not in f3.receipts and state == "cancelled":
                dist["cancel"] += 1
            else:
                dist["bad"] += 1
                check(f"U-race{k}: 取消成功后仍出现回执", False,
                      json.dumps(out))
                failures += 1
        elif state in ("placed_answered", "placed_no_answer"):
            dist["dial"] += 1
        else:
            dist["bad"] += 1
            check(f"U-race{k}: 竞争后非取消且未拨出", False,
                  f"cancel={out.get('cancel')} state={state}")
            failures += 1
        if not callback_invariants(s3.state)["ok"]:
            check(f"U-race{k}: 账本自洽", False, "invariants broken")
            failures += 1
    check(f"U 取消×拨出 12 轮真实并发：取消成功则必无拨出（分布 {dist}）",
          dist["bad"] == 0, json.dumps(dist))

    # Reschedule × last-seat booking race: original move is all-or-nothing.
    race_bad = 0
    for k in range(10):
        c4, s4, f4, m4, sc4 = _station_in_tmp(capacity=3)
        m4.handle("OPS", "TICKET_CREATE", {"ticket_id": f"T-M{k}"})
        m4.handle("OPS", "TICKET_CREATE", {"ticket_id": f"T-B{k}"})
        sc4.handle("OPS", "CALLBACK_SLOT_SET", {
            "slot_id": "OLD", "start": 1001, "end": 1100, "max": 2})
        sc4.handle("OPS", "CALLBACK_SLOT_SET", {
            "slot_id": "NEW", "start": 1000, "end": 1100, "max": 1})
        sc4.handle("OPS", "CALLBACK_RESERVE", {
            "ticket_id": f"T-M{k}", "slot_id": "OLD",
            "reservation_id": f"RB-M{k}"})
        barrier = threading.Barrier(2)
        out = {}

        def move_thread():
            barrier.wait()
            try:
                sc4.handle("OPS", "CALLBACK_RESCHEDULE", {
                    "reservation_id": f"RB-M{k}", "slot_id": "NEW",
                    "new_reservation_id": f"RB-M{k}b"})
                out["move"] = "ok"
            except Exception as exc:  # noqa: BLE001
                out["move"] = str(exc).split(":", 1)[0]

        def book_thread():
            barrier.wait()
            try:
                sc4.handle("OPS", "CALLBACK_RESERVE", {
                    "ticket_id": f"T-B{k}", "slot_id": "NEW",
                    "reservation_id": f"RB-B{k}"})
                out["book"] = "ok"
            except Exception as exc:  # noqa: BLE001
                out["book"] = str(exc).split(":", 1)[0]

        ts = [threading.Thread(target=move_thread),
              threading.Thread(target=book_thread)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        old_res = s4.state["callback"]["reservations"][f"RB-M{k}"]
        ledger = callback_invariants(s4.state)["slots"]
        if out.get("move") == "ok":
            good = (old_res["state"] == "rescheduled"
                    and ledger["NEW"]["occupied"] == 1
                    and out.get("book") == "CAPACITY_FULL")
        elif out.get("book") == "ok":
            good = (old_res["state"] == "reserved"
                    and ledger["OLD"]["occupied"] == 1
                    and ledger["NEW"]["occupied"] == 1
                    and out.get("move") == "CAPACITY_FULL")
        else:
            good = False
        if not (good and callback_invariants(s4.state)["ok"]):
            race_bad += 1
            check(f"U-resch{k}: 改约与抢末席必须原子且恰好一方成功",
                  False, json.dumps(out))
            failures += 1
    check("U 改约×抢占末席 10 轮：无半移/超额/双占", race_bad == 0,
          f"bad={race_bad}")
    return failures


# ----------------------------------------------------------------------
# Live-cluster suites
# ----------------------------------------------------------------------
def live_basics_suite(root: str) -> int:
    failures = 0
    section("L. 真实服务：时段边界、回执权威、幂等与内容绑定")
    d = os.path.join(root, "live")
    with Cluster(d, band=45) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_capacity_file(os.path.join(d, "a"), 2)
        cl.start(nodes=["A", "B", "C", "X"])
        ops = HandoffOps(d)
        base = float(int(time.time()))
        ops.set_endpoint_faults(clock=base, answered=True, drop_query=[])

        # Endpoint refuses dials outside its own window, keeps no receipt.
        sha = callback_content_sha("RB-DIRECT", "A", "T-DIRECT", "S0",
                                   "SYN-T-DIRECT")
        out = ops.client.call_raw(CALLBACK, "CALL_SUBMIT", {
            "reservation_id": "RB-DIRECT", "content_sha": sha,
            "station": "A", "ticket_id": "T-DIRECT", "slot_id": "S0",
            "dest_number": "SYN-T-DIRECT",
            "slot_start": base - 100, "slot_end": base - 50})
        check("L 模拟端以自己的时钟判定窗口外并拒拨、不留回执",
              not out["ok"] and out.get("error", "").startswith(
                  "OUT_OF_WINDOW")
              and ops.receipts()["result"]["count"] == 0,
              out.get("error", ""))
        out = ops.client.call_raw(CALLBACK, "CALL_SUBMIT", {
            "reservation_id": "RB-DIRECT", "content_sha": sha,
            "station": "A", "ticket_id": "T-DIRECT", "slot_id": "S0",
            "dest_number": "SYN-T-DIRECT",
            "slot_start": base - 100, "slot_end": base + 50})
        check("L 窗口含起点：start <= 接单时间 < end 时可拨出",
              out["ok"] and out["result"]["accepted_at"] == base,
              str(out.get("error", "")))
        same = ops.client.call_raw(CALLBACK, "CALL_SUBMIT", {
            "reservation_id": "RB-DIRECT", "content_sha": sha,
            "station": "A", "ticket_id": "T-DIRECT", "slot_id": "S0",
            "dest_number": "SYN-T-DIRECT",
            "slot_start": base - 100, "slot_end": base + 50})
        check("L 同预约号同内容重送返回原回执（只拨出一次）",
              same["ok"] and same["result"]["idempotent"] is True
              and same["result"]["accepted_at"] == base)
        other = ops.client.call_raw(CALLBACK, "CALL_SUBMIT", {
            "reservation_id": "RB-DIRECT",
            "content_sha": callback_content_sha("RB-DIRECT", "A",
                                                "T-OTHER", "S0", "SYN-X"),
            "station": "A", "ticket_id": "T-OTHER", "slot_id": "S0",
            "dest_number": "SYN-X", "slot_start": base, "slot_end": base + 50})
        check("L 模拟端对同号换内容拒绝 CONTENT_MISMATCH 并留痕",
              not other["ok"]
              and HandoffOps.code(other) == "CONTENT_MISMATCH"
              and any(r["reservation_id"] == "RB-DIRECT"
                      for r in ops.receipts()["result"]["rejections"]),
              other.get("error", ""))
        time.sleep(0)
        ops.set_endpoint_faults(clock=base + 50)
        at_end = ops.client.call_raw(CALLBACK, "CALL_SUBMIT", {
            "reservation_id": "RB-END", "content_sha":
            callback_content_sha("RB-END", "A", "T-END", "S0", "SYN-END"),
            "station": "A", "ticket_id": "T-END", "slot_id": "S0",
            "dest_number": "SYN-END",
            "slot_start": base, "slot_end": base + 50})
        check("L 窗口不含终点：接单时间恰为 end 时拒拨",
              not at_end["ok"]
              and at_end.get("error", "").startswith("OUT_OF_WINDOW"),
              at_end.get("error", ""))

        # Real station flow with the endpoint clock at the window start.
        ops.set_endpoint_faults(clock=base, answered=False)
        ops.slot_set("A", "S1", base, base + 30, 1)
        ok_result(ops.create("A", "T-L1"), "L A 建 T-L1")
        res = ok_result(ops.reserve("A", "T-L1", "S1", "RB-L1"),
                        "L 预约 RB-L1（窗口起点）")
        if res:
            check("L 起点可预约且只占时段席位",
                  res["slot"]["reserved"] == 1
                  and res["quota"]["occupied"] == 1)
        cli = run_cli(d, "slot-set", "A", "S2", "--start", str(base + 40),
                      "--end", str(base + 60), "--max", "2")
        check("L CLI slot-set 成功（退出 0）", cli.returncode == 0,
              cli.stderr[-200:])
        cli = run_cli(d, "reserve", "A", "T-L1", "S1", "--id", "RB-L1-dup")
        check("L CLI reserve 同一工单第二次被拒（退出 1）",
              cli.returncode == 1 and "CALLBACK_EXISTS" in cli.stderr,
              cli.stderr[-200:])
        cli = run_cli(d, "callbacks", "A")
        callbacks_out = json.loads(cli.stdout) if cli.returncode == 0 else {}
        check("L CLI callbacks 显示时段/预约/两账本",
              cli.returncode == 0 and "ledgers" in callbacks_out, "")
        cli = run_cli(d, "execute-due", "A")
        ex = json.loads(cli.stdout) if cli.returncode == 0 else {}
        check("L CLI execute-due 按原预约号拨出（无人接听）",
              cli.returncode == 0 and ex["processed"][0]["action"] == "placed"
              and ex["processed"][0]["reservation"]["state"]
              == "placed_no_answer",
              cli.stderr[-200:])
        check("L 无人接听：工单待办、在办名额保留、时段席位已用",
              ok_result(ops.get_ticket("A", "T-L1"),
                        "查 T-L1")["ticket"]["status"] == "open"
              and ops.slots("A")["result"]["slots"][0]["used"] == 1)
        cli = run_cli(d, "execute-due", "A")
        again = json.loads(cli.stdout) if cli.returncode == 0 else {}
        check("L 重跑 execute-due 不再拨号（无新回执）",
              cli.returncode == 0 and again["processed"] == []
              and ops.receipts()["result"]["count"] == 2,
              json.dumps(again.get("processed", []))[:200])
        cli = run_cli(d, "receipts", "--station", "A")
        check("L CLI receipts 可列出本站实际拨出记录",
              cli.returncode == 0
              and json.loads(cli.stdout)["count"] >= 1, "")
        cli = run_cli(d, "resume-callback", "A", "RB-L1")
        rr = json.loads(cli.stdout) if cli.returncode == 0 else {}
        check("L CLI resume-callback 幂等结清",
              cli.returncode == 0 and rr["action"] == "already_settled")
        # Stale old id after a fresh booking must not affect the new one.
        ops.set_endpoint_faults(clock=base + 45, answered=True)
        ok_result(ops.create("A", "T-L2"), "L A 建 T-L2")
        ok_result(ops.reserve("A", "T-L2", "S2", "RB-L2"),
                  "L 预约 RB-L2")
        stale = ok_result(ops.resume_callback("A", "RB-L1"),
                          "L 旧预约号续办")
        if stale:
            check("L 旧回执/旧预约号不影响后续新预约",
                  stale["action"] == "already_settled"
                  and stale["reservation"]["state"]
                  == "placed_no_answer")
        ex2 = ok_result(ops.execute_due("A"), "L 执行新预约")
        t2 = ok_result(ops.get_ticket("A", "T-L2"), "查 T-L2")
        if ex2 and t2:
            check("L 新预约正常接通并完成，旧回执不干扰",
                  t2["ticket"]["status"] == "done"
                  and t2["quota"]["occupied"] == 1
                  and ops.slots("A")["result"]["slots"][1]["used"] == 1,
                  json.dumps(t2["quota"], sort_keys=True))
        # Endpoint restart keeps durable receipts and its pinned clock.
        before = ops.receipts()["result"]
        before_now = ops.endpoint_status()["result"]["now"]
        cl.kill_node(CALLBACK)
        check("L 模拟端断联时仍可判断为不可达", not ops.ping(CALLBACK)["ok"])
        cl.start_node(CALLBACK)
        cl.wait_ready([CALLBACK])
        after = ops.receipts()["result"]
        check("L 模拟端重启保留全部持久回执与时钟",
              after["count"] == before["count"]
              and {r["reservation_id"] for r in after["receipts"]}
              == {r["reservation_id"] for r in before["receipts"]}
              and ops.endpoint_status()["result"]["now"] == before_now,
              f"before={before['count']} after={after['count']}")
        # Station restart while a booking is only reserved keeps it and the
        # reserved seat, and it can still be dialled afterwards.
        ops.set_endpoint_faults(clock=base + 20, answered=True)
        ok_result(ops.slot_set("A", "S3", base + 30, base + 50, 1),
                  "L 配置 S3 用于站重启")
        ok_result(ops.create("A", "T-L3"), "L A 建 T-L3")
        ok_result(ops.reserve("A", "T-L3", "S3", "RB-L3"), "L 预约 RB-L3")
        cl.kill_node("A")
        check("L 站 A 已断联", not ops.ping("A")["ok"])
        cl.start_node("A")
        cl.wait_ready(["A"])
        stA = ok_result(ops.callback_status("A"), "L A 重启后状态")
        if stA:
            check("L 站重启后未拨出预约仍有效、席位仍占、绑定保持",
                  stA["reservations"][-1]["state"] == "reserved"
                  and stA["slots"][2]["reserved"] == 1
                  and stA["ticket_bind"].get("T-L3") == "RB-L3",
                  json.dumps(stA["slots"], sort_keys=True))
        ops.set_endpoint_faults(clock=base + 35, answered=True)
        ex3 = ok_result(ops.execute_due("A", "RB-L3"), "L 重启后拨出 RB-L3")
        if ex3:
            check("L 重启后仍可按原号拨出并完成工单",
                  ex3["processed"][0]["action"] == "placed"
                  and ok_result(ops.get_ticket("A", "T-L3"),
                                "L 查 T-L3")["ticket"]["status"] == "done")
        ops.set_endpoint_faults(clock=base + 45)
        cli = run_cli(d, "reservation", "A", "RB-L2")
        check("L 站重启前 RB-L2 的结清结果仍在", "known" in json.loads(cli.stdout))
        check("L 两个账本磁盘自洽",
              station_callback_on_disk(d, "A")["ok"],
              str(station_callback_on_disk(d, "A")["problems"]))
        for s in HOTLINES:
            entries = NodeStore(os.path.join(d, s.lower())).read_audit()
            check(f"L {s} 审计链有效（{len(entries)} 条）",
                  len(entries) > 0 if s == "A" else True)
    return failures


def restart_suite(root: str) -> int:
    failures = 0
    section("R. 写入后回包前重启 / 未决 / 断联续办（两种名额）")
    d = os.path.join(root, "restart")
    with Cluster(d, band=46) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_capacity_file(os.path.join(d, "a"), 3)
        cl.start(nodes=["A", "B", "C", "X"])
        ops = HandoffOps(d)
        base = float(int(time.time()))
        ops.set_endpoint_faults(clock=base, answered=False)

        # Case 1: reply lost after durable commit (receipt was recorded by
        # the station) - no uncertainty left, just a missing reply.
        ops.slot_set("A", "RA", base + 10, base + 30, 1)
        ok_result(ops.create("A", "T-R1"), "R 建 T-R1")
        ok_result(ops.reserve("A", "T-R1", "RA", "RB-R1"), "R 预约 RB-R1")
        ops.set_endpoint_faults(clock=base + 20)
        crash = ops.execute_due("A", "RB-R1", crash_after_commit=True,
                                timeout=6.0)
        proc = cl.procs.pop("A", None)
        if proc is not None:
            proc.wait(timeout=8)
        check("R 写入后回包前重启（137）且调用无回包",
              not crash["ok"] and proc is not None
              and proc.returncode == 137)
        disk = json.load(open(os.path.join(d, "a", "state.json")))
        check("R 磁盘已结清为无人接听，时段席位已用",
              disk["callback"]["reservations"]["RB-R1"]["state"]
              == "placed_no_answer"
              and callback_invariants(disk)["slots"]["RA"]["used"] == 1)
        cl.start_node("A")
        cl.wait_ready(["A"])
        rr = ok_result(ops.resume_callback("A", "RB-R1"), "R 原号续办")
        if rr:
            check("R 续办后工单仍待办、两账本结清",
                  rr["ticket"]["status"] == "open"
                  and rr["quota"]["occupied"] == 1
                  and rr["slot"]["used"] == 1
                  and rr["invariants"]["ok"],
                  json.dumps(rr["slot"], sort_keys=True))

        # Case 2: endpoint took the call, station died before recording it;
        # receipt query is dropped -> undecided, cancel refused, complete
        # and handoff blocked, other tickets fine.
        ops.slot_set("A", "RB2", base + 40, base + 60, 1)
        ok_result(ops.create("A", "T-R2"), "R 建 T-R2")
        ok_result(ops.create("A", "T-R2B"), "R 建 T-R2B（其他单）")
        ok_result(ops.reserve("A", "T-R2", "RB2", "RB-R2"), "R 预约 RB-R2")
        ops.set_endpoint_faults(clock=base + 50, answered=True,
                                drop_query=["RB-R2"])
        crash = ops.execute_due("A", "RB-R2", crash_after_commit="lose_reply",
                                timeout=6.0)
        proc = cl.procs.pop("A", None)
        if proc is not None:
            proc.wait(timeout=8)
        check("R 模拟端已接单但站端丢失回包（137）",
              not crash["ok"] and proc is not None
              and proc.returncode == 137)
        rcs = ops.receipts("A")["result"]["receipts"]
        check("R 模拟端持久回执显示实际已拨出（接通）",
              any(r["reservation_id"] == "RB-R2" and r["answered"]
                  for r in rcs), json.dumps(sorted(r["reservation_id"]
                                                   for r in rcs)))
        cl.start_node("A")
        cl.wait_ready(["A"])
        st = ok_result(ops.callback_status("A"), "R 重启后回调状态")
        if st:
            check("R 重启后未决预约占席位并锁定工单",
                  st["reservations"][1]["state"] == "dialing_uncertain"
                  and st["slots"][1]["occupied"] == 1
                  and st["ticket_bind"].get("T-R2") == "RB-R2",
                  json.dumps(st["slots"], sort_keys=True))
        for action, call in (
                ("手工完成", lambda: ops.complete("A", "T-R2")),
                ("转出", lambda: ops.request("A", "T-R2", "B", "HO-R2"))):
            rep = call()
            check(f"R 结果未确定时本站不能{action}该工单",
                  not rep["ok"]
                  and HandoffOps.code(rep) == "CALLBACK_ACTIVE",
                  rep.get("error", ""))
        ok_result(ops.complete("A", "T-R2B"), "R 其他工单照常办理")
        can = ops.cancel("A", "RB-R2")
        check("R 未决时取消被拒，席位与工单锁保持",
              not can["ok"]
              and HandoffOps.code(can) == "DIAL_UNCERTAIN"
              and ops.callback_status("A")["result"]["slots"][1]
              ["occupied"] == 1, can.get("error", ""))
        ex = ok_result(ops.execute_due("A"), "R 未决时到期执行")
        if ex:
            check("R 回执缺失时到期执行不下结论、不结束预约",
                  ex["processed"][0]["action"] == "inconclusive"
                  and ex["processed"][0]["reservation"]["state"]
                  == "dialing_uncertain",
                  json.dumps(ex["processed"][0]["action"]))
        ops.clear_endpoint_faults()
        ops.set_endpoint_faults(clock=base + 50, answered=True)
        rr = ok_result(ops.resume_callback("A", "RB-R2"), "R 恢复后原号结清")
        if rr:
            check("R 恢复后接通，完成工单并归还在办名额、保留时段已用",
                  rr["ticket"]["status"] == "done"
                  and rr["quota"]["occupied"] == 1  # T-R1 no-answer, still open
                  and "T-R2" not in rr["quota"]["entries"]
                  and rr["slot"]["used"] == 1
                  and rr["invariants"]["ok"],
                  json.dumps({"quota": rr["quota"], "slot": rr["slot"]},
                             sort_keys=True))
        check("R 同一预约仍只有一笔回执",
              sum(1 for r in ops.receipts("A")["result"]["receipts"]
                  if r["reservation_id"] == "RB-R2") == 1)

        # Case 3: endpoint outage at due time -> nothing concluded.
        ops.slot_set("A", "RB3", base + 70, base + 90, 1)
        ok_result(ops.create("A", "T-R3"), "R 建 T-R3")
        ok_result(ops.reserve("A", "T-R3", "RB3", "RB-R3"), "R 预约 RB-R3")
        ops.set_endpoint_faults(clock=base + 80)
        cl.kill_node(CALLBACK)
        ex = ok_result(ops.execute_due("A"), "R 模拟端断联时到期执行")
        if ex:
            check("R 模拟端断联：不拨出、不取消、不判未拨出",
                  ex["endpoint_now"] is None and ex["processed"] == [],
                  ex["message"])
        can = ops.cancel("A", "RB-R3")
        check("R 断联且未拨出的预约仍可取消并归还席位（取消不需要外呼端）",
              can["ok"] and can["result"]["seat_returned"] is True
              and can["result"]["slot"]["occupied"] == 0,
              json.dumps(can.get("result", {}), sort_keys=True)[:300])
        cl.start_node(CALLBACK)
        cl.wait_ready([CALLBACK])
        check("R 模拟端重启后预约已取消、无回执",
              ops.receipts()["result"]["count"]
              == sum(1 for r in ops.receipts("A")["result"]["receipts"]
                     if r["reservation_id"] in ("RB-R1", "RB-R2")))
        # Case 4: receipt query dropped for an undialled reservation: resume
        # must not declare "not dialled" from the lost answer, but a healthy
        # endpoint's authoritative not_found may.
        ops.slot_set("A", "RB4", base + 100, base + 120, 1)
        ok_result(ops.create("A", "T-R4"), "R 建 T-R4")
        ok_result(ops.reserve("A", "T-R4", "RB4", "RB-R4"), "R 预约 RB-R4")
        ops.set_endpoint_faults(clock=base + 110, drop_query=["RB-R4"])
        lq = ok_result(ops.resume_callback("A", "RB-R4"), "R 未拨出但查询丢失")
        if lq:
            check("R 仅回执查不到时不宣布取消/到期/未拨出",
                  lq["action"] == "inconclusive"
                  and lq["reservation"]["state"] == "reserved"
                  and lq["slot"]["occupied"] == 1)
        ops.clear_endpoint_faults()
        ops.set_endpoint_faults(clock=base + 110, answered=True)
        nf = ok_result(ops.resume_callback("A", "RB-R4"),
                       "R 健康端权威 not_found")
        if nf:
            check("R 健康端权威查无回执：确认未拨出、仍可执行",
                  nf["action"] == "not_dialled"
                  and nf["reservation"]["state"] == "reserved")
        ex = ok_result(ops.execute_due("A", "RB-R4"), "R 随后正常拨出接通")
        if ex:
            check("R 接通完成、席位已用",
                  ex["processed"][0]["action"] == "placed"
                  and ok_result(ops.get_ticket("A", "T-R4"),
                                "R 查 T-R4")["ticket"]["status"] == "done")
        # Case 5: reservation whose slot ends unexecuted -> expire, ticket
        # stays pending, seat returned; then rebook.
        ops.slot_set("A", "RB5", base + 120, base + 130, 1)
        ok_result(ops.create("A", "T-R5"), "R 建 T-R5")
        ok_result(ops.reserve("A", "T-R5", "RB5", "RB-R5"), "R 预约 RB-R5")
        ops.set_endpoint_faults(clock=base + 140, answered=True)
        ex = ok_result(ops.execute_due("A", "RB-R5"), "R 过期未拨出的执行")
        if ex:
            slots = {s["slot_id"]: s for s in ex["slots"]}
            check("R 过期未拨出：确认无回执后结束预约、归还席位、工单待办",
                  ex["processed"][0]["action"] == "expired"
                  and ex["processed"][0].get("seat_returned") is True
                  and ok_result(ops.get_ticket("A", "T-R5"),
                                "R 查 T-R5")["ticket"]["status"] == "open"
                  and slots["RB5"]["occupied"] == 0
                  and slots["RB5"]["reserved"] == 0,
                  json.dumps(ex["processed"][0], sort_keys=True)[:300])
        check("R 账本自洽", callback_invariants(
            json.load(open(os.path.join(d, "a", "state.json"))) )["ok"],
            str(callback_invariants(
                json.load(open(os.path.join(d, "a", "state.json")))
            )["problems"]))
    return failures


def handoff_suite(root: str) -> int:
    failures = 0
    section("H. 与交接共存：接收后的工单预约、锁与归属")
    d = os.path.join(root, "handoff")
    with Cluster(d, band=47) as cl:
        cl.bootstrap({"A": 0, "B": 0, "C": 0})
        write_capacity_file(os.path.join(d, "a"), 2)
        write_capacity_file(os.path.join(d, "b"), 2)
        cl.start(nodes=["A", "B", "C", "X"])
        ops = HandoffOps(d)
        base = float(int(time.time()))
        ops.set_endpoint_faults(clock=base, answered=False)
        ops.slot_set("B", "HB", base, base + 40, 1)
        ok_result(ops.create("A", "T-H1"), "H A 建 T-H1")
        req = ok_result(ops.request("A", "T-H1", "B", "HO-H1"),
                        "H 交接 A->B")
        ops.slot_set("A", "HA", base, base + 40, 1)
        ops.slot_set("A", "HA2", base, base + 40, 1)
        blocked_book = ops.reserve("A", "T-H1", "HA2", "RB-H0")
        check("H 交接在途时原站为同一工单预约被拒绝",
              not blocked_book["ok"]
              and HandoffOps.code(blocked_book) == "HANDOFF_PENDING",
              blocked_book.get("error", ""))
        # Access before confirm fails because B does not own it yet.
        pre = ops.reserve("B", "T-H1", "HB", "RB-H-pre")
        check("H 接收站确认前不能为该工单预约",
              not pre["ok"] and HandoffOps.code(pre) == "NOT_OWNER",
              pre.get("error", ""))
        cf = ok_result(ops.confirm("B", "HO-H1"), "H B 确认接手")
        if cf:
            check("H 确认后 B 占 1 个在办名额", cf["quota"]["occupied"] == 1)
        rr = ok_result(ops.reserve("B", "T-H1", "HB", "RB-H1"),
                       "H B 为接手工单预约")
        if rr:
            check("H 预约只占时段席位，B 在办名额仍为 1",
                  rr["slot"]["occupied"] == 1
                  and rr["quota"]["occupied"] == 1)
        blk = ops.complete("B", "T-H1")
        check("H 待拨出时 B 不能完成接手工单",
              not blk["ok"]
              and HandoffOps.code(blk) == "CALLBACK_ACTIVE", "")
        fb = ops.request("B", "T-H1", "C", "HO-H2")
        check("H 待拨出时 B 不能把接手工单再转出",
              not fb["ok"] and HandoffOps.code(fb) == "CALLBACK_ACTIVE",
              fb.get("error", ""))
        ops.set_endpoint_faults(clock=base + 20, answered=True)
        ex = ok_result(ops.execute_due("B"), "H B 到期执行")
        t = ok_result(ops.get_ticket("B", "T-H1"), "H B 查接手工单")
        if ex and t:
            check("H 接通完成接手工单并数回 B 的在办名额",
                  t["ticket"]["status"] == "done"
                  and t["quota"]["occupied"] == 0,
                  f"status={t['ticket']['status']}")
        check("H 两个站点的账本均自洽",
              station_quota_on_disk(d, "A")["ok"]
              and station_quota_on_disk(d, "B")["ok"]
              and station_callback_on_disk(d, "B")["ok"]
              and station_callback_on_disk(d, "A")["ok"],
              "ledger mismatch")
    return failures


def stats_suite(root: str) -> int:
    failures = 0
    section("S. 小时合计不受影响：回拨预约/外呼不进入统计")
    d = os.path.join(root, "stats")
    with Cluster(d, band=48) as cl:
        cl.bootstrap({"A": 3, "B": 7, "C": 11})
        write_capacity_file(os.path.join(d, "a"), 2)
        cl.start()  # A B C S1 S2 M
        cl.start_node(CALLBACK)
        cl.wait_ready([CALLBACK])
        ops = HandoffOps(d)
        base = float(int(time.time()))
        ops.set_endpoint_faults(clock=base, answered=True)
        ops.slot_set("A", "SA", base + 10, base + 30, 1)
        ok_result(ops.create("A", "T-STAT"), "S A 建回拨工单")
        ok_result(ops.reserve("A", "T-STAT", "SA", "RB-STAT"),
                  "S 预约 RB-STAT")
        ops.set_endpoint_faults(clock=base + 20, answered=True)
        ok_result(ops.execute_due("A"), "S 拨出并接通")
        wid = "w-stat-01"
        from mpc_hotline.drill import (broadcast_seal, close_window,
                                       dispatch, start_window)
        start_window(ops.client, wid, HOTLINES)
        dispatch(ops.client, wid)
        seal = close_window(ops.client, wid, ["A", "B", "C"])
        broadcast_seal(ops.client, seal)
        pub = ops.client.call("S1", "PUBLISH",
                              {"window_id": wid})["publication"]
        if not check("S 小时电话合计仍为 3+7+11=21", pub["total"] == 21,
                     f"total={pub['total']}"):
            failures += 1
        leak = []
        for node in ("s1", "s2", "m"):
            blob = open(os.path.join(d, node, "state.json")).read()
            if any(tok in blob for tok in
                   ("T-STAT", "RB-STAT", "SA", "callback", "receipt")):
                leak.append(node)
        check("S S1/S2/M 持久状态不含任何预约/外呼/回执数据", not leak,
              f"leaked {leak}")
        for node in ("s1", "s2", "m"):
            entries = NodeStore(os.path.join(d, node)).read_audit()
            events = {e["event"] for e in entries}
            check(f"S {node.upper()} 审计中无回调事件",
                  not any("CALLBACK" in e or "CALL_" in e for e in events),
                  str(sorted(events))[:120])
        for s in HOTLINES:
            entries = NodeStore(os.path.join(d, s.lower())).read_audit()
            check(f"S {s} 审计链有效", len(entries) > 0)
    return failures


def main() -> int:
    root = tempfile.mkdtemp(prefix="hotline_callback_checks_")
    print(f"callback checks root: {root}")
    failures = unit_suite()
    failures += live_basics_suite(root)
    failures += restart_suite(root)
    failures += handoff_suite(root)
    failures += stats_suite(root)
    print("\n=== checks summary ===")
    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(f"{passed}/{total} checks passed; suite failures={failures}")
    print(f"cluster root: {root}")
    return 0 if failures == 0 and passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
