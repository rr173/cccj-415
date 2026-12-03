#!/usr/bin/env python3
"""Operator entry point for the callback work-order handoff flow.

Talks to the *real* running cluster over the authenticated length-prefixed
TCP channels (the same RPC transport as the hourly statistics service).
Nodes are started separately, e.g. (the run_node.py wrapper works with an
absolute path from any cwd under ``-I``):

    python3 -I run_node.py /path/to/cluster A
    python3 -I run_node.py /path/to/cluster B
    python3 -I run_node.py /path/to/cluster C

(Without ``-I`` you may also run, from the project directory:
``python3 -m mpc_hotline.node /path/to/cluster A``.)

First time, bootstrap PKI and per-station capacity configuration:

    python3 -I run_handoff_cli.py /path/to/cluster init --band 30 \
        --cap A=2,B=3,C=1

Every command prints a JSON reply.  Mutating commands print the node's
result; on an explicit refusal (e.g. CAPACITY_FULL) the process exits 1
and the error code is printed to stderr.

Examples:
    python3 -I run_handoff_cli.py D create A --id T-001
    python3 -I run_handoff_cli.py D request A T-001 C --ho HO-T-001
    python3 -I run_handoff_cli.py D confirm C HO-T-001
    python3 -I run_handoff_cli.py D ticket T-001
    python3 -I run_handoff_cli.py D handoff HO-T-001
    python3 -I run_handoff_cli.py D resume A HO-T-001
    python3 -I run_handoff_cli.py D complete C T-001
    python3 -I run_handoff_cli.py D quota
"""

from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mpc_hotline.handoff import write_capacity_file
from mpc_hotline.handoff_drive import (HandoffOps, query_handoff_all,
                                        query_ticket_all,
                                        summarize_handoff_views)
from mpc_hotline.pki import HOTLINES, setup_pki
from mpc_hotline.state import NodeStore


def emit(obj, stream=sys.stdout) -> None:
    print(json.dumps(obj, indent=2, sort_keys=True, default=str), file=stream)


def fail(code: str, message: str) -> int:
    emit({"ok": False, "error": f"{code}: {message}"}, sys.stderr)
    return 1


def parse_capacity(text: str) -> dict[str, int]:
    caps = {}
    for item in text.split(","):
        item = item.strip()
        if not item:
            continue
        station, _, value = item.partition("=")
        station = station.strip().upper()
        if station not in HOTLINES:
            raise argparse.ArgumentTypeError(
                f"unknown station {station!r}; choose from {HOTLINES}")
        caps[station] = int(value)
    return caps


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Callback work-order handoff operator CLI")
    parser.add_argument("cluster", help="cluster directory (PKI + node state)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="bootstrap PKI and capacity files")
    p_init.add_argument("--band", type=int, default=30)
    p_init.add_argument("--cap", type=parse_capacity,
                         default={s: 3 for s in HOTLINES},
                         help="e.g. A=2,B=3,C=1 (default 3 per station)")

    p_cap = sub.add_parser("cap", help="show or set a station capacity")
    p_cap.add_argument("station", choices=HOTLINES)
    p_cap.add_argument("capacity", nargs="?", type=int)

    p_create = sub.add_parser("create", help="create a local synthetic ticket")
    p_create.add_argument("station", choices=HOTLINES)
    p_create.add_argument("--id", dest="ticket_id")
    p_create.add_argument("--content")

    p_list = sub.add_parser("list", help="list a station's tickets + quota")
    p_list.add_argument("station", choices=HOTLINES)

    p_ticket = sub.add_parser("ticket", help="query a ticket at all stations")
    p_ticket.add_argument("ticket_id")
    p_ticket.add_argument("--station", choices=HOTLINES)

    p_ho = sub.add_parser("handoff", help="query a handoff id at all stations")
    p_ho.add_argument("handoff_id")
    p_ho.add_argument("--station", choices=HOTLINES)

    p_req = sub.add_parser("request", help="origin initiates a handoff")
    p_req.add_argument("station", choices=HOTLINES)
    p_req.add_argument("ticket_id")
    p_req.add_argument("to", choices=HOTLINES)
    p_req.add_argument("--ho", dest="handoff_id")

    p_conf = sub.add_parser("confirm", help="receiver officer confirms")
    p_conf.add_argument("station", choices=HOTLINES)
    p_conf.add_argument("handoff_id")

    p_rej = sub.add_parser("reject", help="receiver officer rejects")
    p_rej.add_argument("station", choices=HOTLINES)
    p_rej.add_argument("handoff_id")
    p_rej.add_argument("--reason", default="officer_reject")

    p_wd = sub.add_parser("withdraw", help="origin withdraws the handoff")
    p_wd.add_argument("station", choices=HOTLINES)
    p_wd.add_argument("handoff_id")

    p_res = sub.add_parser("resume", help="resume/reconcile by handoff id")
    p_res.add_argument("station", choices=HOTLINES)
    p_res.add_argument("handoff_id")

    p_done = sub.add_parser("complete", help="owner marks a ticket complete")
    p_done.add_argument("station", choices=HOTLINES)
    p_done.add_argument("ticket_id")

    p_q = sub.add_parser("quota", help="show quota for one/all stations")
    p_q.add_argument("station", nargs="?", choices=HOTLINES)

    p_audit = sub.add_parser("audit", help="verify a station's audit chain")
    p_audit.add_argument("station", choices=HOTLINES)

    p_ping = sub.add_parser("ping", help="ping a live node")
    p_ping.add_argument("station", choices=HOTLINES)

    p_cbslot = sub.add_parser(
        "slot-set", help="configure a callback appointment slot (UTC epoch)")
    p_cbslot.add_argument("station", choices=HOTLINES)
    p_cbslot.add_argument("slot_id")
    p_cbslot.add_argument("--start", required=True, type=float,
                          help="UTC epoch seconds, inclusive")
    p_cbslot.add_argument("--end", required=True, type=float,
                          help="UTC epoch seconds, exclusive")
    p_cbslot.add_argument("--max", required=True, type=int, dest="max_calls")

    p_cbslots = sub.add_parser("slots", help="show callback slots/seats")
    p_cbslots.add_argument("station", choices=HOTLINES)

    p_cbres = sub.add_parser("reserve", help="book a callback appointment")
    p_cbres.add_argument("station", choices=HOTLINES)
    p_cbres.add_argument("ticket_id")
    p_cbres.add_argument("slot_id")
    p_cbres.add_argument("--id", dest="reservation_id")
    p_cbres.add_argument("--dest", dest="dest_number",
                         help="synthetic destination number (no real phone)")

    p_cbresch = sub.add_parser("reschedule", help="move a reservation")
    p_cbresch.add_argument("station", choices=HOTLINES)
    p_cbresch.add_argument("reservation_id")
    p_cbresch.add_argument("slot_id")
    p_cbresch.add_argument("--new-id", dest="new_reservation_id")

    p_cbcancel = sub.add_parser("cancel", help="cancel an undialled booking")
    p_cbcancel.add_argument("station", choices=HOTLINES)
    p_cbcancel.add_argument("reservation_id")

    p_cbex = sub.add_parser("execute-due",
                           help="place all currently due callbacks")
    p_cbex.add_argument("station", choices=HOTLINES)
    p_cbex.add_argument("--id", dest="reservation_id")

    p_cbresume = sub.add_parser(
        "resume-callback", help="settle one reservation by its original id")
    p_cbresume.add_argument("station", choices=HOTLINES)
    p_cbresume.add_argument("reservation_id")

    p_cbresv = sub.add_parser("reservation", help="query one reservation")
    p_cbresv.add_argument("station", choices=HOTLINES)
    p_cbresv.add_argument("reservation_id")

    p_cbstatus = sub.add_parser(
        "callbacks", help="station view: slots, reservations, both ledgers")
    p_cbstatus.add_argument("station", choices=HOTLINES)

    p_ep = sub.add_parser("endpoint", help="simulated endpoint status")
    p_ep.add_argument("--clock", type=float,
                      help="pin the endpoint clock (UTC epoch)")
    p_ep.add_argument("--answered", type=lambda x: x.lower() == "true",
                      choices=[True, False])
    p_ep.add_argument("--refuse", type=lambda x: x.lower() == "true",
                      choices=[True, False], dest="refuse_submit")
    p_ep.add_argument("--drop-query", dest="drop_query",
                      help="comma-separated reservation ids whose receipt "
                           "query answers 'lost'")
    p_ep.add_argument("--clear", action="store_true",
                      help="clear all simulated faults/clock override")

    p_rc = sub.add_parser("receipts", help="simulated endpoint receipts")
    p_rc.add_argument("--station", choices=HOTLINES)

    args = parser.parse_args(argv)
    cluster = os.path.abspath(args.cluster)

    if args.command == "init":
        setup_pki(cluster, band=args.band)
        for station, cap in args.cap.items():
            write_capacity_file(os.path.join(cluster, station.lower()), cap)
        emit({"initialized": cluster, "band": args.band,
              "capacity_files": args.cap,
              "next": "start each hotline with "
                      "python3 -I run_node.py <cluster> <A|B|C>"})
        return 0

    if args.command == "audit":
        store = NodeStore(os.path.join(cluster, args.station.lower()))
        entries = store.read_audit()  # raises ValueError if chain broken
        events = [e["event"] for e in entries]
        emit({"station": args.station, "audit_entries": len(entries),
              "chain_valid": True, "events": events})
        return 0

    ops = HandoffOps(cluster)

    def run(reply: dict) -> int:
        if reply.get("ok"):
            emit(reply.get("result", {}))
            return 0
        code = HandoffOps.code(reply) or "RPC_ERROR"
        return fail(code, reply.get("error", "unknown error"))

    if args.command == "ping":
        return run(ops.ping(args.station))

    if args.command == "cap":
        if args.capacity is None:
            return run(ops.quota(args.station))
        return run(ops.set_capacity(args.station, args.capacity))

    if args.command == "quota":
        stations = [args.station] if args.station else HOTLINES
        out = {}
        rc = 0
        for s in stations:
            reply = ops.quota(s)
            if reply.get("ok"):
                out[s] = reply["result"]
            else:
                out[s] = {"ok": False, "error": reply.get("error")}
                rc = 1
        emit(out)
        return rc

    if args.command == "create":
        return run(ops.create(args.station, args.ticket_id, args.content))

    if args.command == "list":
        return run(ops.list_tickets(args.station))

    if args.command == "ticket":
        if args.station:
            return run(ops.get_ticket(args.station, args.ticket_id))
        views = query_ticket_all(cluster, args.ticket_id)
        emit({"ticket_id": args.ticket_id, "views": views})
        return 0

    if args.command == "handoff":
        if args.station:
            return run(ops.get_handoff(args.station, args.handoff_id))
        views = query_handoff_all(cluster, args.handoff_id)
        emit({"handoff_id": args.handoff_id,
              "summary": summarize_handoff_views(views),
              "views": views})
        return 0

    if args.command == "request":
        return run(ops.request(args.station, args.ticket_id, args.to,
                               args.handoff_id))

    if args.command == "confirm":
        return run(ops.confirm(args.station, args.handoff_id))

    if args.command == "reject":
        return run(ops.reject(args.station, args.handoff_id, args.reason))

    if args.command == "withdraw":
        return run(ops.withdraw(args.station, args.handoff_id))

    if args.command == "resume":
        return run(ops.resume(args.station, args.handoff_id))

    if args.command == "complete":
        return run(ops.complete(args.station, args.ticket_id))

    if args.command == "slot-set":
        return run(ops.slot_set(args.station, args.slot_id, args.start,
                                args.end, args.max_calls))

    if args.command == "slots":
        return run(ops.slots(args.station))

    if args.command == "reserve":
        return run(ops.reserve(args.station, args.ticket_id, args.slot_id,
                               args.reservation_id, args.dest_number))

    if args.command == "reschedule":
        return run(ops.reschedule(args.station, args.reservation_id,
                                  args.slot_id, args.new_reservation_id))

    if args.command == "cancel":
        return run(ops.cancel(args.station, args.reservation_id))

    if args.command == "execute-due":
        return run(ops.execute_due(args.station, args.reservation_id))

    if args.command == "resume-callback":
        return run(ops.resume_callback(args.station, args.reservation_id))

    if args.command == "reservation":
        return run(ops.get_reservation(args.station, args.reservation_id))

    if args.command == "callbacks":
        return run(ops.callback_status(args.station))

    if args.command == "endpoint":
        if args.clear:
            return run(ops.clear_endpoint_faults())
        params = {}
        if args.clock is not None:
            params["clock"] = args.clock
        if args.answered is not None:
            params["answered"] = args.answered
        if args.refuse_submit is not None:
            params["refuse_submit"] = args.refuse_submit
        if args.drop_query is not None:
            params["drop_query"] = [x.strip()
                                    for x in args.drop_query.split(",")
                                    if x.strip()]
        if params:
            return run(ops.set_endpoint_faults(**params))
        return run(ops.endpoint_status())

    if args.command == "receipts":
        return run(ops.receipts(args.station))

    parser.error(f"unhandled command {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
