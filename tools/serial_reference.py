#!/usr/bin/env python3
"""
serial_reference.py - the project's SERIAL BASELINE and correctness oracle
===========================================================================

The multithreaded server writes an audit log: one record per bid decision and one
per auction closing, appended inside the item's critical section (so per item the
file order == the order in which the lock serialised the decisions).

This script replays that log with a completely independent, single-threaded
implementation of the auction rules (it does not import auction.core) and checks:

  * every accept/reject decision the server made is the decision the rules give
  * per item, decision numbers are 1,2,3,... with no gaps or duplicates
  * accepted bids strictly increase; each accepted bid beat the previous high by
    at least min_increment; accepted bid numbers (seq) are 1,2,3,...
  * no bid was accepted at or after the item's deadline
  * every closing happened at/after the deadline, exactly once per item, and
    announced the true highest bidder and amount
  * no bid was accepted after the closing
  * the server's own final state (summary record) equals the replayed state

Usage:   python tools/serial_reference.py audit.jsonl
Exit code 0 = PASS, 1 = FAIL.
"""

import json
import sys


class _ItemState:
    def __init__(self, cfg):
        self.start_price = cfg["start_price"]
        self.min_increment = cfg["min_increment"]
        self.deadline = cfg["deadline"]
        self.current = 0
        self.high = None
        self.accepted = 0
        self.decisions = 0
        self.rejected = 0
        self.closed = False

    def required(self):
        return self.start_price if self.accepted == 0 else self.current + self.min_increment


def verify_records(records):
    """records: iterable of dicts (the parsed audit log).  Returns a report dict."""
    violations = []
    totals = {"bids": 0, "accepted": 0, "rejected": 0, "closes": 0}
    items = {}
    saw_config = False

    def fail(msg):
        if len(violations) < 25:
            violations.append(msg)

    for rec in records:
        ev = rec.get("event")
        if ev == "config":
            saw_config = True
            items = {i["item_id"]: _ItemState(i) for i in rec["items"]}
        elif ev == "bid":
            st = items.get(rec["item_id"])
            if st is None:
                fail("bid for unknown item %r" % rec["item_id"])
                continue
            totals["bids"] += 1
            st.decisions += 1
            if rec["n"] != st.decisions:
                fail("item %d: decision number %r, expected %d (lost or duplicated decision)"
                     % (rec["item_id"], rec["n"], st.decisions))
                st.decisions = rec["n"]
            # ---- the rules, re-implemented serially ----
            if st.closed or rec["t"] >= st.deadline:
                want, why = False, "auction_closed"
            elif rec["user"] == st.high:
                want, why = False, "already_highest"
            elif rec["amount"] < st.required():
                want, why = False, "too_low"
            else:
                want, why = True, "ok"
            if rec["accepted"] != want or rec["reason"] != why:
                fail("item %d decision #%d: server said %s/%s, rules say %s/%s (user=%s amount=%s)"
                     % (rec["item_id"], rec["n"], rec["accepted"], rec["reason"], want, why,
                        rec["user"], rec["amount"]))
            if want and rec["accepted"]:
                st.accepted += 1
                st.current = rec["amount"]
                st.high = rec["user"]
                totals["accepted"] += 1
                if rec.get("seq") != st.accepted:
                    fail("item %d: accepted-bid number %r, expected %d"
                         % (rec["item_id"], rec.get("seq"), st.accepted))
            else:
                st.rejected += 1
                totals["rejected"] += 1
        elif ev == "close":
            st = items.get(rec["item_id"])
            if st is None:
                fail("close for unknown item %r" % rec["item_id"])
                continue
            totals["closes"] += 1
            if st.closed:
                fail("item %d closed more than once (winner announced twice)" % rec["item_id"])
            if rec["t"] < st.deadline:
                fail("item %d closed early (t=%r < deadline=%r)" % (rec["item_id"], rec["t"], st.deadline))
            exp_amount = st.current if st.high is not None else None
            if rec["winner"] != st.high or rec["amount"] != exp_amount:
                fail("item %d: announced winner/amount %r/%r but the highest valid bid was %r/%r"
                     % (rec["item_id"], rec["winner"], rec["amount"], st.high, exp_amount))
            st.closed = True
        elif ev == "summary":
            for fs in rec.get("final_state", []):
                st = items.get(fs["item_id"])
                if st is None:
                    fail("summary mentions unknown item %r" % fs["item_id"])
                    continue
                if fs["status"] != ("closed" if st.closed else "open"):
                    fail("item %d: server final status %s, replay says %s"
                         % (fs["item_id"], fs["status"], "closed" if st.closed else "open"))
                if fs["current_bid"] != st.current or fs["high_bidder"] != st.high:
                    fail("item %d: server final high bid %r by %r, replay says %r by %r"
                         % (fs["item_id"], fs["current_bid"], fs["high_bidder"], st.current, st.high))
                if fs["bid_count"] != st.accepted or fs["decisions"] != st.decisions:
                    fail("item %d: server counters (%r accepted, %r decisions) != replay (%d, %d)"
                         % (fs["item_id"], fs["bid_count"], fs["decisions"], st.accepted, st.decisions))
    if not saw_config:
        fail("audit log has no config record")
    return {"ok": not violations, "violations": violations, "items": len(items), **totals}


def verify_file(path):
    with open(path, "r", encoding="utf-8") as fh:
        records = [json.loads(line) for line in fh if line.strip()]
    return verify_records(records)


def format_report(report):
    head = "PASS" if report["ok"] else "FAIL"
    lines = ["serial reference replay: %s  (%d items, %d bid decisions: %d accepted / %d rejected, %d closings)"
             % (head, report["items"], report["bids"], report["accepted"], report["rejected"], report["closes"])]
    lines += ["  VIOLATION: " + v for v in report["violations"]]
    return "\n".join(lines)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1:
        print(__doc__)
        return 2
    report = verify_file(argv[0])
    print(format_report(report))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
