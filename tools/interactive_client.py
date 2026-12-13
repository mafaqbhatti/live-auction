#!/usr/bin/env python3
"""
interactive_client.py - text client for the auction server
===========================================================

    python tools/interactive_client.py --host 127.0.0.1 --port 8888 --user alice

Commands (type `help` inside the client):
    login <name>            log in (done automatically when --user is given)
    items                   list all items
    watch <id> / unwatch <id>
    bid <id> <amount>       place a bid
    ping                    heartbeat (sent automatically every few seconds)
    raw <json>              send an arbitrary JSON object - handy to provoke error replies
    quit

A background thread prints every message from the server the moment it arrives, so
BID_UPDATE and AUCTION_CLOSED notifications appear while you are typing.  Another thread
sends PING at one third of the server's idle timeout so the connection is not dropped.
Use --script FILE to run commands from a file (one per line, `sleep <seconds>` allowed).
"""

import argparse
import json
import os
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from auction import protocol as P                  # noqa: E402
from auction.client import AuctionClient           # noqa: E402

print_lock = threading.Lock()


def say(text):
    with print_lock:
        print(text, flush=True)


def describe(m):
    t = m.get("type")
    if t == P.BID_UPDATE:
        return "[update]  item %s: new high bid %s by %s (bid #%s)" % (m["item_id"], m["amount"], m["bidder"], m["seq"])
    if t == P.AUCTION_CLOSED:
        who = "no bids - no winner" if m["winner"] is None else "WINNER %s with %s" % (m["winner"], m["amount"])
        return "[closed]  item %s: %s" % (m["item_id"], who)
    if t == P.BID_ACCEPTED:
        return "[ok]      bid of %s on item %s ACCEPTED (bid #%s)" % (m["amount"], m["item_id"], m["seq"])
    if t == P.BID_REJECTED:
        return "[refused] bid of %s on item %s refused: %s (current %s, next minimum %s)" % (
            m["amount"], m["item_id"], m["reason"], m["current_bid"], m["min_next_bid"])
    if t == P.ERROR:
        return "[ERROR]   %s: %s" % (m.get("code"), m.get("message"))
    if t == P.ITEMS:
        lines = ["[items]"]
        for i in m["items"]:
            tail = ("%.1fs left" % i["seconds_left"]) if i["status"] == "open" else "CLOSED, winner %s" % i.get("winner")
            lines.append("   #%-3d %-28s current %-6s by %-10s min next %-6s %s" % (
                i["item_id"], i["name"], i["current_bid"], i["high_bidder"], i["min_next_bid"], tail))
        return "\n".join(lines)
    if t == P.WATCH_OK:
        return "[watch]   item %s '%s' now watched: current %s by %s, %s" % (
            m["item_id"], m["name"], m["current_bid"], m["high_bidder"], m["status"])
    return "[%s] %s" % (t, json.dumps({k: v for k, v in m.items() if k != "type"}))


def reader(client, stop):
    while not stop.is_set():
        try:
            say(describe(client.recv(0.5)))
        except P.IdleTimeout:
            continue
        except (P.ConnectionClosed, OSError):
            say("[connection closed by server]")
            stop.set()
        except P.ProtocolError as exc:
            say("[bad message from server] %s" % exc)


def heartbeat(client, interval, stop):
    while not stop.wait(interval):
        try:
            client.send({"type": P.PING})
        except Exception:        # noqa: BLE001
            return


def run_command(client, line):
    parts = line.split(None, 2)
    if not parts:
        return True
    cmd = parts[0].lower()
    try:
        if cmd in ("quit", "exit"):
            client.send({"type": P.QUIT})
            time.sleep(0.2)
            return False
        if cmd == "help":
            say(__doc__)
        elif cmd == "login":
            client.send({"type": P.LOGIN, "user": parts[1]})
        elif cmd in ("items", "list"):
            client.send({"type": P.LIST_ITEMS})
        elif cmd == "watch":
            client.send({"type": P.WATCH, "item_id": int(parts[1])})
        elif cmd == "unwatch":
            client.send({"type": P.UNWATCH, "item_id": int(parts[1])})
        elif cmd == "bid":
            client.send({"type": P.BID, "item_id": int(parts[1]), "amount": int(parts[2])})
        elif cmd == "ping":
            client.send({"type": P.PING})
        elif cmd == "raw":
            client.send(json.loads(line.split(None, 1)[1]))
        elif cmd == "sleep":
            time.sleep(float(parts[1]))
        else:
            say("unknown command %r - type 'help'" % cmd)
    except (IndexError, ValueError):
        say("usage problem with %r - type 'help'" % line)
    return True


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8888)
    ap.add_argument("--user", help="log in immediately with this name")
    ap.add_argument("--script", help="read commands from this file instead of the keyboard")
    ap.add_argument("--ping-every", type=float, default=8.0, help="seconds between automatic PINGs")
    args = ap.parse_args(argv)
    client = AuctionClient(args.host, args.port)
    stop = threading.Event()
    threading.Thread(target=reader, args=(client, stop), daemon=True).start()
    threading.Thread(target=heartbeat, args=(client, args.ping_every, stop), daemon=True).start()
    say("connected to %s:%d - type 'help'" % (args.host, args.port))
    if args.user:
        run_command(client, "login " + args.user)
    source = open(args.script) if args.script else sys.stdin
    try:
        for line in source:
            if stop.is_set():
                break
            line = line.strip()
            if line and not line.startswith("#"):
                if args.script:
                    say("> " + line)
                if not run_command(client, line):
                    break
        if args.script:
            time.sleep(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
