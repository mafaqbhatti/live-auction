#!/usr/bin/env python3
"""
make_transcript.py - record a client session (including error cases) for the report
====================================================================================

Starts a private in-process server with one short auction, drives two bidders and one
misbehaving raw client through a fixed script and writes every message that crossed the
wire (-> client sends, <- server sends) to results/client_session_transcript.txt.
"""
import json
import os
import socket
import struct
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))

import serial_reference                                    # noqa: E402
from auction import protocol as P                          # noqa: E402
from auction.client import AuctionClient                   # noqa: E402
from auction.core import ItemSpec                          # noqa: E402
from auction.server import AuctionServer, ServerConfig     # noqa: E402

lines = []


def note(text):
    lines.append("")
    lines.append("# " + text)


def tracer(who):
    def trace(direction, msg):
        lines.append("%-6s %s %s" % (who, direction, json.dumps(msg, separators=(",", ":"))))
    return trace


def main():
    server = AuctionServer(ServerConfig(port=0, keep_audit=True),
                           [ItemSpec(1, "Vintage film camera", 100, 5, 4.0),
                            ItemSpec(2, "Signed cricket bat", 250, 10, 600)])
    server.start()
    lines.append("# Transcript of a live session (item 1 closes 4 s after server start)")
    lines.append("# '->' = sent by the client, '<-' = sent by the server, the left column is the client.")
    inbox = {"alice": [], "bob": []}
    alice = AuctionClient("127.0.0.1", server.port, trace=tracer("alice"))
    bob = AuctionClient("127.0.0.1", server.port, trace=tracer("bob"))

    note("ERROR CASE 1: asking for something before logging in")
    alice.send({"type": P.BID, "item_id": 1, "amount": 100, "req": 1})
    alice.recv(2)
    note("normal start: login, list, watch")
    alice.login("alice")
    bob.login("bob")
    alice.list_items()
    alice.watch(1, on_async=inbox["alice"].append)
    bob.watch(1, on_async=inbox["bob"].append)
    note("ERROR CASE 2: duplicate user name, unknown item")
    dup = AuctionClient("127.0.0.1", server.port, trace=tracer("mallory"))
    dup.login("alice")
    dup.close()
    alice.bid(99, 100)
    note("bidding: too low, accepted, equal bid loses, higher bid wins, cannot outbid yourself")
    alice.bid(1, 90, on_async=inbox["alice"].append)
    alice.bid(1, 100, on_async=inbox["alice"].append)
    bob.bid(1, 100, on_async=inbox["bob"].append)
    bob.bid(1, 105, on_async=inbox["bob"].append)
    bob.bid(1, 500, on_async=inbox["bob"].append)
    note("ERROR CASE 3: invalid field types (amount is a float / a string)")
    for rid, bad_amount in ((77, 12.5), (78, "lots")):
        alice.send({"type": P.BID, "item_id": 1, "amount": bad_amount, "req": rid})
        while alice.recv(2).get("req") != rid:       # skip any notification that arrives first
            pass
    note("ERROR CASE 4: malformed JSON and an oversized frame sent by a raw socket")
    raw = socket.create_connection(("127.0.0.1", server.port))
    raw.sendall(struct.pack("!I", 9) + b"{not json")
    raw.settimeout(2)
    hdr = raw.recv(4)
    body = raw.recv(struct.unpack("!I", hdr)[0])
    lines.append("raw    <- %s" % body.decode())
    raw.sendall(struct.pack("!I", 10_000_000))
    hdr = raw.recv(4)
    body = raw.recv(struct.unpack("!I", hdr)[0])
    lines.append("raw    <- %s    (then the server closes this connection)" % body.decode())
    raw.close()
    note("waiting for the deadline: both watchers are told who won, exactly once")
    deadline = time.monotonic() + 6
    for name, c in (("alice", alice), ("bob", bob)):
        while time.monotonic() < deadline:
            try:
                m = c.recv(0.5)
                inbox[name].append(m)
                if m["type"] == P.AUCTION_CLOSED:
                    break
            except P.IdleTimeout:
                continue
    note("ERROR CASE 5: a bid after the auction closed is refused")
    alice.bid(1, 1000)
    alice.close()
    bob.close()
    server.stop()
    lines.append("")
    lines.append("# " + serial_reference.format_report(serial_reference.verify_records(server.audit.records)))
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    out = os.path.join(ROOT, "results", "client_session_transcript.txt")
    with open(out, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print("\nwrote", out)


if __name__ == "__main__":
    main()
