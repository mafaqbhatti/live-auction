"""Socket-level tests: the server must survive partial reads, garbage, dead and frozen clients."""
import json
import socket
import struct
import threading
import time
import unittest

import helpers
from helpers import (expect_closed, login, raw_connect, read_msg, send_bytes, send_msg,
                     start_server, wait_until)
from auction import protocol as P
from auction.client import AuctionClient
from auction.core import demo_items


class ServerCase(unittest.TestCase):
    def serve(self, **cfg):
        server = start_server(**cfg)
        self.addCleanup(server.stop)
        return server

    def conn(self, server, **kw):
        s = raw_connect(server.port, **kw)
        self.addCleanup(s.close)
        return s

    def assert_server_still_works(self, server):
        c = AuctionClient("127.0.0.1", server.port)
        self.addCleanup(c.close)
        name = "sanity%d" % time.monotonic_ns()
        self.assertEqual(c.login(name)["type"], "LOGIN_OK")
        self.assertEqual(c.list_items()["type"], "ITEMS")


class FramingTests(ServerCase):
    def test_message_sent_one_byte_at_a_time(self):
        server = self.serve()
        s = self.conn(server)
        for b in P.encode({"type": "LOGIN", "user": "slow", "req": 1}):
            send_bytes(s, bytes([b]))
            time.sleep(0.002)
        self.assertEqual(read_msg(s)["type"], "LOGIN_OK")

    def test_two_messages_in_one_segment(self):
        server = self.serve()
        s = self.conn(server)
        send_bytes(s, P.encode({"type": "LOGIN", "user": "pipe", "req": 1})
                   + P.encode({"type": "LIST_ITEMS", "req": 2}))
        self.assertEqual(read_msg(s)["type"], "LOGIN_OK")
        self.assertEqual(read_msg(s)["type"], "ITEMS")

    def test_oversized_length_is_refused_and_connection_closed(self):
        server = self.serve()
        s = self.conn(server)
        send_bytes(s, struct.pack("!I", 50_000_000))
        err = read_msg(s)
        self.assertEqual((err["type"], err["code"]), ("ERROR", "too_large"))
        self.assertTrue(expect_closed(s))
        self.assert_server_still_works(server)

    def test_http_garbage_is_refused(self):
        server = self.serve()
        s = self.conn(server)
        send_bytes(s, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertEqual(read_msg(s)["code"], "too_large")
        self.assertTrue(expect_closed(s))

    def test_message_just_over_limit_refused_just_under_accepted(self):
        server = self.serve()
        s = self.conn(server)
        login(s, "edge")
        pad_ok = "x" * (P.MAX_CLIENT_MESSAGE - len(json.dumps({"type": "PING", "pad": ""}, separators=(",", ":"))))
        body = json.dumps({"type": "PING", "pad": pad_ok}, separators=(",", ":")).encode()
        self.assertEqual(len(body), P.MAX_CLIENT_MESSAGE)
        send_bytes(s, struct.pack("!I", len(body)) + body)
        self.assertEqual(read_msg(s)["type"], "PONG")
        send_bytes(s, struct.pack("!I", P.MAX_CLIENT_MESSAGE + 1))
        self.assertEqual(read_msg(s)["code"], "too_large")

    def test_zero_length_frame_is_a_strike_not_a_crash(self):
        server = self.serve()
        s = self.conn(server)
        send_bytes(s, struct.pack("!I", 0))
        self.assertEqual(read_msg(s)["code"], "bad_request")
        login(s, "after_zero")

    def test_half_header_then_silence_times_out(self):
        server = self.serve(msg_timeout=0.4)
        s = self.conn(server)
        send_bytes(s, b"\x00\x00")                 # slow-loris: header never completes
        self.assertEqual(read_msg(s, 3)["code"], "message_timeout")
        self.assertTrue(expect_closed(s))
        self.assert_server_still_works(server)

    def test_half_body_then_silence_times_out(self):
        server = self.serve(msg_timeout=0.4)
        s = self.conn(server)
        send_bytes(s, struct.pack("!I", 100) + b'{"type":')
        self.assertEqual(read_msg(s, 3)["code"], "message_timeout")


class BadInputTests(ServerCase):
    def frame(self, body):
        return struct.pack("!I", len(body)) + body

    def test_bad_bodies_get_errors_and_connection_survives_until_strike_limit(self):
        server = self.serve(max_strikes=5)
        s = self.conn(server)
        bad = [b"not json at all", b"\xff\xfe\xfa", b"[1,2,3]", b'"just a string"', b"[" * 3000,
               ]
        for body in bad[:4]:
            send_bytes(s, self.frame(body))
            self.assertEqual(read_msg(s)["type"], "ERROR")
        # 4 strikes so far: the connection still works
        login(s, "survivor")
        send_bytes(s, self.frame(bad[4]))           # 5th strike (deep nesting) -> closed
        self.assertEqual(read_msg(s)["type"], "ERROR")
        self.assertEqual(read_msg(s)["code"], "too_many_errors")
        self.assertTrue(expect_closed(s))
        self.assert_server_still_works(server)

    def test_unknown_and_missing_type(self):
        server = self.serve()
        s = self.conn(server)
        send_msg(s, {"type": "DROP_TABLE"})
        self.assertEqual(read_msg(s)["code"], "unknown_type")
        send_msg(s, {"nothing": 1})
        self.assertEqual(read_msg(s)["code"], "bad_request")
        send_msg(s, {"type": 7})
        self.assertEqual(read_msg(s)["code"], "bad_request")

    def test_commands_need_login(self):
        server = self.serve()
        s = self.conn(server)
        for msg in ({"type": "LIST_ITEMS"}, {"type": "WATCH", "item_id": 1},
                    {"type": "BID", "item_id": 1, "amount": 100}):
            send_msg(s, dict(msg, req=9))
            err = read_msg(s)
            self.assertEqual((err["code"], err["req"]), ("not_logged_in", 9))
        send_msg(s, {"type": "PING"})
        self.assertEqual(read_msg(s)["type"], "PONG")      # heartbeat allowed before login

    def test_invalid_field_values(self):
        server = self.serve(max_strikes=100)
        s = self.conn(server)
        login(s, "fields")
        bad_bids = [{"item_id": 1, "amount": 10.5}, {"item_id": 1, "amount": "100"},
                    {"item_id": 1, "amount": True}, {"item_id": 1, "amount": -5},
                    {"item_id": 1, "amount": 0}, {"item_id": 1, "amount": 10 ** 13},
                    {"item_id": 1}, {"amount": 100}, {"item_id": "1", "amount": 100},
                    {"item_id": 1.0, "amount": 100}, {"item_id": None, "amount": 100},
                    {"item_id": 2 ** 40, "amount": 100}, {"item_id": 1, "amount": float("nan")}]
        for fields in bad_bids:
            raw = json.dumps(dict(type="BID", **fields)).encode()      # allow NaN on the wire
            send_bytes(s, self.frame(raw))
            reply = read_msg(s)
            self.assertEqual((reply["type"], reply["code"]), ("ERROR", "bad_field"), fields)

    def test_unknown_item_is_a_clean_error_without_strike(self):
        server = self.serve(max_strikes=2)
        s = self.conn(server)
        login(s, "lost")
        for _ in range(5):
            send_msg(s, {"type": "BID", "item_id": 424242, "amount": 100})
            self.assertEqual(read_msg(s)["code"], "unknown_item")
        send_msg(s, {"type": "WATCH", "item_id": 424242})
        self.assertEqual(read_msg(s)["code"], "unknown_item")

    def test_bad_usernames_and_duplicate_login(self):
        server = self.serve(max_strikes=100)
        a, b = self.conn(server), self.conn(server)
        for bad in ("", "x" * 33, "has space", "new\nline", "a/b", "ünï", 5, None):
            send_msg(a, {"type": "LOGIN", "user": bad})
            self.assertEqual(read_msg(a)["code"], "bad_username", bad)
        login(a, "alice")
        send_msg(a, {"type": "LOGIN", "user": "alice2"})
        self.assertEqual(read_msg(a)["code"], "already_logged_in")
        send_msg(b, {"type": "LOGIN", "user": "alice"})
        self.assertEqual(read_msg(b)["code"], "user_in_use")
        a.close()                                           # name is freed on disconnect
        self.assertTrue(wait_until(lambda: self._can_login(server, "alice")))

    def _can_login(self, server, name):
        s = raw_connect(server.port)
        try:
            send_msg(s, {"type": "LOGIN", "user": name})
            return read_msg(s)["type"] == "LOGIN_OK"
        finally:
            s.close()


class LivenessTests(ServerCase):
    def test_silent_connection_dropped_before_login(self):
        server = self.serve(login_timeout=0.4)
        s = self.conn(server)
        self.assertEqual(read_msg(s, 3)["code"], "idle_timeout")
        self.assertTrue(expect_closed(s))

    def test_idle_client_dropped_but_pinging_client_survives(self):
        server = self.serve(idle_timeout=0.6, login_timeout=2)
        quiet, lively = self.conn(server), self.conn(server)
        login(quiet, "quiet")
        login(lively, "lively")
        end = time.monotonic() + 1.8
        while time.monotonic() < end:
            send_msg(lively, {"type": "PING"})
            self.assertEqual(read_msg(lively)["type"], "PONG")
            time.sleep(0.15)
        self.assertEqual(read_msg(quiet, 1)["code"], "idle_timeout")
        self.assertGreaterEqual(server.stats().get("idle_dropped", 0), 1)

    def test_abrupt_disconnects_do_not_hurt_the_server(self):
        server = self.serve()
        for i in range(30):
            s = raw_connect(server.port)
            if i % 3 == 0:
                send_bytes(s, b"\x00\x00\x00\x40{")            # half a message, then vanish
            elif i % 3 == 1:
                login(s, "gone%d" % i)
                send_msg(s, {"type": "WATCH", "item_id": 1})
            # RST instead of FIN
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            s.close()
        self.assertTrue(wait_until(lambda: server.stats()["connections_active"] == 0, 5))
        self.assertEqual(server.house.items[1].watchers, {})     # no leaked watchers
        self.assert_server_still_works(server)

    def test_connection_limit(self):
        server = self.serve(max_connections=3)
        held = [self.conn(server) for _ in range(3)]
        for h in held:
            send_msg(h, {"type": "PING"})
            self.assertEqual(read_msg(h)["type"], "PONG")
        extra = self.conn(server)
        self.assertEqual(read_msg(extra)["code"], "server_busy")
        self.assertTrue(expect_closed(extra))
        held[0].close()
        self.assertTrue(wait_until(lambda: server.stats()["connections_active"] == 2))
        self.assert_server_still_works(server)

    def test_quit_says_bye(self):
        server = self.serve()
        s = self.conn(server)
        login(s, "polite")
        send_msg(s, {"type": "QUIT"})
        self.assertEqual(read_msg(s)["type"], "BYE")
        self.assertTrue(expect_closed(s))


class SlowClientTests(ServerCase):
    def test_frozen_watcher_cannot_delay_other_clients(self):
        server = self.serve(items=demo_items(1, 600), out_queue_max=64, send_timeout=1.0, sndbuf=2048)
        # 1) a frozen watcher: tiny receive buffer, watches item 1, then never reads again
        frozen = self.conn(server, rcvbuf=2048)
        login(frozen, "frozen")
        send_msg(frozen, {"type": "WATCH", "item_id": 1})
        read_msg(frozen)
        # 2) a healthy watcher that reads everything
        healthy_updates, stop = [], threading.Event()
        healthy = AuctionClient("127.0.0.1", server.port)
        self.addCleanup(healthy.close)
        healthy.login("healthy")
        healthy.watch(1)

        def drain():
            while not stop.is_set():
                try:
                    m = healthy.recv(0.2)
                except P.IdleTimeout:
                    continue
                except (P.ConnectionClosed, OSError):
                    return
                if m["type"] == "BID_UPDATE":
                    healthy_updates.append(time.monotonic())
        t = threading.Thread(target=drain, daemon=True)
        t.start()
        # 3) a bidder sends many bids; every single reply must come back quickly
        bidder = AuctionClient("127.0.0.1", server.port)
        self.addCleanup(bidder.close)
        bidder.login("bidder")
        total, slowest = 2500, 0.0
        # (a bidder cannot outbid itself, so two bidders alternate)
        bidder2 = AuctionClient("127.0.0.1", server.port)
        self.addCleanup(bidder2.close)
        bidder2.login("bidder2")
        clients = (bidder, bidder2)
        for i in range(total):
            t0 = time.monotonic()
            reply = clients[i % 2].bid(1, 200 + i, on_async=lambda m: None)
            slowest = max(slowest, time.monotonic() - t0)
            self.assertEqual(reply["type"], "BID_ACCEPTED")
        # healthy watcher got every update, the frozen one was dropped, nobody stalled
        self.assertTrue(wait_until(lambda: len(healthy_updates) == total, 5),
                        "healthy watcher received %d of %d updates" % (len(healthy_updates), total))
        stop.set()
        self.assertLess(slowest, 0.5, "a bid reply took %.3fs - something blocked" % slowest)
        self.assertTrue(wait_until(lambda: server.stats().get("slow_dropped", 0) >= 1, 5),
                        "frozen client was never dropped: %s" % server.stats())


if __name__ == "__main__":
    unittest.main()
