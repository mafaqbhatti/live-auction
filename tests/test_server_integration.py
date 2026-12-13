"""End-to-end tests over real TCP: deadlines, notifications, race test, serial replay."""
import threading
import time
import unittest

import helpers
from helpers import start_server
from auction import protocol as P
from auction.client import AuctionClient
from auction.core import ItemSpec
import race_test
import serial_reference as sr


class DeadlineTests(unittest.TestCase):
    def run_deadline_scenario(self, lock_mode):
        duration = 1.5
        server = start_server(items=[ItemSpec(1, "closing soon", 100, 1, duration),
                                     ItemSpec(2, "no bids", 100, 1, duration)],
                              lock_mode=lock_mode)
        self.addCleanup(server.stop)
        n_bidders, n_watchers = 12, 5
        inboxes = {}
        clients = []

        def connect(name):
            c = AuctionClient("127.0.0.1", server.port)
            self.addCleanup(c.close)
            c.login(name)
            inboxes[name] = []
            clients.append((name, c))
            return c

        watchers = [connect("watcher%d" % i) for i in range(n_watchers)]
        for i, w in enumerate(watchers):
            w.watch(1, on_async=inboxes["watcher%d" % i].append)
            w.watch(2, on_async=inboxes["watcher%d" % i].append)
        bidders = [connect("bidder%d" % i) for i in range(n_bidders)]
        accepted_by_user = {}
        closed_reply_seen = threading.Event()
        errors = []

        def hammer(i):
            """Bid with ever-higher amounts until the server says the auction is closed."""
            c, name = bidders[i], "bidder%d" % i
            amount = 100 + i
            try:
                while True:
                    reply = c.bid(1, amount, on_async=inboxes[name].append)
                    if reply["type"] == P.BID_ACCEPTED:
                        accepted_by_user.setdefault(name, []).append(amount)
                    elif reply["reason"] == "auction_closed":
                        closed_reply_seen.set()
                        return
                    amount = max(amount, reply.get("current_bid", amount)) + 1 + i
            except Exception as exc:     # noqa: BLE001
                errors.append(repr(exc))

        ts = [threading.Thread(target=hammer, args=(i,)) for i in range(n_bidders)]
        [t.start() for t in ts]
        [t.join(timeout=15) for t in ts]
        self.assertEqual(errors, [])
        self.assertTrue(closed_reply_seen.is_set())
        time.sleep(0.3)
        # drain whatever the watchers received
        for i, w in enumerate(watchers):
            try:
                while True:
                    inboxes["watcher%d" % i].append(w.recv(0.3))
            except P.IdleTimeout:
                pass
        state = {s["item_id"]: s for s in server.house.final_state()}
        self.assertEqual(state[1]["status"], "closed")
        winner, amount = state[1]["high_bidder"], state[1]["current_bid"]
        self.assertIsNotNone(winner)
        # the highest accepted amount of any bidder is the winning amount
        self.assertEqual(amount, max(max(v) for v in accepted_by_user.values()))
        for i in range(n_watchers):
            msgs = inboxes["watcher%d" % i]
            closed1 = [m for m in msgs if m["type"] == P.AUCTION_CLOSED and m["item_id"] == 1]
            closed2 = [m for m in msgs if m["type"] == P.AUCTION_CLOSED and m["item_id"] == 2]
            self.assertEqual(len(closed1), 1, "winner must be announced exactly once")
            self.assertEqual((closed1[0]["winner"], closed1[0]["amount"]), (winner, amount))
            self.assertEqual(len(closed2), 1)
            self.assertIsNone(closed2[0]["winner"])
            # BID_UPDATEs arrive in acceptance order and none after the closing message
            seqs = [m["seq"] for m in msgs if m["type"] == P.BID_UPDATE and m["item_id"] == 1]
            self.assertEqual(seqs, sorted(seqs))
            idx_close = msgs.index(closed1[0])
            self.assertFalse(any(m["type"] == P.BID_UPDATE and m["item_id"] == 1 for m in msgs[idx_close + 1:]))
        # later bids are refused
        late = bidders[0].bid(1, 10 ** 9)
        self.assertEqual((late["type"], late["reason"]), (P.BID_REJECTED, "auction_closed"))
        server.stop()
        report = sr.verify_records(server.audit.records)
        self.assertTrue(report["ok"], report["violations"])
        self.assertEqual(report["closes"], 2)
        # every accepted bid was decided strictly before the deadline
        accepted = [r for r in server.audit.records if r["event"] == "bid" and r["accepted"]]
        self.assertTrue(accepted)
        self.assertTrue(all(r["t"] < duration for r in accepted))

    def test_deadline_item_lock(self):
        self.run_deadline_scenario("item")

    def test_deadline_global_lock(self):
        self.run_deadline_scenario("global")

    def test_closer_thread_announces_without_any_client_activity(self):
        server = start_server(items=[ItemSpec(1, "quiet", 10, 1, 0.5)])
        self.addCleanup(server.stop)
        w = AuctionClient("127.0.0.1", server.port)
        self.addCleanup(w.close)
        w.login("w")
        w.watch(1)
        bidder = AuctionClient("127.0.0.1", server.port)
        self.addCleanup(bidder.close)
        bidder.login("b")
        bidder.bid(1, 50)
        t0 = time.monotonic()
        msgs = []
        while True:
            m = w.recv(3)
            msgs.append(m)
            if m["type"] == P.AUCTION_CLOSED:
                break
        self.assertEqual([m["type"] for m in msgs], [P.BID_UPDATE, P.AUCTION_CLOSED])
        self.assertLess(time.monotonic() - t0, 1.0)
        self.assertEqual((msgs[-1]["winner"], msgs[-1]["amount"]), ("b", 50))
        with self.assertRaises(P.IdleTimeout):          # and never a second announcement
            w.recv(0.7)


class RaceTests(unittest.TestCase):
    def test_100_clients_same_instant_exactly_one_winner(self):
        for mode in ("item", "global"):
            with self.subTest(lock_mode=mode):
                res = race_test.run_race(mode, clients=100, rounds=8)
                self.assertTrue(res["ok"], res["text"])

    def test_race_with_slow_critical_section(self):
        res = race_test.run_race("item", clients=40, rounds=4, crit_delay=0.002)
        self.assertTrue(res["ok"], res["text"])


if __name__ == "__main__":
    unittest.main()
