"""Unit tests for the auction rules and closing logic - no sockets, fake clock."""
import json
import threading
import unittest

import helpers  # noqa: F401  (sets sys.path)
from auction.audit import AuditLog
from auction.core import AuctionHouse, ItemSpec, CLOSED, OPEN
import serial_reference as sr


class FakeClock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


class FakeWatcher:
    def __init__(self, cid):
        self.cid = cid
        self.messages = []

    def enqueue_raw(self, data):
        self.messages.append(json.loads(data[4:]))
        return True


def make_house(mode, duration=10.0, start=100, inc=5):
    clock = FakeClock()
    audit = AuditLog(keep=True)
    house = AuctionHouse([ItemSpec(1, "thing", start, inc, duration),
                          ItemSpec(2, "other", start, inc, duration)],
                         lock_mode=mode, clock=clock, audit=audit)
    house.start()
    return house, clock, audit


class RuleTests(unittest.TestCase):
    def each_mode(self):
        for mode in ("item", "global"):
            with self.subTest(lock_mode=mode):
                yield mode

    def test_first_bid_must_reach_start_price(self):
        for mode in self.each_mode():
            house, _, _ = make_house(mode)
            self.assertEqual(house.place_bid("a", 1, 99).reason, "too_low")
            self.assertTrue(house.place_bid("a", 1, 100).accepted)

    def test_equal_and_lower_bids_refused_higher_needs_increment(self):
        for mode in self.each_mode():
            house, _, _ = make_house(mode)
            house.place_bid("a", 1, 100)
            self.assertEqual(house.place_bid("b", 1, 100).reason, "too_low")   # tie: first wins
            self.assertEqual(house.place_bid("b", 1, 104).reason, "too_low")   # < +5 increment
            res = house.place_bid("b", 1, 105)
            self.assertTrue(res.accepted)
            self.assertEqual((res.current_bid, res.high_bidder, res.seq), (105, "b", 2))

    def test_cannot_outbid_yourself(self):
        for mode in self.each_mode():
            house, _, _ = make_house(mode)
            house.place_bid("a", 1, 100)
            self.assertEqual(house.place_bid("a", 1, 500).reason, "already_highest")

    def test_unknown_item(self):
        house, _, _ = make_house("item")
        with self.assertRaises(KeyError):
            house.place_bid("a", 99, 100)

    def test_items_are_independent(self):
        house, _, _ = make_house("item")
        house.place_bid("a", 1, 100)
        self.assertTrue(house.place_bid("a", 2, 100).accepted)


class ClosingTests(unittest.TestCase):
    def test_deadline_boundary_bid_exactly_at_deadline_is_refused(self):
        for mode in ("item", "global"):
            with self.subTest(lock_mode=mode):
                house, clock, _ = make_house(mode, duration=10.0)
                clock.t += 9.999
                self.assertTrue(house.place_bid("a", 1, 100).accepted)
                clock.t = 1000.0 + 10.0              # t_rel == deadline exactly
                res = house.place_bid("b", 1, 500)
                self.assertFalse(res.accepted)
                self.assertEqual(res.reason, "auction_closed")

    def test_winner_announced_exactly_once_to_each_watcher(self):
        for mode in ("item", "global"):
            with self.subTest(lock_mode=mode):
                house, clock, audit = make_house(mode)
                w1, w2 = FakeWatcher(1), FakeWatcher(2)
                house.watch(w1, 1)
                house.watch(w2, 1)
                house.place_bid("a", 1, 100)
                house.place_bid("b", 1, 120)
                clock.t += 11
                # every path that can notice the deadline, several times over
                house.close_due(); house.close_due()
                house.list_items()
                house.place_bid("c", 1, 999)
                house.watch(FakeWatcher(3), 1)
                for w in (w1, w2):
                    closed = [m for m in w.messages if m["type"] == "AUCTION_CLOSED"]
                    self.assertEqual(len(closed), 1)
                    self.assertEqual((closed[0]["winner"], closed[0]["amount"]), ("b", 120))
                closes = [r for r in audit.records if r["event"] == "close"]
                self.assertEqual(len(closes), 2)    # one per item (item 2 also expired), not more
                self.assertEqual(sorted(r["item_id"] for r in closes), [1, 2])

    def test_closed_without_bids_has_no_winner(self):
        house, clock, _ = make_house("item")
        w = FakeWatcher(1)
        house.watch(w, 2)
        clock.t += 20
        house.close_due()
        msg = [m for m in w.messages if m["type"] == "AUCTION_CLOSED"][0]
        self.assertIsNone(msg["winner"])
        self.assertIsNone(msg["amount"])

    def test_watching_a_closed_item_returns_closed_snapshot_and_registers_nothing(self):
        house, clock, _ = make_house("item")
        house.place_bid("a", 1, 100)
        clock.t += 20
        w = FakeWatcher(9)
        snap = house.watch(w, 1)
        self.assertEqual((snap["status"], snap["winner"]), (CLOSED, "a"))
        self.assertEqual(house.items[1].watchers, {})

    def test_bid_update_goes_to_watchers_only_and_in_order(self):
        house, _, _ = make_house("item")
        w, other = FakeWatcher(1), FakeWatcher(2)
        house.watch(w, 1)
        house.watch(other, 2)
        for i, user in enumerate("abcd"):
            house.place_bid(user, 1, 100 + 10 * i)
        updates = [m for m in w.messages if m["type"] == "BID_UPDATE"]
        self.assertEqual([u["seq"] for u in updates], [1, 2, 3, 4])
        self.assertEqual(other.messages, [])

    def test_status_is_open_before_deadline(self):
        house, _, _ = make_house("item")
        self.assertTrue(all(s["status"] == OPEN for s in house.list_items()))


class ConcurrencyTests(unittest.TestCase):
    def test_many_threads_random_bids_match_serial_replay(self):
        import random
        for mode in ("item", "global"):
            with self.subTest(lock_mode=mode):
                house, _, audit = make_house(mode, duration=1e9, start=1, inc=1)
                barrier = threading.Barrier(16)

                def worker(k):
                    rng = random.Random(k)
                    barrier.wait()
                    for _ in range(400):
                        house.place_bid("u%d" % k, rng.choice((1, 2)), rng.randint(1, 3000))

                ts = [threading.Thread(target=worker, args=(k,)) for k in range(16)]
                [t.start() for t in ts]
                [t.join() for t in ts]
                audit.record({"event": "summary", "final_state": house.final_state()})
                report = sr.verify_records(audit.records)
                self.assertTrue(report["ok"], report["violations"])
                self.assertEqual(report["bids"], 16 * 400)


if __name__ == "__main__":
    unittest.main()
