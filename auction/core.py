"""
auction.core - auction state, bid rules, locking strategies, closing logic
==========================================================================

This module knows nothing about sockets.  A watcher is any object with

    cid                      unique id (int)
    enqueue_raw(data) -> bool   NON-BLOCKING; queue framed bytes for that client

so the whole concurrency design can be unit-tested with fake watchers.

Locking strategies  (AuctionHouse(lock_mode=...))
-------------------------------------------------
"global" : ONE lock object is shared by every item (and by the user registry in
           server.py).  Simple and obviously safe, but all bidders are serialised
           even when they bid on different items.   <- the "serial" baseline
"item"   : each item owns its own lock.  Bids on different items run in parallel;
           bids on the SAME item are still serialised, which is exactly what makes
           "two simultaneous bids can never both be the highest" true.

Rules that make the design safe
-------------------------------
1. A bid is decided entirely inside `with item.lock:` -> check-then-act is atomic.
2. The clock is read INSIDE the lock.  A bid is accepted only if
   t_rel < deadline, where t_rel = clock() - server_start.  A bid that wins the lock
   at or after the deadline is refused ("auction_closed") - so a bid that arrives at
   the same instant as the closing is decided by who gets the lock first, and the
   audit log records exactly that.
3. Closing is idempotent: `_expire_locked` flips status OPEN -> CLOSED under the lock
   and broadcasts AUCTION_CLOSED in that same critical section, so the winner is
   announced exactly once no matter whether the closer thread, a late bid, a WATCH or
   a LIST_ITEMS notices the deadline first.
4. Nothing inside a critical section may block on the network: notifications are only
   put on each watcher's bounded outbound queue with put_nowait (see server.py).
5. No code path ever holds two item locks, or an item lock while acquiring another
   lock that can wait for an item lock -> no lock-ordering deadlocks.
   (stats lock is only ever taken *inside* an item lock, never the other way round.)

"First" for tied bids: the bid that wins the item lock first (smallest per-item
decision number `n` in the audit log).  An equal bid that arrives later is refused
as "too_low" because a bid must beat the current bid by at least min_increment.
"""

import json
import threading
import time
from dataclasses import dataclass

from . import protocol as P

OPEN = "open"
CLOSED = "closed"


@dataclass(frozen=True)
class ItemSpec:
    item_id: int
    name: str
    start_price: int = 100
    min_increment: int = 1
    duration: float = 60.0      # seconds after server start

    def validate(self):
        if isinstance(self.item_id, bool) or not isinstance(self.item_id, int) \
                or not 0 < self.item_id <= P.MAX_ITEM_ID:
            raise ValueError("item_id must be a positive integer: %r" % (self.item_id,))
        if not isinstance(self.name, str) or not 1 <= len(self.name) <= 80:
            raise ValueError("item %s: name must be 1-80 characters" % self.item_id)
        for field in ("start_price", "min_increment"):
            value = getattr(self, field)
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= P.MAX_AMOUNT:
                raise ValueError("item %s: %s must be a positive integer" % (self.item_id, field))
        if isinstance(self.duration, bool) or not isinstance(self.duration, (int, float)) \
                or self.duration <= 0:
            raise ValueError("item %s: duration must be > 0 seconds" % self.item_id)


def load_items(path):
    """Read a JSON list of item objects (see items.json)."""
    with open(path, "r", encoding="utf-8") as fh:
        raw = json.load(fh)
    if not isinstance(raw, list) or not raw:
        raise ValueError("items file must contain a non-empty JSON list")
    specs = []
    for entry in raw:
        try:
            spec = ItemSpec(**entry)
        except TypeError as exc:
            raise ValueError("bad item entry %r: %s" % (entry, exc)) from None
        spec.validate()
        specs.append(spec)
    if len({s.item_id for s in specs}) != len(specs):
        raise ValueError("duplicate item_id in items file")
    return specs


def demo_items(count, duration, start_price=100, min_increment=1):
    return [ItemSpec(i, "Demo item %d" % i, start_price, min_increment, duration)
            for i in range(1, count + 1)]


@dataclass
class BidResult:
    accepted: bool
    reason: str            # "ok" | "auction_closed" | "already_highest" | "too_low"
    item_id: int
    amount: int
    current_bid: int
    high_bidder: object
    min_next_bid: int
    seq: object            # accepted-bid number for this item, or None


class Item:
    def __init__(self, spec, lock):
        spec.validate()
        self.item_id = spec.item_id
        self.name = spec.name
        self.start_price = spec.start_price
        self.min_increment = spec.min_increment
        self.deadline = float(spec.duration)   # seconds after server start ("t_rel")
        self.lock = lock                       # shared (global mode) or private (item mode)
        # ---- everything below is protected by self.lock ----
        self.status = OPEN
        self.current_bid = 0
        self.high_bidder = None
        self.bid_count = 0        # accepted bids
        self.decisions = 0        # accepted + rejected decisions (audit sequence number)
        self.rejected = 0
        self.watchers = {}        # cid -> watcher

    def min_next_bid(self):
        return self.start_price if self.bid_count == 0 else self.current_bid + self.min_increment


class AuctionHouse:
    def __init__(self, specs, lock_mode="item", crit_delay=0.0,
                 clock=time.monotonic, audit=None):
        if lock_mode not in ("item", "global"):
            raise ValueError("lock_mode must be 'item' or 'global'")
        specs = list(specs)
        if len({s.item_id for s in specs}) != len(specs):
            raise ValueError("duplicate item_id")
        self.lock_mode = lock_mode
        self.crit_delay = float(crit_delay)   # SIMULATED durable-write time per accepted bid
        self.clock = clock
        self.audit = audit
        self.global_lock = threading.Lock()
        self.items = {}
        for spec in specs:
            lock = self.global_lock if lock_mode == "global" else threading.Lock()
            self.items[spec.item_id] = Item(spec, lock)
        self.t0 = None

    # ---------------------------------------------------------------- time
    def start(self):
        """Start the auction clock; every deadline is measured from this moment."""
        self.t0 = self.clock()
        if self.audit is not None and self.audit.enabled:
            self.audit.record({
                "event": "config", "lock_mode": self.lock_mode,
                "items": [{"item_id": i.item_id, "name": i.name, "start_price": i.start_price,
                           "min_increment": i.min_increment, "deadline": i.deadline}
                          for i in self.items.values()]})

    def _now(self):
        return self.clock() - self.t0

    # ------------------------------------------------- helpers (lock held)
    def _broadcast(self, item, msg):
        """Encode once, queue for every watcher.  Never blocks (put_nowait)."""
        data = P.encode(msg)
        for watcher in item.watchers.values():
            watcher.enqueue_raw(data)

    def _expire_locked(self, item, t_rel):
        """Close the item if its deadline has passed.  Idempotent.  Lock must be held."""
        if item.status == OPEN and t_rel >= item.deadline:
            item.status = CLOSED
            winner = item.high_bidder
            amount = item.current_bid if winner is not None else None
            self._broadcast(item, {"type": P.AUCTION_CLOSED, "item_id": item.item_id,
                                   "winner": winner, "amount": amount,
                                   "bid_count": item.bid_count})
            item.watchers.clear()    # nothing more will ever be sent for this item
            if self.audit is not None and self.audit.enabled:
                self.audit.record({"event": "close", "item_id": item.item_id, "t": t_rel,
                                   "winner": winner, "amount": amount})

    def _snapshot_locked(self, item, t_rel):
        snap = {"item_id": item.item_id, "name": item.name,
                "start_price": item.start_price, "min_increment": item.min_increment,
                "current_bid": item.current_bid, "high_bidder": item.high_bidder,
                "bid_count": item.bid_count, "min_next_bid": item.min_next_bid(),
                "status": item.status}
        if item.status == OPEN:
            snap["seconds_left"] = round(max(0.0, item.deadline - t_rel), 3)
        else:
            snap["seconds_left"] = 0.0
            snap["winner"] = item.high_bidder
        return snap

    # --------------------------------------------------------- operations
    def get_item(self, item_id):
        return self.items.get(item_id)

    def list_items(self):
        out = []
        for item_id in sorted(self.items):
            item = self.items[item_id]
            with item.lock:
                t_rel = self._now()
                self._expire_locked(item, t_rel)
                out.append(self._snapshot_locked(item, t_rel))
        return out

    def watch(self, watcher, item_id):
        item = self.items[item_id]      # KeyError -> caller reports unknown_item
        with item.lock:
            t_rel = self._now()
            self._expire_locked(item, t_rel)
            if item.status == OPEN:
                item.watchers[watcher.cid] = watcher
            return self._snapshot_locked(item, t_rel)

    def unwatch(self, watcher, item_id):
        item = self.items.get(item_id)
        if item is not None:
            with item.lock:
                item.watchers.pop(watcher.cid, None)

    def place_bid(self, user, item_id, amount):
        """Validate and apply one bid atomically.  Raises KeyError for an unknown item."""
        item = self.items[item_id]
        with item.lock:
            t_rel = self._now()                 # clock read INSIDE the critical section
            self._expire_locked(item, t_rel)
            item.decisions += 1
            seq = None
            if item.status != OPEN:
                accepted, reason = False, "auction_closed"
            elif user == item.high_bidder:
                accepted, reason = False, "already_highest"
            elif amount < item.min_next_bid():
                accepted, reason = False, "too_low"
            else:
                accepted, reason = True, "ok"
                if self.crit_delay > 0:
                    # Models a durable write (database / disk) done while the lock is
                    # held.  time.sleep releases the GIL, so this is where lock
                    # granularity becomes visible.  Default 0 = no simulated cost.
                    time.sleep(self.crit_delay)
                item.current_bid = amount
                item.high_bidder = user
                item.bid_count += 1
                seq = item.bid_count
                self._broadcast(item, {"type": P.BID_UPDATE, "item_id": item_id,
                                       "amount": amount, "bidder": user, "seq": seq})
            if not accepted:
                item.rejected += 1
            if self.audit is not None and self.audit.enabled:
                self.audit.record({"event": "bid", "item_id": item_id, "n": item.decisions,
                                   "user": user, "amount": amount, "accepted": accepted,
                                   "reason": reason, "seq": seq, "t": t_rel})
            return BidResult(accepted, reason, item_id, amount, item.current_bid,
                             item.high_bidder, item.min_next_bid(), seq)

    def close_due(self):
        """Close every item whose deadline has passed.

        Returns the number of seconds until the next deadline (None if all closed).
        Called by the server's closer thread.
        """
        nxt = None
        for item in self.items.values():
            if item.status != OPEN:         # racy read is fine: re-checked under the lock
                continue
            with item.lock:
                t_rel = self._now()
                self._expire_locked(item, t_rel)
                if item.status == OPEN:
                    remaining = item.deadline - t_rel
                    nxt = remaining if nxt is None else min(nxt, remaining)
        return nxt

    # ------------------------------------------------------------ reporting
    def final_state(self):
        out = []
        for item_id in sorted(self.items):
            item = self.items[item_id]
            with item.lock:
                out.append({"item_id": item_id, "status": item.status,
                            "current_bid": item.current_bid, "high_bidder": item.high_bidder,
                            "bid_count": item.bid_count, "decisions": item.decisions,
                            "rejected": item.rejected})
        return out
