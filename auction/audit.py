"""
auction.audit - append-only decision log
=========================================

Every bid decision and every auction closing is appended (as one JSON line) to an
audit log.  Records are produced INSIDE the item's critical section, so for any one
item the order of records in the log is exactly the order in which the lock
serialised the decisions.  tools/serial_reference.py replays that order with an
independent single-threaded implementation of the rules and checks that the server
made exactly the same decisions - this is the project's "serial baseline" and
correctness check.

Writing to disk is done by a background thread so that no bid ever waits for I/O.
"""

import json
import queue
import threading

_STOP = object()


class AuditLog:
    def __init__(self, path=None, keep=False):
        self.records = [] if keep else None   # in-memory copy (tests / race test)
        self._fh = open(path, "w", encoding="utf-8") if path else None
        self.enabled = self._fh is not None or keep
        self._q = queue.SimpleQueue()
        self._thread = None
        self._closed = False
        if self._fh is not None:
            self._thread = threading.Thread(target=self._run, name="audit-writer", daemon=True)
            self._thread.start()

    def record(self, rec):
        """Thread-safe, never blocks (list.append / SimpleQueue.put are non-blocking)."""
        if self._closed:
            return
        if self.records is not None:
            self.records.append(rec)
        if self._fh is not None:
            self._q.put(rec)

    def _run(self):
        fh = self._fh
        while True:
            rec = self._q.get()
            if rec is _STOP:
                break
            fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
            if self._q.empty():
                fh.flush()
        fh.flush()

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self._thread is not None:
            self._q.put(_STOP)
            self._thread.join(timeout=10)
            self._fh.close()
