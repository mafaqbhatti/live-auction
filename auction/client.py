"""
auction.client - minimal client library
========================================
Used by the interactive client, the load generator, the race test and the tests.

The socket is non-blocking and all waiting uses select() (see protocol.py), so one
thread may read while another sends.  `request()` is the simple synchronous style:
send a message with a fresh "req" id and read until the reply with that id arrives;
anything else that arrives meanwhile (BID_UPDATE, AUCTION_CLOSED, ...) is passed to
`on_async`.
"""

import socket
import threading
import time

from . import protocol as P


class AuctionClient:
    def __init__(self, host, port, connect_timeout=5.0, trace=None):
        self.sock = socket.create_connection((host, port), timeout=connect_timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.setblocking(False)
        self.trace = trace            # optional callable(direction, message_dict)
        self.user = None
        self._send_lock = threading.Lock()
        self._next_req = 0

    # ------------------------------------------------------------------ I/O
    def send(self, msg, timeout=10.0):
        data = P.encode(msg)
        with self._send_lock:
            P.send_all(self.sock, data, timeout)
        if self.trace:
            self.trace("->", msg)

    def recv(self, timeout=None):
        msg = P.recv_message(self.sock, timeout, 10.0, P.MAX_SERVER_MESSAGE)
        if self.trace:
            self.trace("<-", msg)
        return msg

    def request(self, msg, timeout=10.0, on_async=None):
        self._next_req += 1
        rid = self._next_req
        self.send(dict(msg, req=rid))
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise P.IdleTimeout("no reply to request %d" % rid)
            reply = self.recv(remaining)
            if reply.get("req") == rid:
                return reply
            if on_async is not None:
                on_async(reply)

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    # ---------------------------------------------------------- conveniences
    def login(self, user, **kw):
        reply = self.request({"type": P.LOGIN, "user": user}, **kw)
        if reply.get("type") == P.LOGIN_OK:
            self.user = user
        return reply

    def list_items(self, **kw):
        return self.request({"type": P.LIST_ITEMS}, **kw)

    def watch(self, item_id, **kw):
        return self.request({"type": P.WATCH, "item_id": item_id}, **kw)

    def bid(self, item_id, amount, **kw):
        return self.request({"type": P.BID, "item_id": item_id, "amount": amount}, **kw)

    def ping(self, **kw):
        return self.request({"type": P.PING}, **kw)
