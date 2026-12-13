"""
auction.server - thread-per-connection TCP auction server
==========================================================

Threads
-------
accept thread      : accepts connections, enforces max_connections
closer thread      : closes auctions at their deadline (and announces the winner)
per connection     : READER thread  - parses requests, runs the bid logic, queues replies
                     WRITER thread  - the ONLY thread that ever writes to that socket

Why a writer thread per connection?
-----------------------------------
Notifications are produced while a lock is held (so that watchers see bids in the
order they were accepted).  A blocking send() to a frozen client inside a critical
section would stall every bidder.  Therefore a producer never touches a socket: it
only does `queue.put_nowait(bytes)` on the target's bounded outbound queue.  The
writer thread drains that queue with a send deadline.  A client whose queue is full,
or that does not accept data within `send_timeout`, is dropped ("slow client") - it
can never delay anyone else.  The reader thread keeps the "one thread per
connection" model for request handling; the writer is an implementation detail.

Robustness policy (what happens on bad input)
---------------------------------------------
* partial reads            -> handled (recv_exact loops; messages may arrive byte by byte)
* oversized length field   -> ERROR too_large, connection closed (cannot resync)
* bad JSON / wrong types   -> ERROR + one "strike"; connection closed after max_strikes
* unknown message type     -> ERROR unknown_type + strike
* silent client            -> closed after login_timeout (before LOGIN) / idle_timeout
                              (after LOGIN); clients keep alive with PING
* half-sent message        -> closed after msg_timeout (slow-loris protection)
* peer vanishes / RST      -> reader sees ConnectionClosed, state is cleaned up
* too many connections     -> new ones get ERROR server_busy and are closed
* any unexpected exception in a connection thread is caught and only drops that client
"""

import argparse
import collections
import itertools
import logging
import os
import queue
import signal
import socket
import sys
import threading
import time
from dataclasses import dataclass

from . import protocol as P
from .audit import AuditLog
from .core import AuctionHouse, OPEN, demo_items, load_items

log = logging.getLogger("auction.server")
_CLOSE = object()      # sentinel: "flush what is queued, then close"


@dataclass
class ServerConfig:
    host: str = "127.0.0.1"
    port: int = 8888
    lock_mode: str = "item"          # "item" or "global"
    crit_delay: float = 0.0          # simulated durable-write time inside the lock (seconds)
    login_timeout: float = 10.0      # max silence before LOGIN
    idle_timeout: float = 30.0       # max silence after LOGIN (clients send PING)
    msg_timeout: float = 5.0         # max time to finish a message once started
    send_timeout: float = 5.0        # max time a client may take to accept queued data
    out_queue_max: int = 256         # per-connection outbound queue bound
    max_strikes: int = 5             # protocol violations tolerated per connection
    max_connections: int = 500       # (also keeps select() below FD_SETSIZE=1024)
    sndbuf: int = None               # optional SO_SNDBUF (used by the frozen-client test)
    audit_path: str = None           # write the audit log (JSON lines) here
    keep_audit: bool = False         # keep the audit log in memory (tests)


class Connection:
    def __init__(self, server, sock, addr, cid):
        self.server = server
        self.cfg = server.cfg
        self.sock = sock
        self.addr = addr
        self.cid = cid
        self.user = None
        self.watching = set()          # touched only by the reader thread
        self.strikes = 0
        self._outq = queue.Queue(maxsize=self.cfg.out_queue_max)
        self._closed = threading.Event()
        self._close_lock = threading.Lock()
        self._flush_then_close = False
        self._stop_reading = False
        self._reader = threading.Thread(target=self._read_loop, name="conn-%d-r" % cid, daemon=True)
        self._writer = threading.Thread(target=self._write_loop, name="conn-%d-w" % cid, daemon=True)

    def start(self):
        self._writer.start()
        self._reader.start()

    # ------------------------------------------------------------ output side
    def enqueue_raw(self, data):
        """Queue framed bytes for this client.  NEVER blocks (safe under any lock)."""
        if self._closed.is_set():
            return False
        try:
            self._outq.put_nowait(data)
            return True
        except queue.Full:
            self.server.bump("slow_dropped")
            log.warning("conn %d (%s): outbound queue full -> dropping slow client", self.cid, self.user)
            self.close()
            return False

    def _send(self, mtype, req=None, **fields):
        msg = {"type": mtype}
        msg.update(fields)
        if req is not None:
            msg["req"] = req
        return self.enqueue_raw(P.encode(msg))

    def close_graceful(self):
        """Close after everything already queued (e.g. a final ERROR) has been sent."""
        self._flush_then_close = True
        self._stop_reading = True
        try:
            self._outq.put_nowait(_CLOSE)
        except queue.Full:
            self.close()

    def close(self):
        """Hard close; safe to call from any thread, any number of times."""
        with self._close_lock:
            if self._closed.is_set():
                return
            self._closed.set()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    def _write_loop(self):
        try:
            while not self._closed.is_set():
                try:
                    data = self._outq.get(timeout=0.5)
                except queue.Empty:
                    continue
                if data is _CLOSE:
                    break
                P.send_all(self.sock, data, self.cfg.send_timeout, self._closed.is_set)
        except P.SendTimeout:
            self.server.bump("slow_dropped")
            log.warning("conn %d (%s): send timeout -> dropping slow client", self.cid, self.user)
        except P.ConnectionClosed:
            pass
        except Exception:
            log.exception("conn %d: writer crashed", self.cid)
        finally:
            self.close()

    # ------------------------------------------------------------- input side
    def _read_loop(self):
        cfg = self.cfg
        try:
            while not self._closed.is_set() and not self._stop_reading:
                idle = cfg.idle_timeout if self.user else cfg.login_timeout
                try:
                    msg = P.recv_message(self.sock, idle, cfg.msg_timeout,
                                         P.MAX_CLIENT_MESSAGE, self._closed.is_set)
                except P.ProtocolError as err:
                    if not self._report_error(err, None):
                        break
                    continue
                if not self._process(msg):
                    break
        except P.IdleTimeout:
            self.server.bump("idle_dropped")
            self._error_and_close("idle_timeout", "no message received within the idle limit")
        except P.MessageTimeout:
            self.server.bump("message_timeout_dropped")
            self._error_and_close("message_timeout", "message was not completed in time")
        except P.ConnectionClosed:
            pass
        except Exception:
            log.exception("conn %d: unexpected error, dropping client", self.cid)
            self.server.bump("internal_errors")
            self._error_and_close("internal_error", "internal server error")
        finally:
            self._cleanup()

    def _error_and_close(self, code, message):
        self._send(P.ERROR, None, code=code, message=message)
        self.close_graceful()

    def _cleanup(self):
        """Runs once when the reader thread ends: remove this client from shared state."""
        for item_id in list(self.watching):
            self.server.house.unwatch(self, item_id)
        self.watching.clear()
        if self.user is not None:
            self.server.unregister_user(self.user, self)
        self.server.remove_connection(self)
        if not self._flush_then_close:
            self.close()

    def _report_error(self, err, req):
        """Send ERROR; return False if the connection must now be closed."""
        if err.strike:
            self.strikes += 1
            self.server.bump("protocol_errors")
        self._send(P.ERROR, req, code=err.code, message=err.message)
        if err.fatal or self.strikes >= self.cfg.max_strikes:
            if not err.fatal:
                self._send(P.ERROR, None, code="too_many_errors",
                           message="too many protocol violations, closing")
            self.server.bump("strike_dropped")
            self.close_graceful()
            return False
        return True

    def _process(self, msg):
        req = msg.get("req")
        if isinstance(req, bool) or not (isinstance(req, int) or (isinstance(req, str) and len(req) <= 64)):
            req = None
        try:
            self._handle(msg, req)
        except P.ProtocolError as err:
            return self._report_error(err, req)
        return not self._stop_reading

    # ------------------------------------------------------------ request handlers
    def _handle(self, msg, req):
        mtype = msg.get("type")
        if not isinstance(mtype, str):
            raise P.ProtocolError("bad_request", "missing or non-string 'type'")
        if mtype not in P.CLIENT_TYPES:
            raise P.ProtocolError("unknown_type", "unknown message type %r" % mtype[:32])
        if mtype == P.PING:
            self._send(P.PONG, req)
        elif mtype == P.LOGIN:
            self._on_login(msg, req)
        elif mtype == P.QUIT:
            self._send(P.BYE, req)
            self.close_graceful()
        elif self.user is None:
            raise P.ProtocolError("not_logged_in", "send LOGIN first", strike=False)
        elif mtype == P.LIST_ITEMS:
            self._send(P.ITEMS, req, items=self.server.house.list_items())
        elif mtype == P.WATCH:
            self._on_watch(msg, req)
        elif mtype == P.UNWATCH:
            item_id = P.get_int(msg, "item_id", 1, P.MAX_ITEM_ID)
            self.server.house.unwatch(self, item_id)
            self.watching.discard(item_id)
            self._send(P.UNWATCH_OK, req, item_id=item_id)
        elif mtype == P.BID:
            self._on_bid(msg, req)

    def _on_login(self, msg, req):
        user = msg.get("user")
        if not isinstance(user, str) or not P.USERNAME_RE.fullmatch(user):
            raise P.ProtocolError("bad_username", "'user' must match [A-Za-z0-9_-]{1,32}")
        if self.user is not None:
            raise P.ProtocolError("already_logged_in", "this connection is already logged in", strike=False)
        if not self.server.register_user(user, self):
            raise P.ProtocolError("user_in_use", "that user name is already logged in", strike=False)
        self.user = user
        self._send(P.LOGIN_OK, req, user=user, idle_timeout=self.cfg.idle_timeout,
                   max_message_size=P.MAX_CLIENT_MESSAGE)

    def _on_watch(self, msg, req):
        item_id = P.get_int(msg, "item_id", 1, P.MAX_ITEM_ID)
        try:
            snap = self.server.house.watch(self, item_id)
        except KeyError:
            raise P.ProtocolError("unknown_item", "no such item", strike=False) from None
        if snap["status"] == OPEN:
            self.watching.add(item_id)
        self._send(P.WATCH_OK, req, **snap)

    def _on_bid(self, msg, req):
        item_id = P.get_int(msg, "item_id", 1, P.MAX_ITEM_ID)
        amount = P.get_int(msg, "amount", 1, P.MAX_AMOUNT)
        try:
            res = self.server.house.place_bid(self.user, item_id, amount)
        except KeyError:
            raise P.ProtocolError("unknown_item", "no such item", strike=False) from None
        if res.accepted:
            self._send(P.BID_ACCEPTED, req, item_id=item_id, amount=amount, seq=res.seq)
        else:
            self._send(P.BID_REJECTED, req, item_id=item_id, amount=amount, reason=res.reason,
                       current_bid=res.current_bid, min_next_bid=res.min_next_bid)


class AuctionServer:
    def __init__(self, cfg, specs, clock=time.monotonic):
        self.cfg = cfg
        self.audit = AuditLog(cfg.audit_path, keep=cfg.keep_audit)
        self.house = AuctionHouse(specs, lock_mode=cfg.lock_mode, crit_delay=cfg.crit_delay,
                                  clock=clock, audit=self.audit)
        self.port = None
        # In "global" mode the user registry shares the one global lock as well.
        self._users_lock = self.house.global_lock if cfg.lock_mode == "global" else threading.Lock()
        self._users = {}
        self._conns = {}
        self._conn_lock = threading.Lock()
        self._cid = itertools.count(1)
        self._stats = collections.Counter()
        self._stats_lock = threading.Lock()
        self._stop = threading.Event()
        self._stopped = False
        self._listener = None
        self._threads = []

    # ---------------------------------------------------------------- stats
    def bump(self, name, n=1):
        with self._stats_lock:
            self._stats[name] += n

    def stats(self):
        with self._stats_lock:
            out = dict(self._stats)
        with self._conn_lock:
            out["connections_active"] = len(self._conns)
        return out

    # ---------------------------------------------------------- registries
    def register_user(self, user, conn):
        with self._users_lock:
            if user in self._users:
                return False
            self._users[user] = conn
            return True

    def unregister_user(self, user, conn):
        with self._users_lock:
            if self._users.get(user) is conn:
                del self._users[user]

    def remove_connection(self, conn):
        with self._conn_lock:
            self._conns.pop(conn.cid, None)

    # ------------------------------------------------------------ lifecycle
    def start(self):
        cfg = self.cfg
        self.house.start()
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((cfg.host, cfg.port))
        listener.listen(512)
        listener.settimeout(0.2)          # so the accept loop can notice stop()
        self._listener = listener
        self.port = listener.getsockname()[1]
        for target, name in ((self._accept_loop, "accept"), (self._closer_loop, "closer")):
            t = threading.Thread(target=target, name=name, daemon=True)
            t.start()
            self._threads.append(t)
        log.info("listening on %s:%d (lock_mode=%s, crit_delay=%.4fs)",
                 cfg.host, self.port, cfg.lock_mode, cfg.crit_delay)
        return self.port

    def stop(self):
        if self._stopped:
            return
        self._stopped = True
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        for t in self._threads:
            t.join(timeout=2)
        with self._conn_lock:
            conns = list(self._conns.values())
        for conn in conns:
            conn.close()
        deadline = time.monotonic() + 3
        for conn in conns:                     # let reader threads finish their cleanup
            conn._reader.join(timeout=max(0.0, deadline - time.monotonic()))
        if self.audit.enabled:
            self.audit.record({"event": "summary", "stats": self.stats(),
                               "final_state": self.house.final_state()})
        self.audit.close()
        log.info("stopped; stats=%s", self.stats())

    # -------------------------------------------------------------- threads
    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                sock, addr = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                sock.setblocking(False)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                if self.cfg.sndbuf:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, self.cfg.sndbuf)
            except OSError:
                sock.close()
                continue
            with self._conn_lock:
                full = len(self._conns) >= self.cfg.max_connections
                if not full:
                    cid = next(self._cid)
                    conn = Connection(self, sock, addr, cid)
                    self._conns[cid] = conn
            if full:
                self.bump("refused_busy")
                try:
                    sock.send(P.encode({"type": P.ERROR, "code": "server_busy",
                                        "message": "too many connections"}))
                except OSError:
                    pass
                sock.close()
                continue
            self.bump("connections_accepted")
            conn.start()

    def _closer_loop(self):
        while not self._stop.is_set():
            try:
                nxt = self.house.close_due()
            except Exception:
                log.exception("closer thread error")
                nxt = None
            wait = 0.25 if nxt is None else max(0.0005, min(nxt, 0.25))
            self._stop.wait(wait)


# ---------------------------------------------------------------------- CLI
def _build_parser():
    p = argparse.ArgumentParser(prog="python -m auction.server",
                                description="Live auction server (thread per connection).")
    p.add_argument("--host", default="127.0.0.1", help="bind address (0.0.0.0 for LAN)")
    p.add_argument("--port", type=int, default=8888, help="TCP port (0 = pick a free one)")
    p.add_argument("--port-file", help="write the real port number to this file once listening")
    p.add_argument("--lock-mode", choices=("item", "global"), default="item")
    p.add_argument("--crit-delay-ms", type=float, default=0.0,
                   help="SIMULATED durable-write time per accepted bid, inside the lock (benchmark only)")
    g = p.add_mutually_exclusive_group()
    g.add_argument("--items-file", help="JSON file with items (default: items.json next to the project)")
    g.add_argument("--demo-items", type=int, metavar="N", help="create N generic items instead")
    p.add_argument("--duration", type=float, default=300.0, help="seconds, used with --demo-items")
    p.add_argument("--login-timeout", type=float, default=ServerConfig.login_timeout)
    p.add_argument("--idle-timeout", type=float, default=ServerConfig.idle_timeout)
    p.add_argument("--msg-timeout", type=float, default=ServerConfig.msg_timeout)
    p.add_argument("--send-timeout", type=float, default=ServerConfig.send_timeout)
    p.add_argument("--queue-max", type=int, default=ServerConfig.out_queue_max)
    p.add_argument("--max-strikes", type=int, default=ServerConfig.max_strikes)
    p.add_argument("--max-connections", type=int, default=ServerConfig.max_connections)
    p.add_argument("--audit-log", help="write the decision log (JSON lines) to this file")
    p.add_argument("--stdin-control", action="store_true",
                   help="shut down cleanly when 'quit' (or EOF) arrives on stdin (used by benchmark.py)")
    p.add_argument("-v", "--verbose", action="store_true")
    return p


def main(argv=None):
    args = _build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    if args.demo_items:
        specs = demo_items(args.demo_items, args.duration)
    else:
        path = args.items_file or os.path.join(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))), "items.json")
        specs = load_items(path)
    cfg = ServerConfig(host=args.host, port=args.port, lock_mode=args.lock_mode,
                       crit_delay=args.crit_delay_ms / 1000.0,
                       login_timeout=args.login_timeout, idle_timeout=args.idle_timeout,
                       msg_timeout=args.msg_timeout, send_timeout=args.send_timeout,
                       out_queue_max=args.queue_max, max_strikes=args.max_strikes,
                       max_connections=args.max_connections, audit_path=args.audit_log)
    server = AuctionServer(cfg, specs)
    port = server.start()
    if args.port_file:
        tmp = args.port_file + ".tmp"
        with open(tmp, "w") as fh:
            fh.write(str(port))
        os.replace(tmp, args.port_file)        # atomic: readers never see a half-written file
    print("LISTENING %s:%d  items=%d  lock_mode=%s" % (cfg.host, port, len(specs), cfg.lock_mode),
          flush=True)

    shutdown = threading.Event()
    for sig in (signal.SIGINT, getattr(signal, "SIGTERM", None)):
        if sig is not None:
            signal.signal(sig, lambda *_: shutdown.set())
    if args.stdin_control:
        def watch_stdin():
            for line in sys.stdin:
                if line.strip().lower() in ("quit", "exit", "stop"):
                    break
            shutdown.set()
        threading.Thread(target=watch_stdin, daemon=True).start()
    try:
        while not shutdown.wait(0.5):
            pass
    finally:
        server.stop()
        print("STOPPED stats=%s" % server.stats(), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
