"""Shared helpers for the test-suite (imported first by every test module)."""
import logging
import os
import socket
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for p in (ROOT, os.path.join(ROOT, "tools")):
    if p not in sys.path:
        sys.path.insert(0, p)

logging.getLogger("auction").setLevel(logging.ERROR)   # keep test output clean
from auction import protocol as P                      # noqa: E402
from auction.core import demo_items                    # noqa: E402
from auction.server import AuctionServer, ServerConfig  # noqa: E402


def start_server(items=None, **cfg):
    """Start an in-process server on a free port with an in-memory audit log."""
    cfg.setdefault("keep_audit", True)
    server = AuctionServer(ServerConfig(port=0, **cfg), items or demo_items(3, 600))
    server.start()
    return server


def raw_connect(port, rcvbuf=None):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if rcvbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    s.connect(("127.0.0.1", port))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.setblocking(False)
    return s


def send_msg(sock, obj):
    P.send_all(sock, P.encode(obj), 5)


def send_bytes(sock, data):
    P.send_all(sock, data, 5)


def read_msg(sock, timeout=3.0):
    return P.recv_message(sock, timeout, 5.0, P.MAX_SERVER_MESSAGE)


def expect_closed(sock, timeout=3.0):
    """True if the server closes the connection within `timeout` (ignoring queued data)."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            read_msg(sock, max(0.05, end - time.monotonic()))
        except P.ConnectionClosed:
            return True
        except P.IdleTimeout:
            return False
        except P.ProtocolError:
            continue
    return False


def wait_until(pred, timeout=3.0, step=0.01):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(step)
    return pred()


def login(sock, name):
    send_msg(sock, {"type": "LOGIN", "user": name})
    reply = read_msg(sock)
    assert reply["type"] == "LOGIN_OK", reply
    return reply
