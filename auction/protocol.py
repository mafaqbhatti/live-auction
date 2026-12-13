"""
auction.protocol - wire format and safe socket helpers
=======================================================

Framing (length-prefixed, as in Lab 4)::

    +--------------------+--------------------------------+
    | 4 bytes, "!I"      | N bytes: UTF-8 JSON *object*   |
    | N, big-endian      |                                |
    +--------------------+--------------------------------+

* Client -> server messages are limited to MAX_CLIENT_MESSAGE bytes.  A bigger
  length field cannot be skipped safely, so the server answers ERROR and closes.
* Server -> client messages may be bigger (item lists), limit MAX_SERVER_MESSAGE.
* Every message is a JSON object with a string field "type".  A client may add an
  integer/short-string field "req"; the server copies it into the direct reply,
  which lets a client tell replies apart from asynchronous notifications.

Socket helpers
--------------
All sockets used by this project are NON-BLOCKING and every wait is done with
select().  This is deliberate: a socket's timeout is shared state, so a reader
thread and a writer thread using different timeouts on the same socket would
overwrite each other's setting.  With non-blocking sockets each thread keeps
its own deadlines.  Reads are done in 0.5 s slices so a thread notices quickly
when another thread has closed the connection.
"""

import json
import re
import select
import socket
import struct
import time

HEADER = struct.Struct("!I")
MAX_CLIENT_MESSAGE = 4096
MAX_SERVER_MESSAGE = 1024 * 1024
_POLL = 0.5  # seconds; granularity for noticing "connection closed" flags

# --------------------------------------------------------------------------
# message types
# --------------------------------------------------------------------------
# client -> server
LOGIN = "LOGIN"
LIST_ITEMS = "LIST_ITEMS"
WATCH = "WATCH"
UNWATCH = "UNWATCH"
BID = "BID"
PING = "PING"
QUIT = "QUIT"
CLIENT_TYPES = frozenset({LOGIN, LIST_ITEMS, WATCH, UNWATCH, BID, PING, QUIT})

# server -> client
LOGIN_OK = "LOGIN_OK"
ITEMS = "ITEMS"
WATCH_OK = "WATCH_OK"
UNWATCH_OK = "UNWATCH_OK"
BID_ACCEPTED = "BID_ACCEPTED"
BID_REJECTED = "BID_REJECTED"
BID_UPDATE = "BID_UPDATE"          # asynchronous notification to watchers
AUCTION_CLOSED = "AUCTION_CLOSED"  # asynchronous notification to watchers
PONG = "PONG"
BYE = "BYE"
ERROR = "ERROR"

# limits for validated fields
MAX_ITEM_ID = 2 ** 31 - 1
MAX_AMOUNT = 10 ** 12
USERNAME_RE = re.compile(r"[A-Za-z0-9_-]{1,32}")


# --------------------------------------------------------------------------
# exceptions
# --------------------------------------------------------------------------
class ProtocolError(Exception):
    """The peer broke the protocol or sent an invalid request.

    code    -- short machine-readable string sent back in an ERROR message
    fatal   -- True if the stream cannot be trusted any more (connection is closed)
    strike  -- True if this counts towards the per-connection "strikes" limit
    """

    def __init__(self, code, message, *, fatal=False, strike=True):
        super().__init__(message)
        self.code = code
        self.message = message
        self.fatal = fatal
        self.strike = strike


class ConnectionClosed(Exception):
    """The peer closed the connection (or this side aborted the wait)."""


class IdleTimeout(Exception):
    """Nothing at all arrived within the idle limit."""


class MessageTimeout(Exception):
    """A message was started but not completed within the limit (slow-loris)."""


class SendTimeout(Exception):
    """The peer did not drain our data within the send limit (frozen client)."""


# --------------------------------------------------------------------------
# encoding
# --------------------------------------------------------------------------
def encode(obj):
    """dict -> framed bytes (4-byte length + compact ASCII JSON)."""
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return HEADER.pack(len(body)) + body


# --------------------------------------------------------------------------
# non-blocking socket I/O with deadlines
# --------------------------------------------------------------------------
def _wait(sock, want_write, timeout):
    try:
        if want_write:
            select.select([], [sock], [], timeout)
        else:
            select.select([sock], [], [], timeout)
    except (ValueError, OSError) as exc:  # socket was closed under us
        raise ConnectionClosed("socket closed") from exc


def _recv_exact(sock, n, deadline, should_abort):
    """Read exactly n bytes (partial reads are expected and handled).

    Raises socket.timeout when `deadline` (monotonic time) passes first.
    """
    buf = bytearray()
    while len(buf) < n:
        if should_abort is not None and should_abort():
            raise ConnectionClosed("aborted")
        if deadline is None:
            wait = _POLL
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise socket.timeout("timed out")
            wait = min(_POLL, remaining)
        try:
            chunk = sock.recv(n - len(buf))
        except (BlockingIOError, InterruptedError):
            _wait(sock, False, wait)
            continue
        except OSError as exc:
            raise ConnectionClosed(str(exc)) from exc
        if not chunk:
            raise ConnectionClosed("peer closed the connection")
        buf += chunk
    return bytes(buf)


def recv_message(sock, idle_timeout, msg_timeout, max_size=MAX_CLIENT_MESSAGE,
                 should_abort=None):
    """Read one framed JSON object.

    idle_timeout -- seconds to wait for the FIRST byte (None = forever)
    msg_timeout  -- seconds allowed to finish the message once it has started
    Raises IdleTimeout, MessageTimeout, ConnectionClosed, ProtocolError.
    """
    idle_deadline = None if idle_timeout is None else time.monotonic() + idle_timeout
    try:
        first = _recv_exact(sock, 1, idle_deadline, should_abort)
    except socket.timeout:
        raise IdleTimeout() from None

    deadline = time.monotonic() + msg_timeout
    try:
        rest = _recv_exact(sock, HEADER.size - 1, deadline, should_abort)
        (length,) = HEADER.unpack(first + rest)
        if length == 0:
            raise ProtocolError("bad_request", "empty message")
        if length > max_size:
            # We cannot skip an unknown amount of data safely -> fatal.
            raise ProtocolError(
                "too_large",
                "message of %d bytes exceeds the %d-byte limit" % (length, max_size),
                fatal=True)
        body = _recv_exact(sock, length, deadline, should_abort)
    except socket.timeout:
        raise MessageTimeout() from None

    # The whole frame has been consumed, so the stream is still in sync from here:
    # a bad body is a (non-fatal) strike, not a reason to drop the connection.
    try:
        obj = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise ProtocolError("bad_json", "message body is not valid UTF-8 JSON") from None
    if not isinstance(obj, dict):
        raise ProtocolError("bad_request", "message must be a JSON object")
    return obj


def send_all(sock, data, timeout=None, should_abort=None):
    """Send all of `data` on a non-blocking socket, waiting at most `timeout`."""
    view = memoryview(data)
    deadline = None if timeout is None else time.monotonic() + timeout
    while len(view):
        if should_abort is not None and should_abort():
            raise ConnectionClosed("aborted")
        if deadline is None:
            wait = _POLL
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SendTimeout()
            wait = min(_POLL, remaining)
        try:
            sent = sock.send(view)
        except (BlockingIOError, InterruptedError):
            _wait(sock, True, wait)
            continue
        except OSError as exc:
            raise ConnectionClosed(str(exc)) from exc
        view = view[sent:]


# --------------------------------------------------------------------------
# field validation helpers (used by the server for every request)
# --------------------------------------------------------------------------
def get_int(msg, key, lo, hi):
    """Return msg[key] if it is a real integer (not bool/float/str) in [lo, hi]."""
    value = msg.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError("bad_field", "'%s' must be an integer" % key)
    if not lo <= value <= hi:
        raise ProtocolError("bad_field", "'%s' must be between %d and %d" % (key, lo, hi))
    return value
