"""Live Auction Server - CSC-334 Parallel and Distributed Computing, Project 2.

Modules
-------
protocol : wire format (length-prefixed JSON) and safe, timeout-aware socket helpers
core     : auction state, bid rules, lock strategies (global / per-item), closing logic
audit    : append-only decision log used by the serial reference verifier
server   : thread-per-connection TCP server (+ CLI:  python -m auction.server)
client   : small client library used by the interactive client, load generator and tests
"""
