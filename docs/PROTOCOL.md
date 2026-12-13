# Auction protocol (version 1)

## Framing

Every message, in both directions, is

```
+---------------------+-------------------------------------+
| 4 bytes, big-endian | N bytes: one UTF-8 JSON *object*    |
| unsigned N          |                                     |
+---------------------+-------------------------------------+
```

* Client → server: `1 <= N <= 4096`. Anything larger is answered with `ERROR too_large` and the connection is closed (the stream cannot be resynchronised).
* Server → client: `N <= 1 048 576` (item lists can be long).
* Every object has a string field `type`. A client may add `req` (integer, or string up to 64 chars). The server copies it into the **direct reply** to that request. Notifications pushed by the server never carry `req`.
* Amounts and item ids are **integers** (no floats, no booleans, no numeric strings). `1 <= amount <= 10^12`, `1 <= item_id <= 2^31-1`.
* User names match `[A-Za-z0-9_-]{1,32}`.

## Messages

### Client → server

| type | fields | reply on success | notes |
|---|---|---|---|
| `LOGIN` | `user` | `LOGIN_OK {user, idle_timeout, max_message_size}` | Must be the first real request. Names are unique among connected users. |
| `LIST_ITEMS` | – | `ITEMS {items:[snapshot,…]}` | Snapshot = `item_id, name, start_price, min_increment, current_bid, high_bidder, bid_count, min_next_bid, status, seconds_left` (+ `winner` when closed). |
| `WATCH` | `item_id` | `WATCH_OK {snapshot}` | Subscribes to `BID_UPDATE` and `AUCTION_CLOSED` for that item. Watching a closed item just returns its final snapshot. Idempotent. |
| `UNWATCH` | `item_id` | `UNWATCH_OK {item_id}` | |
| `BID` | `item_id`, `amount` | `BID_ACCEPTED {item_id, amount, seq}` or `BID_REJECTED {item_id, amount, reason, current_bid, min_next_bid}` | See bid rules below. |
| `PING` | – | `PONG` | Heartbeat; allowed before login. |
| `QUIT` | – | `BYE`, then the server closes | |

### Server → client (asynchronous notifications, no `req`)

| type | fields | sent to | when |
|---|---|---|---|
| `BID_UPDATE` | `item_id, amount, bidder, seq` | every watcher of the item (including the bidder, if watching) | a bid was accepted; delivered in acceptance order |
| `AUCTION_CLOSED` | `item_id, winner, amount, bid_count` | every watcher of the item | the deadline passed; sent **exactly once**; `winner` and `amount` are `null` if there were no bids |
| `ERROR` | `code, message` | the offending client | idle / half-sent-message timeout, too many errors, `server_busy`, `internal_error` (connection then closes) |

## Bid rules (all decided atomically, in this order)

1. `auction_closed` – the item is closed, or the server clock (read *inside* the item's critical section) is at or after the deadline.
2. `already_highest` – the bidder already holds the highest bid.
3. `too_low` – `amount < min_next_bid`, where `min_next_bid = start_price` for the first bid and `current_bid + min_increment` afterwards. An **equal** bid is therefore always refused: the bid that obtained the item lock first is "first" and wins ties.
4. otherwise accepted: `seq` is the item's accepted-bid number (1, 2, 3, …).

## Error replies (`ERROR {code, message}`, with `req` when the request had one)

| code | meaning | strike¹ | closes connection |
|---|---|:-:|:-:|
| `bad_json` | body is not valid UTF-8 JSON | yes | after 5 strikes |
| `bad_request` | not a JSON object, empty frame, missing/non-string `type` | yes | after 5 strikes |
| `unknown_type` | `type` is not one of the client message types | yes | after 5 strikes |
| `bad_field` | missing field, wrong type (float, string, bool …) or out of range | yes | after 5 strikes |
| `bad_username` | user name fails `[A-Za-z0-9_-]{1,32}` | yes | after 5 strikes |
| `not_logged_in` | request other than `LOGIN`/`PING`/`QUIT` before login | no | no |
| `already_logged_in` | second `LOGIN` on one connection | no | no |
| `user_in_use` | another live connection already uses the name | no | no |
| `unknown_item` | no such `item_id` | no | no |
| `too_large` | length field above 4096 | – | **yes** (immediately) |
| `too_many_errors` | 5th strike | – | **yes** |
| `idle_timeout` | nothing received within `login_timeout` (10 s, before login) / `idle_timeout` (30 s, after login) | – | **yes** |
| `message_timeout` | a message was started but not finished within 5 s | – | **yes** |
| `server_busy` | `max_connections` reached | – | **yes** |
| `internal_error` | unexpected server fault in this connection's thread | – | **yes** |

¹ A "strike" counts a protocol violation. Business refusals (`BID_REJECTED`, `unknown_item`, …) are not violations.

## Keep-alive

Send `PING` at least every `idle_timeout / 3` seconds (the value is in `LOGIN_OK`). A client that goes silent is dropped. A client that stops *reading* is dropped too: the server keeps at most 256 unsent messages per client and gives a client at most 5 s to accept queued data.

## Example

```
-> {"type":"LOGIN","user":"alice","req":1}
<- {"type":"LOGIN_OK","user":"alice","idle_timeout":30.0,"max_message_size":4096,"req":1}
-> {"type":"WATCH","item_id":1,"req":2}
<- {"type":"WATCH_OK","item_id":1,"name":"Vintage film camera", ... ,"status":"open","seconds_left":118.4,"req":2}
-> {"type":"BID","item_id":1,"amount":100,"req":3}
<- {"type":"BID_UPDATE","item_id":1,"amount":100,"bidder":"alice","seq":1}
<- {"type":"BID_ACCEPTED","item_id":1,"amount":100,"seq":1,"req":3}
```
