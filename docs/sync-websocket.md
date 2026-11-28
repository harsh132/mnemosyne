# Sync over WebSocket (draft, protocol version 1)

HTTP sync (`/sync/push`, `/sync/pull`, `/sync/status`) stays the default and is not changed.
The WebSocket transport carries the **same JSON bodies** over one long-lived connection, so:

- the events, the encrypted envelope, `event_hash`, deduplication, cursors and conflict rules are unchanged;
- a relay that supports both transports keeps one event log: HTTP clients and WebSocket clients sync with each other;
- the relay can send new events to connected clients at once, without a poll.

## Discovery

`GET /sync/status` may include `"transports": ["http", "ws"]`. A relay without this field supports only HTTP.

`mnemosyne sync --transport auto|http|ws` (default `auto`):

- `auto`: use `ws` when `/sync/status` lists it, otherwise HTTP. If the socket fails, fall back to HTTP polling and try the socket again later.
- `http`: today's behaviour.
- `ws`: WebSocket only; fail when the relay does not support it.

## Connection

`GET /sync/ws` with `Upgrade: websocket`, on the same base URL as HTTP sync (`https` becomes `wss`).
Authentication is the same Bearer API key as HTTP, in the upgrade request: `Authorization: Bearer <api key>`.
The relay rejects the upgrade with HTTP 401 when the key is missing or wrong (an `HTTP/1.1` status line, because WebSocket clients do not accept `HTTP/1.0`).

All messages are UTF-8 JSON text frames.

## Messages

### Client to relay

Every client message is a request with an `id` (an integer, unique for the connection) and gets exactly one response with the same `id`.

```json
{"v": 1, "id": 7, "op": "push", "body": "<JSON text>", "mac": "<hex>"}
```

- `op`: `hello`, `push`, `pull` or `status`.
- `body`: the request body **as a JSON string**, exactly as it would be sent over HTTP:
  - `push`: `{"events": [...], "device_id": "..."}` (same as `POST /sync/push`).
  - `pull`: `{"since": <cursor or null>, "device_id": "...", "limit": <n>}` (same as `POST /sync/pull`).
  - `status`: `{}`.
  - `hello`: `{"device_id": "...", "cursor": <the client's pull cursor for this relay, or null>}`.
- `mac`: HMAC-SHA256 (hex) of the `body` string with the API key, as `X-Mnemosyne-Body-MAC` over HTTP. The relay answers a message with a wrong MAC with `"ok": false, "status": 401` and does not run it.

### Relay to client

Response to a request:

```json
{"v": 1, "id": 7, "ok": true, "body": {...}}
{"v": 1, "id": 7, "ok": false, "status": 400, "error": "..."}
```

The `body` of a `push`, `pull` or `status` response is the same object that the HTTP endpoint returns. The `body` of a `hello` response is `{"protocol": 1}`.

After `hello`, the relay remembers the client's `device_id` and `cursor` for this connection.

Event delivery (not a response; no `id`):

```json
{"v": 1, "op": "events", "since": "<cursor>", "body": {"events": [...], "next_cursor": "...", "has_more": false}}
```

- The relay sends it to every other connected client after it accepts new events from any client (WebSocket or HTTP).
- It contains only events from other devices, as `/sync/pull` does.
- `since` is the cursor that the relay last gave this connection (from `hello`, from a `pull` response, or from the previous delivery).
- The client applies the page **only** when `since` equals its own stored cursor for this relay. Then it stores `next_cursor`.
  Otherwise (a gap, for example after a missed message) the client ignores the delivery and sends a normal `pull`.
  When `has_more` is true, the client also pulls the rest.

## Rules

- A push is acknowledged with `acknowledged_event_ids`, as over HTTP. Unacknowledged events stay in the outbox.
- Requests on one connection are answered in order.
- The relay may close idle or misbehaving connections. The client reconnects with backoff, sends `hello` with its stored cursor, then pushes its outbox and pulls until `has_more` is false.
- Maximum message size: 10 MiB, the same as the HTTP body limit. The limit applies to the whole message, so the escaped `body` string must be a little smaller than an HTTP body could be. Push and pull pages use the same `limit` as HTTP.
