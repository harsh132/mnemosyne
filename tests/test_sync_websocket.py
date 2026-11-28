"""Tests for the WebSocket sync transport (docs/sync-websocket.md)."""
from __future__ import annotations

import json
import sqlite3
import threading
import time

import pytest

pytest.importorskip("websockets")

from websockets.exceptions import InvalidStatus  # noqa: E402
from websockets.sync.client import connect  # noqa: E402

from mnemosyne.cli import _apply_ws_delivery, _sync_over_websocket, _use_websocket_transport  # noqa: E402
from mnemosyne.core.memory import Mnemosyne  # noqa: E402
from mnemosyne.core.sync import SyncEncryption, SyncEngine, WebSocketSyncTransport  # noqa: E402
from mnemosyne.core.sync_server import run_sync_server  # noqa: E402

API_KEY = "test-api-key"


@pytest.fixture
def relay(tmp_path):
    server = run_sync_server(
        host="127.0.0.1",
        port=0,
        beam_instance=Mnemosyne(db_path=tmp_path / "relay.db"),
        device_id="relay",
        api_key=API_KEY,
        daemon=True,
        initialize_surface=True,
    )
    yield server, f"http://127.0.0.1:{server.server_address[1]}"
    server.ws_hub.close_all()
    server.shutdown()
    server.server_close()


@pytest.fixture
def encryption():
    return SyncEncryption.from_config(SyncEncryption.generate_key())


def _device(tmp_path, name, encryption):
    memory = Mnemosyne(db_path=tmp_path / f"{name}.db")
    engine = SyncEngine(
        memory, device_id=name, encryption=encryption, surface_only=True, initialize_surface=True
    )
    return memory, engine


def _connect(engine, url):
    transport = WebSocketSyncTransport(url, API_KEY)
    transport.hello(engine.device_id, engine.pull_cursor(url))
    return transport


def _wait_delivery(transport, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        delivery = transport.next_delivery(0.1)
        if delivery is not None:
            return delivery
    return None


def test_ws_push_is_delivered_to_listening_client(tmp_path, relay, encryption):
    _, url = relay
    memory_a, engine_a = _device(tmp_path, "a", encryption)
    memory_b, engine_b = _device(tmp_path, "b", encryption)
    ws_a, ws_b = _connect(engine_a, url), _connect(engine_b, url)
    try:
        memory_id = memory_a.remember("pushed over ws", source="test", scope="global")
        started = time.monotonic()
        pushed = engine_a.sync_with(url, mode="push", api_key=API_KEY, request=ws_a.request)
        assert not pushed["errors"] and pushed["push"]["accepted"] == 1

        delivery = _wait_delivery(ws_b)  # B only listens; it never polls
        assert delivery is not None and time.monotonic() - started < 2
        assert delivery["since"] is None and len(delivery["body"]["events"]) == 1
        applied = engine_b.apply_delivery(url, delivery)
        assert applied["applied"] and not applied["needs_pull"]
        assert memory_b.get(memory_id)["content"] == "pushed over ws"
        assert engine_b.pull_cursor(url) == delivery["body"]["next_cursor"]
        assert ws_a.next_delivery(0.3) is None  # the pusher gets no delivery
    finally:
        ws_a.close()
        ws_b.close()


def test_http_push_is_delivered_to_ws_client(tmp_path, relay, encryption):
    _, url = relay
    memory_a, engine_a = _device(tmp_path, "a", encryption)
    memory_b, engine_b = _device(tmp_path, "b", encryption)
    ws_b = _connect(engine_b, url)
    try:
        memory_id = memory_a.remember("pushed over http", source="test", scope="global")
        assert not engine_a.sync_with(url, mode="push", api_key=API_KEY)["errors"]
        delivery = _wait_delivery(ws_b)
        assert delivery is not None
        assert engine_b.apply_delivery(url, delivery)["applied"]
        assert memory_b.get(memory_id)["content"] == "pushed over http"
    finally:
        ws_b.close()


def test_ws_push_is_pulled_by_http_client(tmp_path, relay, encryption):
    _, url = relay
    memory_a, engine_a = _device(tmp_path, "a", encryption)
    memory_b, engine_b = _device(tmp_path, "b", encryption)
    ws_a = _connect(engine_a, url)
    try:
        memory_id = memory_a.remember("ws to http", source="test", scope="global")
        assert not engine_a.sync_with(url, mode="push", api_key=API_KEY, request=ws_a.request)[
            "errors"
        ]
    finally:
        ws_a.close()
    pulled = engine_b.sync_with(url, mode="pull", api_key=API_KEY)
    assert not pulled["errors"] and pulled["pull"]["accepted"] == 1
    assert memory_b.get(memory_id)["content"] == "ws to http"


def test_wrong_key_and_bad_mac_are_rejected(relay):
    server, url = relay
    ws_url = url.replace("http", "ws", 1) + "/sync/ws"
    with pytest.raises(InvalidStatus) as rejected:
        connect(ws_url, additional_headers={"Authorization": "Bearer wrong"})
    assert rejected.value.response.status_code == 401
    with pytest.raises(InvalidStatus):
        connect(ws_url)

    with connect(ws_url, additional_headers={"Authorization": f"Bearer {API_KEY}"}) as ws:
        ws.send(json.dumps({"v": 1, "id": 1, "op": "status", "body": "{}", "mac": "0" * 64}))
        reply = json.loads(ws.recv(timeout=5))
        assert reply == {
            "v": 1, "id": 1, "ok": False, "status": 401,
            "error": "Invalid or missing request body MAC",
        }
    status = WebSocketSyncTransport(url, API_KEY)
    try:
        assert status.request("/sync/status", {})["transports"] == ["http", "ws"]
    finally:
        status.close()


def test_delivery_with_other_cursor_is_not_applied(tmp_path, relay, encryption):
    _, url = relay
    memory_a, engine_a = _device(tmp_path, "a", encryption)
    memory_b, engine_b = _device(tmp_path, "b", encryption)
    first = memory_a.remember("first", source="test", scope="global")
    assert not engine_a.sync_with(url, mode="push", api_key=API_KEY)["errors"]
    ws_b = _connect(engine_b, url)
    try:
        second = memory_a.remember("second", source="test", scope="global")
        assert not engine_a.sync_with(url, mode="push", api_key=API_KEY)["errors"]
        delivery = _wait_delivery(ws_b)
        assert delivery is not None
        # B's stored cursor is None, so a page starting elsewhere leaves a gap.
        gap = dict(delivery, since="not-the-stored-cursor")
        skipped = engine_b.apply_delivery(url, gap)
        assert not skipped["applied"] and skipped["needs_pull"]
        assert memory_b.get(second) is None

        result = _apply_ws_delivery(engine_b, url, ws_b, gap, API_KEY)
        assert not result["errors"] and result["pull"]["accepted"] == 2
        assert memory_b.get(first)["content"] == "first"
        assert memory_b.get(second)["content"] == "second"
    finally:
        ws_b.close()


def test_auto_uses_http_without_ws_listing(tmp_path, relay, encryption, monkeypatch):
    _, url = relay
    _, engine = _device(tmp_path, "a", encryption)
    assert _use_websocket_transport("auto", engine, url, API_KEY) is True
    monkeypatch.setattr("mnemosyne.core.sync_server._websockets_available", lambda: False)
    assert _use_websocket_transport("auto", engine, url, API_KEY) is False
    assert _use_websocket_transport("http", engine, url, API_KEY) is False
    assert _use_websocket_transport("ws", engine, url, API_KEY) is True


def _contents(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return sorted(row[0] for row in conn.execute("SELECT content FROM working_memory"))
    finally:
        conn.close()


def _wait_for(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.1)
    return False


def test_loop_reconnects_without_loss_or_duplicates(tmp_path, relay, encryption):
    server, url = relay
    memory_a, engine_a = _device(tmp_path, "a", encryption)
    _, engine_b = _device(tmp_path, "b", encryption)
    stop = threading.Event()
    loop = threading.Thread(
        target=_sync_over_websocket,
        args=(engine_b, url, "bidirectional", API_KEY, 60.0, False, stop),
        daemon=True,
    )
    loop.start()
    try:
        assert _wait_for(lambda: server.ws_hub.clients)
        memory_a.remember("before drop", source="test", scope="global")
        assert not engine_a.sync_with(url, mode="push", api_key=API_KEY)["errors"]
        assert _wait_for(lambda: _contents(tmp_path / "b.db") == ["before drop"], 5)

        server.ws_hub.close_all()  # the relay drops the socket
        memory_a.remember("after drop", source="test", scope="global")
        assert not engine_a.sync_with(url, mode="push", api_key=API_KEY)["errors"]
        assert _wait_for(
            lambda: _contents(tmp_path / "b.db") == ["after drop", "before drop"]
        )
        assert _wait_for(lambda: server.ws_hub.clients)  # reconnected
        time.sleep(1.0)
        assert _contents(tmp_path / "b.db") == ["after drop", "before drop"]
    finally:
        stop.set()
        loop.join(timeout=10)
    assert not loop.is_alive()
