"""Tests for moving a shared-surface DB from its pinned push relay to a new relay."""
from __future__ import annotations

import json

import pytest

from mnemosyne.core.memory import Mnemosyne
from mnemosyne.core.sync import SyncEncryption, SyncEngine
from mnemosyne.core.sync_server import run_sync_server

API_KEY = "test-api-key"


def _relay(tmp_path, name):
    server = run_sync_server(
        host="127.0.0.1",
        port=0,
        beam_instance=Mnemosyne(db_path=tmp_path / f"{name}.db"),
        device_id=name,
        api_key=API_KEY,
        daemon=True,
        initialize_surface=True,
    )
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def _engine(memory, device_id, encryption, **kwargs):
    return SyncEngine(
        memory,
        device_id=device_id,
        encryption=encryption,
        surface_only=True,
        **kwargs,
    )


def test_repoint_moves_history_to_new_relay(tmp_path):
    encryption = SyncEncryption.from_config(SyncEncryption.generate_key())
    server_a, relay_a = _relay(tmp_path, "relay-a")
    server_b, relay_b = _relay(tmp_path, "relay-b")
    device_memory = Mnemosyne(db_path=tmp_path / "device.db")
    reader_memory = Mnemosyne(db_path=tmp_path / "reader.db")
    try:
        device = _engine(device_memory, "device", encryption, initialize_surface=True)
        memory_id = device_memory.remember("moves to relay b", source="test", scope="global")
        assert not device.sync_with(relay_a, mode="push", api_key=API_KEY)["errors"]

        blocked = device.sync_with(relay_b, mode="push", api_key=API_KEY)
        assert blocked["errors"] == ["this sync database is pinned to a different push relay"]

        preview = device.repoint_push_remote(relay_b)
        assert preview["status"] == "preview"
        assert preview["old_remote"] == relay_a
        assert preview["acknowledgements_removed"] == 1
        assert device._meta_get("configured_push_remote") == relay_a

        applied = device.repoint_push_remote(relay_b, apply=True)
        assert applied["status"] == "repointed"
        assert device._meta_get("configured_push_remote") == relay_b
        assert device._meta_get(f"last_pull_cursor_{relay_a}") is None
        assert device._meta_get(f"last_sync_at_{relay_a}") is None
        assert device.conn.execute("SELECT COUNT(*) FROM sync_outbox_ack").fetchone()[0] == 0

        pushed = device.sync_with(relay_b, mode="push", api_key=API_KEY)
        assert not pushed["errors"]
        assert pushed["push"]["accepted"] == 1

        reader = _engine(reader_memory, "reader", encryption, initialize_surface=True)
        assert not reader.sync_with(relay_b, mode="pull", api_key=API_KEY)["errors"]
        assert reader_memory.get(memory_id)["content"] == "moves to relay b"
    finally:
        for server in (server_a, server_b):
            server.shutdown()
            server.server_close()


def test_repoint_to_same_relay_is_unchanged(memory_engine):
    memory_engine._meta_set("configured_push_remote", "https://relay-a.example")
    result = memory_engine.repoint_push_remote("https://relay-a.example/", apply=True)
    assert result["status"] == "unchanged"
    assert memory_engine._meta_get("configured_push_remote") == "https://relay-a.example"


def test_repoint_unpinned_db_pins_new_relay(memory_engine):
    result = memory_engine.repoint_push_remote("https://relay-b.example", apply=True)
    assert result["old_remote"] is None
    assert result["status"] == "repointed"
    assert memory_engine._meta_get("configured_push_remote") == "https://relay-b.example"


def test_repoint_refuses_acknowledgements_from_two_relays(memory_engine):
    memory_engine._meta_set("configured_push_remote", "https://relay-a.example")
    with memory_engine.conn:
        memory_engine.conn.executemany(
            "INSERT INTO sync_outbox_ack (remote_url, event_id, acked_at) VALUES (?, ?, 'now')",
            [("https://relay-a.example", "e1"), ("https://relay-c.example", "e2")],
        )
    with pytest.raises(ValueError, match="more than one relay"):
        memory_engine.repoint_push_remote("https://relay-b.example", apply=True)
    assert memory_engine._meta_get("configured_push_remote") == "https://relay-a.example"


def test_repoint_rejects_plain_http_remote(memory_engine):
    with pytest.raises(ValueError, match="HTTPS"):
        memory_engine.repoint_push_remote("http://relay.example")


def test_cli_preview_then_apply_with_backup(tmp_path, capsys):
    from mnemosyne.cli import cmd_sync_init, cmd_sync_repoint

    db_path = str(tmp_path / "shared.db")
    cmd_sync_init(["--db-path", db_path])
    capsys.readouterr()

    cmd_sync_repoint(["--db-path", db_path, "--remote", "https://relay-b.example"])
    preview = json.loads(capsys.readouterr().out)
    assert preview["status"] == "preview"
    assert preview["required_flags"] == ["--yes"]

    cmd_sync_repoint(["--db-path", db_path, "--remote", "https://relay-b.example", "--yes"])
    applied = json.loads(capsys.readouterr().out)
    assert applied["status"] == "repointed"
    assert (tmp_path / applied["backup"]).exists()


@pytest.fixture
def memory_engine(tmp_path):
    return SyncEngine(
        Mnemosyne(db_path=tmp_path / "memory.db"),
        device_id="device-a",
        allow_unscoped_sync=True,
    )
