"""Tests for `mnemosyne sync --push-on-write` write detection."""
from __future__ import annotations

import subprocess
import sys
import time

import pytest

from mnemosyne.cli import _wait_for_db_write, cmd_sync
from mnemosyne.core.memory import Mnemosyne
from mnemosyne.core.sync import SyncEngine


def test_detects_write_from_another_process(tmp_path):
    # The MCP server that writes memories runs in a different process than `mnemosyne sync`.
    db_path = tmp_path / "shared.db"
    watcher = SyncEngine(Mnemosyne(db_path=db_path), device_id="sync", allow_unscoped_sync=True)
    writer = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time; time.sleep(0.5); from mnemosyne.core.memory import Mnemosyne; "
            "Mnemosyne(db_path=sys.argv[1]).remember('written elsewhere', source='test')",
            str(db_path),
        ]
    )
    started = time.monotonic()
    try:
        assert _wait_for_db_write(watcher.conn, 30) is True
    finally:
        assert writer.wait(timeout=60) == 0
    assert time.monotonic() - started < 30


def test_own_writes_do_not_trigger(tmp_path):
    engine = SyncEngine(
        Mnemosyne(db_path=tmp_path / "shared.db"), device_id="sync", allow_unscoped_sync=True
    )
    engine._meta_set("own_write", "1")
    assert _wait_for_db_write(engine.conn, 0.6) is False


def test_push_on_write_requires_interval(tmp_path):
    with pytest.raises(SystemExit, match="requires --interval"):
        cmd_sync(
            [
                "--remote", "https://relay.example",
                "--db-path", str(tmp_path / "shared.db"),
                "--initialize-surface",
                "--push-on-write",
            ]
        )
