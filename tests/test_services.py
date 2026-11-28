"""Persistent services: --persistent / off bookkeeping and the restarting runner (OS calls faked)."""
import json

import pytest

from mnemosyne import services


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOSYNE_SERVICE_HOME", str(tmp_path))
    calls = []
    monkeypatch.setattr(services, "_register", lambda name: calls.append(("register", name)) or "fake")
    monkeypatch.setattr(services, "_unregister", lambda name: calls.append(("unregister", name)))
    return tmp_path, calls


def test_persistent_and_off(home, capsys):
    tmp_path, calls = home
    assert not services.handle_switch("browser", ["--port", "8082"])  # plain run: not handled
    assert services.handle_switch("browser", ["--db-path", "x.db", "--persistent", "--port", "8082"])
    spec = json.loads((tmp_path / "services" / "browser.json").read_text())
    assert spec["command"] == "browser" and spec["args"] == ["--db-path", "x.db", "--port", "8082"]
    assert calls == [("register", "browser")]

    services.handle_switch("browser", ["--port", "9000", "--persistent"])  # replaces the old one
    assert calls[1:] == [("unregister", "browser"), ("register", "browser")]
    assert json.loads((tmp_path / "services" / "browser.json").read_text())["args"] == ["--port", "9000"]

    services.list_services()
    assert "browser: not running" in capsys.readouterr().out

    assert services.handle_switch("browser", ["off"])
    assert not (tmp_path / "services" / "browser.json").exists()
    assert "is off" in capsys.readouterr().out
    services.handle_switch("browser", ["off"])
    assert "nothing to turn off" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        services.enable("rm-rf", [])


def test_runner_logs_and_restarts(home, monkeypatch):
    tmp_path, _ = home
    services.enable("sync", ["--remote", "x"])
    seen = []

    def handler(args):
        seen.append(args)
        if len(seen) == 1:
            raise SystemExit(3)
        if len(seen) == 2:
            raise RuntimeError("boom")
        raise KeyboardInterrupt

    monkeypatch.setattr(services.time, "sleep", lambda s: None)
    import sys
    monkeypatch.setattr(sys, "stdout", sys.stdout)
    monkeypatch.setattr(sys, "stderr", sys.stderr)
    services.run("sync", {"sync": handler})
    assert seen == [["--remote", "x"]] * 3
    log = (tmp_path / "logs" / "sync.log").read_text()
    assert "command exited (3)" in log and "RuntimeError: boom" in log and log.count("starting:") == 3
    assert (tmp_path / "services" / "sync.pid").exists()


def test_systemd_quote():
    assert services._systemd_quote("/usr/bin/python3") == "/usr/bin/python3"
    assert services._systemd_quote('a b"c') == '"a b\\"c"'
