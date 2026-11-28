"""Persistent background services: ``mnemosyne <command> ... --persistent`` / ``mnemosyne <command> off``.

A service is one CLI command (``sync`` or ``browser``) with fixed arguments. ``--persistent`` stores
the arguments, registers the service with the OS so that it starts at every login, and starts it now.
``off`` stops it and removes the registration. Your data is never touched.

The OS starts ``python -m mnemosyne.cli service-run <name>``. That runner runs the command in-process
(one process, so stopping it stops everything), writes all output to ``~/.mnemosyne/logs/<name>.log``,
and starts the command again with a backoff if it exits.

OS registration:
- Windows: a scheduled task "Mnemosyne <name>" with an at-logon trigger (no admin needed).
- Linux: a systemd user unit ``mnemosyne-<name>.service`` (``systemctl --user``).
- macOS: a launchd agent ``com.mnemosyne.<name>`` (not tested).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional

SERVICE_COMMANDS = ("sync", "browser")
_MAX_LOG_BYTES = 10 * 1024 * 1024


def _home() -> Path:
    return Path(os.environ.get("MNEMOSYNE_SERVICE_HOME") or Path.home() / ".mnemosyne")


def _spec_path(name: str) -> Path:
    return _home() / "services" / f"{name}.json"


def _pid_path(name: str) -> Path:
    return _home() / "services" / f"{name}.pid"


def log_path(name: str) -> Path:
    return _home() / "logs" / f"{name}.log"


def _python() -> str:
    """The interpreter of this install; on Windows the console-less pythonw.exe when it exists."""
    exe = Path(sys.executable)
    if os.name == "nt":
        windowless = exe.with_name("pythonw.exe")
        if windowless.exists():
            return str(windowless)
    return str(exe)


def _runner_argv(name: str) -> List[str]:
    return [_python(), "-m", "mnemosyne.cli", "service-run", name]


def _check_name(name: str) -> None:
    if name not in SERVICE_COMMANDS:
        raise SystemExit(f"Unknown service: {name} (known: {', '.join(SERVICE_COMMANDS)})")


# --- OS registration ---------------------------------------------------------------------

def _run(argv: List[str], env: Optional[Dict[str, str]] = None, check: bool = True) -> subprocess.CompletedProcess:
    result = subprocess.run(argv, capture_output=True, text=True, env={**os.environ, **(env or {})})
    if check and result.returncode:
        raise SystemExit(f"{argv[0]} failed: {(result.stderr or result.stdout).strip()[-500:]}")
    return result


_PS_REGISTER = r"""
$ErrorActionPreference = 'Stop'
$action = New-ScheduledTaskAction -Execute $env:MN_EXE -Argument $env:MN_ARGS
$trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
  -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName $env:MN_TASK -Action $action -Trigger $trigger -Settings $settings `
  -Description 'Mnemosyne background service (mnemosyne <command> off removes it)' -Force | Out-Null
Start-ScheduledTask -TaskName $env:MN_TASK
"""
_PS_REMOVE = r"""
$t = Get-ScheduledTask -TaskName $env:MN_TASK -ErrorAction SilentlyContinue
if ($t) { Stop-ScheduledTask -TaskName $env:MN_TASK; Unregister-ScheduledTask -TaskName $env:MN_TASK -Confirm:$false }
"""


def _powershell(script: str, env: Dict[str, str]) -> None:
    _run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script], env)


def _systemd_unit(name: str) -> Path:
    config = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    return config / "systemd" / "user" / f"mnemosyne-{name}.service"


def _launchd_plist(name: str) -> Path:
    return Path.home() / "Library" / "LaunchAgents" / f"com.mnemosyne.{name}.plist"


def _register(name: str) -> str:
    argv = _runner_argv(name)
    if os.name == "nt":
        task = f"Mnemosyne {name}"
        _powershell(_PS_REGISTER, {"MN_EXE": argv[0], "MN_ARGS": subprocess.list2cmdline(argv[1:]), "MN_TASK": task})
        return f'scheduled task "{task}"'
    if sys.platform == "darwin":  # ponytail: not tested on macOS
        import plistlib

        plist = _launchd_plist(name)
        plist.parent.mkdir(parents=True, exist_ok=True)
        plist.write_bytes(plistlib.dumps({
            "Label": f"com.mnemosyne.{name}", "ProgramArguments": argv,
            "RunAtLoad": True, "KeepAlive": True,
        }))
        domain = f"gui/{os.getuid()}"
        _run(["launchctl", "bootout", domain, str(plist)], check=False)
        _run(["launchctl", "bootstrap", domain, str(plist)])
        return f"launchd agent {plist}"
    unit = _systemd_unit(name)
    unit.parent.mkdir(parents=True, exist_ok=True)
    unit.write_text(
        "[Unit]\n"
        f"Description=Mnemosyne {name} (mnemosyne {name} off removes it)\n"
        "After=network-online.target\nWants=network-online.target\n\n"
        "[Service]\n"
        f"ExecStart={' '.join(_systemd_quote(a) for a in argv)}\n"
        "Restart=always\nRestartSec=10\n\n"
        "[Install]\nWantedBy=default.target\n",
        encoding="utf-8",
    )
    _run(["systemctl", "--user", "daemon-reload"])
    _run(["systemctl", "--user", "enable", unit.name])
    _run(["systemctl", "--user", "restart", unit.name])
    return f"systemd user unit {unit}"


def _systemd_quote(arg: str) -> str:
    if arg and all(c.isalnum() or c in "/._-+=:@" for c in arg):
        return arg
    return '"' + arg.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _unregister(name: str) -> None:
    if os.name == "nt":
        _powershell(_PS_REMOVE, {"MN_TASK": f"Mnemosyne {name}"})
    elif sys.platform == "darwin":
        plist = _launchd_plist(name)
        _run(["launchctl", "bootout", f"gui/{os.getuid()}", str(plist)], check=False)
        plist.unlink(missing_ok=True)
    else:
        unit = _systemd_unit(name)
        _run(["systemctl", "--user", "disable", "--now", unit.name], check=False)
        unit.unlink(missing_ok=True)
        _run(["systemctl", "--user", "daemon-reload"], check=False)


# --- public commands ---------------------------------------------------------------------

def _pid_alive(pid: int) -> bool:
    if os.name == "nt":
        out = _run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], check=False).stdout
        return str(pid) in out
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _running_pid(name: str) -> Optional[int]:
    try:
        pid = int(_pid_path(name).read_text().strip())
    except (OSError, ValueError):
        return None
    return pid if _pid_alive(pid) else None


def enable(name: str, args: List[str]) -> None:
    """Store ``mnemosyne <name> <args>``, register it with the OS and start it now."""
    _check_name(name)
    spec = _spec_path(name)
    spec.parent.mkdir(parents=True, exist_ok=True)
    if spec.exists():
        disable(name, quiet=True)  # replace: stop the old one first
    spec.write_text(json.dumps({"command": name, "args": args, "cwd": os.getcwd()}, indent=2), encoding="utf-8")
    where = _register(name)
    print(f"Mnemosyne {name} is now persistent: it starts at every login ({where}).")
    print(f"Log: {log_path(name)}")
    print(f"Turn it off: mnemosyne {name} off")


def disable(name: str, quiet: bool = False) -> None:
    """Stop the service and remove its OS registration and stored arguments."""
    _check_name(name)
    _unregister(name)
    pid = _running_pid(name)
    if pid:  # the OS stop normally ends it; make sure
        if os.name == "nt":
            _run(["taskkill", "/PID", str(pid), "/T", "/F"], check=False)
        else:
            try:
                os.kill(pid, 15)
            except OSError:
                pass
    existed = _spec_path(name).exists()
    _spec_path(name).unlink(missing_ok=True)
    _pid_path(name).unlink(missing_ok=True)
    if not quiet:
        print(f"Mnemosyne {name} is off." if existed else f"Mnemosyne {name} was not persistent; nothing to turn off.")


def list_services() -> None:
    specs = sorted((_home() / "services").glob("*.json"))
    if not specs:
        print("No persistent services. Start one with: mnemosyne sync|browser <args> --persistent")
        return
    for spec in specs:
        data = json.loads(spec.read_text(encoding="utf-8"))
        name = data["command"]
        pid = _running_pid(name)
        state = f"running (pid {pid})" if pid else "not running"
        print(f"{name}: {state}")
        print(f"  command: mnemosyne {name} {subprocess.list2cmdline(data['args'])}")
        print(f"  log:     {log_path(name)}")


def handle_switch(name: str, args: List[str]) -> bool:
    """For ``cmd_<name>``: handle ``off`` and ``--persistent``. True when the call is fully handled."""
    if args == ["off"]:
        disable(name)
        return True
    if "--persistent" in args:
        enable(name, [a for a in args if a != "--persistent"])
        return True
    return False


def run(name: str, commands: Dict[str, object]) -> None:
    """The OS entry point: run the stored command in-process, log it, and restart it when it exits."""
    _check_name(name)
    data = json.loads(_spec_path(name).read_text(encoding="utf-8"))
    os.chdir(data.get("cwd") or Path.home())
    log = log_path(name)
    log.parent.mkdir(parents=True, exist_ok=True)
    if log.exists() and log.stat().st_size > _MAX_LOG_BYTES:  # ponytail: keep one old log, no rotation policy
        log.replace(log.with_suffix(".log.1"))
    stream = open(log, "a", encoding="utf-8", buffering=1)
    sys.stdout = sys.stderr = stream
    _pid_path(name).write_text(str(os.getpid()))
    handler = commands[name]
    delay = 5
    while True:
        started = time.monotonic()
        print(f"--- {time.strftime('%Y-%m-%d %H:%M:%S')} starting: mnemosyne {name} {subprocess.list2cmdline(data['args'])}")
        try:
            handler(list(data["args"]))
            print("--- command returned")
        except KeyboardInterrupt:
            return
        except SystemExit as exc:
            print(f"--- command exited ({exc.code})")
        except Exception as exc:  # keep the service alive; the log has the reason
            import traceback

            traceback.print_exc()
            print(f"--- command failed: {exc}")
        delay = 5 if time.monotonic() - started > 300 else min(delay * 2, 300)
        print(f"--- restarting in {delay} s")
        time.sleep(delay)
