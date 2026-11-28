"""Subprocess lifecycle helpers for the two local services."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")


def start_service(module: str, extra_args: list[str],
                  runtime_dir: str, log_path: str) -> tuple[subprocess.Popen, int]:
    """Start a service on an ephemeral port; return (process, port)."""
    # Import here so the helper stays importable without the test deps.
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from httptest import free_port  # noqa: E402

    port = free_port()
    env = dict(os.environ)
    env["PYTHONPATH"] = SRC + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUNBUFFERED"] = "1"
    log_fh = open(log_path, "wb")
    # Plain interpreter (no -I): the runtime directories only contain data
    # files produced by this project; third-party deps live in user site.
    cmd = [sys.executable, "-m", module, "--host", "127.0.0.1",
           "--port", str(port), *extra_args]
    proc = subprocess.Popen(
        cmd, cwd=ROOT, env=env, stdout=log_fh, stderr=subprocess.STDOUT,
        start_new_session=True)
    proc._gw_log_fh = log_fh  # type: ignore[attr-defined]
    return proc, port


def stop_service(proc: subprocess.Popen, sig: int = signal.SIGTERM,
                 wait: float = 10.0) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), sig)
    except ProcessLookupError:
        return
    deadline = time.time() + wait
    while time.time() < deadline and proc.poll() is None:
        time.sleep(0.05)
    if proc.poll() is None:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        proc.wait(timeout=5)
    fh = getattr(proc, "_gw_log_fh", None)
    if fh is not None:
        fh.close()


def kill_hard(proc: subprocess.Popen) -> None:
    """SIGKILL the whole group: simulate sudden process termination."""
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=10)
    fh = getattr(proc, "_gw_log_fh", None)
    if fh is not None:
        fh.close()
