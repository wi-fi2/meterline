"""Throwaway local Postgres and Redis in a temp directory, for tests and load tests.

Used only when DATABASE_URL / REDIS_URL are not given (CI provides real services instead).
"""

from __future__ import annotations

import shutil
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait(port: int, timeout: float = 30) -> None:
    end = time.time() + timeout
    while time.time() < end:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.1)
    raise TimeoutError(f"nothing listening on {port}")


@contextmanager
def postgres(base: Path | None = None):
    """Yield a connection URL to a fresh Postgres cluster; stop and delete it afterwards."""
    if not shutil.which("initdb"):
        raise RuntimeError("initdb not found: install Postgres or set DATABASE_URL")
    root = Path(tempfile.mkdtemp(prefix="ml-pg-", dir=base))
    port = free_port()
    subprocess.run(["initdb", "-D", str(root / "data"), "-U", "postgres", "--auth=trust", "-E", "UTF8"],
                   check=True, capture_output=True)
    opts = f"-p {port} -k {root} -c listen_addresses=127.0.0.1 -c fsync=off -c shared_buffers=64MB -c max_connections=50"
    subprocess.run(["pg_ctl", "-D", str(root / "data"), "-o", opts, "-l", str(root / "log"), "-w", "start"],
                   check=True, capture_output=True)
    try:
        _wait(port)
        subprocess.run(["createdb", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "meterline"], check=True)
        yield f"postgresql://postgres@127.0.0.1:{port}/meterline"
    finally:
        subprocess.run(["pg_ctl", "-D", str(root / "data"), "-m", "immediate", "stop"], capture_output=True)
        shutil.rmtree(root, ignore_errors=True)


@contextmanager
def redis():
    if not shutil.which("redis-server"):
        raise RuntimeError("redis-server not found: install Redis or set REDIS_URL")
    port = free_port()
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"],
                            stdout=subprocess.DEVNULL)
    try:
        _wait(port)
        yield f"redis://127.0.0.1:{port}/0"
    finally:
        proc.terminate()
        proc.wait()
