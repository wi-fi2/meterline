import asyncio
import contextlib
import os
import time
import uuid

import psycopg
import pytest

from meterline import devservices
from meterline.reserve import connect


@pytest.fixture(scope="session")
def pg_server():
    if os.environ.get("DATABASE_URL"):
        yield os.environ["DATABASE_URL"]
        return
    with devservices.postgres() as url:
        yield url


@pytest.fixture(scope="session")
def redis_server():
    if os.environ.get("REDIS_URL"):
        yield os.environ["REDIS_URL"]
        return
    with devservices.redis() as url:
        yield url


@pytest.fixture
def db_url(pg_server):
    """A fresh database per test: the ledger is append-only, so tests cannot clean up after themselves."""
    name = f"t_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(pg_server, autocommit=True) as c:
        c.execute(f"CREATE DATABASE {name}")
    yield pg_server.rsplit("/", 1)[0] + "/" + name


@pytest.fixture
def prefix():
    return f"t{uuid.uuid4().hex[:8]}:"


@pytest.fixture
async def r(redis_server):
    client = connect(redis_server)
    yield client
    await client.aclose()


@pytest.fixture
def serve():
    with contextlib.ExitStack() as stack:
        yield lambda app: stack.enter_context(devservices.ThreadServer(app))


async def eventually(check, timeout: float = 5.0):
    end = time.time() + timeout
    while True:
        result = await check()
        if result or time.time() > end:
            return result
        await asyncio.sleep(0.05)
