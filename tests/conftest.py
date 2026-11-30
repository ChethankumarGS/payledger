"""Test fixtures: a REAL PostgreSQL (pgserver, or PAYLEDGER_TEST_DSN in CI),
fakeredis for the idempotency store, and an httpx client wired to the app.

Nothing here mocks the database: double-entry invariants, row locking and
uniqueness are verified against an actual PostgreSQL server.
"""
import os
import sys

import pytest
import pytest_asyncio

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

_PG = None


def _test_dsn() -> str:
    dsn = os.environ.get("PAYLEDGER_TEST_DSN")
    if dsn:
        return dsn
    global _PG
    if _PG is None:
        import pgserver

        _PG = pgserver.get_server("/tmp/payledger-pgdata")
    return _PG.get_uri()


@pytest.fixture(scope="session")
def dsn() -> str:
    return _test_dsn()


@pytest_asyncio.fixture
async def client(dsn):
    import fakeredis.aioredis
    from asgi_lifespan import LifespanManager
    from httpx import ASGITransport, AsyncClient

    os.environ["PAYLEDGER_DSN"] = dsn
    os.environ.pop("REDIS_URL", None)  # force the fakeredis dev path

    from app.idempotency import IdempotencyStore
    from app.main import app

    async with LifespanManager(app) as mgr:
        # Fresh fakeredis per test module run; idempotency keys in tests are
        # unique per test anyway.
        app.state.idem = IdempotencyStore(fakeredis.aioredis.FakeRedis())
        async with app.state.pool.acquire() as conn:
            await conn.execute(
                "TRUNCATE ledger_entries, transfers, wallets RESTART IDENTITY CASCADE"
            )
            await conn.execute(
                "INSERT INTO wallets (id, owner, kind) VALUES (1, 'platform', 'platform')"
            )
            await conn.execute("SELECT setval('wallets_id_seq', 100)")
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


@pytest_asyncio.fixture
async def pool(client):
    from app.main import app

    return app.state.pool
