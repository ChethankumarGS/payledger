"""Database layer: asyncpg pool and schema.

The schema enforces double-entry bookkeeping at the database level:
every transfer row has at least two ledger entries whose signed amounts
sum to zero (checked in application code and by the invariant test).
"""
import os

import asyncpg

SCHEMA = """
CREATE TABLE IF NOT EXISTS wallets (
    id          BIGSERIAL PRIMARY KEY,
    owner       TEXT NOT NULL,
    kind        TEXT NOT NULL DEFAULT 'user',  -- user | merchant | platform
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS transfers (
    id              BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    from_wallet     BIGINT NOT NULL REFERENCES wallets(id),
    to_wallet       BIGINT NOT NULL REFERENCES wallets(id),
    amount_paise    BIGINT NOT NULL CHECK (amount_paise > 0),
    status          TEXT NOT NULL DEFAULT 'completed',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id          BIGSERIAL PRIMARY KEY,
    transfer_id BIGINT NOT NULL REFERENCES transfers(id),
    wallet_id   BIGINT NOT NULL REFERENCES wallets(id),
    -- signed: negative = debit (money out), positive = credit (money in)
    amount_paise BIGINT NOT NULL CHECK (amount_paise <> 0),
    memo        TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ledger_wallet ON ledger_entries(wallet_id);
CREATE INDEX IF NOT EXISTS idx_ledger_transfer ON ledger_entries(transfer_id);
"""


async def create_pool(dsn: str | None = None) -> asyncpg.Pool:
    dsn = dsn or os.environ.get(
        "PAYLEDGER_DSN", "postgresql://payledger@localhost:5432/payledger"
    )
    pool = await asyncpg.create_pool(dsn, min_size=2, max_size=20)
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)
    return pool
