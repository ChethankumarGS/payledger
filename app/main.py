"""PayLedger HTTP API (FastAPI).

Endpoints:
  POST   /wallets                      create a wallet (user | merchant | platform)
  GET    /wallets/{id}                 balance derived from the ledger
  POST   /transfers                    P2P transfer; Idempotency-Key header required
  POST   /merchants/{id}/settle        settle a merchant wallet to a destination
                                       wallet, splitting off a fee to the platform
  GET    /health                       liveness
  GET    /internal/drift               system-wide ledger drift (must be 0)
"""
from contextlib import asynccontextmanager

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, Field

from . import ledger
from .db import create_pool
from .events import InMemoryBus
from .idempotency import IdempotencyStore

PLATFORM_FEE_WALLET = 1  # convention: wallet 1 is the platform fee wallet


# ---------- schemas ----------

class WalletIn(BaseModel):
    owner: str = Field(min_length=1)
    kind: str = Field(default="user", pattern="^(user|merchant|platform)$")


class TransferIn(BaseModel):
    from_wallet: int
    to_wallet: int
    amount_paise: int = Field(gt=0)
    memo: str = ""


class SettleIn(BaseModel):
    destination_wallet: int
    fee_bps: int = Field(default=50, ge=0, le=1000)  # 50 bps = 0.5%


# ---------- app ----------

@asynccontextmanager
async def lifespan(app: FastAPI):
    import os

    app.state.pool = await create_pool()
    app.state.bus = InMemoryBus()
    redis_url = os.environ.get("REDIS_URL")
    if redis_url:
        import redis.asyncio as aioredis

        redis_client = aioredis.from_url(redis_url)
    else:
        # Dev/test default: fakeredis speaks the redis-py async API.
        # Deployments set REDIS_URL (docker-compose wires a real Redis).
        import fakeredis.aioredis

        redis_client = fakeredis.aioredis.FakeRedis()
    app.state.idem = IdempotencyStore(redis_client)
    async with app.state.pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO wallets (id, owner, kind) VALUES (1, 'platform', 'platform') ON CONFLICT (id) DO NOTHING"
        )
        # ids 2..99 are reserved for seeded system wallets
        await conn.execute("SELECT setval('wallets_id_seq', 100)")
    yield
    await app.state.pool.close()


app = FastAPI(title="PayLedger", version="0.1.0", lifespan=lifespan)


def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


def get_idem(request: Request) -> IdempotencyStore:
    return request.app.state.idem


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/wallets", status_code=201)
async def create_wallet(body: WalletIn, pool: asyncpg.Pool = Depends(get_pool)):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "INSERT INTO wallets (owner, kind) VALUES ($1, $2) RETURNING id, owner, kind",
            body.owner,
            body.kind,
        )
    return dict(row)


@app.get("/wallets/{wallet_id}")
async def get_wallet(wallet_id: int, pool: asyncpg.Pool = Depends(get_pool)):
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT id, owner, kind FROM wallets WHERE id = $1", wallet_id)
        if row is None:
            raise HTTPException(404, "wallet not found")
        bal = await ledger.balance(conn, wallet_id)
    return {**dict(row), "balance_paise": bal}


@app.post("/transfers", status_code=201)
async def create_transfer(
    body: TransferIn,
    request: Request,
    idempotency_key: str = Header(min_length=1),
    pool: asyncpg.Pool = Depends(get_pool),
):
    idem: IdempotencyStore = request.app.state.idem

    async with pool.acquire() as conn:
        # Completed transfer with this key? Return it unchanged (idempotent replay).
        existing = await conn.fetchrow(
            "SELECT id, from_wallet, to_wallet, amount_paise, status FROM transfers WHERE idempotency_key = $1",
            idempotency_key,
        )
        if existing:
            return {**dict(existing), "replayed": True}

    if not await idem.claim(idempotency_key):
        raise HTTPException(409, "a transfer with this idempotency key is already in flight")
    try:
        async with pool.acquire() as conn:
            try:
                result = await ledger.post_transfer(
                    conn,
                    idempotency_key=idempotency_key,
                    from_wallet=body.from_wallet,
                    to_wallet=body.to_wallet,
                    amount_paise=body.amount_paise,
                    memo=body.memo,
                )
            except ledger.InsufficientFunds as e:
                raise HTTPException(422, str(e))
            except asyncpg.UniqueViolationError:
                # Lost a race with a request that just committed: replay it.
                row = await conn.fetchrow(
                    "SELECT id, from_wallet, to_wallet, amount_paise, status FROM transfers WHERE idempotency_key = $1",
                    idempotency_key,
                )
                return {**dict(row), "replayed": True}
            except ValueError as e:
                raise HTTPException(400, str(e))
    finally:
        await idem.release(idempotency_key)

    await request.app.state.bus.publish(
        "transfer.completed",
        {
            "transfer_id": result.transfer_id,
            "from_wallet": body.from_wallet,
            "to_wallet": body.to_wallet,
            "amount_paise": body.amount_paise,
        },
    )
    return {
        "id": result.transfer_id,
        "from_wallet": body.from_wallet,
        "to_wallet": body.to_wallet,
        "amount_paise": body.amount_paise,
        "status": "completed",
        "replayed": False,
    }


@app.post("/merchants/{wallet_id}/settle", status_code=201)
async def settle_merchant(
    wallet_id: int,
    body: SettleIn,
    idempotency_key: str = Header(min_length=1),
    pool: asyncpg.Pool = Depends(get_pool),
):
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT kind FROM wallets WHERE id = $1", wallet_id)
        if row is None:
            raise HTTPException(404, "wallet not found")
        if row["kind"] != "merchant":
            raise HTTPException(400, "only merchant wallets settle")
        amount = await ledger.balance(conn, wallet_id)
        if amount <= 0:
            raise HTTPException(422, "nothing to settle")
        fee = amount * body.fee_bps // 10_000
        net = amount - fee
        try:
            result = await ledger.post_transfer(
                conn,
                idempotency_key=idempotency_key,
                from_wallet=wallet_id,
                to_wallet=body.destination_wallet,
                amount_paise=net,
                fee_paise=fee,
                fee_wallet=PLATFORM_FEE_WALLET,
                memo="merchant settlement",
            )
        except ValueError as e:
            raise HTTPException(400, str(e))
    return {
        "id": result.transfer_id,
        "merchant_wallet": wallet_id,
        "destination_wallet": body.destination_wallet,
        "gross_paise": amount,
        "fee_paise": fee,
        "net_paise": net,
        "status": "completed",
    }


@app.get("/internal/drift")
async def drift(pool: asyncpg.Pool = Depends(get_pool)):
    async with pool.acquire() as conn:
        return {"drift_paise": await ledger.system_drift(conn)}
