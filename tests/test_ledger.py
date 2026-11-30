"""Ledger invariants against real PostgreSQL."""
import asyncio
import uuid

import pytest


async def make_wallet(client, owner, kind="user"):
    r = await client.post("/wallets", json={"owner": owner, "kind": kind})
    assert r.status_code == 201, r.text
    return r.json()["id"]


async def fund(client, wallet_id, amount):
    r = await client.post(
        "/transfers",
        json={"from_wallet": 1, "to_wallet": wallet_id, "amount_paise": amount, "memo": "float"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert r.status_code == 201, r.text


async def test_double_entry_and_balance(client):
    a = await make_wallet(client, "a")
    b = await make_wallet(client, "b")
    await fund(client, a, 10_000)
    r = await client.post(
        "/transfers",
        json={"from_wallet": a, "to_wallet": b, "amount_paise": 2_500},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert r.status_code == 201, r.text

    ra = await client.get(f"/wallets/{a}")
    rb = await client.get(f"/wallets/{b}")
    assert ra.json()["balance_paise"] == 7_500
    assert rb.json()["balance_paise"] == 2_500

    drift = (await client.get("/internal/drift")).json()["drift_paise"]
    # Platform issuance is a negative platform balance, so system drift over
    # all entries is still exactly zero.
    assert drift == 0


async def test_insufficient_funds_rejected_atomically(client):
    a = await make_wallet(client, "poor")
    b = await make_wallet(client, "rich")
    await fund(client, a, 100)
    r = await client.post(
        "/transfers",
        json={"from_wallet": a, "to_wallet": b, "amount_paise": 101},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert r.status_code == 422
    # Nothing partial was written.
    assert (await client.get(f"/wallets/{a}")).json()["balance_paise"] == 100
    assert (await client.get(f"/wallets/{b}")).json()["balance_paise"] == 0


async def test_idempotent_replay_returns_same_transfer(client):
    a = await make_wallet(client, "sender")
    b = await make_wallet(client, "receiver")
    await fund(client, a, 5_000)
    key = str(uuid.uuid4())
    body = {"from_wallet": a, "to_wallet": b, "amount_paise": 1_000}
    r1 = await client.post("/transfers", json=body, headers={"Idempotency-Key": key})
    r2 = await client.post("/transfers", json=body, headers={"Idempotency-Key": key})
    assert r1.status_code == 201 and r2.status_code in (200, 201)
    j1, j2 = r1.json(), r2.json()
    assert j1["id"] == j2["id"]
    assert j2["replayed"] is True
    # Charged exactly once.
    assert (await client.get(f"/wallets/{a}")).json()["balance_paise"] == 4_000
    assert (await client.get(f"/wallets/{b}")).json()["balance_paise"] == 1_000


async def test_concurrent_transfers_conserve_money(client):
    """200 parallel transfers over the same wallet pair: the row locks must
    serialize them, none may be lost, and the totals must be exact."""
    a = await make_wallet(client, "hot-a")
    b = await make_wallet(client, "hot-b")
    n, amount = 200, 100
    await fund(client, a, n * amount)

    async def one(_):
        return await client.post(
            "/transfers",
            json={"from_wallet": a, "to_wallet": b, "amount_paise": amount},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )

    results = await asyncio.gather(*[one(i) for i in range(n)])
    assert all(r.status_code == 201 for r in results), [r.status_code for r in results]
    assert len({r.json()["id"] for r in results}) == n

    ra = (await client.get(f"/wallets/{a}")).json()["balance_paise"]
    rb = (await client.get(f"/wallets/{b}")).json()["balance_paise"]
    assert ra == 0
    assert rb == n * amount
    assert (await client.get("/internal/drift")).json()["drift_paise"] == 0


async def test_opposite_direction_transfers_no_deadlock(client):
    """A->B and B->A in parallel: deterministic lock order prevents deadlock."""
    a = await make_wallet(client, "dl-a")
    b = await make_wallet(client, "dl-b")
    await fund(client, a, 50_000)
    await fund(client, b, 50_000)

    async def xfer(frm, to):
        return await client.post(
            "/transfers",
            json={"from_wallet": frm, "to_wallet": to, "amount_paise": 10},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )

    results = await asyncio.gather(
        *([xfer(a, b) for _ in range(50)] + [xfer(b, a) for _ in range(50)])
    )
    assert all(r.status_code == 201 for r in results)
    ra = (await client.get(f"/wallets/{a}")).json()["balance_paise"]
    rb = (await client.get(f"/wallets/{b}")).json()["balance_paise"]
    assert ra == 50_000 and rb == 50_000


async def test_merchant_settlement_splits_fee(client):
    m = await make_wallet(client, "shop", kind="merchant")
    dest = await make_wallet(client, "shop-bank")
    await fund(client, m, 100_000)
    r = await client.post(
        f"/merchants/{m}/settle",
        json={"destination_wallet": dest, "fee_bps": 200},  # 2%
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert r.status_code == 201, r.text
    j = r.json()
    assert j["gross_paise"] == 100_000
    assert j["fee_paise"] == 2_000
    assert j["net_paise"] == 98_000
    assert (await client.get(f"/wallets/{m}")).json()["balance_paise"] == 0
    assert (await client.get(f"/wallets/{dest}")).json()["balance_paise"] == 98_000
    assert (await client.get("/wallets/1")).json()["balance_paise"] == 2_000 - 100_000  # float out, fee in
    assert (await client.get("/internal/drift")).json()["drift_paise"] == 0


async def test_non_merchant_cannot_settle(client):
    a = await make_wallet(client, "plain")
    b = await make_wallet(client, "other")
    r = await client.post(
        f"/merchants/{a}/settle",
        json={"destination_wallet": b},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert r.status_code == 400
