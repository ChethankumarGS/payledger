"""Core ledger engine.

All money movement goes through post_transfer(), which runs in a single
database transaction:

1. Both wallets are locked with SELECT ... FOR UPDATE in ascending id
   order, so concurrent transfers between the same pair cannot deadlock
   regardless of direction.
2. The debit wallet's balance is checked inside the lock; insufficient
   funds abort the whole transaction.
3. One transfer row and its balanced ledger entries are inserted
   atomically. A double-entry transfer writes one negative (debit) and
   one positive (credit) entry of equal magnitude; settlement writes one
   debit and two credits (net + fee) that still sum to zero.

Balances are always derived from the ledger (SUM of signed entries), so
there is no cached balance column that could drift from the entries.
"""
from dataclasses import dataclass

import asyncpg


class InsufficientFunds(Exception):
    pass


@dataclass
class PostResult:
    transfer_id: int
    entries: list  # list[asyncpg.Record]


async def balance(conn: asyncpg.Connection, wallet_id: int) -> int:
    row = await conn.fetchrow(
        "SELECT COALESCE(SUM(amount_paise), 0) AS bal FROM ledger_entries WHERE wallet_id = $1",
        wallet_id,
    )
    return row["bal"]


async def _lock_wallets(conn: asyncpg.Connection, *wallet_ids: int) -> dict:
    # Deterministic lock order (ascending id) is what prevents deadlocks
    # between opposite-direction transfers over the same pair.
    kinds = {}
    for wid in sorted(set(wallet_ids)):
        row = await conn.fetchrow("SELECT id, kind FROM wallets WHERE id = $1 FOR UPDATE", wid)
        if row is None:
            raise ValueError(f"wallet {wid} does not exist")
        kinds[wid] = row["kind"]
    return kinds


async def post_transfer(
    conn: asyncpg.Connection,
    *,
    idempotency_key: str,
    from_wallet: int,
    to_wallet: int,
    amount_paise: int,
    fee_paise: int = 0,
    fee_wallet: int | None = None,
    memo: str = "",
) -> PostResult:
    """Post one atomic, balanced transfer.

    With fee_paise > 0 the debit covers amount + fee: the merchant (or
    sender) is charged amount_paise + fee_paise, the destination receives
    amount_paise, and fee_wallet receives fee_paise. Entries always sum
    to zero.
    """
    if amount_paise <= 0:
        raise ValueError("amount must be positive")
    if fee_paise < 0:
        raise ValueError("fee must not be negative")
    if fee_paise and not fee_wallet:
        raise ValueError("fee_paise requires fee_wallet")
    if from_wallet == to_wallet:
        raise ValueError("from and to wallets must differ")

    async with conn.transaction():
        kinds = await _lock_wallets(conn, from_wallet, to_wallet, *([fee_wallet] if fee_wallet else []))

        available = await balance(conn, from_wallet)
        total_debit = amount_paise + fee_paise
        # Platform wallets issue money (rewards, float); everyone else
        # must actually have it.
        if kinds.get(from_wallet) != "platform" and available < total_debit:
            raise InsufficientFunds(
                f"wallet {from_wallet} has {available} paise, needs {total_debit}"
            )

        row = await conn.fetchrow(
            """INSERT INTO transfers (idempotency_key, from_wallet, to_wallet, amount_paise)
               VALUES ($1, $2, $3, $4) RETURNING id""",
            idempotency_key,
            from_wallet,
            to_wallet,
            amount_paise,
        )
        transfer_id = row["id"]

        entries = [
            (transfer_id, from_wallet, -total_debit, memo or "debit"),
            (transfer_id, to_wallet, amount_paise, memo or "credit"),
        ]
        if fee_paise:
            entries.append((transfer_id, fee_wallet, fee_paise, "fee"))
        await conn.executemany(
            """INSERT INTO ledger_entries (transfer_id, wallet_id, amount_paise, memo)
               VALUES ($1, $2, $3, $4)""",
            entries,
        )

    return PostResult(
        transfer_id=transfer_id,
        entries=[(t, w, a) for t, w, a, _ in entries],
    )


async def system_drift(conn: asyncpg.Connection) -> int:
    """Sum of every ledger entry in the system. Must always be zero."""
    row = await conn.fetchrow("SELECT COALESCE(SUM(amount_paise), 0) AS s FROM ledger_entries")
    return row["s"]
