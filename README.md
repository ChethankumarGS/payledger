# PayLedger — High-Throughput Double-Entry Wallet & UPI Settlement Engine

PayLedger is an ACID-compliant digital wallet, P2P transfer and merchant
settlement engine: Python/FastAPI on PostgreSQL with pessimistic row locking,
Redis idempotency keys, and an event bus for async notifications and rewards.

## What the code in this repo actually does

| Piece | Stack | What it does | Verified |
| --- | --- | --- | --- |
| `app/ledger.py` | Python, asyncpg, PostgreSQL | Double-entry posting in one transaction: deterministic-order `SELECT ... FOR UPDATE` wallet locks (no deadlocks between opposite-direction transfers), in-lock balance check, balanced debit/credit entries. Balances are always derived from the ledger — there is no cached balance column to drift | Yes — 7 pytest cases against a real PostgreSQL server |
| `app/main.py` | FastAPI | Wallets, P2P transfers (Idempotency-Key header required), merchant settlement with fee split to the platform wallet, system-drift probe | Yes — same test run, plus the load test below |
| `app/idempotency.py` | Redis (`SET NX PX`) + Postgres UNIQUE | In-flight duplicates get 409; completed replays return the original transfer unchanged and charge exactly once | Yes — replay test, and 100 replayed keys in the load test (fakeredis stand-in; real Redis in docker-compose/CI) |
| `app/events.py` | in-memory bus (tested) / aiokafka adapter | `transfer.completed` events; rewards consumer credits 0.5% (capped) back through the ledger so rewards can never unbalance the books | InMemoryBus + rewards: yes. **KafkaBus: code provided, NOT executed** — no broker in this environment; wire it up with docker-compose |
| `loadgen/` | Go (stdlib only) | Concurrent transfer load driver that then audits the books: zero drift, exact conservation, replays deduplicated | Yes — see measured results below |

## Measured load-test results (this repo, this code)

`loadgen` against a local uvicorn + PostgreSQL 14 (sandbox, shared CPU),
2000 transfers, 32 workers, 5% of keys replayed:

```text
2000 transfers in 4.98s with c=32
tps:            401.6
p95 latency:    98ms
errors:         0
replays:        100 (want 100)
a+b:            200000 (want 200000)
system drift:   0 (want 0)
books balanced: zero drift, exact conservation, replays deduplicated
```

Throughput depends on hardware; the number above is what this code measured
in this environment, and `loadgen` re-measures it anywhere. The invariant it
proves matters more than the number: **zero balance drift under concurrency**.

## Run it

Tests need Python 3.10+ and (locally) nothing else — `pgserver` brings up a
real PostgreSQL and `fakeredis` stands in for Redis:

```sh
pip install -r requirements.txt -r requirements-dev.txt
pytest tests/
```

The API against your own PostgreSQL/Redis:

```sh
export PAYLEDGER_DSN=postgresql://user:pass@host:5432/payledger
export REDIS_URL=redis://localhost:6379/0
uvicorn app.main:app --port 8000
```

Load test:

```sh
cd loadgen && go build -o loadgen . && ./loadgen -url http://localhost:8000 -n 2000 -c 32
```

Full stack (Postgres + Redis + Kafka + app): `docker compose up`.

## Layout

```text
app/          FastAPI app, ledger engine, idempotency store, event bus
loadgen/      Go load generator + book audit (own Go module)
tests/        pytest suite against real PostgreSQL
docker-compose.yml
```

## Honest limits

- The Kafka adapter is not exercised by tests (no broker in CI/sandbox).
- Tests use fakeredis for the idempotency store; CI and docker-compose use
  real Redis. The Lua-free `SET NX PX` claim path is identical for both.
- Balances are ledger-derived on every read; at very high read volume you
  would add a cached projection — deliberately not done here, because a
  cache is exactly where balance drift comes from.

## License

MIT — see [LICENSE](LICENSE).
