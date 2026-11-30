"""Idempotency for transfer APIs.

Two layers, both needed:

1. Redis claim: `SET payledger:idem:<key> 1 NX PX 30000` marks a key as
   in-flight. A concurrent duplicate gets 409 immediately instead of
   racing the first request into a double charge.
2. Postgres UNIQUE on transfers.idempotency_key: once the first request
   commits, replays find the stored transfer and return it unchanged
   (same id, same amounts) instead of posting again.

The Redis client is anything exposing the async redis-py interface
(get/set/delete) - real Redis in deployment, fakeredis in tests.
"""


class IdempotencyStore:
    def __init__(self, redis, ttl_ms: int = 30_000):
        self.redis = redis
        self.ttl_ms = ttl_ms

    def _k(self, key: str) -> str:
        return f"payledger:idem:{key}"

    async def claim(self, key: str) -> bool:
        """True if this caller won the key; False if already in flight."""
        ok = await self.redis.set(self._k(key), "1", nx=True, px=self.ttl_ms)
        return bool(ok)

    async def release(self, key: str) -> None:
        await self.redis.delete(self._k(key))
