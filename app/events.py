"""Event bus for async side effects (notifications, rewards).

EventBus is a tiny protocol: publish(topic, payload). The application
code only knows the protocol.

- InMemoryBus: fully working bus used in tests and local runs; consumers
  are plain async callables registered with subscribe().
- KafkaBus: production adapter publishing JSON to a Kafka topic via
  aiokafka. It is provided for deployment (docker-compose includes a
  broker) but is NOT exercised by the test suite - there is no broker in
  CI - so treat it as unverified glue, exactly as the README states.
"""
import json
from typing import Any, Awaitable, Callable

Consumer = Callable[[dict], Awaitable[None]]


class InMemoryBus:
    def __init__(self):
        self._subs: dict[str, list[Consumer]] = {}
        self.published: list[tuple[str, dict]] = []

    def subscribe(self, topic: str, consumer: Consumer) -> None:
        self._subs.setdefault(topic, []).append(consumer)

    async def publish(self, topic: str, payload: dict) -> None:
        self.published.append((topic, payload))
        for consumer in self._subs.get(topic, []):
            await consumer(payload)


class KafkaBus:  # pragma: no cover - no broker in tests/CI
    def __init__(self, bootstrap_servers: str):
        from aiokafka import AIOKafkaProducer  # optional dependency

        self._producer = AIOKafkaProducer(bootstrap_servers=bootstrap_servers)

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()

    async def publish(self, topic: str, payload: dict) -> None:
        await self._producer.send_and_wait(topic, json.dumps(payload).encode())


async def rewards_consumer(conn_factory: Callable[[], Awaitable[Any]], payload: dict) -> None:
    """Credit a 0.5% reward (capped at 500 paise) on P2P transfers.

    The reward is itself a ledger transfer from the platform rewards
    wallet, so rewards can never unbalance the books.
    """
    from . import ledger

    amount = payload["amount_paise"]
    reward = min(amount // 200, 500)
    if reward <= 0:
        return
    async with conn_factory() as conn:
        await ledger.post_transfer(
            conn,
            idempotency_key=f"reward:{payload['transfer_id']}",
            from_wallet=payload["rewards_wallet"],
            to_wallet=payload["from_wallet"],
            amount_paise=reward,
            memo="p2p reward",
        )
