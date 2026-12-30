"""Leader election through a PostgreSQL lease, then one gateway session."""

import asyncio
import json
import os
import socket

import asyncpg
from aiokafka import AIOKafkaProducer

from session import run_session

ME = f"{socket.gethostname()}:{os.getpid()}"
TTL_S = 8

ACQUIRE = """
UPDATE session_lease
   SET holder = $1, epoch = epoch + 1, since = now(),
       expires_at = now() + make_interval(secs => $2)
 WHERE id = 1 AND expires_at < now()
RETURNING epoch"""
RENEW = """
UPDATE session_lease SET expires_at = now() + make_interval(secs => $3)
 WHERE id = 1 AND holder = $1 AND epoch = $2 AND expires_at >= now()
RETURNING epoch"""


def log(event: str, **fields) -> None:
    print(json.dumps({"event": event, "holder": ME, **fields}), flush=True)


async def lead(db: asyncpg.Pool, epoch: int) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=os.environ["BROKER"], acks="all",
                                enable_idempotence=True, linger_ms=5)

    async def publish(channel: str, frame: dict) -> asyncio.Future:
        return await producer.send("events", key=channel.encode(),
                                   value=json.dumps(frame).encode())

    async def renew() -> None:
        while True:
            await asyncio.sleep(2)
            async with asyncio.timeout(3):
                if await db.fetchval(RENEW, ME, epoch, TTL_S) is None:
                    raise ConnectionError("lease lost")

    async def sessions() -> None:
        while True:
            # Resume from what the LEDGER has applied, not what we have received.
            rows = await db.fetch("SELECT merchant_id, last_seq FROM merchants")
            try:
                await run_session(os.getenv("GATEWAY_HOST", "gateway"), 7100,
                                  os.getenv("GATEWAY_SECRET", "bo-dev-secret"),
                                  {r["merchant_id"]: r["last_seq"] for r in rows},
                                  publish, log)
            except (OSError, TimeoutError, asyncio.IncompleteReadError) as error:
                log("session_ended", error=repr(error), lease_epoch=epoch)
                await asyncio.sleep(1.1)  # gateway allows one logon per second

    try:
        await producer.start()
        async with asyncio.TaskGroup() as group:
            group.create_task(renew())
            group.create_task(sessions())
    finally:
        await producer.stop()


async def main() -> None:
    db = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=3)
    while True:
        try:
            epoch = await db.fetchval(ACQUIRE, ME, TTL_S)
            if epoch is not None:
                log("leader", lease_epoch=epoch)
                await lead(db, epoch)
        except Exception as error:  # stay alive as a standby
            log("error", error=repr(error))
        await asyncio.sleep(2)


if __name__ == "__main__":
    asyncio.run(main())
