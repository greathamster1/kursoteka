"""Черги перед базами: Redis Streams, окремий потік на кожну базу.

Повідомлення = вид даних + стиснений список. Види:
  p  — нові курси, основна копія;   r  — нові курси, копія для сусіднього вузла;
  pu — зміни для основної копії;    ru — зміни для копії.

Повідомлення зникає з черги лише після підтвердження запису (XACK + XDEL),
тому відключення бази чи перезапуск воркера не губить даних.
"""
import logging
import zlib
from typing import NamedTuple

import orjson
import redis.asyncio as redis
from redis.backoff import NoBackoff
from redis.exceptions import ResponseError
from redis.asyncio.retry import Retry

from app.config import QUEUE_LIMIT, QUEUES
from app.resilience import CircuitBreaker

log = logging.getLogger("db.queue")
GROUP = "writer"
DATA, COUNT, KIND = b"z", b"n", b"k"


class Entry(NamedTuple):
    id: bytes
    kind: str
    raw: bytes
    n: int



# Підтвердження: видаляємо повідомлення і зменшуємо лічильник курсів однією атомарною операцією.
ACK = """
redis.call('XACK', KEYS[1], ARGV[1], unpack(ARGV, 3))
if redis.call('XDEL', KEYS[1], unpack(ARGV, 3)) > 0 then redis.call('DECRBY', KEYS[2], ARGV[2]) end
"""
CLEAR = """
redis.call('XTRIM', KEYS[1], 'MAXLEN', 0)
local n = redis.call('GET', KEYS[2]); redis.call('SET', KEYS[2], 0); return tonumber(n or 0)
"""


def pack(items: list[dict]) -> bytes:
    return zlib.compress(orjson.dumps(items), 1)


def unpack(raw: bytes) -> list[dict]:
    return orjson.loads(zlib.decompress(raw))


def connect(url: str) -> redis.Redis:
    return redis.from_url(url, socket_timeout=3, socket_connect_timeout=1, retry=Retry(NoBackoff(), 0), health_check_interval=0)


class StreamQueue:
    def __init__(self, url: str):
        self.r = connect(url)
        self.breaker = CircuitBreaker("queue", threshold=2, pause=1.0)

    async def call(self, action, timeout: float = 3.5):
        return await self.breaker.call(action, timeout)

    async def publish(self, messages: list[tuple[str, str, bytes, int]], accepted: int = 0) -> None:
        """Усі черги отримують пакет в одній транзакції MULTI/EXEC: або всі, або жодна."""
        async def action():
            async with self.r.pipeline(transaction=True) as pipe:
                for name, kind, raw, n in messages:
                    pipe.xadd(f"q:{name}", {KIND: kind, DATA: raw, COUNT: n})
                    pipe.incrby(f"len:{name}", n)
                pipe.incrby("accepted", accepted)
                await pipe.execute()
        await self.call(action)

    async def ensure_groups(self) -> None:
        for name in QUEUES:
            try:
                await self.r.xgroup_create(f"q:{name}", GROUP, id="0", mkstream=True)
            except ResponseError as e:
                if "BUSYGROUP" not in str(e):
                    raise

    async def read(self, name: str, count: int, pending: bool) -> list[Entry]:
        """pending=True повертає повідомлення, які воркер узяв до перезапуску, але не підтвердив."""
        async def action():
            try:
                reply = await self.r.xreadgroup(GROUP, name, {f"q:{name}": "0" if pending else ">"}, count=count,
                                                block=None if pending else 500)
            except ResponseError as e:
                if "NOGROUP" not in str(e):
                    raise
                await self.ensure_groups()
                return []
            entries = next(iter(reply.values()))[0] if isinstance(reply, dict) and reply else (reply[0][1] if reply else [])
            return [Entry(i, f[KIND].decode(), f[DATA], int(f[COUNT])) for i, f in entries if f]
        return await self.call(action)

    async def ack(self, name: str, entries: list[Entry]) -> None:
        async def action():
            async with self.r.pipeline(transaction=False) as pipe:
                for e in entries:
                    pipe.eval(ACK, 2, f"q:{name}", f"len:{name}", GROUP, e.n, e.id)
                await pipe.execute()
        await self.call(action)

    async def clear(self, name: str) -> int:
        dropped = await self.call(lambda: self.r.eval(CLEAR, 2, f"q:{name}", f"len:{name}"))
        log.warning("queue %s cleared by administrator: %d courses dropped", name, dropped)
        return dropped

    async def dead(self, name: str, entry: Entry, reason: str) -> None:
        await self.call(lambda: self.r.xadd("q:dead", {b"queue": name, b"reason": reason[:300], KIND: entry.kind, DATA: entry.raw}, maxlen=1000))

    async def set_mode(self, name: str, mode: str) -> None:
        await self.call(lambda: self.r.hset("modes", name, mode))

    async def modes(self) -> dict[str, str]:
        raw = await self.call(lambda: self.r.hgetall("modes"))
        return {q: raw.get(q.encode(), b"normal").decode() for q in QUEUES}

    async def sizes(self) -> dict[str, int]:
        values = await self.call(lambda: self.r.mget([f"len:{q}" for q in QUEUES]))
        return {q: max(0, int(v or 0)) for q, v in zip(QUEUES, values)}

    async def limit(self) -> int:
        return int(await self.call(lambda: self.r.get("limit")) or QUEUE_LIMIT)

    async def set_limit(self, value: int) -> None:
        await self.call(lambda: self.r.set("limit", value))

    async def put_writer_metrics(self, metrics: dict) -> None:
        await self.call(lambda: self.r.set("writer", orjson.dumps(metrics), ex=5))

    async def overview(self) -> dict:
        """Один запит замість чотирьох: розміри, режими, метрики воркера, пам'ять."""
        async def action():
            async with self.r.pipeline(transaction=False) as p:
                p.mget([f"len:{q}" for q in QUEUES]); p.hgetall("modes"); p.get("writer"); p.xlen("q:dead"); p.get("accepted"); p.info("memory")
                return await p.execute()
        sizes, modes, writer, dead, accepted, memory = await self.call(action)
        return {"sizes": {q: max(0, int(v or 0)) for q, v in zip(QUEUES, sizes)},
                "modes": {q: modes.get(q.encode(), b"normal").decode() for q in QUEUES},
                "writer": orjson.loads(writer) if writer else None, "dead": dead, "accepted": int(accepted or 0),
                "memory_mb": round(memory["used_memory"] / 1048576)}

    async def close(self) -> None:
        await self.r.aclose()


