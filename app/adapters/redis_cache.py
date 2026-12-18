"""Redis як кеш (cache-aside). Кеш ніколи не є обов'язковим: без нього запит просто йде в базу."""
import logging
import random
from typing import Any

import orjson

from app.adapters.redis_queue import connect
from app.resilience import CircuitBreaker, Unavailable

log = logging.getLogger("db.cache")


class RedisCache:
    def __init__(self, url: str):
        self.r = connect(url)
        self.breaker = CircuitBreaker("cache", threshold=2, pause=2.0)
        self.hits = self.misses = self.bypassed = 0

    async def get(self, key: str) -> Any | None:
        try:
            raw = await self.breaker.call(lambda: self.r.get(key), 0.25)
        except Unavailable:
            self.bypassed += 1
            return None
        if raw is None:
            self.misses += 1
            return None
        self.hits += 1
        return orjson.loads(raw)

    async def set(self, key: str, value: Any, ttl: int) -> None:
        # Час життя трохи випадковий, щоб популярні ключі не зникали всі в одну мить (cache stampede).
        try:
            await self.breaker.call(lambda: self.r.set(key, orjson.dumps(value), ex=int(ttl * random.uniform(0.9, 1.1)) or 1), 0.25)
        except Unavailable:
            pass

    async def ping(self) -> None:
        await self.breaker.call(lambda: self.r.ping(), 0.5)

    async def clear(self) -> None:
        await self.breaker.call(lambda: self.r.flushdb(), 2.0)

    async def close(self) -> None:
        await self.r.aclose()
