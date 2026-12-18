"""Зовнішній клієнт системи: генератор курсів, фонові читання (shadow) і фонові зміни цін."""
import asyncio
import logging
import random
import signal
import time

import httpx
import orjson

from app import config, logs
from app.adapters.mongo_store import MongoCourseStore
from app.generator.catalog import CourseGenerator, catalog
from app.resilience import backoff

log = logging.getLogger("app.loadgen")


class LoadGenerator:
    def __init__(self, stop: asyncio.Event):
        self.http = httpx.AsyncClient(base_url=config.BACKEND_URL, timeout=10, limits=httpx.Limits(max_connections=64, max_keepalive_connections=64))
        self.stop, self.generator, self.store = stop, CourseGenerator(), MongoCourseStore()
        self.orders = {"allowed_rate": 0, "read_rate": 0, "update_rate": 0}
        self.ids: list[str] = []
        self.used: list[str] = []
        self.words = [s["name"] for s in catalog()["skills"]] + [t for s in catalog()["skills"] for t in s["topics"]]

    async def follow_orders(self) -> None:
        """Двічі на секунду питає бекенд, скільки курсів він зараз готовий прийняти (backpressure)."""
        while not self.stop.is_set():
            try:
                self.orders = (await self.http.get("/api/control")).raise_for_status().json()
            except httpx.HTTPError:
                self.orders = {**self.orders, "allowed_rate": 0, "read_rate": 0, "update_rate": 0}
            await asyncio.sleep(0.5)

    async def _send(self, batch: list) -> None:
        """Пакет не зникає, доки його не прийнято: повторюємо з паузою, що зростає."""
        body, attempt = orjson.dumps(batch), 0
        while True:
            try:
                reply = await self.http.post(f"{config.INGEST_URL}/ingest", content=body)
                if reply.status_code == 200:
                    return
                if reply.status_code == 422:
                    log.error("batch rejected: %s", reply.text[:300])
                    return
                log.warning("batch postponed: HTTP %d", reply.status_code)
            except httpx.HTTPError as e:
                log.warning("batch postponed: %s", type(e).__name__)
            if self.stop.is_set():
                return
            await asyncio.sleep(backoff(attempt, 0.2, 3.0) + 0.05)
            attempt += 1

    async def _paced(self, key: str, act, max_parallel: int, batch_of=lambda rate: 1) -> None:
        """Token bucket: «жетони» накопичуються зі швидкістю rate, кожна дія витрачає свою частку."""
        tokens, last, running = 0.0, time.monotonic(), set()
        while not self.stop.is_set():
            rate, now = self.orders[key], time.monotonic()
            size = batch_of(rate)
            tokens = min(tokens + (now - last) * rate, max(rate * 0.5, size)) if rate else 0.0
            last = now
            while rate and tokens >= size and len(running) < max_parallel:
                tokens -= size
                task = asyncio.create_task(act(size))
                running.add(task)
                task.add_done_callback(running.discard)
                await asyncio.sleep(0)
            await asyncio.sleep(0.02)
        await asyncio.gather(*running, return_exceptions=True)

    async def write(self, size: int) -> None:
        await self._send(self.generator.batch(size))

    async def refresh_ids(self) -> None:
        while not self.stop.is_set():
            if self.orders["read_rate"] or self.orders["update_rate"]:
                try:
                    self.ids = await self.store.sample_ids()
                    random.shuffle(self.ids)
                except Exception as e:
                    log.debug("sample failed: %s", e)
            await asyncio.sleep(2)

    def _next_id(self) -> str | None:
        """Не більше 20% повторів: вісім із десяти читань беруть курс, якого ще не питали."""
        if self.used and (random.random() < 0.18 or not self.ids):
            return random.choice(self.used)
        if not self.ids:
            return None
        self.used = [*self.used[-500:], self.ids.pop()]
        return self.used[-1]

    async def read(self, _: int) -> None:
        try:
            if random.random() < 0.7:
                if course_id := self._next_id():
                    await self.http.get(f"/api/courses/{course_id}")
            else:
                query = " ".join(random.sample(self.words, random.choice((1, 1, 2))))
                await self.http.get("/api/search", params={"q": query, "shadow": True, "price_max": random.randrange(20, 200)})
        except httpx.HTTPError as e:
            log.debug("read failed: %s", type(e).__name__)

    async def update(self, _: int) -> None:
        if course_id := self._next_id():
            try:
                await self.http.patch(f"/api/courses/{course_id}/price", json={"price_usd": random.randint(9, 199) + 0.49})
            except httpx.HTTPError as e:
                log.debug("update failed: %s", type(e).__name__)


async def main() -> None:
    logs.setup("loadgen")
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    g = LoadGenerator(stop)
    log.info("load generator started")
    await asyncio.gather(g.follow_orders(), g.refresh_ids(),
                         g._paced("allowed_rate", g.write, 6, lambda rate: max(1, min(250, round(rate / 10)))),
                         g._paced("read_rate", g.read, 48), g._paced("update_rate", g.update, 16))
    await g.http.aclose()
    await g.store.close()
    log.info("load generator stopped")


if __name__ == "__main__":
    asyncio.run(main())
