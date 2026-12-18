"""Воркер запису: по одному незалежному споживачу на кожну чергу.

Якщо впаде один вузол, зупиниться лише його споживач, а решта чотири працюватимуть далі.
"""
import asyncio
import logging
import signal
import time
from collections import deque
from contextlib import suppress

from app import config, logs
from app.adapters.disk_spill import DiskSpill
from app.adapters.falkor_graph import FalkorGraph
from app.adapters.mongo_store import MongoNode
from app.adapters.opensearch_index import OpenSearchIndex
from app.adapters.redis_queue import Entry, StreamQueue, unpack
from app.resilience import BadData, Unavailable, retry

log = logging.getLogger("app.writer")
MESSAGES = 40   # скільки повідомлень брати з черги за раз


def merge(entries: list[Entry]) -> dict[str, list]:
    """Кілька дрібних пакетів об'єднуються в один великий запис (bulk)."""
    out: dict[str, list] = {}
    for e in entries:
        out.setdefault(e.kind, []).extend(unpack(e.raw))
    return out


class Consumer:
    def __init__(self, name: str, sink, queue: StreamQueue, spill: DiskSpill, neighbours: list[MongoNode], stop: asyncio.Event):
        self.name, self.sink, self.queue, self.spill, self.neighbours, self.stop = name, sink, queue, spill, neighbours, stop
        self.mode = "normal"
        self.written = 0
        self.last_ms = 0.0
        self.last_batch = 0
        self.recent: deque = deque(maxlen=4)
        self.backlog = spill.has(name) or bool(neighbours)   # після старту перевіряємо, чи не лишилося відкладеного
        self._restore_at = 0.0

    async def run(self) -> None:
        pending = True
        while not self.stop.is_set():
            try:
                if self.backlog and time.monotonic() >= self._restore_at and await self._alive():
                    await self._restore()
                entries = await self.queue.read(self.name, MESSAGES, pending)
                if not entries:
                    pending = False
                    continue
                if await self._deliver(entries):
                    await self.queue.ack(self.name, entries)
            except Unavailable as e:
                log.debug("%s: %s", self.name, e)
                await asyncio.sleep(0.3)
            except Exception:
                log.exception("%s: unexpected error", self.name)
                await asyncio.sleep(1)
            else:
                continue
            pending = True   # непідтверджені повідомлення прочитаємо ще раз

    async def _alive(self) -> bool:
        try:
            await self.sink.ping()
            return True
        except Unavailable:
            return False

    async def _deliver(self, entries: list[Entry]) -> bool:
        payload, n = merge(entries), sum(e.n for e in entries)
        while not self.stop.is_set():
            if self.mode != "normal" and not await self._alive():
                return await self._put_aside(entries, payload)
            started = time.perf_counter()
            try:
                await retry(lambda: self.sink.write(payload))
            except Unavailable as e:
                log.debug("%s: waiting, %s", self.name, e)
                await asyncio.sleep(0.4)   # дані лишаються в черзі, нічого не втрачено
                continue
            except BadData as e:
                log.error("%s: batch of %d rejected, moved to q:dead: %s", self.name, n, e)
                for entry in entries:
                    await self.queue.dead(self.name, entry, str(e))
                return True
            self.last_ms, self.last_batch = (time.perf_counter() - started) * 1000, n
            self.written += n
            fresh = payload.get("p") or []
            if fresh and self.neighbours:
                self.recent.append({"id": fresh[-1]["course_id"], "title": fresh[-1]["title"], "node": self.name})
            log.info("%s: saved %d in %.0f ms", self.name, n, self.last_ms)
            return True
        return False   # зупинка: не підтверджуємо, після перезапуску повідомлення прийдуть знову

    async def _put_aside(self, entries: list[Entry], payload: dict) -> bool:
        """Вибір адміністратора при переповненні: на диск або сусіднім вузлам."""
        if self.mode == "handoff" and self.neighbours:
            for i, node in enumerate(self.neighbours):
                await node.keep_for(self.name, {k: v[i::len(self.neighbours)] for k, v in payload.items()})
        else:
            await self.spill.append(self.name, entries)
        self.backlog = True
        return True

    async def _restore(self) -> None:
        """База повернулася: спершу дописуємо відкладене, потім продовжуємо чергу."""
        restored = 0
        for entry in self.spill.records(self.name):
            await retry(lambda: self.sink.write(merge([entry])))
            restored += entry.n
            if self.stop.is_set():
                return
        self.spill.remove(self.name)
        neighbour_down = False
        for node in self.neighbours:
            try:
                while moved := await node.give_back(self.sink):
                    restored += moved
                    if self.stop.is_set():
                        return
            except Unavailable:
                if not await self._alive():
                    raise
                neighbour_down = True   # сусід вимкнений: заберемо своє пізніше, а поки працюємо далі
        self.backlog = neighbour_down
        self._restore_at = time.monotonic() + 5
        if restored:
            log.info("%s: %d delayed courses restored", self.name, restored)
        if self.mode != "normal":
            await self.queue.set_mode(self.name, "normal")
            self.mode = "normal"


async def main() -> None:
    logs.setup("writer")
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)

    queue, spill = StreamQueue(config.QUEUE_URL), DiskSpill()
    nodes = [MongoNode(i, uri) for i, uri in enumerate(config.MONGO_NODES)]
    consumers = [Consumer(n.name, n, queue, spill, [m for m in nodes if m is not n], stop) for n in nodes]
    consumers += [Consumer("search", OpenSearchIndex(config.OPENSEARCH_URL), queue, spill, [], stop),
                  Consumer("graph", FalkorGraph(config.GRAPH_URL), queue, spill, [], stop)]
    tasks = [asyncio.create_task(c.run(), name=c.name) for c in consumers]
    log.info("writer started: %s", ", ".join(c.name for c in consumers))

    while not stop.is_set():
        logs.check()
        try:
            modes = await queue.modes()
            for c in consumers:
                c.mode = modes[c.name]
            await queue.put_writer_metrics({
                "at": time.time(), "log_ok": logs.ResilientFileHandler.broken_since is None,
                "sinks": {c.name: {"written": c.written, "ms": round(c.last_ms), "batch": c.last_batch, "breaker": c.sink.breaker.state,
                                   "spill_mb": spill.size_mb(c.name), "backlog": c.backlog} for c in consumers},
                "recent": [r for c in consumers for r in list(c.recent)[-2:]]})
        except Unavailable:
            pass
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=1)

    log.info("graceful shutdown: finishing current batches")
    await asyncio.wait(tasks, timeout=15)
    await asyncio.gather(queue.close(), *(c.sink.close() for c in consumers), return_exceptions=True)
    log.info("writer stopped")


if __name__ == "__main__":
    asyncio.run(main())
