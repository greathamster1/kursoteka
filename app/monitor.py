"""Щосекундна статистика. Кількість записаних курсів береться з самих баз, а не з лічильників програми."""
import asyncio
import json
import logging
import time
from collections import deque

from app import logs
from app.config import NODES, QUEUE_LIMIT, QUEUE_TITLES, QUEUES, VAR
from app.resilience import Unavailable, allowed_rate

log = logging.getLogger("app.monitor")
ALERT_AT = 0.9   # частка заповнення, з якої просимо адміністратора обрати дію


class Control:
    """Положення повзунків. Зберігаються у файл, щоб пережити перезапуск."""

    def __init__(self):
        self.file = VAR / "control.json"
        self.values = {"write_rate": 0, "read_rate": 0, "update_rate": 0, "queue_limit": QUEUE_LIMIT}
        try:
            self.values |= json.loads(self.file.read_text())
        except (OSError, ValueError):
            pass

    def update(self, changes: dict) -> None:
        self.values |= changes
        log.info("settings changed: %s", changes)
        try:
            self.file.parent.mkdir(parents=True, exist_ok=True)
            self.file.write_text(json.dumps(self.values))
        except OSError as e:
            log.warning("settings are kept in memory only: %s", e)


def percentile(values: list[float], share: float) -> float:
    return round(sorted(values)[min(len(values) - 1, int(len(values) * share))], 1) if values else 0.0


class Monitor:
    def __init__(self, store, index, graph, cache, queue, search, control: Control):
        self.store, self.index, self.graph, self.cache, self.queue, self.search, self.control = store, index, graph, cache, queue, search, control
        self.updated = 0
        self.latency = {"search": deque(maxlen=4000), "card": deque(maxlen=4000)}
        self.snapshot: dict = {}
        self.history: deque[dict] = deque(maxlen=180)
        self.sizes: dict[str, int] = {}
        self.modes: dict[str, str] = {}
        self._counts = {n: {"primary": 0, "replica": 0, "handoff": 0} for n in NODES}
        self._prev: dict = {}
        self._tick = asyncio.Event()
        self._log_at = 0.0
        self._busy = False

    def seen(self, kind: str, started: float) -> None:
        now = time.perf_counter()
        self.latency[kind].append((now, (now - started) * 1000))

    # --- backpressure ---------------------------------------------------------
    def fill(self) -> float:
        return max(self.sizes.values(), default=0) / self.control.values["queue_limit"]

    def orders(self) -> dict:
        """Що зараз дозволено генератору: задана швидкість з урахуванням заповнення черг."""
        v = self.control.values
        return {**v, "allowed_rate": round(allowed_rate(v["write_rate"], self.fill())), "fill": round(self.fill(), 3)}

    # --- збір -----------------------------------------------------------------
    async def run(self) -> None:
        while True:
            started = time.monotonic()
            logs.check()
            try:
                await self._collect()
            except Exception:
                log.exception("statistics failed")
            self._tick.set()
            self._tick = asyncio.Event()
            await asyncio.sleep(max(0.05, 1 - (time.monotonic() - started)))

    async def verify_counters(self) -> None:
        """Точний підрахунок після запуску або повернення вузла, щойно запис стихне."""
        while True:
            await asyncio.sleep(1)
            if self._busy or any(self.sizes.values()):
                continue
            for node in self.store.nodes:
                if node.unsure:
                    try:
                        await asyncio.wait_for(node.recount(), 60)
                    except Exception as e:
                        log.debug("recount of %s postponed: %s", node.name, type(e).__name__)

    async def next_tick(self) -> None:
        await self._tick.wait()

    async def _collect(self) -> None:
        now = time.monotonic()   # момент запиту, а не відповіді: недоступний вузол не має спотворювати швидкість
        results = await asyncio.gather(*(n.counts() for n in self.store.nodes), self.index.count(), self.graph.count(),
                                       self.queue.overview(), self.cache.ping(), return_exceptions=True)
        for r in results:
            if isinstance(r, Exception) and not isinstance(r, Unavailable):
                raise r
        nodes, (found, in_graph, queue, cache) = results[:len(NODES)], results[len(NODES):]
        ok = lambda r: not isinstance(r, Exception)   # noqa: E731
        for name, r in zip(NODES, nodes):
            if ok(r):
                self._counts[name] = r
        if ok(queue):
            self.sizes, self.modes = queue["sizes"], queue["modes"]
        writer = queue["writer"] if ok(queue) else None
        sinks = (writer or {}).get("sinks", {})
        totals = {"accepted": queue["accepted"] if ok(queue) else self._prev.get("accepted", 0), "updated": self.updated, "search_docs": found if ok(found) else self._prev.get("search_docs", 0),
                  "graph_docs": in_graph if ok(in_graph) else self._prev.get("graph_docs", 0),
                  **{f"{n}": c["primary"] + c["replica"] for n, c in self._counts.items()},
                  "saved": sum(c["primary"] for c in self._counts.values())}
        span = now - self._prev.get("now", now - 1)
        rate = {k: max(0, round((v - self._prev.get(k, v)) / span)) for k, v in totals.items()}
        self._prev = {**totals, "now": now}
        self._busy = rate["saved"] > 0
        limit = self.control.values["queue_limit"]
        queues = [{"name": q, "title": QUEUE_TITLES[q], "size": self.sizes.get(q, 0), "fill": round(self.sizes.get(q, 0) / limit, 3),
                   "mode": self.modes.get(q, "normal"), "ms": sinks.get(q, {}).get("ms", 0), "batch": sinks.get(q, {}).get("batch", 0),
                   "breaker": sinks.get(q, {}).get("breaker", "unknown"), "spill_mb": sinks.get(q, {}).get("spill_mb", 0)} for q in QUEUES]
        stats = {}
        border = time.perf_counter() - 10
        for kind, window in self.latency.items():
            recent = [ms for at, ms in window if at > border]
            stats[kind] = {"rps": round(len(recent) / 10, 1), "p50": percentile(recent, 0.5), "p95": percentile(recent, 0.95)}
        c = self.cache
        self.snapshot = {
            "at": time.time(), "control": self.orders(), "totals": totals, "rate": rate,
            "nodes": [{"name": n, "title": QUEUE_TITLES[n], "up": ok(r), **self._counts[n], "rate": rate[n] if ok(r) else 0} for n, r in zip(NODES, nodes)],
            "services": [{"name": "search", "title": "Пошук", "tech": "OpenSearch", "up": ok(found)}, {"name": "graph", "title": "Рекомендації", "tech": "FalkorDB", "up": ok(in_graph)},
                         {"name": "queue", "title": "Черга", "tech": "Redis Streams", "up": ok(queue)}, {"name": "cache", "title": "Кеш", "tech": "Redis", "up": ok(cache)},
                         {"name": "writer", "title": "Воркер запису", "tech": "Python", "up": writer is not None},
                         {"name": "log", "title": "Журнал на диску", "tech": "файл", "up": logs.ResilientFileHandler.broken_since is None and (writer or {}).get("log_ok", True)}],
            "queues": queues, "queue_memory_mb": queue["memory_mb"] if ok(queue) else None, "dead": queue["dead"] if ok(queue) else None,
            "alerts": [{"queue": q["name"], "title": q["title"], "fill": q["fill"], "can_handoff": q["name"] in NODES}
                       for q in queues if q["fill"] >= ALERT_AT and q["mode"] == "normal"],
            "reads": stats, "cache": {"hits": c.hits, "misses": c.misses, "bypassed": c.bypassed},
            "searches": list(self.search.recent)[:12], "written": (writer or {}).get("recent", []),
        }
        self.history.append({"at": self.snapshot["at"], "saved": rate["saved"], "target": self.orders()["write_rate"],
                             **{n["name"]: n["rate"] for n in self.snapshot["nodes"]}, **{f"q_{q['name']}": q["size"] for q in queues}})
        if now - self._log_at > 60:
            self._log_at = now
            log.info("total=%d rate=%d/s queues=%s search p95=%.0f ms", totals["saved"], rate["saved"], self.sizes, stats["search"]["p95"])
        for alert in self.snapshot["alerts"]:
            log.warning("queue %s is %.0f%% full: administrator's decision needed", alert["queue"], alert["fill"] * 100)
