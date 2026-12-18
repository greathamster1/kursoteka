"""Пропускна здатність кожного шару окремо: docker compose run --rm bench bench.components

Повзунки навантаження мають стояти на нулі, а в базі вже мають бути курси.
Результат: var/bench/components.json
"""
import asyncio
import json
import random
import time

import httpx
import orjson

from app import config
from app.adapters.falkor_graph import FalkorGraph, to_graph_row
from app.adapters.mongo_store import MongoCourseStore, MongoNode
from app.adapters.opensearch_index import OpenSearchIndex
from app.adapters.redis_cache import RedisCache
from app.generator.catalog import CourseGenerator, catalog

SECONDS = 8
words = [s["name"] for s in catalog()["skills"]] + [t for s in catalog()["skills"] for t in s["topics"]]


async def hammer(act, parallel: int, weight: int = 1) -> dict:
    """Скільки операцій за секунду витримує шар, якщо parallel клієнтів б'ють без пауз."""
    times, stop = [], time.perf_counter() + SECONDS

    async def client():
        while time.perf_counter() < stop:
            t = time.perf_counter()
            await act()
            times.append((time.perf_counter() - t) * 1000)
    await act()
    started = time.perf_counter()
    await asyncio.gather(*(client() for _ in range(parallel)))
    span = time.perf_counter() - started
    times.sort()
    return {"per_second": round(len(times) * weight / span), "p50_ms": round(times[len(times) // 2], 2), "p95_ms": round(times[int(len(times) * .95)], 2), "parallel": parallel}


async def main() -> None:
    store, index, graph, cache = MongoCourseStore(), OpenSearchIndex(config.OPENSEARCH_URL), FalkorGraph(config.GRAPH_URL), RedisCache(config.CACHE_URL)
    http = httpx.AsyncClient(base_url=config.BACKEND_URL, timeout=20, limits=httpx.Limits(max_connections=64, max_keepalive_connections=64))
    generator, ids = CourseGenerator(), await store.sample_ids(2000)
    out = {}

    async def note(name, act, parallel, weight=1):
        out[name] = await hammer(act, parallel, weight)
        print(f"{name:48}{out[name]}", flush=True)

    # --- читання ---
    await cache.r.set("bench", orjson.dumps(await index.search("docker", {}, "relevance", 0, 12)), ex=600)
    await note("Кеш Redis: готовий результат пошуку", lambda: cache.get("bench"), 32)
    await note("MongoDB: картка за ключем", lambda: store.get(random.choice(ids)), 32)
    unique = lambda: index.search(" ".join(random.sample(words, 2)), {"price_max": random.uniform(20, 200)}, "relevance", 0, 12)   # noqa: E731
    await note("OpenSearch: унікальний запит без кешу", unique, 8)
    await note("FalkorDB: схожі курси", lambda: graph.similar("x", random.sample([s["name"] for s in catalog()["skills"]], 3), 6), 4)
    await note("Бекенд: картка через HTTP", lambda: http.get(f"/api/courses/{random.choice(ids)}"), 16)
    await note("Бекенд: пошук через HTTP, з кешу", lambda: http.get("/api/search?q=docker&shadow=true"), 16)

    # --- запис (в окремі колекції, щоб не псувати дані) ---
    started, made = time.perf_counter(), 0
    while time.perf_counter() - started < 3:
        generator.batch(100); made += 100
    out["Генератор: створення курсів"] = {"per_second": round(made / (time.perf_counter() - started))}
    nodes = [MongoNode(i, uri) for i, uri in enumerate(config.MONGO_NODES)]
    for n in nodes:
        n.db = n.client.kursoteka_bench
        await n.prepare()

    async def one_node():
        await random.choice(nodes).write({"p": generator.batch(250)})
    await note("MongoDB: запис, 3 вузли, без копій", one_node, 6, 250)

    spare = OpenSearchIndex(config.OPENSEARCH_URL, "bench")

    async def bulk():
        await spare.write({"p": generator.batch(250)})
    await note("OpenSearch: індексація", bulk, 2, 250)

    rows = [r for c in generator.batch(40000) if (r := to_graph_row(c))]
    bench_graph = graph.db.select_graph("bench")
    graph.graph = bench_graph
    graph._ready = False

    async def to_graph():
        for r in (part := random.sample(rows, 50)):
            r["id"] = generator.next_id()
        await graph.write({"p": part})
    await note("FalkorDB: запис курсів у граф", to_graph, 1, 50)
    await bench_graph.delete()
    await spare.es.indices.delete(index="bench")
    await spare.close()
    for n in nodes:
        await n.client.drop_database("kursoteka_bench")
        await n.close()
    folder = config.VAR / "bench"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "components.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    await asyncio.gather(store.close(), index.close(), graph.close(), cache.close(), http.aclose())


if __name__ == "__main__":
    asyncio.run(main())
