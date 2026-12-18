"""Консольні інструменти: docker compose run --rm tools КОМАНДА

  status                 скільки документів на кожному вузлі та в чергах
  purge --year 2015      видалити курси одного року з усіх баз
  purge --all            видалити всі дані
  repair                 звірити копії шардів і дописати відсутні курси
  journal off | on       зробити журнал на диску недоступним / повернути (для демонстрації)
"""
import argparse
import asyncio
import logging
import shutil

from pymongo import AsyncMongoClient

from app import config, logs
from app.adapters.falkor_graph import FalkorGraph
from app.adapters.mongo_store import MongoCourseStore
from app.adapters.opensearch_index import INDEX, OpenSearchIndex
from app.adapters.redis_cache import RedisCache
from app.adapters.redis_queue import StreamQueue
from app.resilience import Unavailable

log = logging.getLogger("app.tools")


async def status(store: MongoCourseStore, queue: StreamQueue) -> None:
    print(f"{'вузол':8}{'свій шард':>12}{'копія':>12}{'для сусідів':>13}")
    for node in store.nodes:
        try:
            await node.ping()
            c = [await node.db[name].count_documents({}) for name in ("courses", "replicas", "handoff")]
            print(f"{node.name:8}{c[0]:>12}{c[1]:>12}{c[2]:>13}")
        except Unavailable:
            print(f"{node.name:8}{'вимкнено':>12}")
    try:
        print("черги:", await queue.sizes())
    except Unavailable:
        print("черги: недоступні")


async def purge(store: MongoCourseStore, queue: StreamQueue, year: int | None) -> None:
    """Часткове видалення йде за полем published_year; повне прибирає колекції та індекс цілком."""
    search, graph, cache = OpenSearchIndex(config.OPENSEARCH_URL), FalkorGraph(config.GRAPH_URL), RedisCache(config.CACHE_URL)
    removed = 0
    for node, uri in zip(store.nodes, config.MONGO_NODES):
        slow = AsyncMongoClient(uri, socketTimeoutMS=900_000)     # видалення мільйона документів триває хвилини
        db = slow.kursoteka
        if year:
            removed += (await db.courses.delete_many({"published_year": year})).deleted_count
            await db.replicas.delete_many({"published_year": year})
        else:
            removed += await db.courses.count_documents({})
            await db.courses.drop()
            await db.replicas.drop()
            await node.prepare()                                  # порожні колекції з індексами
        await slow.close()
        print(f"{node.name}: готово", flush=True)
    if year:
        await search.es.delete_by_query(index=INDEX, body={"query": {"term": {"published_year": year}}},
                                        params={"conflicts": "proceed", "refresh": "true"}, request_timeout=900)
        await graph.graph.query("MATCH (c:`Курс` {year: $year}) DELETE c", {"year": year})
    else:
        await search.es.indices.delete(index=INDEX, params={"ignore_unavailable": "true"})
        await search.prepare()
        await graph.graph.query("MATCH (c:`Курс`) DELETE c")
        await queue.call(lambda: queue.r.set("accepted", 0))
    await cache.clear()
    print(f"видалено курсів: {removed}")
    await asyncio.gather(search.close(), graph.close(), cache.close())


async def repair(store: MongoCourseStore) -> None:
    """Звірка копій (anti-entropy): обидві колекції читаються за зростанням _id і порівнюються, як два відсортовані списки."""
    for shard in range(store.ring.shards):
        a = store.nodes[store.ring.primary_node(shard)].db.courses
        b = store.nodes[store.ring.replica_node(shard)].db.replicas
        fixed = 0
        for source, target in ((a, b), (b, a)):
            left, right = source.find({}, {"_id": 1}).sort("_id", 1).batch_size(10_000), target.find({}, {"_id": 1}).sort("_id", 1).batch_size(10_000)
            missing, r = [], await anext(right, None)
            async for l in left:
                while r and r["_id"] < l["_id"]:
                    r = await anext(right, None)
                if not r or r["_id"] != l["_id"]:
                    missing.append(l["_id"])
            for i in range(0, len(missing), 1000):
                docs = await source.find({"_id": {"$in": missing[i:i + 1000]}}).to_list()
                await target.insert_many(docs, ordered=False)
            fixed += len(missing)
        print(f"шард {shard + 1}: дописано {fixed}")


def journal(state: str) -> None:
    folder, off = config.VAR / "logs", config.VAR / "logs.off"
    if state == "off" and folder.is_dir():
        folder.rename(off)
        folder.touch()          # на місці теки — файл, тож писати журнал нікуди
    elif state == "on" and off.is_dir():
        folder.unlink() if folder.is_file() else shutil.rmtree(folder, ignore_errors=True)
        off.rename(folder)
    print(f"журнал на диску: {'вимкнено' if state == 'off' else 'увімкнено'}")


async def main() -> None:
    p = argparse.ArgumentParser(prog="tools", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("status"); sub.add_parser("repair")
    what = sub.add_parser("purge").add_mutually_exclusive_group(required=True)
    what.add_argument("--all", action="store_true"); what.add_argument("--year", type=int)
    sub.add_parser("journal").add_argument("state", choices=["off", "on"])
    args = p.parse_args()
    if args.command == "journal":
        return journal(args.state)
    logs.setup("tools")
    store, queue = MongoCourseStore(), StreamQueue(config.QUEUE_URL)
    if args.command == "status":
        await status(store, queue)
    elif args.command == "purge":
        await purge(store, queue, args.year)
    else:
        await repair(store)
    await store.close(); await queue.close()


if __name__ == "__main__":
    asyncio.run(main())
