"""Однакові дані на 1 шард і на 3 шарди, без копій і з копіями: docker compose run --rm bench bench.shards

Курси створюються заздалегідь, тому вимірюється лише MongoDB. Результат: var/bench/shards.json
"""
import asyncio
import json
import time

from app import config
from app.adapters.mongo_store import MongoNode
from app.domain.ring import HashRing
from app.generator.catalog import CourseGenerator

TOTAL, BATCH = 60_000, 500


async def run(courses: list, shards: int, copies: int) -> float:
    nodes = [MongoNode(i, config.MONGO_NODES[i]) for i in range(shards)]
    for n in nodes:
        await n.client.drop_database("kursoteka_bench")
        n.db = n.client.kursoteka_bench
        await n.prepare()
    ring = HashRing(shards)
    work: list[list[dict]] = [[] for _ in nodes]
    for i in range(0, len(courses), BATCH):
        parts = [{"p": [], "r": []} for _ in nodes]
        for c in courses[i:i + BATCH]:
            s = ring.shard(c["course_id"])
            parts[s]["p"].append(c)
            if copies == 2:
                parts[ring.replica_node(s)]["r"].append(c)
        for node_work, part in zip(work, parts):
            node_work.append(part)

    async def feed(node, parts):
        for part in parts:
            await node.write(part)
    started = time.perf_counter()
    await asyncio.gather(*(feed(n, w) for n, w in zip(nodes, work)))
    speed = len(courses) / (time.perf_counter() - started)
    for n in nodes:
        await n.client.drop_database("kursoteka_bench")
        await n.close()
    return speed


async def main() -> None:
    courses, out = CourseGenerator(seed=24).batch(TOTAL), []
    for shards, copies in ((1, 1), (3, 1), (3, 2)):
        speeds = [await run(courses, shards, copies) for _ in range(3)]
        out.append({"shards": shards, "copies": copies, "per_second": round(sorted(speeds)[1]), "runs": [round(s) for s in speeds]})
        print(out[-1], flush=True)
    (config.VAR / "bench").mkdir(parents=True, exist_ok=True)
    (config.VAR / "bench" / "shards.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    asyncio.run(main())
