"""MongoDB: три незалежні вузли, розподіл між ними виконує власне кільце хешування.

На кожному вузлі дві однакові за будовою колекції:
  courses   — свій шард (основна копія);
  replicas  — копія шарду попереднього вузла.
Тому після відключення будь-якого одного вузла всі дані залишаються доступними.
"""
import asyncio
import heapq
import logging
import time

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, ReplaceOne, UpdateOne
from pymongo.errors import BulkWriteError, DuplicateKeyError, ExecutionTimeout

from app.config import MONGO_NODES, NODES
from app.domain.models import Course
from app.domain.ring import HashRing
from app.generator.catalog import catalog
from app.resilience import BadData, CircuitBreaker, Unavailable

log = logging.getLogger("db.mongo")
CARD = {"title": 1, "category": 1, "skills": 1, "level": 1, "language": 1, "price_usd": 1, "duration_hours": 1,
        "rating": 1, "students_count": 1, "published_year": 1, "instructor": 1, "platform": 1}
SORTS = {"rating": ("rating", -1), "price_desc": ("price_usd", -1), "price_asc": ("price_usd", 1)}
COUNT_CAP = 300      # далі рахувати дорого: показуємо «стільки або більше»
FILTERS_AT_ONCE = 4    # bulkhead: запасний шлях не має права з'їсти всю MongoDB


async def unless_slow(query, otherwise):
    """Повільний запит — не відмова вузла: повертаємо запасне значення, щоб запобіжник не відкрився даремно."""
    try:
        return await query
    except ExecutionTimeout:
        return otherwise


def outward(doc: dict) -> dict:
    doc["course_id"] = doc.pop("_id")
    return doc


class MongoNode:
    def __init__(self, index: int, uri: str):
        self.index, self.name = index, NODES[index]
        self.client = AsyncMongoClient(uri, serverSelectionTimeoutMS=1000, connectTimeoutMS=1000, socketTimeoutMS=15000, w=1, journal=True)
        self.db = self.client.kursoteka
        self.breaker = CircuitBreaker(self.name)
        self._ready = False
        self.unsure = True                              # чи треба перевірити лічильники точним підрахунком
        self._correction = {"courses": 0, "replicas": 0}

    async def call(self, action, timeout: float = 3.0, what: str = ""):
        started = time.perf_counter()
        try:
            return await self.breaker.call(action, timeout)
        finally:
            log.debug("%s %s %.1f ms", self.name, what, (time.perf_counter() - started) * 1000)

    async def ping(self) -> None:
        await self.call(lambda: self.client.admin.command("ping"), 1.5, "ping")

    async def prepare(self) -> None:
        """Індекси та довідники. Довідники малі, тому повністю лежать на кожному вузлі.

        Кожен зайвий індекс сповільнює запис: його сторінки мають поміститися в кеш MongoDB.
        """
        if self._ready:
            return
        for collection in (self.db.courses, self.db.replicas):
            await collection.create_index([("instructor.id", ASCENDING), ("title", ASCENDING)])
            await collection.create_index([("rating", DESCENDING)])
            await collection.create_index([("price_usd", DESCENDING)])
        await self.db.handoff.create_index([("target", ASCENDING), ("at", ASCENDING)])
        if await self.db.instructors.estimated_document_count() == 0:
            await self.db.instructors.bulk_write([ReplaceOne({"_id": i["_id"]}, i, upsert=True) for i in catalog()["instructors"]], ordered=False)
        self._ready = True

    # --- запис -------------------------------------------------------------
    async def _insert(self, collection: str, docs: list[dict]) -> None:
        if not docs:
            return
        rows = [{"_id": d["course_id"], **{k: v for k, v in d.items() if k != "course_id"}} for d in docs]
        try:
            await self.db[collection].insert_many(rows, ordered=False)
        except BulkWriteError as e:
            # Код 11000 = такий курс уже записано раніше (повторна доставка). Це не помилка.
            real = [w for w in e.details["writeErrors"] if w["code"] != 11000]
            if real:
                raise BadData(real[0]["errmsg"]) from e

    async def _update(self, collection: str, updates: list[dict]) -> None:
        if updates:
            await self.db[collection].bulk_write(
                [UpdateOne({"_id": u["course_id"], "updated_at": {"$not": {"$gte": u["at"]}}},
                           {"$set": {**u["set"], "updated_at": u["at"]}}) for u in updates], ordered=True)

    async def write(self, payload: dict) -> None:
        """payload: p — основні копії, r — копії сусіда, pu/ru — зміни. Повторний запис безпечний."""
        async def action():
            await self.prepare()
            await asyncio.gather(self._insert("courses", payload.get("p", [])), self._insert("replicas", payload.get("r", [])))
            await asyncio.gather(self._update("courses", payload.get("pu", [])), self._update("replicas", payload.get("ru", [])))
        await self.call(action, 15.0, f"write {len(payload.get('p', []))}+{len(payload.get('r', []))}")

    # --- тимчасове зберігання чужих даних (hinted handoff) --------------------
    async def keep_for(self, target: str, payload: dict) -> None:
        now = time.time()
        rows = [{"_id": f"{kind}:{item['course_id']}:{item.get('at', '')}", "target": target, "kind": kind, "at": now + i * 1e-6, "item": item}
                for kind in ("p", "r", "pu", "ru") for i, item in enumerate(payload.get(kind, []))]

        async def action():
            try:
                await self.db.handoff.insert_many(rows, ordered=False)
            except (BulkWriteError, DuplicateKeyError) as e:
                if isinstance(e, BulkWriteError) and any(w["code"] != 11000 for w in e.details["writeErrors"]):
                    raise
        if rows:
            await self.call(action, 15.0, f"handoff for {target} {len(rows)}")

    async def give_back(self, target: "MongoNode", limit: int = 1000) -> int:
        rows = await self.call(lambda: self.db.handoff.find({"target": target.name}).sort("at", 1).limit(limit).to_list(), 10.0, "handoff read")
        if rows:
            await target.write({kind: [r["item"] for r in rows if r["kind"] == kind] for kind in ("p", "r", "pu", "ru")})
            await self.call(lambda: self.db.handoff.delete_many({"_id": {"$in": [r["_id"] for r in rows]}}), 10.0, "handoff delete")
        return len(rows)

    # --- статистика -----------------------------------------------------------
    async def counts(self) -> dict:
        """Швидкий лічильник MongoDB: не читає документи, тому його можна питати щосекунди."""
        async def action():
            p, r, h = await asyncio.gather(*(self.db[c].estimated_document_count() for c in ("courses", "replicas", "handoff")))
            return {"primary": p + self._correction["courses"], "replica": r + self._correction["replicas"], "handoff": h}
        try:
            return await self.call(action, 0.7, "counts")
        except Unavailable:
            self.unsure = True
            raise

    async def recount(self) -> None:
        """Після аварійного вимкнення швидкий лічильник бреше: MongoDB зберігає його лише раз на хвилину.

        Рахуємо документи по-справжньому й запам'ятовуємо поправку. Якщо під час підрахунку хтось писав,
        результат відкидаємо: під записом два числа завжди трохи різняться.
        """
        correction = {}
        for name in self._correction:
            before = await self.db[name].estimated_document_count()
            exact = await self.db[name].count_documents({})
            if before != await self.db[name].estimated_document_count():
                return
            correction[name] = exact - before
        self._correction, self.unsure = correction, False
        log.info("%s recounted, correction: %s", self.name, correction)

    async def close(self) -> None:
        await self.client.close()


class MongoCourseStore:
    """Читання: спершу основний вузол шарду, а якщо він недоступний — сусід із копією."""

    def __init__(self, uris: list[str] = MONGO_NODES):
        self.nodes = [MongoNode(i, uri) for i, uri in enumerate(uris)]
        self.ring = HashRing(len(uris))
        self._filters = 0

    async def _from_shard(self, shard: int, read, timeout: float = 2.0, what: str = "read"):
        primary, replica = self.nodes[self.ring.primary_node(shard)], self.nodes[self.ring.replica_node(shard)]
        try:
            return await primary.call(lambda: read(primary.db.courses), timeout, what), primary.name, False
        except Unavailable:
            try:
                return await replica.call(lambda: read(replica.db.replicas), timeout, what + " (replica)"), replica.name, True
            except Unavailable as e:
                raise Unavailable(f"Шард {shard + 1} недоступний: вимкнено обидва вузли з його копіями") from e

    async def get(self, course_id: str) -> tuple[Course | None, str]:
        shard = self.ring.shard(course_id)
        doc, node, _ = await self._from_shard(shard, lambda c: c.find_one({"_id": course_id}), what="find by id")
        return (outward(doc) if doc else None), node

    async def _scatter(self, read, what: str) -> tuple[list, list[int]]:
        """Запит без ключа шардування йде на всі шарди паралельно; недоступні шарди повертаються окремо."""
        replies = await asyncio.gather(*(self._from_shard(s, read, 4.0, what) for s in range(self.ring.shards)), return_exceptions=True)
        lost = [s for s, r in enumerate(replies) if isinstance(r, Exception)]
        if len(lost) == len(replies):
            raise Unavailable("жоден вузол MongoDB не відповідає")
        return [r[0] for r in replies if not isinstance(r, Exception)], lost

    async def by_instructor(self, instructor_id: int, limit: int = 60) -> dict:
        """k-way merge: кожен шард повертає свої курси вже за алфавітом, лишається злити три списки."""
        parts, lost = await self._scatter(
            lambda c: c.find({"instructor.id": instructor_id}, CARD).sort("title", 1).limit(limit).to_list(), "by instructor")
        totals, _ = await self._scatter(lambda c: c.count_documents({"instructor.id": instructor_id}, limit=10_000), "count by instructor")
        merged = heapq.merge(*parts, key=lambda d: d["title"])
        return {"items": [outward(d) for _, d in zip(range(limit), merged)], "total": sum(totals), "capped": max(totals, default=0) >= 10_000, "lost_shards": lost}

    async def instructor(self, instructor_id: int) -> dict | None:
        for node in self.nodes:
            try:
                return await node.call(lambda: node.db.instructors.find_one({"_id": instructor_id}), 1.5, "instructor")
            except Unavailable:
                continue
        raise Unavailable("жоден вузол MongoDB не відповідає")

    async def filter(self, filters: dict, sort: str, page: int, size: int) -> dict:
        """Запасний каталог, коли пошуковий рушій вимкнено: фільтри без повнотекстового пошуку."""
        where: dict = {k: filters[k] for k in ("level", "language", "category") if filters.get(k)}
        if filters.get("skills"):
            where["skills"] = {"$all": filters["skills"]}
        for field, low, high in (("price_usd", "price_min", "price_max"), ("rating", "rating_min", None)):
            bounds = {op: filters[k] for op, k in (("$gte", low), ("$lte", high)) if k and filters.get(k) is not None}
            if bounds:
                where[field] = bounds
        # навички не мають свого індексу (він сповільнював запис у кілька разів): ідемо за рейтингом і відбираємо потрібні
        field, order = SORTS["rating"] if where.get("skills") else SORTS.get(sort, SORTS["rating"])
        need = (page + 1) * size
        if self._filters >= FILTERS_AT_ONCE:
            raise Unavailable("забагато одночасних запитів до запасного каталогу")
        self._filters += 1
        try:
            parts, lost = await self._scatter(lambda c: unless_slow(
                c.find(where, CARD, max_time_ms=500).sort(field, order).limit(need).to_list(), None), "filter")
            totals, _ = await self._scatter(lambda c: unless_slow(
                c.count_documents(where, limit=COUNT_CAP, maxTimeMS=300), COUNT_CAP), "count")
        finally:
            self._filters -= 1
        ready = [p for p in parts if p is not None]
        merged = list(heapq.merge(*ready, key=lambda d: d[field] * order))[page * size:need]
        return {"items": [outward(d) for d in merged], "total": sum(totals) if merged else 0, "capped": max(totals, default=0) >= COUNT_CAP,
                "lost_shards": lost, "slow": len(ready) < len(parts)}

    async def sample_ids(self, per_node: int = 400) -> list[str]:
        parts, _ = await self._scatter(
            lambda c: c.aggregate([{"$sample": {"size": per_node}}, {"$project": {"_id": 1}}]), "sample ids")
        ids: list[str] = []
        for cursor in parts:
            ids += [d["_id"] async for d in cursor]
        return ids

    async def close(self) -> None:
        await asyncio.gather(*(n.close() for n in self.nodes))
