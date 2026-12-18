"""FalkorDB: граф «викладач — курс — навичка — професія», запити мовою Cypher."""
import logging

from falkordb.asyncio import FalkorDB
from redis.asyncio import BlockingConnectionPool

from app.domain.models import worth_recommending
from app.generator.catalog import catalog
from app.resilience import CircuitBreaker

log = logging.getLogger("db.graph")
KEEP = 8_000         # скільки найкращих курсів тримати: від цього залежить час відповіді на рекомендації
TRIM_EVERY = 1_000   # як часто (у курсах) прибирати зайві

WRITE = """
UNWIND $rows AS row
MERGE (c:`Курс` {id: row.id})
SET c.title = row.title, c.rating = row.rating, c.students = row.students, c.main = row.skills[0], c.price = row.price, c.year = row.year
WITH c, row
MATCH (i:`Викладач` {id: row.instructor})
MERGE (i)-[:`СТВОРИВ`]->(c)
WITH c, row
UNWIND row.skills AS skill
MATCH (s:`Навичка` {name: skill})
MERGE (c)-[:`НАВЧАЄ`]->(s)
"""
TRIM = """
MATCH (c:`Курс`) WITH count(c) - $keep AS extra WHERE extra > 0
MATCH (c:`Курс`) WITH c, extra ORDER BY c.rating, c.students
WITH collect(c) AS worst, extra
UNWIND worst[0..extra] AS c DELETE c
"""
# Курси, що мають найбільше спільних навичок із поточним: Навичка <- Курс, далі підрахунок збігів.
SIMILAR = """
MATCH (s:`Навичка`)<-[:`НАВЧАЄ`]-(c:`Курс`)
WHERE s.name IN $skills AND c.id <> $id
WITH c, count(s) AS common
ORDER BY common DESC, c.rating DESC, c.students DESC LIMIT $limit
MATCH (i:`Викладач`)-[:`СТВОРИВ`]->(c)
RETURN c.id, c.title, c.rating, c.price, common, i.id, i.name
"""
# Професія -> потрібні навички -> навички, на які вони спираються (ланцюжок довільної довжини).
# До кожної навички підбираємо курс із найвищим рейтингом, для якого вона головна.
PATH = """
MATCH p = (:`Професія` {name: $name})-[:`ПОТРЕБУЄ`]->(:`Навичка`)-[:`СПИРАЄТЬСЯ_НА`*0..6]->(s:`Навичка`)
WITH s, max(length(p)) AS depth
MATCH (s)<-[:`НАВЧАЄ`]-(c:`Курс`)
WHERE c.main = s.name
WITH s, depth, c ORDER BY c.rating DESC, c.students DESC
WITH s, depth, collect(c)[0] AS best
RETURN s.name, depth, best.id, best.title, best.rating, best.price ORDER BY depth DESC, s.name
"""


def to_graph_row(course: dict) -> dict | None:
    if not worth_recommending(course):
        return None
    return {"course_id": course["course_id"], "id": course["course_id"], "title": course["title"], "rating": course["rating"],
            "students": course["students_count"], "price": course["price_usd"], "year": course["published_year"],
            "instructor": course["instructor"]["id"], "skills": course["skills"]}


class FalkorGraph:
    def __init__(self, url: str):
        pool = BlockingConnectionPool.from_url(url, max_connections=8, timeout=2, socket_timeout=10, socket_connect_timeout=1, decode_responses=True)
        self.db = FalkorDB(connection_pool=pool)
        self.graph = self.db.select_graph("kursoteka")
        self.breaker = CircuitBreaker("graph")
        self._ready = False
        self._added = 0

    async def prepare(self) -> None:
        """Сталий каркас графа: навички, професії, викладачі та залежності між навичками."""
        if self._ready:
            return
        data = catalog()
        for label, field in (("Курс", "id"), ("Викладач", "id"), ("Навичка", "name"), ("Професія", "name")):
            try:
                await self.graph.query(f"CREATE INDEX FOR (n:`{label}`) ON (n.{field})")
            except Exception as e:
                if "already indexed" not in str(e):
                    raise
        await self.graph.query("UNWIND $rows AS r MERGE (s:`Навичка` {name: r.name}) SET s.category = r.category",
                               {"rows": [{"name": s["name"], "category": s["category"]} for s in data["skills"]]})
        await self.graph.query("UNWIND $rows AS r MATCH (a:`Навичка` {name: r[0]}), (b:`Навичка` {name: r[1]}) MERGE (a)-[:`СПИРАЄТЬСЯ_НА`]->(b)",
                               {"rows": [[s["name"], need] for s in data["skills"] for need in s["requires"]]})
        await self.graph.query("UNWIND $rows AS r MERGE (p:`Професія` {name: r[0]}) WITH p, r MATCH (s:`Навичка` {name: r[1]}) MERGE (p)-[:`ПОТРЕБУЄ`]->(s)",
                               {"rows": [[p, s] for p, skills in data["professions"].items() for s in skills]})
        await self.graph.query("UNWIND $rows AS r MERGE (i:`Викладач` {id: r.id}) SET i.name = r.name",
                               {"rows": [{"id": i["_id"], "name": i["full_name"]} for i in data["instructors"]]})
        self._ready = True

    async def ping(self) -> None:
        await self.breaker.call(lambda: self.db.connection.ping(), 1.5)

    async def write(self, payload: dict) -> None:
        async def action():
            await self.prepare()
            rows = payload.get("p", [])
            if rows:
                await self.graph.query(WRITE, {"rows": [{k: v for k, v in r.items() if k != "course_id"} for r in rows]})
                self._added += len(rows)
                if self._added >= TRIM_EVERY:
                    self._added = 0
                    await self.graph.query(TRIM, {"keep": KEEP})
            if updates := [{"id": u["course_id"], "price": u["set"]["price_usd"]} for u in payload.get("pu", []) if "price_usd" in u["set"]]:
                await self.graph.query("UNWIND $rows AS r MATCH (c:`Курс` {id: r.id}) SET c.price = r.price", {"rows": updates})
        await self.breaker.call(action, 15.0)

    async def similar(self, course_id: str, skills: list[str], limit: int = 6) -> list[dict]:
        reply = await self.breaker.call(lambda: self.graph.ro_query(SIMILAR, {"skills": skills, "id": course_id, "limit": limit}), 3.0)
        keys = ("course_id", "title", "rating", "price_usd", "common", "instructor_id", "instructor_name")
        return [dict(zip(keys, row)) for row in reply.result_set]

    async def path(self, profession: str) -> list[dict]:
        reply = await self.breaker.call(lambda: self.graph.ro_query(PATH, {"name": profession}), 4.0)
        keys = ("skill", "depth", "course_id", "title", "rating", "price_usd")
        return [dict(zip(keys, row)) for row in reply.result_set]

    async def count(self) -> int:
        reply = await self.breaker.call(lambda: self.graph.ro_query("MATCH (c:`Курс`) RETURN count(c)"), 1.5)
        return reply.result_set[0][0]

    async def close(self) -> None:
        await self.db.connection.aclose()
