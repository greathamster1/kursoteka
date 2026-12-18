"""CQRS, бік читання. Кожен запит має запасний шлях на випадок відмови своєї бази."""
import logging
import time
from collections import deque

from app.application.ports import Cache, CourseStore, Recommender, SearchIndex
from app.config import CACHE_TTL, CACHE_TTL_EMPTY
from app.domain.text import cache_key, normalize, words
from app.generator.catalog import catalog
from app.resilience import Unavailable

log = logging.getLogger("app.search")
SKILL_BY_WORD = {w: s["name"] for s in catalog()["skills"] for w in [s["name"].lower()]}


def skills_in(query: str) -> list[str]:
    """Знаходить у запиті назви навичок — для спрощеного пошуку без OpenSearch."""
    joined = " ".join(words(query))
    return [name for lower, name in SKILL_BY_WORD.items() if f" {lower} " in f" {joined} "]


class SearchCourses:
    def __init__(self, index: SearchIndex, store: CourseStore, cache: Cache):
        self.index, self.store, self.cache = index, store, cache
        self.recent: deque[dict] = deque(maxlen=50)

    async def __call__(self, query: str, filters: dict, sort: str | None, page: int, size: int, quiet: bool = False) -> dict:
        started = time.perf_counter()
        if not sort:   # обмежили ціну — спершу показуємо найдорожчі з дозволених, тому зміна межі одразу змінює видачу
            by_price = filters.get("price_min") is not None or filters.get("price_max") is not None
            sort = "relevance" if query else "price_desc" if by_price else "rating"
        key = cache_key("search", query, sort=sort, page=page, size=size, **{k: str(v) for k, v in filters.items() if v not in (None, [], "")})
        result = await self.cache.get(key)
        source = "кеш"
        if result is None:
            try:
                result, source = await self.index.search(query, filters, sort, page, size), "OpenSearch"
                await self.cache.set(key, result, CACHE_TTL if result["total"] else CACHE_TTL_EMPTY)
            except Unavailable:
                result, source = await self._without_engine(query, filters, sort, page, size), "MongoDB (запасний шлях)"
        ms = (time.perf_counter() - started) * 1000
        status = "Знайдено" if result["total"] else "Пусто"
        if query and not quiet:
            self.recent.appendleft({"query": query, "normalized": normalize(query), "status": status, "total": result["total"],
                                    "ms": round(ms, 1), "source": source, "at": time.time()})
        (log.warning if ms > 500 else log.debug if quiet else log.info)(
            'query="%s" status=%s total=%d source=%s time=%.1f ms', normalize(query), status, result["total"], source, ms)
        return {**result, "sort": sort, "source": source, "ms": round(ms, 1)}

    async def _without_engine(self, query: str, filters: dict, sort: str, page: int, size: int) -> dict:
        found = skills_in(query)
        if query and not found:
            return {"items": [], "total": 0, "notice": "Повнотекстовий пошук тимчасово недоступний. Спробуйте назву навички, наприклад Python або SQL."}
        try:
            result = await self.store.filter({**filters, "skills": [*(filters.get("skills") or []), *found]}, sort, page, size)
        except Unavailable:
            return {"items": [], "total": 0, "notice": "Пошук тимчасово недоступний. Спробуйте ще раз за кілька секунд."}
        if result.get("slow"):
            result["notice"] = "Без пошукового рушія цей запит надто повільний, тому показано не всі збіги. Послабте фільтри."
        elif query:
            result["notice"] = f"Повнотекстовий пошук тимчасово недоступний. Показано курси з навичкою: {', '.join(found)}."
        return result


class Recommendations:
    def __init__(self, graph: Recommender, cache: Cache):
        self.graph, self.cache = graph, cache

    async def _cached(self, key: str, load) -> dict:
        items = await self.cache.get(key)
        if items is None:
            try:
                items = await load()
            except Unavailable:
                return {"items": [], "notice": "Рекомендації тимчасово недоступні. Пошук і картки курсів працюють."}
            if items:
                await self.cache.set(key, items, CACHE_TTL)
        return {"items": items}

    async def similar(self, course_id: str, skills: list[str]) -> dict:
        return await self._cached(f"similar:{course_id}", lambda: self.graph.similar(course_id, skills, 6))

    async def path(self, profession: str) -> dict:
        return await self._cached(f"path:{profession}", lambda: self.graph.path(profession))
