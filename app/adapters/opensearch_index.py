"""OpenSearch: повнотекстовий пошук українською, фільтри, сортування, підсвічування збігів."""
import logging

import orjson
from opensearchpy import AsyncOpenSearch
from opensearchpy.exceptions import NotFoundError, RequestError

from app.domain.text import highlight, lemmas, normalize, snippets
from app.resilience import BadData, CircuitBreaker

log = logging.getLogger("db.search")
INDEX = "courses"
# Слова приходять уже в початковій формі (domain/text.py), тому аналізатор лише ділить рядок за пробілами.
words = {"type": "text", "analyzer": "whitespace", "index_options": "freqs"}
MAPPING = {
    "settings": {"number_of_shards": 3, "number_of_replicas": 0, "refresh_interval": "2s"},
    "mappings": {"dynamic": False, "properties": {
        "title_words": words, "skills_words": words, "instructor_words": words, "body_words": words,
        "skills": {"type": "keyword"}, "category": {"type": "keyword"}, "level": {"type": "keyword"}, "language": {"type": "keyword"},
        "price_usd": {"type": "float"}, "rating": {"type": "half_float"}, "duration_hours": {"type": "short"},
        "students_count": {"type": "integer"}, "published_year": {"type": "short"}, "created_at": {"type": "double"}}},
}
SORTS = {"rating": [{"rating": "desc"}, {"students_count": "desc"}], "price_desc": [{"price_usd": "desc"}, {"rating": "desc"}],
         "price_asc": [{"price_usd": "asc"}, {"rating": "desc"}], "duration_desc": [{"duration_hours": "desc"}],
         "new": [{"created_at": "desc"}], "relevance": ["_score", {"rating": "desc"}]}
KEEP = ("title", "category", "skills", "level", "language", "price_usd", "duration_hours", "rating", "students_count",
        "published_year", "instructor", "platform", "created_at")


def to_search_doc(course: dict) -> dict:
    body = " ".join([course["description"], ". ".join(course["syllabus"]) + ".", *(r["text"] for r in course["reviews"])])
    return {"course_id": course["course_id"], **{k: course[k] for k in KEEP}, "body": body,
            "title_words": lemmas(course["title"]), "skills_words": lemmas(" ".join(course["skills"])),
            "instructor_words": lemmas(course["instructor"]["name"]), "body_words": lemmas(body)}


class OpenSearchIndex:
    def __init__(self, url: str, name: str = INDEX):
        self.name = name
        self.es = AsyncOpenSearch(url, max_retries=0, retry_on_timeout=False, timeout=15)
        self.breaker = CircuitBreaker("search")
        self._ready = False

    async def prepare(self) -> None:
        if self._ready:
            return
        if not await self.es.indices.exists(index=self.name):
            try:
                await self.es.indices.create(index=self.name, body=MAPPING)
            except RequestError as e:
                if "already_exists" not in str(e):
                    raise
        self._ready = True

    async def ping(self) -> None:
        await self.breaker.call(lambda: self.es.cluster.health(params={"timeout": "1s"}), 2.0)

    async def write(self, payload: dict) -> None:
        async def action():
            await self.prepare()
            lines = []
            for doc in map(to_search_doc, payload.get("p", [])):
                lines += [orjson.dumps({"create": {"_id": doc.pop("course_id")}}), orjson.dumps(doc)]
            for u in payload.get("pu", []):
                lines += [orjson.dumps({"update": {"_id": u["course_id"], "retry_on_conflict": 3}}), orjson.dumps({"doc": u["set"]})]
            reply = await self.es.bulk(body=b"\n".join(lines) + b"\n", index=self.name, params={"filter_path": "errors,items.*.status,items.*.error"})
            if reply.get("errors"):
                # 409 — курс уже проіндексовано, 404 — зміна курсу, якого немає в індексі: обидва випадки безпечні.
                if any(item.get("create", {}).get("status") == 404 for item in reply["items"]):
                    self._ready = False   # індекс щойно видалили: створимо його й повторимо пакет
                    raise ConnectionError("індексу немає")
                bad = [v for item in reply["items"] for v in item.values() if v.get("status", 200) >= 400 and v["status"] not in (404, 409)]
                if any(v["status"] == 429 for v in bad):
                    raise ConnectionError("пошуковий рушій перевантажено (429)")
                if bad:
                    raise BadData(str(bad[0].get("error"))[:300])
        await self.breaker.call(action, 20.0)

    async def search(self, query: str, filters: dict, sort: str, page: int, size: int) -> dict:
        wanted = normalize(query)
        must = [{"multi_match": {"query": wanted, "type": "cross_fields", "operator": "and",
                                 "fields": ["title_words^3", "skills_words^2", "instructor_words^2", "body_words"]}}] if wanted else []
        conditions: list[dict] = [{"term": {k: filters[k]}} for k in ("level", "language", "category") if filters.get(k)]
        conditions += [{"term": {"skills": s}} for s in filters.get("skills") or []]
        for field, low, high in (("price_usd", "price_min", "price_max"), ("duration_hours", "hours_min", "hours_max"), ("rating", "rating_min", None)):
            bounds = {op: filters[k] for op, k in (("gte", low), ("lte", high)) if k and filters.get(k) is not None}
            if bounds:
                conditions.append({"range": {field: bounds}})
        body = {
            "query": {"bool": {"must": must, "filter": conditions}}, "sort": SORTS.get(sort, SORTS["relevance"]),
            "from": page * size, "size": size, "track_total_hits": True, "_source": {"excludes": ["*_words"]},
        }
        async def action():
            try:
                return await self.es.search(index=self.name, body=body)
            except NotFoundError:   # індексу ще немає — база порожня
                return {"hits": {"total": {"value": 0}, "hits": []}}
        reply = await self.breaker.call(action, 4.0)
        marks, items = set(wanted.split()), []
        for hit in reply["hits"]["hits"]:
            doc = hit["_source"]
            text = doc.pop("body")
            items.append({"course_id": hit["_id"], **doc, "title_html": highlight(doc["title"], marks), "snippets": snippets(text, marks) if marks else []})
        return {"items": items, "total": reply["hits"]["total"]["value"]}

    async def count(self) -> int:
        async def action():
            reply = await self.es.indices.stats(index=self.name, metric="docs", params={"ignore_unavailable": "true"})
            return reply["_all"]["primaries"].get("docs", {}).get("count", 0)
        return await self.breaker.call(action, 0.9)

    async def close(self) -> None:
        await self.es.close()
