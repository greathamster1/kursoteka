"""Інтеграційні тести на справжніх базах: docker compose run --rm tests"""
import asyncio
import time
import uuid

import httpx
import orjson
import pytest
import redis.asyncio as redis

from app import config
from app.adapters.mongo_store import MongoCourseStore
from app.adapters.opensearch_index import INDEX, OpenSearchIndex
from app.generator.catalog import CourseGenerator

pytestmark = pytest.mark.integration


async def wait_for(check, seconds: float = 25):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := await check():
            return result
        await asyncio.sleep(0.4)
    pytest.fail("дані не з'явилися вчасно")


@pytest.fixture
async def system():
    async with httpx.AsyncClient(base_url=config.BACKEND_URL, timeout=10) as http:
        store, index = MongoCourseStore(), OpenSearchIndex(config.OPENSEARCH_URL)
        made: list[str] = []

        async def add(**fields) -> dict:
            course = CourseGenerator().course() | {"rating": 4.0} | fields      # рейтинг нижчий за поріг графа, туди тестові курси не йдуть
            made.append(course["course_id"])
            reply = await http.post(f"{config.INGEST_URL}/ingest", content=orjson.dumps([course]))
            assert reply.status_code == 200
            return course
        yield http, store, index, add
        # прибираємо за собою: дочекатися, доки черги донесуть курс до всіх баз, видалити його і повернути лічильник прийнятих
        for course_id in made:
            shard = store.ring.shard(course_id)
            places = [(store.nodes[shard], "courses"), (store.nodes[(shard + 1) % 3], "replicas")]
            for _ in range(50):
                in_index = await index.es.exists(index=INDEX, id=course_id)
                if in_index and all([await n.db[c].find_one({"_id": course_id}, {"_id": 1}) for n, c in places]):
                    break
                await asyncio.sleep(0.2)
            for node, name in places:
                await node.db[name].delete_one({"_id": course_id})
            await index.es.delete(index=INDEX, id=course_id, ignore=[404])
        queue = redis.from_url(config.QUEUE_URL)
        await queue.decrby("accepted", len(made))
        await queue.aclose()
        await store.close()
        await index.close()


async def test_write_reaches_right_shard_and_its_replica(system):
    """Запис: курс лежить рівно на своєму шарді та на сусідньому вузлі, без втрат полів."""
    _, store, _, add = system
    course = await add()
    shard = store.ring.shard(course["course_id"])

    async def written():
        return (await store.get(course["course_id"]))[0] and await store.nodes[(shard + 1) % 3].db.replicas.find_one({"_id": course["course_id"]})
    await wait_for(written)
    owners = [n.index for n in store.nodes if await n.db.courses.find_one({"_id": course["course_id"]})]
    copies = [n.index for n in store.nodes if await n.db.replicas.find_one({"_id": course["course_id"]})]
    assert owners == [shard] and copies == [(shard + 1) % 3]
    assert (await store.get(course["course_id"]))[0] == course


async def test_search_finds_marker(system):
    """Пошук, позитивний: курс з унікальним словом знаходиться, і він один."""
    http, _, _, add = system
    marker = "маркер" + uuid.uuid4().hex[:10]
    course = await add(description=f"Опис курсу зі словом {marker} усередині.")

    async def found():
        # різні фільтри, щоб не читати закешований порожній результат
        r = (await http.get("/api/search", params={"q": marker, "price_max": 1000 + time.time() % 100})).json()
        return r if r["total"] else None
    result = await wait_for(found)
    assert result["total"] == 1 and result["items"][0]["course_id"] == course["course_id"]
    assert f"<mark>{marker}</mark>" in result["items"][0]["snippets"][0]


async def test_search_of_unknown_word_is_empty_not_error(system):
    """Пошук, негативний: порожній список і код 200, а не помилка 500 чи випадкові курси."""
    reply = await system[0].get("/api/search", params={"q": "немає" + uuid.uuid4().hex})
    assert reply.status_code == 200 and reply.json()["total"] == 0 and reply.json()["items"] == []


async def test_repeated_delivery_does_not_duplicate(system):
    _, store, _, add = system
    course = await add()
    node = store.nodes[store.ring.shard(course["course_id"])]
    await node.write({"p": [course]})
    await node.write({"p": [course]})
    assert await node.db.courses.count_documents({"_id": course["course_id"]}) == 1


async def test_reordered_query_comes_from_cache(system):
    http, *_ = system
    top = 500 + time.time() % 100
    first = (await http.get("/api/search", params={"q": "Python для аналізу даних", "price_max": top})).json()
    second = (await http.get("/api/search", params={"q": "аналіз даних python", "price_max": top})).json()
    assert first["source"] == "OpenSearch" and second["source"] == "кеш" and second["total"] == first["total"]


async def test_price_filter_changes_result(system):
    """Фільтр має сенс: нижча межа ціни дає менше курсів, і спершу йдуть найдорожчі з дозволених."""
    http, _, _, add = system
    await add(price_usd=99.5), await add(price_usd=49.5)

    async def ready():
        wide = (await http.get("/api/search", params={"price_max": 100, "rating_min": 1 + time.time() % 1})).json()
        return wide if wide["total"] >= 2 else None
    wide = await wait_for(ready)
    narrow = (await http.get("/api/search", params={"price_max": 50})).json()
    assert narrow["total"] < wide["total"]
    assert wide["items"][0]["price_usd"] > 50 >= narrow["items"][0]["price_usd"]
    prices = [c["price_usd"] for c in wide["items"]]
    assert prices == sorted(prices, reverse=True)


async def test_price_change_reaches_both_copies(system):
    http, store, _, add = system
    course = await add(price_usd=10.0)
    assert (await http.patch(f"/api/courses/{course['course_id']}/price", json={"price_usd": 77.7})).status_code == 202
    shard = store.ring.shard(course["course_id"])

    async def changed():
        a = await store.nodes[shard].db.courses.find_one({"_id": course["course_id"]})
        b = await store.nodes[(shard + 1) % 3].db.replicas.find_one({"_id": course["course_id"]})
        return a and b and a["price_usd"] == b["price_usd"] == 77.7
    await wait_for(changed)


async def test_recommendations_share_a_skill(system):
    http, *_ = system
    reply = (await http.get("/api/courses/none/similar", params={"skill": ["Python", "SQL"]})).json()
    assert "items" in reply and all(c["common"] >= 1 for c in reply["items"])
