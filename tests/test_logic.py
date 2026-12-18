"""Модульні тести: жодної бази не потрібно."""
import collections

import orjson
import pytest
from pydantic import ValidationError

from app.adapters.disk_spill import DiskSpill
from app.adapters.opensearch_index import to_search_doc
from app.adapters.redis_queue import Entry, pack, unpack
from app.application.commands import IngestCourses
from app.application.queries import SearchCourses
from app.domain.models import COURSES
from app.domain.ring import HashRing
from app.domain.text import cache_key, highlight, normalize
from app.generator.catalog import CourseGenerator
from app.resilience import BadData, CircuitBreaker, Unavailable, allowed_rate, retry

courses = CourseGenerator(seed=24).batch(3000)


class FakeQueue:
    def __init__(self):
        self.messages = []

    async def publish(self, messages, accepted=0):
        self.messages += messages


class FakeCache(dict):
    async def get(self, key):
        return super().get(key)

    async def set(self, key, value, ttl):
        self[key] = value


def test_course_survives_serialization():
    """Курс проходить JSON -> перевірку -> стиснення -> розпакування без втрат."""
    course = courses[0]
    assert COURSES.validate_json(orjson.dumps([course])) == [course]
    assert unpack(pack([course])) == [course]


def test_invalid_course_is_rejected():
    with pytest.raises(ValidationError):
        COURSES.validate_json(orjson.dumps([{**courses[0], "rating": 9}]))


def test_ring_spreads_courses_evenly():
    share = collections.Counter(HashRing(3).shard(c["course_id"]) for c in courses)
    assert all(0.27 < n / len(courses) < 0.40 for n in share.values())


def test_fourth_node_moves_only_its_share():
    three, four = HashRing(3), HashRing(4)
    moved = [c for c in courses if three.shard(c["course_id"]) != four.shard(c["course_id"])]
    assert len(moved) / len(courses) < 0.33
    assert all(four.shard(c["course_id"]) == 3 for c in moved)   # переїжджають лише на новий вузол


def test_replica_is_never_on_the_same_node():
    ring = HashRing(3)
    assert all(ring.primary_node(s) != ring.replica_node(s) for s in range(3))


async def test_ingest_sends_every_course_to_two_nodes():
    queue = FakeQueue()
    await IngestCourses(queue, HashRing(3))(orjson.dumps(courses[:200]))
    count = collections.Counter()
    for name, kind, _, n in queue.messages:
        count["node" if name.startswith("node") else name, kind] += n
    assert count["node", "p"] == count["node", "r"] == count["search", "p"] == 200


def test_same_words_give_same_cache_key():
    assert normalize("Курс Python для аналізу даних") == normalize("аналіз даних, python курс")
    assert cache_key("s", "зелена енергетика") == cache_key("s", "Енергетика зелена!")
    assert cache_key("s", "python", page=0) != cache_key("s", "python", page=1)


def test_highlight_finds_other_word_forms_and_escapes_html():
    assert highlight("Основи <b>аналізу</b> даних", {"аналіз"}) == "Основи &lt;b&gt;<mark>аналізу</mark>&lt;/b&gt; даних"


def test_index_stores_base_forms():
    assert "дані" in to_search_doc({**courses[0], "title": "Обробка даних"})["title_words"].split()


async def test_breaker_opens_and_recovers():
    now = [0.0]
    breaker = CircuitBreaker("db", threshold=3, pause=2, clock=lambda: now[0])

    async def fail():
        raise ConnectionError

    async def work():
        return "ok"
    for _ in range(3):
        with pytest.raises(Unavailable):
            await breaker.call(fail)
    assert breaker.state == "open"
    with pytest.raises(Unavailable):      # база вже жива, але пауза ще не минула: запит навіть не надсилається
        await breaker.call(work)
    now[0] = 2.1
    assert await breaker.call(work) == "ok" and breaker.state == "closed"


async def test_retry_repeats_outages_but_not_bad_data():
    calls = []

    async def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise Unavailable
        return "ok"

    async def bad():
        calls.append(1)
        raise BadData
    assert await retry(flaky, base=0.001) == "ok" and len(calls) == 3
    calls.clear()
    with pytest.raises(BadData):
        await retry(bad, base=0.001)
    assert len(calls) == 1


@pytest.mark.parametrize("fill,expected", [(0, 1000), (0.5, 1000), (0.75, 500), (1, 0), (1.3, 0)])
def test_backpressure_slows_generator(fill, expected):
    assert allowed_rate(1000, fill) == expected


async def test_spill_file_survives_damaged_tail(tmp_path):
    spill = DiskSpill(tmp_path)
    await spill.append("node2", [Entry(b"", "p", pack(courses[:5]), 5), Entry(b"", "ru", pack([{"x": 1}]), 1)])
    with (tmp_path / "node2.bin").open("ab") as f:
        f.write(b"p\0\0\0\xff")     # світло зникло посеред запису
    assert [(e.kind, e.n) for e in spill.records("node2")] == [("p", 5), ("ru", 1)]


async def test_search_works_without_engine():
    class DeadIndex:
        async def search(self, *_):
            raise Unavailable

    class Store:
        async def filter(self, filters, *_):
            return {"items": [], "total": 7, "asked": filters["skills"]}
    search = SearchCourses(DeadIndex(), Store(), FakeCache())
    known = await search("курс docker", {}, None, 0, 10)
    assert known["asked"] == ["Docker"] and "недоступний" in known["notice"]
    unknown = await search("невідоме слово", {}, None, 0, 10)
    assert unknown["total"] == 0 and "недоступний" in unknown["notice"]
