"""CQRS, бік запису. Команда не чекає на бази: вона кладе дані в черги й одразу відповідає."""
import logging
import time

from app.adapters.falkor_graph import to_graph_row
from app.adapters.redis_queue import pack
from app.application.ports import Queue
from app.config import NODES, REPLICATION
from app.domain.models import COURSES
from app.domain.ring import HashRing

log = logging.getLogger("app.ingest")


class IngestCourses:
    """Перевіряє пакет, ділить його за шардами і розкладає копії по чергах.

    Курси одного шарду стискаються один раз, і ті самі байти йдуть у три черги:
    основному вузлу, сусідові з копією та пошуковому рушію.
    """

    def __init__(self, queue: Queue, ring: HashRing):
        self.queue, self.ring = queue, ring

    async def __call__(self, raw: bytes) -> int:
        courses = COURSES.validate_json(raw)
        by_shard: dict[int, list] = {}
        for course in courses:
            by_shard.setdefault(self.ring.shard(course["course_id"]), []).append(course)
        messages = []
        for shard, group in by_shard.items():
            data, n = pack(group), len(group)
            messages += [(NODES[self.ring.primary_node(shard)], "p", data, n), ("search", "p", data, n)]
            if REPLICATION:
                messages.append((NODES[self.ring.replica_node(shard)], "r", data, n))
        if rows := [row for c in courses if (row := to_graph_row(c))]:
            messages.append(("graph", "p", pack(rows), len(rows)))
        await self.queue.publish(messages, accepted=len(courses))
        return len(courses)


class ChangePrice:
    """Зміна ціни йде тими самими чергами, що й запис, тому завжди застосовується після нього."""

    def __init__(self, queue: Queue, ring: HashRing):
        self.queue, self.ring = queue, ring

    async def __call__(self, course_id: str, price_usd: float) -> None:
        change = pack([{"course_id": course_id, "set": {"price_usd": price_usd}, "at": time.time()}])
        shard = self.ring.shard(course_id)
        messages = [(NODES[self.ring.primary_node(shard)], "pu", change, 1), ("search", "pu", change, 1), ("graph", "pu", change, 1)]
        if REPLICATION:
            messages.append((NODES[self.ring.replica_node(shard)], "ru", change, 1))
        await self.queue.publish(messages)
        log.debug("price of %s -> %.2f queued", course_id, price_usd)
