"""Консистентне хешування: визначає, на якому шарді лежить курс.

Кожен шард займає на кільці 0..2^64 багато дрібних ділянок (віртуальних вузлів).
Ключ потрапляє до того шарду, чия позначка стоїть наступною за годинниковою стрілкою.
Якщо додати четвертий вузол, переїде приблизно чверть ключів, а не майже всі,
як було б із формулою hash(key) % N.
"""
from bisect import bisect_right
from hashlib import blake2b

VNODES = 48


def hash64(key: str) -> int:
    return int.from_bytes(blake2b(key.encode(), digest_size=8).digest(), "big")


class HashRing:
    def __init__(self, shards: int, vnodes: int = VNODES):
        self.shards = shards
        points = sorted((hash64(f"shard-{s}#{v}"), s) for s in range(shards) for v in range(vnodes))
        self._hashes = [h for h, _ in points]
        self._owners = [s for _, s in points]

    def shard(self, key: str) -> int:
        i = bisect_right(self._hashes, hash64(key))
        return self._owners[i % len(self._owners)]

    def primary_node(self, shard: int) -> int:
        return shard

    def replica_node(self, shard: int) -> int:
        """Копія шарду завжди на сусідньому вузлі: шард 1 -> вузол 2, 2 -> 3, 3 -> 1."""
        return (shard + 1) % self.shards

    def arcs(self) -> list[tuple[float, float, int]]:
        """Ділянки кільця (початок, кінець, шард) у частках від 0 до 1 — для малюнка в UI."""
        full = 2 ** 64
        pts = [h / full for h in self._hashes]
        out = [(pts[i - 1], pts[i], self._owners[i]) for i in range(1, len(pts))]
        return [(0.0, pts[0], self._owners[0]), *out, (pts[-1], 1.0, self._owners[0])]
