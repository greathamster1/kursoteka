"""Порти: що саме застосунку потрібно від інфраструктури. Адаптери їх реалізують.

Завдяки портам команди й запити тестуються без жодної запущеної бази.
"""
from typing import Any, Protocol

from app.domain.models import Course


class Queue(Protocol):
    async def publish(self, messages: list[tuple[str, str, bytes, int]], accepted: int = 0) -> None: ...


class CourseStore(Protocol):
    async def get(self, course_id: str) -> tuple[Course | None, str]: ...
    async def by_instructor(self, instructor_id: int, limit: int = 60) -> dict: ...
    async def filter(self, filters: dict, sort: str, page: int, size: int) -> dict: ...


class SearchIndex(Protocol):
    async def search(self, query: str, filters: dict, sort: str, page: int, size: int) -> dict: ...


class Recommender(Protocol):
    async def similar(self, course_id: str, skills: list[str], limit: int) -> list[dict]: ...
    async def path(self, profession: str) -> list[dict]: ...


class Cache(Protocol):
    async def get(self, key: str) -> Any | None: ...
    async def set(self, key: str, value: Any, ttl: int) -> None: ...
