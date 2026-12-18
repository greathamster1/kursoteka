"""Моделі предметної області «Онлайн-курси та викладачі».

Шар domain не знає про жодну базу даних і жоден фреймворк зберігання.
TypedDict обрано замість класів: після перевірки типів курс залишається
звичайним словником, і його не треба перетворювати перед записом у БД.
"""
from typing import Annotated, Literal

from pydantic import Field, TypeAdapter
from typing_extensions import TypedDict

Level = Literal["Beginner", "Intermediate", "Advanced"]
Language = Literal["uk", "en", "pl"]


class Review(TypedDict):
    author: str
    rating: Annotated[int, Field(ge=1, le=5)]
    text: str


class Ref(TypedDict):
    """Посилання на викладача або платформу разом із назвою (денормалізація)."""
    id: int
    name: str


class Course(TypedDict):
    course_id: Annotated[str, Field(min_length=8, max_length=40)]
    title: Annotated[str, Field(min_length=3)]
    category: str
    skills: Annotated[list[str], Field(min_length=1)]
    level: Level
    language: Language
    price_usd: Annotated[float, Field(ge=0)]
    duration_hours: Annotated[int, Field(ge=1)]
    rating: Annotated[float, Field(ge=1, le=5)]
    students_count: Annotated[int, Field(ge=0)]
    published_year: Annotated[int, Field(ge=2000)]
    instructor: Ref
    platform: Ref
    description: str
    syllabus: list[str]
    reviews: list[Review]
    url: str
    created_at: float


COURSES = TypeAdapter(list[Course])


def worth_recommending(course: Course) -> bool:
    """У граф рекомендацій потрапляють лише курси, які справді варто радити."""
    return course["rating"] >= 4.7 and course["students_count"] >= 2000
