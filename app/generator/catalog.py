"""Довідники (викладачі, навички, професії, платформи) та генератор курсів.

Довідники однакові при кожному запуску: вони будуються з фіксованим seed.
"""
import json
import random
import time
from functools import lru_cache
from pathlib import Path

from app.domain.models import Course

DICTIONARY = Path(__file__).parent / "dictionaries" / "catalog.json"
INSTRUCTORS = 500


@lru_cache(maxsize=1)
def catalog() -> dict:
    data = json.loads(DICTIONARY.read_text(encoding="utf-8"))
    rnd = random.Random(24)  # номер варіанта
    by_category: dict[str, list[dict]] = {}
    for skill in data["skills"]:
        by_category.setdefault(skill["category"], []).append(skill)
    categories = list(by_category)
    pairs = [(f, l) for f in data["first_names"] for l in data["last_names"]]
    rnd.shuffle(pairs)
    instructors = []
    for i, (first, last) in enumerate(pairs[:INSTRUCTORS], start=1):
        category = categories[i % len(categories)]
        years = rnd.randint(2, 20)
        instructors.append({
            "_id": i, "full_name": f"{first} {last}", "specialization": category,
            "bio": f"Спеціалізація: {category.lower()}. Років практики: {years}.",
            "country": rnd.choices(["Україна", "Польща", "Канада", "Німеччина"], [70, 12, 9, 9])[0],
            "joined_year": rnd.randint(2012, 2025),
        })
    return {**data, "by_category": by_category, "instructors": instructors}


class CourseGenerator:
    """Підставляє слова зі словників у шаблони: запит за словом зі словника завжди щось знайде."""

    def __init__(self, seed: int | None = None):
        self.rnd = random.Random(seed)
        self.data = catalog()
        self.people = {c: [i for i in self.data["instructors"] if i["specialization"] == c] for c in self.data["by_category"]}
        self.categories = list(self.data["by_category"])
        self.skills = {s["name"]: s for s in self.data["skills"]}
        self._seq = self.rnd.randrange(1 << 20)

    def next_id(self) -> str:
        """Час + лічильник: ідентифікатори зростають, тож індекс _id дописується в кінець, а не в середину."""
        self._seq = (self._seq + 1) & 0xFFFFF
        return f"{int(time.time() * 1000):011x}{self._seq:05x}"

    def course(self) -> Course:
        rnd, d = self.rnd, self.data
        pick = rnd.choice
        category = pick(self.categories)
        pool = d["by_category"][category]
        chosen = rnd.sample(pool, rnd.randint(2, 3))
        for base in [n for s in chosen for n in s["requires"]]:   # базові навички, часто з іншого напряму
            if rnd.random() < 0.4 and len(chosen) < 5 and all(s["name"] != base for s in chosen):
                chosen.append(self.skills[base])
        main, second = chosen[0], chosen[1]
        level = rnd.choices(("Beginner", "Intermediate", "Advanced"), (50, 35, 15))[0]
        hours = {"Beginner": rnd.randint(4, 24), "Intermediate": rnd.randint(12, 48), "Advanced": rnd.randint(24, 90)}[level]
        who = pick(d["audience"][level])
        people = self.people[category]
        person = people[min(int(rnd.expovariate(0.08)), len(people) - 1)]  # популярні викладачі мають більше курсів
        platform = rnd.randrange(len(d["platforms"]))
        rating = round(min(5.0, max(3.0, rnd.gauss(4.3, 0.4))), 1)
        say = {"skill": main["name"], "skill2": second["name"], "who": who, "hours": hours}
        topics = [t for s in chosen for t in s["topics"]]
        rnd.shuffle(topics)
        body = [pick(d["intro"]).format(**say)]
        body += [pick(d["body"]).format(topic=t, **say) for t in topics[:3]]
        body += [f"Навички курсу: {', '.join(s['name'] for s in chosen)}.", pick(d["outro"])]
        reviews = []
        for _ in range(rnd.choice((0, 1, 1, 2, 3))):
            mark = min(5, max(1, round(rnd.gauss(rating, 0.8))))
            tone = "good" if mark >= 4 else "mid" if mark == 3 else "bad"
            reviews.append({"author": f"{pick(d['first_names'])} {pick(d['last_names'])[0]}.", "rating": mark,
                            "text": pick(d["reviews"][tone]).format(topic=pick(topics))})
        course_id = self.next_id()
        name, url = d["platforms"][platform]
        return {
            "course_id": course_id,
            "title": pick(d["titles"]).format(topic=topics[0], **say),
            "category": category,
            "skills": [s["name"] for s in chosen],
            "level": level,
            "language": rnd.choices(("uk", "en", "pl"), (60, 32, 8))[0],
            "price_usd": 0 if rnd.random() < 0.2 else rnd.randint(9, 199) + 0.99,
            "duration_hours": hours,
            "rating": rating,
            "students_count": int(rnd.lognormvariate(6.2, 1.4)),
            "published_year": rnd.randint(2015, 2026),
            "instructor": {"id": person["_id"], "name": person["full_name"]},
            "platform": {"id": platform + 1, "name": name},
            "description": " ".join(body),
            "syllabus": [pick(d["module"]).format(topic=t) for t in topics[: rnd.randint(5, 9)]],
            "reviews": reviews,
            "url": f"{url}/course/{course_id}",
            "created_at": time.time(),
        }

    def batch(self, size: int) -> list[Course]:
        return [self.course() for _ in range(size)]
