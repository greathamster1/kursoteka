"""Сценарії відмов: вимикає кожен елемент під навантаженням і записує, що сталося з рештою.

Запуск з папки проєкту (система має працювати):  python bench/failures.py
Результат: bench/results/failures.json. Потрібні лише Docker і Python, без бібліотек.
"""
import json
import subprocess
import time
import urllib.request
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote

BASE = "http://localhost:8000"
OUT = Path(__file__).parent / "results"


def call(path: str, method: str = "GET", data: dict | None = None):
    request = urllib.request.Request(BASE + path, method=method, data=json.dumps(data).encode() if data else None,
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=15) as r:
            return r.status, json.load(r)
    except HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def stats() -> dict:
    return call("/api/stats")[1]


def brief(s: dict) -> dict:
    return {"queues": {q["name"]: q["size"] for q in s["queues"]}, "rate": {n["name"]: n["rate"] for n in s["nodes"]},
            "docs": {n["name"]: n["primary"] + n["replica"] for n in s["nodes"]}, "saved": s["totals"]["saved"],
            "accepted": s["totals"]["accepted"], "search_docs": s["totals"]["search_docs"], "up": {x["name"]: x["up"] for x in [*s["nodes"], *s["services"]]}}


def mean_rates(seconds: int) -> dict:
    samples = []
    for _ in range(seconds):
        samples.append(stats())
        time.sleep(1)
    names = [n["name"] for n in samples[0]["nodes"]]
    return {n: round(sum(next(x["rate"] for x in s["nodes"] if x["name"] == n) for s in samples) / len(samples)) for n in names}


def probes() -> dict:
    """Що бачить користувач, поки елемент вимкнено."""
    out = {}
    for name, path in (("пошук", f"/api/search?q={quote('аналіз даних')}&size=3&hours_min={int(time.time()) % 5 + 1}"),
                       ("пошук за навичкою", "/api/search?q=Docker&size=3"), ("каталог", "/api/search?price_max=50&size=3")):
        status, body = call(path)
        out[name] = {"http": status, "total": body.get("total"), "source": body.get("source"), "ms": body.get("ms"), "notice": body.get("notice")}
    ids = [i["course_id"] for i in call("/api/search?size=20")[1].get("items", [])]
    cards = [call(f"/api/courses/{i}") for i in ids]
    out["картки"] = {"asked": len(ids), "ok": sum(c[0] == 200 for c in cards), "served_by": sorted({c[1].get("served_by") for c in cards if c[0] == 200})}
    status, body = call(f"/api/courses/{ids[0]}/similar?skill=Python") if ids else (0, {})
    out["рекомендації"] = {"http": status, "found": len(body.get("items", [])), "notice": body.get("notice")}
    return out


def wait_drained(limit: int = 240) -> float:
    started = time.time()
    while time.time() - started < limit:
        s = stats()
        if sum(q["size"] for q in s["queues"]) < 600 and not any(q["spill_mb"] for q in s["queues"]) and all(q["breaker"] == "closed" for q in s["queues"]):
            return round(time.time() - started, 1)
        time.sleep(1)
    return -1


def settle() -> dict:
    """Зупиняє генератор, чекає порожніх черг і звіряє: прийнято == записано."""
    call("/api/control", "PUT", {"write_rate": 0})
    time.sleep(3)
    for _ in range(120):
        s = stats()
        if not any(q["size"] for q in s["queues"]):
            break
        time.sleep(1)
    time.sleep(4)
    s = stats()
    replicas = sum(n["replica"] for n in s["nodes"])
    return {"accepted": s["totals"]["accepted"], "primary": s["totals"]["saved"], "replicas": replicas, "search": s["totals"]["search_docs"],
            "lost": s["totals"]["accepted"] - s["totals"]["saved"], "nodes": {n["name"]: [n["primary"], n["replica"], n["handoff"]] for n in s["nodes"]}}


def outage(service: str, rate: int, seconds: int) -> dict:
    call("/api/control", "PUT", {"write_rate": rate, "read_rate": 20})
    time.sleep(8)
    before_rates, before = mean_rates(6), brief(stats())
    compose("stop", service)
    time.sleep(4)
    during_rates = mean_rates(seconds)
    during, seen = brief(stats()), probes()
    back = time.time()
    compose("start", service)
    time.sleep(3)
    drained = wait_drained()
    print(f"{service}: черги під час відмови {during['queues']}, відновлення {drained} с")
    return {"before": {"rates": before_rates, **before}, "during": {"rates": during_rates, **during}, "user_sees": seen,
            "recovery_s": round(time.time() - back, 1), "after": settle()}


def overflow(choice: str) -> dict:
    """Переповнення черги вузла 2 і вибір адміністратора: clear | spill | handoff."""
    call("/api/control", "PUT", {"write_rate": 1500, "queue_limit": 10000})
    time.sleep(5)
    compose("stop", "mongo2")
    alert = None
    for _ in range(90):
        s = stats()
        if s["alerts"]:
            alert = s["alerts"][0]
            break
        time.sleep(1)
    throttled = stats()["control"]["allowed_rate"]
    _, answer = call(f"/api/queues/node2/{choice}", "POST", {"x": 1})
    time.sleep(8)
    s = stats()
    state = {"queue": next(q["size"] for q in s["queues"] if q["name"] == "node2"), "mode": next(q["mode"] for q in s["queues"] if q["name"] == "node2"),
             "spill_mb": next(q["spill_mb"] for q in s["queues"] if q["name"] == "node2"), "handoff": {n["name"]: n["handoff"] for n in s["nodes"]},
             "allowed_rate": s["control"]["allowed_rate"]}
    compose("start", "mongo2")
    time.sleep(6)
    drained = wait_drained()
    result = {"alert": alert, "allowed_rate_at_alert": throttled, "answer": answer, "after_choice": state, "recovery_s": drained, "after": settle()}
    call("/api/control", "PUT", {"queue_limit": 100000})
    print(f"overflow/{choice}: {state}, після відновлення {result['after']}")
    return result


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    report = {}
    for service in ("mongo2", "cache", "graph", "opensearch", "queue", "writer"):
        report[service] = outage(service, 1000, 15)
    for choice in ("spill", "handoff", "clear"):
        report[f"overflow_{choice}"] = overflow(choice)
    (OUT / "failures.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    print("збережено bench/results/failures.json")
