"""Навантажувальне тестування всієї системи: RPS і час відповіді на кожному рівні.

Запуск з папки проєкту:  python bench/load.py      Результат: bench/results/load.json
"""
import json
import time

from failures import OUT, call, stats

WRITE_LEVELS = [10, 500, 1000, 2000, 3000, 4000, 5000]
READ_LEVELS = [10, 50, 100, 200, 400]


def measure(write: int, read: int, warm: int = 12, seconds: int = 15) -> dict:
    call("/api/control", "PUT", {"write_rate": write, "read_rate": read, "update_rate": 0})
    time.sleep(warm)
    first, samples = stats(), []
    for _ in range(seconds):
        time.sleep(1)
        samples.append(stats())
    last = samples[-1]
    span = last["at"] - first["at"]
    row = {"write_target": write, "read_target": read,
           "accepted": round((last["totals"]["accepted"] - first["totals"]["accepted"]) / span),
           "saved": round((last["totals"]["saved"] - first["totals"]["saved"]) / span),
           "indexed": round((last["totals"]["search_docs"] - first["totals"]["search_docs"]) / span),
           "max_queue": max(q["size"] for q in last["queues"]), "allowed": last["control"]["allowed_rate"],
           **{f"{k}_{p}": last["reads"][k][p] for k in ("card", "search") for p in ("rps", "p50", "p95")}}
    print(row, flush=True)
    return row


def drain() -> None:
    call("/api/control", "PUT", {"write_rate": 0, "read_rate": 0})
    while sum(q["size"] for q in stats()["queues"]):
        time.sleep(1)


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    report = {"reads_idle": [measure(0, r) for r in READ_LEVELS]}
    report["reads_under_write"] = [measure(1000, r) for r in READ_LEVELS]
    drain()
    report["writes"] = []
    for level in WRITE_LEVELS:
        report["writes"].append(measure(level, 20, seconds=20))
        drain()
    (OUT / "load.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
