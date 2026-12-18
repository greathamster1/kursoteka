"""Тривалий запис на максимальній швидкості з паузою посередині.

Запуск:  python bench/soak.py 30       (хвилин)      Результат: bench/results/soak.json
"""
import json
import sys
import time

from failures import OUT, call, stats

minutes = float(sys.argv[1]) if len(sys.argv) > 1 else 30
OUT.mkdir(exist_ok=True)
rows, start = [], time.time()
pause = (minutes * 60 * 0.6, minutes * 60 * 0.6 + 60)     # одна хвилина без запису
call("/api/control", "PUT", {"write_rate": 5000, "read_rate": 20})
state = True
while (now := time.time() - start) < minutes * 60:
    wanted = not pause[0] <= now < pause[1]
    if wanted != state:
        call("/api/control", "PUT", {"write_rate": 5000 if wanted else 0})
        state = wanted
    s = stats()
    rows.append({"t": round(now), "accepted": s["totals"]["accepted"], "saved": s["totals"]["saved"], "indexed": s["totals"]["search_docs"],
                 "queue": {q["name"]: q["size"] for q in s["queues"]}, "allowed": s["control"]["allowed_rate"],
                 "card_p95": s["reads"]["card"]["p95"], "search_p95": s["reads"]["search"]["p95"]})
    (OUT / "soak.json").write_text(json.dumps(rows))
    time.sleep(5)
call("/api/control", "PUT", {"write_rate": 0})
print("збережено", rows[-1])
