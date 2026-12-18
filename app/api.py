"""Вхідний адаптер читання: HTTP API, потік статистики (SSE) та веб-інтерфейс.

Масовий запис приймає окремий процес (ingest_api.py), тому він не сповільнює пошук.
"""
import asyncio
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path

import orjson
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app import config, logs
from app.adapters.falkor_graph import FalkorGraph
from app.adapters.mongo_store import MongoCourseStore
from app.adapters.opensearch_index import OpenSearchIndex
from app.adapters.redis_cache import RedisCache
from app.adapters.redis_queue import StreamQueue
from app.application.commands import ChangePrice
from app.application.queries import Recommendations, SearchCourses
from app.generator.catalog import catalog
from app.monitor import Control, Monitor
from app.resilience import Unavailable

logs.setup("backend")
log = logging.getLogger("app.api")
STATIC = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = app.state
    s.store, s.index, s.graph = MongoCourseStore(), OpenSearchIndex(config.OPENSEARCH_URL), FalkorGraph(config.GRAPH_URL)
    s.cache, s.queue = RedisCache(config.CACHE_URL), StreamQueue(config.QUEUE_URL)
    s.change_price = ChangePrice(s.queue, s.store.ring)
    s.search, s.recommend = SearchCourses(s.index, s.store, s.cache), Recommendations(s.graph, s.cache)
    s.control = Control()
    s.monitor = Monitor(s.store, s.index, s.graph, s.cache, s.queue, s.search, s.control)
    tasks = [asyncio.create_task(s.monitor.run()), asyncio.create_task(s.monitor.verify_counters())]
    log.info("backend started")
    yield
    for task in tasks:
        task.cancel()
    await asyncio.gather(*(x.close() for x in (s.store, s.index, s.graph, s.cache, s.queue)), return_exceptions=True)
    log.info("backend stopped")


app = FastAPI(title="Курсотека", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.exception_handler(Unavailable)
async def unavailable(_: Request, e: Unavailable):
    return JSONResponse({"detail": str(e)}, 503, headers={"Retry-After": "1"})


def reply(data) -> Response:
    return Response(orjson.dumps(data), media_type="application/json")


# --- зміни -------------------------------------------------------------------
class Price(BaseModel):
    price_usd: float = Field(ge=0, le=10_000)


@app.patch("/api/courses/{course_id}/price", status_code=202)
async def change_price(course_id: str, body: Price, request: Request):
    await request.app.state.change_price(course_id, body.price_usd)
    request.app.state.monitor.updated += 1
    return {"queued": True}


# --- читання -----------------------------------------------------------------
@app.get("/api/search")
async def search(request: Request, q: str = Query("", max_length=200), level: str | None = None, language: str | None = None,
                 category: str | None = None, skill: list[str] | None = Query(None), price_min: float | None = None,
                 price_max: float | None = None, hours_min: int | None = None, hours_max: int | None = None,
                 rating_min: float | None = None, sort: str | None = None, page: int = Query(0, ge=0, le=499),
                 size: int = Query(12, ge=1, le=20), shadow: bool = False):
    started = time.perf_counter()
    filters = {"level": level, "language": language, "category": category, "skills": skill, "price_min": price_min, "price_max": price_max,
               "hours_min": hours_min, "hours_max": hours_max, "rating_min": rating_min}
    result = await request.app.state.search(q, filters, sort, page, size, quiet=shadow)
    request.app.state.monitor.seen("search", started)
    return reply(result)


@app.get("/api/courses/{course_id}")
async def course(course_id: str, request: Request):
    started = time.perf_counter()
    doc, node = await request.app.state.store.get(course_id)
    request.app.state.monitor.seen("card", started)
    if not doc:
        raise HTTPException(404, "Такого курсу немає")
    return reply({**doc, "served_by": node, "shard": request.app.state.store.ring.shard(course_id) + 1})


@app.get("/api/courses/{course_id}/similar")
async def similar(course_id: str, request: Request, skill: list[str] = Query(...)):
    return reply(await request.app.state.recommend.similar(course_id, skill))


@app.get("/api/instructors/{instructor_id}")
async def instructor(instructor_id: int, request: Request):
    store = request.app.state.store
    person = await store.instructor(instructor_id)
    if not person:
        raise HTTPException(404, "Такого викладача немає")
    return reply({**person, "courses": await store.by_instructor(instructor_id)})


@app.get("/api/professions/{name}")
async def profession(name: str, request: Request):
    return reply(await request.app.state.recommend.path(name))


@app.get("/api/dictionaries")
async def dictionaries(request: Request):
    data = catalog()
    return reply({"categories": list(data["by_category"]), "professions": list(data["professions"]),
                  "skills": [s["name"] for s in data["skills"]], "arcs": request.app.state.store.ring.arcs()})


# --- керування та моніторинг ---------------------------------------------------
class Settings(BaseModel):
    write_rate: int | None = Field(None, ge=0, le=5000)
    read_rate: int | None = Field(None, ge=0, le=500)
    update_rate: int | None = Field(None, ge=0, le=200)
    queue_limit: int | None = Field(None, ge=1000, le=1_000_000)


@app.get("/api/control")
async def get_control(request: Request):
    return request.app.state.monitor.orders()


@app.put("/api/control")
async def set_control(body: Settings, request: Request):
    if body.queue_limit:
        await request.app.state.queue.set_limit(body.queue_limit)
    request.app.state.control.update(body.model_dump(exclude_none=True))
    return request.app.state.monitor.orders()


@app.post("/api/queues/{name}/{action}")
async def queue_action(name: str, action: str, request: Request):
    """Три способи розвантажити чергу: clear — очистити, spill — на диск, handoff — сусіднім вузлам."""
    queue = request.app.state.queue
    if name not in config.QUEUES or action not in ("clear", "spill", "handoff", "normal") or (action == "handoff" and name not in config.NODES):
        raise HTTPException(404, "Невідома дія")
    if action == "clear":
        return {"dropped": await queue.clear(name)}
    await queue.set_mode(name, action)
    log.warning("queue %s: administrator chose %s", name, action)
    return {"mode": action}


@app.post("/api/cache/clear")
async def clear_cache(request: Request):
    await request.app.state.cache.clear()
    return {"cleared": True}


@app.get("/api/stats")
async def stats(request: Request):
    return reply(request.app.state.monitor.snapshot)


@app.get("/api/stats/stream")
async def stream(request: Request):
    monitor = request.app.state.monitor

    async def events():
        yield b"event: history\ndata: " + orjson.dumps(list(monitor.history)) + b"\n\n"
        while not await request.is_disconnected():
            yield b"data: " + orjson.dumps(monitor.snapshot) + b"\n\n"
            await monitor.next_tick()
    return StreamingResponse(events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/")
async def page():
    return FileResponse(STATIC / "index.html")
