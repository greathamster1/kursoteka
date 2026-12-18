"""Вхідний адаптер запису: приймає пакети курсів і кладе їх у черги."""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from app import config, logs
from app.adapters.redis_queue import StreamQueue
from app.application.commands import IngestCourses
from app.domain.ring import HashRing
from app.resilience import Unavailable

logs.setup("ingest")
log = logging.getLogger("app.ingest")


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = app.state
    s.queue, s.full = StreamQueue(config.QUEUE_URL), False
    s.ingest = IngestCourses(s.queue, HashRing(len(config.NODES)))
    watcher = asyncio.create_task(watch_queues(s))
    log.info("ingest started")
    yield
    watcher.cancel()
    await s.queue.close()
    log.info("ingest stopped")


async def watch_queues(s) -> None:
    """Останній рубіж backpressure: якщо генератор не слухає порад, повна черга нічого не прийме."""
    while True:
        try:
            s.full = max((await s.queue.sizes()).values()) >= await s.queue.limit()
        except Unavailable:
            pass
        await asyncio.sleep(0.3)


app = FastAPI(title="Курсотека: запис", lifespan=lifespan)


@app.post("/ingest")
async def ingest(request: Request):
    s = request.app.state
    if s.full:
        return JSONResponse({"detail": "черга заповнена"}, 429, headers={"Retry-After": "1"})
    try:
        return {"accepted": await s.ingest(await request.body())}
    except ValidationError as e:
        return JSONResponse({"detail": e.errors(include_url=False, include_input=False, include_context=False)[:3]}, 422)
    except Unavailable as e:
        return JSONResponse({"detail": str(e)}, 503, headers={"Retry-After": "1"})
