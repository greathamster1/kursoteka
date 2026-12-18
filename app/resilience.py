"""Відмовостійкість: повторні спроби (retry), запобіжник (circuit breaker), backpressure."""
import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable

log = logging.getLogger("app.resilience")


class Unavailable(Exception):
    """База тимчасово недоступна: має сенс повторити пізніше."""


class BadData(Exception):
    """База відхилила самі дані: повторювати марно."""


class CircuitBreaker:
    """Три стани:
    closed     — усе працює, запити проходять;
    open       — база лежить, запити відхиляються одразу, без очікування тайм-ауту;
    half_open  — пауза минула, пропускаємо одну пробу: вдала закриває коло, невдала знову відкриває.
    """

    def __init__(self, name: str, threshold: int = 3, pause: float = 2.0, clock: Callable[[], float] = time.monotonic):
        self.name, self.threshold, self.pause, self._clock = name, threshold, pause, clock
        self.state = "closed"
        self.failures = 0
        self._opened_at = 0.0

    def allow(self) -> bool:
        if self.state == "open" and self._clock() - self._opened_at >= self.pause:
            self.state = "half_open"
            return True
        return self.state == "closed"

    def success(self) -> None:
        if self.state != "closed":
            log.info("breaker %s: %s -> closed", self.name, self.state)
        self.state, self.failures = "closed", 0

    def failure(self, reason: str = "") -> None:
        self.failures += 1
        if self.state == "half_open" or self.failures >= self.threshold:
            if self.state == "closed":
                log.error("breaker %s: closed -> open after %d failures: %s", self.name, self.failures, reason)
            self.state, self._opened_at = "open", self._clock()

    async def call(self, action: Callable[[], Awaitable], timeout: float | None = None):
        """Виконує запит через запобіжник. Помилки даних не вважаються відмовою бази."""
        if not self.allow():
            raise Unavailable(f"{self.name}: запобіжник відкрито")
        try:
            result = await asyncio.wait_for(action(), timeout)
        except BadData:
            self.success()
            raise
        except asyncio.CancelledError:
            if self.state == "half_open":
                self.failure()
            raise
        except Exception as e:
            self.failure(f"{type(e).__name__} {e}"[:160])
            raise Unavailable(f"{self.name}: {type(e).__name__}") from e
        self.success()
        return result


def backoff(attempt: int, base: float = 0.1, cap: float = 2.0) -> float:
    """Експоненційна пауза з випадковим розкидом (full jitter).

    Без розкиду всі клієнти повторювали б запит одночасно й знову перевантажили б базу.
    """
    return random.uniform(0, min(cap, base * 2 ** attempt))


async def retry(action: Callable[[], Awaitable], attempts: int = 3, base: float = 0.1):
    """Повторює лише тимчасові збої. Безпечно, бо всі записи в системі ідемпотентні."""
    for attempt in range(attempts):
        try:
            return await action()
        except Unavailable:
            if attempt == attempts - 1:
                raise
            await asyncio.sleep(backoff(attempt, base))


def allowed_rate(target: float, fill: float, soft: float = 0.5) -> float:
    """Backpressure: до 50% заповнення черги — повна швидкість, далі лінійно до нуля при 100%."""
    if fill <= soft:
        return target
    return max(0.0, target * (1 - fill) / (1 - soft))
