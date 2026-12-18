"""Журнал на диску, який не може зупинити систему: якщо файл недоступний, пишемо лише в консоль."""
import logging
import logging.config
import os
import time
from pathlib import Path

import yaml

from app.config import VAR

MAX_BYTES, KEEP = 10 * 1024 * 1024, 5


class ResilientFileHandler(logging.Handler):
    broken_since: float | None = None   # видно на панелі моніторингу

    def __init__(self, name: str | None = None):
        super().__init__()
        self.path = VAR / "logs" / f"{name or os.getenv('SERVICE', 'app')}.log"
        self._retry_at = 0.0

    def _rotate(self) -> None:
        if self.path.exists() and self.path.stat().st_size > MAX_BYTES:
            for i in range(KEEP - 1, 0, -1):
                old = self.path.with_suffix(f".log.{i}")
                if old.exists():
                    old.replace(self.path.with_suffix(f".log.{i + 1}"))
            self.path.replace(self.path.with_suffix(".log.1"))

    def emit(self, record: logging.LogRecord) -> None:
        if time.monotonic() < self._retry_at:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._rotate()
            with self.path.open("a", encoding="utf-8") as f:
                f.write(self.format(record) + "\n")
            ResilientFileHandler.broken_since = None
        except OSError:
            ResilientFileHandler.broken_since = ResilientFileHandler.broken_since or time.time()
            self._retry_at = time.monotonic() + 2


def check() -> None:
    """Якщо журнал був недоступний, пробуємо записати в нього знову."""
    if ResilientFileHandler.broken_since:
        logging.getLogger("app.logs").warning("log file is unavailable, messages go to the console only")


def setup(service: str) -> None:
    os.environ.setdefault("SERVICE", service)
    config = yaml.safe_load(Path("config/logging.yaml").read_text(encoding="utf-8"))
    if level := os.getenv("LOG_LEVEL"):
        for name, logger in config["loggers"].items():
            if name.startswith(("app", "db.")):
                logger["level"] = level.upper()
    logging.config.dictConfig(config)
    if service == "tests":
        logging.disable(logging.CRITICAL)
