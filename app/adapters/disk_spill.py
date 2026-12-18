"""Вивантаження черги на диск: файл із записами «вид, довжина, контрольна сума, стиснені дані»."""
import asyncio
import logging
import os
import struct
import zlib
from collections.abc import Iterator
from pathlib import Path

from app.adapters.redis_queue import Entry
from app.config import VAR

log = logging.getLogger("app.spill")
HEADER = struct.Struct(">2sIII")   # вид даних, довжина, контрольна сума, кількість курсів


class DiskSpill:
    def __init__(self, folder: Path = VAR / "spill"):
        self.folder = folder

    def _file(self, queue: str) -> Path:
        return self.folder / f"{queue}.bin"

    def _append(self, queue: str, entries: list[Entry]) -> None:
        self.folder.mkdir(parents=True, exist_ok=True)
        with self._file(queue).open("ab") as f:
            for e in entries:
                f.write(HEADER.pack(e.kind.encode(), len(e.raw), zlib.crc32(e.raw), e.n) + e.raw)
            f.flush()
            os.fsync(f.fileno())   # лише після цього повідомлення можна прибрати з черги

    async def append(self, queue: str, entries: list[Entry]) -> None:
        await asyncio.to_thread(self._append, queue, entries)

    def records(self, queue: str) -> Iterator[Entry]:
        """Недописаний хвіст (вимкнули світло посеред запису) просто пропускаємо."""
        try:
            f = self._file(queue).open("rb")
        except FileNotFoundError:
            return
        with f:
            while len(head := f.read(HEADER.size)) == HEADER.size:
                kind, size, crc, n = HEADER.unpack(head)
                raw = f.read(size)
                if len(raw) != size or zlib.crc32(raw) != crc:
                    log.error("spill %s: damaged tail skipped", queue)
                    return
                yield Entry(b"", kind.rstrip(b"\0").decode(), raw, n)

    def has(self, queue: str) -> bool:
        return self._file(queue).exists()

    def size_mb(self, queue: str) -> float:
        return round(self._file(queue).stat().st_size / 1048576, 2) if self.has(queue) else 0.0

    def remove(self, queue: str) -> None:
        self._file(queue).unlink(missing_ok=True)
