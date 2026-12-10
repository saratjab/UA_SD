from __future__ import annotations

import logging
import os
import tempfile
import threading
import time
from pathlib import Path
from typing import Callable, Generic, TypeVar

LOGGER = logging.getLogger(__name__)

T = TypeVar("T")


class ReloadableFile(Generic[T]):
    def __init__(self, path: str | Path, parse: Callable[[str], T], *, min_interval: float = 0.5,
                 label: str | None = None, on_reload: Callable[[T | None], None] | None = None) -> None:
        self.path = Path(path)
        self._parse = parse
        self._min_interval = min_interval
        self._label = label or str(self.path)
        self._on_reload = on_reload
        self._lock = threading.Lock()
        self._mtime: int | None = None
        self._loaded = False
        self._last_check = float("-inf")
        self._value: T | None = None
        self.error: str | None = None
        self.version = 0

    def get(self, *, force: bool = False) -> T | None:
        changed_value: list[T | None] = []
        with self._lock:
            now = time.monotonic()
            if not force and self._loaded and now - self._last_check < self._min_interval:
                return self._value
            self._last_check = now
            try:
                mtime: int | None = self.path.stat().st_mtime_ns
            except OSError:
                mtime = None
            if self._loaded and mtime == self._mtime and not force:
                return self._value
            first = not self._loaded
            self._loaded = True
            self._mtime = mtime
            if mtime is None:
                if self._value is not None:
                    LOGGER.warning("%s was removed; keeping the last value", self._label)
                return self._value
            try:
                value = self._parse(self.path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                if self.error != str(exc):
                    LOGGER.error("%s could not be read (%s); keeping the last value", self._label, exc)
                self.error = str(exc)
                return self._value
            self.error = None
            if value != self._value or first:
                self._value = value
                self.version += 1
                if not first:
                    LOGGER.info("%s changed on disk: reloaded (no restart needed)", self._label)
                changed_value.append(value)
            result = self._value
        if changed_value and self._on_reload is not None:
            try:
                self._on_reload(changed_value[0])
            except Exception: 
                LOGGER.exception("Reload callback for %s failed", self._label)
        return result


def write_atomic(path: str | Path, text: str, mode: int = 0o600) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{target.name}-", dir=str(target.parent))
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        try:
            os.replace(tmp, target)
        except OSError:
            os.unlink(tmp)
            with open(target, "w", encoding="utf-8") as handle:
                handle.write(text)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
