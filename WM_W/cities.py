from __future__ import annotations

import os
import tempfile
import threading
from pathlib import Path

MAX_CITY = 64
HEADER = ("# WM_W cities: one per line (\"City\" or \"City,CC\"). Lines starting with # are ignored.\n"
          "# Edit this file at any time: WM_W reloads it within one cycle, no restart needed.\n")


def location_key(location: str | None) -> str:
    return (location or "").split(",", 1)[0].strip().casefold()


def clean_city(raw: str) -> str:
    city = " ".join(str(raw).split())
    if not 1 <= len(city) <= MAX_CITY or not location_key(city) \
            or not all(ch.isalnum() or ch in " ,.'-" for ch in city):
        raise ValueError(f"a city must be 1-{MAX_CITY} letters, digits, spaces or ,.'-")
    return city


class CityList:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._lock = threading.RLock()
        self._cities: list[str] = []
        self._mtime: float | None = None
        self.problems: list[str] = []
        self.reload_if_changed(force=True)

    def names(self) -> list[str]:
        with self._lock:
            return list(self._cities)

    def reload_if_changed(self, force: bool = False) -> bool:
        with self._lock:
            try:
                mtime = self.path.stat().st_mtime_ns
            except FileNotFoundError:
                mtime = None
            if not force and mtime == self._mtime:
                return False
            self._mtime = mtime
            cities, problems = [], []
            if mtime is not None:
                for number, line in enumerate(self.path.read_text(encoding="utf-8").splitlines(), 1):
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    try:
                        city = clean_city(line)
                    except ValueError as exc:
                        problems.append(f"line {number}: {exc}")
                        continue
                    if location_key(city) not in {location_key(c) for c in cities}:
                        cities.append(city)
            self.problems = problems
            changed = cities != self._cities
            self._cities = cities
            return changed

    def add(self, city: str) -> str:
        city = clean_city(city)
        with self._lock:
            if location_key(city) in {location_key(c) for c in self._cities}:
                raise ValueError(f"{city} is already in the list")
            self._cities.append(city)
            self._save()
        return city

    def change(self, old: str, new: str) -> str:
        new = clean_city(new)
        with self._lock:
            index = self._index(old)
            if location_key(new) != location_key(self._cities[index]) and \
                    location_key(new) in {location_key(c) for c in self._cities}:
                raise ValueError(f"{new} is already in the list")
            self._cities[index] = new
            self._save()
        return new

    def remove(self, city: str) -> str:
        with self._lock:
            removed = self._cities.pop(self._index(city))
            self._save()
        return removed

    def _index(self, city: str) -> int:
        key = location_key(city)
        for index, existing in enumerate(self._cities):
            if location_key(existing) == key:
                return index
        raise KeyError(f"{city} is not in the list")

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".cities-", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(HEADER + "".join(f"{c}\n" for c in self._cities))
        os.replace(tmp, self.path)
        self._mtime = self.path.stat().st_mtime_ns
