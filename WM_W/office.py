from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from common import messages
from common.event_panel import feed

from .api_client import ApiCentralClient, CentralRejected, CentralUnavailable
from .cities import CityList, location_key
from .openweather import OpenWeatherClient, Reading, WeatherError

LOGGER = logging.getLogger("wm_w")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


@dataclass
class CityState:
    city: str
    reading: Reading | None = None
    error: str | None = None
    checked_at: str | None = None
    observed_at: str | None = None   
    alert_in_central: bool = False

    def as_dict(self) -> dict[str, Any]:
        r = self.reading
        return {"city": self.city, "temperature_c": r.temperature_c if r else None,
                "conditions": r.conditions if r else None, "bad": r.bad if r else None,
                "reason": r.reason if r else None, "error": self.error, "checked_at": self.checked_at,
                "observed_at": self.observed_at, "stale": self.error is not None and r is not None,
                "alert_in_central": self.alert_in_central}


@dataclass
class CentralLink:
    reachable: bool | None = None
    message: str = "not contacted yet"
    since: str | None = None
    last_ok: str | None = None
    stations: dict[str, list[str]] = field(default_factory=dict)


class WeatherOffice:
    MAX_CALLS_PER_MINUTE = 60

    def __init__(self, cities: CityList, weather: OpenWeatherClient, central: ApiCentralClient,
                 *, interval: float = 4.0, clock: Callable[[], float] = time.monotonic,
                 max_calls_per_minute: int | None = None) -> None:
        self.cities, self.weather, self.central = cities, weather, central
        self.interval = interval
        self.max_calls_per_minute = max_calls_per_minute or self.MAX_CALLS_PER_MINUTE
        self._stretched_for: int | None = None
        self._clock = clock
        self._lock = threading.RLock()
        self._states: dict[str, CityState] = {}
        self._readings_in_central: set[str] = set()
        self.link = CentralLink()
        self.last_cycle: str | None = None
        self.cycles = 0
        self._wake = threading.Event()
        self.openweather_ok: bool | None = None
        self.openweather_error: str | None = None

    def tick(self) -> None:
        if self.cities.reload_if_changed():
            LOGGER.info("Cities file changed: now watching %s", ", ".join(self.cities.names()) or "no city")
            feed().record("LOCAL", "cities file", "CITIES_RELOADED", detail=", ".join(self.cities.names()))
        names = self.cities.names()
        self._check_weather(names)
        self._sync_central(names)
        with self._lock:
            self.cycles += 1
            self.last_cycle = _now()

    def _check_weather(self, names: list[str]) -> None:
        failures: list[str] = []
        with self._lock:
            for key in [k for k in self._states if k not in {location_key(n) for n in names}]:
                del self._states[key]
        for city in names:
            key = location_key(city)
            with self._lock:
                state = self._states.setdefault(key, CityState(city))
                state.city = city
                before = state.reading
            try:
                reading = self.weather.fetch(city)
            except WeatherError as exc:
                with self._lock:
                    if state.error != str(exc):
                        LOGGER.warning("%s: %s (keeping the last known state)", city, exc)
                        feed().record("IN", "OpenWeather", "WEATHER_ERROR", detail=f"{city}: {exc}")
                    state.error, state.checked_at = str(exc), _now()
                failures.append(str(exc))
                continue
            with self._lock:
                state.reading, state.error, state.checked_at = reading, None, _now()
                state.observed_at = state.checked_at
            if before is None or before.bad != reading.bad or before.reason != reading.reason:
                verdict = f"BAD WEATHER ({reading.reason})" if reading.bad else "good weather"
                LOGGER.info("%s: %s °C, %s -> %s", city, _fmt(reading.temperature_c), reading.conditions, verdict)
                feed().record("IN", "OpenWeather", "WEATHER_BAD" if reading.bad else "WEATHER_GOOD",
                              detail=f"{city}: {_fmt(reading.temperature_c)} °C, {reading.conditions}")

        if names:
            self._note_openweather(len(failures) < len(names), failures[0] if failures else None)

    def _note_openweather(self, ok: bool, error: str | None) -> None:
        with self._lock:
            before, self.openweather_ok, self.openweather_error = self.openweather_ok, ok, None if ok else error
        if ok and before is False:
            LOGGER.warning("%s", messages.WEATHER_RESTORED)
            feed().record("IN", "OpenWeather", "OPENWEATHER_RESTORED", detail=messages.WEATHER_RESTORED)
        elif not ok and before is not False:
            LOGGER.error("%s (%s); the last known weather and any active alerts are kept", messages.WEATHER_UNAVAILABLE,
                         error)
            feed().record("IN", "OpenWeather", "OPENWEATHER_UNAVAILABLE",
                          detail=f"{messages.WEATHER_UNAVAILABLE} ({error})")

    def _sync_central(self, names: list[str]) -> None:
        try:
            with self._lock:
                status = {"openweather": "unknown" if self.openweather_ok is None
                          else "ok" if self.openweather_ok else "down",
                          "error": self.openweather_error, "cities": len(names),
                          "interval_seconds": round(self.cycle_seconds(), 1)}
            try:
                self.central.put_status(status)  
            except CentralRejected as exc:
                if exc.status != 404: 
                    raise
            view = self.central.weather()
            active = {location_key(a.get("location")): a for a in view.get("alerts") or [] if isinstance(a, dict)}
            watched = {location_key(n) for n in names}
            with self._lock:
                states = {k: s for k, s in self._states.items()}
            for key, state in states.items():
                if state.reading is None:
                    continue
                reading = state.reading
                self.central.put_reading(state.city, {"temperature_c": reading.temperature_c,
                                                      "conditions": reading.conditions, "bad": reading.bad,
                                                      "reason": reading.reason,
                                                      "observed_at": state.observed_at})
                self._readings_in_central.add(key)
                current = active.get(key)
                if reading.bad and (current is None or current.get("reason") != reading.reason):
                    result = self.central.raise_alert(state.city, reading.reason or "bad weather",
                                                      reading.temperature_c, reading.conditions)
                    stations = result.get("stations") or []
                    LOGGER.warning("ALERT sent to API_Central for %s (%s): stations %s go out of service "
                                   "after any irrigation in progress ends", state.city, reading.reason,
                                   ", ".join(stations) or "none")
                    feed().record("OUT", "API_Central", "WEATHER_ALERT", detail=f"{state.city}: {reading.reason}; "
                                  f"stations {', '.join(stations) or 'none'}")
                    active[key] = {"location": state.city, "reason": reading.reason, "stations": stations}
                elif not reading.bad and current is not None:
                    self._cancel(state.city)
                    active.pop(key, None)
            for key, alert in list(active.items()):
                if key not in watched:
                    self._cancel(alert.get("location") or key)
                    active.pop(key, None)
            for key in list(self._readings_in_central - watched):
                self.central.forget_reading(key)
                self._readings_in_central.discard(key)
            with self._lock:
                for key, state in self._states.items():
                    state.alert_in_central = key in active
                self.link.stations = {a.get("location") or k: a.get("stations") or [] for k, a in active.items()}
            self._central_ok()
        except CentralUnavailable as exc:
            self._central_down(f"API_Central unreachable ({exc}); will retry in {self.interval:g} s")
        except CentralRejected as exc:
            self._central_down(f"API_Central refused WM_W: {exc}. Check WEATHER_API_TOKEN / API_CENTRAL_URL")

    def _cancel(self, location: str) -> None:
        result = self.central.cancel_alert(location)
        stations = (result or {}).get("stations") or []
        LOGGER.info("Alert for %s CANCELLED in API_Central: stations %s back in service",
                    location, ", ".join(stations) or "none")
        feed().record("OUT", "API_Central", "WEATHER_ALERT_CANCELLED",
                      detail=f"{location}; stations {', '.join(stations) or 'none'}")

    def _central_ok(self) -> None:
        with self._lock:
            was = self.link.reachable
            self.link.reachable, self.link.message, self.link.last_ok = True, "connected", _now()
            if was is not True:
                self.link.since = self.link.last_ok
        if was is not True:
            LOGGER.info("API_Central reachable")
            feed().record("IN", "API_Central", "API_CENTRAL_REACHABLE")

    def _central_down(self, message: str) -> None:
        with self._lock:
            changed = self.link.reachable is not False or self.link.message != message
            if self.link.reachable is not False:
                self.link.since = _now()
            self.link.reachable, self.link.message = False, message
        if changed:
            LOGGER.warning("%s", message)
            feed().record("OUT", "API_Central", "API_CENTRAL_UNREACHABLE", detail=message)

    def cycle_seconds(self) -> float:
        count = len(self.cities.names())
        needed = count * 60.0 / self.max_calls_per_minute
        if needed > self.interval:
            if self._stretched_for != count:
                self._stretched_for = count
                LOGGER.warning("%d cities every %g s would be %.0f OpenWeather calls/min (limit %d): checking every "
                               "%.1f s instead. Remove cities to check more often.", count, self.interval,
                               count * 60.0 / self.interval, self.max_calls_per_minute, needed)
            return needed
        self._stretched_for = None
        return self.interval

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            started = self._clock()
            try:
                self.tick()
            except Exception:
                LOGGER.exception("WM_W cycle failed; continuing")
            self._wake.clear()
            remaining = max(0.0, self.cycle_seconds() - (self._clock() - started))
            if self._wake.wait(remaining):
                continue
            if stop.is_set():
                break

    def wake(self) -> None:
        self._wake.set()

    def snapshot(self) -> dict[str, Any]:
        names = self.cities.names()
        with self._lock:
            rows = []
            for city in names:
                state = self._states.get(location_key(city))
                rows.append(state.as_dict() if state else CityState(city).as_dict())
            return {"cities": rows, "cities_file": str(self.cities.path), "file_problems": list(self.cities.problems),
                    "interval_seconds": round(self.cycle_seconds(), 1), "last_cycle": self.last_cycle,
                    "cycles": self.cycles,
                    "openweather": {"ok": self.openweather_ok, "error": self.openweather_error,
                                    "message": (messages.WEATHER_UNAVAILABLE if self.openweather_ok is False
                                                else None)},
                    "central": {"reachable": self.link.reachable, "message": self.link.message,
                                "since": self.link.since, "last_ok": self.link.last_ok,
                                "alerts": dict(self.link.stations)}}


def _fmt(value: float | None) -> str:
    return "?" if value is None else f"{value:.1f}"
