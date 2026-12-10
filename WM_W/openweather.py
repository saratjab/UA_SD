from __future__ import annotations

import json
import os
import socket
import sys
import urllib.error
import urllib.parse
import urllib.request
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from common.reloadable import ReloadableFile, write_atomic

LOGGER = logging.getLogger("wm_w.openweather")

DEFAULT_URL = "https://api.openweathermap.org/data/2.5/weather"
FROST_BELOW_C = 0.0
BAD_GROUPS = {"Rain": "rain", "Drizzle": "drizzle", "Thunderstorm": "storm", "Snow": "snow"}


class WeatherError(Exception):
    pass

@dataclass(frozen=True)
class Reading:
    city: str
    temperature_c: float | None
    conditions: str
    bad: bool
    reason: str | None  
    resolved_name: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"city": self.city, "temperature_c": self.temperature_c, "conditions": self.conditions,
                "bad": self.bad, "reason": self.reason, "resolved_name": self.resolved_name}


def evaluate(city: str, data: dict[str, Any]) -> Reading:
    main = data.get("main") if isinstance(data.get("main"), dict) else {}
    temp = main.get("temp")
    temperature = float(temp) if isinstance(temp, (int, float)) and not isinstance(temp, bool) else None
    groups = [w.get("main") for w in data.get("weather") or [] if isinstance(w, dict) and isinstance(w.get("main"), str)]
    descriptions = [w.get("description") for w in data.get("weather") or []
                    if isinstance(w, dict) and isinstance(w.get("description"), str)]
    reasons: list[str] = []
    if temperature is not None and temperature < FROST_BELOW_C:
        reasons.append("frost")
    for group in groups:
        label = BAD_GROUPS.get(group)
        if label and label not in reasons:
            reasons.append(label)
    if isinstance(data.get("rain"), dict) and data["rain"] and not {"rain", "drizzle", "storm"} & set(reasons):
        reasons.append("rain")
    conditions = ", ".join(descriptions or groups) or "unknown"
    name = data.get("name") if isinstance(data.get("name"), str) else None
    return Reading(city, temperature, conditions[:64], bool(reasons), " + ".join(reasons) or None, name)


class ApiKeySource:    
    def __init__(self, path: str | None, environ: dict[str, str] | None = None) -> None:
        env = os.environ if environ is None else environ
        self.env_key = (env.get("OPENWEATHER_API_KEY") or "").strip()
        self.path = Path(path) if path else None
        self._file = (ReloadableFile(self.path, lambda text: text.strip(), min_interval=1.0,
                                     label=f"OpenWeather API key file {self.path}", on_reload=self._reloaded)
                      if self.path else None)

    def _reloaded(self, key: str | None) -> None:
        if key and not self.env_key:
            LOGGER.warning("OpenWeather API key reloaded from %s (…%s); no restart needed", self.path, key[-4:])

    def get(self) -> str:
        if self.env_key:
            return self.env_key
        return (self._file.get() if self._file is not None else None) or ""

    @property
    def source(self) -> str:
        return "OPENWEATHER_API_KEY" if self.env_key else str(self.path)

    def set(self, key: str) -> None:
        key = key.strip()
        if not key or len(key) > 128 or not key.isalnum():
            raise ValueError("an OpenWeather API key is 1-128 letters and digits")
        if self.env_key:
            raise ValueError("OPENWEATHER_API_KEY is set in the environment and wins over the file")
        if self.path is None:
            raise ValueError("no API key file configured")
        write_atomic(self.path, key + "\n", mode=0o600)
        self.get()


class OpenWeatherClient:
    def __init__(self, api_key: str | ApiKeySource | Callable[[], str], url: str = DEFAULT_URL,
                 timeout: float = 3.0) -> None:
        if isinstance(api_key, str):
            if not api_key:
                raise ValueError("an OpenWeather API key is required")
            self._key_source: Callable[[], str] = lambda: api_key
        else:
            self._key_source = api_key.get if isinstance(api_key, ApiKeySource) else api_key
        self._url, self._timeout = url, timeout

    def fetch(self, city: str) -> Reading:
        key = self._key_source()
        if not key:
            raise WeatherError("no OpenWeather API key (put it in the key file; it is re-read automatically)")
        query = urllib.parse.urlencode({"q": city, "appid": key, "units": "metric"})
        try:
            with urllib.request.urlopen(f"{self._url}?{query}", timeout=self._timeout) as response:
                data = json.loads(response.read(256 * 1024).decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise WeatherError({401: "OpenWeather rejected the API key", 404: "city not found",
                                429: "OpenWeather rate limit reached"}.get(exc.code, f"OpenWeather HTTP {exc.code}")) from None
        except (urllib.error.URLError, socket.timeout, TimeoutError, OSError) as exc:
            reason = getattr(exc, "reason", exc)
            raise WeatherError(f"OpenWeather unreachable ({reason})") from None
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise WeatherError("OpenWeather sent an invalid response") from None
        if not isinstance(data, dict):
            raise WeatherError("OpenWeather sent an invalid response")
        return evaluate(city, data)


def read_api_key(path: str | None) -> str:
    key = os.environ.get("OPENWEATHER_API_KEY", "").strip()
    if key or not path:
        return key
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read().strip()
    except OSError:
        return ""


def main(argv: list[str] | None = None) -> int:
    cities = (argv if argv is not None else sys.argv[1:]) or ["Alicante"]
    key = read_api_key(os.environ.get("OPENWEATHER_API_KEY_FILE", "secrets/openweather.key"))
    if not key:
        print("Set OPENWEATHER_API_KEY or create secrets/openweather.key", file=sys.stderr)
        return 2
    client = OpenWeatherClient(key)
    for city in cities:
        try:
            r = client.fetch(city)
            state = f"ALERT ({r.reason})" if r.bad else "OK"
            print(f"{city}: {r.temperature_c} °C, {r.conditions} -> {state}")
        except WeatherError as exc:
            print(f"{city}: {exc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
