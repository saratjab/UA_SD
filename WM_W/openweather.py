from __future__ import annotations

import json
import os
import socket
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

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


class OpenWeatherClient:
    def __init__(self, api_key: str, url: str = DEFAULT_URL, timeout: float = 3.0) -> None:
        if not api_key:
            raise ValueError("an OpenWeather API key is required")
        self._key, self._url, self._timeout = api_key, url, timeout

    def fetch(self, city: str) -> Reading:
        query = urllib.parse.urlencode({"q": city, "appid": self._key, "units": "metric"})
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
