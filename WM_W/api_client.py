from __future__ import annotations

import json
import socket
import ssl
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class CentralUnavailable(Exception):
    pass

class CentralRejected(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status


class ApiCentralClient:
    def __init__(self, base_url: str, token: str, *, ca_file: str | None = None, timeout: float = 4.0) -> None:
        self._base = base_url.rstrip("/") + "/api/v1"
        self._token = token
        self._timeout = timeout
        self._context: ssl.SSLContext | None = None
        if base_url.lower().startswith("https://"):
            self._context = ssl.create_default_context()
            if ca_file:
                self._context.load_verify_locations(cafile=ca_file)

    def weather(self) -> dict[str, Any]:
        return self._call("GET", "weather")

    def raise_alert(self, location: str, reason: str, temperature_c: float | None, conditions: str | None) -> dict[str, Any]:
        return self._call("PUT", f"weather/alerts/{_seg(location)}",
                          {"reason": reason, "temperature_c": temperature_c, "conditions": conditions})

    def cancel_alert(self, location: str) -> dict[str, Any] | None:
        try:
            return self._call("DELETE", f"weather/alerts/{_seg(location)}")
        except CentralRejected as exc:
            if exc.status == 404:
                return None
            raise

    def put_reading(self, location: str, reading: dict[str, Any]) -> dict[str, Any]:
        return self._call("PUT", f"weather/readings/{_seg(location)}", reading)

    def put_status(self, status: dict[str, Any]) -> dict[str, Any]:
        return self._call("PUT", "weather/status", status)

    def forget_reading(self, location: str) -> None:
        self._call("DELETE", f"weather/readings/{_seg(location)}")

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        request = urllib.request.Request(f"{self._base}/{path}", data=data, method=method)
        request.add_header("Authorization", f"Bearer {self._token}")
        request.add_header("Accept", "application/json")
        if data is not None:
            request.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=self._timeout, context=self._context) as response:
                raw = response.read(512 * 1024)
        except urllib.error.HTTPError as exc:
            try:
                message = json.loads(exc.read(4096).decode("utf-8")).get("error", exc.reason)
            except Exception:
                message = str(exc.reason)
            if exc.code >= 500 or exc.code == 502:
                raise CentralUnavailable(f"API_Central HTTP {exc.code}") from None
            raise CentralRejected(exc.code, str(message)) from None
        except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, ssl.SSLError, OSError) as exc:
            raise CentralUnavailable(str(getattr(exc, "reason", exc))) from None
        try:
            return json.loads(raw.decode("utf-8")) if raw else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise CentralUnavailable("API_Central sent an invalid response") from None


def _seg(location: str) -> str:
    return urllib.parse.quote(location, safe="")
