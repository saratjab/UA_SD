from __future__ import annotations

import json
import logging
import os
import ssl
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import quote


LOGGER = logging.getLogger(__name__)

REGISTRY_NOT_RESPONDING = "WM_Registry is not responding."


class RegistryError(Exception):
    def __init__(self, message: str, status: int | None = None, error: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.error = error


TOKEN_FIELDS = ("token", "token_issued_at", "token_expires_at", "token_expires_epoch", "token_ttl_seconds")


class CredentialStore:

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._data: dict[str, Any] | None = None

    def load(self) -> dict[str, Any] | None:
        if self._data is not None:
            return dict(self._data)
        data = self._read_file()
        if data is not None:
            self._data = dict(data)
        return data

    def _read_file(self) -> dict[str, Any] | None:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as exc:
            LOGGER.error("Credential file %s is unreadable: %s", self.path, exc)
            return None
        if not isinstance(data, dict) or not isinstance(data.get("credential"), str):
            LOGGER.error("Credential file %s is malformed", self.path)
            return None
        return data

    def credential(self, ws_id: str) -> str | None:
        data = self.load()
        if data is None or data.get("ws_id") != ws_id:
            return None
        return data["credential"]

    def token(self, ws_id: str) -> str | None:
        data = self.load()
        if data is None or data.get("ws_id") != ws_id or not isinstance(data.get("token"), str):
            return None
        return data["token"]

    def token_info(self, ws_id: str, now: float | None = None) -> dict[str, Any]:
        data = self.load()
        if data is None or data.get("ws_id") != ws_id or not isinstance(data.get("token"), str):
            return {"state": "NONE", "issued_at": None, "expires_at": None, "ttl_seconds": None,
                    "seconds_left": None}
        expires = data.get("token_expires_epoch")
        left = (float(expires) - (time.time() if now is None else now)) if isinstance(expires, (int, float)) else None
        return {"state": "EXPIRED" if left is not None and left <= 0 else "VALID",
                "issued_at": data.get("token_issued_at"), "expires_at": data.get("token_expires_at"),
                "ttl_seconds": data.get("token_ttl_seconds"),
                "seconds_left": None if left is None else max(0, round(left, 1))}

    def save_token(self, body: dict[str, Any]) -> None:
        data = self.load() or {}
        data.update({key: body.get(key) for key in TOKEN_FIELDS})
        self.save(data)

    def save(self, data: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".cred-", dir=str(self.path.parent))
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(data, handle, indent=2)
            os.replace(tmp, self.path)
            self._data = dict(data) if isinstance(data.get("credential"), str) else None
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def delete(self) -> bool:
        self._data = None
        try:
            self.path.unlink()
            return True
        except FileNotFoundError:
            return False


class RegistryClient:
    def __init__(self, base_url: str, ssl_context: ssl.SSLContext | None, timeout: float = 10.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.ssl_context = ssl_context
        self.timeout = timeout
        if self.base_url.startswith("http://") and ssl_context is not None:
            raise ValueError("WM_Registry URL must use https:// when TLS is required")

    def register(self, ws_id: str, location: str, *, enrollment_token: str | None = None,
                 credential: str | None = None) -> tuple[int, dict[str, Any]]:
        headers = {"Content-Type": "application/json"}
        if credential:
            headers["Authorization"] = f"Bearer {credential}"
        elif enrollment_token:
            headers["X-Enrollment-Token"] = enrollment_token
        return self._call("PUT", ws_id, {"location": location}, headers)

    def unregister(self, ws_id: str, credential: str) -> tuple[int, dict[str, Any]]:
        return self._call("DELETE", ws_id, None, {"Authorization": f"Bearer {credential}"})

    def status(self, ws_id: str) -> tuple[int, dict[str, Any]]:
        return self._call("GET", ws_id, None, {}, accept_404=True)

    def new_token(self, ws_id: str, credential: str) -> tuple[int, dict[str, Any]]:
        return self._call("POST", ws_id, None, {"Authorization": f"Bearer {credential}"}, suffix="/token")

    def health(self, timeout: float = 3.0) -> bool:
        request = urllib.request.Request(f"{self.base_url}/v1/health", method="GET")
        try:
            with urllib.request.urlopen(request, timeout=timeout, context=self.ssl_context) as response:
                return response.status == 200
        except (urllib.error.URLError, OSError, ssl.SSLError, ValueError):
            return False

    def _call(self, method: str, ws_id: str, body: dict[str, Any] | None, headers: dict[str, str],
              *, accept_404: bool = False, suffix: str = "") -> tuple[int, dict[str, Any]]:
        url = f"{self.base_url}/v1/stations/{quote(ws_id, safe='')}{suffix}"
        data = None if body is None else json.dumps(body).encode("utf-8")
        request = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout, context=self.ssl_context) as response:
                return response.status, _json(response.read())
        except urllib.error.HTTPError as exc:
            payload = _json(exc.read())
            if accept_404 and exc.code == 404:
                return exc.code, payload
            error = str(payload.get("error", exc.reason))
            raise RegistryError(f"WM_Registry answered {exc.code}: {error}", exc.code, error) from None
        except (urllib.error.URLError, OSError, ssl.SSLError) as exc:
            reason = getattr(exc, "reason", exc)
            raise RegistryError(f"{REGISTRY_NOT_RESPONDING} ({reason})") from None


def _json(raw: bytes) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}
