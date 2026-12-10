from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any, Mapping

from .reloadable import ReloadableFile, write_atomic

LOGGER = logging.getLogger(__name__)

DEFAULT_PATH = "config/security.json"
DEFAULT_TOKEN_TTL_SECONDS = 60.0
MIN_TOKEN_TTL_SECONDS = 1.0
MAX_TOKEN_TTL_SECONDS = 7 * 24 * 3600.0
TOKEN_TTL_KEY = "registry_token_ttl_seconds"


def valid_ttl(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("the token TTL must be a number of seconds")
    seconds = float(value)
    if not MIN_TOKEN_TTL_SECONDS <= seconds <= MAX_TOKEN_TTL_SECONDS:
        raise ValueError(f"the token TTL must be between {MIN_TOKEN_TTL_SECONDS:g} and "
                         f"{MAX_TOKEN_TTL_SECONDS:g} seconds")
    return seconds


def _parse(text: str) -> dict[str, Any]:
    data = json.loads(text) if text.strip() else {}
    if not isinstance(data, dict):
        raise ValueError("config/security.json must contain a JSON object")
    if TOKEN_TTL_KEY in data:
        valid_ttl(data[TOKEN_TTL_KEY])
    return data


class SecuritySettings:
    def __init__(self, path: str | Path | None = None, environ: Mapping[str, str] | None = None) -> None:
        env = os.environ if environ is None else environ
        self.path = Path(path or env.get("WM_SECURITY_SETTINGS") or DEFAULT_PATH)
        self._env_ttl = self._ttl_from_env(env)
        self._file: ReloadableFile[dict[str, Any]] = ReloadableFile(
            self.path, _parse, label=f"Security settings {self.path}",
            on_reload=self._log_reload)

    @staticmethod
    def _ttl_from_env(env: Mapping[str, str]) -> float | None:
        raw = (env.get("REGISTRY_TOKEN_TTL_SECONDS") or "").strip()
        if not raw:
            return None
        try:
            return valid_ttl(float(raw))
        except ValueError as exc:
            LOGGER.error("Ignoring REGISTRY_TOKEN_TTL_SECONDS=%r: %s", raw, exc)
            return None

    def _log_reload(self, data: dict[str, Any] | None) -> None:
        if data and TOKEN_TTL_KEY in data:
            LOGGER.info("Registry token TTL is now %g s (from %s)", float(data[TOKEN_TTL_KEY]), self.path)

    def token_ttl_seconds(self) -> float:
        data = self._file.get() or {}
        if TOKEN_TTL_KEY in data:
            return float(data[TOKEN_TTL_KEY])
        return self._env_ttl if self._env_ttl is not None else DEFAULT_TOKEN_TTL_SECONDS

    def token_ttl_source(self) -> str:
        data = self._file.get() or {}
        if TOKEN_TTL_KEY in data:
            return str(self.path)
        return "REGISTRY_TOKEN_TTL_SECONDS" if self._env_ttl is not None else "default"

    def set_token_ttl(self, seconds: Any) -> float:
        ttl = valid_ttl(seconds)
        data = dict(self._file.get(force=True) or {})
        data[TOKEN_TTL_KEY] = ttl if ttl != int(ttl) else int(ttl)
        write_atomic(self.path, json.dumps(data, indent=2) + "\n", mode=0o644)
        self._file.get(force=True)
        return ttl
