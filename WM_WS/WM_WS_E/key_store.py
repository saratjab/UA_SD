from __future__ import annotations

import json
import logging
import os
import secrets
import threading
from pathlib import Path
from typing import Callable

from common.message_crypto import KEY_BYTES, SingleStationKeyring
from common.reloadable import write_atomic
from common.security import b64d, b64e

LOGGER = logging.getLogger(__name__)


class EngineKeyStore:
    def __init__(self, keyring: SingleStationKeyring, path: str | Path,
                 on_change: Callable[[], None] | None = None) -> None:
        self.keyring = keyring
        self.path = Path(path)
        self.on_change = on_change
        self._agreed: tuple[int, bytes] | None = None
        self._lock = threading.Lock()
        try:
            self._stamp: int | None = os.stat(self.path).st_mtime_ns
        except OSError:
            self._stamp = None

    @property
    def tampered(self) -> bool:
        current = self.keyring._key
        return current is not None and self._agreed is not None and current != self._agreed

    def fingerprint(self) -> tuple[int, bytes] | None:
        return self.keyring._key

    def agreed(self, version: int, key: bytes) -> None:
        with self._lock:
            self._agreed = (version, key)
            self._write(version, key)
        self._changed()

    def cleared(self) -> None:
        with self._lock:
            self._agreed = None
            try:
                self.path.unlink()
            except FileNotFoundError:
                pass
            self._stamp = None

    def tamper(self) -> int | None:
        with self._lock:
            if self._agreed is None:
                return None
            version = self._agreed[0]
            bad = secrets.token_bytes(KEY_BYTES)
            self.keyring.set(version, bad)
            self._write(version, bad)
        LOGGER.warning("Key v%s CHANGED AT THE ENGINE ONLY (simulated mismatch): Kafka messages with "
                       "WM_Central are now unintelligible", version)
        self._changed()
        return version

    def restore(self) -> int | None:
        with self._lock:
            if self._agreed is None:
                return None
            version, key = self._agreed
            self.keyring.set(version, key)
            self._write(version, key)
        LOGGER.warning("Key v%s put back at the Engine: it matches WM_Central again", version)
        self._changed()
        return version

    def poll(self) -> bool:
        try:
            stamp = os.stat(self.path).st_mtime_ns
        except OSError:
            return False
        with self._lock:
            if stamp == self._stamp:
                return False
            self._stamp = stamp
            try:
                data = json.loads(self.path.read_text(encoding="utf-8"))
                version, key = int(data["key_version"]), b64d(str(data["key"]))
                if len(key) != KEY_BYTES or version < 1:
                    raise ValueError("the key must be 32 bytes (base64) with key_version >= 1")
            except (OSError, ValueError, KeyError, TypeError) as exc:
                LOGGER.error("Engine key file %s changed but is invalid (%s); keeping the key in use",
                             self.path, exc)
                return False
            if self.keyring._key == (version, key):
                return False
            self.keyring.set(version, key)
        LOGGER.warning("Engine key file %s changed: key v%s reloaded without restart (%s)", self.path, version,
                       "MATCHES WM_Central" if not self.tampered else "DIFFERENT from WM_Central's")
        self._changed()
        return True

    def _write(self, version: int, key: bytes) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            write_atomic(self.path, json.dumps({"key_version": version, "key": b64e(key)}) + "\n", mode=0o600)
            self._stamp = os.stat(self.path).st_mtime_ns
        except OSError as exc:
            LOGGER.error("Could not write the Engine key file %s: %s", self.path, exc)

    def _changed(self) -> None:
        if self.on_change is not None:
            try:
                self.on_change()
            except Exception:
                LOGGER.exception("Engine key change handler failed")
