from __future__ import annotations

import logging
import threading
from typing import Any

from common.event_panel import feed
from common.security_settings import SecuritySettings

from . import audit
from .audit import Actor

LOGGER = logging.getLogger("wm_central.services")

API_CENTRAL, REGISTRY = "api_central", "registry"
SERVICE_NAMES = {API_CENTRAL: "API_Central", REGISTRY: "WM_Registry"}


class CentralServices:
    def __init__(self, state: Any, *, settings: SecuritySettings | None = None,
                 registry_server: Any = None) -> None:
        self._state = state
        self.settings = settings or SecuritySettings()
        self.registry_server = registry_server
        self._api_enabled = True
        self._registry_enabled = registry_server is not None
        self._lock = threading.Lock()

    def token_ttl(self) -> float:
        return self.settings.token_ttl_seconds()

    def set_token_ttl(self, seconds: Any, actor: Actor | None = None) -> float:
        previous = self.settings.token_ttl_seconds()
        ttl = self.settings.set_token_ttl(seconds)
        LOGGER.warning("WM_Registry token lifetime changed from %g s to %g s (applies to the next token issued; "
                       "no restart needed)", previous, ttl)
        feed().record("LOCAL", "WM_Registry", "TOKEN_TTL_CHANGED", detail=f"{previous:g} s -> {ttl:g} s")
        self._state.audit(audit.SECURITY, "TOKEN_TTL_CHANGED", "SUCCESS", actor=actor or audit.CENTRAL,
                          previous_seconds=previous, ttl_seconds=ttl, file=str(self.settings.path))
        return ttl

    @property
    def api_enabled(self) -> bool:
        return self._api_enabled

    @property
    def registry_enabled(self) -> bool:
        return self._registry_enabled

    def status(self) -> dict[str, Any]:
        return {
            "api_central": {"running": self._api_enabled},
            "registry": {"running": self._registry_enabled, "configured": self.registry_server is not None,
                         "port": getattr(self.registry_server, "port", None)},
            "token_ttl_seconds": self.token_ttl(),
            "token_ttl_source": self.settings.token_ttl_source(),
        }

    def set_service(self, name: str, running: bool, actor: Actor | None = None) -> dict[str, Any]:
        if name not in SERVICE_NAMES:
            raise ValueError("service must be api_central or registry")
        label = SERVICE_NAMES[name]
        with self._lock:
            if name == API_CENTRAL:
                changed = self._api_enabled != running
                self._api_enabled = running
            else:
                if self.registry_server is None:
                    raise LookupError("WM_Registry is not configured in this Central (REGISTRY_PORT=0)")
                changed = self._registry_enabled != running
                if changed:
                    if running:
                        self.registry_server.start()
                    else:
                        self.registry_server.stop()
                self._registry_enabled = running
        if changed:
            if running:
                LOGGER.warning("%s STARTED again by the admin", label)
            else:
                LOGGER.warning("%s STOPPED by the admin: Central, Kafka and the irrigation service keep working; "
                               "only %s unavailable", label,
                               "the REST API (Front, WM_W) is" if name == API_CENTRAL
                               else "registration and new tokens are")
            feed().record("LOCAL", label, "SERVICE_STARTED" if running else "SERVICE_STOPPED",
                          detail=f"{label} {'started' if running else 'stopped'} by the admin")
            self._state.audit(audit.SYSTEM, "SERVICE_STARTED" if running else "SERVICE_STOPPED", "INFO",
                              actor=actor or audit.CENTRAL, service=label)
        return {"service": name, "running": running, "changed": changed}
