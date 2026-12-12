from __future__ import annotations

from common import messages

import queue
from datetime import datetime, timezone
import logging
import socket
import threading
import time

from typing import Any

from common import protocol
from common.event_panel import feed
from common.security import clean_location, token_fingerprint
from .central_client import CentralClient, describe_auth_failure
from .config import MonitorConfig
from .registry_client import REGISTRY_NOT_RESPONDING, CredentialStore, RegistryClient, RegistryError
from .ws_e_server import EngineServer


LOGGER = logging.getLogger(__name__)

CENTRAL_STILL_DOWN_LOG_INTERVAL = 15.0
MAX_OUTAGE_HISTORY = 10
UNABLE_TO_CONNECT = "Unable to connect to WM_Central."
ENGINE_GRACE_SECONDS = 10.0   
NOT_REGISTERED_HINT = ("WS is not registered in WM_Registry (or its credential was rejected); "
                       "press \"Register station\" (menu option 1), then \"Log in to WM_Central\" (menu option 3)")
AWAITING_AUTH_HINT = ("WS registered in WM_Registry; log in to WM_Central (press \"Log in to WM_Central\" "
                      "in the web console, or menu option 3)")
TOKEN_RENEW_MARGIN = 1.5
REGISTRY_PROBE_INTERVAL = 5.0
AUTO_REGISTER_RETRY = 10.0
AUTH_REJECTIONS = frozenset({"not_registered", "bad_proof", "invalid_ws_id", "keys_revoked", "token_expired",
                             "no_token", "too_many_attempts", "already_connected", "ws_id_mismatch"})


class WateringStationMonitor:
    def __init__(
        self,
        config: MonitorConfig,
        central_client: CentralClient,
        engine_server: EngineServer,
        *,
        registry_client: RegistryClient | None = None,
        credential_store: CredentialStore | None = None,
        enrollment_token: str | None = None,
    ) -> None:
        self.config = config
        self.central_client = central_client
        self.engine_server = engine_server
        self.registry_client = registry_client
        self.credential_store = credential_store
        self.enrollment_token = enrollment_token
        self.auto_renew_token = bool(getattr(config, "auto_renew_token", True))
        self.auto_register = bool(getattr(config, "auto_register", False))
        self.auto_login = bool(getattr(config, "auto_login", False))
        self._auto_auth = credential_store is None or (
            self.auto_login and credential_store.credential(config.ws_id) is not None)
        self._last_auto_register = float("-inf")
        self._registry_up: bool | None = None
        self._registry_checked_at: str | None = None
        self._registry_probe: threading.Thread | None = None
        self._central_lock = threading.RLock()
        self._hinted_unregistered = False
        self._engine_key_version: int | None = None
        self._engine_crypto_error: str | None = None
        self._engine_absent_since: float | None = None
        self._reconnecting = False
        self._background_reconnect = False
        self.sequence = 0
        self._fault_active = False
        self._fault_sync_needed = True
        self._last_health_connection_usable = False
        self._status_lock = threading.Lock()
        self._last_fault: tuple[str, str] | None = None
        self._unreported_fault: tuple[str, str] | None = None
        self._central_up: bool | None = None
        self._central_session = 0
        self._central_down_since: str | None = None
        self._central_down_monotonic: float | None = None
        self._central_down_reason = ""
        self._reconnect_attempts = 0
        self._last_still_down_log = 0.0
        self._outages: list[dict] = []
        self._status: dict = {
            "engine": {"connected": False, "since": None},
            "central": {"connected": None, "checked_at": None},
            "health": [],
        }

    def run(self) -> int:
        LOGGER.info("Starting WM_WS_M for WS ID %s", self.config.ws_id)
        self.start_registry_probe()
        self._background_reconnect = True
        try:
            if not self._ensure_central_registration() and not self._awaiting_registration():
                return 1

            self.engine_server.on_idle = self._idle
            self.engine_server.start()
            while True:
                try:
                    engine_socket = self.wait_for_engine_connection()
                except OSError as exc:
                    if self.engine_server.server_sock is None:
                        return 0
                    LOGGER.warning("Could not accept WM_WS_E connection: %s", exc)
                    continue
                try:
                    self.monitor_engine(engine_socket)
                finally:
                    try:
                        engine_socket.close()
                    except OSError:
                        pass
        except OSError as exc:
            LOGGER.error("WM_WS_M socket error: %s", exc)
            return 1
        finally:
            self.engine_server.close()
            self.central_client.close()

    def _idle(self) -> None:
        self._ensure_central_registration()
        self.check_engine_absent()

    def check_engine_absent(self, now: float | None = None) -> bool:
        if self._status["engine"].get("connected") or self._fault_active or not self._central_up:
            return False
        now = time.monotonic() if now is None else now
        if self._engine_absent_since is None:
            self._engine_absent_since = now
        if now - self._engine_absent_since < ENGINE_GRACE_SECONDS:
            return False
        never = self._status["engine"].get("since") is None
        LOGGER.error("WM_WS_E %s for %.0f s: station reported as faulty",
                     "has not connected" if never else "is not connected", now - self._engine_absent_since)
        return self.activate_fault("engine_not_connected",
                                   "No WM_WS_E connected to this Monitor" if never else "WM_WS_E is not connected")

    def _central_for_health_check(self) -> bool:
        if self._central_up or not getattr(self, "_background_reconnect", False):
            return self._ensure_central_registration()
        with self._status_lock:
            if self._reconnecting:
                return False
            self._reconnecting = True

        def reconnect() -> None:
            try:
                self._ensure_central_registration()
            finally:
                with self._status_lock:
                    self._reconnecting = False

        threading.Thread(target=reconnect, name="wm-central-reconnect", daemon=True).start()
        return False

    def wait_for_engine_connection(self) -> socket.socket:
        result_queue: queue.Queue[socket.socket | BaseException] = queue.Queue(maxsize=1)

        def accept_engine() -> None:
            try:
                result_queue.put(self.engine_server.accept_engine())
            except BaseException as exc:
                result_queue.put(exc)

        thread = threading.Thread(target=accept_engine, name="wm-ws-e-accept")
        thread.start()
        LOGGER.info("Waiting for WM_WS_E connection")
        result = result_queue.get()
        thread.join()
        if isinstance(result, BaseException):
            raise result
        return result

    def monitor_engine(self, engine_socket: socket.socket) -> None:
        self._set_engine_connected(True)
        try:
            while True:
                self.sequence += 1
                self._last_fault = None
                ok = self.perform_health_check(engine_socket, self.sequence)
                self._record_health(self.sequence, ok)
                if not ok:
                    if not self._last_health_connection_usable:
                        return
                time.sleep(self.config.health_interval)
        finally:
            self._set_engine_connected(False)


    def _set_engine_connected(self, connected: bool) -> None:
        with self._status_lock:
            self._status["engine"] = {"connected": connected, "since": utc_timestamp()}
        self._engine_absent_since = None if connected else time.monotonic()

    def _record_central(self, connected: bool) -> None:
        with self._status_lock:
            self._status["central"] = {"connected": connected, "checked_at": utc_timestamp()}

    def _record_health(self, sequence: int, ok: bool) -> None:
        fault = self._last_fault
        entry = {"sequence": sequence, "ok": ok, "time": utc_timestamp(),
                 "fault": fault[0] if fault and not ok else None,
                 "detail": fault[1] if fault and not ok else None}
        with self._status_lock:
            self._status["health"] = (self._status["health"] + [entry])[-30:]

    def status(self) -> dict:
        with self._status_lock:
            snapshot = {key: (list(value) if isinstance(value, list) else dict(value))
                        for key, value in self._status.items()}
            snapshot["central"].update({
                "session": self._central_session,
                "down_since": self._central_down_since,
                "down_reason": self._central_down_reason or None,
                "reconnect_attempts": self._reconnect_attempts,
                "outages": [dict(item) for item in reversed(self._outages)],
            })
        last = snapshot["health"][-1] if snapshot["health"] else None
        return {
            "ws_id": self.config.ws_id,
            "location": self.location,
            "central_address": f"{self.config.central_host}:{self.config.central_port}",
            "engine_port": self.config.engine_port,
            "health_interval": self.config.health_interval,
            "health_timeout": self.config.health_timeout,
            "engine": snapshot["engine"],
            "central": snapshot["central"],
            "fault_active": self._fault_active,
            "registration": self.registration_status(),
            "last_health": last,
            "health": snapshot["health"],
        }

    def perform_health_check(self, engine_socket: socket.socket, sequence: int) -> bool:
        central_connected = self._central_for_health_check()
        self._last_health_connection_usable = False
        station_key = getattr(self.central_client, "station_key", None)
        send_key = station_key if station_key is not None and station_key[0] != self._engine_key_version else None
        message = protocol.health_check_message(self.config.ws_id, sequence, central_connected,
                                                central_session=self._central_session,
                                                central_down_since=self._central_down_since,
                                                station_key=send_key,
                                                revoke_key=station_key is None and self._engine_key_version is not None)
        central_crypto = getattr(self.central_client, "crypto_error", None)
        if central_crypto:
            message["crypto_error"] = central_crypto   
        if send_key is not None:
            feed().record("OUT", "WM_WS_E", "STATION_KEY", ws_id=self.config.ws_id,
                          detail=f"encryption key v{send_key[0]} handed to the Engine")
        elif message.get("key_revoked"):
            feed().record("OUT", "WM_WS_E", "STATION_KEY_REVOKED", ws_id=self.config.ws_id,
                          detail="Engine told to drop its encryption key")
        try:
            protocol.send_message(engine_socket, message)
            engine_socket.settimeout(self.config.health_timeout)
            response = protocol.receive_message(engine_socket)
        except socket.timeout:
            LOGGER.error("WM_WS_E health-check timeout")
            self.activate_fault("timeout", "No health-check response received")
            return False
        except (protocol.ConnectionClosedError, ConnectionResetError, BrokenPipeError, OSError):
            LOGGER.error("WM_WS_E connection lost")
            self.activate_fault("connection_lost", "TCP connection to WM_WS_E was closed")
            return False
        except protocol.ProtocolError as exc:
            LOGGER.error("Malformed health response from WM_WS_E: %s", exc)
            self.activate_fault("malformed_response", str(exc))
            return False

        response_type = response.get("type")
        response_sequence = response.get("sequence")
        if response_sequence != sequence:
            LOGGER.error("WM_WS_E returned unexpected health sequence: %s", response)
            self.activate_fault("malformed_response", "Unexpected health-check sequence")
            return False

        reported = response.get("key_version")
        self._engine_key_version = reported if isinstance(reported, int) and not isinstance(reported, bool) else None
        self._note_engine_crypto(response.get("crypto_error"))
        if response_type == protocol.HEALTH_OK:
            self._last_health_connection_usable = True
            self.resolve_fault_if_needed()
            return True

        if response_type == protocol.HEALTH_KO:
            self._last_health_connection_usable = True
            reason = str(response.get("reason", "WM_WS_E returned KO"))
            LOGGER.error("WM_WS_E reported KO: %s", reason)
            self.activate_fault("health_ko", reason)
            return False

        LOGGER.error("WM_WS_E returned unexpected health response: %s", response)
        self.activate_fault("malformed_response", "Unexpected health-check response")
        return False

    def activate_fault(self, fault: str, details: str) -> bool:
        self._last_fault = (fault, details)
        if self._fault_active:
            return True
        feed().record("LOCAL", "WM_WS_E", f"ENGINE_{fault.upper()}", ws_id=self.config.ws_id, detail=details)
        reported = self.report_fault(fault, details)
        if reported:
            self._fault_active = True
        return reported

    def resolve_fault_if_needed(self) -> bool:
        if not self._fault_active and not self._fault_sync_needed:
            return True

        try:
            with self._central_lock:
                resolved = self.central_client.report_fault_resolved(utc_timestamp())
        except RuntimeError:
            LOGGER.debug("Fault state not synced: not connected to WM_Central yet")
            return False
        except (OSError, protocol.ProtocolError) as exc:
            LOGGER.error(
                "Failed to notify WM_Central that WM_WS_E recovered: %s",
                exc,
            )
            return False

        if resolved:
            self._fault_active = False
            self._fault_sync_needed = False
            feed().record("LOCAL", "WM_WS_E", "ENGINE_HEALTHY", ws_id=self.config.ws_id)

        return resolved

    def report_fault(self, fault: str, details: str) -> bool:
        try:
            with self._central_lock:
                reported = self.central_client.report_fault(fault, details, utc_timestamp())
        except RuntimeError:
            LOGGER.error("%s: fault %s (%s) will be reported when WM_Central is reachable",
                         UNABLE_TO_CONNECT, fault, details)
            self._unreported_fault = (fault, details)
            return False
        except (OSError, protocol.ProtocolError) as exc:
            LOGGER.error("Failed to notify WM_Central about fault %s: %s", fault, exc)
            self._unreported_fault = (fault, details)
            return False
        if reported:
            self._unreported_fault = None
        return reported

    def _ensure_central_registration(self, manual: bool = False) -> bool:
        with self._central_lock:
            connected, lost_reason = self._check_central_registration(manual)
            self._note_central_link(connected, lost_reason)
            self._record_central(connected)
        if connected:
            self._report_pending_fault()
        return connected

    def _report_pending_fault(self) -> None:
        pending = self._unreported_fault
        if pending is None or self._fault_active:
            return
        if self._status["engine"].get("connected") and self._last_fault is None:
            self._unreported_fault = None  
            return
        if self.report_fault(*pending):
            self._fault_active = True

    def _check_central_registration(self, manual: bool = False) -> tuple[bool, str | None]:
        lost_reason: str | None = None
        try:
            if self.central_client.heartbeat():
                return True, None
        except RuntimeError:
            pass  
        except (OSError, protocol.ProtocolError) as exc:
            lost_reason = str(exc) or exc.__class__.__name__
            LOGGER.warning("%s: session lost (%s); reconnecting", UNABLE_TO_CONNECT, lost_reason)

        self.central_client.close()
        if not manual:
            self._auto_register_if_configured()
        if not manual and self._awaiting_registration():
            if not self._hinted_unregistered:
                self._hinted_unregistered = True
                hint = self.waiting_for() or NOT_REGISTERED_HINT
                LOGGER.warning(hint)
                feed().record("LOCAL", "WM_Registry", "REGISTRATION_REQUIRED" if not self._has_credential()
                              else "AUTHENTICATION_REQUIRED", ws_id=self.config.ws_id, detail=hint)
            return False, lost_reason or ("not registered in WM_Registry" if not self._has_credential()
                                          else "waiting for authentication")
        if not manual:
            self._refresh_token_if_needed()
        try:
            self.central_client.connect()
            if self.central_client.register():
                self._central_session += 1
                self._hinted_unregistered = False
                self._auto_auth = True
                return True, lost_reason
            reason = f"authentication rejected by WM_Central ({self.central_client.last_auth_failure})"
        except (OSError, protocol.ProtocolError, RuntimeError) as exc:
            reason = str(exc) or exc.__class__.__name__
            self.central_client.close()
        LOGGER.debug("Could not reconnect to WM_Central: %s", reason)
        return False, lost_reason or reason


    def _has_credential(self) -> bool:
        return self.credential_store is None or self.credential_store.credential(self.config.ws_id) is not None

    def _awaiting_registration(self) -> bool:
        if not self._has_credential():
            return True
        if not self._auto_auth:
            return True
        return bool(getattr(self.central_client, "auth_blocked", False))

    def waiting_for(self) -> str | None:
        if not self._has_credential():
            return NOT_REGISTERED_HINT
        failure = getattr(self.central_client, "last_auth_failure", None)
        if getattr(self.central_client, "auth_blocked", False):
            return describe_auth_failure(failure)
        if not self._auto_auth:
            return AWAITING_AUTH_HINT
        return None

    def _auto_register_if_configured(self) -> None:
        if (not self.auto_register or self._has_credential() or not self.enrollment_token
                or self.registry_client is None or not self.location):
            return
        now = time.monotonic()
        if now - self._last_auto_register < AUTO_REGISTER_RETRY:
            return
        self._last_auto_register = now
        LOGGER.info("Auto-registering WS %s in WM_Registry at %s (WS_AUTO_REGISTER)", self.config.ws_id,
                    self.location)
        result = self.registry_register(location=self.location)
        if result.get("ok"):
            self._auto_auth = True

    def _refresh_token_if_needed(self) -> None:
        if not self.auto_renew_token or self.registry_client is None or self.credential_store is None:
            return
        if not self._has_credential():
            return
        info = self.credential_store.token_info(self.config.ws_id)
        left = info.get("seconds_left")
        if info["state"] == "VALID" and (left is None or left > TOKEN_RENEW_MARGIN):
            return
        LOGGER.info("WM_Registry token %s; requesting a new one for the automatic reconnection",
                    "expired" if info["state"] == "EXPIRED" else "missing" if info["state"] == "NONE"
                    else "about to expire")
        self._request_token("automatic reconnection")

    def _request_token(self, why: str) -> dict[str, Any]:
        ws_id = self.config.ws_id
        if self.registry_client is None or self.credential_store is None:
            return {"ok": False, "error": "WM_Registry is not configured (--registry-url)"}
        credential = self.credential_store.credential(ws_id)
        if credential is None:
            return {"ok": False, "error": "this station is not registered"}
        try:
            _status, body = self.registry_client.new_token(ws_id, credential)
        except RegistryError as exc:
            if exc.status is None:
                self._note_registry(False)
            LOGGER.error("Could not get a new WM_Registry token for %s: %s", ws_id, exc)
            feed().record("IN", "WM_Registry", "TOKEN_FAILED", ws_id=ws_id, detail=str(exc))
            return {"ok": False, "error": _registry_error(exc, updating=True)}
        self._note_registry(True)
        if not isinstance(body.get("token"), str):
            return {"ok": False, "error": "WM_Registry returned no token"}
        self.credential_store.save_token(body)
        info = self.credential_store.token_info(ws_id)
        LOGGER.info("New WM_Registry token #%s for %s (%s): valid %s s, expires %s",
                    token_fingerprint(body.get("token")), ws_id, why,
                    _seconds(body.get("token_ttl_seconds")), body.get("token_expires_at"))
        feed().record("IN", "WM_Registry", "TOKEN_ISSUED", ws_id=ws_id,
                      detail=f"token valid {_seconds(body.get('token_ttl_seconds'))} s, "
                             f"expires {_clock(body.get('token_expires_at'))} ({why})")
        return {"ok": True, "token": info}

    def get_new_token(self) -> dict[str, Any]:
        result = self._request_token("requested from the menu")
        if result.get("ok"):
            result["message"] = (f"Token valid for {_seconds(result['token'].get('ttl_seconds'))} s; "
                                 "press \"Log in to WM_Central\" now (menu option 3)")
            LOGGER.info(result["message"])
        return result

    def start_registry_probe(self) -> None:
        if self.registry_client is None or self._registry_probe is not None:
            return
        self._registry_probe = threading.Thread(target=self._probe_registry_loop, name="wm-registry-probe",
                                                daemon=True)
        self._registry_probe.start()

    def _probe_registry_loop(self) -> None:
        while True:
            try:
                self._note_registry(bool(self.registry_client.health()))
            except Exception:
                LOGGER.exception("WM_Registry health probe failed")
            time.sleep(REGISTRY_PROBE_INTERVAL)

    def _note_registry(self, reachable: bool) -> None:
        previous, self._registry_up = self._registry_up, reachable
        self._registry_checked_at = utc_timestamp()
        if previous is reachable:
            return
        url = getattr(self.registry_client, "base_url", "?")
        if not reachable:
            LOGGER.error("%s (%s); registration, location updates and new tokens are unavailable; "
                         "an authenticated station keeps working", REGISTRY_NOT_RESPONDING, url)
            feed().record("LOCAL", "WM_Registry", "REGISTRY_UNREACHABLE", ws_id=self.config.ws_id,
                          detail=f"{REGISTRY_NOT_RESPONDING} ({url})")
        elif previous is False:
            LOGGER.info("WM_Registry is responding again (%s)", url)
            feed().record("LOCAL", "WM_Registry", "REGISTRY_RESTORED", ws_id=self.config.ws_id,
                          detail=f"WM_Registry is responding again ({url})")
        else:
            LOGGER.info("WM_Registry reachable at %s", url)

    @property
    def location(self) -> str:
        stored = self.credential_store.load() if self.credential_store is not None else None
        if stored and stored.get("ws_id") == self.config.ws_id and stored.get("location"):
            return str(stored["location"])
        return getattr(self.central_client, "location", "") or self.config.location

    def _note_engine_crypto(self, reason: Any) -> None:
        reason = reason if isinstance(reason, str) and reason else None
        if reason == self._engine_crypto_error:
            return
        self._engine_crypto_error = reason
        if reason:
            LOGGER.error("%s (WM_WS_E cannot decrypt WM_Central's commands: %s)",
                         messages.UNINTELLIGIBLE_WITH_CENTRAL, reason)
            feed().record("IN", "WM_WS_E", "UNINTELLIGIBLE_MESSAGES", ws_id=self.config.ws_id,
                          detail=f"{messages.UNINTELLIGIBLE_WITH_CENTRAL} (Engine: {reason})")
        else:
            LOGGER.warning("WM_WS_E reads WM_Central's commands again (keys match)")

    def unintelligible(self) -> str | None:
        central = getattr(self.central_client, "crypto_error", None)
        if central or self._engine_crypto_error:
            return messages.UNINTELLIGIBLE_WITH_CENTRAL
        return None

    def registration_status(self) -> dict[str, Any]:
        stored = self.credential_store.load() if self.credential_store is not None else None
        has_credential = bool(stored and stored.get("ws_id") == self.config.ws_id)
        failure = getattr(self.central_client, "last_auth_failure", None)
        return {
            "token": (self.credential_store.token_info(self.config.ws_id) if self.credential_store is not None
                      else {"state": "NONE"}),
            "auto_authentication": self._auto_auth,
            "logged_in": has_credential and self._auto_auth,
            "auto_renew_token": self.auto_renew_token,
            "waiting_for": self.waiting_for() if not self._central_up else None,
            "last_auth_failure_text": describe_auth_failure(failure),
            "unintelligible": self.unintelligible(),
            "registry": {"reachable": self._registry_up, "checked_at": self._registry_checked_at},
            "ws_id": self.config.ws_id,
            "registered": has_credential,
            "location": self.location,
            "registered_at": (stored or {}).get("registered_at") if has_credential else None,
            "registry_url": getattr(self.registry_client, "base_url", None),
            "central_address": f"{self.config.central_host}:{self.config.central_port}",
            "credential_file": str(self.credential_store.path) if self.credential_store else None,
            "enrollment_token_configured": bool(self.enrollment_token),
            "authenticated": bool(self._central_up),
            "key_version": (getattr(self.central_client, "station_key", None) or (None,))[0],
            "engine_key_version": self._engine_key_version,
            "last_auth_failure": getattr(self.central_client, "last_auth_failure", None),
        }

    def registry_register(self, location: str | None = None, enrollment_token: str | None = None) -> dict[str, Any]:
        if self.registry_client is None or self.credential_store is None:
            return {"ok": False, "error": "WM_Registry is not configured (--registry-url)"}
        ws_id = self.config.ws_id
        wanted = location.strip() if isinstance(location, str) and location.strip() else self.location
        if not wanted:
            return {"ok": False, "error": "a location is required"}
        clean = clean_location(wanted)
        if clean is None:
            return {"ok": False, "error": "the location must be 1-128 printable characters"}
        current = self.credential_store.credential(ws_id)
        token = enrollment_token.strip() if isinstance(enrollment_token, str) and enrollment_token.strip() else self.enrollment_token
        if current is None and not token:
            return {"ok": False, "error": "enrollment token required"}
        try:
            status, body = self.registry_client.register(
                ws_id, clean, enrollment_token=None if current else token, credential=current)
        except RegistryError as exc:
            LOGGER.error("Registration of %s failed: %s", ws_id, exc)
            feed().record("IN", "WM_Registry", "REGISTER_FAILED", ws_id=ws_id, detail=str(exc))
            return {"ok": False, "error": _registry_error(exc, updating=current is not None)}
        self._note_registry(True)
        token_note = (f"; token valid {_seconds(body.get('token_ttl_seconds'))} s, "
                      f"expires {_clock(body.get('token_expires_at'))}" if isinstance(body.get("token"), str) else "")
        if status == 201 and isinstance(body.get("credential"), str):
            self.credential_store.save({
                "ws_id": ws_id, "location": clean, "credential": body["credential"],
                "registered_at": body.get("registered_at"), "registry_url": self.registry_client.base_url,
            })
            if isinstance(body.get("token"), str):
                self.credential_store.save_token(body)
            LOGGER.info("WS %s registered in WM_Registry; credential saved to %s%s (token #%s)", ws_id,
                        self.credential_store.path, token_note, token_fingerprint(body.get("token")))
            feed().record("IN", "WM_Registry", "REGISTERED", ws_id=ws_id,
                          detail=f"credential saved, location {clean}{token_note}")
        else:
            stored = self.credential_store.load() or {}
            self.credential_store.save({**stored, "location": clean})
            if isinstance(body.get("token"), str):
                self.credential_store.save_token(body)
            LOGGER.info("WS %s location updated in WM_Registry: %s%s", ws_id, clean, token_note)
            feed().record("IN", "WM_Registry", "REGISTRATION_UPDATED", ws_id=ws_id,
                          detail=f"location {clean}{token_note}")
        self.central_client.location = clean
        token = self.credential_store.token_info(ws_id)
        if current is not None and self._central_up:
            return {"ok": True, "registered": True, "location": clean, "authenticated": True, "token": token}
        self._auto_auth = False
        self._hinted_unregistered = False
        message = (f"Registered. Token valid for {_seconds(token.get('ttl_seconds'))} s: press "
                   "\"Log in to WM_Central\" now (menu option 3)")
        LOGGER.info(message)
        return {"ok": True, "registered": True, "location": clean, "authenticated": False, "token": token,
                "message": message}

    def update_location(self, location: str | None) -> dict[str, Any]:
        if self.credential_store is None or self.credential_store.credential(self.config.ws_id) is None:
            return {"ok": False, "error": "this station is not registered"}
        if not isinstance(location, str) or not location.strip():
            return {"ok": False, "error": "a location is required"}
        return self.registry_register(location=location)

    def registry_unregister(self) -> dict[str, Any]:
        if self.registry_client is None or self.credential_store is None:
            return {"ok": False, "error": "WM_Registry is not configured (--registry-url)"}
        ws_id = self.config.ws_id
        credential = self.credential_store.credential(ws_id)
        if credential is None:
            return {"ok": False, "error": "this station is not registered"}
        try:
            self.registry_client.unregister(ws_id, credential)
        except RegistryError as exc:
            if exc.status != 404:
                LOGGER.error("Unregistration of %s failed: %s", ws_id, exc)
                return {"ok": False, "error": str(exc)}
        self.credential_store.delete()
        with self._central_lock:
            self.central_client.close()
            self.central_client.station_key = None
        LOGGER.warning("WS %s unregistered from WM_Registry; it is now offline", ws_id)
        feed().record("LOCAL", "WM_Registry", "UNREGISTERED", ws_id=ws_id, detail="credential deleted")
        self._ensure_central_registration()
        return {"ok": True, "registered": False}

    def authenticate_now(self) -> dict[str, Any]:
        with self._central_lock:
            self.central_client.close()
            self.central_client.last_auth_failure = None
            self.central_client.renew_key = True
            self._hinted_unregistered = False
            self._engine_key_version = None
            connected = self._ensure_central_registration(manual=True)
            failure = self.central_client.last_auth_failure
            if connected or failure not in AUTH_REJECTIONS:
                self._auto_auth = self._has_credential()
        error = None if connected else describe_auth_failure(failure) or UNABLE_TO_CONNECT
        if error:
            LOGGER.error("Authentication with WM_Central failed: %s", error)
        return {"ok": connected, "authenticated": connected, "reason": None if connected else failure,
                "error": error}

    def logout(self) -> dict[str, Any]:
        with self._central_lock:
            self._auto_auth = False
            self.central_client.close()
            self.central_client.station_key = None
            self._engine_key_version = None
            self._hinted_unregistered = False
        LOGGER.warning("WS %s logged out from WM_Central; log in again to resume service", self.config.ws_id)
        feed().record("LOCAL", "WM_Central", "LOGGED_OUT", ws_id=self.config.ws_id,
                      detail="station logged out; WM_Central sees it offline until it logs in again")
        self._ensure_central_registration()
        return {"ok": True, "logged_in": False, "message": "Logged out from WM_Central"}

    def _note_central_link(self, connected: bool, lost_reason: str | None) -> None:
        now_monotonic = time.monotonic()
        was_up = self._central_up
        if lost_reason is not None and self._central_down_since is None and (was_up or not connected):
            self._central_down_since = utc_timestamp()
            self._central_down_monotonic = now_monotonic
            self._central_down_reason = lost_reason
            self._reconnect_attempts = 0
            self._last_still_down_log = now_monotonic
            event = "CENTRAL_CONNECTION_LOST" if was_up else "CENTRAL_UNREACHABLE"
            detail = (f"{UNABLE_TO_CONNECT}: {lost_reason}. A running irrigation continues until it ends; "
                      "new waterings are refused until Central is back")
            LOGGER.error("%s (%s)", UNABLE_TO_CONNECT, lost_reason)
            feed().record("LOCAL", "WM_Central", event, ws_id=self.config.ws_id, detail=detail)

        if connected:
            if self._central_down_since is not None:
                self._finish_outage(now_monotonic)
            self._central_up = True
            return

        self._central_up = False
        self._reconnect_attempts += 1
        if (self._central_down_monotonic is not None
                and now_monotonic - self._last_still_down_log >= CENTRAL_STILL_DOWN_LOG_INTERVAL):
            self._last_still_down_log = now_monotonic
            down_for = now_monotonic - self._central_down_monotonic
            LOGGER.warning("%s for %.0f s (%d reconnect attempts)", UNABLE_TO_CONNECT, down_for,
                           self._reconnect_attempts)
            feed().record("LOCAL", "WM_Central", "CENTRAL_STILL_UNREACHABLE", ws_id=self.config.ws_id,
                          detail=f"{UNABLE_TO_CONNECT} for {down_for:.0f} s, "
                                 f"{self._reconnect_attempts} reconnect attempts")

    def _finish_outage(self, now_monotonic: float) -> None:
        started = self._central_down_since
        duration = now_monotonic - (self._central_down_monotonic or now_monotonic)
        ended = utc_timestamp()
        outage = {"started_at": started, "ended_at": ended, "duration_seconds": round(duration, 1),
                  "reason": self._central_down_reason, "reconnect_attempts": self._reconnect_attempts}
        with self._status_lock:
            self._outages = (self._outages + [outage])[-MAX_OUTAGE_HISTORY:]
        LOGGER.info("WM_Central reachable again after %.1f s outage (%s - %s); WS %s registered again",
                    duration, started, ended, self.config.ws_id)
        feed().record("LOCAL", "WM_Central", "CENTRAL_RECONNECTED", ws_id=self.config.ws_id,
                      detail=f"WM_Central back after {duration:.0f} s outage "
                             f"(lost {_clock(started)}, back {_clock(ended)}); station registered again")
        self._central_down_since = None
        self._central_down_monotonic = None
        self._central_down_reason = ""
        self._reconnect_attempts = 0


def _registry_error(exc: RegistryError, *, updating: bool) -> str:
    if exc.status is None:
        return str(exc)  
    if exc.status == 401:
        return ("WM_Registry rejected this station's credential; unregister and register again" if updating
                else "wrong enrollment token")
    if exc.status == 409:
        return "this station ID is already registered (by another Monitor or an old credential)"
    if exc.status == 400:
        return f"WM_Registry refused the data: {exc.error}"
    return str(exc)


def _seconds(value: Any) -> str:
    return f"{float(value):g}" if isinstance(value, (int, float)) and not isinstance(value, bool) else "?"


def _clock(timestamp: str | None) -> str:
    if not timestamp or "T" not in timestamp:
        return timestamp or "?"
    return timestamp.split("T", 1)[1].rstrip("Z") + " UTC"


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
