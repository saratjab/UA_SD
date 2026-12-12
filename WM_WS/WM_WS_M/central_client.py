from __future__ import annotations

import logging
import select
import socket
import ssl
from types import TracebackType
from typing import Any, Callable

from common import messages, protocol, security
from common.event_panel import feed


LOGGER = logging.getLogger(__name__)


HEARTBEAT_REPLY_TIMEOUT = 2.0

PERMANENT_AUTH_FAILURES = frozenset({"not_registered", "bad_proof", "invalid_ws_id", "no_credential",
                                     "keys_revoked", "token_expired", "no_token"})

AUTH_FAILURE_TEXT = {
    "not_registered": "WM_Central denied: station not registered in WM_Registry",
    "token_expired": "WM_Central denied: the WM_Registry token has expired; press \"Get new token\" (menu option 5)",
    "no_token": "WM_Central denied: no WM_Registry token; press \"Get new token\" (menu option 5)",
    "bad_proof": "WM_Central denied: wrong token",
    "keys_revoked": "WM_Central denied: the encryption keys were restored; press \"Log in to WM_Central\" again (menu option 3)",
    "too_many_attempts": "WM_Central denied: too many failed attempts, station locked for a few minutes",
}


def describe_auth_failure(reason: str | None) -> str | None:
    if reason is None:
        return None
    return AUTH_FAILURE_TEXT.get(reason, f"WM_Central denied authentication ({reason})")


class CentralClient:
    def __init__(self, host: str, port: int, ws_id: str, location: str = "", timeout: float = 3.0,
                 heartbeat_timeout: float = HEARTBEAT_REPLY_TIMEOUT, *,
                 ssl_context: ssl.SSLContext | None = None,
                 credential_provider: Callable[[], str | None] | None = None) -> None:
        self.host = host
        self.ssl_context = ssl_context
        self.credential_provider = credential_provider or (lambda: None)
        self.last_auth_failure: str | None = None
        self.station_key: tuple[int, str] | None = None
        self.renew_key = False
        self.last_token_fingerprint: str | None = None
        self.port = port
        self.ws_id = ws_id
        self.location = location
        self.timeout = timeout
        self.heartbeat_timeout = heartbeat_timeout
        self.sock: socket.socket | None = None
        self._heartbeat_sequence = 0
        self.heartbeat_supported: bool | None = None
        self.crypto_error: str | None = None

    def connect(self) -> None:
        LOGGER.info("Connecting to WM_Central at %s:%s", self.host, self.port)
        raw = socket.create_connection((self.host, self.port), timeout=self.timeout)
        if self.ssl_context is None:
            self.sock = raw
            LOGGER.info("Connected to WM_Central (PLAINTEXT - development only)")
            return
        try:
            self.sock = self.ssl_context.wrap_socket(raw, server_hostname=self.host)
        except BaseException:
            raw.close()
            raise
        LOGGER.info("Connected to WM_Central over %s", self.sock.version())

    def close(self) -> None:
        self.heartbeat_supported = None
        if self.sock is not None:
            self.sock.close()
            self.sock = None

    def __enter__(self) -> "CentralClient":
        self.connect()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def register(self) -> bool:
        sock = self._require_socket()
        credential = self.credential_provider()
        protocol.send_message(sock, protocol.auth_hello_message(self.ws_id, renew_key=self.renew_key))
        feed().record("OUT", "WM_Central", "AUTH_HELLO", ws_id=self.ws_id,
                      detail="asking for new keys" if self.renew_key else "")
        challenge = protocol.receive_message(sock)
        if challenge.get("type") != protocol.AUTH_CHALLENGE:
            return self._auth_failed(challenge)
        if not credential:
            self.last_auth_failure = "no_token"
            LOGGER.error("WS %s has no WM_Registry token: register it first (\"Register station\", menu option 1) "
                         "or press \"Get new token\" (menu option 5)", self.ws_id)
            feed().record("LOCAL", "WM_Registry", "NO_TOKEN", ws_id=self.ws_id,
                          detail=describe_auth_failure("no_token"))
            return False
        nonce, salt, iterations = challenge.get("nonce"), challenge.get("salt"), challenge.get("iterations")
        if (not isinstance(nonce, str) or not isinstance(salt, str) or not isinstance(iterations, int)
                or challenge.get("ws_id") != self.ws_id):
            LOGGER.error("Malformed AUTH_CHALLENGE from WM_Central: %s", challenge)
            self.last_auth_failure = "malformed_challenge"
            return False
        try:
            proof = security.proof_from_credential(credential, salt, iterations, self.ws_id, nonce)
        except ValueError as exc:
            LOGGER.error("Cannot answer the AUTH_CHALLENGE: %s", exc)
            self.last_auth_failure = "malformed_challenge"
            return False
        self.last_token_fingerprint = security.token_fingerprint(credential)
        LOGGER.info("Answering WM_Central's challenge for %s with WM_Registry token #%s", self.ws_id,
                    self.last_token_fingerprint)
        protocol.send_message(sock, protocol.auth_response_message(self.ws_id, proof))
        feed().record("OUT", "WM_Central", "AUTH_RESPONSE", ws_id=self.ws_id,
                      detail=f"HMAC proof with token #{self.last_token_fingerprint} (no secret sent)")
        response = protocol.receive_message(sock)
        if response.get("type") == protocol.AUTH_OK and response.get("ws_id") == self.ws_id:
            key, key_version = response.get("key"), response.get("key_version")
            if not isinstance(key, str) or not isinstance(key_version, int) or isinstance(key_version, bool):
                LOGGER.error("AUTH_OK from WM_Central carries no encryption key")
                self.last_auth_failure = "missing_key"
                return False
            self.last_auth_failure = None
            self.renew_key = False
            if self.station_key is None or self.station_key[0] != key_version:
                LOGGER.info("Received encryption key v%d (%s) for WS %s", key_version,
                            response.get("cipher", "AES-256-GCM"), self.ws_id)
            self.station_key = (key_version, key)
            location = response.get("location") or ""
            if location:
                self.location = str(location)
            feed().record("IN", "WM_Central", "AUTH_OK", ws_id=self.ws_id,
                          detail=f"{location}; encryption key v{key_version}")
            LOGGER.info("WM_WS_M authenticated with WM_Central as %s", self.ws_id)
            return True
        return self._auth_failed(response)

    def _auth_failed(self, response: dict[str, Any]) -> bool:
        reason = str(response.get("reason") or response.get("type") or "unknown")
        self.last_auth_failure = reason
        if reason in PERMANENT_AUTH_FAILURES:
            if self.station_key is not None:
                LOGGER.warning("Encryption key v%d of WS %s is no longer valid (%s)",
                               self.station_key[0], self.ws_id, reason)
            self.station_key = None
        feed().record("IN", "WM_Central", str(response.get("type")), ws_id=self.ws_id,
                      detail=describe_auth_failure(reason) or reason)
        LOGGER.error("WM_Central rejected authentication of %s: %s (%s)", self.ws_id, reason,
                     describe_auth_failure(reason))
        if reason == "bad_proof":
            LOGGER.error("The proof used WM_Registry token #%s. If that is not the token the last registration or "
                         "'Get new token' printed, another Monitor with WS ID %s replaced it, or this Monitor read "
                         "an old credential file: run only one Monitor per station", self.last_token_fingerprint,
                         self.ws_id)
        return False

    @property
    def auth_blocked(self) -> bool:
        return self.last_auth_failure in PERMANENT_AUTH_FAILURES

    def check_connection(self) -> bool:
        sock = self._require_socket()
        try:
            readable, _, exceptional = select.select([sock], [], [sock], 0)
            if exceptional:
                raise protocol.ConnectionClosedError("WM_Central socket failed")
            if readable and isinstance(sock, ssl.SSLSocket):
                self._check_tls_readable(sock)
            elif readable and sock.recv(1, socket.MSG_PEEK) == b"":
                raise protocol.ConnectionClosedError("WM_Central closed the Monitor session")
        except (OSError, ValueError) as exc:
            raise protocol.ConnectionClosedError(f"WM_Central socket is unavailable: {exc}") from exc
        return True

    @staticmethod
    def _check_tls_readable(sock: ssl.SSLSocket) -> None:
        previous_timeout = sock.gettimeout()
        sock.setblocking(False)
        try:
            data = sock.recv(1)
        except (ssl.SSLWantReadError, ssl.SSLWantWriteError, BlockingIOError):
            return
        finally:
            sock.settimeout(previous_timeout)
        if data == b"":
            raise protocol.ConnectionClosedError("WM_Central closed the Monitor session")
        raise protocol.ConnectionClosedError("unexpected unsolicited data from WM_Central")

    def heartbeat(self) -> bool:
        self.check_connection()
        if self.heartbeat_supported is False:
            return True  
        sock = self._require_socket()
        self._heartbeat_sequence += 1
        sequence = self._heartbeat_sequence
        previous_timeout = sock.gettimeout()
        try:
            sock.settimeout(self.heartbeat_timeout)
            protocol.send_message(sock, protocol.heartbeat_message(self.ws_id, sequence))
            response = protocol.receive_message(sock)
        except socket.timeout as exc:
            raise protocol.ConnectionClosedError(
                f"no HEARTBEAT_ACK from WM_Central within {self.heartbeat_timeout:g} s") from exc
        except OSError as exc:
            raise protocol.ConnectionClosedError(f"heartbeat to WM_Central failed: {exc}") from exc
        finally:
            try:
                sock.settimeout(previous_timeout)
            except OSError:
                pass
        if response.get("type") == protocol.NACK and response.get("reason") == "unknown_type":
            self.heartbeat_supported = False
            LOGGER.warning("WM_Central does not support WS_HEARTBEAT (older version); "
                           "using the passive connection check instead")
            return True
        if response.get("type") != protocol.HEARTBEAT_ACK or response.get("sequence") != sequence:
            raise protocol.ConnectionClosedError(f"unexpected heartbeat reply from WM_Central: {response}")
        self.heartbeat_supported = True
        self._note_crypto(response.get("crypto_error"))
        return True

    def _note_crypto(self, reason: Any) -> None:
        reason = reason if isinstance(reason, str) and reason else None
        if reason == self.crypto_error:
            return
        self.crypto_error = reason
        if reason:
            LOGGER.error("%s (WM_Central reports: %s)", messages.UNINTELLIGIBLE_WITH_CENTRAL, reason)
            feed().record("IN", "WM_Central", "UNINTELLIGIBLE_MESSAGES", ws_id=self.ws_id,
                          detail=f"{messages.UNINTELLIGIBLE_WITH_CENTRAL} ({reason})")
        else:
            LOGGER.warning("%s", messages.INTELLIGIBLE_WITH_CENTRAL)
            feed().record("IN", "WM_Central", "MESSAGES_READABLE_AGAIN", ws_id=self.ws_id,
                          detail=messages.INTELLIGIBLE_WITH_CENTRAL)

    def report_fault(self, fault: str, details: str, timestamp: str) -> bool:
        sock = self._require_socket()
        message = protocol.fault_message(
            ws_id=self.ws_id,
            fault=fault,
            details=details,
            timestamp=timestamp,
        )
        LOGGER.info("Reporting WM_WS_E fault to WM_Central: %s", fault)
        protocol.send_message(sock, message)
        feed().record("OUT", "WM_Central", "WS_E_FAULT", ws_id=self.ws_id, detail=f"{fault}: {details}")
        response = protocol.receive_message(sock)
        return self._handle_fault_response(response)

    def report_fault_resolved(self, timestamp: str) -> bool:
        sock = self._require_socket()
        LOGGER.info("Reporting WM_WS_E fault resolution to WM_Central")
        protocol.send_message(sock, protocol.fault_resolved_message(self.ws_id, timestamp))
        feed().record("OUT", "WM_Central", "WS_E_FAULT_RESOLVED", ws_id=self.ws_id)
        return self._handle_fault_response(protocol.receive_message(sock))

    def _handle_fault_response(self, response: dict[str, Any]) -> bool:
        response_type = response.get("type")
        feed().record("IN", "WM_Central", str(response_type), ws_id=self.ws_id, detail=response.get("reason", ""))
        if response_type == "FAULT_ACK":
            LOGGER.info("WM_Central acknowledged fault notification")
            return True
        if response_type == "FAULT_NACK":
            LOGGER.error("WM_Central rejected fault notification: %s", response.get("reason", "unknown"))
            return False
        LOGGER.error("Unexpected fault response from WM_Central: %s", response)
        return False

    def _require_socket(self) -> socket.socket:
        if self.sock is None:
            raise RuntimeError("Central client is not connected")
        return self.sock
