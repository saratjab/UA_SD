from __future__ import annotations

import base64
import hashlib
import logging
import hmac
import os
import re
import secrets
import ssl
import tempfile
import threading
import time
from dataclasses import dataclass
from typing import Callable, Mapping


LOGGER = logging.getLogger("wm.security")

DEFAULT_PBKDF2_ITERATIONS = 200_000
MIN_PBKDF2_ITERATIONS = 1_000
SALT_BYTES = 16
NONCE_BYTES = 32
CREDENTIAL_BYTES = 32
PROOF_CONTEXT = "WM-AUTH|v1"

WS_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
MAX_LOCATION_LENGTH = 128


class SecurityConfigurationError(ValueError):
    pass


def b64e(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def b64d(text: str) -> bytes:
    if not isinstance(text, str):
        raise ValueError("expected base64 text")
    padded = text + "=" * (-len(text) % 4)
    try:
        return base64.urlsafe_b64decode(padded.encode("ascii"))
    except (ValueError, UnicodeEncodeError) as exc:
        raise ValueError("invalid base64") from exc



def valid_ws_id(value: object) -> bool:
    return isinstance(value, str) and bool(WS_ID_PATTERN.fullmatch(value))


def clean_location(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not value or len(value) > MAX_LOCATION_LENGTH:
        return None
    if any(ord(ch) < 32 for ch in value):
        return None
    return value



def new_credential() -> str:
    return secrets.token_urlsafe(CREDENTIAL_BYTES)


def new_auth_token() -> str:
    return secrets.token_urlsafe(CREDENTIAL_BYTES)


def token_fingerprint(token: str | None) -> str:
    if not token:
        return "none"
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:6]


def new_salt() -> bytes:
    return secrets.token_bytes(SALT_BYTES)


def new_nonce() -> str:
    return b64e(secrets.token_bytes(NONCE_BYTES))


def derive_verifier(credential: str, salt: bytes, iterations: int) -> bytes:
    if iterations < MIN_PBKDF2_ITERATIONS:
        raise ValueError("PBKDF2 iteration count is too low")
    return hashlib.pbkdf2_hmac("sha256", credential.encode("utf-8"), salt, iterations)


def compute_proof(verifier: bytes, ws_id: str, nonce: str) -> str:
    message = f"{PROOF_CONTEXT}|{ws_id}|{nonce}".encode("utf-8")
    return b64e(hmac.new(verifier, message, hashlib.sha256).digest())


def verify_proof(verifier: bytes, ws_id: str, nonce: str, proof: object) -> bool:
    if not isinstance(proof, str):
        return False
    return hmac.compare_digest(compute_proof(verifier, ws_id, nonce), proof)


def proof_from_credential(credential: str, salt_b64: str, iterations: int, ws_id: str, nonce: str) -> str:
    return compute_proof(derive_verifier(credential, b64d(salt_b64), iterations), ws_id, nonce)


def credential_matches(credential: object, salt: bytes, verifier: bytes, iterations: int) -> bool:
    if not isinstance(credential, str) or not credential or len(credential) > 256:
        return False
    return hmac.compare_digest(derive_verifier(credential, salt, iterations), verifier)



class FailureLimiter:

    def __init__(self, max_failures: int = 5, window: float = 300.0, lockout: float = 300.0,
                 clock: Callable[[], float] | None = None) -> None:
        self.max_failures, self.window, self.lockout = max_failures, window, lockout
        self._clock = clock or time.monotonic
        self._failures: dict[str, list[float]] = {}
        self._locked_until: dict[str, float] = {}
        self._lock = threading.Lock()

    def locked(self, key: str) -> bool:
        with self._lock:
            until = self._locked_until.get(key)
            if until is None:
                return False
            if self._clock() >= until:
                del self._locked_until[key]
                return False
            return True

    def failure(self, key: str) -> bool:

        now = self._clock()
        with self._lock:
            recent = [t for t in self._failures.get(key, []) if now - t < self.window] + [now]
            if len(recent) >= self.max_failures:
                self._failures.pop(key, None)
                self._locked_until[key] = now + self.lockout
                return True
            self._failures[key] = recent
            return False

    def success(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)



@dataclass(frozen=True)
class TLSSettings:


    require: bool
    cert_pem: str = ""
    key_pem: str = ""
    cert_location: str = ""
    key_location: str = ""
    ca_pem: str = ""
    ca_location: str = ""

    @property
    def has_server_material(self) -> bool:
        return bool((self.cert_pem and self.key_pem) or (self.cert_location and self.key_location))

    @property
    def has_ca(self) -> bool:
        return bool(self.ca_pem or self.ca_location)


def parse_bool(raw: str | None, name: str, default: bool) -> bool:
    if raw is None or raw.strip() == "":
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes"}:
        return True
    if value in {"0", "false", "no"}:
        return False
    raise SecurityConfigurationError(f"{name} must be true or false")


def tls_settings_from_env(environ: Mapping[str, str] | None = None, *, server_prefix: str = "CENTRAL_TLS") -> TLSSettings:
    values = os.environ if environ is None else environ
    require = parse_bool(values.get("WM_REQUIRE_TLS"), "WM_REQUIRE_TLS", True)

    def pair(pem_name: str, location_name: str) -> tuple[str, str]:
        pem = values.get(pem_name, "").strip()
        location = values.get(location_name, "").strip()
        if pem and location:
            raise SecurityConfigurationError(f"Configure only one of {pem_name} or {location_name}")
        return pem, location

    cert_pem, cert_location = pair(f"{server_prefix}_CERT_PEM", f"{server_prefix}_CERT_LOCATION")
    key_pem, key_location = pair(f"{server_prefix}_KEY_PEM", f"{server_prefix}_KEY_LOCATION")
    ca_pem, ca_location = pair("WM_CA_PEM", "WM_CA_LOCATION")
    return TLSSettings(require, cert_pem, key_pem, cert_location, key_location, ca_pem, ca_location)


def server_tls_context(settings: TLSSettings) -> ssl.SSLContext | None:
    if not settings.has_server_material:
        if settings.cert_pem or settings.key_pem or settings.cert_location or settings.key_location:
            raise SecurityConfigurationError("TLS needs both a certificate and its private key")
        if settings.require:
            raise SecurityConfigurationError(
                "TLS is required (WM_REQUIRE_TLS=true) but no server certificate/key is configured; "
                "run scripts/gen_certs.sh and set CENTRAL_TLS_CERT_LOCATION/CENTRAL_TLS_KEY_LOCATION "
                "(or the *_PEM variables)"
            )
        return None
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    if settings.cert_location:
        context.load_cert_chain(settings.cert_location, settings.key_location)
        return context
    with tempfile.TemporaryDirectory(prefix="wm-tls-") as directory:
        cert_path = os.path.join(directory, "cert.pem")
        key_path = os.path.join(directory, "key.pem")
        for path, content in ((cert_path, settings.cert_pem), (key_path, settings.key_pem)):
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(content if content.endswith("\n") else content + "\n")
        context.load_cert_chain(cert_path, key_path)
    return context


class ReloadingServerContext:

    CHECK_INTERVAL = 1.0

    def __init__(self, settings: TLSSettings, context: ssl.SSLContext,
                 on_reload: Callable[[str], None] | None = None) -> None:
        self._settings = settings
        self._context = context
        self._on_reload = on_reload
        self._lock = threading.Lock()
        self._stamp = self._file_stamp()
        self._last_check = time.monotonic()
        self.reloads = 0

    def _file_stamp(self) -> tuple[int, int] | None:
        if not (self._settings.cert_location and self._settings.key_location):
            return None
        try:
            return (os.stat(self._settings.cert_location).st_mtime_ns,
                    os.stat(self._settings.key_location).st_mtime_ns)
        except OSError:
            return None

    def current(self) -> ssl.SSLContext:
        if self._stamp is None and not self._settings.cert_location:
            return self._context
        now = time.monotonic()
        with self._lock:
            if now - self._last_check < self.CHECK_INTERVAL:
                return self._context
            self._last_check = now
            stamp = self._file_stamp()
            if stamp is None or stamp == self._stamp:
                return self._context
            self._stamp = stamp
            try:
                context = server_tls_context(self._settings)
            except (ssl.SSLError, OSError, ValueError) as exc:
                LOGGER.error("TLS certificate/key changed but could not be loaded (%s); keeping the previous one", exc)
                return self._context
            assert context is not None
            self._context = context
            self.reloads += 1
        LOGGER.warning("TLS certificate/key reloaded from %s (no restart needed)", self._settings.cert_location)
        if self._on_reload is not None:
            try:
                self._on_reload(self._settings.cert_location)
            except Exception:
                LOGGER.exception("TLS reload callback failed")
        return self._context

    def wrap_socket(self, *args, **kwargs):  
        return self.current().wrap_socket(*args, **kwargs)

    def __getattr__(self, name: str):
        return getattr(self.current(), name)


def reloading_server_tls_context(settings: TLSSettings,
                                 on_reload: Callable[[str], None] | None = None) -> ReloadingServerContext | None:
    context = server_tls_context(settings)
    return None if context is None else ReloadingServerContext(settings, context, on_reload)


def client_tls_context(settings: TLSSettings) -> ssl.SSLContext | None:
    if not settings.has_ca:
        if settings.require:
            raise SecurityConfigurationError(
                "TLS is required (WM_REQUIRE_TLS=true) but no CA certificate is configured; "
                "set WM_CA_LOCATION (or WM_CA_PEM) to the ca.crt made by scripts/gen_certs.sh"
            )
        return None
    context = ssl.create_default_context(
        ssl.Purpose.SERVER_AUTH, cafile=settings.ca_location or None, cadata=settings.ca_pem or None,
    )
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    return context
