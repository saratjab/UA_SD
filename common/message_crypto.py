from __future__ import annotations

import json
import os
import secrets
from dataclasses import dataclass
from typing import Any, Callable, Protocol

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from .kafka_contract import (
    ACTIVATION_REQUESTS,
    LOCAL_OPERATOR_ID,
    OPERATOR_EVENTS,
    WS_COMMANDS,
    WS_EVENTS,
    MessageValidationError,
    decode,
    encode,
)
from .security import b64d, b64e, parse_bool, valid_ws_id


CIPHER_NAME = "AES-256-GCM"
ENVELOPE_VERSION = 1
KEY_BYTES = 32
NONCE_BYTES = 12
STATION_TOPICS = frozenset({WS_COMMANDS, WS_EVENTS})


class NoStationKey(RuntimeError):

    def __init__(self, ws_id: str | None) -> None:
        super().__init__(f"no encryption key for station {ws_id}")
        self.ws_id = ws_id


class UndecryptableMessage(MessageValidationError):


    def __init__(self, reason: str, ws_id: str | None = None, key_version: int | None = None) -> None:
        super().__init__(f"{reason} (ws_id={ws_id}, key_version={key_version})")
        self.reason = reason
        self.ws_id = ws_id
        self.key_version = key_version


class Keyring(Protocol):
    def current(self, ws_id: str) -> tuple[int, bytes] | None:
        pass

    def get(self, ws_id: str, key_version: int) -> bytes | None:
        pass

def encryption_required(environ: Any = None) -> bool:
    values = os.environ if environ is None else environ
    return parse_bool(values.get("WM_ENCRYPT_STATION_MESSAGES"), "WM_ENCRYPT_STATION_MESSAGES", True)


def new_station_key() -> bytes:
    return secrets.token_bytes(KEY_BYTES)


def must_seal(topic: str, message: dict[str, Any]) -> bool:
    if topic in STATION_TOPICS:
        return True
    return (topic in (ACTIVATION_REQUESTS, OPERATOR_EVENTS)
            and message.get("operator_id") == LOCAL_OPERATOR_ID
            and isinstance(message.get("ws_id"), str))


def is_sealed(value: object) -> bool:
    return isinstance(value, dict) and value.get("sealed") == CIPHER_NAME


def _aad(topic: str, ws_id: str, key_version: int) -> bytes:
    return f"WM-KAFKA|v{ENVELOPE_VERSION}|{topic}|{ws_id}|{key_version}".encode("utf-8")


def seal(topic: str, message: dict[str, Any], key: bytes, key_version: int) -> dict[str, Any]:
    ws_id = message.get("ws_id")
    if not isinstance(ws_id, str):
        raise ValueError("only messages with a ws_id can be sealed")
    nonce = secrets.token_bytes(NONCE_BYTES)
    ciphertext = AESGCM(key).encrypt(nonce, encode(message), _aad(topic, ws_id, key_version))
    sealed: dict[str, Any] = {"sealed": CIPHER_NAME, "v": ENVELOPE_VERSION, "ws_id": ws_id,
                              "key_version": key_version, "nonce": b64e(nonce), "ciphertext": b64e(ciphertext)}
    if message.get("operator_id") == LOCAL_OPERATOR_ID:
        sealed["operator_id"] = LOCAL_OPERATOR_ID
    return sealed


def open_sealed(topic: str, sealed: dict[str, Any], key: bytes) -> dict[str, Any]:
    ws_id, version = sealed.get("ws_id"), sealed.get("key_version")
    try:
        nonce = b64d(sealed["nonce"])
        ciphertext = b64d(sealed["ciphertext"])
    except (KeyError, ValueError) as exc:
        raise UndecryptableMessage("malformed", ws_id, version) from exc
    try:
        plain = AESGCM(key).decrypt(nonce, ciphertext, _aad(topic, ws_id, version))
    except (InvalidTag, ValueError) as exc:
        raise UndecryptableMessage("bad_ciphertext", ws_id, version) from exc
    message = decode(plain)
    if message.get("ws_id") != ws_id:
        raise UndecryptableMessage("ws_id_mismatch", ws_id, version)
    return message


@dataclass
class MessageCipher:
    keyring: Keyring
    require: bool = True

    def seal_bytes(self, topic: str, message: dict[str, Any]) -> bytes:
        if not must_seal(topic, message):
            return encode(message)
        ws_id = message.get("ws_id")
        current = self.keyring.current(ws_id) if isinstance(ws_id, str) else None
        if current is None:
            raise NoStationKey(ws_id if isinstance(ws_id, str) else None)
        version, key = current
        return json.dumps(seal(topic, message, key, version), separators=(",", ":")).encode("utf-8")

    def open_bytes(self, topic: str, raw: bytes | str) -> dict[str, Any]:
        outer = parse_outer(raw)
        if is_sealed(outer):
            ws_id, version = outer.get("ws_id"), outer.get("key_version")
            if not valid_ws_id(ws_id) or not isinstance(version, int) or isinstance(version, bool):
                raise UndecryptableMessage("malformed", ws_id if isinstance(ws_id, str) else None)
            key = self.keyring.get(ws_id, version)
            if key is None:
                raise UndecryptableMessage("unknown_key", ws_id, version)
            message = open_sealed(topic, outer, key)
        else:
            message = decode(outer)
            if self.require and must_seal(topic, message):
                raise UndecryptableMessage("plaintext_rejected", message.get("ws_id"))
        return message


def parse_outer(raw: bytes | str | dict[str, Any]) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    try:
        value = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MessageValidationError("message is not JSON") from exc
    if not isinstance(value, dict):
        raise MessageValidationError("envelope must be an object")
    return value


class SingleStationKeyring:

    def __init__(self, ws_id_provider: Callable[[], str | None]) -> None:
        self._ws_id = ws_id_provider
        self._key: tuple[int, bytes] | None = None

    def set(self, key_version: int, key: bytes) -> None:
        if len(key) != KEY_BYTES or key_version < 1:
            raise ValueError("invalid station key")
        self._key = (key_version, key)

    def clear(self) -> None:
        self._key = None

    @property
    def version(self) -> int | None:
        return self._key[0] if self._key else None

    def current(self, ws_id: str) -> tuple[int, bytes] | None:
        return self._key if self._key and ws_id == self._ws_id() else None

    def get(self, ws_id: str, key_version: int) -> bytes | None:
        if self._key and ws_id == self._ws_id() and key_version == self._key[0]:
            return self._key[1]
        return None
