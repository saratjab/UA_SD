from __future__ import annotations

import json
import socket
from typing import Any


STX = 0x02
ETX = 0x03
MAX_DATA_SIZE = 1024 * 1024

HELLO_WS_E = "HELLO_WS_E"
HELLO_ACK = "HELLO_ACK"
HEALTH_CHECK = "HEALTH_CHECK"
HEALTH_OK = "HEALTH_OK"
HEALTH_KO = "HEALTH_KO"

REGISTER_WS = "REGISTER_WS"
REGISTER_ACK = "REGISTER_ACK"
REGISTER_NACK = "REGISTER_NACK"
WS_E_FAULT = "WS_E_FAULT"
WS_E_FAULT_RESOLVED = "WS_E_FAULT_RESOLVED"
FAULT_ACK = "FAULT_ACK"
FAULT_NACK = "FAULT_NACK"
WS_HEARTBEAT = "WS_HEARTBEAT"

AUTH_HELLO = "AUTH_HELLO"
AUTH_CHALLENGE = "AUTH_CHALLENGE"
AUTH_RESPONSE = "AUTH_RESPONSE"
AUTH_OK = "AUTH_OK"
AUTH_FAIL = "AUTH_FAIL"
HEARTBEAT_ACK = "HEARTBEAT_ACK"

ACK = "ACK"
NACK = "NACK"


class ProtocolError(Exception):
    pass


class InvalidLRCError(ProtocolError):
    pass


class MalformedFrameError(ProtocolError):
    pass


class ConnectionClosedError(ProtocolError):
    pass


def calculate_lrc(data: bytes) -> int:
    lrc = 0
    for byte in data:
        lrc ^= byte
    return lrc


def create_frame(message: dict[str, Any]) -> bytes:
    data = json.dumps(message, separators=(",", ":")).encode("utf-8")
    return bytes([STX]) + data + bytes([ETX, calculate_lrc(data)])


def parse_frame(frame: bytes) -> dict[str, Any]:
    if len(frame) < 4:
        raise MalformedFrameError("frame too short")
    if frame[0] != STX:
        raise MalformedFrameError("missing STX")

    try:
        etx_index = frame.index(bytes([ETX]), 1)
    except ValueError as exc:
        raise MalformedFrameError("missing ETX") from exc

    if etx_index != len(frame) - 2:
        raise MalformedFrameError("unexpected bytes after LRC")

    data = frame[1:etx_index]
    expected_lrc = frame[-1]
    actual_lrc = calculate_lrc(data)
    if expected_lrc != actual_lrc:
        raise InvalidLRCError("invalid LRC")

    try:
        decoded = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MalformedFrameError("invalid JSON payload") from exc

    if not isinstance(decoded, dict):
        raise MalformedFrameError("JSON payload must be an object")
    return decoded


def recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionClosedError("socket closed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def receive_frame(sock: socket.socket) -> bytes:
    while True:
        first = recv_exact(sock, 1)
        if first[0] == STX:
            break

    data = bytearray()
    while True:
        current = recv_exact(sock, 1)
        if current[0] == ETX:
            break
        data.extend(current)
        if len(data) > MAX_DATA_SIZE:
            raise MalformedFrameError("frame payload too large")

    lrc = recv_exact(sock, 1)
    return bytes([STX]) + bytes(data) + bytes([ETX]) + lrc


def receive_message(sock: socket.socket) -> dict[str, Any]:
    return parse_frame(receive_frame(sock))


def send_message(sock: socket.socket, message: dict[str, Any]) -> None:
    sock.sendall(create_frame(message))


def ack_message() -> dict[str, str]:
    return {"type": ACK}


def nack_message(reason: str) -> dict[str, str]:
    return {"type": NACK, "reason": reason}


def register_ws_message(ws_id: str, location: str) -> dict[str, str]:
    return {"type": REGISTER_WS, "ws_id": ws_id, "location": location}


def auth_hello_message(ws_id: str, renew_key: bool = False) -> dict[str, Any]:
    message: dict[str, Any] = {"type": AUTH_HELLO, "ws_id": ws_id}
    if renew_key:
        message["renew_key"] = True
    return message


def auth_challenge_message(ws_id: str, nonce: str, salt: str, iterations: int) -> dict[str, Any]:
    return {"type": AUTH_CHALLENGE, "ws_id": ws_id, "nonce": nonce, "salt": salt, "iterations": iterations}


def auth_response_message(ws_id: str, proof: str) -> dict[str, str]:
    return {"type": AUTH_RESPONSE, "ws_id": ws_id, "proof": proof}


def auth_ok_message(ws_id: str, location: str, key: str | None = None, key_version: int | None = None,
                    cipher: str = "AES-256-GCM") -> dict[str, Any]:
    message: dict[str, Any] = {"type": AUTH_OK, "ws_id": ws_id, "location": location}
    if key is not None:
        message.update({"key": key, "key_version": key_version, "cipher": cipher})
    return message


def auth_fail_message(reason: str) -> dict[str, str]:
    return {"type": AUTH_FAIL, "reason": reason}


def register_ack_message(ws_id: str) -> dict[str, str]:
    return {"type": REGISTER_ACK, "ws_id": ws_id}


def register_nack_message(reason: str) -> dict[str, str]:
    return {"type": REGISTER_NACK, "reason": reason}


def fault_message(
    ws_id: str,
    fault: str,
    details: str,
    timestamp: str,
) -> dict[str, str]:
    return {
        "type": WS_E_FAULT,
        "ws_id": ws_id,
        "component": "WM_WS_E",
        "fault": fault,
        "details": details,
        "timestamp": timestamp,
    }


def fault_resolved_message(ws_id: str, timestamp: str) -> dict[str, str]:
    return {"type": WS_E_FAULT_RESOLVED, "ws_id": ws_id, "timestamp": timestamp}


def fault_ack_message(ws_id: str) -> dict[str, str]:
    return {"type": FAULT_ACK, "ws_id": ws_id}


def fault_nack_message(reason: str) -> dict[str, str]:
    return {"type": FAULT_NACK, "reason": reason}


def hello_ack_message(ws_id: str) -> dict[str, str]:
    return {"type": HELLO_ACK, "ws_id": ws_id, "status": "OK"}


def heartbeat_message(ws_id: str, sequence: int) -> dict[str, Any]:
    return {"type": WS_HEARTBEAT, "ws_id": ws_id, "sequence": sequence}


def heartbeat_ack_message(ws_id: str, sequence: Any) -> dict[str, Any]:
    return {"type": HEARTBEAT_ACK, "ws_id": ws_id, "sequence": sequence}


def health_check_message(ws_id: str, sequence: int, central_connected: bool = True,
                         central_session: int | None = None,
                         central_down_since: str | None = None,
                         station_key: tuple[int, str] | None = None,
                         revoke_key: bool = False) -> dict[str, Any]:
    
    message: dict[str, Any] = {"type": HEALTH_CHECK, "ws_id": ws_id, "sequence": sequence,
                               "central_connected": central_connected}
    if central_session is not None:
        message["central_session"] = central_session
    if central_down_since is not None:
        message["central_down_since"] = central_down_since
    if station_key is not None:
        message["key_version"], message["key"] = station_key
    elif revoke_key:
        message["key_revoked"] = True
    return message
