from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path
from typing import Callable

from common import protocol, security
from WM_Central.database import Database


class FakeClock:
    def __init__(self) -> None:
        self.ticks = 0

    def __call__(self) -> str:
        self.ticks += 1
        return f"2026-10-05T10:{self.ticks // 60:02d}:{self.ticks % 60:02d}Z"


class DatabaseTestCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Database(Path(tmp.name) / "test.db", clock=FakeClock())
        self.addCleanup(self.db.close)
        self.db.initialize()
        self.db.add_operator("OP_001", "One")
        self.db.add_operator("OP_002", "Two")

    def enroll(self, ws_id: str = "WS_001", location: str = "North Garden") -> str:
        result = self.db.registry_register(ws_id, location, iterations=TEST_PBKDF2_ITERATIONS)
        assert result.ok, result.reason
        assert result.credential is not None and result.token is not None
        self.enrolled_credential = result.credential
        return result.token.token


TEST_PBKDF2_ITERATIONS = 1000


def connect_station(state, ws_id: str, location: str | None, connection):
    db = state._db
    if not db.is_registered(ws_id):
        result = db.registry_register(ws_id, location or "Test Garden", iterations=TEST_PBKDF2_ITERATIONS)
        assert result.ok, result.reason
    return state.register(ws_id, connection)


def wait_until(predicate: Callable[[], bool], timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def authenticate_socket(sock, ws_id: str, credential: str) -> dict:
    protocol.send_message(sock, protocol.auth_hello_message(ws_id))
    challenge = protocol.receive_message(sock)
    if challenge.get("type") != protocol.AUTH_CHALLENGE:
        return challenge
    proof = security.proof_from_credential(credential, challenge["salt"], challenge["iterations"], ws_id,
                                           challenge["nonce"])
    protocol.send_message(sock, protocol.auth_response_message(ws_id, proof))
    return protocol.receive_message(sock)
