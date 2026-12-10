from __future__ import annotations

import socket
import threading
import unittest

from common import protocol, security
from WM_WS.WM_WS_M.central_client import CentralClient


class CentralClientTests(unittest.TestCase):
    def test_check_connection_keeps_live_session_without_consuming_data(self) -> None:
        server_sock, client_sock = socket.socketpair()
        client = CentralClient("unused", 0, "WS_001")
        client.sock = client_sock
        try:
            protocol.send_message(server_sock, {"type": "REGISTER_ACK", "ws_id": "WS_001", "status": "OK"})
            self.assertTrue(client.check_connection())
            self.assertEqual(protocol.receive_message(client_sock)["type"], "REGISTER_ACK")
        finally:
            client.close()
            server_sock.close()

    def test_check_connection_detects_closed_session(self) -> None:
        server_sock, client_sock = socket.socketpair()
        client = CentralClient("unused", 0, "WS_001")
        client.sock = client_sock
        server_sock.close()
        try:
            with self.assertRaises(protocol.ConnectionClosedError):
                client.check_connection()
        finally:
            client.close()

    def test_authentication_answers_the_challenge_without_sending_the_secret(self) -> None:
        credential = security.new_credential()
        salt = security.new_salt()
        verifier = security.derive_verifier(credential, salt, 1000)
        result, received = self._run_authentication(credential, salt, verifier, accept=True)
        self.assertTrue(result)
        self.assertEqual([m["type"] for m in received], ["AUTH_HELLO", "AUTH_RESPONSE"])
        self.assertEqual(self.last_client.station_key, (1, "a2V5"))
        self.assertNotIn(credential, str(received))
        self.assertTrue(security.verify_proof(verifier, "WS_001", "nonce-1", received[1]["proof"]))

    def test_authentication_failure_is_reported_and_blocks_retries(self) -> None:
        credential = security.new_credential()
        salt = security.new_salt()
        client_result, _ = self._run_authentication(credential, salt, b"x" * 32, accept=False)
        self.assertFalse(client_result)

    def _answer(self, server_sock, reply):
        def serve():
            received.append(protocol.receive_message(server_sock))
            protocol.send_message(server_sock, reply)
        received: list = []
        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        return thread, received

    def test_unregistered_station_is_denied_by_central(self) -> None:
        server_sock, client_sock = socket.socketpair()
        client_sock.settimeout(3)
        client = CentralClient("unused", 0, "WS_001")
        client.sock = client_sock
        thread, received = self._answer(server_sock, protocol.auth_fail_message("not_registered"))
        try:
            self.assertFalse(client.register())
            thread.join(3)
            self.assertEqual([m["type"] for m in received], ["AUTH_HELLO"])
            self.assertEqual(client.last_auth_failure, "not_registered")
            self.assertTrue(client.auth_blocked)
        finally:
            client.close()
            server_sock.close()

    def test_without_a_token_no_proof_is_sent(self) -> None:
        server_sock, client_sock = socket.socketpair()
        client_sock.settimeout(3)
        client = CentralClient("unused", 0, "WS_001")
        client.sock = client_sock
        challenge = {"type": protocol.AUTH_CHALLENGE, "ws_id": "WS_001", "nonce": "n", "salt": "c2FsdA==",
                     "iterations": 1000}
        thread, received = self._answer(server_sock, challenge)
        try:
            self.assertFalse(client.register())
            thread.join(3)
            self.assertEqual(client.last_auth_failure, "no_token")
            self.assertTrue(client.auth_blocked)
            server_sock.setblocking(False)
            with self.assertRaises(BlockingIOError):
                server_sock.recv(1)
        finally:
            client.close()
            server_sock.close()

    def test_fault_notification(self) -> None:
        server_sock, client_sock = socket.socketpair()
        received: dict[str, object] = {}

        def server() -> None:
            received.update(protocol.receive_message(server_sock))
            protocol.send_message(server_sock, {"type": "FAULT_ACK", "ws_id": "WS_001", "status": "OK"})
            server_sock.close()

        thread = threading.Thread(target=server)
        thread.start()
        client = CentralClient("unused", 0, "WS_001", "North Garden")
        client.sock = client_sock
        try:
            self.assertTrue(client.report_fault("timeout", "No response", "2026-10-04T13:30:00Z"))
        finally:
            client.close()
            thread.join()

        self.assertEqual(received["type"], "WS_E_FAULT")
        self.assertEqual(received["fault"], "timeout")

    def _run_authentication(self, credential: str, salt: bytes, verifier: bytes,
                            accept: bool) -> tuple[bool, list[dict[str, object]]]:
        server_sock, client_sock = socket.socketpair()
        received: list[dict[str, object]] = []

        def server() -> None:
            received.append(protocol.receive_message(server_sock))
            protocol.send_message(server_sock, protocol.auth_challenge_message(
                "WS_001", "nonce-1", security.b64e(salt), 1000))
            response = protocol.receive_message(server_sock)
            received.append(response)
            ok = accept and security.verify_proof(verifier, "WS_001", "nonce-1", response["proof"])
            protocol.send_message(server_sock, protocol.auth_ok_message("WS_001", "North Garden", "a2V5", 1) if ok
                                  else protocol.auth_fail_message("bad_proof"))
            server_sock.close()

        thread = threading.Thread(target=server)
        thread.start()
        client = CentralClient("unused", 0, "WS_001", "North Garden", credential_provider=lambda: credential)
        client.sock = client_sock
        self.last_client = client
        try:
            result = client.register()
            if not accept:
                self.assertEqual(client.last_auth_failure, "bad_proof")
                self.assertTrue(client.auth_blocked)
        finally:
            client.close()
            thread.join()
        return result, received


if __name__ == "__main__":
    unittest.main()
