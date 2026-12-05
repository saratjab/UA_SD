from __future__ import annotations

import socket
import unittest
from unittest.mock import patch

from common import protocol, security
from WM_Central.models import EndReason, StationStatus
from WM_Central.socket_server import CentralSocketServer, MonitorConnection
from WM_Central.state_manager import StateManager

from .helpers import DatabaseTestCase, authenticate_socket, wait_until

A = StationStatus
CLOSED = (protocol.ConnectionClosedError, ConnectionError)


class SocketServerTestCase(DatabaseTestCase):
    register_timeout = 5.0

    def setUp(self) -> None:
        super().setUp()
        self.state = StateManager(self.db)
        self.server = CentralSocketServer(
            "127.0.0.1", 0, self.state, register_timeout=self.register_timeout
        )
        self.server.start()
        self.addCleanup(self.server.stop)

    def connect(self) -> socket.socket:
        sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=3.0)
        self.addCleanup(sock.close)
        return sock

    @staticmethod
    def call(sock: socket.socket, message: dict) -> dict:
        protocol.send_message(sock, message)
        return protocol.receive_message(sock)

    def credential(self, ws_id: str = "WS_001", location: str = "North Garden") -> str:
        cache = self.__dict__.setdefault("_credentials", {})
        if ws_id not in cache:
            cache[ws_id] = self.enroll(ws_id, location)
        return cache[ws_id]

    def registered(self, ws_id: str = "WS_001", location: str = "North Garden") -> socket.socket:
        credential = self.credential(ws_id, location)
        sock = self.connect()
        reply = authenticate_socket(sock, ws_id, credential)
        self.assertEqual(reply["type"], protocol.AUTH_OK)
        return sock

    def status(self, ws_id: str = "WS_001") -> StationStatus | None:
        return self.state.status_of(ws_id)

    def assert_closed(self, sock: socket.socket) -> None:
        with self.assertRaises(CLOSED):
            protocol.receive_message(sock)


class RegistrationTests(SocketServerTestCase):
    def test_registered_station_authenticates_and_becomes_available(self) -> None:
        credential = self.credential()
        sock = self.connect()
        reply = authenticate_socket(sock, "WS_001", credential)
        self.assertEqual({k: reply[k] for k in ("type", "ws_id", "location", "key_version", "cipher")},
                         {"type": "AUTH_OK", "ws_id": "WS_001", "location": "North Garden", "key_version": 1,
                          "cipher": "AES-256-GCM"})
        self.assertEqual(len(security.b64d(reply["key"])), 32)
        self.assertEqual(self.status(), A.AVAILABLE)

    def test_unregistered_station_is_rejected_and_closed(self) -> None:
        sock = self.connect()
        reply = self.call(sock, protocol.auth_hello_message("WS_404"))
        self.assertEqual(reply, {"type": "AUTH_FAIL", "reason": "not_registered"})
        self.assert_closed(sock)
        self.assertIsNone(self.status("WS_404"))

    def test_release1_self_enrollment_is_refused(self) -> None:
        sock = self.connect()
        reply = self.call(sock, protocol.register_ws_message("WS_001", "North Garden"))
        self.assertEqual(reply, {"type": "REGISTER_NACK", "reason": "registry_required"})
        self.assert_closed(sock)
        self.assertIsNone(self.db.get_station("WS_001"))

    def test_wrong_credential_is_rejected(self) -> None:
        self.credential()
        sock = self.connect()
        reply = authenticate_socket(sock, "WS_001", "not-the-real-secret")
        self.assertEqual(reply, {"type": "AUTH_FAIL", "reason": "bad_proof"})
        self.assert_closed(sock)
        self.assertNotEqual(self.status(), A.AVAILABLE)

    def test_the_challenge_never_contains_the_secret_and_changes_every_time(self) -> None:
        credential = self.credential()
        nonces = set()
        for _ in range(2):
            sock = self.connect()
            challenge = self.call(sock, protocol.auth_hello_message("WS_001"))
            self.assertEqual(challenge["type"], "AUTH_CHALLENGE")
            self.assertNotIn(credential, str(challenge))
            nonces.add(challenge["nonce"])
            sock.close()
        self.assertEqual(len(nonces), 2)

    def test_a_captured_proof_cannot_be_replayed_on_a_new_connection(self) -> None:
        credential = self.credential()
        first = self.connect()
        challenge = self.call(first, protocol.auth_hello_message("WS_001"))
        proof = security.proof_from_credential(credential, challenge["salt"], challenge["iterations"],
                                               "WS_001", challenge["nonce"])
        first.close()
        attacker = self.connect()
        self.call(attacker, protocol.auth_hello_message("WS_001"))
        reply = self.call(attacker, protocol.auth_response_message("WS_001", proof))
        self.assertEqual(reply, {"type": "AUTH_FAIL", "reason": "bad_proof"})

    def test_response_without_challenge_is_refused(self) -> None:
        sock = self.connect()
        reply = self.call(sock, protocol.auth_response_message("WS_001", "x"))
        self.assertEqual(reply, {"type": "AUTH_FAIL", "reason": "no_challenge"})
        self.assert_closed(sock)

    def test_expired_challenge_is_refused(self) -> None:
        credential = self.credential()
        sock = self.connect()
        challenge = self.call(sock, protocol.auth_hello_message("WS_001"))
        proof = security.proof_from_credential(credential, challenge["salt"], challenge["iterations"],
                                               "WS_001", challenge["nonce"])
        with patch("WM_Central.socket_server.time.monotonic", return_value=10**9):
            reply = self.call(sock, protocol.auth_response_message("WS_001", proof))
        self.assertEqual(reply, {"type": "AUTH_FAIL", "reason": "expired_challenge"})

    def test_invalid_ws_id_is_rejected(self) -> None:
        sock = self.connect()
        reply = self.call(sock, {"type": "AUTH_HELLO", "ws_id": 42})
        self.assertEqual(reply["reason"], "invalid_ws_id")

    def test_authenticating_twice_on_one_socket(self) -> None:
        sock = self.registered()
        again = self.call(sock, protocol.auth_hello_message("WS_001"))
        self.assertEqual(again, {"type": "AUTH_FAIL", "reason": "already_authenticated"})
        self.assertEqual(self.status(), A.AVAILABLE)

    def test_second_connection_cannot_hijack_a_connected_station(self) -> None:
        first = self.registered()
        second = self.connect()
        reply = authenticate_socket(second, "WS_001", self.credential())
        self.assertEqual(reply, {"type": "AUTH_FAIL", "reason": "already_connected"})
        self.assert_closed(second)
        self.assertEqual(self.status(), A.AVAILABLE)
        still_served = self.call(first, protocol.fault_resolved_message("WS_001", "t"))
        self.assertEqual(still_served["type"], "FAULT_ACK")

    def test_unregistering_while_connected_closes_the_session_on_next_heartbeat(self) -> None:
        sock = self.registered()
        self.assertEqual(self.call(sock, protocol.heartbeat_message("WS_001", 1))["type"], "HEARTBEAT_ACK")
        self.db.registry_unregister("WS_001")
        reply = self.call(sock, protocol.heartbeat_message("WS_001", 2))
        self.assertEqual(reply, {"type": "NACK", "reason": "unregistered"})
        self.assert_closed(sock)
        self.assertTrue(wait_until(lambda: self.status() == A.DISCONNECTED))

    def test_silent_connection_is_closed_after_the_register_timeout(self) -> None:
        self.server.stop()
        server = CentralSocketServer("127.0.0.1", 0, self.state, register_timeout=0.3)
        server.start()
        self.addCleanup(server.stop)
        sock = socket.create_connection(("127.0.0.1", server.port), timeout=3.0)
        self.addCleanup(sock.close)
        self.assert_closed(sock)


class DisconnectTests(SocketServerTestCase):
    def test_closing_the_socket_marks_disconnected(self) -> None:
        sock = self.registered()
        sock.close()
        self.assertTrue(wait_until(lambda: self.status() == A.DISCONNECTED))

    def test_disconnect_ends_a_live_irrigation(self) -> None:
        sock = self.registered()
        self.db.record_irrigation_request("r1", "WS_001", "OP_001", 60)
        self.db.mark_irrigation_started("r1")
        sock.close()
        self.assertTrue(wait_until(lambda: self.status() == A.DISCONNECTED))
        self.assertEqual(self.db.get_irrigation("r1").end_reason, EndReason.DISCONNECTED)

    def test_stopping_the_server_disconnects_everyone(self) -> None:
        self.registered()
        self.server.stop()
        self.assertTrue(wait_until(lambda: self.status() == A.DISCONNECTED))


class FaultTests(SocketServerTestCase):
    def fault(self, ws_id: str = "WS_001", fault: str = "health_ko") -> dict:
        return protocol.fault_message(ws_id, fault, "KO from engine", "2026-10-05T12:00:00Z")

    def test_fault_makes_the_station_leak(self) -> None:
        sock = self.registered()
        reply = self.call(sock, self.fault())
        self.assertEqual(reply, {"type": "FAULT_ACK", "ws_id": "WS_001"})
        self.assertEqual(self.status(), A.LEAK)
        stored = self.db.get_open_fault("WS_001")
        self.assertEqual((stored.fault_type, stored.detected_at), ("health_ko", "2026-10-05T12:00:00Z"))

    def test_fault_ends_irrigation_in_progress(self) -> None:
        sock = self.registered()
        self.db.record_irrigation_request("r1", "WS_001", "OP_001", 60)
        self.db.mark_irrigation_started("r1")
        self.call(sock, self.fault())
        self.assertEqual(self.db.get_irrigation("r1").end_reason, EndReason.LEAK)

    def test_fault_before_registering_is_refused_and_closed(self) -> None:
        sock = self.connect()
        reply = self.call(sock, self.fault())
        self.assertEqual(reply, {"type": "FAULT_NACK", "reason": "not_registered"})
        self.assert_closed(sock)

    def test_fault_for_another_station_is_refused(self) -> None:
        sock = self.registered()
        reply = self.call(sock, self.fault(ws_id="WS_999"))
        self.assertEqual(reply, {"type": "FAULT_NACK", "reason": "ws_id_mismatch"})
        self.assertEqual(self.status(), A.AVAILABLE)

    def test_fault_without_a_name_is_refused(self) -> None:
        sock = self.registered()
        reply = self.call(sock, {"type": "WS_E_FAULT", "ws_id": "WS_001"})
        self.assertEqual(reply, {"type": "FAULT_NACK", "reason": "invalid_fault"})

    def test_repeated_fault_is_still_acknowledged(self) -> None:
        sock = self.registered()
        self.call(sock, self.fault())
        self.assertEqual(self.call(sock, self.fault(fault="timeout"))["type"], "FAULT_ACK")

    def test_fault_resolved_restores_availability(self) -> None:
        sock = self.registered()
        self.call(sock, self.fault())
        reply = self.call(sock, protocol.fault_resolved_message("WS_001", "t"))
        self.assertEqual(reply["type"], "FAULT_ACK")
        self.assertEqual(self.status(), A.AVAILABLE)


class BadInputTests(SocketServerTestCase):
    @staticmethod
    def bad_lrc_frame() -> bytes:
        data = b'{"type":"WS_E_FAULT"}'
        return bytes([protocol.STX]) + data + bytes([protocol.ETX, protocol.calculate_lrc(data) ^ 0xFF])

    def test_bad_frame_from_a_registered_station_is_nacked_and_tolerated(self) -> None:
        sock = self.registered()
        sock.sendall(self.bad_lrc_frame())
        self.assertEqual(protocol.receive_message(sock), {"type": "NACK", "reason": "invalid_lrc"})
        reply = self.call(sock, protocol.fault_message("WS_001", "timeout", "d", "t"))
        self.assertEqual(reply["type"], "FAULT_ACK")

    def test_bad_frame_before_registration_closes_the_connection(self) -> None:
        sock = self.connect()
        sock.sendall(self.bad_lrc_frame())
        self.assertEqual(protocol.receive_message(sock)["reason"], "invalid_lrc")
        self.assert_closed(sock)

    def test_non_json_payload_is_malformed(self) -> None:
        sock = self.registered()
        data = b"not json"
        sock.sendall(bytes([protocol.STX]) + data + bytes([protocol.ETX, protocol.calculate_lrc(data)]))
        self.assertEqual(protocol.receive_message(sock)["reason"], "malformed_frame")

    def test_unknown_message_type_from_a_registered_station(self) -> None:
        sock = self.registered()
        self.assertEqual(
            self.call(sock, {"type": "SELF_DESTRUCT"}), {"type": "NACK", "reason": "unknown_type"}
        )
        self.assertEqual(self.status(), A.AVAILABLE)

    def test_unknown_message_type_before_registration_closes(self) -> None:
        sock = self.connect()
        self.assertEqual(self.call(sock, {"type": "HELLO"})["reason"], "unknown_type")
        self.assert_closed(sock)


class SocketFailureVisibilityTests(unittest.TestCase):
    def test_monitor_response_uses_bounded_write_timeout_and_restores_read_timeout(self) -> None:
        first, second = socket.socketpair()
        try:
            first.settimeout(None)
            connection = MonitorConnection(first, ("127.0.0.1", 1234))
            write_timeouts: list[float | None] = []
            with patch(
                "WM_Central.socket_server.protocol.send_message",
                side_effect=lambda sock, _message: write_timeouts.append(sock.gettimeout()),
            ) as send:
                connection.send({"type": "ACK"})
            self.assertEqual(write_timeouts, [5.0])
            self.assertEqual(send.call_count, 1)
            self.assertIsNone(first.gettimeout())
        finally:
            first.close()
            second.close()

    def test_send_failure_includes_monitor_context_in_log(self) -> None:
        class FailedConnection:
            address = ("10.0.0.4", 8123)
            ws_id = "WS_001"

            def __repr__(self) -> str:
                return "<MonitorConnection 10.0.0.4:8123 ws_id=WS_001>"

            def send(self, _message):
                raise OSError("peer reset")

        with self.assertLogs("WM_Central.socket_server", level="WARNING") as captured:
            sent = CentralSocketServer._send(FailedConnection(), {"type": "ACK"})
        self.assertFalse(sent)
        self.assertIn("Monitor <MonitorConnection 10.0.0.4:8123 ws_id=WS_001>", "\n".join(captured.output))


class ManyStationsTests(SocketServerTestCase):
    def test_independent_stations_do_not_interfere(self) -> None:
        socks = {f"WS_{n:03d}": self.registered(f"WS_{n:03d}", f"Park {n}") for n in range(1, 6)}
        self.call(socks["WS_002"], protocol.fault_message("WS_002", "health_ko", "d", "t"))
        socks["WS_004"].close()
        self.assertTrue(wait_until(lambda: self.status("WS_004") == A.DISCONNECTED))
        self.assertEqual(
            {view.ws_id: view.status for view in self.state.snapshot()},
            {
                "WS_001": A.AVAILABLE,
                "WS_002": A.LEAK,
                "WS_003": A.AVAILABLE,
                "WS_004": A.DISCONNECTED,
                "WS_005": A.AVAILABLE,
            },
        )


if __name__ == "__main__":
    unittest.main()
