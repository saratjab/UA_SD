from __future__ import annotations

import json
import os
import socket
import sqlite3
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest import mock

from common import protocol, security
from common.kafka_contract import encode, envelope
from common.netinfo import reported_ip
from common.security import FailureLimiter
from WM_Central.admin_api import CentralAdminServer
from WM_Central.audit import Actor
from WM_Central.database import Database
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.socket_server import CentralSocketServer
from WM_Central.state_manager import StateManager
from WM_Central.tests.helpers import authenticate_socket, connect_station
from WM_FO.kafka_client import FieldOperator
from WM_Registry.registry_api import RegistryServer
from WM_WS.WM_WS_M.registry_client import RegistryClient, RegistryError


class _Publisher:
    def __init__(self) -> None:
        self.records: list[tuple[str, dict]] = []

    def publish(self, topic, message, *, key=None):
        self.records.append((topic, message))

    def publish_nowait(self, topic, message, *, key=None):
        self.records.append((topic, message))
        return True


class AuditTestCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.db = Database(self.tmp / "central.db")
        self.addCleanup(self.db.close)
        self.db.initialize()
        self.db.add_operator("OP_001")
        self.state = StateManager(self.db)

    def entries(self, **filters) -> list[dict]:
        return self.db.audit.query(limit=500, **filters)

    def actions(self) -> list[str]:
        return [e["action"] for e in reversed(self.entries())]


class AuditStoreTests(AuditTestCase):
    def test_entry_has_every_required_field(self) -> None:
        self.db.audit.record("AUTH", "AUTH_FAILED", "FAILURE", actor=Actor("WS", "WS_9", "10.0.0.7"),
                             ws_id="WS_9", reason="bad_proof")
        entry = self.entries()[0]
        self.assertRegex(entry["ts"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")      
        self.assertEqual((entry["actor_type"], entry["actor_id"], entry["source_ip"]), ("WS", "WS_9", "10.0.0.7")) 
        self.assertEqual((entry["category"], entry["action"], entry["outcome"]), ("AUTH", "AUTH_FAILED", "FAILURE"))
        self.assertEqual(entry["details"], {"reason": "bad_proof"})

    def test_hash_chain_detects_tampering(self) -> None:
        for n in range(5):
            self.db.audit.record("SYSTEM", f"E{n}", "INFO", n=n)
        self.assertEqual(self.db.audit.verify()["entries"], 5)
        self.assertTrue(self.db.audit.verify()["ok"])
        raw = sqlite3.connect(self.tmp / "central.db")
        raw.execute("DROP TRIGGER audit_log_no_update")
        raw.execute("UPDATE audit_log SET details = '{\"n\":99}' WHERE action = 'E2'")
        raw.commit()
        raw.close()
        result = self.db.audit.verify()
        self.assertFalse(result["ok"])
        self.assertEqual(result["first_bad_id"], self.entries(action="E2")[0]["audit_id"])

    def test_log_is_append_only(self) -> None:
        self.db.audit.record("SYSTEM", "X", "INFO")
        with self.db.transaction() as conn:
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("DELETE FROM audit_log")
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE audit_log SET outcome = 'SUCCESS'")

    def record_at(self, ts: str, action: str, ws_id: str | None = None) -> None:
        with mock.patch("WM_Central.audit._now", return_value=ts):
            self.db.audit.record("AUTH", action, "FAILURE", ws_id=ws_id)

    def test_query_by_time_range_and_exact_action(self) -> None:
        self.record_at("2026-12-12T23:59:59.999Z", "AUTH_FAILED", "WS_1")
        self.record_at("2026-12-13T10:00:00.000Z", "AUTH_FAILED", "WS_1")
        self.record_at("2026-12-13T10:30:00.000Z", "AUTH_LOCKOUT", "WS_1")
        self.record_at("2026-12-14T00:00:00.000Z", "AUTH_FAILED", "WS_2")
        day = self.entries(since="2026-12-13T00:00:00.000Z", until="2026-12-13T23:59:59.999Z")
        self.assertEqual([e["ts"] for e in day], ["2026-12-13T10:30:00.000Z", "2026-12-13T10:00:00.000Z"])
        edge = self.entries(since="2026-12-13T10:00:00.000Z", until="2026-12-13T10:00:00.000Z")
        self.assertEqual(len(edge), 1, "both bounds are inclusive")
        self.assertEqual([e["action"] for e in self.entries(action="AUTH_LOCKOUT")], ["AUTH_LOCKOUT"])
        self.assertEqual(self.entries(action="AUTH_LOCK"), [], "action is an exact match, not a prefix")
        self.assertEqual(self.db.audit.actions(), ["AUTH_FAILED", "AUTH_LOCKOUT"])

    def test_parse_query_time(self) -> None:
        from WM_Central.audit import parse_query_time
        self.assertEqual(parse_query_time("2026-12-13"), "2026-12-13T00:00:00.000Z")
        self.assertEqual(parse_query_time("2026-12-13", end_of_day=True), "2026-12-13T23:59:59.999Z")
        self.assertEqual(parse_query_time("2026-12-13T10:00:00+01:00"), "2026-12-13T09:00:00.000Z")
        self.assertEqual(parse_query_time("2026-12-13T10:00:00 01:00"), "2026-12-13T09:00:00.000Z",
                         "an unencoded '+' arrives as a space")
        self.assertEqual(parse_query_time("2026-12-13T10:00"), "2026-12-13T10:00:00.000Z")
        self.assertIsNone(parse_query_time(""))
        with self.assertRaises(ValueError):
            parse_query_time("yesterday")

    def test_jsonl_copy_for_external_tools(self) -> None:
        path = self.tmp / "logs" / "audit.jsonl"
        self.db.audit.set_jsonl_path(path)
        self.db.audit.record("STATION", "WS_FAULT", "ALERT", actor=Actor("WS", "WS_1", "1.2.3.4"), ws_id="WS_1", fault="leak")
        line = json.loads(path.read_text().strip())
        self.assertEqual((line["action"], line["source_ip"], line["details"]), ("WS_FAULT", "1.2.3.4", {"fault": "leak"}))

    def test_query_filters_and_counts(self) -> None:
        self.db.audit.record("AUTH", "AUTH_FAILED", "FAILURE", ws_id="A")
        self.db.audit.record("AUTH", "AUTH_SUCCEEDED", "SUCCESS", ws_id="B")
        self.assertEqual([e["ws_id"] for e in self.entries(outcome="FAILURE")], ["A"])
        self.assertEqual(self.db.audit.counts(), {"FAILURE": 1, "SUCCESS": 1})
        first = self.entries(ws_id="A")[0]["audit_id"]
        self.assertEqual([e["ws_id"] for e in self.db.audit.query(after=first)], ["B"])


class AuditedSocketTests(AuditTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.server = CentralSocketServer("127.0.0.1", 0, self.state)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.credential = self.db.registry_register("WS_1", "Alicante", iterations=1000).token.token

    def connect(self) -> socket.socket:
        sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=3)
        self.addCleanup(sock.close)
        return sock

    def test_success_failure_key_and_disconnect_are_audited_with_ip(self) -> None:
        authenticate_socket(self.connect(), "WS_1", "wrong")
        sock = self.connect()
        self.assertEqual(authenticate_socket(sock, "WS_1", self.credential)["type"], "AUTH_OK")
        protocol.send_message(sock, protocol.fault_message("WS_1", "health_ko", "leak", "2026-11-29T10:00:00Z"))
        protocol.receive_message(sock)
        sock.close()
        self.assertTrue(_wait(lambda: "WS_DISCONNECTED" in self.actions()))
        failed = self.entries(action="AUTH_FAILED")[0]
        self.assertEqual((failed["source_ip"], failed["details"]["reason"]), ("127.0.0.1", "bad_proof"))
        ok = self.entries(action="AUTH_SUCCEEDED")[0]
        self.assertEqual((ok["outcome"], ok["details"]["key_version"]), ("SUCCESS", 1))
        self.assertEqual(self.entries(action="KEY_ISSUED")[0]["details"]["cipher"], "AES-256-GCM")
        self.assertEqual(self.entries(action="WS_FAULT")[0]["outcome"], "ALERT")
        self.assertTrue(self.db.audit.verify()["ok"])

    def test_repeated_failures_lock_the_station_and_raise_an_alert(self) -> None:
        for _ in range(5):
            authenticate_socket(self.connect(), "WS_1", "wrong")
        reply = self.connect()
        protocol.send_message(reply, protocol.auth_hello_message("WS_1"))
        self.assertEqual(protocol.receive_message(reply), {"type": "AUTH_FAIL", "reason": "too_many_attempts"})
        alert = self.entries(action="AUTH_LOCKOUT")[0]
        self.assertEqual((alert["outcome"], alert["ws_id"]), ("ALERT", "WS_1"))
        self.assertEqual(authenticate_socket(self.connect(), "WS_1", self.credential)["reason"], "too_many_attempts")

    def test_unregistered_station_is_audited(self) -> None:
        sock = self.connect()
        protocol.send_message(sock, protocol.auth_hello_message("WS_404"))
        protocol.receive_message(sock)
        entry = self.entries(action="AUTH_FAILED")[0]
        self.assertEqual((entry["ws_id"], entry["details"]["reason"]), ("WS_404", "not_registered"))


class FailureLimiterTests(unittest.TestCase):
    def test_lock_expires(self) -> None:
        now = [0.0]
        limiter = FailureLimiter(max_failures=3, window=60, lockout=30, clock=lambda: now[0])
        self.assertFalse(limiter.failure("k"))
        self.assertFalse(limiter.failure("k"))
        self.assertTrue(limiter.failure("k"))
        self.assertTrue(limiter.locked("k"))
        now[0] = 31
        self.assertFalse(limiter.locked("k"))

    def test_failures_outside_the_window_do_not_count(self) -> None:
        now = [0.0]
        limiter = FailureLimiter(max_failures=2, window=10, lockout=30, clock=lambda: now[0])
        limiter.failure("k")
        now[0] = 11
        self.assertFalse(limiter.failure("k"))


class AuditedAdminAndRegistryTests(AuditTestCase):
    def setUp(self) -> None:
        super().setUp()
        connect_station(self.state, "WS_1", "Alicante", _Closable())
        self.db.issue_station_key("WS_1")
        self.service = CentralKafkaService(self.db, self.state, _Publisher())

    def admin(self, *, behind_proxy: bool = False) -> str:
        server = CentralAdminServer("127.0.0.1", 0, "tok", self.state, self.service,
                                    require_forwarded_https=behind_proxy)
        server.start()
        self.addCleanup(server.stop)
        return f"http://127.0.0.1:{server.port}"

    @staticmethod
    def post(url: str, body: dict, token: str | None = "tok", headers: dict | None = None) -> int:
        request = urllib.request.Request(url + "/v1/control", data=json.dumps(body).encode(), method="POST", headers={
            "Content-Type": "application/json", "Idempotency-Key": "8a6e0804-2bd0-4672-b79a-d97588a5cc5a",
            **({"Authorization": f"Bearer {token}"} if token else {}), **(headers or {})})
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status
        except urllib.error.HTTPError as exc:
            return exc.code

    def test_admin_commands_and_unauthorized_attempts_are_audited(self) -> None:
        url = self.admin()
        self.assertEqual(self.post(url, {"action": "block", "station_id": "WS_1"}, token="nope"), 401)
        self.assertEqual(self.post(url, {"action": "block", "station_id": "WS_1"}), 200)
        self.assertEqual(self.post(url, {"action": "restore_keys", "station_id": "WS_1"}), 200)
        bad = self.entries(action="ADMIN_UNAUTHORIZED")[0]
        self.assertEqual((bad["outcome"], bad["source_ip"], bad["details"]["reason"]), ("FAILURE", "127.0.0.1", "wrong token"))
        commands = self.entries(action="ADMIN_COMMAND")
        self.assertEqual({c["details"]["command"] for c in commands}, {"block", "restore_keys"})
        self.assertTrue(all(c["actor_type"] == "ADMIN" and c["source_ip"] == "127.0.0.1" for c in commands))
        restored = self.entries(action="KEYS_RESTORED")[0]
        self.assertEqual((restored["outcome"], restored["actor_id"], restored["details"]["revoked_key_version"]),
                         ("ALERT", "admin-panel", 1))

    def test_behind_the_https_proxy_the_browser_ip_is_recorded(self) -> None:
        url = self.admin(behind_proxy=True)
        self.post(url, {"action": "block", "station_id": "WS_1"},
                  headers={"X-Forwarded-Proto": "https", "X-Forwarded-For": "88.1.2.3, 10.0.0.1"})
        self.assertEqual(self.entries(action="ADMIN_COMMAND")[0]["source_ip"], "88.1.2.3")

    def test_registry_operations_are_audited(self) -> None:
        registry = RegistryServer("127.0.0.1", 0, self.db, enrollment_token="t", ssl_context=None, iterations=1000)
        registry.start()
        self.addCleanup(registry.stop)
        client = RegistryClient(f"http://127.0.0.1:{registry.port}", None)
        with self.assertRaises(RegistryError):
            client.register("WS_2", "Elche", enrollment_token="wrong")
        credential = client.register("WS_2", "Elche", enrollment_token="t")[1]["credential"]
        client.unregister("WS_2", credential)
        self.assertEqual([a for a in self.actions() if a.startswith(("WS_", "REGISTRATION"))],
                         ["REGISTRATION_REJECTED", "WS_REGISTERED", "WS_UNREGISTERED"])
        self.assertNotIn(credential, json.dumps(self.entries()))

    def test_fo_requests_carry_the_operator_ip_and_decision(self) -> None:
        message = envelope("ACTIVATION_REQUEST", {"duration_seconds": 5}, ws_id="WS_1", operator_id="OP_001",
                           request_id="r1", source_ip="192.168.1.50")
        self.service.handle_activation(message)
        entry = self.entries(action="IRRIGATION_REQUESTED")[0]
        self.assertEqual((entry["actor_type"], entry["actor_id"], entry["source_ip"], entry["outcome"],
                          entry["details"]["decision"]), ("FO", "OP_001", "192.168.1.50", "SUCCESS", "AUTHORIZED"))
        self.service.handle_engine_event(envelope("IRRIGATION_COMPLETED", {
            "end_reason": "LEAK_DETECTED", "duration_seconds": 1, "accumulated_volume_liters": 0.5},
            ws_id="WS_1", operator_id="OP_001", request_id="r1", source_ip="192.168.1.60"))
        done = self.entries(action="IRRIGATION_COMPLETED")[0]
        self.assertEqual((done["outcome"], done["source_ip"], done["details"]["end_reason"]),
                         ("ALERT", "192.168.1.60", "LEAK_DETECTED"))

    def test_field_operator_reports_its_ip(self) -> None:
        publisher = _Publisher()
        operator = FieldOperator("OP_001", publisher, source_ip="192.168.1.50")
        operator.request_irrigation("WS_1", 5)
        self.assertEqual(publisher.records[0][1]["source_ip"], "192.168.1.50")

    def test_reported_ip_override(self) -> None:
        with mock.patch.dict(os.environ, {"WM_REPORTED_IP": "10.20.30.40"}):
            self.assertEqual(reported_ip("localhost"), "10.20.30.40")
        self.assertRegex(reported_ip("127.0.0.1"), r"^\d+\.\d+\.\d+\.\d+$")


class _Closable:
    def close(self) -> None:
        pass


def _wait(predicate, timeout: float = 3.0) -> bool:
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


if __name__ == "__main__":
    unittest.main()
