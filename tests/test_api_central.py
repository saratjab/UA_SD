from __future__ import annotations

import json
import os
from unittest import mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from common.kafka_contract import encode, envelope
from WM_Central.admin_api import CentralAdminServer
from WM_Central.config import parse_args
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.state_manager import StateManager
from WM_Central.tests.helpers import DatabaseTestCase, connect_station
from WM_Central.tests.test_admin_api import FakePublisher

ADMIN_TOKEN = "admin-token-for-api-tests"
READ_TOKEN = "read-token-for-api-tests"
SECRET_FIELDS = {"verifier", "salt", "credential", "source_ip", "last_seen_ip", "ip", "hash"}


class Connection:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class ApiCentralTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.state = StateManager(self.db)
        self.conn1 = Connection()
        connect_station(self.state, "WS_001", "North", self.conn1)
        connect_station(self.state, "WS_002", "South", Connection())
        self.db.issue_station_key("WS_001")
        self.publisher = FakePublisher()
        self.service = CentralKafkaService(self.db, self.state, self.publisher)
        self.server = CentralAdminServer("127.0.0.1", 0, ADMIN_TOKEN, self.state, self.service, read_token=READ_TOKEN)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.base_url = f"http://127.0.0.1:{self.server.port}"

    def call(self, method: str, path: str, body: dict | None = None, *, token: str | None = READ_TOKEN,
             headers: dict | None = None) -> tuple[int, dict]:
        sent = {"Accept": "application/json", **(headers or {})}
        if token is not None:
            sent["Authorization"] = f"Bearer {token}"
        data = None
        if body is not None:
            sent["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        request = Request(self.base_url + path, data=data, headers=sent, method=method)
        try:
            with urlopen(request, timeout=3) as response:
                return response.status, json.loads(response.read())
        except HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def audit_actions(self, action: str) -> list[dict]:
        return self.db.audit.query(action=action)

    def assert_no_secrets(self, value) -> None:
        if isinstance(value, dict):
            leaked = SECRET_FIELDS & set(value)
            self.assertFalse(leaked, f"secret field(s) in API response: {leaked}")
            for key, item in value.items():
                if key == "key":
                    self.assertIsInstance(item, dict)
                    self.assertLessEqual(set(item), {"state", "key_version", "issued_at", "revoked_at", "tampered_at_central"})
                self.assert_no_secrets(item)
        elif isinstance(value, list):
            for item in value:
                self.assert_no_secrets(item)


    def test_health_needs_no_token(self) -> None:
        status, body = self.call("GET", "/api/v1/health", token=None)
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "ok")

    def test_missing_or_wrong_token_is_rejected_and_audited(self) -> None:
        self.assertEqual(self.call("GET", "/api/v1/stations", token=None)[0], 401)
        self.assertEqual(self.call("GET", "/api/v1/stations", token="nope")[0], 401)
        entries = self.audit_actions("API_UNAUTHORIZED")
        self.assertEqual(len(entries), 2)
        self.assertEqual({e["details"]["reason"] for e in entries}, {"missing token", "wrong token"})
        self.assertEqual(entries[0]["category"], "API")
        self.assertEqual(entries[0]["source_ip"], "127.0.0.1")

    def test_read_token_reads_but_cannot_write(self) -> None:
        for path in ("/api/v1/summary", "/api/v1/stations", "/api/v1/operators", "/api/v1/irrigations",
                     "/api/v1/events"):
            self.assertEqual(self.call("GET", path)[0], 200, path)
        status, _ = self.call("PUT", "/api/v1/stations/WS_001/activation", {"state": "BLOCKED"})
        self.assertEqual(status, 403)
        self.assertEqual(self.call("DELETE", "/api/v1/stations/WS_001/key")[0], 403)
        self.assertEqual(self.db.get_station("WS_001").admin_state.value, "ACTIVE")
        self.assertEqual(self.db.station_key_info("WS_001")["state"], "ACTIVE")
        self.assertEqual(len(self.audit_actions("API_UNAUTHORIZED")), 2)

    def test_read_token_does_not_open_the_admin_api(self) -> None:
        self.assertEqual(self.call("GET", "/v1/stations")[0], 401)

    def test_admin_token_reads_too(self) -> None:
        self.assertEqual(self.call("GET", "/api/v1/stations", token=ADMIN_TOKEN)[0], 200)

    def test_without_read_token_configured_only_admin_reads(self) -> None:
        server = CentralAdminServer("127.0.0.1", 0, ADMIN_TOKEN, self.state, self.service)
        server.start()
        self.addCleanup(server.stop)
        self.base_url = f"http://127.0.0.1:{server.port}"
        self.assertEqual(self.call("GET", "/api/v1/stations", token="")[0], 401)
        self.assertEqual(self.call("GET", "/api/v1/stations", token=ADMIN_TOKEN)[0], 200)

    def test_https_required_behind_proxy(self) -> None:
        server = CentralAdminServer("127.0.0.1", 0, ADMIN_TOKEN, self.state, self.service,
                                    read_token=READ_TOKEN, require_forwarded_https=True)
        server.start()
        self.addCleanup(server.stop)
        self.base_url = f"http://127.0.0.1:{server.port}"
        self.assertEqual(self.call("GET", "/api/v1/stations")[0], 403)
        self.assertEqual(self.call("GET", "/api/v1/stations", headers={"X-Forwarded-Proto": "https"})[0], 200)


    def test_stations_show_registration_activation_and_key_state_without_secrets(self) -> None:
        status, body = self.call("GET", "/api/v1/stations")
        self.assertEqual(status, 200)
        rows = {row["station_id"]: row for row in body["stations"]}
        self.assertEqual(set(rows), {"WS_001", "WS_002"})
        ws1 = rows["WS_001"]
        self.assertTrue(ws1["registration"]["registered"])
        self.assertIsNotNone(ws1["registration"]["registered_at"])
        self.assertEqual(ws1["activation"], "ACTIVE")
        self.assertTrue(ws1["connected"])
        self.assertEqual(ws1["status"], "AVAILABLE")
        self.assertEqual(ws1["key"]["state"], "ACTIVE")
        self.assertEqual(ws1["key"]["key_version"], 1)
        self.assertEqual(rows["WS_002"]["key"]["state"], "NONE")
        self.assert_no_secrets(body)

    def test_single_station_and_unknown_station(self) -> None:
        status, body = self.call("GET", "/api/v1/stations/WS_002")
        self.assertEqual((status, body["location"]), (200, "South"))
        self.assertEqual(self.call("GET", "/api/v1/stations/WS_404")[0], 404)
        self.assertEqual(self.call("GET", "/api/v1/stations/bad%20id")[0], 404)
        self.assertEqual(self.call("GET", "/api/v1/nothing")[0], 404)

    def test_operators_show_last_seen_but_not_ip(self) -> None:
        request = envelope("AVAILABLE_STATIONS_REQUEST", {}, operator_id="OP_001", request_id="r-1")
        request["source_ip"] = "10.1.2.3"
        self.service.handle_activation_bytes(encode(request))
        self.assertEqual(self.db.get_operator("OP_001").last_seen_ip, "10.1.2.3")
        status, body = self.call("GET", "/api/v1/operators")
        self.assertEqual(status, 200)
        rows = {row["operator_id"]: row for row in body["operators"]}
        self.assertIsNotNone(rows["OP_001"]["last_seen_at"])
        self.assertIsNone(rows["OP_002"]["last_seen_at"])
        self.assertEqual(rows["OP_001"]["kind"], "field")
        self.assertEqual(rows["CENTRAL"]["kind"], "system")
        self.assert_no_secrets(body)
        self.assertNotIn("10.1.2.3", json.dumps(body))

    def test_operator_live_irrigation_and_last_request(self) -> None:
        request = envelope("ACTIVATION_REQUEST", {"duration_seconds": 30}, ws_id="WS_001", operator_id="OP_002",
                           request_id="req-api-1")
        self.service.handle_activation_bytes(encode(request))
        _, body = self.call("GET", "/api/v1/operators")
        op2 = {row["operator_id"]: row for row in body["operators"]}["OP_002"]
        self.assertEqual(op2["live_irrigations"], ["WS_001"])
        self.assertEqual(op2["last_request"]["request_id"], "req-api-1")
        _, irrigations = self.call("GET", "/api/v1/irrigations?scope=live")
        self.assertEqual([row["request_id"] for row in irrigations["live"]], ["req-api-1"])

    def test_unknown_operator_is_not_created(self) -> None:
        request = envelope("AVAILABLE_STATIONS_REQUEST", {}, operator_id="OP_GHOST", request_id="r-2")
        self.service.handle_activation_bytes(encode(request))
        self.assertIsNone(self.db.get_operator("OP_GHOST"))

    def test_events_show_problems_without_ips(self) -> None:
        self.call("GET", "/api/v1/stations", token="wrong") 
        self.state.audit("STATION", "WS_FAULT_RESOLVED", "INFO", ws_id="WS_001")
        status, body = self.call("GET", "/api/v1/events")
        self.assertEqual(status, 200)
        actions = [entry["action"] for entry in body["entries"]]
        self.assertIn("API_UNAUTHORIZED", actions)
        self.assertNotIn("WS_FAULT_RESOLVED", actions)
        self.assert_no_secrets(body)
        _, everything = self.call("GET", "/api/v1/events?all=1")
        self.assertIn("WS_FAULT_RESOLVED", [entry["action"] for entry in everything["entries"]])
        newest = everything["entries"][0]["audit_id"]
        _, after = self.call("GET", f"/api/v1/events?all=1&after={newest}")
        self.assertEqual(after["entries"], [])
        self.assertEqual(self.call("GET", "/api/v1/events?limit=x")[0], 400)

    def raw(self, path: str, token: str = READ_TOKEN) -> tuple[int, dict, bytes]:
        request = Request(self.base_url + path, headers={"Authorization": f"Bearer {token}"})
        try:
            with urlopen(request, timeout=3) as response:
                return response.status, dict(response.headers), response.read()
        except HTTPError as exc:
            return exc.code, dict(exc.headers), exc.read()

    def audit_at(self, ts: str, action: str, outcome: str = "FAILURE", ws_id: str | None = "WS_001") -> None:
        with mock.patch("WM_Central.audit._now", return_value=ts):
            self.state.audit("AUTH", action, outcome, ws_id=ws_id)

    def test_events_filter_by_time_range(self) -> None:
        self.audit_at("2026-12-12T23:59:00.000Z", "AUTH_FAILED")
        self.audit_at("2026-12-13T10:00:00.000Z", "AUTH_FAILED")
        self.audit_at("2026-12-13T23:59:59.000Z", "AUTH_LOCKOUT", "ALERT")
        self.audit_at("2026-12-14T00:00:01.000Z", "AUTH_FAILED")
        _, body = self.call("GET", "/api/v1/events?all=1&from=2026-12-13&to=2026-12-13")
        self.assertEqual([e["ts"] for e in body["entries"]],
                         ["2026-12-13T23:59:59.000Z", "2026-12-13T10:00:00.000Z"], "a date-only 'to' covers the day")
        _, body = self.call("GET", "/api/v1/events?all=1&from=2026-12-13T11:00:00%2B01:00&to=2026-12-13T10:00:00Z")
        self.assertEqual([e["ts"] for e in body["entries"]], ["2026-12-13T10:00:00.000Z"])
        self.assertEqual(self.call("GET", "/api/v1/events?from=yesterday")[0], 400)
        self.assertEqual(self.call("GET", "/api/v1/events?from=2026-12-14&to=2026-12-13")[0], 400)

    def test_events_filter_by_exact_action(self) -> None:
        self.audit_at("2026-12-13T10:00:00.000Z", "AUTH_FAILED")
        self.audit_at("2026-12-13T10:01:00.000Z", "AUTH_LOCKOUT", "ALERT")
        self.audit_at("2026-12-13T10:02:00.000Z", "AUTH_SUCCEEDED", "SUCCESS")
        _, body = self.call("GET", "/api/v1/events?action=AUTH_LOCKOUT")
        self.assertEqual([e["action"] for e in body["entries"]], ["AUTH_LOCKOUT"])
        _, body = self.call("GET", "/api/v1/events?action=AUTH_SUCCEEDED")
        self.assertEqual([e["action"] for e in body["entries"]], ["AUTH_SUCCEEDED"],
                         "an explicit action is not hidden by the problems-only default")
        self.assertEqual(self.call("GET", "/api/v1/events?action=auth%20failed")[0], 400)
        _, meta = self.call("GET", "/api/v1/meta")
        self.assertTrue({"AUTH_FAILED", "AUTH_LOCKOUT", "AUTH_SUCCEEDED"} <= set(meta["actions"]))

    def test_export_csv_and_json(self) -> None:
        self.audit_at("2026-12-13T10:00:00.000Z", "AUTH_FAILED")
        self.audit_at("2026-12-13T10:01:00.000Z", "AUTH_LOCKOUT", "ALERT")
        self.audit_at("2026-12-14T09:00:00.000Z", "AUTH_FAILED")
        status, headers, data = self.raw("/api/v1/events/export?format=csv&all=1&from=2026-12-13&to=2026-12-13")
        self.assertEqual(status, 200, data)
        self.assertTrue(headers["Content-Type"].startswith("text/csv"))
        self.assertRegex(headers["Content-Disposition"], r'^attachment; filename="audit_\d{8}T\d{6}Z\.csv"$')
        self.assertNotIn("X-WM-Truncated", headers)
        lines = data.decode().splitlines()
        self.assertEqual(lines[0], "audit_id,ts,category,action,outcome,actor_type,actor_id,ws_id,message,details")
        self.assertEqual([line.split(",")[3] for line in lines[1:]], ["AUTH_FAILED", "AUTH_LOCKOUT"],
                         "oldest first, only the selected day")
        status, headers, data = self.raw("/api/v1/events/export?format=json&action=AUTH_LOCKOUT")
        self.assertEqual(status, 200)
        body = json.loads(data)
        self.assertEqual((body["count"], body["truncated"]), (1, False))
        self.assertEqual(body["filters"], {"action": "AUTH_LOCKOUT"})
        self.assert_no_secrets(body)
        export = self.audit_actions("AUDIT_EXPORT")
        self.assertEqual([e["details"]["format"] for e in export], ["json", "csv"], "every export is audited")
        self.assertEqual(self.raw("/api/v1/events/export?format=xml")[0], 400)

    def test_admin_export_includes_ip_and_hash(self) -> None:
        self.call("GET", "/api/v1/stations", token="wrong")
        _, _, data = self.raw("/api/v1/events/export?format=csv&action=API_UNAUTHORIZED", token=ADMIN_TOKEN)
        header, first = data.decode().splitlines()[:2]
        self.assertIn("source_ip", header.split(","))
        self.assertIn("hash", header.split(","))
        self.assertIn("127.0.0.1", first)

    def test_export_is_capped(self) -> None:
        for minute in range(5):
            self.audit_at(f"2026-12-13T10:0{minute}:00.000Z", "AUTH_FAILED")
        with mock.patch("WM_Central.api_central.EXPORT_MAX_ROWS", 3):
            status, headers, data = self.raw("/api/v1/events/export?format=json&action=AUTH_FAILED")
        body = json.loads(data)
        self.assertEqual((status, body["count"], body["truncated"]), (200, 3, True))
        self.assertEqual(headers.get("X-WM-Truncated"), "1")
        self.assertEqual(body["continue_after"], body["entries"][-1]["audit_id"])

    def test_export_neutralises_spreadsheet_formulas(self) -> None:
        from WM_Central.audit import Actor
        self.state.audit("AUTH", "AUTH_FAILED", "FAILURE", actor=Actor("WS", "=HYPERLINK(1)"), ws_id="WS_001")
        _, _, data = self.raw("/api/v1/events/export?format=csv&action=AUTH_FAILED")
        text = data.decode()
        self.assertIn(",'=HYPERLINK(1),", text)
        self.assertNotIn(",=HYPERLINK", text)

    def test_summary(self) -> None:
        status, body = self.call("GET", "/api/v1/summary")
        self.assertEqual(status, 200)
        self.assertEqual(body["overview"]["stations"], 2)
        self.assertEqual(body["operators"], {"authorised": 2, "seen": 0, "online": 0})
        self.db.touch_operator("OP_001", "10.0.0.9")
        _, body = self.call("GET", "/api/v1/summary")
        self.assertEqual(body["operators"]["seen"], 1)

    def test_unregistered_stations_are_hidden(self) -> None:
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO watering_stations (ws_id, location, admin_state, registered_at) "
                         "VALUES ('WS_OLD', 'Nowhere', 'ACTIVE', '2026-01-01T00:00:00Z')")
        self.db.registry_unregister("WS_002")
        _, body = self.call("GET", "/api/v1/stations")
        self.assertEqual([s["station_id"] for s in body["stations"]], ["WS_001"])
        _, summary = self.call("GET", "/api/v1/summary")
        self.assertEqual(summary["overview"]["stations"], 1)
        self.assertEqual(self.call("GET", "/api/v1/stations/WS_OLD")[0], 404)
        status, body = self.call("PUT", "/api/v1/stations/WS_OLD/activation", {"state": "BLOCKED"}, token=ADMIN_TOKEN)
        self.assertEqual(status, 404)
        _, meta = self.call("GET", "/api/v1/meta")
        self.assertEqual(meta["stations"], ["WS_001"])

    def test_operators_show_seen_and_online(self) -> None:
        _, body = self.call("GET", "/api/v1/operators")
        self.assertFalse(any(o["seen"] for o in body["operators"]))
        self.db.touch_operator("OP_002", "10.0.0.9")
        _, body = self.call("GET", "/api/v1/operators")
        seen = {o["operator_id"]: o for o in body["operators"] if o["seen"]}
        self.assertEqual(list(seen), ["OP_002"])
        self.assertIn("online", seen["OP_002"])
        self.assert_no_secrets(body)

    def test_whoami_reports_the_scope(self) -> None:
        self.assertEqual(self.call("GET", "/api/v1/whoami")[1], {"scope": "read"})
        self.assertEqual(self.call("GET", "/api/v1/whoami", token=ADMIN_TOKEN)[1], {"scope": "admin"})
        self.assertEqual(self.call("GET", "/api/v1/whoami", token="nope")[0], 401)

    def test_admin_starts_and_stops_irrigation(self) -> None:
        status, body = self.call("POST", "/api/v1/stations/WS_001/irrigation", {"duration_seconds": 30},
                                 token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        self.assertEqual(body["results"][0]["status"], "AUTHORIZED")
        record = self.db.live_irrigations()["WS_001"]
        self.assertEqual((record.operator_id, record.requested_duration_s), ("CENTRAL", 30))
        status, body = self.call("DELETE", "/api/v1/stations/WS_001/irrigation", token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        sent = [m for _, m, _ in self.publisher.records] + [m for _, _, _, m in self.db.pending_outgoing()]
        self.assertIn("STOP_IRRIGATION", [m["event_type"] for m in sent])
        commands = [e["details"]["command"] for e in reversed(self.audit_actions("API_COMMAND"))]
        self.assertEqual(commands, ["start", "stop"])
        _, events = self.call("GET", "/api/v1/events?all=1&category=API")
        self.assertIn("Admin (Front) started irrigation on WS_001 for 30 s",
                      [e["message"] for e in events["entries"]])

    def test_irrigation_validation_and_read_token(self) -> None:
        self.assertEqual(self.call("POST", "/api/v1/stations/WS_001/irrigation", {"duration_seconds": 5})[0], 403)
        self.assertEqual(self.call("POST", "/api/v1/stations/WS_001/irrigation", {"duration_seconds": -1},
                                   token=ADMIN_TOKEN)[0], 400)
        self.assertEqual(self.call("POST", "/api/v1/stations/WS_001/irrigation", {"speed": 1},
                                   token=ADMIN_TOKEN)[0], 400)
        self.assertEqual(self.call("POST", "/api/v1/stations/WS_001/irrigation",
                                   {"duration_seconds": 5, "target_volume_liters": 2}, token=ADMIN_TOKEN)[0], 400)
        self.assertEqual(self.call("DELETE", "/api/v1/stations/WS_001/irrigation", token=ADMIN_TOKEN)[0], 409)
        self.assertEqual(self.call("POST", "/api/v1/stations/all/irrigation", {"duration_seconds": 0},
                                   token=ADMIN_TOKEN)[0], 400)

    def test_until_stopped_irrigation_with_empty_body(self) -> None:
        status, body = self.call("POST", "/api/v1/stations/WS_001/irrigation", {}, token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        record = self.db.live_irrigations()["WS_001"]
        self.assertIsNone(record.requested_duration_s)

    def test_event_filters(self) -> None:
        self.call("GET", "/api/v1/stations", token="nope")
        self.state.audit("STATION", "WS_FAULT", "ALERT", ws_id="WS_002", fault="LEAK")
        self.state.audit("STATION", "WS_FAULT_RESOLVED", "INFO", ws_id="WS_001")
        _, body = self.call("GET", "/api/v1/events?all=1&ws_id=WS_002")
        self.assertTrue(body["entries"] and all(e["ws_id"] == "WS_002" for e in body["entries"]))
        _, body = self.call("GET", "/api/v1/events?category=STATION&outcome=INFO")
        self.assertEqual([e["action"] for e in body["entries"]], ["WS_FAULT_RESOLVED"])
        _, body = self.call("GET", "/api/v1/events?all=1&q=fault%20on%20ws_002")
        self.assertEqual([e["message"] for e in body["entries"]], ["Fault on WS_002: LEAK"])
        _, body = self.call("GET", "/api/v1/events?all=1&q=127.0.0.1")
        self.assertEqual(body["entries"], [], "IP addresses must not be searchable")
        _, everything = self.call("GET", "/api/v1/events?all=1")
        newest = everything["entries"][0]["audit_id"]
        _, older = self.call("GET", f"/api/v1/events?all=1&before={newest}")
        self.assertTrue(all(e["audit_id"] < newest for e in older["entries"]))
        self.assertEqual(self.call("GET", "/api/v1/events?category=NOPE")[0], 400)
        self.assertEqual(self.call("GET", "/api/v1/events?outcome=NOPE")[0], 400)
        self.assert_no_secrets(everything)

    def test_verify_and_meta(self) -> None:
        status, body = self.call("GET", "/api/v1/events/verify")
        self.assertEqual(status, 200)
        self.assertTrue(body["ok"])
        _, meta = self.call("GET", "/api/v1/meta")
        self.assertIn("IRRIGATION", meta["categories"])
        self.assertIn("ALERT", meta["outcomes"])


    def test_admin_blocks_and_activates_with_put(self) -> None:
        status, body = self.call("PUT", "/api/v1/stations/WS_002/activation", {"state": "BLOCKED"}, token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        self.assertEqual(self.db.get_station("WS_002").admin_state.value, "BLOCKED")
        sent = [m for _, m, _ in self.publisher.records] + [m for _, _, _, m in self.db.pending_outgoing()]
        self.assertIn("BLOCK_WS", [m["event_type"] for m in sent])
        status, _ = self.call("PUT", "/api/v1/stations/WS_002/activation", {"state": "ACTIVE"}, token=ADMIN_TOKEN)
        self.assertEqual(status, 200)
        self.assertEqual(self.db.get_station("WS_002").admin_state.value, "ACTIVE")
        commands = self.audit_actions("API_COMMAND")
        self.assertEqual([e["details"]["command"] for e in reversed(commands)], ["block", "activate"])
        self.assertTrue(all(e["outcome"] == "SUCCESS" and e["source_ip"] == "127.0.0.1" for e in commands))

    def test_put_validation(self) -> None:
        self.assertEqual(self.call("PUT", "/api/v1/stations/WS_001/activation", {"state": "MAYBE"},
                                   token=ADMIN_TOKEN)[0], 400)
        self.assertEqual(self.call("PUT", "/api/v1/stations/WS_404/activation", {"state": "BLOCKED"},
                                   token=ADMIN_TOKEN)[0], 404)
        self.assertEqual(self.call("PUT", "/api/v1/stations/all/activation", {"state": "MAYBE"},
                                   token=ADMIN_TOKEN)[0], 400)
        self.assertEqual(self.call("PUT", "/api/v1/stations/WS_001/activation", {"state": "BLOCKED"},
                                   token=ADMIN_TOKEN, headers={"Idempotency-Key": "nope"})[0], 400)
        self.assertEqual(self.call("PUT", "/api/v1/stations/WS_001", {"state": "BLOCKED"}, token=ADMIN_TOKEN)[0], 404)
        self.assertEqual(self.call("POST", "/api/v1/stations", {}, token=ADMIN_TOKEN)[0], 404)

    def test_delete_key_restores_keys_and_takes_station_offline(self) -> None:
        status, body = self.call("DELETE", "/api/v1/stations/WS_001/key", token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        self.assertEqual(body["results"][0]["revoked_key_version"], 1)
        self.assertTrue(self.conn1.closed)
        _, station = self.call("GET", "/api/v1/stations/WS_001")
        self.assertEqual((station["status"], station["key"]["state"]), ("DISCONNECTED", "REVOKED"))
        self.assertEqual(self.call("DELETE", "/api/v1/stations/WS_001/key", token=ADMIN_TOKEN)[0], 409)
        outcomes = [e["outcome"] for e in reversed(self.audit_actions("API_COMMAND"))]
        self.assertEqual(outcomes, ["SUCCESS", "FAILURE"])



    def test_all_stations_routes_need_the_admin_token(self) -> None:
        for method, path, body in (("POST", "/api/v1/stations/all/irrigation", {}),
                                   ("DELETE", "/api/v1/stations/all/irrigation", None),
                                   ("PUT", "/api/v1/stations/all/activation", {"state": "BLOCKED"}),
                                   ("DELETE", "/api/v1/stations/all/key", None)):
            self.assertEqual(self.call(method, path, body)[0], 403, path)
        self.assertEqual(self.db.get_station("WS_001").admin_state.value, "ACTIVE")
        self.assertEqual(self.db.station_key_info("WS_001")["state"], "ACTIVE")

    def test_start_and_stop_irrigation_on_all_stations(self) -> None:
        self.call("PUT", "/api/v1/stations/WS_002/activation", {"state": "BLOCKED"}, token=ADMIN_TOKEN)
        status, body = self.call("POST", "/api/v1/stations/all/irrigation", {"duration_seconds": 30},
                                 token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        by_station = {r["station_id"]: r for r in body["results"]}
        self.assertEqual(by_station["WS_001"]["status"], "AUTHORIZED")
        self.assertEqual((by_station["WS_002"]["status"], by_station["WS_002"]["reason"]), ("SKIPPED", "OUT_OF_SERVICE"))
        self.assertEqual(set(self.db.live_irrigations()), {"WS_001"})
        status, body = self.call("DELETE", "/api/v1/stations/all/irrigation", token=ADMIN_TOKEN)
        self.assertEqual((status, [r["station_id"] for r in body["results"]]), (200, ["WS_001"]))
        entry = self.audit_actions("API_COMMAND")[1]
        self.assertEqual((entry["ws_id"], entry["details"]["scope"], entry["details"]["stations"]),
                         (None, "all", ["WS_001"]))

    def test_block_and_activate_all_stations(self) -> None:
        status, body = self.call("PUT", "/api/v1/stations/ALL/activation", {"state": "BLOCKED"}, token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        self.assertEqual({r["station_id"] for r in body["results"] if r["accepted"]}, {"WS_001", "WS_002"})
        self.assertTrue(all(s.admin_state.value == "BLOCKED" for s in self.db.list_stations()))
        status, _ = self.call("PUT", "/api/v1/stations/all/activation", {"state": "ACTIVE"}, token=ADMIN_TOKEN)
        self.assertEqual(status, 200)
        self.assertTrue(all(s.admin_state.value == "ACTIVE" for s in self.db.list_stations()))

    def test_restore_keys_of_all_stations(self) -> None:
        self.db.issue_station_key("WS_002")
        status, body = self.call("DELETE", "/api/v1/stations/all/key", token=ADMIN_TOKEN)
        self.assertEqual(status, 200, body)
        self.assertEqual({r["station_id"]: r["revoked_key_version"] for r in body["results"]},
                         {"WS_001": 1, "WS_002": 1})
        self.assertTrue(self.conn1.closed)
        self.assertEqual({self.db.station_key_info(ws)["state"] for ws in ("WS_001", "WS_002")}, {"REVOKED"})
        status, body = self.call("DELETE", "/api/v1/stations/all/key", token=ADMIN_TOKEN)
        self.assertEqual(status, 409, body)


class ApiCentralConfigTests(DatabaseTestCase):
    def test_read_token_from_env(self) -> None:
        env = {"CENTRAL_ADMIN_TOKEN": "a", "API_READ_TOKEN": "r", "KAFKA_HOST": "k", "WM_REQUIRE_TLS": "false"}
        with mock.patch.dict(os.environ, env):
            self.assertEqual(parse_args(["--admin-port", "8080"]).api_read_token, "r")

    def test_read_token_must_differ_from_admin_token(self) -> None:
        env = {"CENTRAL_ADMIN_TOKEN": "same", "API_READ_TOKEN": "same", "KAFKA_HOST": "k", "WM_REQUIRE_TLS": "false"}
        with mock.patch.dict(os.environ, env), mock.patch("sys.stderr"):
            with self.assertRaises(SystemExit):
                parse_args(["--admin-port", "8080"])
