"""Central side of the Release 1 resilience fixes.

- the Monitor's life message (WS_HEARTBEAT) is answered, and its absence marks
  the WS Disconnected;
- a restarted Central tells every FO it is alive (CENTRAL_HEARTBEAT) and
  answers IRRIGATION_STATUS_REQUEST so the FO learns what happened to the
  irrigation it started while Central was down.
"""
from __future__ import annotations

import socket
import unittest
from datetime import datetime, timedelta, timezone

from common import protocol
from common.event_panel import reset_feed
from common.kafka_contract import envelope
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.models import IrrigationStatus, StationStatus
from WM_Central.socket_server import CentralSocketServer
from WM_Central.state_manager import StateManager

from .helpers import DatabaseTestCase, wait_until
from .test_kafka_service import FakePublisher


class MonitorHeartbeatTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.feed = reset_feed()
        self.state = StateManager(self.db)
        self.server = CentralSocketServer("127.0.0.1", 0, self.state, heartbeat_timeout=0.4)
        self.server.start()
        self.addCleanup(self.server.stop)

    def registered(self) -> socket.socket:
        sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=3.0)
        self.addCleanup(sock.close)
        protocol.send_message(sock, protocol.register_ws_message("WS_001", "North Garden"))
        self.assertEqual(protocol.receive_message(sock)["type"], protocol.REGISTER_ACK)
        return sock

    def test_heartbeat_is_acknowledged_and_keeps_the_station_connected(self) -> None:
        sock = self.registered()
        for sequence in range(1, 4):
            protocol.send_message(sock, protocol.heartbeat_message("WS_001", sequence))
            self.assertEqual(protocol.receive_message(sock),
                             {"type": protocol.HEARTBEAT_ACK, "ws_id": "WS_001", "sequence": sequence})
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.AVAILABLE)

    def test_missing_life_messages_mark_the_station_disconnected(self) -> None:
        sock = self.registered()
        protocol.send_message(sock, protocol.heartbeat_message("WS_001", 1))
        self.assertEqual(protocol.receive_message(sock)["type"], protocol.HEARTBEAT_ACK)
        self.assertTrue(wait_until(lambda: self.state.status_of("WS_001") is StationStatus.DISCONNECTED))
        events = [item["event"] for item in self.feed.since(0)[0]]
        self.assertIn("MONITOR_SILENT", events)
        self.assertIn("MONITOR_DISCONNECTED", events)

    def test_older_monitor_without_heartbeats_stays_connected(self) -> None:
        self.registered()
        import time
        time.sleep(1.0)  # well past the 0.4 s heartbeat timeout
        self.assertEqual(self.state.status_of("WS_001"), StationStatus.AVAILABLE)

    def test_heartbeat_before_registration_is_refused(self) -> None:
        sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=3.0)
        self.addCleanup(sock.close)
        protocol.send_message(sock, protocol.heartbeat_message("WS_001", 1))
        self.assertEqual(protocol.receive_message(sock)["type"], protocol.NACK)


class CentralRecoveryTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.feed = reset_feed()
        self.state = StateManager(self.db)
        self.state.register("WS_001", "North", object())
        self.publisher = FakePublisher()
        self.service = CentralKafkaService(self.db, self.state, self.publisher)

    def activation(self, request_id: str = "req-1", timestamp: str | None = None) -> dict:
        message = envelope("ACTIVATION_REQUEST", {"duration_seconds": 10}, ws_id="WS_001",
                           operator_id="OP_001", request_id=request_id)
        if timestamp is not None:
            message["timestamp"] = timestamp
        return message

    def status_request(self, target: str, query: str = "query-1", operator: str = "OP_001") -> dict:
        return envelope("IRRIGATION_STATUS_REQUEST", {"target_request_id": target}, ws_id="WS_001",
                        operator_id=operator, request_id=query)

    def operator_events(self) -> list[dict]:
        return [m for topic, m in self.publisher.records if topic == "wm.operator.events"]

    def test_heartbeat_names_this_central_run(self) -> None:
        self.assertTrue(self.service.publish_heartbeat())
        topic, message = self.publisher.records[-1]
        self.assertEqual((topic, message["event_type"], message["operator_id"]),
                         ("wm.operator.events", "CENTRAL_HEARTBEAT", "CENTRAL"))
        self.assertEqual(message["payload"]["central_started_at"], self.service.started_at)
        self.assertEqual(self.publisher.keys[-1], ("wm.operator.events", "CENTRAL"))

    def test_status_request_returns_the_final_summary_of_an_irrigation_that_ended_while_fo_waited(self) -> None:
        self.service.handle_activation(self.activation())
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="req-1"))
        self.service.handle_engine_event(envelope(
            "IRRIGATION_COMPLETED", {"end_reason": "TIME_LIMIT", "duration_seconds": 10.0,
                                     "accumulated_volume_liters": 2.0},
            ws_id="WS_001", request_id="req-1", operator_id="OP_001"))
        before = len(self.operator_events())
        self.service.handle_irrigation_status_request(self.status_request("req-1"))
        reply = self.operator_events()[before:]
        self.assertEqual(len(reply), 1)
        self.assertEqual(reply[0]["event_type"], "IRRIGATION_COMPLETED")
        self.assertEqual(reply[0]["request_id"], "req-1")
        self.assertEqual(reply[0]["payload"]["end_reason"], "TIME_LIMIT")
        self.assertEqual(reply[0]["payload"]["accumulated_volume_liters"], 2.0)
        self.assertTrue(reply[0]["payload"]["resync"])
        # A second question gets a second answer (not dropped as a duplicate).
        self.service.handle_irrigation_status_request(self.status_request("req-1", "query-2"))
        self.assertEqual(len(self.operator_events()), before + 2)

    def test_status_request_for_a_live_irrigation_reports_its_progress(self) -> None:
        self.service.handle_activation(self.activation())
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="req-1"))
        self.service.handle_engine_event(envelope(
            "IRRIGATION_TELEMETRY", {"sequence": 1, "flow_rate_lpm": 12.0, "accumulated_volume_liters": 0.6,
                                     "duration_seconds": 3.0}, ws_id="WS_001", request_id="req-1"))
        self.service.handle_irrigation_status_request(self.status_request("req-1"))
        reply = self.operator_events()[-1]
        self.assertEqual((reply["event_type"], reply["payload"]["status"]), ("ACTIVATION_STATUS", "WATERING"))
        self.assertEqual(reply["payload"]["accumulated_volume_liters"], 0.6)

    def test_status_request_for_an_unknown_or_foreign_request_says_unknown(self) -> None:
        self.service.handle_activation(self.activation())
        self.service.handle_irrigation_status_request(self.status_request("req-1", operator="OP_002"))
        self.service.handle_irrigation_status_request(self.status_request("missing", "query-2"))
        replies = self.operator_events()[-2:]
        self.assertEqual([r["payload"]["status"] for r in replies], ["UNKNOWN", "UNKNOWN"])
        self.assertEqual(replies[0]["operator_id"], "OP_002")

    def test_status_request_is_dispatched_from_the_activation_topic(self) -> None:
        from common.kafka_contract import encode
        self.service.handle_activation(self.activation())
        self.assertTrue(self.service.handle_activation_bytes(encode(self.status_request("req-1"))))
        self.assertEqual(self.operator_events()[-1]["payload"]["status"], "AUTHORIZED")

    def test_activation_queued_while_central_was_down_is_denied_not_started_late(self) -> None:
        old = (datetime.now(timezone.utc) - timedelta(minutes=5)).replace(microsecond=0)
        self.service.handle_activation(self.activation(timestamp=old.isoformat().replace("+00:00", "Z")))
        self.assertIsNone(self.db.get_irrigation("req-1"))
        commands = [m for topic, m in self.publisher.records if topic == "wm.ws.commands"]
        self.assertEqual(commands, [])
        denied = self.operator_events()[-1]
        self.assertEqual((denied["event_type"], denied["payload"]["reason"]), ("ACTIVATION_DENIED", "REQUEST_EXPIRED"))

    def test_final_summary_without_a_central_record_is_still_relayed_to_the_operator(self) -> None:
        self.service.handle_engine_event(envelope(
            "IRRIGATION_COMPLETED", {"end_reason": "TIME_LIMIT", "duration_seconds": 5.0,
                                     "accumulated_volume_liters": 1.0},
            ws_id="WS_001", request_id="lost-req", operator_id="OP_001"))
        relayed = self.operator_events()[-1]
        self.assertEqual((relayed["event_type"], relayed["request_id"], relayed["operator_id"]),
                         ("IRRIGATION_COMPLETED", "lost-req", "OP_001"))

    def test_workers_use_static_membership_for_fast_restart(self) -> None:
        captured = []

        class Consumer:
            def subscribe(self, _topics): pass

        import WM_Central.kafka_service as module
        original = module.KafkaWorker
        module.KafkaWorker = lambda *args, **kwargs: captured.append(kwargs) or object()
        try:
            self.service.activation_worker("bootstrap", Consumer())
            self.service.event_worker("bootstrap", Consumer())
        finally:
            module.KafkaWorker = original
        self.assertEqual([k["group_instance_id"] for k in captured],
                         ["wm-central-activation-instance", "wm-central-events-instance"])

    def test_authorized_record_still_reports_authorized(self) -> None:
        self.service.handle_activation(self.activation())
        self.assertEqual(self.db.get_irrigation("req-1").status, IrrigationStatus.AUTHORIZED)


if __name__ == "__main__":
    unittest.main()
