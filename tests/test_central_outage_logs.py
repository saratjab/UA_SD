from __future__ import annotations

import socket
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone

from common import protocol
from common.event_panel import reset_feed
from common.kafka_contract import envelope
from WM_FO.kafka_client import CentralUnavailable, FieldOperator
from WM_WS.WM_WS_E.engine import WateringStationEngine
from WM_WS.WM_WS_M.central_client import CentralClient
from WM_WS.WM_WS_M.config import MonitorConfig
from WM_WS.WM_WS_M.monitor import WateringStationMonitor

from .test_monitor import FakeCentralClient
from .test_ws_e_engine import engine_config


def events(feed) -> list[str]:
    return [item["event"] for item in feed.since(0)[0]]


class HeartbeatClientTests(unittest.TestCase):
    def test_heartbeat_round_trip_and_missing_ack(self) -> None:
        client_sock, central_sock = socket.socketpair()
        self.addCleanup(central_sock.close)
        client = CentralClient("unused", 0, "WS_001", heartbeat_timeout=0.2)
        client.sock = client_sock
        self.addCleanup(client.close)

        def answer() -> None:
            request = protocol.receive_message(central_sock)
            protocol.send_message(central_sock, protocol.heartbeat_ack_message("WS_001", request["sequence"]))

        thread = threading.Thread(target=answer)
        thread.start()
        self.assertTrue(client.heartbeat())
        thread.join(timeout=2)

        with self.assertRaisesRegex(protocol.ConnectionClosedError, "no HEARTBEAT_ACK"):
            client.heartbeat()


    def test_older_central_without_heartbeat_keeps_the_session(self) -> None:
        client_sock, central_sock = socket.socketpair()
        self.addCleanup(central_sock.close)
        client = CentralClient("unused", 0, "WS_001", heartbeat_timeout=0.5)
        client.sock = client_sock
        self.addCleanup(client.close)

        def old_central() -> None:
            protocol.receive_message(central_sock)
            protocol.send_message(central_sock, protocol.nack_message("unknown_type"))

        thread = threading.Thread(target=old_central)
        thread.start()
        self.assertTrue(client.heartbeat())
        thread.join(timeout=2)
        self.assertFalse(client.heartbeat_supported)
        self.assertTrue(client.heartbeat())
        central_sock.setblocking(False)
        with self.assertRaises(BlockingIOError):
            central_sock.recv(1)


class MonitorOutageLogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.feed = reset_feed()
        self.central = FakeCentralClient()
        self.monitor = WateringStationMonitor(
            MonitorConfig(ws_id="WS_001", central_host="127.0.0.1", central_port=5000,
                          engine_host="127.0.0.1", engine_port=6000, engine_hello_timeout=0.05,
                          health_interval=0.01, health_timeout=0.05),
            central_client=self.central, engine_server=object())
        self.assertTrue(self.monitor._ensure_central_registration())

    def test_central_crash_and_return_leave_a_trace(self) -> None:
        self.central.dropped = True
        self.central.unreachable = True
        self.assertFalse(self.monitor._ensure_central_registration())
        status = self.monitor.status()
        self.assertFalse(status["central"]["connected"])
        self.assertIsNotNone(status["central"]["down_since"])
        lost = [e for e in self.feed.since(0)[0] if e["event"] == "CENTRAL_CONNECTION_LOST"]
        self.assertEqual(len(lost), 1)
        self.assertIn("Unable to connect to WM_Central", lost[0]["detail"])

        self.assertFalse(self.monitor._ensure_central_registration())
        self.assertEqual(events(self.feed).count("CENTRAL_CONNECTION_LOST"), 1)

        self.central.dropped = False
        self.central.unreachable = False
        self.assertTrue(self.monitor._ensure_central_registration())
        self.assertIn("CENTRAL_RECONNECTED", events(self.feed))
        status = self.monitor.status()
        self.assertIsNone(status["central"]["down_since"])
        self.assertEqual(len(status["central"]["outages"]), 1)
        self.assertEqual(status["central"]["session"], 2)

    def test_fast_restart_is_logged_even_without_a_failed_reconnect(self) -> None:
        self.central.dropped = True
        original_connect = self.central.connect

        def connect():
            self.central.dropped = False
            original_connect()
        self.central.connect = connect
        self.assertTrue(self.monitor._ensure_central_registration())
        self.assertEqual(events(self.feed)[-2:], ["CENTRAL_CONNECTION_LOST", "CENTRAL_RECONNECTED"])
        self.assertEqual(len(self.monitor.status()["central"]["outages"]), 1)

    def test_health_check_carries_the_central_session(self) -> None:
        monitor_sock, engine_sock = socket.socketpair()
        self.addCleanup(monitor_sock.close)
        self.addCleanup(engine_sock.close)
        seen = {}

        def answer() -> None:
            request = protocol.receive_message(engine_sock)
            seen.update(request)
            protocol.send_message(engine_sock, {"type": "HEALTH_OK", "ws_id": "WS_001",
                                                "sequence": request["sequence"], "status": "OK"})
        thread = threading.Thread(target=answer)
        thread.start()
        self.assertTrue(self.monitor.perform_health_check(monitor_sock, 1))
        thread.join(timeout=2)
        self.assertEqual(seen["central_session"], 1)


class EngineOutageLogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.feed = reset_feed()
        self.engine = WateringStationEngine(engine_config())

    def test_outage_reported_by_monitor_is_logged_and_kept(self) -> None:
        self.engine._apply_central_link(True, session=1)
        self.engine._apply_central_link(False, session=1, down_since="2026-11-28T10:00:00Z")
        self.assertFalse(self.engine.central_reachable)
        self.engine._apply_central_link(True, session=2)
        self.assertEqual(events(self.feed), ["CENTRAL_UNREACHABLE", "CENTRAL_REACHABLE"])
        self.assertIn("Unable to connect to WM_Central", self.feed.since(0)[0][0]["detail"])
        outages = self.engine.outages_snapshot()
        self.assertEqual(outages[0]["started_at"], "2026-11-28T10:00:00Z")

    def test_restart_seen_only_as_a_new_session_is_logged(self) -> None:
        self.engine._apply_central_link(True, session=1)
        self.engine._apply_central_link(True, session=2)
        self.assertEqual(events(self.feed), ["CENTRAL_SESSION_RESTORED"])
        self.assertEqual(len(self.engine.outages_snapshot()), 1)

    def test_irrigation_refused_while_central_is_unreachable(self) -> None:
        self.engine._monitor_ready.set()
        self.engine._apply_central_link(False, session=1)
        self.assertFalse(self.engine.request_irrigation("OP_001", 5))


class FieldOperatorCentralLivenessTests(unittest.TestCase):
    class Publisher:
        def __init__(self) -> None:
            self.records = []

        def publish(self, topic, message, **kwargs):
            self.records.append((topic, message, kwargs))

    def setUp(self) -> None:
        self.feed = reset_feed()
        self.publisher = self.Publisher()
        self.operator = FieldOperator("OP_001", self.publisher)

    def beat(self, started_at: str = "run-1", age: float = 0.0) -> None:
        message = envelope("CENTRAL_HEARTBEAT", {"central_started_at": started_at}, operator_id="CENTRAL")
        if age:
            sent = datetime.now(timezone.utc) - timedelta(seconds=age)
            message["timestamp"] = sent.replace(microsecond=0).isoformat().replace("+00:00", "Z")
        self.assertTrue(self.operator.handle_bytes(__import__("json").dumps(message).encode()))

    def status_requests(self) -> list[dict]:
        return [m for topic, m, _ in self.publisher.records if m["event_type"] == "IRRIGATION_STATUS_REQUEST"]

    def test_backlog_of_old_heartbeats_is_explained_then_a_live_one_makes_central_reachable(self) -> None:
        now = time.monotonic()
        self.assertFalse(self.operator.check_central_liveness(now + 10))  
        with self.assertLogs("WM_FO.kafka_client", level="INFO") as logs:
            for age in (3600, 3598, 3596):
                self.beat(age=age)
            self.assertFalse(self.operator.central_link["ok"], "old heartbeats do not prove Central is up")
            self.beat()
        catching_up = [line for line in logs.output if "Catching up" in line]
        self.assertEqual(len(catching_up), 1)
        self.assertTrue(self.operator.central_link["ok"])

    def test_fo_worker_commits_asynchronously_to_catch_up_fast(self) -> None:
        consumer = __import__("unittest.mock", fromlist=["MagicMock"]).MagicMock()
        worker = self.operator.worker("unused", consumer)
        self.assertTrue(worker._commit_asynchronously)

    def test_central_crash_during_irrigation_then_result_after_restart(self) -> None:
        self.beat()
        request_id = self.operator.request_irrigation("WS_001", 30)
        now = time.monotonic()
        self.assertTrue(self.operator.check_central_liveness(now + 1))
        self.assertFalse(self.operator.check_central_liveness(now + 10))
        self.assertIn("CENTRAL_UNREACHABLE", events(self.feed))
        self.assertFalse(self.operator.central_link["ok"])
        self.assertIsNotNone(self.operator.central_link["down_since"])

        with self.assertRaisesRegex(CentralUnavailable, "Unable to connect to WM_Central"):
            self.operator.request_irrigation("WS_002", 10)

        self.beat("run-2")
        self.assertIn("CENTRAL_REACHABLE", events(self.feed))
        self.assertTrue(self.operator.central_link["ok"])
        self.assertEqual(len(self.operator.central_link["outages"]), 1)
        asked = self.status_requests()
        self.assertEqual([m["payload"]["target_request_id"] for m in asked], [request_id])

        self.operator.mark_no_result(request_id)
        reply = envelope("IRRIGATION_COMPLETED", {"end_reason": "TIME_LIMIT", "duration_seconds": 30.0,
                                                  "accumulated_volume_liters": 6.0, "resync": True},
                         ws_id="WS_001", operator_id="OP_001", request_id=request_id)
        self.operator.handle_bytes(__import__("json").dumps(reply).encode())
        tracked = self.operator.tracked_request(request_id)
        self.assertEqual(tracked["status"], "COMPLETED")
        self.assertEqual(tracked["volume_liters"], 6.0)
        self.assertTrue(tracked["recovered"])

    def test_stale_heartbeats_from_the_backlog_do_not_count(self) -> None:
        self.beat(age=60)
        self.assertFalse(self.operator.check_central_liveness(time.monotonic() + 10))

    def test_restart_shorter_than_the_timeout_still_triggers_resync(self) -> None:
        self.beat("run-1")
        self.operator.request_irrigation("WS_001", 30)
        self.beat("run-2")
        self.assertIn("CENTRAL_RESTARTED", events(self.feed))
        self.assertEqual(len(self.status_requests()), 1)

    def test_resync_answer_for_still_watering_request_is_tracked(self) -> None:
        self.beat()
        request_id = self.operator.request_irrigation("WS_001", 30)
        self.operator.mark_no_result(request_id)
        reply = envelope("ACTIVATION_STATUS", {"status": "WATERING", "reason": None, "resync": True,
                                               "duration_seconds": 12.0, "accumulated_volume_liters": 2.4},
                         ws_id="WS_001", operator_id="OP_001", request_id=request_id)
        self.operator.handle_bytes(__import__("json").dumps(reply).encode())
        tracked = self.operator.tracked_request(request_id)
        self.assertEqual((tracked["status"], tracked["volume_liters"]), ("WATERING", 2.4))


if __name__ == "__main__":
    unittest.main()
