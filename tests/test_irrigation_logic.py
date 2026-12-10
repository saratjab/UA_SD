from __future__ import annotations

import io
import json
import os
import time
import unittest
from contextlib import redirect_stdout
from unittest import mock

from common.kafka_contract import LOCAL_OPERATOR_ID, encode, envelope
from common.message_crypto import MessageCipher, SingleStationKeyring, seal
from WM_FO.kafka_client import FieldOperator
from WM_WS.WM_WS_E import controls as controls_module
from WM_WS.WM_WS_E.config import EngineConfig
from WM_WS.WM_WS_E.controls import ControlRefused, StationControls
from WM_WS.WM_WS_E.engine import WateringStationEngine
from WM_WS.WM_WS_E.flow_meter import FlowMeter
from WM_WS.WM_WS_E.irrigation import IrrigationController
from WM_WS.WM_WS_E.kafka_service import EngineKafkaService
from WM_WS.WM_WS_E.valve import SolenoidValve
from WM_WS.WM_WS_M.config import MonitorConfig
from WM_WS.WM_WS_M.monitor import WateringStationMonitor

from .test_engine_kafka_service import FakePublisher
from .test_monitor import FakeCentralClient

OPERATOR_EVENTS = "wm.operator.events"


class _Publisher:
    def __init__(self) -> None:
        self.records = []
        self.cipher = None

    def publish(self, topic, message, *, key=None) -> None:
        self.records.append((topic, message))


def _engine() -> WateringStationEngine:
    controller = IrrigationController("WS_001", SolenoidValve(), FlowMeter(60), .01)
    engine = WateringStationEngine(EngineConfig("WS_001", "localhost", 9092, "localhost", 1, 6, 1, .1, .01), controller)
    engine._monitor_ready.set()
    return engine


def _start(service: EngineKafkaService, request_id: str, operator_id: str = LOCAL_OPERATOR_ID, **payload) -> None:
    service.handle_command(envelope("START_IRRIGATION", payload, ws_id="WS_001",
                                    operator_id=operator_id, request_id=request_id))


class StationMenuRequestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = _engine()
        self.service = EngineKafkaService(self.engine, FakePublisher())
        self.addCleanup(self.service.close)
        self.addCleanup(self.engine.irrigation.emergency_stop)
        self.operator = FieldOperator(LOCAL_OPERATOR_ID, _Publisher(), station_id="WS_001")
        self.controls = StationControls(self.engine, self.operator, self.service)

    def start_manual(self) -> str:
        with redirect_stdout(io.StringIO()):
            return self.controls.start_manual()

    def test_request_clears_when_engine_finishes_even_without_centrals_reply(self) -> None:
        request_id = self.start_manual()
        self.assertEqual(self.controls.status()["local_menu"]["pending_request"], request_id)
        with self.assertRaises(ControlRefused):
            self.controls.start_manual()
        _start(self.service, request_id)
        self.assertIsNone(self.controls.status()["local_menu"]["pending_request"])
        self.assertEqual(self.controls.status()["irrigation"]["request_id"], request_id)
        self.engine.stop_irrigation()
        self.assertTrue(self.engine.irrigation.wait_until_finished(2))
        self.assertIsNone(self.controls.local_request)
        self.assertNotEqual(self.start_manual(), request_id)

    def test_request_clears_when_central_denies_it(self) -> None:
        request_id = self.start_manual()
        with redirect_stdout(io.StringIO()):
            self.operator.handle_bytes(encode(envelope("ACTIVATION_DENIED", {"reason": "WS_BUSY"}, ws_id="WS_001",
                                                       operator_id=LOCAL_OPERATOR_ID, request_id=request_id)))
        self.assertIsNone(self.controls.local_request)

    def test_request_clears_after_timeout_without_start(self) -> None:
        request_id = self.start_manual()
        with mock.patch.object(controls_module, "LOCAL_REQUEST_TIMEOUT_SECONDS", 0.0):
            time.sleep(0.01)
            self.assertIsNone(self.controls.local_request)
        self.assertEqual(self.operator.tracked_request(request_id)["status"], "NO_RESULT")

    def test_stop_targets_running_irrigation_not_a_stale_local_request(self) -> None:
        self.start_manual()
        _start(self.service, "fo-request", operator_id="OP_001", duration_seconds=30)
        self.assertEqual(self.controls.stop(), "Irrigation stop requested.")
        self.assertTrue(self.engine.irrigation.wait_until_finished(2))
        self.assertEqual(self.service.last_completed["request_id"], "fo-request")
        self.assertEqual(self.service.last_completed["end_reason"], "MANUAL_STOP")

    def test_stop_before_start_is_queued_and_applied_on_start(self) -> None:
        request_id = self.start_manual()
        self.assertIn("Stop queued", self.controls.stop())
        _start(self.service, request_id)
        self.assertTrue(self.engine.irrigation.wait_until_finished(2))
        self.assertEqual(self.service.last_completed["request_id"], request_id)
        self.assertIsNone(self.controls.local_request)

    def test_stop_with_nothing_running_is_refused(self) -> None:
        with self.assertRaises(ControlRefused):
            self.controls.stop()


class StationMenuSealedReplyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.keyring = SingleStationKeyring(lambda: "WS_001")
        publisher = _Publisher()
        publisher.cipher = MessageCipher(self.keyring)
        self.operator = FieldOperator(LOCAL_OPERATOR_ID, publisher, station_id="WS_001")
        with redirect_stdout(io.StringIO()):
            self.request_id = self.operator.request_irrigation("WS_001")

    def completed(self, key: bytes, version: int) -> bytes:
        message = envelope("IRRIGATION_COMPLETED", {"end_reason": "CENTRAL_STOP", "duration_seconds": 5.0,
                                                    "accumulated_volume_liters": 0.5},
                           ws_id="WS_001", operator_id=LOCAL_OPERATOR_ID, request_id=self.request_id)
        return json.dumps(seal(OPERATOR_EVENTS, message, key, version)).encode()

    def test_reply_with_key_not_received_yet_is_retried_not_dropped(self) -> None:
        key = os.urandom(32)
        raw = self.completed(key, 2)
        self.assertFalse(self.operator.handle_bytes(raw))  
        self.keyring.set(1, os.urandom(32))
        self.assertFalse(self.operator.handle_bytes(raw))  
        self.keyring.set(2, key)
        with redirect_stdout(io.StringIO()):
            self.assertTrue(self.operator.handle_bytes(raw))
        self.assertTrue(self.operator.wait_for_result(self.request_id, 0))

    def test_display_error_does_not_block_the_result(self) -> None:
        key = os.urandom(32)
        self.keyring.set(1, key)
        with mock.patch("WM_FO.kafka_client.show_event", side_effect=KeyError("boom")), \
                self.assertLogs("WM_FO.kafka_client", "ERROR"):
            self.assertTrue(self.operator.handle_bytes(self.completed(key, 1)))
        self.assertTrue(self.operator.wait_for_result(self.request_id, 0))


class MonitorFaultWithoutCentralTests(unittest.TestCase):
    def test_engine_fault_without_central_session_does_not_crash_and_is_reported_later(self) -> None:
        central = FakeCentralClient()

        def report_fault(fault, details, timestamp):
            if not central.connected:
                raise RuntimeError("Central client is not connected")
            central.faults.append((fault, details, timestamp))
            return True
        central.report_fault = report_fault
        config = MonitorConfig("WS_001", "central", 5000, "127.0.0.1", 0, 1.0, .1, .2, location="North")
        monitor = WateringStationMonitor(config, central, engine_server=None)
        with self.assertLogs("WM_WS.WM_WS_M.monitor", "ERROR"):
            self.assertFalse(monitor.activate_fault("connection_lost", "TCP connection to WM_WS_E was closed"))
        self.assertEqual(central.faults, [])
        self.assertTrue(monitor._ensure_central_registration())
        self.assertEqual([fault for fault, *_ in central.faults], ["connection_lost"])
        self.assertTrue(monitor._fault_active)


if __name__ == "__main__":
    unittest.main()
