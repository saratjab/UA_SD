from __future__ import annotations

import time
import unittest
from unittest import mock

from WM_WS.WM_WS_E.controls import ControlRefused, StationControls
from WM_WS.WM_WS_M import monitor as monitor_module
from tests import test_component_consoles as _consoles
from tests import test_monitor as _mon


class MonitorWithoutEngineTests(unittest.TestCase):
    setUp = _mon.MonitorTests.setUp

    def test_station_is_reported_faulty_when_no_engine_connects(self) -> None:
        self.monitor._central_up = True
        self.assertFalse(self.monitor.check_engine_absent(now=100.0)) 
        self.assertFalse(self.monitor.check_engine_absent(now=105.0))
        self.assertTrue(self.monitor.check_engine_absent(now=100.0 + monitor_module.ENGINE_GRACE_SECONDS + 1))
        self.assertEqual(self.central.faults[0][0], "engine_not_connected")
        self.assertFalse(self.monitor.check_engine_absent(now=500.0)) 
        self.assertEqual(len(self.central.faults), 1)

    def test_nothing_is_reported_while_central_is_down(self) -> None:
        self.monitor._central_up = False
        self.assertFalse(self.monitor.check_engine_absent(now=1000.0))
        self.assertEqual(self.central.faults, [])

    def test_health_checks_do_not_wait_for_a_central_reconnect(self) -> None:
        self.monitor._background_reconnect = True
        self.monitor._central_up = False
        slow = mock.Mock(side_effect=lambda *a, **k: time.sleep(1.0) or False)
        with mock.patch.object(self.monitor, "_ensure_central_registration", slow):
            started = time.monotonic()
            self.assertFalse(self.monitor._central_for_health_check())
            self.assertFalse(self.monitor._central_for_health_check())   
            self.assertLess(time.monotonic() - started, 0.2)
            time.sleep(1.2)
        self.assertEqual(slow.call_count, 1)


class EngineManualStartTests(unittest.TestCase):
    engine = _consoles.EngineControlsTests.engine

    def controls(self, engine):
        controls = StationControls(engine)
        controls._resolve_local = lambda: None
        controls.local_operator = mock.Mock()
        controls.kafka_service = mock.Mock(active_request=lambda: None)
        return controls

    def test_manual_start_is_refused_while_central_is_unreachable(self) -> None:
        engine = self.engine()
        engine._apply_central_link(False)
        with self.assertRaisesRegex(ControlRefused, "Unable to connect to WM_Central"):
            self.controls(engine).start_manual()

    def test_manual_start_is_refused_while_the_monitor_is_down(self) -> None:
        engine = self.engine()
        engine._monitor_ready.clear()
        with self.assertRaisesRegex(ControlRefused, "Monitor"):
            self.controls(engine).start_manual()


if __name__ == "__main__":
    unittest.main()


class CentralOutboxLoopTests(unittest.TestCase):
    def test_an_outbox_error_does_not_stop_the_heartbeat(self) -> None:
        import threading
        from WM_Central import WM_Central as central_main

        service = mock.MagicMock()
        service.HEARTBEAT_INTERVAL_SECONDS = 2.0
        service.flush_outbox.side_effect = RuntimeError("database is locked")
        stop = threading.Event()
        waits = {"n": 0}

        def fake_wait(_timeout: float) -> bool:
            waits["n"] += 1
            return waits["n"] > 6

        stop.wait = fake_wait
        with self.assertLogs("wm_central", level="ERROR"):
            central_main._outbox_loop(service, stop)
        self.assertGreaterEqual(service.publish_heartbeat.call_count, 3, "heartbeats continue after outbox errors")
        self.assertGreaterEqual(service.flush_outbox.call_count, 5)
