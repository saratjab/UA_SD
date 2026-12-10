from __future__ import annotations

import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

from WM_Central.database import Database
from WM_Central.models import StationStatus
from WM_Central.socket_server import CentralSocketServer
from WM_Central.state_manager import StateManager
from WM_WS.WM_WS_E.config import EngineConfig
from WM_WS.WM_WS_E.engine import WateringStationEngine
from WM_WS.WM_WS_E.flow_meter import FlowMeter
from WM_WS.WM_WS_E.irrigation import IrrigationController
from WM_WS.WM_WS_E.valve import SolenoidValve
from WM_WS.WM_WS_M.central_client import CentralClient
from tests.pki import client_context, openssl_available, server_context
from WM_WS.WM_WS_M.config import MonitorConfig, parse_args as parse_monitor_args
from WM_WS.WM_WS_M.monitor import WateringStationMonitor
from WM_WS.WM_WS_M.ws_e_server import EngineServer


def wait_until(predicate: object, timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


@unittest.skipUnless(openssl_available(), "openssl is needed to build the test PKI")
class WMWSIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.db = Database(str(Path(self.tempdir.name) / "central.db"))
        self.db.initialize()
        self.state = StateManager(self.db)
        self.server_tls = server_context()
        self.credential = self.db.registry_register("WS_INT", "Integration Garden", iterations=1000).token.token
        self.central = CentralSocketServer("127.0.0.1", 0, self.state, ssl_context=self.server_tls)
        self.central.start()

        self.engine_server = EngineServer("127.0.0.1", 0, "WS_INT", hello_timeout=0.2)
        self.engine_server.start()
        engine_port = self.engine_server.server_sock.getsockname()[1]
        config = MonitorConfig(
            ws_id="WS_INT",
            location="Integration Garden",
            central_host="127.0.0.1",
            central_port=self.central.port,
            engine_host="127.0.0.1",
            engine_port=engine_port,
            engine_hello_timeout=0.2,
            health_interval=0.02,
            health_timeout=0.2,
        )
        self.monitor = WateringStationMonitor(
            config,
            CentralClient(config.central_host, config.central_port, config.ws_id, config.location,
                          ssl_context=client_context(), credential_provider=lambda: self.credential),
            self.engine_server,
        )
        self.monitor_thread = threading.Thread(target=self.monitor.run, daemon=True)
        self.monitor_thread.start()

        self.valve = SolenoidValve()
        controller = IrrigationController("", self.valve, FlowMeter(60.0), telemetry_interval=0.02)
        self.engine = WateringStationEngine(
            EngineConfig(
                ws_id=None,
                kafka_host="unused",
                kafka_port=9092,
                monitor_host="127.0.0.1",
                monitor_port=engine_port,
                flow_rate_lpm=60.0,
                default_irrigation_duration=1.0,
                socket_timeout=0.1,
                telemetry_interval=0.02,
            ),
            irrigation_controller=controller,
        )
        self.engine_thread = threading.Thread(target=self.engine.run, daemon=True)
        self.engine_thread.start()

    def tearDown(self) -> None:
        self.engine.close()
        self.engine_thread.join(timeout=2)
        self.engine_server.close()
        self.monitor_thread.join(timeout=2)
        self.central.stop()
        self.db.close()
        self.tempdir.cleanup()

    def test_engine_receives_the_station_key_through_the_monitor(self) -> None:
        self.assertTrue(wait_until(lambda: self.engine.keyring.version == 1, 5))
        central_key = self.db.current_station_key("WS_INT")
        self.assertEqual(self.engine.keyring.current("WS_INT"), central_key)
        self.state.restore_keys("WS_INT")
        self.assertTrue(wait_until(lambda: self.engine.keyring.version is None, 5))
        self.monitor.authenticate_now()
        self.assertTrue(wait_until(lambda: self.engine.keyring.version == 2, 5))

    def test_fault_lifecycle_and_engine_reconnection(self) -> None:
        self.assertTrue(wait_until(lambda: self.state.status_of("WS_INT") is StationStatus.AVAILABLE))
        view = self.state.snapshot()[0]
        self.assertEqual(view.location, "Integration Garden")
        self.assertTrue(wait_until(lambda: self.engine.config.ws_id == "WS_INT"))

        self.assertTrue(self.engine.request_irrigation("operator-1", duration_seconds=1.0))
        self.assertTrue(wait_until(lambda: self.valve.is_open))
        self.assertTrue(wait_until(lambda: bool(self.engine.irrigation.telemetry)))

        self.engine.simulate_failure()
        self.assertFalse(self.valve.is_open)
        self.assertTrue(self.engine.irrigation.wait_until_finished(timeout=2))
        self.assertEqual(self.engine.irrigation.last_result.stopped_by, "manual")
        self.assertTrue(wait_until(lambda: self.state.status_of("WS_INT") is StationStatus.LEAK))
        self.assertTrue(self.monitor_thread.is_alive())

        old_socket = self.engine.monitor_socket
        self.engine._disconnect_monitor()
        self.assertTrue(wait_until(lambda: self.engine.monitor_socket is not None and self.engine.monitor_socket is not old_socket))
        self.assertTrue(self.monitor_thread.is_alive())

        self.engine.clear_failure()
        self.assertTrue(wait_until(lambda: self.state.status_of("WS_INT") is StationStatus.AVAILABLE))

    def test_monitor_reregisters_after_central_restart(self) -> None:
        self.assertTrue(wait_until(lambda: self.state.status_of("WS_INT") is StationStatus.AVAILABLE))
        central_port = self.central.port

        self.central.stop()
        self.assertTrue(wait_until(lambda: self.state.status_of("WS_INT") is StationStatus.DISCONNECTED))

        self.central = CentralSocketServer("127.0.0.1", central_port, self.state, ssl_context=self.server_tls)
        self.central.start()

        self.assertTrue(wait_until(lambda: self.state.status_of("WS_INT") is StationStatus.AVAILABLE))

    def test_monitor_assignment_arguments_have_internal_defaults(self) -> None:
        config = parse_monitor_args(
            [
                "--ws-id", "WS_DEFAULTS", "--location", "Garden", "--central-host", "127.0.0.1",
                "--central-port", "5000", "--engine-host", "127.0.0.1", "--engine-port", "6000",
            ]
        )
        self.assertEqual((config.engine_hello_timeout, config.health_interval, config.health_timeout), (5.0, 1.0, 2.0))
