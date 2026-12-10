from __future__ import annotations

import socket
import threading
import time
import unittest
from unittest import mock

from common import protocol, security
from WM_WS.WM_WS_E.config import EngineConfig, parse_args
from WM_WS.WM_WS_E.engine import WateringStationEngine
from WM_WS.WM_WS_E.flow_meter import FlowMeter
from WM_WS.WM_WS_E.irrigation import IrrigationController, IrrigationRequest, IrrigationState
from WM_WS.WM_WS_E.valve import SolenoidValve


def engine_config() -> EngineConfig:
    return EngineConfig(
        ws_id="WS_001",
        kafka_host="127.0.0.1",
        kafka_port=9092,
        monitor_host="127.0.0.1",
        monitor_port=6000,
        flow_rate_lpm=12.0,
        default_irrigation_duration=2.0,
        socket_timeout=0.05,
        telemetry_interval=1.0,
    )


class EngineTests(unittest.TestCase):
    def test_reconnect_backoff_is_configurable_from_cli(self) -> None:
        config = parse_args([
            "--kafka-host", "127.0.0.1", "--kafka-port", "9092",
            "--monitor-host", "127.0.0.1", "--monitor-port", "6000",
            "--reconnect-initial-delay", "0.2", "--reconnect-max-delay", "2.5",
        ])
        self.assertEqual((config.reconnect_initial_delay, config.reconnect_max_delay), (0.2, 2.5))

    def test_engine_starts_with_valid_configuration(self) -> None:
        engine = WateringStationEngine(engine_config())
        self.assertEqual(engine.config.ws_id, "WS_001")
        self.assertEqual(engine.state, IrrigationState.IDLE)

    def test_engine_connects_to_monitor(self) -> None:
        client, server = socket.socketpair()
        with mock.patch("socket.create_connection", return_value=client) as create_connection:
            engine = WateringStationEngine(engine_config())
            engine.connect_to_monitor()
            self.assertIs(engine.monitor_socket, client)
            create_connection.assert_called_once_with(("127.0.0.1", 6000), timeout=0.05)
        engine.close()
        server.close()

    def test_hello_ws_e_is_accepted_by_monitor(self) -> None:
        engine_sock, monitor_sock = socket.socketpair()
        engine = WateringStationEngine(engine_config())

        def monitor() -> None:
            self.assertEqual(
                protocol.receive_message(monitor_sock),
                {"type": "HELLO_WS_E", "ws_id": "WS_001", "component": "WM_WS_E"},
            )
            protocol.send_message(monitor_sock, {"type": "HELLO_ACK", "ws_id": "WS_001", "status": "OK"})

        thread = threading.Thread(target=monitor)
        thread.start()
        try:
            self.assertTrue(engine.send_hello(engine_sock))
            self.assertTrue(engine.monitor_available)
        finally:
            thread.join(timeout=2)
            engine_sock.close()
            monitor_sock.close()

    def test_engine_without_ws_id_adopts_assignment_from_hello_ack(self) -> None:
        engine_sock, monitor_sock = socket.socketpair()
        config = EngineConfig(**{**engine_config().__dict__, "ws_id": None})
        engine = WateringStationEngine(config)

        def monitor() -> None:
            self.assertEqual(protocol.receive_message(monitor_sock), {"type": "HELLO_WS_E", "component": "WM_WS_E"})
            protocol.send_message(monitor_sock, {"type": "HELLO_ACK", "ws_id": "WS_001", "status": "OK"})

        thread = threading.Thread(target=monitor)
        thread.start()
        try:
            self.assertTrue(engine.send_hello(engine_sock))
            self.assertEqual(engine.config.ws_id, "WS_001")
            self.assertEqual(engine.irrigation.ws_id, "WS_001")
        finally:
            thread.join(timeout=2)
            engine_sock.close()
            monitor_sock.close()

    def test_health_check_produces_health_ok(self) -> None:
        engine = WateringStationEngine(engine_config())
        response = engine.handle_monitor_message({"type": "HEALTH_CHECK", "ws_id": "WS_001", "sequence": 4})
        self.assertEqual(response, {"type": "HEALTH_OK", "ws_id": "WS_001", "sequence": 4, "status": "OK",
                                    "key_version": None})

    def test_health_check_hands_over_and_revokes_the_station_key(self) -> None:
        engine = WateringStationEngine(engine_config())
        key = security.b64e(bytes(range(32)))
        response = engine.handle_monitor_message(protocol.health_check_message(
            "WS_001", 1, station_key=(2, key)))
        self.assertEqual(response["key_version"], 2)
        self.assertEqual(engine.keyring.current("WS_001"), (2, bytes(range(32))))
        response = engine.handle_monitor_message(protocol.health_check_message("WS_001", 2, revoke_key=True))
        self.assertIsNone(response["key_version"])
        self.assertIsNone(engine.keyring.current("WS_001"))

    def test_sequence_numbers_are_handled_correctly(self) -> None:
        engine = WateringStationEngine(engine_config())
        response = engine.handle_monitor_message({"type": "HEALTH_CHECK", "ws_id": "WS_001", "sequence": 99})
        self.assertEqual(response["sequence"], 99)

    def test_lost_central_link_lets_watering_finish_and_blocks_new_starts(self) -> None:
        controller = IrrigationController("WS_001", SolenoidValve(), FlowMeter(60.0), telemetry_interval=0.01)
        engine = WateringStationEngine(engine_config(), controller)
        engine._monitor_ready.set()
        self.assertTrue(engine.request_irrigation("operator-1", 0.3))
        response = engine.handle_monitor_message(
            {"type": "HEALTH_CHECK", "ws_id": "WS_001", "sequence": 1, "central_connected": False})
        self.assertEqual(response["type"], "HEALTH_OK")
        self.assertIs(controller.state, IrrigationState.WATERING)
        self.assertTrue(controller.valve.is_open)
        self.assertFalse(engine.request_irrigation("operator-1", 1.0))
        self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertFalse(controller.valve.is_open)
        self.assertEqual(controller.last_result.stopped_by, "duration")
        self.assertFalse(engine.request_irrigation("operator-1", 1.0))

        engine.handle_monitor_message(
            {"type": "HEALTH_CHECK", "ws_id": "WS_001", "sequence": 2, "central_connected": True})
        self.assertTrue(engine.request_irrigation("operator-1", 0.01))
        self.assertTrue(controller.wait_until_finished(timeout=2))

    def test_ko_simulation_causes_health_ko(self) -> None:
        engine = WateringStationEngine(engine_config())
        engine.simulate_failure()
        response = engine.handle_monitor_message({"type": "HEALTH_CHECK", "ws_id": "WS_001", "sequence": 5})
        self.assertEqual(response["type"], "HEALTH_KO")
        self.assertEqual(response["reason"], "simulated_failure")

    def test_failure_closes_valve_and_stops_active_irrigation(self) -> None:
        valve = SolenoidValve()
        controller = IrrigationController("WS_001", valve, FlowMeter(12.0), telemetry_interval=0.05)
        engine = WateringStationEngine(engine_config(), irrigation_controller=controller)
        engine._monitor_ready.set()
        self.assertTrue(engine.request_irrigation("operator-1", duration_seconds=1.0))
        engine.simulate_failure()
        self.assertFalse(valve.is_open)
        self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertEqual(controller.last_result.stopped_by, "manual")
        self.assertFalse(engine.request_irrigation("operator-1", duration_seconds=1.0))

    def test_close_closes_valve_and_stops_active_irrigation(self) -> None:
        valve = SolenoidValve()
        controller = IrrigationController("WS_001", valve, FlowMeter(12.0), telemetry_interval=0.05)
        engine = WateringStationEngine(engine_config(), irrigation_controller=controller)
        engine._monitor_ready.set()
        self.assertTrue(engine.request_irrigation("operator-1", duration_seconds=1.0))

        engine.close()

        self.assertFalse(valve.is_open)
        self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertEqual(controller.last_result.stopped_by, "engine_error")

    def test_health_checks_work_while_irrigation_is_running(self) -> None:
        valve = SolenoidValve()
        controller = IrrigationController("WS_001", valve, FlowMeter(12.0), telemetry_interval=0.05)
        engine = WateringStationEngine(engine_config(), irrigation_controller=controller)
        engine._monitor_ready.set()
        self.assertTrue(engine.request_irrigation("operator-1", duration_seconds=0.2))
        try:
            response = engine.handle_monitor_message({"type": "HEALTH_CHECK", "ws_id": "WS_001", "sequence": 6})
            self.assertEqual(response["type"], "HEALTH_OK")
        finally:
            engine.stop_irrigation()
            controller.wait_until_finished(timeout=2)

    def test_monitor_disconnection_is_handled_safely(self) -> None:
        engine_sock, monitor_sock = socket.socketpair()
        valve = SolenoidValve()
        results = []
        controller = IrrigationController(
            "WS_001", valve, FlowMeter(12.0), telemetry_interval=0.05,
            result_callback=lambda result, reason: results.append((result, reason)),
        )
        engine = WateringStationEngine(engine_config(), irrigation_controller=controller)
        engine._monitor_ready.set()
        engine.monitor_socket = engine_sock
        self.assertTrue(engine.request_irrigation("operator-1", duration_seconds=30.0))
        self.assertTrue(valve.is_open)
        time.sleep(0.07)

        monitor_sock.close()
        engine.handle_monitor_messages()

        self.assertFalse(valve.is_open)
        self.assertTrue(controller.wait_until_finished(timeout=1))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0][1], "monitor_disconnected")
        self.assertGreater(results[0][0].duration_seconds, 0)
        self.assertGreater(results[0][0].accumulated_volume_liters, 0)
        self.assertFalse(engine.monitor_available)
        self.assertFalse(engine.request_irrigation("operator-1", duration_seconds=1.0))
        engine.close()

    def test_irrigation_is_rejected_before_monitor_session_is_ready(self) -> None:
        valve = SolenoidValve()
        engine = WateringStationEngine(
            engine_config(),
            IrrigationController("WS_001", valve, FlowMeter(12.0), telemetry_interval=0.01),
        )
        self.assertFalse(engine.request_irrigation("operator-1", duration_seconds=1.0))
        self.assertFalse(valve.is_open)

    def test_monitor_reconnect_retries_use_bounded_exponential_backoff(self) -> None:
        config = EngineConfig(**{
            **engine_config().__dict__,
            "reconnect_initial_delay": 0.25,
            "reconnect_max_delay": 1.0,
        })
        engine = WateringStationEngine(config)
        retry_delays: list[float] = []

        def wait_and_stop(delay: float) -> bool:
            retry_delays.append(delay)
            if len(retry_delays) == 4:
                engine._stop_event.set()
            return engine._stop_event.is_set()

        with mock.patch.object(engine, "connect_to_monitor", side_effect=OSError("Monitor unavailable")), \
             mock.patch.object(engine._stop_event, "wait", side_effect=wait_and_stop):
            self.assertEqual(engine.run(), 0)

        self.assertEqual(retry_delays, [0.25, 0.5, 1.0, 1.0])

    def test_reconnect_delay_resets_after_successful_monitor_handshake(self) -> None:
        config = EngineConfig(**{
            **engine_config().__dict__,
            "reconnect_initial_delay": 0.25,
            "reconnect_max_delay": 1.0,
        })
        engine = WateringStationEngine(config)
        attempts = 0
        retry_delays: list[float] = []

        def connect() -> None:
            nonlocal attempts
            attempts += 1
            if attempts in (1, 3):
                raise OSError("Monitor unavailable")
            engine.monitor_socket = None

        def handle_session() -> None:
            return None

        def wait_then_stop(delay: float) -> bool:
            retry_delays.append(delay)
            if len(retry_delays) == 2:
                engine._stop_event.set()
            return engine._stop_event.is_set()

        with mock.patch.object(engine, "connect_to_monitor", side_effect=connect), \
             mock.patch.object(engine, "send_hello", return_value=True), \
             mock.patch.object(engine, "handle_monitor_messages", side_effect=handle_session), \
             mock.patch.object(engine._stop_event, "wait", side_effect=wait_then_stop):
            self.assertEqual(engine.run(), 0)

        self.assertEqual(retry_delays, [0.25, 0.25])

    def test_invalid_monitor_message_is_rejected(self) -> None:
        engine = WateringStationEngine(engine_config())
        response = engine.handle_monitor_message({"type": "UNKNOWN", "ws_id": "WS_001"})
        self.assertEqual(response, {"type": "NACK", "reason": "unexpected_message"})

    def test_malformed_protocol_message_is_handled_safely(self) -> None:
        engine_sock, monitor_sock = socket.socketpair()
        engine = WateringStationEngine(engine_config())
        engine.monitor_socket = engine_sock
        monitor_sock.sendall(b"\x02bad-json\x03\x00")
        try:
            engine.handle_monitor_messages()
        finally:
            engine.close()
            monitor_sock.close()


class IrrigationTests(unittest.TestCase):
    def test_irrigation_starts_and_opens_valve(self) -> None:
        valve = SolenoidValve()
        controller = IrrigationController("WS_001", valve, FlowMeter(12.0), telemetry_interval=0.01)
        self.assertTrue(controller.start(IrrigationRequest("operator-1", 0.02)))
        self.assertTrue(valve.is_open)
        controller.wait_until_finished(timeout=2)

    def test_flow_meter_produces_configured_flow_rate(self) -> None:
        flow_meter = FlowMeter(12.0)
        self.assertEqual(flow_meter.reading().flow_rate_lpm, 12.0)

    def test_accumulated_volume_increases_correctly(self) -> None:
        flow_meter = FlowMeter(12.0)
        reading = flow_meter.advance(30.0)
        self.assertEqual(reading.accumulated_volume_liters, 6.0)

    def test_telemetry_is_produced_while_watering(self) -> None:
        controller = IrrigationController("WS_001", SolenoidValve(), FlowMeter(60.0), telemetry_interval=0.01)
        self.assertTrue(controller.start(IrrigationRequest("operator-1", 0.02)))
        self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertGreaterEqual(len(controller.telemetry), 2)
        self.assertEqual(controller.telemetry[0].ws_id, "WS_001")

    def test_irrigation_stops_when_duration_is_reached(self) -> None:
        valve = SolenoidValve()
        controller = IrrigationController("WS_001", valve, FlowMeter(60.0), telemetry_interval=0.01)
        self.assertTrue(controller.start(IrrigationRequest("operator-1", 0.02)))
        self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertEqual(controller.state, IrrigationState.IDLE)
        self.assertFalse(valve.is_open)
        self.assertEqual(controller.last_result.stopped_by, "duration")

    def test_manual_stop_closes_valve(self) -> None:
        valve = SolenoidValve()
        controller = IrrigationController("WS_001", valve, FlowMeter(60.0), telemetry_interval=0.05)
        self.assertTrue(controller.start(IrrigationRequest("operator-1", 1.0)))
        self.assertTrue(controller.stop())
        self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertFalse(valve.is_open)
        self.assertEqual(controller.last_result.stopped_by, "manual")

    def test_final_volume_and_duration_are_preserved(self) -> None:
        controller = IrrigationController("WS_001", SolenoidValve(), FlowMeter(60.0), telemetry_interval=0.01)
        self.assertTrue(controller.start(IrrigationRequest("operator-1", 0.02)))
        self.assertTrue(controller.wait_until_finished(timeout=2))
        assert controller.last_result is not None
        self.assertGreater(controller.last_result.accumulated_volume_liters, 0)
        self.assertGreater(controller.last_result.duration_seconds, 0)

    def test_invalid_irrigation_request_is_rejected(self) -> None:
        controller = IrrigationController("WS_001", SolenoidValve(), FlowMeter(60.0), telemetry_interval=0.01)
        with self.assertRaises(ValueError):
            controller.start(IrrigationRequest("operator-1", 0))

    def test_stop_when_not_watering_returns_false(self) -> None:
        controller = IrrigationController("WS_001", SolenoidValve(), FlowMeter(60.0), telemetry_interval=0.01)
        self.assertFalse(controller.stop())

    def test_failing_telemetry_callback_still_finishes_and_closes_valve(self) -> None:
        def broker_outage(_telemetry) -> None:
            raise RuntimeError("Kafka delivery timed out")

        valve = SolenoidValve()
        controller = IrrigationController(
            "WS_001", valve, FlowMeter(60.0), telemetry_interval=0.01,
            telemetry_callback=broker_outage,
        )
        with self.assertLogs("WM_WS.WM_WS_E.irrigation", level="ERROR"):
            self.assertTrue(controller.start(IrrigationRequest("operator-1", 0.03)))
            self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertEqual(controller.state, IrrigationState.IDLE)
        self.assertFalse(valve.is_open)
        self.assertEqual(controller.last_result.stopped_by, "duration")
        self.assertTrue(controller.start(IrrigationRequest("operator-1", 0.01)))
        self.assertTrue(controller.wait_until_finished(timeout=2))

    def test_failing_result_callback_still_returns_to_idle(self) -> None:
        def failing_result(_result, _stopped_by) -> None:
            raise RuntimeError("outbox unavailable")

        controller = IrrigationController(
            "WS_001", SolenoidValve(), FlowMeter(60.0), telemetry_interval=0.01,
            result_callback=failing_result,
        )
        with self.assertLogs("WM_WS.WM_WS_E.irrigation", level="ERROR"):
            self.assertTrue(controller.start(IrrigationRequest("operator-1", 0.01)))
            self.assertTrue(controller.wait_until_finished(timeout=2))
        self.assertEqual(controller.state, IrrigationState.IDLE)


if __name__ == "__main__":
    unittest.main()
