from __future__ import annotations

import unittest

from common.kafka_contract import decode, encode, envelope
from WM_Central.kafka_service import CentralKafkaService
from WM_Central.models import DenyReason, EndReason, IrrigationStatus
from WM_Central.state_manager import StateManager
from .helpers import DatabaseTestCase, connect_station


class FakePublisher:
    def __init__(self) -> None:
        self.records: list[tuple[str, dict]] = []
        self.keys: list[tuple[str, str | None]] = []
        self.fail_topics: set[str] = set()
    def publish(self, topic: str, message: dict, *, key: str | None = None) -> None:
        if topic in self.fail_topics:
            raise RuntimeError("simulated broker outage")
        self.records.append((topic, message))
        self.keys.append((topic, key))
    def publish_nowait(self, topic: str, message: dict, *, key: str | None = None) -> bool:
        try:
            self.publish(topic, message, key=key)
            return True
        except RuntimeError:
            return False


class CentralKafkaTests(DatabaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.state = StateManager(self.db)
        self.connection = object()
        connect_station(self.state, "WS_001", "North", self.connection)
        self.publisher = FakePublisher()
        self.service = CentralKafkaService(self.db, self.state, self.publisher)

    def request(self, request_id: str = "request-1", duration: int = 3) -> dict:
        return envelope("ACTIVATION_REQUEST", {"duration_seconds": duration}, ws_id="WS_001", operator_id="OP_001", request_id=request_id)

    def test_authorizes_once_and_publishes_start_command(self) -> None:
        self.service.handle_activation(self.request())
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.status, IrrigationStatus.AUTHORIZED)
        commands = [m for topic, m in self.publisher.records if topic == "wm.ws.commands"]
        self.assertEqual(commands[0]["event_type"], "START_IRRIGATION")
        self.service.handle_activation(self.request())
        self.assertEqual(len([m for topic, m in self.publisher.records if topic == "wm.ws.commands"]), 1)

    def test_command_publication_failure_survives_restart_and_activation_replay(self) -> None:
        self.publisher.fail_topics.add("wm.ws.commands")
        self.service.handle_activation(self.request("pending-start"))
        self.assertEqual(self.db.get_irrigation("pending-start").status, IrrigationStatus.AUTHORIZED)
        pending = self.db.pending_outgoing()
        self.assertTrue(any(row[1] == "wm.ws.commands" and row[2] == "WS_001" for row in pending))
        self.assertTrue(any(row[1] == "wm.operator.events" and row[2] == "OP_001" for row in pending))

        self.publisher.fail_topics.clear()
        restarted = CentralKafkaService(self.db, self.state, self.publisher)
        restarted.handle_activation(self.request("pending-start"))
        commands = [m for topic, m in self.publisher.records if topic == "wm.ws.commands" and m.get("request_id") == "pending-start"]
        self.assertEqual(len(commands), 1)
        self.assertEqual(self.db.pending_outgoing(), [])

    def test_completion_notification_retries_after_database_transition(self) -> None:
        self.service.handle_activation(self.request("completion-retry"))
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="completion-retry"))
        self.publisher.fail_topics.add("wm.operator.events")
        completion = envelope("IRRIGATION_COMPLETED", {"end_reason": "TIME_LIMIT", "duration_seconds": 3.0, "accumulated_volume_liters": 0.3}, ws_id="WS_001", request_id="completion-retry")
        self.service.handle_engine_event(completion)
        self.assertEqual(self.db.get_irrigation("completion-retry").status, IrrigationStatus.ENDED)
        self.assertTrue(any(row[3]["event_type"] == "IRRIGATION_COMPLETED" for row in self.db.pending_outgoing()))

        self.publisher.fail_topics.clear()
        restarted = CentralKafkaService(self.db, self.state, self.publisher)
        restarted.handle_engine_event(completion)
        events = [m for topic, m in self.publisher.records if topic == "wm.operator.events" and m.get("request_id") == "completion-retry" and m["event_type"] == "IRRIGATION_COMPLETED"]
        self.assertEqual(len(events), 1)

    def test_target_volume_survives_authorization_command_and_final_transition(self) -> None:
        request = envelope("ACTIVATION_REQUEST", {"target_volume_liters": 1.25}, ws_id="WS_001", operator_id="OP_001", request_id="volume-mode")
        self.service.handle_activation(request)
        record = self.db.get_irrigation("volume-mode")
        self.assertEqual(record.requested_volume_l, 1.25)
        command = next(m for topic, m in self.publisher.records if topic == "wm.ws.commands" and m.get("request_id") == "volume-mode")
        self.assertEqual(command["payload"], {"target_volume_liters": 1.25})
        completion = envelope("IRRIGATION_COMPLETED", {"end_reason": "TARGET_VOLUME", "duration_seconds": 12.5, "accumulated_volume_liters": 1.25}, ws_id="WS_001", request_id="volume-mode")
        self.service.handle_engine_event(completion)
        self.assertEqual(self.db.get_irrigation("volume-mode").end_reason.value, "TARGET_VOLUME")

    def test_indefinite_request_is_authorized_without_a_limit(self) -> None:
        request = envelope("ACTIVATION_REQUEST", {}, ws_id="WS_001", operator_id="OP_001", request_id="manual-mode")
        self.service.handle_activation(request)
        command = next(m for topic, m in self.publisher.records if topic == "wm.ws.commands" and m.get("request_id") == "manual-mode")
        self.assertEqual(command["payload"], {})

    def test_station_discovery_returns_only_available_stations_to_requesting_operator(self) -> None:
        connect_station(self.state, "WS_WATERING", "Watering Garden", object())
        watering_request = envelope("ACTIVATION_REQUEST", {}, ws_id="WS_WATERING",
                                    operator_id="OP_001", request_id="watering-request")
        self.service.handle_activation(watering_request)
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {},
                                                  ws_id="WS_WATERING", request_id="watering-request"))

        connect_station(self.state, "WS_LEAK", "Leaking Garden", object())
        self.state.report_fault("WS_LEAK", self.state._connections["WS_LEAK"], "leak", "pipe")
        connect_station(self.state, "WS_BLOCKED", "Blocked Garden", object())
        self.service.issue_station_command("BLOCK_WS", "WS_BLOCKED")
        connect_station(self.state, "WS_OFFLINE", "Offline Garden", object())
        self.state.disconnect("WS_OFFLINE", self.state._connections["WS_OFFLINE"])

        request = envelope("AVAILABLE_STATIONS_REQUEST", {},
                           operator_id="OP_002", request_id="station-list-42")
        self.service.handle_activation_bytes(encode(request))
        topic, response = next(
            row for row in self.publisher.records
            if row[0] == "wm.operator.events" and row[1]["event_type"] == "AVAILABLE_STATIONS_RESPONSE"
        )
        self.assertEqual(topic, "wm.operator.events")
        self.assertIn((topic, "OP_002"), self.publisher.keys)
        self.assertEqual(response["operator_id"], "OP_002")
        self.assertEqual(response["request_id"], "station-list-42")
        self.assertEqual(response["payload"], {
            "stations": [{"station_id": "WS_001", "location": "North"}],
            "error": None,
        })

    def test_station_discovery_rejects_inactive_operator(self) -> None:
        self.db.add_operator("OP_002", "Two", active=False)
        request = envelope("AVAILABLE_STATIONS_REQUEST", {},
                           operator_id="OP_002", request_id="inactive-list")
        self.service.handle_available_stations_request(request)
        response = next(
            row[1] for row in self.publisher.records
            if row[0] == "wm.operator.events" and row[1]["event_type"] == "AVAILABLE_STATIONS_RESPONSE"
        )
        self.assertEqual(response["operator_id"], "OP_002")
        self.assertEqual(response["request_id"], "inactive-list")
        self.assertEqual(response["payload"], {"stations": [], "error": "OPERATOR_INACTIVE"})

    def test_telemetry_replaces_cumulative_measurement_and_completion_is_idempotent(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="request-1"))
        self.service.handle_engine_event(envelope("IRRIGATION_TELEMETRY", {"sequence": 2, "flow_rate_lpm": 6.0, "accumulated_volume_liters": 0.2, "duration_seconds": 2.0}, ws_id="WS_001", request_id="request-1"))
        self.service.handle_engine_event(envelope("IRRIGATION_TELEMETRY", {"sequence": 1, "flow_rate_lpm": 6.0, "accumulated_volume_liters": 99.0, "duration_seconds": 1.0}, ws_id="WS_001", request_id="request-1"))
        self.assertEqual(self.service.latest_telemetry["WS_001"].accumulated_volume_liters, 0.2)
        complete = envelope("IRRIGATION_COMPLETED", {"end_reason": "TIME_LIMIT", "duration_seconds": 3.0, "accumulated_volume_liters": 0.3}, ws_id="WS_001", request_id="request-1")
        self.service.handle_engine_event(complete); self.service.handle_engine_event(complete)
        self.assertEqual(self.db.get_irrigation("request-1").status, IrrigationStatus.ENDED)
        station = next(view for view in self.state.snapshot() if view.ws_id == "WS_001")
        self.assertEqual(station.flow_rate_lpm, 0.0)
        self.assertEqual(station.accumulated_volume_liters, 0.3)

    def test_completion_after_central_restart_reaches_operator_once_with_final_measurements(self) -> None:
        request_id = "central-restart-request"
        self.service.handle_activation(self.request(request_id, duration=30))
        self.service.handle_engine_event(envelope(
            "IRRIGATION_STARTED", {}, ws_id="WS_001", request_id=request_id,
        ))
        for sequence in (1, 2):
            self.service.handle_engine_event(envelope(
                "IRRIGATION_TELEMETRY",
                {"sequence": sequence, "flow_rate_lpm": 6.0,
                 "accumulated_volume_liters": sequence / 10, "duration_seconds": float(sequence)},
                ws_id="WS_001", request_id=request_id,
            ))

        self.assertEqual(self.db.recover_open_irrigations(), 0)
        restarted_state = StateManager(self.db)
        connect_station(restarted_state, "WS_001", "North", object())
        restarted_service = CentralKafkaService(self.db, restarted_state, self.publisher)
        restarted_service.handle_engine_event(envelope(
            "IRRIGATION_TELEMETRY",
            {"sequence": 3, "flow_rate_lpm": 6.0,
             "accumulated_volume_liters": 0.3, "duration_seconds": 3.0},
            ws_id="WS_001", request_id=request_id,
        ))
        completion = envelope(
            "IRRIGATION_COMPLETED",
            {"end_reason": "TIME_LIMIT", "duration_seconds": 30.0,
             "accumulated_volume_liters": 3.0},
            ws_id="WS_001", request_id=request_id,
        )
        restarted_service.handle_engine_event(completion)
        restarted_service.handle_engine_event(completion)
        record = self.db.get_irrigation(request_id)
        self.assertEqual(record.status, IrrigationStatus.ENDED)
        self.assertEqual(record.end_reason.value, "DURATION")
        self.assertEqual((record.duration_s, record.total_volume_l), (30.0, 3.0))
        completions = [
            message for topic, message in self.publisher.records
            if topic == "wm.operator.events" and message["event_type"] == "IRRIGATION_COMPLETED"
            and message.get("request_id") == request_id
        ]
        self.assertEqual(len(completions), 1)
        self.assertEqual(completions[0]["operator_id"], "OP_001")
        self.assertEqual(completions[0]["payload"]["accumulated_volume_liters"], 3.0)

    def test_malformed_payload_is_consumed_without_crashing_partition(self) -> None:
        self.assertTrue(self.service.handle_activation_bytes(b"not json"))

    def test_monitor_disconnect_completion_records_disconnected_reason_and_measurements(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope(
            "IRRIGATION_COMPLETED",
            {"end_reason": "MONITOR_DISCONNECTED", "duration_seconds": 2.0, "accumulated_volume_liters": 0.2},
            ws_id="WS_001", request_id="request-1",
        ))
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.end_reason.value, "DISCONNECTED")
        self.assertEqual((record.duration_s, record.total_volume_l), (2.0, 0.2))

    def test_fault_terminal_state_accepts_late_final_measurements_and_engine_end_time(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="request-1"))
        self.service.handle_engine_event(envelope(
            "IRRIGATION_TELEMETRY", {"sequence": 1, "flow_rate_lpm": 6.0, "accumulated_volume_liters": 0.1, "duration_seconds": 1.0},
            ws_id="WS_001", request_id="request-1",
        ))
        fault = self.state.report_fault("WS_001", self.connection, "monitor_disconnect")
        self.assertEqual(fault.ended_request_id, "request-1")
        completion = envelope("IRRIGATION_COMPLETED", {
            "end_reason": "ENGINE_FAULT", "duration_seconds": 1.2, "accumulated_volume_liters": 0.12,
        }, ws_id="WS_001", request_id="request-1")
        completion["timestamp"] = "2026-10-15T12:00:00Z"
        inferred_end = self.db.get_irrigation("request-1").ended_at
        self.service.handle_engine_event(completion)
        self.service.handle_engine_event(completion)
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.end_reason.value, "LEAK")
        self.assertEqual(record.ended_at, completion["timestamp"])
        self.assertNotEqual(record.ended_at, inferred_end)
        self.assertEqual((record.duration_s, record.total_volume_l), (1.2, 0.12))

    def test_engine_crash_fault_without_completion_does_not_fabricate_measurements(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="request-1"))
        self.state.report_fault("WS_001", self.connection, "engine_crash")
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.end_reason.value, "LEAK")
        self.assertIsNone(record.duration_s)
        self.assertIsNone(record.total_volume_l)

    def test_engine_blocked_rejection_is_recorded_and_notified_with_same_reason(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("COMMAND_REJECTED", {"reason": "ENGINE_BLOCKED"},
                                                  ws_id="WS_001", request_id="request-1"))
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.status, IrrigationStatus.DENIED)
        self.assertEqual(record.deny_reason.value, "ENGINE_BLOCKED")
        notifications = [m for topic, m in self.publisher.records if topic == "wm.operator.events" and m["event_type"] == "COMMAND_REJECTED"]
        self.assertEqual(notifications[-1]["payload"]["reason"], record.deny_reason.value)

    def test_engine_failed_rejection_is_not_recorded_as_manual_stop(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("COMMAND_REJECTED", {"reason": "ENGINE_FAILED"},
                                                  ws_id="WS_001", request_id="request-1"))
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.status, IrrigationStatus.DENIED)
        self.assertEqual(record.deny_reason.value, "ENGINE_FAILED")

    def start_watering(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="request-1"))
        self.service.handle_engine_event(envelope(
            "IRRIGATION_TELEMETRY", {"sequence": 1, "flow_rate_lpm": 6.0, "accumulated_volume_liters": 0.1, "duration_seconds": 1.0},
            ws_id="WS_001", request_id="request-1",
        ))

    def central_termination_messages(self) -> tuple[list[dict], list[dict]]:
        self.service.flush_outbox()
        stops = [m for topic, m in self.publisher.records
                 if topic == "wm.ws.commands" and m["event_type"] == "STOP_IRRIGATION"]
        completions = [m for topic, m in self.publisher.records
                       if topic == "wm.operator.events" and m["event_type"] == "IRRIGATION_COMPLETED"]
        return stops, completions

    def test_monitor_disconnect_stops_engine_and_notifies_operator(self) -> None:
        self.start_watering()
        self.state.disconnect("WS_001", self.connection)
        stops, completions = self.central_termination_messages()
        self.assertEqual([m["request_id"] for m in stops], ["request-1"])
        self.assertEqual(len(completions), 1)
        self.assertEqual(completions[0]["operator_id"], "OP_001")
        self.assertEqual(completions[0]["payload"]["end_reason"], "MONITOR_DISCONNECTED")
        self.assertEqual(completions[0]["payload"]["measured_by"], "CENTRAL")
        self.assertEqual(completions[0]["payload"]["accumulated_volume_liters"], 0.1)

    def test_leak_stops_engine_and_notifies_operator(self) -> None:
        self.start_watering()
        self.state.report_fault("WS_001", self.connection, "health_ko")
        stops, completions = self.central_termination_messages()
        self.assertEqual(len(stops), 1)
        self.assertEqual(completions[0]["payload"]["end_reason"], "LEAK_DETECTED")
        record = self.db.get_irrigation("request-1")
        self.assertIsNone(record.total_volume_l)

    def test_block_notifies_operator_without_extra_stop_command(self) -> None:
        self.start_watering()
        self.assertTrue(self.service.issue_station_command("BLOCK_WS", "WS_001"))
        stops, completions = self.central_termination_messages()
        self.assertEqual(stops, [])
        self.assertEqual(completions[0]["payload"]["end_reason"], "STATION_BLOCKED")
        commands = [m["event_type"] for topic, m in self.publisher.records if topic == "wm.ws.commands"]
        self.assertEqual(commands[-1], "BLOCK_WS")

    def test_late_engine_completion_after_central_termination_is_not_sent_twice(self) -> None:
        self.start_watering()
        self.state.disconnect("WS_001", self.connection)
        self.service.handle_engine_event(envelope(
            "IRRIGATION_COMPLETED",
            {"end_reason": "CENTRAL_STOP", "duration_seconds": 1.4, "accumulated_volume_liters": 0.14},
            ws_id="WS_001", request_id="request-1",
        ))
        _stops, completions = self.central_termination_messages()
        self.assertEqual(len(completions), 1)
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.end_reason.value, "DISCONNECTED")
        self.assertEqual((record.duration_s, record.total_volume_l), (1.4, 0.14))

    def test_engine_busy_rejection_releases_the_station(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("COMMAND_REJECTED", {"reason": "ENGINE_BUSY"},
                                                  ws_id="WS_001", request_id="request-1"))
        record = self.db.get_irrigation("request-1")
        self.assertEqual((record.status, record.deny_reason), (IrrigationStatus.DENIED, DenyReason.WS_BUSY))
        self.assertIsNone(self.db.get_live_irrigation("WS_001"))

    def test_stale_authorization_is_expired_and_operator_notified(self) -> None:
        from datetime import datetime, timedelta
        self.service.handle_activation(self.request())
        requested = datetime.fromisoformat(self.db.get_irrigation("request-1").requested_at.replace("Z", "+00:00"))
        self.assertEqual(self.service.expire_stale_authorizations(now=requested + timedelta(seconds=60)), 0)
        self.assertEqual(self.service.expire_stale_authorizations(now=requested + timedelta(seconds=91)), 1)
        record = self.db.get_irrigation("request-1")
        self.assertEqual((record.status, record.deny_reason), (IrrigationStatus.DENIED, DenyReason.ENGINE_FAILED))
        rejected = [m for topic, m in self.publisher.records
                    if topic == "wm.operator.events" and m["event_type"] == "COMMAND_REJECTED"]
        self.assertEqual(rejected[-1]["payload"]["reason"], "START_TIMEOUT")
        self.assertEqual(self.service.expire_stale_authorizations(now=requested + timedelta(seconds=200)), 0)

    def test_station_with_pending_authorization_is_not_listed_as_available(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_activation_bytes(encode(envelope("AVAILABLE_STATIONS_REQUEST", {}, operator_id="OP_002", request_id="list-1")))
        response = next(m for topic, m in self.publisher.records if m["event_type"] == "AVAILABLE_STATIONS_RESPONSE")
        self.assertEqual(response["payload"]["stations"], [])

    def test_progress_is_sent_best_effort_without_growing_the_outbox(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope("IRRIGATION_STARTED", {}, ws_id="WS_001", request_id="request-1"))
        rows_before = self.db._one("SELECT COUNT(*) FROM kafka_outbox")[0]
        self.publisher.fail_topics.add("wm.operator.events")
        for sequence in (1, 2):
            self.service.handle_engine_event(envelope(
                "IRRIGATION_TELEMETRY", {"sequence": sequence, "flow_rate_lpm": 6.0,
                                         "accumulated_volume_liters": 0.1 * sequence, "duration_seconds": sequence},
                ws_id="WS_001", request_id="request-1"))
        self.publisher.fail_topics.clear()
        self.service.handle_engine_event(envelope(
            "IRRIGATION_TELEMETRY", {"sequence": 3, "flow_rate_lpm": 6.0, "accumulated_volume_liters": 0.3, "duration_seconds": 3},
            ws_id="WS_001", request_id="request-1"))
        self.assertEqual(self.db._one("SELECT COUNT(*) FROM kafka_outbox")[0], rows_before)
        progress = [m for topic, m in self.publisher.records if m["event_type"] == "IRRIGATION_PROGRESS"]
        self.assertEqual([m["payload"]["sequence"] for m in progress], [3])
        self.assertEqual(self.state.snapshot()[0].accumulated_volume_liters, 0.3)

    def test_block_during_authorization_cannot_leave_a_blocked_station_authorized(self) -> None:
        import threading
        from unittest import mock
        original = self.state.status_of
        blocker = threading.Thread(target=self.service.issue_station_command, args=("BLOCK_WS", "WS_001"))

        def status_then_race(ws_id: str):
            status = original(ws_id)
            blocker.start()
            blocker.join(0.2)
            return status

        with mock.patch.object(self.state, "status_of", side_effect=status_then_race):
            self.service.handle_activation(self.request())
        blocker.join(2)
        self.assertIsNone(self.db.get_live_irrigation("WS_001"))
        self.assertEqual(self.state.status_of("WS_001").value, "OUT_OF_SERVICE")

    def submit_concurrently(self, requests: list[dict]) -> None:
        import threading
        barrier = threading.Barrier(len(requests))
        failures: list[BaseException] = []

        def submit(message: dict) -> None:
            barrier.wait()
            try:
                self.service.handle_activation_bytes(encode(message))
            except BaseException as exc:
                failures.append(exc)

        threads = [threading.Thread(target=submit, args=(message,)) for message in requests]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self.assertEqual(failures, [])

    def replies_for(self, operator_id: str) -> list[dict]:
        return [m for topic, m in self.publisher.records
                if topic == "wm.operator.events" and m["event_type"] in {"ACTIVATION_AUTHORIZED", "ACTIVATION_DENIED"}
                and m["operator_id"] == operator_id]

    def test_two_operators_requesting_the_same_station_at_once_get_one_winner(self) -> None:
        for _ in range(10):
            self.publisher.records.clear()
            for row in self.db.live_irrigations().values():
                self.db.end_irrigation(row.request_id, EndReason.MANUAL)
            run = len(self.db.list_irrigations())
            self.submit_concurrently([
                envelope("ACTIVATION_REQUEST", {"duration_seconds": 5}, ws_id="WS_001", operator_id=operator, request_id=f"{operator}-{run}")
                for operator in ("OP_001", "OP_002")
            ])
            statuses = sorted(self.db.get_irrigation(f"{operator}-{run}").status.value for operator in ("OP_001", "OP_002"))
            self.assertEqual(statuses, ["AUTHORIZED", "DENIED"])
            denied = next(self.db.get_irrigation(f"{op}-{run}") for op in ("OP_001", "OP_002")
                          if self.db.get_irrigation(f"{op}-{run}").status is IrrigationStatus.DENIED)
            self.assertEqual(denied.deny_reason, DenyReason.WS_BUSY)
            starts = [m for topic, m in self.publisher.records if topic == "wm.ws.commands"]
            self.assertEqual(len(starts), 1)
            for operator in ("OP_001", "OP_002"):
                replies = self.replies_for(operator)
                self.assertEqual(len(replies), 1)
                self.assertEqual(replies[0]["request_id"], f"{operator}-{run}")

    def test_two_operators_requesting_different_stations_at_once_are_both_authorized(self) -> None:
        connect_station(self.state, "WS_002", "South", object())
        self.submit_concurrently([
            envelope("ACTIVATION_REQUEST", {"duration_seconds": 5}, ws_id="WS_001", operator_id="OP_001", request_id="a"),
            envelope("ACTIVATION_REQUEST", {"duration_seconds": 5}, ws_id="WS_002", operator_id="OP_002", request_id="b"),
        ])
        self.assertEqual(self.db.get_irrigation("a").status, IrrigationStatus.AUTHORIZED)
        self.assertEqual(self.db.get_irrigation("b").status, IrrigationStatus.AUTHORIZED)
        self.assertEqual([m["event_type"] for m in self.replies_for("OP_001")], ["ACTIVATION_AUTHORIZED"])
        self.assertEqual([m["event_type"] for m in self.replies_for("OP_002")], ["ACTIVATION_AUTHORIZED"])

    def test_monitor_unavailable_rejection_is_valid_and_persisted(self) -> None:
        self.service.handle_activation(self.request())
        self.service.handle_engine_event(envelope(
            "COMMAND_REJECTED", {"reason": "MONITOR_UNAVAILABLE"},
            ws_id="WS_001", request_id="request-1",
        ))
        record = self.db.get_irrigation("request-1")
        self.assertEqual(record.status, IrrigationStatus.DENIED)
        self.assertEqual(record.deny_reason, DenyReason.MONITOR_UNAVAILABLE) 

