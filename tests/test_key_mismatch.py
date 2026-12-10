from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from common import message_crypto as mc
from common import messages
from common.kafka_contract import WS_COMMANDS, WS_EVENTS, envelope
from WM_Central.api_central import station_rows
from WM_Central.models import IrrigationStatus
from WM_WS.WM_WS_E.key_store import EngineKeyStore
from WM_WS.WM_WS_E.WM_WS_E import toggle_key
from tests import test_station_encryption as _enc


class _Owner:
    def __init__(self, central, state):
        self._service, self._state = central, state


class _Fixture(unittest.TestCase):
    give_engine_the_key = _enc.EndToEndKafkaEncryptionTests.give_engine_the_key
    authorize = _enc.EndToEndKafkaEncryptionTests.authorize

    def setUp(self) -> None:
        _enc.EndToEndKafkaEncryptionTests.setUp(self)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.engine.key_store = EngineKeyStore(self.engine.keyring, Path(tmp.name) / "WS_001.engine.key",
                                               on_change=self.engine_service.key_changed)
        self.give_engine_the_key()

    def finish_irrigation_events(self) -> list[bytes]:
        self.assertTrue(self.engine.irrigation.wait_until_finished(3))
        self.engine_service.flush_outbox()
        return self.engine_producer.on(WS_EVENTS)


class KeyChangedAtCentralTests(_Fixture):
    def test_central_end_tamper_is_reported_and_no_event_is_lost(self) -> None:
        command = self.authorize("r1")
        self.assertTrue(self.engine_service.handle_bytes(command)) 
        self.assertEqual(self.central.tamper_key("WS_001"), self.version)
        events = self.finish_irrigation_events()
        for raw in events:
            self.assertTrue(self.central.handle_engine_bytes(raw))
        self.assertEqual(self.state.crypto_error("WS_001"), "bad_ciphertext")
        self.assertEqual(self.db.parked_count("WS_001"), len(events))
        rejected = self.db.audit.query(action="MESSAGE_REJECTED")[0]
        self.assertTrue(rejected["details"]["kept_for_replay"])
        row = station_rows(_Owner(self.central, self.state))[0]
        self.assertEqual(row["crypto_error"], messages.ws_unintelligible("WS_001"))
        self.assertEqual(row["crypto_error"], "Unable to connect to WS WS_001. Unintelligible messages.")
        self.assertNotEqual(self.db.get_irrigation("r1").status, IrrigationStatus.ENDED)

        self.assertEqual(self.central.untamper_key("WS_001"), self.version)
        self.assertEqual(self.db.parked_count("WS_001"), 0)
        self.assertIsNone(self.state.crypto_error("WS_001"))
        self.assertEqual(self.db.get_irrigation("r1").status, IrrigationStatus.ENDED)
        self.assertTrue(self.db.audit.query(action="REJECTED_MESSAGES_REPLAYED"))

    def test_commands_sent_with_the_wrong_central_key_are_resent_after_restore(self) -> None:
        self.central.tamper_key("WS_001")
        command = self.authorize("r2")
        self.assertTrue(self.engine_service.handle_bytes(command))
        self.assertFalse(self.valve.is_open)
        self.assertEqual(self.engine.crypto_error, "bad_ciphertext")
        sent_before = len(self.central_producer.on(WS_COMMANDS))
        self.central.untamper_key("WS_001")
        resent = self.central_producer.on(WS_COMMANDS)[sent_before:]
        self.assertTrue(resent, "the command must be sealed again with the restored key and re-sent")
        self.assertTrue(self.engine_service.handle_bytes(resent[-1]))
        self.assertIsNone(self.engine.crypto_error)
        self.assertTrue(self.valve.is_open or self.engine.irrigation.wait_until_finished(3))

    def test_heartbeat_ack_tells_the_monitor(self) -> None:
        from WM_Central.socket_server import CentralSocketServer
        self.state.mark_crypto_error("WS_001", "bad_ciphertext")
        sent = []
        server = CentralSocketServer("127.0.0.1", 0, self.state)
        server._send = lambda connection, message: sent.append(message) or True

        class Conn:
            ws_id = "WS_001"

            class sock:
                @staticmethod
                def gettimeout():
                    return 5
        server._handle_heartbeat(Conn(), {"ws_id": "WS_001", "sequence": 3})
        self.assertEqual(sent[-1]["crypto_error"], "bad_ciphertext")

    def test_central_menu_16_changes_and_restores_the_key_and_the_table_says_so(self) -> None:
        import logging
        from WM_Central.monitoring import execute_menu_choice, format_station_table
        log = logging.getLogger("key-mismatch-test")
        execute_menu_choice("16", self.state, self.central, log, input_fn=lambda _: "WS_001")
        self.assertTrue(self.db.station_key_tampered("WS_001"))
        self.assertEqual(self.db.audit.query(action="KEY_TAMPERED")[0]["details"]["end"], "WM_Central")
        self.state.mark_crypto_error("WS_001", "bad_ciphertext")
        table = format_station_table(self.state.snapshot(registered_only=True), self.state.crypto_errors(),
                                     colour=False)
        self.assertIn("Unable to connect to WS WS_001. Unintelligible messages.", table)
        execute_menu_choice("16", self.state, self.central, log, input_fn=lambda _: "WS_001")
        self.assertFalse(self.db.station_key_tampered("WS_001"))
        self.assertEqual(self.db.current_station_key("WS_001"), (self.version, self.key))

    def test_colours_are_real_ansi_in_a_terminal(self) -> None:
        from WM_Central.monitoring import format_station_table
        table = format_station_table(self.state.snapshot(registered_only=True), colour=True)
        self.assertIn("\033[32m", table)   
        self.assertIn("\033[0m", table)


class KeyChangedAtEngineTests(_Fixture):
    def test_engine_menu_k_breaks_and_restores_the_channel_without_losing_events(self) -> None:
        command = self.authorize("r3")
        self.assertTrue(self.engine_service.handle_bytes(command))
        self.assertIn("changed at the Engine only", toggle_key(self.engine))
        self.assertTrue(self.engine.key_store.tampered)
        events = self.finish_irrigation_events()
        for raw in events:
            self.central.handle_engine_bytes(raw)
        self.assertEqual(self.state.crypto_error("WS_001"), "bad_ciphertext")
        self.assertNotEqual(self.db.get_irrigation("r3").status, IrrigationStatus.ENDED)

        before = len(self.engine_producer.on(WS_EVENTS))
        self.assertIn("put back", toggle_key(self.engine))
        resent = self.engine_producer.on(WS_EVENTS)[before:]
        self.assertTrue(resent, "events sealed with the wrong key are sent again")
        for raw in resent:
            self.assertTrue(self.central.handle_engine_bytes(raw))
        self.assertEqual(self.db.get_irrigation("r3").status, IrrigationStatus.ENDED)
        self.assertIsNone(self.state.crypto_error("WS_001"))
        self.assertGreater(self.db.parked_count("WS_001"), 0)
        self.central.replay_parked()
        self.assertEqual(self.db.parked_count("WS_001"), 0)
        self.assertTrue(self.db.audit.query(action="REJECTED_MESSAGES_DISCARDED"))

    def test_parked_messages_are_kept_while_the_central_key_is_still_changed(self) -> None:
        command = self.authorize("r5")
        self.assertTrue(self.engine_service.handle_bytes(command))
        self.central.tamper_key("WS_001")
        for raw in self.finish_irrigation_events():
            self.central.handle_engine_bytes(raw)
        parked = self.db.parked_count("WS_001")
        self.state.clear_crypto_error("WS_001")    
        self.central.replay_parked()
        self.assertEqual(self.db.parked_count("WS_001"), parked)

    def test_editing_the_key_file_changes_the_key_without_restart(self) -> None:
        store = self.engine.key_store
        data = json.loads(store.path.read_text())
        self.assertEqual(data["key_version"], self.version)
        self.assertEqual(oct(store.path.stat().st_mode & 0o777), "0o600")
        data["key"] = mc.b64e(mc.new_station_key())
        store.path.write_text(json.dumps(data))
        import os, time
        stamp = time.time() + 5
        os.utime(store.path, (stamp, stamp))
        self.assertTrue(store.poll())
        self.assertTrue(store.tampered)
        command = self.authorize("r4")
        self.engine_service.handle_bytes(command)
        self.assertEqual(self.engine.crypto_error, "bad_ciphertext")
        self.give_engine_the_key()
        self.assertFalse(store.tampered)
        self.assertIsNone(self.engine.crypto_error)   
        self.assertTrue(self.valve.is_open or self.engine.irrigation.wait_until_finished(3))




class AuditFromWhereTests(unittest.TestCase):
    def test_ip_is_shown_to_the_admin_scope_only(self) -> None:
        from WM_Central.api_central import public_entry
        entry = {"audit_id": 1, "ts": "2026-12-08T10:00:00Z", "category": "SECURITY", "action": "MESSAGE_REJECTED",
                 "outcome": "ALERT", "actor_type": "WS", "actor_id": "WS_001", "source_ip": "10.0.0.7",
                 "ws_id": "WS_001", "details": {"reason": "bad_ciphertext", "peer_ip": "10.0.0.7"}}
        admin = public_entry(entry, with_ip=True)
        self.assertEqual(admin["source_ip"], "10.0.0.7")
        self.assertEqual(admin["details"]["peer_ip"], "10.0.0.7")
        public = public_entry(entry)
        self.assertNotIn("source_ip", public)
        self.assertNotIn("peer_ip", public["details"])


if __name__ == "__main__":
    unittest.main()
