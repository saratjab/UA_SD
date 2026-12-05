from __future__ import annotations

import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from common.event_panel import reset_feed
from WM_Central.database import Database
from WM_Central.models import StationStatus
from WM_Central.socket_server import CentralSocketServer
from WM_Central.state_manager import StateManager
from WM_Registry.registry_api import RegistryServer
from WM_WS.WM_WS_M import menu
from WM_WS.WM_WS_M.central_client import CentralClient
from WM_WS.WM_WS_M.config import MonitorConfig
from WM_WS.WM_WS_M.monitor import WateringStationMonitor
from WM_WS.WM_WS_M.registry_client import CredentialStore, RegistryClient
from tests.pki import client_context, openssl_available, server_context

TOKEN = "enroll-token"


@unittest.skipUnless(openssl_available(), "openssl is needed to build the test PKI")
class MonitorRegistrationTests(unittest.TestCase):
    def setUp(self) -> None:
        reset_feed()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Database(Path(tmp.name) / "central.db")
        self.db.initialize()
        self.addCleanup(self.db.close)
        self.state = StateManager(self.db)
        self.registry = RegistryServer("127.0.0.1", 0, self.db, enrollment_token=TOKEN,
                                       ssl_context=server_context(), iterations=1000)
        self.registry.start()
        self.addCleanup(self.registry.stop)
        self.central = CentralSocketServer("127.0.0.1", 0, self.state, ssl_context=server_context())
        self.central.start()
        self.addCleanup(self.central.stop)

        self.store = CredentialStore(Path(tmp.name) / "wm_ws_state" / "WS_M.cred.json")
        config = MonitorConfig(ws_id="WS_M", central_host="127.0.0.1", central_port=self.central.port,
                               engine_host="127.0.0.1", engine_port=0, engine_hello_timeout=0.2,
                               health_interval=0.05, health_timeout=0.2, location="Alicante")
        self.client = CentralClient("127.0.0.1", self.central.port, "WS_M", "Alicante",
                                    ssl_context=client_context(),
                                    credential_provider=lambda: self.store.credential("WS_M"))
        self.monitor = WateringStationMonitor(
            config, self.client, MagicMock(),
            registry_client=RegistryClient(f"https://127.0.0.1:{self.registry.port}", client_context(), timeout=5),
            credential_store=self.store, enrollment_token=TOKEN)
        self.addCleanup(self.client.close)

    def test_unregistered_monitor_waits_for_the_menu_instead_of_hammering_central(self) -> None:
        self.assertFalse(self.monitor._ensure_central_registration())
        self.assertTrue(self.monitor._awaiting_registration())
        self.assertIsNone(self.client.sock)
        self.assertFalse(self.monitor.registration_status()["registered"])

    def test_register_authenticate_and_unregister(self) -> None:
        result = self.monitor.registry_register()
        self.assertEqual(result, {"ok": True, "registered": True, "location": "Alicante", "authenticated": True})
        self.assertEqual(stat.S_IMODE(self.store.path.stat().st_mode), 0o600)
        self.assertEqual(self.state.status_of("WS_M"), StationStatus.AVAILABLE)
        self.assertTrue(self.monitor.registration_status()["authenticated"])
        self.assertTrue(self.monitor._ensure_central_registration())  

        result = self.monitor.registry_unregister()
        self.assertEqual(result, {"ok": True, "registered": False})
        self.assertIsNone(self.store.load())
        self.assertFalse(self.db.is_registered("WS_M"))
        self.assertFalse(self.monitor._ensure_central_registration())

    def test_register_again_after_unregister_issues_a_new_credential(self) -> None:
        self.monitor.registry_register()
        first = self.store.credential("WS_M")
        self.monitor.registry_unregister()
        self.assertTrue(self.monitor.registry_register()["authenticated"])
        self.assertNotEqual(first, self.store.credential("WS_M"))

    def test_rejected_credential_blocks_until_the_menu_is_used(self) -> None:
        self.monitor.registry_register()
        self.client.close()
        self.store.save({"ws_id": "WS_M", "credential": "tampered"})
        self.assertFalse(self.monitor._ensure_central_registration())
        self.assertEqual(self.client.last_auth_failure, "bad_proof")
        self.assertTrue(self.monitor._awaiting_registration())

    def test_restore_keys_takes_the_station_offline_until_it_authenticates_explicitly(self) -> None:
        self.monitor.registry_register()
        self.assertEqual(self.client.station_key[0], 1)
        first_key = self.client.station_key[1]
        self.assertEqual(self.state.restore_keys("WS_M"), 1)
        self.assertFalse(self.monitor._ensure_central_registration())
        self.assertEqual(self.client.last_auth_failure, "keys_revoked")
        self.assertIsNone(self.client.station_key)
        self.assertTrue(self.monitor._awaiting_registration())
        self.assertFalse(self.monitor._ensure_central_registration())
        result = self.monitor.authenticate_now()
        self.assertTrue(result["authenticated"])
        self.assertEqual(self.client.station_key[0], 2)
        self.assertNotEqual(self.client.station_key[1], first_key)
        self.assertEqual(self.monitor.registration_status()["key_version"], 2)

    def test_reconnect_keeps_the_same_key(self) -> None:
        self.monitor.registry_register()
        key = self.client.station_key
        self.client.close()
        self.assertTrue(self.monitor._ensure_central_registration())
        self.assertEqual(self.client.station_key, key)

    def test_menu_choices(self) -> None:
        self.assertTrue(menu.execute_choice("1", self.monitor))
        self.assertTrue(self.store.credential("WS_M"))
        self.assertTrue(menu.execute_choice("4", self.monitor))
        self.assertTrue(menu.execute_choice("3", self.monitor))
        self.assertTrue(menu.execute_choice("9", self.monitor))
        self.assertFalse(menu.execute_choice("0", self.monitor))

    def test_registration_without_enrollment_token_fails_cleanly(self) -> None:
        self.monitor.enrollment_token = None
        result = self.monitor.registry_register()
        self.assertEqual(result, {"ok": False, "error": "enrollment token required"})
        self.assertIsNone(self.store.load())
        self.assertFalse(self.monitor.registration_status()["enrollment_token_configured"])

    def test_register_from_the_page_with_typed_location_and_token(self) -> None:
        self.monitor.enrollment_token = None
        result = self.monitor.registry_register(location="  Elche Park ", enrollment_token=TOKEN)
        self.assertEqual(result, {"ok": True, "registered": True, "location": "Elche Park", "authenticated": True})
        self.assertEqual(self.db.get_station("WS_M").location, "Elche Park")
        status = self.monitor.registration_status()
        self.assertEqual((status["ws_id"], status["location"], status["registered"]), ("WS_M", "Elche Park", True))
        self.assertNotIn(TOKEN, str(self.monitor.status()))

    def test_wrong_enrollment_token_and_duplicate_station_have_clear_errors(self) -> None:
        result = self.monitor.registry_register(location="Alicante", enrollment_token="wrong")
        self.assertEqual(result, {"ok": False, "error": "wrong enrollment token"})
        self.db.registry_register("WS_M", "Elsewhere", iterations=1000)
        result = self.monitor.registry_register(location="Alicante", enrollment_token=TOKEN)
        self.assertFalse(result["ok"])
        self.assertIn("already registered", result["error"])
        self.assertIsNone(self.store.load())

    def test_invalid_location_is_refused_locally(self) -> None:
        result = self.monitor.registry_register(location="x" * 200, enrollment_token=TOKEN)
        self.assertFalse(result["ok"])
        self.assertIsNone(self.store.load())

    def test_update_location_keeps_the_central_session(self) -> None:
        self.assertFalse(self.monitor.update_location("Murcia")["ok"])  
        self.monitor.registry_register()
        session = self.monitor._central_session
        result = self.monitor.update_location("Murcia")
        self.assertEqual(result, {"ok": True, "registered": True, "location": "Murcia", "authenticated": True})
        self.assertEqual(self.db.get_station("WS_M").location, "Murcia")
        self.assertEqual(self.store.load()["location"], "Murcia")
        self.assertEqual(self.monitor.status()["location"], "Murcia")
        self.assertEqual(self.monitor._central_session, session, "a location change must not reconnect")
        self.assertEqual(self.state.status_of("WS_M"), StationStatus.AVAILABLE)
        self.assertFalse(self.monitor.update_location("  ")["ok"])

    def test_terminal_menu_asks_for_the_location(self) -> None:
        answers = iter(["Valencia"])
        self.assertTrue(menu.execute_choice("1", self.monitor, lambda _prompt: next(answers)))
        self.assertEqual(self.store.load()["location"], "Valencia")


if __name__ == "__main__":
    unittest.main()
