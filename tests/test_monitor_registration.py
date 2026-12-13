from __future__ import annotations

import stat
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from common.event_panel import reset_feed
from WM_Central.database import Database
from WM_Central.models import StationStatus
from WM_Central.socket_server import CentralSocketServer
from WM_Central.state_manager import StateManager
from WM_Registry.registry_api import RegistryServer
from common.security_settings import SecuritySettings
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
        self.settings = SecuritySettings(Path(tmp.name) / "security.json", environ={})
        self.registry = RegistryServer("127.0.0.1", 0, self.db, enrollment_token=TOKEN,
                                       ssl_context=server_context(), iterations=1000, settings=self.settings)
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
                                    credential_provider=lambda: self.store.token("WS_M"))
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

    def register_and_authenticate(self, **kwargs) -> dict:
        result = self.monitor.registry_register(**kwargs)
        self.assertTrue(result["ok"], result)
        self.assertFalse(result["authenticated"], "Register only gets the token; Authenticate is a separate step")
        self.assertTrue(self.monitor.authenticate_now()["authenticated"])
        return result

    def restarted_monitor(self, **config_changes) -> tuple[WateringStationMonitor, CentralClient]:
        config = MonitorConfig(ws_id="WS_M", central_host="127.0.0.1", central_port=self.central.port,
                               engine_host="127.0.0.1", engine_port=0, engine_hello_timeout=0.2,
                               health_interval=0.05, health_timeout=0.2, location="Alicante", **config_changes)
        store = CredentialStore(self.store.path)
        client = CentralClient("127.0.0.1", self.central.port, "WS_M", "Alicante", ssl_context=client_context(),
                               credential_provider=lambda: store.token("WS_M"))
        self.addCleanup(client.close)
        monitor = WateringStationMonitor(
            config, client, MagicMock(),
            registry_client=RegistryClient(f"https://127.0.0.1:{self.registry.port}", client_context(), timeout=5),
            credential_store=store, enrollment_token=TOKEN)
        return monitor, client

    def test_registered_station_waits_for_login_after_a_restart(self) -> None:
        self.register_and_authenticate()
        self.assertTrue(self.monitor.registration_status()["logged_in"])
        self.client.close()
        monitor, client = self.restarted_monitor()
        status = monitor.registration_status()
        self.assertTrue(status["registered"])
        self.assertFalse(status["logged_in"], "the console must open on the Log in screen")
        self.assertFalse(monitor._ensure_central_registration())
        self.assertIsNone(client.sock, "no connection to WM_Central before Login")
        self.assertTrue(monitor.authenticate_now()["authenticated"])
        self.assertTrue(monitor.registration_status()["logged_in"])
        self.assertEqual(self.state.status_of("WS_M"), StationStatus.AVAILABLE)

    def test_auto_login_connects_a_registered_station_at_start_up(self) -> None:
        self.register_and_authenticate()
        self.client.close()
        monitor, _client = self.restarted_monitor(auto_login=True)
        self.assertTrue(monitor.registration_status()["logged_in"])
        self.assertTrue(monitor._ensure_central_registration())

    def test_new_registration_lands_on_login_not_the_dashboard(self) -> None:
        self.assertTrue(self.monitor.registry_register()["ok"])
        status = self.monitor.registration_status()
        self.assertTrue(status["registered"])
        self.assertFalse(status["logged_in"])

    def test_logout_closes_the_session_until_the_next_login(self) -> None:
        self.register_and_authenticate()
        result = self.monitor.logout()
        self.assertEqual({k: result[k] for k in ("ok", "logged_in")}, {"ok": True, "logged_in": False})
        status = self.monitor.registration_status()
        self.assertTrue(status["registered"], "logging out keeps the registration")
        self.assertFalse(status["logged_in"])
        self.assertIsNone(self.client.sock)
        self.assertFalse(self.monitor._ensure_central_registration(), "no automatic reconnect after logout")
        self.assertIsNone(self.client.sock)
        self.assertTrue(self.monitor.authenticate_now()["authenticated"])
        self.assertTrue(self.monitor.registration_status()["logged_in"])

    def test_menu_option_6_logs_out(self) -> None:
        self.register_and_authenticate()
        self.assertTrue(menu.execute_choice("6", self.monitor))
        self.assertFalse(self.monitor.registration_status()["logged_in"])

    def test_register_authenticate_and_unregister(self) -> None:
        result = self.monitor.registry_register()
        self.assertEqual({k: result[k] for k in ("ok", "registered", "location", "authenticated")},
                         {"ok": True, "registered": True, "location": "Alicante", "authenticated": False})
        self.assertEqual(result["token"]["state"], "VALID")
        self.assertFalse(self.monitor._ensure_central_registration(), "waits for the operator to authenticate")
        self.assertTrue(self.monitor.authenticate_now()["authenticated"])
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
        self.register_and_authenticate()
        first = self.store.credential("WS_M")
        self.monitor.registry_unregister()
        self.register_and_authenticate()
        self.assertNotEqual(first, self.store.credential("WS_M"))

    def test_stale_credential_file_after_registration_does_not_cause_bad_proof(self) -> None:
        self.register_and_authenticate()
        old = self.store.path.read_text()
        self.monitor.registry_unregister()
        self.monitor.registry_register()
        self.store.path.write_text(old)  
        self.assertTrue(self.monitor.authenticate_now()["authenticated"])
        self.assertNotIn("bad_proof", self.audit_reasons())

    def test_credential_store_reads_the_file_when_this_process_has_not_saved_it(self) -> None:
        self.register_and_authenticate()
        fresh = CredentialStore(self.store.path)
        self.assertEqual(fresh.token("WS_M"), self.store.token("WS_M"))
        self.assertEqual(fresh.credential("WS_M"), self.store.credential("WS_M"))
        fresh.delete()
        self.assertIsNone(fresh.load())

    def test_rejected_credential_blocks_until_the_menu_is_used(self) -> None:
        self.register_and_authenticate()
        self.client.close()
        self.store.save({**self.store.load(), "token": "tampered"})
        self.assertFalse(self.monitor._ensure_central_registration())
        self.assertEqual(self.client.last_auth_failure, "bad_proof")
        self.assertTrue(self.monitor._awaiting_registration())

    def test_restore_keys_takes_the_station_offline_until_it_authenticates_explicitly(self) -> None:
        self.register_and_authenticate()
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
        self.register_and_authenticate()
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
        self.assertEqual({k: result[k] for k in ("ok", "registered", "location", "authenticated")},
                         {"ok": True, "registered": True, "location": "Elche Park", "authenticated": False})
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
        self.register_and_authenticate()
        session = self.monitor._central_session
        result = self.monitor.update_location("Murcia")
        self.assertEqual({k: result[k] for k in ("ok", "registered", "location", "authenticated")},
                         {"ok": True, "registered": True, "location": "Murcia", "authenticated": True})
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



    def audit_reasons(self) -> list:
        return [e["details"].get("reason") for e in self.db.audit.query(limit=50, action="AUTH_FAILED")]

    def test_register_then_authenticate_within_the_token_lifetime_succeeds(self) -> None:
        self.settings.set_token_ttl(5)
        result = self.monitor.registry_register()
        self.assertEqual(result["token"]["ttl_seconds"], 5)
        self.assertTrue(self.monitor.authenticate_now()["authenticated"])
        self.assertEqual(self.state.status_of("WS_M"), StationStatus.AVAILABLE)

    def test_authenticating_after_the_token_expired_is_refused_by_central(self) -> None:
        self.settings.set_token_ttl(1)
        self.monitor.registry_register()
        time.sleep(1.3)
        self.assertEqual(self.monitor.registration_status()["token"]["state"], "EXPIRED")
        result = self.monitor.authenticate_now()
        self.assertFalse(result["authenticated"])
        self.assertEqual(result["reason"], "token_expired")
        self.assertIn("token has expired", result["error"])
        self.assertIn("token_expired", self.audit_reasons(), "Central must audit the refusal")
        self.assertEqual(self.state.status_of("WS_M"), StationStatus.DISCONNECTED)
        self.assertFalse(self.monitor._ensure_central_registration(), "no silent retry after a refusal")
        self.assertTrue(self.monitor.get_new_token()["ok"])
        self.assertTrue(self.monitor.authenticate_now()["authenticated"])

    def test_manual_authenticate_never_renews_an_expired_token(self) -> None:
        self.settings.set_token_ttl(1)
        self.register_and_authenticate()
        self.client.close()
        time.sleep(1.3)
        token_before = self.store.token("WS_M")
        self.assertFalse(self.monitor.authenticate_now()["authenticated"])
        self.assertEqual(self.store.token("WS_M"), token_before)

    def test_automatic_reconnection_renews_an_expired_token(self) -> None:
        self.settings.set_token_ttl(1)
        self.register_and_authenticate()
        token_before = self.store.token("WS_M")
        self.client.close()
        time.sleep(1.3)
        self.assertTrue(self.monitor._ensure_central_registration())
        self.assertNotEqual(self.store.token("WS_M"), token_before)

    def test_automatic_reconnection_without_auto_renew_is_refused(self) -> None:
        self.settings.set_token_ttl(1)
        self.register_and_authenticate()
        self.monitor.auto_renew_token = False
        self.client.close()
        time.sleep(1.3)
        self.assertFalse(self.monitor._ensure_central_registration())
        self.assertEqual(self.client.last_auth_failure, "token_expired")

    def test_session_survives_token_expiry(self) -> None:
        self.settings.set_token_ttl(1)
        self.register_and_authenticate()
        time.sleep(1.3)
        self.assertTrue(self.monitor._ensure_central_registration(), "the token gates authentication only")

    def test_token_ttl_change_applies_without_restart(self) -> None:
        self.settings.set_token_ttl(1)
        self.monitor.registry_register()
        self.settings.set_token_ttl(7)
        self.assertEqual(self.monitor.get_new_token()["token"]["ttl_seconds"], 7)

    def test_authenticate_when_unregistered_is_denied_by_central(self) -> None:
        result = self.monitor.authenticate_now()
        self.assertFalse(result["authenticated"])
        self.assertEqual(result["reason"], "not_registered")
        self.assertIn("not registered", result["error"])
        self.assertIn("not_registered", self.audit_reasons())

    def test_menu_option_5_gets_a_new_token(self) -> None:
        self.monitor.registry_register()
        first = self.store.token("WS_M")
        self.assertTrue(menu.execute_choice("5", self.monitor))
        self.assertNotEqual(first, self.store.token("WS_M"))


if __name__ == "__main__":
    unittest.main()
