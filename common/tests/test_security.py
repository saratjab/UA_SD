from __future__ import annotations

import unittest

from common import security
from common.security import SecurityConfigurationError, TLSSettings, tls_settings_from_env


class CredentialAndProofTests(unittest.TestCase):
    def setUp(self) -> None:
        self.credential = security.new_credential()
        self.salt = security.new_salt()
        self.verifier = security.derive_verifier(self.credential, self.salt, 1000)

    def test_credentials_and_nonces_are_random_and_long(self) -> None:
        self.assertNotEqual(security.new_credential(), security.new_credential())
        self.assertGreaterEqual(len(self.credential), 43)
        self.assertNotEqual(security.new_nonce(), security.new_nonce())

    def test_verifier_is_sha256_sized_and_does_not_contain_the_secret(self) -> None:
        self.assertEqual(len(self.verifier), 32)
        self.assertNotIn(self.credential.encode(), self.verifier)

    def test_proof_round_trip(self) -> None:
        proof = security.proof_from_credential(self.credential, security.b64e(self.salt), 1000, "WS_001", "n1")
        self.assertTrue(security.verify_proof(self.verifier, "WS_001", "n1", proof))

    def test_proof_is_bound_to_nonce_station_and_credential(self) -> None:
        proof = security.compute_proof(self.verifier, "WS_001", "n1")
        self.assertFalse(security.verify_proof(self.verifier, "WS_001", "n2", proof))
        self.assertFalse(security.verify_proof(self.verifier, "WS_002", "n1", proof))
        other = security.derive_verifier("another secret", self.salt, 1000)
        self.assertFalse(security.verify_proof(other, "WS_001", "n1", proof))
        self.assertFalse(security.verify_proof(self.verifier, "WS_001", "n1", None))

    def test_credential_matches(self) -> None:
        self.assertTrue(security.credential_matches(self.credential, self.salt, self.verifier, 1000))
        self.assertFalse(security.credential_matches("wrong", self.salt, self.verifier, 1000))
        self.assertFalse(security.credential_matches("", self.salt, self.verifier, 1000))
        self.assertFalse(security.credential_matches(None, self.salt, self.verifier, 1000))

    def test_too_few_iterations_are_refused(self) -> None:
        with self.assertRaises(ValueError):
            security.derive_verifier("x", self.salt, 10)

    def test_input_validation(self) -> None:
        self.assertTrue(security.valid_ws_id("WS_001-a"))
        for bad in ("", "WS 1", "x" * 65, "WS'1", None, 5):
            self.assertFalse(security.valid_ws_id(bad))
        self.assertEqual(security.clean_location("  Alicante "), "Alicante")
        for bad in ("", "  ", "a\nb", "x" * 129, None):
            self.assertIsNone(security.clean_location(bad))


class TLSSettingsTests(unittest.TestCase):
    def test_tls_is_required_by_default(self) -> None:
        settings = tls_settings_from_env({})
        self.assertTrue(settings.require)
        with self.assertRaisesRegex(SecurityConfigurationError, "TLS is required"):
            security.server_tls_context(settings)
        with self.assertRaisesRegex(SecurityConfigurationError, "TLS is required"):
            security.client_tls_context(settings)

    def test_tls_can_be_disabled_explicitly_for_development(self) -> None:
        settings = tls_settings_from_env({"WM_REQUIRE_TLS": "false"})
        self.assertIsNone(security.server_tls_context(settings))
        self.assertIsNone(security.client_tls_context(settings))

    def test_pem_and_location_for_the_same_item_conflict(self) -> None:
        with self.assertRaisesRegex(SecurityConfigurationError, "only one"):
            tls_settings_from_env({"WM_CA_PEM": "x", "WM_CA_LOCATION": "/ca.crt"})

    def test_certificate_without_key_is_an_error(self) -> None:
        with self.assertRaisesRegex(SecurityConfigurationError, "both"):
            security.server_tls_context(TLSSettings(require=False, cert_location="/server.crt"))

    def test_invalid_boolean(self) -> None:
        with self.assertRaises(SecurityConfigurationError):
            tls_settings_from_env({"WM_REQUIRE_TLS": "maybe"})


if __name__ == "__main__":
    unittest.main()
