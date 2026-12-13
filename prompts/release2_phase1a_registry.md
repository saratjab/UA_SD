# Release 2, phase 1a: WM_Registry, PKI/TLS and challenge-response authentication

## Prompt

> Release 2 extends Release 1 and is defined in the attached Release 2 specification, together with the course security material. Study both before implementing anything. The release is delivered in phases: (1a) WM_Registry, PKI/TLS and authentication; (1b) per-station encryption; (1c) audit log; (2) API_Central and the Front; (3) the WM_W weather office. Implement phase 1a:
>
> 1. Create WM_Registry, a REST API over HTTPS (`PUT`, `GET` and `DELETE /v1/stations/{ws_id}`, plus `/v1/health`) through which a watering station registers with an enrollment token (`REGISTRY_ENROLLMENT_TOKEN`) and receives its credential. Run it inside Central's process so that both share the SQLite database on Railway, and allow it to run standalone as well.
> 2. Set up our own PKI: a script that creates a CA and a server certificate. Protect the station socket and WM_Registry with TLS; clients must trust only our CA and verify the host name.
> 3. Replace the Release 1 `REGISTER_WS` enrolment with nonce-based challenge-response authentication (`AUTH_HELLO` → `AUTH_CHALLENGE` → `AUTH_RESPONSE` → `AUTH_OK` / `AUTH_FAIL`) using HMAC-SHA256 proofs, so that the credential never travels and a captured proof cannot be replayed. Store only a PBKDF2-HMAC-SHA256 verifier.
> 4. Apply fail-safe defaults: reject unregistered stations, require TLS by default (`WM_REQUIRE_TLS`), validate `ws_id` and location strictly, and use parameterised SQL only.
> 5. Reuse the security already in place: Kafka SASL_SSL remains as defence in depth and `CENTRAL_ADMIN_TOKEN` is unchanged. Follow the existing secrets convention: PEM content in environment variables on Railway, file paths locally.
> 6. Update the Monitor: TLS client, HMAC proof, a registry client that stores the credential with 0600 permissions, a registration menu with matching console actions, and waiting while unregistered instead of exiting.
> 7. Update the Dockerfile, the Compose files and the README, and add tests for every new component.
>
