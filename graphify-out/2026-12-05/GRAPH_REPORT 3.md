# Graph Report - UA_SD  (2026-12-05)

## Corpus Check
- 141 files · ~105,956 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 11 file(s) not represented in the graph (top: (none) 5, .example 2, .properties 2)

## Summary
- 2613 nodes · 7539 edges · 145 communities (96 shown, 49 thin omitted)
- Extraction: 85% EXTRACTED · 15% INFERRED · 0% AMBIGUOUS · INFERRED: 1110 edges (avg confidence: 0.88)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `f8c9cb33`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- WaterManagement
- EngineKafkaService
- StateManagerTests
- test_socket_server.py
- feed
- database.py
- FieldOperator
- environment
- CentralClient
- WateringStationMonitor
- services
- KafkaTopicInitTests
- envelope
- show_event
- Detailed Implementation Prompt — WM_WS_M
- kafka-railway-listeners.sh
- IrrigationRecord
- WateringStationEngine
- KafkaPublisher
- VerifyKafkaCertificate.java
- StateManager
- project_context_and_monitor_impl.md
- AuditLog
- .enroll
- monitor
- ConsoleServer
- parse_args
- Task: Connect WM_Central and WM_FO Through Kafka
- CentralAdminApiTests
- create_frame
- api_central.py
- FakeConsumer
- Task: Implement the Field Operator (WM_FO)
- prompts/README.md
- B. Core functionality
- message_crypto.py
- kafka_security_config
- SolenoidValve
- IrrigationController
- .test_authenticated_tls_publish_consume_and_invalid_credentials
- StateManager
- _handler_type
- OneMessage
- Task: Complete the Kafka Irrigation Lifecycle
- FieldOperatorInteractiveTests
- protocol.py
- EventFeed
- kafka-init-topics.sh
- WM_WS_E.py
- feed
- RegistryApiTests
- parse_request_lines
- deliver
- central.js
- threading
- receive_message
- services
- environment
- LogConsumer
- setup-railway-local.sh
- ApiCentralTests
- ws1-monitor
- load_requests
- Release 2, phase 2: progress and handoff
- WM_FO.py
- security.py
- fo.js
- derive_verifier
- environment
- test_audit_log.py
- central
- ws1-engine
- ws2-engine
- fo
- RecordMessage
- kafka-init
- context
- .entries
- CentralSocketServer
- server.js
- test_fo_kafka_client.py
- OneMessageConsumer
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- admin_client.py
- ._apply_central_link
- monitor.js
- RealKafkaPartitioningTests
- WaterManagement (SD 26/27) - notes for Claude Code
- Database
- RecordingPublisher
- WaterManagement Release 2 — Deployment and test runbook
- IrrigationTests
- EngineServer
- volumes
- CentralAdminServer
- EventPanelServer
- _handler_type
- app.js
- _RegistryHTTPServer
- DatabaseKeyring
- front
- Release 2: progress and handoff
- package.json
- ApiError
- FakeProducer
- SingleStationKeyring
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- fo
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- OneMessage
- FakeProducer
- SchemaTests
- FailureLimiter
- .test_contract_shapes
- gen_certs.sh
- AuditedAdminAndRegistryTests
- _file_mode
- Release 1 resilience fixes after the assessment (Claude Code)
- .start
- .test_menu_starts_a_second_station_while_the_first_irrigation_runs
- x-app-defaults
- engine
- environment
- volumes
- FieldOperatorTrackerTests
- Any
- ConsoleServerTests
- Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- SocketFailureVisibilityTests
- ._accept_loop
- context
- .start_central_watchdog
- WaterManagement (SD 26/27) - notes for Claude Code
- _Closable
- FakeClock

## God Nodes (most connected - your core abstractions)
1. `envelope()` - 116 edges
2. `StateManager` - 101 edges
3. `Database` - 99 edges
4. `feed()` - 82 edges
5. `FieldOperator` - 74 edges
6. `CentralKafkaService` - 73 edges
7. `WateringStationEngine` - 72 edges
8. `EngineKafkaService` - 64 edges
9. `IrrigationController` - 61 edges
10. `FlowMeter` - 56 edges

## Surprising Connections (you probably didn't know these)
- `What was implemented` --references--> `AuditLog`  [INFERRED]
  prompts/release2_phase1c_audit 2.md → WM_Central/audit.py
- `What was implemented` --references--> `AuditLog`  [INFERRED]
  prompts/release2_phase1c_audit.md → WM_Central/audit.py
- `Core functionality (3 pts)` --references--> `effective_status()`  [INFERRED]
  TEST_SCENARIOS.md → WM_Central/state_manager.py
- `Architecture as it stands` --references--> `StateManager`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS 2.md → WM_Central/state_manager.py
- `Architecture as it stands` --references--> `StateManager`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS.md → WM_Central/state_manager.py

## Import Cycles
- 2-file cycle: `WM_Central/admin_api.py -> WM_Central/api_central.py -> WM_Central/admin_api.py`

## Communities (145 total, 49 thin omitted)

### Community 0 - "WaterManagement"
Cohesion: 0.11
Nodes (18): Configuration and implementation entry points, Functional checks, One-time setup on each PC, Open Central's web console, Release 2: API_Central and the Front (phase 2), Release 2 security: WM_Registry and TLS, Release 2 variables on Railway (Central service), Repository layout (+10 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.12
Nodes (4): EngineKafkaTests, FakePublisher, _command_age_seconds(), EngineKafkaService

### Community 2 - "StateManagerTests"
Cohesion: 0.16
Nodes (4): CommandOutcome, DisconnectOutcome, FaultOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.15
Nodes (11): auth_hello_message(), auth_response_message(), fault_resolved_message(), proof_from_credential(), authenticate_socket(), wait_until(), DisconnectTests, FaultTests (+3 more)

### Community 4 - "feed"
Cohesion: 0.30
Nodes (6): feed(), auth_fail_message(), fault_ack_message(), nack_message(), Actor, MonitorConnection

### Community 5 - "database.py"
Cohesion: 0.21
Nodes (12): utc_timestamp(), Configuration reference (new in phase 2), Configuration reference (new in phase 2), AdminState, DenyReason, EndReason, IrrigationStatus, StationStatus (+4 more)

### Community 6 - "FieldOperator"
Cohesion: 0.15
Nodes (9): encode(), FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), submit(), FieldOperator, _interactive_loop() (+1 more)

### Community 7 - "environment"
Cohesion: 0.04
Nodes (47): kafka, KAFKA_ADVERTISED_LISTENERS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME (+39 more)

### Community 8 - "CentralClient"
Cohesion: 0.15
Nodes (4): ConnectionClosedError, CentralClientTests, HeartbeatClientTests, CentralClient

### Community 9 - "WateringStationMonitor"
Cohesion: 0.05
Nodes (15): Bug fixed along the way (from phase 1a), Bug fixed along the way (from phase 1a), Phase 2: API_Central and Front, MonitorOutageLogTests, MonitorStatusTests, MonitorFeedTests, FakeCentralClient, MonitorTests (+7 more)

### Community 10 - "services"
Cohesion: 0.10
Nodes (33): create_host_path, depends_on, profiles, volumes, volumes, depends_on, profiles, volumes (+25 more)

### Community 12 - "envelope"
Cohesion: 0.06
Nodes (15): describe(), decode(), envelope(), message_key(), MessageValidationError, validate(), KafkaContractTests, CentralKafkaService (+7 more)

### Community 13 - "show_event"
Cohesion: 0.53
Nodes (3): _n(), _print(), show_event()

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.17
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 16 - "IrrigationRecord"
Cohesion: 0.14
Nodes (7): _fault(), _irrigation(), _operator(), utc_now(), Fault, IrrigationRecord, Operator

### Community 17 - "WateringStationEngine"
Cohesion: 0.12
Nodes (4): RealKafkaLifecycleTests, engine_config(), EngineTests, WateringStationEngine

### Community 20 - "StateManager"
Cohesion: 0.11
Nodes (4): StationCredential, RegisterOutcome, StateManager, test_restores_latest_persisted_volume_per_station()

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 23 - "AuditLog"
Cohesion: 0.26
Nodes (4): AuditLog, _canonical(), _hash(), _now()

### Community 26 - "monitor"
Cohesion: 0.20
Nodes (10): REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, command, environment, image, init, ports (+2 more)

### Community 28 - "ConsoleServer"
Cohesion: 0.26
Nodes (9): events_payload(), _dispatch(), do_GET(), do_POST(), _json(), _read_json(), _send(), _stream() (+1 more)

### Community 29 - "parse_args"
Cohesion: 0.36
Nodes (4): FieldOperatorConfigTests, build_parser(), FieldOperatorConfig, parse_args()

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.25
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 32 - "create_frame"
Cohesion: 0.09
Nodes (14): calculate_lrc(), create_frame(), fault_message(), health_check_message(), InvalidLRCError, MalformedFrameError, parse_frame(), ProtocolError (+6 more)

### Community 33 - "api_central.py"
Cohesion: 0.31
Nodes (16): valid_ws_id(), _actor(), _audit_denied(), _bearer(), _events(), _get(), handle(), _idempotency_key() (+8 more)

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.25
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "prompts/README.md"
Cohesion: 0.29
Nodes (4): How these prompts were prepared, Prompt files, Suggested reading order, WaterManagement Development Prompts

### Community 37 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 38 - "message_crypto.py"
Cohesion: 0.06
Nodes (24): _aad(), encryption_required(), is_sealed(), Keyring, MessageCipher, must_seal(), new_station_key(), NoStationKey (+16 more)

### Community 39 - "kafka_security_config"
Cohesion: 0.25
Nodes (3): kafka_security_config(), KafkaConfigurationError, KafkaWorkerTests

### Community 40 - "SolenoidValve"
Cohesion: 0.17
Nodes (9): EngineControlsTests, EngineFeedTests, names(), PanelOptionTests, build_parser(), EngineConfig, parse_args(), IrrigationState (+1 more)

### Community 41 - "IrrigationController"
Cohesion: 0.15
Nodes (7): IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, IrrigationResult, IrrigationTelemetry

### Community 43 - "StateManager"
Cohesion: 0.09
Nodes (17): StationView, _audit_menu(), control_loop(), execute_control_line(), execute_menu_choice(), format_station_table(), log_station_table(), monitor_loop() (+9 more)

### Community 44 - "_handler_type"
Cohesion: 0.36
Nodes (12): security_headers(), _handler_type(), _bearer(), _checked_path(), do_DELETE(), do_GET(), do_POST(), do_PUT() (+4 more)

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.12
Nodes (9): FieldOperatorInteractiveTests, start(), close_worker(), enter_q(), poll_once(), start(), start(), start() (+1 more)

### Community 48 - "protocol.py"
Cohesion: 0.19
Nodes (4): wait_until(), build_parser(), MonitorConfig, parse_args()

### Community 49 - "EventFeed"
Cohesion: 0.16
Nodes (5): EventFeed, EventFeedTests, LiveStreamTests, parse_messages(), run_stream()

### Community 51 - "WM_WS_E.py"
Cohesion: 0.14
Nodes (7): ControlRefused, StationControls, failure(), start(), start_command_thread(), command_loop(), run()

### Community 52 - "feed"
Cohesion: 0.13
Nodes (3): FileRunTests, FileRun, run_file()

### Community 54 - "parse_request_lines"
Cohesion: 0.21
Nodes (9): ParseRequestLinesTests, _mode(), _now(), request_wait(), FileRequest, parse_request_lines(), read_request_file(), SkippedLine (+1 more)

### Community 55 - "deliver"
Cohesion: 0.15
Nodes (8): call(), deliver(), FieldOperatorConsoleTests, answer(), RecordingPublisher, FileRunRouteTests, run(), wait_until()

### Community 56 - "central.js"
Cohesion: 0.14
Nodes (26): applyState(), auditDetails(), bulk(), changed(), confirmBlock(), control(), eligible(), humanError() (+18 more)

### Community 58 - "threading"
Cohesion: 0.16
Nodes (6): _validate_ca_trust(), configure_logging(), execute_choice(), menu_loop(), start_menu(), configure_logging()

### Community 59 - "receive_message"
Cohesion: 0.10
Nodes (20): auth_challenge_message(), auth_ok_message(), heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), receive_frame(), receive_message(), recv_exact() (+12 more)

### Community 60 - "services"
Cohesion: 0.10
Nodes (20): hostname, image, networks, ports, restart, volumes, name, networks (+12 more)

### Community 61 - "environment"
Cohesion: 0.18
Nodes (26): environment, AUDIT_LOG_PATH, CENTRAL_ADMIN_HOST, CENTRAL_ADMIN_PORT, CENTRAL_ADMIN_REQUIRE_HTTPS, CENTRAL_ADMIN_TOKEN, CENTRAL_SOCKET_PORT, CENTRAL_TLS_CERT_LOCATION (+18 more)

### Community 65 - "ws1-monitor"
Cohesion: 0.09
Nodes (24): condition, central, REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, depends_on, ws1-monitor, ws2-monitor (+16 more)

### Community 66 - "load_requests"
Cohesion: 0.26
Nodes (4): RequestFileTests, load_requests(), _to_request(), _validate()

### Community 67 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.08
Nodes (21): Architecture as it stands, Decisions taken with the team, Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks, Operators "last seen", Release 2, phase 2: progress and handoff (+13 more)

### Community 68 - "WM_FO.py"
Cohesion: 0.09
Nodes (17): KafkaUnavailable, reported_ip(), start_console(), _ActiveRequests, run(), console_snapshot(), _FileRuns, _is_quit() (+9 more)

### Community 69 - "security.py"
Cohesion: 0.13
Nodes (18): clean_location(), client_tls_context(), parse_bool(), SecurityConfigurationError, server_tls_context(), tls_settings_from_env(), pair(), TLSSettings (+10 more)

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - "derive_verifier"
Cohesion: 0.15
Nodes (9): compute_proof(), credential_matches(), derive_verifier(), new_credential(), new_nonce(), new_salt(), verify_proof(), CredentialAndProofTests (+1 more)

### Community 72 - "environment"
Cohesion: 0.13
Nodes (15): KAFKA_ADVERTISED_LISTENERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME, KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, KAFKA_LISTENERS (+7 more)

### Community 73 - "test_audit_log.py"
Cohesion: 0.13
Nodes (9): reset_feed(), build_test_pki(), client_context(), openssl_available(), server_context(), RegistryClientTests, RegistryServer, RegistryClient (+1 more)

### Community 74 - "central"
Cohesion: 0.12
Nodes (20): command, container_name, depends_on, healthcheck, image, init, networks, ports (+12 more)

### Community 75 - "ws1-engine"
Cohesion: 0.15
Nodes (13): ws1-monitor, ws1-engine, command, depends_on, image, init, networks, ports (+5 more)

### Community 76 - "ws2-engine"
Cohesion: 0.15
Nodes (13): ws2-monitor, ws2-engine, command, depends_on, image, init, networks, ports (+5 more)

### Community 77 - "fo"
Cohesion: 0.17
Nodes (11): KAFKA_SSL_CA_LOCATION, command, entrypoint, environment, ports, networks, watermanagement, services (+3 more)

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.19
Nodes (15): context, dockerfile, build, build, build, build, build, build (+7 more)

### Community 81 - ".entries"
Cohesion: 0.16
Nodes (5): AuditedAdminAndRegistryTests, AuditedSocketTests, AuditStoreTests, AuditTestCase, _wait()

### Community 83 - "server.js"
Cohesion: 0.07
Nodes (22): add(), category(), connect(), dispatch(), matches(), stop(), createFrontServer(), proxy() (+14 more)

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.21
Nodes (3): FieldOperatorCentralLivenessTests, Publisher, CentralUnavailable

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 88 - "admin_client.py"
Cohesion: 0.17
Nodes (7): format_status_response(), AdminClientError, CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu()

### Community 89 - "._apply_central_link"
Cohesion: 0.29
Nodes (3): EngineOutageLogTests, events(), _utc_now()

### Community 90 - "monitor.js"
Cohesion: 0.60
Nodes (3): banner(), kv(), render()

### Community 93 - "Database"
Cohesion: 0.10
Nodes (9): Connection, StationKeyDatabaseTests, Database, _station(), RegistrationResult, RegistryResult, Station, main() (+1 more)

### Community 95 - "WaterManagement Release 2 — Deployment and test runbook"
Cohesion: 0.12
Nodes (16): 0. What runs where, 2. One-time PKI (one person, one PC), 3.1 Variables, 3.2 Networking (Settings → Networking), 3.3 Exposing the Registry, 3.4 Deploy and check the logs, 3. Railway: Central service (Central + Registry + API_Central), 4. Railway: Front service (new) (+8 more)

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "CentralAdminServer"
Cohesion: 0.24
Nodes (13): Design, API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), AdminConflict, _audit_rows(), CentralAdminServer, _console_state(), _execute_command() (+5 more)

### Community 100 - "EventPanelServer"
Cohesion: 0.17
Nodes (6): EventPanelServer, do_GET(), _reply(), render_panel(), start_panel(), PanelPageTests

### Community 101 - "_handler_type"
Cohesion: 0.22
Nodes (20): parse_after(), _handler_type(), _actor(), _api(), _audit_command(), _authorize(), _client_ip(), do_DELETE() (+12 more)

### Community 102 - "app.js"
Cohesion: 0.35
Nodes (14): api(), describeDetails(), el(), loop(), refresh(), renderEvents(), renderIrrigations(), renderOperators() (+6 more)

### Community 105 - "front"
Cohesion: 0.17
Nodes (12): API_CENTRAL_URL, API_READ_TOKEN, PORT, container_name, environment, image, init, networks (+4 more)

### Community 106 - "Release 2: progress and handoff"
Cohesion: 0.22
Nodes (7): Architecture as it stands, Configuration reference (new in Release 2), Main files added or changed, Open items / risks, Phase 1c: audit log, Release 2: progress and handoff, Status

### Community 107 - "package.json"
Cohesion: 0.17
Nodes (11): description, engines, node, main, name, private, scripts, start (+3 more)

### Community 108 - "ApiError"
Cohesion: 0.13
Nodes (12): refuse(), ApiError, optional_positive_int(), optional_positive_number(), require_str(), sse(), console_routes(), cancel_file() (+4 more)

### Community 112 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 113 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 114 - "fo"
Cohesion: 0.22
Nodes (9): command, entrypoint, image, init, networks, ports, profiles, restart (+1 more)

### Community 115 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 116 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.29
Nodes (6): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification

### Community 121 - ".test_contract_shapes"
Cohesion: 0.40
Nodes (4): fault_nack_message(), register_ack_message(), register_nack_message(), BuilderTests

### Community 126 - "Release 1 resilience fixes after the assessment (Claude Code)"
Cohesion: 0.40
Nodes (4): Decisions taken with the team during planning, Prompt (as given by the team), Release 1 resilience fixes after the assessment (Claude Code), What was implemented

### Community 129 - "x-app-defaults"
Cohesion: 0.22
Nodes (8): services, volumes, engine-state, monitor-state, x-app-defaults, image, init, restart

### Community 130 - "engine"
Cohesion: 0.22
Nodes (9): command, depends_on, image, init, ports, restart, stdin_open, tty (+1 more)

### Community 131 - "environment"
Cohesion: 0.22
Nodes (9): environment, KAFKA_REQUIRE_SECURITY, KAFKA_SASL_MECHANISM, KAFKA_SASL_PASSWORD, KAFKA_SASL_USERNAME, KAFKA_SECURITY_PROTOCOL, KAFKA_SSL_CA_LOCATION, KAFKA_SSL_CA_PEM (+1 more)

### Community 132 - "volumes"
Cohesion: 0.39
Nodes (8): create_host_path, volumes, volumes, bind, read_only, source, target, type

### Community 135 - "ConsoleServerTests"
Cohesion: 0.17
Nodes (5): ConsoleServerTests, ApiRequest, ConsoleServer, origin_matches_host(), render_page()

### Community 136 - "Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)"
Cohesion: 0.40
Nodes (4): Output, Prompt (summary of the team's request), Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code), Security mapping (course slides)

### Community 137 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_TYPE`, `KAFKA_SSL_KEYSTORE_PASSWORD`, `KAFKA_SSL_KEY_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 740 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **49 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Database` connect `Database` to `StateManagerTests`, `database.py`, `message_crypto.py`, `security.py`, `SolenoidValve`, `test_audit_log.py`, `WateringStationMonitor`, `DatabaseKeyring`, `envelope`, `protocol.py`, `.entries`, `WateringStationEngine`, `CentralSocketServer`, `IrrigationRecord`, `StateManager`, `SchemaTests`, `AuditLog`, `threading`?**
  _High betweenness centrality (0.059) - this node is a cross-community bridge._
- **Are the 36 inferred relationships involving `StateManager` (e.g. with `Architecture as it stands` and `Architecture as it stands`) actually correct?**
  _`StateManager` has 36 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_TYPE` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `WaterManagement` be split into smaller, more focused modules?**
  _Cohesion score 0.10526315789473684 - nodes in this community are weakly interconnected._
- **Why does `feed()` connect `feed` to `EngineKafkaService`, `test_socket_server.py`, `database.py`, `FieldOperator`, `ConsoleServerTests`, `Any`, `CentralClient`, `WateringStationMonitor`, `envelope`, `WateringStationEngine`, `ConsoleServer`, `message_crypto.py`, `SolenoidValve`, `StateManager`, `protocol.py`, `EventFeed`, `feed`, `parse_request_lines`, `threading`, `.test_central_crash_during_irrigation_then_result_after_restart`, `._apply_central_link`, `EngineServer`, `CentralAdminServer`, `EventPanelServer`, `_handler_type`, `_RegistryHTTPServer`, `.put`, `SingleStationKeyring`?**
  _High betweenness centrality (0.052) - this node is a cross-community bridge._
- **Are the 22 inferred relationships involving `Database` (e.g. with `AuditTestCase` and `RealKafkaLifecycleTests`) actually correct?**
  _`Database` has 22 INFERRED edges - model-reasoned connections that need verification._
- **Should `EngineKafkaService` be split into smaller, more focused modules?**
  _Cohesion score 0.12272727272727273 - nodes in this community are weakly interconnected._