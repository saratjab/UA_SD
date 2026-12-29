# Graph Report - UA_SD  (2026-11-29)

## Corpus Check
- 125 files · ~93,802 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 9 file(s) not represented in the graph (top: (none) 3, .example 2, .properties 2)

## Summary
- 2510 nodes · 7085 edges · 146 communities (89 shown, 57 thin omitted)
- Extraction: 87% EXTRACTED · 13% INFERRED · 0% AMBIGUOUS · INFERRED: 933 edges (avg confidence: 0.87)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `11dd4de6`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- WaterManagement
- EngineKafkaService
- StateManagerTests
- test_socket_server.py
- MonitorConnection
- database.py
- FieldOperator
- Operator
- CentralClient
- WateringStationMonitor
- CentralSocketServer
- KafkaTopicInitTests
- envelope
- show_event
- Detailed Implementation Prompt — WM_WS_M
- kafka-railway-listeners.sh
- CentralKafkaService
- WateringStationEngine
- KafkaPublisher
- VerifyKafkaCertificate.java
- StateManager
- project_context_and_monitor_impl.md
- AuditLog
- StationTests
- monitor
- ConsoleServer
- parse_args
- Task: Connect WM_Central and WM_FO Through Kafka
- CentralAdminApiTests
- create_frame
- ProtocolTests
- FakeConsumer
- Task: Implement the Field Operator (WM_FO)
- prompts/README.md
- B. Core functionality
- message_crypto.py
- KafkaWorker
- test_component_consoles.py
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
- test_fo_file_runs.py
- deliver
- central.js
- web_console.py
- receive_message
- services
- environment
- LogConsumer
- setup-railway-local.sh
- CredentialStore
- ws1-monitor
- load_requests
- ._event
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
- main
- console.js
- healthcheck
- OneMessageConsumer
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- admin_client.py
- ._apply_central_link
- monitor.js
- kafka_security_config
- WaterManagement (SD 26/27) - notes for Claude Code
- Database
- RecordingPublisher
- .registry_register
- FieldOperator
- OutboxTests
- volumes
- CentralAdminServer
- EngineServer
- _handler_type
- .handle_activation_bytes
- SealingTests
- .restore_keys
- CentralRecoveryTests
- .perform_health_check
- .test_contract_shapes
- RegistryServer
- FakeCentralClient
- EndToEndKafkaEncryptionTests
- SingleStationKeyring
- WM_WS_E.py
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- describe
- ._handle_auth_response
- _enable_keepalive
- KafkaContractTests
- FakeProducer
- Keyring
- FailureLimiter
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- gen_certs.sh
- AuditedAdminAndRegistryTests
- SocketFailureVisibilityTests
- .start
- _RegistryHTTPServer
- x-app-defaults
- engine
- environment
- volumes
- FieldOperatorTrackerTests
- Any
- ConsoleServerTests
- volumes
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- start_command_thread
- SchemaTests
- context
- .start_central_watchdog
- RegistryError
- CentralUnavailable

## God Nodes (most connected - your core abstractions)
1. `envelope()` - 112 edges
2. `StateManager` - 91 edges
3. `Database` - 86 edges
4. `feed()` - 82 edges
5. `FieldOperator` - 72 edges
6. `WateringStationEngine` - 69 edges
7. `EngineKafkaService` - 61 edges
8. `CentralKafkaService` - 58 edges
9. `IrrigationController` - 58 edges
10. `FlowMeter` - 52 edges

## Surprising Connections (you probably didn't know these)
- `What was implemented` --references--> `AuditLog`  [INFERRED]
  prompts/release2_phase1c_audit.md → WM_Central/audit.py
- `Core functionality (3 pts)` --references--> `effective_status()`  [INFERRED]
  TEST_SCENARIOS.md → WM_Central/state_manager.py
- `What was implemented` --references--> `MessageCipher`  [INFERRED]
  prompts/release2_phase1b_encryption.md → common/message_crypto.py
- `What was implemented` --references--> `NoStationKey`  [INFERRED]
  prompts/release2_phase1b_encryption.md → common/message_crypto.py
- `What was implemented` --references--> `UndecryptableMessage`  [INFERRED]
  prompts/release2_phase1b_encryption.md → common/message_crypto.py

## Import Cycles
- None detected.

## Communities (146 total, 57 thin omitted)

### Community 0 - "WaterManagement"
Cohesion: 0.11
Nodes (17): Configuration and implementation entry points, Functional checks, One-time setup on each PC, Open Central's web console, Release 2 security: WM_Registry and TLS, Release 2 variables on Railway (Central service), Repository layout, Requirements (+9 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.18
Nodes (4): EngineKafkaTests, FakePublisher, EngineKafkaService, SolenoidValve

### Community 2 - "StateManagerTests"
Cohesion: 0.11
Nodes (4): CommandOutcome, DisconnectOutcome, FaultOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.10
Nodes (14): auth_hello_message(), auth_response_message(), fault_message(), fault_resolved_message(), b64d(), proof_from_credential(), authenticate_socket(), wait_until() (+6 more)

### Community 4 - "MonitorConnection"
Cohesion: 0.21
Nodes (5): fault_ack_message(), fault_nack_message(), nack_message(), Actor, MonitorConnection

### Community 5 - "database.py"
Cohesion: 0.13
Nodes (13): reset_feed(), AdminState, DenyReason, EndReason, IrrigationStatus, RegistrationResult, RegistryResult, StationStatus (+5 more)

### Community 6 - "FieldOperator"
Cohesion: 0.18
Nodes (5): encode(), FieldOperatorKafkaTests, Publisher, worker_factory(), publish()

### Community 8 - "CentralClient"
Cohesion: 0.09
Nodes (7): feed(), ConnectionClosedError, new_salt(), CentralClientTests, server(), HeartbeatClientTests, CentralClient

### Community 9 - "WateringStationMonitor"
Cohesion: 0.09
Nodes (6): MonitorOutageLogTests, MonitorRegistrationTests, _clock(), utc_timestamp(), WateringStationMonitor, main()

### Community 12 - "envelope"
Cohesion: 0.18
Nodes (3): envelope(), CentralKafkaTests, submit()

### Community 13 - "show_event"
Cohesion: 0.53
Nodes (3): _n(), _print(), show_event()

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.17
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 16 - "CentralKafkaService"
Cohesion: 0.10
Nodes (5): utc_timestamp(), CentralKafkaService, notify(), LatestTelemetry, _outbox_loop()

### Community 17 - "WateringStationEngine"
Cohesion: 0.12
Nodes (4): engine_config(), EngineTests, monitor(), WateringStationEngine

### Community 18 - "KafkaPublisher"
Cohesion: 0.14
Nodes (3): KafkaPublisher, report(), FakeProducer

### Community 20 - "StateManager"
Cohesion: 0.07
Nodes (5): StateManager, FakeClock, FakePublisher, Publisher, test_restores_latest_persisted_volume_per_station()

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 23 - "AuditLog"
Cohesion: 0.18
Nodes (4): AuditLog, _canonical(), _hash(), _now()

### Community 25 - "StationTests"
Cohesion: 0.08
Nodes (4): FaultTests, IrrigationTests, worker(), StationTests

### Community 26 - "monitor"
Cohesion: 0.20
Nodes (10): REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, command, environment, image, init, ports (+2 more)

### Community 28 - "ConsoleServer"
Cohesion: 0.16
Nodes (11): events_payload(), refuse(), ConsoleServer, _dispatch(), do_GET(), do_POST(), _json(), _read_json() (+3 more)

### Community 29 - "parse_args"
Cohesion: 0.36
Nodes (4): FieldOperatorConfigTests, build_parser(), FieldOperatorConfig, parse_args()

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.25
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 32 - "create_frame"
Cohesion: 0.13
Nodes (10): calculate_lrc(), create_frame(), InvalidLRCError, MalformedFrameError, parse_frame(), ProtocolError, register_ws_message(), FramingTests (+2 more)

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.25
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "prompts/README.md"
Cohesion: 0.17
Nodes (8): How these prompts were prepared, Prompt files, Suggested reading order, WaterManagement Development Prompts, Decisions taken with the team during planning, Prompt (as given by the team), Release 1 resilience fixes after the assessment (Claude Code), What was implemented

### Community 37 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 38 - "message_crypto.py"
Cohesion: 0.09
Nodes (15): decode(), message_key(), MessageValidationError, validate(), _aad(), is_sealed(), must_seal(), new_station_key() (+7 more)

### Community 40 - "test_component_consoles.py"
Cohesion: 0.12
Nodes (14): MonitorStatusTests, MonitorFeedTests, names(), PanelOptionTests, _fails(), Release2ConfigTests, wait_until(), build_parser() (+6 more)

### Community 41 - "IrrigationController"
Cohesion: 0.14
Nodes (8): EngineFeedTests, IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, IrrigationResult, IrrigationTelemetry

### Community 43 - "StateManager"
Cohesion: 0.08
Nodes (16): StationView, _audit_menu(), control_loop(), execute_control_line(), execute_menu_choice(), format_station_table(), log_station_table(), monitor_loop() (+8 more)

### Community 44 - "_handler_type"
Cohesion: 0.36
Nodes (12): security_headers(), _handler_type(), _bearer(), _checked_path(), do_DELETE(), do_GET(), do_POST(), do_PUT() (+4 more)

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.08
Nodes (11): FieldOperatorInteractiveTests, start(), request_available_stations(), close_worker(), enter_q(), poll_once(), start(), start() (+3 more)

### Community 49 - "EventFeed"
Cohesion: 0.10
Nodes (10): EventFeed, EventPanelServer, do_GET(), _reply(), render_panel(), start_panel(), EventFeedTests, PanelPageTests (+2 more)

### Community 51 - "WM_WS_E.py"
Cohesion: 0.16
Nodes (7): EngineControlsTests, ControlRefused, StationControls, failure(), guarded(), route(), start()

### Community 52 - "feed"
Cohesion: 0.13
Nodes (3): FileRunTests, FileRun, request_wait()

### Community 53 - "RegistryApiTests"
Cohesion: 0.17
Nodes (4): RegistryApiTests, RegistryClientTests, _json(), RegistryClient

### Community 54 - "test_fo_file_runs.py"
Cohesion: 0.16
Nodes (11): ParseRequestLinesTests, _mode(), _now(), FileRequest, load_requests(), parse_request_lines(), read_request_file(), SkippedLine (+3 more)

### Community 55 - "deliver"
Cohesion: 0.14
Nodes (8): call(), deliver(), FieldOperatorConsoleTests, answer(), RecordingPublisher, FileRunRouteTests, run(), wait_until()

### Community 56 - "central.js"
Cohesion: 0.14
Nodes (26): applyState(), auditDetails(), bulk(), changed(), confirmBlock(), control(), eligible(), humanError() (+18 more)

### Community 58 - "web_console.py"
Cohesion: 0.12
Nodes (14): ApiError, ApiRequest, optional_positive_int(), optional_positive_number(), origin_matches_host(), render_page(), require_str(), run_stream() (+6 more)

### Community 59 - "receive_message"
Cohesion: 0.10
Nodes (16): heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), receive_frame(), receive_message(), recv_exact(), send_message(), SocketTests (+8 more)

### Community 60 - "services"
Cohesion: 0.09
Nodes (22): command, entrypoint, image, init, networks, ports, profiles, restart (+14 more)

### Community 61 - "environment"
Cohesion: 0.18
Nodes (26): environment, AUDIT_LOG_PATH, CENTRAL_ADMIN_HOST, CENTRAL_ADMIN_PORT, CENTRAL_ADMIN_REQUIRE_HTTPS, CENTRAL_ADMIN_TOKEN, CENTRAL_SOCKET_PORT, CENTRAL_TLS_CERT_LOCATION (+18 more)

### Community 65 - "ws1-monitor"
Cohesion: 0.10
Nodes (23): condition, central, REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, ws1-monitor, ws2-monitor, command (+15 more)

### Community 68 - "WM_FO.py"
Cohesion: 0.13
Nodes (10): start_console(), _ActiveRequests, console_snapshot(), _FileRuns, main(), _poll_worker(), _quit_interactive(), _serve_console_only() (+2 more)

### Community 69 - "security.py"
Cohesion: 0.08
Nodes (17): client_tls_context(), parse_bool(), SecurityConfigurationError, server_tls_context(), tls_settings_from_env(), pair(), TLSSettings, TLSSettingsTests (+9 more)

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - "derive_verifier"
Cohesion: 0.14
Nodes (6): compute_proof(), credential_matches(), derive_verifier(), new_credential(), verify_proof(), CredentialAndProofTests

### Community 72 - "environment"
Cohesion: 0.13
Nodes (15): KAFKA_ADVERTISED_LISTENERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME, KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, KAFKA_LISTENERS (+7 more)

### Community 73 - "test_audit_log.py"
Cohesion: 0.15
Nodes (3): build_test_pki(), client_context(), openssl_available()

### Community 74 - "central"
Cohesion: 0.15
Nodes (13): command, container_name, depends_on, image, init, networks, ports, restart (+5 more)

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
Cohesion: 0.21
Nodes (14): context, dockerfile, build, build, build, build, build, build (+6 more)

### Community 81 - ".entries"
Cohesion: 0.19
Nodes (4): AuditedSocketTests, AuditStoreTests, AuditTestCase, _wait()

### Community 82 - "main"
Cohesion: 0.14
Nodes (4): RealKafkaLifecycleTests, WMWSIntegrationTests, main(), _poll_worker()

### Community 83 - "console.js"
Cohesion: 0.36
Nodes (5): add(), category(), connect(), dispatch(), matches()

### Community 84 - "healthcheck"
Cohesion: 0.48
Nodes (7): healthcheck, interval, retries, start_period, test, timeout, healthcheck

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.15
Nodes (3): FieldOperatorCentralLivenessTests, Publisher, run()

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 88 - "admin_client.py"
Cohesion: 0.20
Nodes (6): format_status_response(), CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu()

### Community 89 - "._apply_central_link"
Cohesion: 0.29
Nodes (3): EngineOutageLogTests, events(), _utc_now()

### Community 90 - "monitor.js"
Cohesion: 0.60
Nodes (3): banner(), kv(), render()

### Community 91 - "kafka_security_config"
Cohesion: 0.16
Nodes (5): kafka_security_config(), KafkaConfigurationError, KafkaUnavailable, _validate_ca_trust(), RealKafkaPartitioningTests

### Community 93 - "Database"
Cohesion: 0.07
Nodes (6): Database, _fault(), _irrigation(), utc_now(), Fault, IrrigationRecord

### Community 95 - ".registry_register"
Cohesion: 0.13
Nodes (6): clean_location(), valid_ws_id(), StationKeyDatabaseTests, _station(), Station, RegisterOutcome

### Community 96 - "FieldOperator"
Cohesion: 0.17
Nodes (4): FieldOperator, _interactive_loop(), _is_quit(), _submit_and_wait()

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "CentralAdminServer"
Cohesion: 0.22
Nodes (10): AdminConflict, _audit_rows(), CentralAdminServer, _console_state(), _execute_command(), _irrigation_row(), _irrigation_rows(), _overview() (+2 more)

### Community 101 - "_handler_type"
Cohesion: 0.24
Nodes (17): parse_after(), _handler_type(), _actor(), _audit_command(), _authorize(), _client_ip(), do_GET(), do_POST() (+9 more)

### Community 107 - ".test_contract_shapes"
Cohesion: 0.50
Nodes (3): register_ack_message(), register_nack_message(), BuilderTests

### Community 112 - "WM_WS_E.py"
Cohesion: 0.20
Nodes (6): encryption_required(), MessageCipher, reported_ip(), configure_logging(), main(), _poll_worker()

### Community 113 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 115 - "._handle_auth_response"
Cohesion: 0.15
Nodes (7): auth_challenge_message(), auth_fail_message(), auth_ok_message(), b64e(), new_nonce(), server(), StationCredential

### Community 121 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.40
Nodes (4): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)

### Community 123 - "AuditedAdminAndRegistryTests"
Cohesion: 0.23
Nodes (3): AuditedAdminAndRegistryTests, _Closable, _Publisher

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

### Community 136 - "volumes"
Cohesion: 0.29
Nodes (7): volumes, central-data, kafka-data, ws1-engine-state, ws1-monitor-state, ws2-engine-state, ws2-monitor-state

### Community 137 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 138 - "start_command_thread"
Cohesion: 0.40
Nodes (3): start_command_thread(), command_loop(), run()

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 792 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **57 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `StateManager` connect `StateManager` to `StateManagerTests`, `test_socket_server.py`, `MonitorConnection`, `database.py`, `Operator`, `WateringStationMonitor`, `CentralSocketServer`, `envelope`, `CentralKafkaService`, `CentralAdminApiTests`, `test_component_consoles.py`, `StateManager`, `protocol.py`, `RegistryApiTests`, `receive_message`, `test_audit_log.py`, `.entries`, `main`, `Database`, `.registry_register`, `.handle_activation_bytes`, `.restore_keys`, `CentralRecoveryTests`, `EndToEndKafkaEncryptionTests`, `._handle_auth_response`, `FailureLimiter`?**
  _High betweenness centrality (0.072) - this node is a cross-community bridge._
- **Are the 28 inferred relationships involving `StateManager` (e.g. with `AuditTestCase` and `RealKafkaLifecycleTests`) actually correct?**
  _`StateManager` has 28 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `WaterManagement` be split into smaller, more focused modules?**
  _Cohesion score 0.1111111111111111 - nodes in this community are weakly interconnected._
- **Why does `Database` connect `Database` to `database.py`, `security.py`, `Operator`, `test_component_consoles.py`, `test_audit_log.py`, `WateringStationMonitor`, `.restore_keys`, `SchemaTests`, `EndToEndKafkaEncryptionTests`, `CentralKafkaService`, `.entries`, `main`, `._handle_auth_response`, `StateManager`, `protocol.py`, `AuditLog`, `.registry_register`?**
  _High betweenness centrality (0.070) - this node is a cross-community bridge._
- **Are the 11 inferred relationships involving `Database` (e.g. with `AuditTestCase` and `RealKafkaLifecycleTests`) actually correct?**
  _`Database` has 11 INFERRED edges - model-reasoned connections that need verification._
- **Should `StateManagerTests` be split into smaller, more focused modules?**
  _Cohesion score 0.11149825783972125 - nodes in this community are weakly interconnected._