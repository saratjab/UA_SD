# Graph Report - UA_SD  (2026-12-06)

## Corpus Check
- 145 files · ~115,224 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 11 file(s) not represented in the graph (top: (none) 5, .example 2, .properties 2)

## Summary
- 2720 nodes · 7823 edges · 142 communities (101 shown, 41 thin omitted)
- Extraction: 86% EXTRACTED · 14% INFERRED · 0% AMBIGUOUS · INFERRED: 1121 edges (avg confidence: 0.88)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `c9e841da`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- WaterManagement
- EngineKafkaService
- StateManagerTests
- test_socket_server.py
- feed
- security.py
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
- EndToEndKafkaEncryptionTests
- WateringStationEngine
- .publish
- VerifyKafkaCertificate.java
- Any
- project_context_and_monitor_impl.md
- derive_verifier
- .enroll
- monitor
- .setUp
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
- _Publisher
- IrrigationController
- .test_authenticated_tls_publish_consume_and_invalid_credentials
- monitoring.py
- _irrigation
- OneMessage
- Task: Complete the Kafka Irrigation Lifecycle
- FieldOperatorInteractiveTests
- protocol.py
- EventFeed
- kafka-init-topics.sh
- StationControls
- feed
- RegistryApiTests
- ControlAndMonitoringTests
- deliver
- build_parser
- .flush_outbox
- receive_message
- services
- environment
- LogConsumer
- setup-railway-local.sh
- ApiCentralTests
- ws1-monitor
- load_requests
- Release 2, phase 2: progress and handoff
- security.py
- main
- fo.js
- main
- environment
- Database
- central
- ws1-engine
- ws2-engine
- fo
- _handler_type
- kafka-init
- context
- IrrigationTests
- connect_station
- server.js
- .test_contract_shapes
- OneMessageConsumer
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- audit_text.py
- start_control_menu
- monitor.js
- Release 2, phase 2: progress and handoff
- WaterManagement (SD 26/27) - notes for Claude Code
- ._one
- RecordingPublisher
- WaterManagement Release 2 — Deployment and test runbook
- RegistryServer
- EngineServer
- volumes
- CentralAdminServer
- .registry_register
- _handler_type
- app.js
- .initialize
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- front
- Release 2: progress and handoff
- package.json
- threading
- FakeProducer
- Release 2: Front, Central logs and Monitor registration fixes (Claude Code)
- SingleStationKeyring
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- fo
- AuditLog
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- .setUp
- Keyring
- FailureLimiter
- main
- gen_certs.sh
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- _RegistryHTTPServer
- Release 1 resilience fixes after the assessment (Claude Code)
- _BoundedHTTPServer
- RecordMessage
- x-app-defaults
- engine
- environment
- volumes
- FieldOperatorTrackerTests
- Any
- Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)
- Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)
- Release 2: irrigation logic fixes (Claude Code, 2026-12-06)
- SchemaTests
- context
- WaterManagement (SD 26/27) - notes for Claude Code
- RealKafkaPartitioningTests

## God Nodes (most connected - your core abstractions)
1. `envelope()` - 120 edges
2. `StateManager` - 97 edges
3. `Database` - 87 edges
4. `feed()` - 81 edges
5. `FieldOperator` - 78 edges
6. `WateringStationEngine` - 73 edges
7. `CentralKafkaService` - 69 edges
8. `EngineKafkaService` - 67 edges
9. `IrrigationController` - 63 edges
10. `FlowMeter` - 58 edges

## Surprising Connections (you probably didn't know these)
- `Notes for phase 3 (WM_W + weather hold)` --references--> `effective_status()`  [INFERRED]
  RELEASE2_PROGRESS.md → WM_Central/state_manager.py
- `Core functionality (3 pts)` --references--> `effective_status()`  [INFERRED]
  TEST_SCENARIOS.md → WM_Central/state_manager.py
- `Architecture as it stands` --references--> `StateManager`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS 2.md → WM_Central/state_manager.py
- `Architecture as it stands` --references--> `StateManager`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS.md → WM_Central/state_manager.py
- `What was changed` --references--> `actAll()`  [INFERRED]
  prompts/release2_central_bulk_actions.md → WM_Front/public/app.js

## Import Cycles
- 2-file cycle: `WM_Central/admin_api.py -> WM_Central/api_central.py -> WM_Central/admin_api.py`

## Communities (142 total, 41 thin omitted)

### Community 0 - "WaterManagement"
Cohesion: 0.11
Nodes (18): Central's domain (for the Front and the admin client), Configuration and implementation entry points, Functional checks, One-time setup on each PC, Release 2: API_Central and the Front (phase 2), Release 2 security: WM_Registry and TLS, Release 2 variables on Railway (Central service), Repository layout (+10 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.17
Nodes (3): EngineKafkaTests, FakePublisher, EngineKafkaService

### Community 2 - "StateManagerTests"
Cohesion: 0.17
Nodes (4): CommandOutcome, DisconnectOutcome, FaultOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.07
Nodes (20): auth_hello_message(), auth_response_message(), fault_message(), fault_resolved_message(), proof_from_credential(), AuditedAdminAndRegistryTests, AuditedSocketTests, AuditStoreTests (+12 more)

### Community 4 - "feed"
Cohesion: 0.18
Nodes (10): feed(), auth_fail_message(), fault_ack_message(), fault_nack_message(), nack_message(), Actor, CentralSocketServer, _enable_keepalive() (+2 more)

### Community 5 - "security.py"
Cohesion: 0.17
Nodes (15): Configuration reference (new in phase 2), Configuration reference (new in phase 2), AdminState, DenyReason, EndReason, IrrigationStatus, RegistrationResult, StationCredential (+7 more)

### Community 6 - "FieldOperator"
Cohesion: 0.11
Nodes (11): FieldOperatorFeedTests, FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), StationMenuSealedReplyTests, CentralUnavailable, FieldOperator (+3 more)

### Community 7 - "environment"
Cohesion: 0.04
Nodes (47): kafka, KAFKA_ADVERTISED_LISTENERS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME (+39 more)

### Community 8 - "CentralClient"
Cohesion: 0.12
Nodes (6): ConnectionClosedError, CentralClientTests, server(), HeartbeatClientTests, old_central(), CentralClient

### Community 9 - "WateringStationMonitor"
Cohesion: 0.05
Nodes (19): MonitorOutageLogTests, MonitorStatusTests, MonitorFeedTests, names(), MonitorFaultWithoutCentralTests, FakeCentralClient, MonitorTests, MonitorRegistrationTests (+11 more)

### Community 10 - "services"
Cohesion: 0.10
Nodes (33): create_host_path, depends_on, profiles, volumes, volumes, depends_on, profiles, volumes (+25 more)

### Community 12 - "envelope"
Cohesion: 0.06
Nodes (10): envelope(), DictKeyring, EndToEndKafkaEncryptionTests, CentralKafkaService, notify(), LatestTelemetry, CentralRecoveryTests, CentralKafkaTests (+2 more)

### Community 13 - "show_event"
Cohesion: 0.53
Nodes (3): _n(), _print(), show_event()

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.17
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 16 - "EndToEndKafkaEncryptionTests"
Cohesion: 0.15
Nodes (4): new_station_key(), new_credential(), new_salt(), SealingTests

### Community 17 - "WateringStationEngine"
Cohesion: 0.09
Nodes (9): EngineOutageLogTests, events(), _engine(), RealKafkaLifecycleTests, engine_config(), EngineTests, EngineConfig, _utc_now() (+1 more)

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 23 - "derive_verifier"
Cohesion: 0.19
Nodes (6): b64e(), compute_proof(), credential_matches(), new_nonce(), verify_proof(), CredentialAndProofTests

### Community 26 - "monitor"
Cohesion: 0.20
Nodes (10): REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, command, environment, image, init, ports (+2 more)

### Community 28 - ".setUp"
Cohesion: 0.18
Nodes (4): build_test_pki(), client_context(), server_context(), WMWSIntegrationTests

### Community 29 - "parse_args"
Cohesion: 0.15
Nodes (7): PanelOptionTests, FieldOperatorConfigTests, build_parser(), FieldOperatorConfig, parse_args(), build_parser(), parse_args()

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.22
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 31 - "CentralAdminApiTests"
Cohesion: 0.07
Nodes (7): CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu(), CentralAdminApiTests, control()

### Community 32 - "create_frame"
Cohesion: 0.13
Nodes (10): calculate_lrc(), create_frame(), InvalidLRCError, MalformedFrameError, parse_frame(), ProtocolError, FramingTests, MessageFactoryTests (+2 more)

### Community 33 - "api_central.py"
Cohesion: 0.29
Nodes (16): valid_ws_id(), _actor(), _audit_denied(), _bearer(), _events(), _get(), handle(), _idempotency_key() (+8 more)

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.25
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "prompts/README.md"
Cohesion: 0.33
Nodes (4): How these prompts were prepared, Prompt files, Suggested reading order, WaterManagement Development Prompts

### Community 37 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 38 - "message_crypto.py"
Cohesion: 0.10
Nodes (22): describe(), decode(), encode(), message_key(), MessageValidationError, utc_timestamp(), validate(), _aad() (+14 more)

### Community 39 - "kafka_security_config"
Cohesion: 0.25
Nodes (3): kafka_security_config(), KafkaConfigurationError, KafkaWorkerTests

### Community 41 - "IrrigationController"
Cohesion: 0.21
Nodes (7): EngineFeedTests, IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, SolenoidValve

### Community 43 - "monitoring.py"
Cohesion: 0.27
Nodes (13): StationView, _audit_menu(), _confirmed(), execute_menu_choice(), format_station_table(), log_station_table(), monitor_loop(), _restore_all_keys_from_menu() (+5 more)

### Community 45 - "OneMessage"
Cohesion: 0.11
Nodes (3): KafkaWorker, TopicPartition, OneMessage

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.10
Nodes (9): FieldOperatorInteractiveTests, start(), close_worker(), enter_q(), poll_once(), start(), start(), start() (+1 more)

### Community 48 - "protocol.py"
Cohesion: 0.15
Nodes (4): _fails(), Release2ConfigTests, IrrigationState, parse_args()

### Community 49 - "EventFeed"
Cohesion: 0.05
Nodes (22): EventFeed, EventPanelServer, do_GET(), _reply(), events_payload(), render_panel(), start_panel(), EventFeedTests (+14 more)

### Community 51 - "StationControls"
Cohesion: 0.11
Nodes (14): Irrigation logic fixes (2026-12-06), EngineControlsTests, _start(), StationMenuRequestTests, ControlRefused, StationControls, failure(), guarded() (+6 more)

### Community 52 - "feed"
Cohesion: 0.09
Nodes (13): FileRunTests, ParseRequestLinesTests, FileRun, _mode(), _now(), request_wait(), FileRequest, parse_request_lines() (+5 more)

### Community 53 - "RegistryApiTests"
Cohesion: 0.17
Nodes (4): RegistryApiTests, RegistryClientTests, _json(), RegistryClient

### Community 55 - "deliver"
Cohesion: 0.12
Nodes (9): ConsoleServer, call(), deliver(), FieldOperatorConsoleTests, answer(), RecordingPublisher, FileRunRouteTests, run() (+1 more)

### Community 58 - ".flush_outbox"
Cohesion: 0.12
Nodes (3): IrrigationResult, IrrigationTelemetry, _command_age_seconds()

### Community 59 - "receive_message"
Cohesion: 0.11
Nodes (19): auth_challenge_message(), auth_ok_message(), heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), receive_frame(), receive_message(), recv_exact() (+11 more)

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
Cohesion: 0.18
Nodes (10): Architecture as it stands, Bug fixed along the way (from phase 1a), Decisions taken with the team, Front & Monitor fixes after team testing (2026-12-05), Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks (+2 more)

### Community 68 - "security.py"
Cohesion: 0.11
Nodes (10): reset_feed(), _validate_ca_trust(), derive_verifier(), openssl_available(), format_status_response(), _parse_time(), AdminClientError, configure_logging() (+2 more)

### Community 69 - "main"
Cohesion: 0.15
Nodes (15): client_tls_context(), parse_bool(), SecurityConfigurationError, server_tls_context(), tls_settings_from_env(), pair(), TLSSettings, TLSSettingsTests (+7 more)

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 72 - "environment"
Cohesion: 0.13
Nodes (15): KAFKA_ADVERTISED_LISTENERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME, KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, KAFKA_LISTENERS (+7 more)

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

### Community 78 - "_handler_type"
Cohesion: 0.29
Nodes (12): security_headers(), _handler_type(), _bearer(), _checked_path(), do_DELETE(), do_GET(), do_POST(), do_PUT() (+4 more)

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.19
Nodes (15): context, dockerfile, build, build, build, build, build, build (+7 more)

### Community 82 - "connect_station"
Cohesion: 0.09
Nodes (6): StateManager, FakeClock, Publisher, CentralEventFeedTests, FakePublisher, test_restores_latest_persisted_volume_per_station()

### Community 83 - "server.js"
Cohesion: 0.05
Nodes (38): add(), category(), connect(), dispatch(), matches(), stop(), API_PATH, clientIp() (+30 more)

### Community 84 - ".test_contract_shapes"
Cohesion: 0.25
Nodes (5): health_check_message(), register_ack_message(), register_nack_message(), register_ws_message(), BuilderTests

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.14
Nodes (4): FieldOperatorCentralLivenessTests, Publisher, run(), run()

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 88 - "audit_text.py"
Cohesion: 0.58
Nodes (7): _command(), _completed(), describe(), _mode(), _requested(), _station(), _who()

### Community 89 - "start_control_menu"
Cohesion: 0.32
Nodes (3): control_loop(), start_control_menu(), _stdin_is_interactive()

### Community 90 - "monitor.js"
Cohesion: 0.42
Nodes (8): action(), banner(), describeError(), kv(), overallChip(), render(), renderPanel(), renderRegister()

### Community 91 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.18
Nodes (10): Architecture as it stands, Bug fixed along the way (from phase 1a), Decisions taken with the team, Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks, Operators "last seen" (+2 more)

### Community 93 - "._one"
Cohesion: 0.16
Nodes (6): _fault(), _operator(), _station(), Fault, Operator, Station

### Community 95 - "WaterManagement Release 2 — Deployment and test runbook"
Cohesion: 0.11
Nodes (17): 0. What runs where, 1. The error you got on Railway, 2. One-time PKI (one person, one PC), 3.1 Variables, 3.2 Networking (Settings → Networking), 3.3 Exposing the Registry, 3.4 Deploy and check the logs, 3. Railway: Central service (Central + Registry + API_Central) (+9 more)

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "CentralAdminServer"
Cohesion: 0.28
Nodes (13): Design, API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), Phase 2: API_Central and Front, AdminConflict, _audit_rows(), CentralAdminServer, _execute_command() (+5 more)

### Community 100 - ".registry_register"
Cohesion: 0.23
Nodes (3): clean_location(), StationKeyDatabaseTests, RegistryResult

### Community 101 - "_handler_type"
Cohesion: 0.30
Nodes (14): _handler_type(), _actor(), _api(), _audit_command(), _authorize(), _client_ip(), do_DELETE(), do_GET() (+6 more)

### Community 102 - "app.js"
Cohesion: 0.13
Nodes (41): act(), actAll(), api(), applyFiltersFromHash(), applySession(), bulkActions(), changed(), checkSession() (+33 more)

### Community 104 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 105 - "front"
Cohesion: 0.17
Nodes (12): API_CENTRAL_URL, API_READ_TOKEN, PORT, container_name, environment, image, init, networks (+4 more)

### Community 106 - "Release 2: progress and handoff"
Cohesion: 0.25
Nodes (7): Architecture as it stands, Configuration reference (new in Release 2), Main files added or changed, Notes for phase 3 (WM_W + weather hold), Open items / risks, Release 2: progress and handoff, Status

### Community 107 - "package.json"
Cohesion: 0.17
Nodes (11): description, engines, node, main, name, private, scripts, start (+3 more)

### Community 108 - "threading"
Cohesion: 0.10
Nodes (19): KafkaUnavailable, reported_ip(), ApiError, ApiRequest, optional_positive_int(), optional_positive_number(), origin_matches_host(), render_page() (+11 more)

### Community 110 - "Release 2: Front, Central logs and Monitor registration fixes (Claude Code)"
Cohesion: 0.29
Nodes (6): Diagnosis, Prompt (as given by the team, summarised), Release 2: Front, Central logs and Monitor registration fixes (Claude Code), Security notes (course slides), Verification, What was done

### Community 112 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 113 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 114 - "fo"
Cohesion: 0.22
Nodes (9): command, entrypoint, image, init, networks, ports, profiles, restart (+1 more)

### Community 115 - "AuditLog"
Cohesion: 0.23
Nodes (5): Phase 1c: audit log, AuditLog, _canonical(), _hash(), _now()

### Community 116 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.29
Nodes (6): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification

### Community 117 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.40
Nodes (4): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)

### Community 118 - ".setUp"
Cohesion: 0.10
Nodes (4): _Closable, FakeProducer, wait_until(), DatabaseKeyring

### Community 121 - "main"
Cohesion: 0.11
Nodes (12): request_available_stations(), _ActiveRequests, console_routes(), cancel_file(), stations(), console_snapshot(), _FileRuns, main() (+4 more)

### Community 123 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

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

### Community 134 - "Any"
Cohesion: 0.29
Nodes (3): _age_seconds(), _KeyNotYetAvailable, _now()

### Community 135 - "Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)"
Cohesion: 0.40
Nodes (4): Decisions, Prompt (as given by the team), Release 2: "All stations" actions in Central (Claude Code, 2026-12-06), What was changed

### Community 136 - "Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)"
Cohesion: 0.33
Nodes (5): Output, Prompt (summary of the team's request), Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code), Security mapping (course slides), What the AI found

### Community 137 - "Release 2: irrigation logic fixes (Claude Code, 2026-12-06)"
Cohesion: 0.33
Nodes (5): Bugs found, Prompt (as given by the team), Release 2: irrigation logic fixes (Claude Code, 2026-12-06), What the sentence meant, What was changed

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 755 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **41 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `StateManager` connect `connect_station` to `StateManagerTests`, `test_socket_server.py`, `feed`, `security.py`, `envelope`, `WateringStationEngine`, `Any`, `.setUp`, `CentralAdminApiTests`, `monitoring.py`, `_irrigation`, `protocol.py`, `RegistryApiTests`, `ControlAndMonitoringTests`, `receive_message`, `ApiCentralTests`, `Release 2, phase 2: progress and handoff`, `security.py`, `main`, `Database`, `start_control_menu`, `Release 2, phase 2: progress and handoff`, `._one`, `.setUp`, `FailureLimiter`, `_BoundedHTTPServer`?**
  _High betweenness centrality (0.067) - this node is a cross-community bridge._
- **Are the 31 inferred relationships involving `StateManager` (e.g. with `Architecture as it stands` and `Architecture as it stands`) actually correct?**
  _`StateManager` has 31 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `WaterManagement` be split into smaller, more focused modules?**
  _Cohesion score 0.10526315789473684 - nodes in this community are weakly interconnected._
- **Why does `feed()` connect `feed` to `EngineKafkaService`, `security.py`, `FieldOperator`, `Any`, `CentralClient`, `WateringStationMonitor`, `envelope`, `WateringStationEngine`, `CentralAdminApiTests`, `message_crypto.py`, `monitoring.py`, `protocol.py`, `EventFeed`, `feed`, `.flush_outbox`, `security.py`, `.test_central_crash_during_irrigation_then_result_after_restart`, `RegistryServer`, `EngineServer`, `CentralAdminServer`, `threading`, `_RegistryHTTPServer`?**
  _High betweenness centrality (0.063) - this node is a cross-community bridge._
- **Are the 10 inferred relationships involving `Database` (e.g. with `AuditTestCase` and `RealKafkaLifecycleTests`) actually correct?**
  _`Database` has 10 INFERRED edges - model-reasoned connections that need verification._
- **Should `test_socket_server.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06820987654320988 - nodes in this community are weakly interconnected._