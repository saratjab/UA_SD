# Graph Report - UA_SD  (2026-12-06)

## Corpus Check
- 157 files · ~125,347 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 11 file(s) not represented in the graph (top: (none) 5, .example 2, .properties 2)

## Summary
- 2943 nodes · 8564 edges · 164 communities (109 shown, 55 thin omitted)
- Extraction: 85% EXTRACTED · 15% INFERRED · 0% AMBIGUOUS · INFERRED: 1271 edges (avg confidence: 0.88)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `66b76d76`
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
- .registry_register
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
- CentralKafkaService
- project_context_and_monitor_impl.md
- ApiError
- WateringStationMonitor
- .enroll
- monitor
- CentralSocketServer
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
- .perform_health_check
- OpenWeatherClient
- OneMessage
- Task: Complete the Kafka Irrigation Lifecycle
- FieldOperatorInteractiveTests
- protocol.py
- EventFeed
- kafka-init-topics.sh
- StationControls
- feed
- RegistryServer
- ControlAndMonitoringTests
- deliver
- MonitorConfig
- EngineKafkaService
- receive_message
- services
- environment
- LogConsumer
- setup-railway-local.sh
- ApiCentralTests
- ws1-monitor
- load_requests
- Release 2, phase 2: progress and handoff
- threading
- security.py
- fo.js
- CityList
- environment
- Database
- central
- ws1-engine
- ws2-engine
- fo
- WeatherOffice
- kafka-init
- context
- IrrigationTests
- connect_station
- server.js
- EndToEndKafkaEncryptionTests
- OneMessageConsumer
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- audit_text.py
- WeatherHoldTests
- monitor.js
- Release 2, phase 2: progress and handoff
- WaterManagement (SD 26/27) - notes for Claude Code
- location_key
- RecordingPublisher
- WaterManagement Release 2 — Deployment and test runbook
- .start
- EngineServer
- volumes
- CentralAdminServer
- parse_args
- _handler_type
- app.js
- EventPanelServer
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- front
- Release 2: progress and handoff
- package.json
- logging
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
- ApiCentralClient
- Release 1 resilience fixes after the assessment (Claude Code)
- _BoundedHTTPServer
- RecordMessage
- x-app-defaults
- engine
- environment
- volumes
- OfficeTests
- ConsoleServerTests
- Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)
- Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)
- Release 2: irrigation logic fixes (Claude Code, 2026-12-06)
- ApiCentralWeatherTests
- SchemaTests
- context
- FakeCentral
- WaterManagement (SD 26/27) - notes for Claude Code
- CentralRecoveryTests
- LiveStreamTests
- message_key
- RealKafkaPartitioningTests
- menu.py
- .handle_activation_bytes
- fault_message
- OneMessage
- .wait_for_result
- auth_hello_message
- Release 2, phase 3: WM_W weather office and the weather hold (Claude Code)
- run_stream
- weather.js
- FakePublisher
- DatabaseKeyring
- FaultTests
- .test_hold_survives_an_engine_restart
- _FakeApi
- What the PDF asks (pages 4–5) and where it is done

## God Nodes (most connected - your core abstractions)
1. `envelope()` - 124 edges
2. `StateManager` - 115 edges
3. `Database` - 106 edges
4. `feed()` - 91 edges
5. `FieldOperator` - 78 edges
6. `CentralKafkaService` - 77 edges
7. `EngineKafkaService` - 74 edges
8. `WateringStationEngine` - 72 edges
9. `IrrigationController` - 66 edges
10. `FlowMeter` - 61 edges

## Surprising Connections (you probably didn't know these)
- `What was implemented` --references--> `AuditLog`  [INFERRED]
  prompts/release2_phase1c_audit 2.md → WM_Central/audit.py
- `What was implemented` --references--> `AuditLog`  [INFERRED]
  prompts/release2_phase1c_audit.md → WM_Central/audit.py
- `Notes for phase 3 (WM_W + weather hold)` --references--> `effective_status()`  [INFERRED]
  RELEASE2_PROGRESS.md → WM_Central/state_manager.py
- `Core functionality (3 pts)` --references--> `effective_status()`  [INFERRED]
  TEST_SCENARIOS.md → WM_Central/state_manager.py
- `Architecture as it stands` --references--> `StateManager`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS 2.md → WM_Central/state_manager.py

## Import Cycles
- 2-file cycle: `WM_Central/admin_api.py -> WM_Central/api_central.py -> WM_Central/admin_api.py`

## Communities (164 total, 55 thin omitted)

### Community 0 - "WaterManagement"
Cohesion: 0.10
Nodes (19): Central's domain (for the Front and the admin client), Configuration and implementation entry points, Functional checks, One-time setup on each PC, Release 2: API_Central and the Front (phase 2), Release 2 security: WM_Registry and TLS, Release 2 variables on Railway (Central service), Release 2: WM_W weather office (phase 3) (+11 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.16
Nodes (3): EngineKafkaTests, FakePublisher, SolenoidValve

### Community 2 - "StateManagerTests"
Cohesion: 0.16
Nodes (4): CommandOutcome, DisconnectOutcome, FaultOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.15
Nodes (10): auth_response_message(), fault_resolved_message(), proof_from_credential(), authenticate_socket(), wait_until(), DisconnectTests, FaultTests, ManyStationsTests (+2 more)

### Community 4 - "feed"
Cohesion: 0.08
Nodes (18): feed(), auth_fail_message(), fault_ack_message(), fault_nack_message(), nack_message(), register_ack_message(), register_nack_message(), b64e() (+10 more)

### Community 5 - "security.py"
Cohesion: 0.12
Nodes (19): reset_feed(), Configuration reference (new in phase 2), Configuration reference (new in phase 2), WeatherTokenConfigTests, EffectiveStatusWeatherTests, AdminClientError, AdminState, DenyReason (+11 more)

### Community 6 - "FieldOperator"
Cohesion: 0.12
Nodes (11): encode(), FieldOperatorFeedTests, FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), submit(), _age_seconds() (+3 more)

### Community 7 - "environment"
Cohesion: 0.04
Nodes (47): kafka, KAFKA_ADVERTISED_LISTENERS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME (+39 more)

### Community 8 - "CentralClient"
Cohesion: 0.12
Nodes (5): ConnectionClosedError, CentralClientTests, server(), HeartbeatClientTests, CentralClient

### Community 9 - ".registry_register"
Cohesion: 0.18
Nodes (4): MonitorRegistrationTests, CredentialStoreTests, CredentialStore, main()

### Community 10 - "services"
Cohesion: 0.10
Nodes (33): create_host_path, depends_on, profiles, volumes, volumes, depends_on, profiles, volumes (+25 more)

### Community 13 - "show_event"
Cohesion: 0.53
Nodes (3): _n(), _print(), show_event()

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.17
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 17 - "WateringStationEngine"
Cohesion: 0.10
Nodes (7): EngineOutageLogTests, events(), engine_config(), EngineTests, monitor(), _utc_now(), WateringStationEngine

### Community 20 - "CentralKafkaService"
Cohesion: 0.13
Nodes (7): MessageValidationError, utc_timestamp(), Phase 3: WM_W weather office (2026-12-06), CentralKafkaService, notify(), LatestTelemetry, _outbox_loop()

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 22 - "ApiError"
Cohesion: 0.16
Nodes (13): refuse(), ApiError, optional_positive_int(), optional_positive_number(), require_str(), console_routes(), cancel_file(), request_irrigation() (+5 more)

### Community 23 - "WateringStationMonitor"
Cohesion: 0.19
Nodes (5): MonitorStatusTests, MonitorFaultWithoutCentralTests, _clock(), utc_timestamp(), WateringStationMonitor

### Community 26 - "monitor"
Cohesion: 0.20
Nodes (10): REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, command, environment, image, init, ports (+2 more)

### Community 28 - "CentralSocketServer"
Cohesion: 0.15
Nodes (7): client_context(), server_context(), wait_until(), WMWSIntegrationTests, CentralSocketServer, main(), _poll_worker()

### Community 29 - "parse_args"
Cohesion: 0.36
Nodes (4): FieldOperatorConfigTests, build_parser(), FieldOperatorConfig, parse_args()

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.22
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 31 - "CentralAdminApiTests"
Cohesion: 0.08
Nodes (7): CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu(), CentralAdminApiTests, control()

### Community 32 - "create_frame"
Cohesion: 0.11
Nodes (12): calculate_lrc(), create_frame(), health_check_message(), InvalidLRCError, MalformedFrameError, parse_frame(), ProtocolError, register_ws_message() (+4 more)

### Community 33 - "api_central.py"
Cohesion: 0.19
Nodes (25): valid_ws_id(), _actor(), _audit_denied(), _bearer(), _body(), _events(), _forbidden(), _get() (+17 more)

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
Cohesion: 0.12
Nodes (19): decode(), validate(), _aad(), encryption_required(), is_sealed(), MessageCipher, must_seal(), new_station_key() (+11 more)

### Community 39 - "kafka_security_config"
Cohesion: 0.17
Nodes (5): kafka_security_config(), KafkaConfigurationError, KafkaUnavailable, _validate_ca_trust(), KafkaWorkerTests

### Community 41 - "IrrigationController"
Cohesion: 0.15
Nodes (8): EngineControlsTests, IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, IrrigationResult, IrrigationTelemetry

### Community 43 - ".perform_health_check"
Cohesion: 0.17
Nodes (5): Bug fixed along the way (from phase 1a), Bug fixed along the way (from phase 1a), MonitorTests, answer(), answer_checks()

### Community 44 - "OpenWeatherClient"
Cohesion: 0.15
Nodes (7): EvaluateTests, FakeWeather, evaluate(), main(), OpenWeatherClient, Reading, WeatherError

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.08
Nodes (11): FieldOperatorInteractiveTests, start(), request_available_stations(), close_worker(), enter_q(), poll_once(), start(), start() (+3 more)

### Community 48 - "protocol.py"
Cohesion: 0.13
Nodes (10): ApiRequest, PanelOptionTests, build_parser(), parse_args(), IrrigationState, build_parser(), parse_args(), _registry_error() (+2 more)

### Community 51 - "StationControls"
Cohesion: 0.13
Nodes (9): Irrigation logic fixes (2026-12-06), _start(), StationMenuRequestTests, StationControls, failure(), guarded(), route(), start() (+1 more)

### Community 52 - "feed"
Cohesion: 0.09
Nodes (11): FileRunTests, ParseRequestLinesTests, FileRun, _mode(), _now(), request_wait(), FileRequest, parse_request_lines() (+3 more)

### Community 53 - "RegistryServer"
Cohesion: 0.05
Nodes (23): security_headers(), AuditedAdminAndRegistryTests, AuditStoreTests, AuditTestCase, _Closable, _Publisher, _wait(), RegistryApiTests (+15 more)

### Community 54 - "ControlAndMonitoringTests"
Cohesion: 0.11
Nodes (10): _audit_menu(), _confirmed(), execute_control_line(), execute_menu_choice(), _restore_all_keys_from_menu(), _restore_keys_from_menu(), select_station_ids(), _show_audit() (+2 more)

### Community 55 - "deliver"
Cohesion: 0.13
Nodes (9): call(), deliver(), FieldOperatorConsoleTests, answer(), FieldOperatorTrackerTests, RecordingPublisher, FileRunRouteTests, run() (+1 more)

### Community 56 - "MonitorConfig"
Cohesion: 0.14
Nodes (5): MonitorOutageLogTests, MonitorFeedTests, names(), FakeCentralClient, MonitorConfig

### Community 58 - "EngineKafkaService"
Cohesion: 0.13
Nodes (5): EngineFeedTests, _engine(), EngineConfig, _command_age_seconds(), EngineKafkaService

### Community 59 - "receive_message"
Cohesion: 0.11
Nodes (17): auth_challenge_message(), auth_ok_message(), heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), receive_frame(), receive_message(), recv_exact() (+9 more)

### Community 60 - "services"
Cohesion: 0.10
Nodes (20): hostname, image, networks, ports, restart, volumes, name, networks (+12 more)

### Community 61 - "environment"
Cohesion: 0.17
Nodes (27): environment, AUDIT_LOG_PATH, CENTRAL_ADMIN_HOST, CENTRAL_ADMIN_PORT, CENTRAL_ADMIN_REQUIRE_HTTPS, CENTRAL_ADMIN_TOKEN, CENTRAL_SOCKET_PORT, CENTRAL_TLS_CERT_LOCATION (+19 more)

### Community 65 - "ws1-monitor"
Cohesion: 0.09
Nodes (24): condition, central, REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, depends_on, ws1-monitor, ws2-monitor (+16 more)

### Community 66 - "load_requests"
Cohesion: 0.26
Nodes (4): RequestFileTests, load_requests(), _to_request(), _validate()

### Community 67 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.20
Nodes (9): Architecture as it stands, Decisions taken with the team, Front & Monitor fixes after team testing (2026-12-05), Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks, Release 2, phase 2: progress and handoff (+1 more)

### Community 68 - "threading"
Cohesion: 0.10
Nodes (10): ConsoleServer, sse(), ConfigTests, format_status_response(), _parse_time(), build_parser(), parse_args(), WeatherConfig (+2 more)

### Community 69 - "security.py"
Cohesion: 0.09
Nodes (19): b64d(), clean_location(), client_tls_context(), derive_verifier(), parse_bool(), SecurityConfigurationError, server_tls_context(), tls_settings_from_env() (+11 more)

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - "CityList"
Cohesion: 0.23
Nodes (4): CityListTests, CityList, clean_city(), location_key()

### Community 72 - "environment"
Cohesion: 0.13
Nodes (15): KAFKA_ADVERTISED_LISTENERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME, KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, KAFKA_LISTENERS (+7 more)

### Community 73 - "Database"
Cohesion: 0.07
Nodes (13): Operators "last seen", Connection, RealKafkaLifecycleTests, StationKeyDatabaseTests, DenyReasonMigrationTests, Database, _fault(), _irrigation() (+5 more)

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

### Community 78 - "WeatherOffice"
Cohesion: 0.16
Nodes (8): CityState, _fmt(), _now(), WeatherOffice, _fmt(), format_cities(), format_status(), run_menu()

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.19
Nodes (15): context, dockerfile, build, build, build, build, build, build (+7 more)

### Community 82 - "connect_station"
Cohesion: 0.07
Nodes (9): "All stations" actions (2026-12-06), StationCredential, RegisterOutcome, StateManager, FakeClock, Publisher, CentralEventFeedTests, FakePublisher (+1 more)

### Community 83 - "server.js"
Cohesion: 0.05
Nodes (38): add(), category(), connect(), dispatch(), matches(), stop(), API_PATH, clientIp() (+30 more)

### Community 84 - "EndToEndKafkaEncryptionTests"
Cohesion: 0.17
Nodes (3): _Closable, DictKeyring, EndToEndKafkaEncryptionTests

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.15
Nodes (4): FieldOperatorCentralLivenessTests, Publisher, CentralUnavailable, run()

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 88 - "audit_text.py"
Cohesion: 0.47
Nodes (10): _command(), _completed(), describe(), _mode(), _requested(), _station(), _stations(), _weather_cancelled() (+2 more)

### Community 90 - "monitor.js"
Cohesion: 0.42
Nodes (8): action(), banner(), describeError(), kv(), overallChip(), render(), renderPanel(), renderRegister()

### Community 91 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.20
Nodes (9): Architecture as it stands, Decisions taken with the team, Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks, Operators "last seen", Release 2, phase 2: progress and handoff (+1 more)

### Community 93 - "location_key"
Cohesion: 0.18
Nodes (5): location_key(), _station(), _weather_alert(), Station, WeatherAlert

### Community 95 - "WaterManagement Release 2 — Deployment and test runbook"
Cohesion: 0.11
Nodes (17): 0. What runs where, 2. One-time PKI (one person, one PC), 3.1 Variables, 3.2 Networking (Settings → Networking), 3.3 Exposing the Registry, 3.4 Deploy and check the logs, 3. Railway: Central service (Central + Registry + API_Central), 4. Railway: Front service (new) (+9 more)

### Community 96 - ".start"
Cohesion: 0.22
Nodes (10): events_payload(), _dispatch(), do_GET(), do_POST(), _json(), _read_json(), _send(), _stream() (+2 more)

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "CentralAdminServer"
Cohesion: 0.18
Nodes (13): Design, API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), Phase 2: API_Central and Front, AdminConflict, _audit_rows(), CentralAdminServer, _execute_command() (+5 more)

### Community 100 - "parse_args"
Cohesion: 0.19
Nodes (5): ApiCentralConfigTests, _fails(), Release2ConfigTests, CentralConfig, parse_args()

### Community 101 - "_handler_type"
Cohesion: 0.30
Nodes (14): _handler_type(), _actor(), _api(), _audit_command(), _authorize(), _client_ip(), do_DELETE(), do_GET() (+6 more)

### Community 102 - "app.js"
Cohesion: 0.13
Nodes (41): act(), actAll(), api(), applyFiltersFromHash(), applySession(), bulkActions(), changed(), checkSession() (+33 more)

### Community 103 - "EventPanelServer"
Cohesion: 0.17
Nodes (6): EventPanelServer, do_GET(), _reply(), render_panel(), start_panel(), PanelPageTests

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

### Community 108 - "logging"
Cohesion: 0.11
Nodes (19): reported_ip(), start_console(), StationView, control_loop(), format_station_table(), log_station_table(), monitor_loop(), show_control_menu() (+11 more)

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

### Community 121 - "main"
Cohesion: 0.13
Nodes (12): _ActiveRequests, run(), console_snapshot(), _FileRuns, _is_quit(), main(), _poll_worker(), _quit_interactive() (+4 more)

### Community 123 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 125 - "ApiCentralClient"
Cohesion: 0.30
Nodes (4): ApiClientTests, ApiCentralClient, _seg(), CentralLink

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

### Community 133 - "OfficeTests"
Cohesion: 0.27
Nodes (3): OfficeTests, owm(), CentralRejected

### Community 134 - "ConsoleServerTests"
Cohesion: 0.22
Nodes (3): ConsoleServerTests, origin_matches_host(), render_page()

### Community 135 - "Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)"
Cohesion: 0.40
Nodes (4): Decisions, Prompt (as given by the team), Release 2: "All stations" actions in Central (Claude Code, 2026-12-06), What was changed

### Community 136 - "Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)"
Cohesion: 0.40
Nodes (4): Output, Prompt (summary of the team's request), Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code), Security mapping (course slides)

### Community 137 - "Release 2: irrigation logic fixes (Claude Code, 2026-12-06)"
Cohesion: 0.33
Nodes (5): Bugs found, Prompt (as given by the team), Release 2: irrigation logic fixes (Claude Code, 2026-12-06), What the sentence meant, What was changed

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

### Community 147 - "menu.py"
Cohesion: 0.46
Nodes (4): execute_choice(), menu_loop(), _register_from_terminal(), start_menu()

### Community 153 - "Release 2, phase 3: WM_W weather office and the weather hold (Claude Code)"
Cohesion: 0.33
Nodes (5): Design decisions, Prompt, Release 2, phase 3: WM_W weather office and the weather hold (Claude Code), Security (mapped to the course's security slides), Verification

### Community 155 - "weather.js"
Cohesion: 0.70
Nodes (4): fmt(), post(), render(), weatherChip()

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 798 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **55 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `feed()` connect `feed` to `EngineKafkaService`, `security.py`, `FieldOperator`, `OfficeTests`, `CentralClient`, `.registry_register`, `envelope`, `WateringStationEngine`, `.handle_activation_bytes`, `CentralKafkaService`, `ApiError`, `WateringStationMonitor`, `message_crypto.py`, `.perform_health_check`, `protocol.py`, `EventFeed`, `feed`, `RegistryServer`, `ControlAndMonitoringTests`, `EngineKafkaService`, `threading`, `WeatherOffice`, `EndToEndKafkaEncryptionTests`, `.test_central_crash_during_irrigation_then_result_after_restart`, `WeatherHoldTests`, `.start`, `EngineServer`, `CentralAdminServer`, `EventPanelServer`, `logging`, `SingleStationKeyring`?**
  _High betweenness centrality (0.071) - this node is a cross-community bridge._
- **Are the 39 inferred relationships involving `StateManager` (e.g. with `Architecture as it stands` and `Architecture as it stands`) actually correct?**
  _`StateManager` has 39 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `WaterManagement` be split into smaller, more focused modules?**
  _Cohesion score 0.1 - nodes in this community are weakly interconnected._
- **Why does `StateManager` connect `connect_station` to `StateManagerTests`, `test_socket_server.py`, `feed`, `security.py`, `ApiCentralWeatherTests`, `envelope`, `CentralRecoveryTests`, `CentralKafkaService`, `FakePublisher`, `CentralSocketServer`, `CentralAdminApiTests`, `protocol.py`, `RegistryServer`, `ControlAndMonitoringTests`, `receive_message`, `ApiCentralTests`, `Release 2, phase 2: progress and handoff`, `threading`, `security.py`, `Database`, `EndToEndKafkaEncryptionTests`, `WeatherHoldTests`, `Release 2, phase 2: progress and handoff`, `location_key`, `CentralAdminServer`, `logging`, `.setUp`?**
  _High betweenness centrality (0.056) - this node is a cross-community bridge._
- **Are the 24 inferred relationships involving `Database` (e.g. with `AuditTestCase` and `RealKafkaLifecycleTests`) actually correct?**
  _`Database` has 24 INFERRED edges - model-reasoned connections that need verification._
- **Should `feed` be split into smaller, more focused modules?**
  _Cohesion score 0.08246753246753247 - nodes in this community are weakly interconnected._