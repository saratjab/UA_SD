# Graph Report - UA_SD  (2026-12-10)

## Corpus Check
- 205 files · ~178,118 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 11 file(s) not represented in the graph (top: (none) 5, .example 2, .properties 2)

## Summary
- 3536 nodes · 9920 edges · 186 communities (142 shown, 44 thin omitted)
- Extraction: 84% EXTRACTED · 16% INFERRED · 0% AMBIGUOUS · INFERRED: 1548 edges (avg confidence: 0.89)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `a0fa8bef`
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
- .registry_register
- services
- KafkaTopicInitTests
- envelope
- show_event
- Detailed Implementation Prompt — WM_WS_M
- kafka-railway-listeners.sh
- EndToEndKafkaEncryptionTests
- WateringStationEngine
- B. Core functionality
- VerifyKafkaCertificate.java
- CentralKafkaService
- project_context_and_monitor_impl.md
- web_console.py
- WateringStationMonitor
- .enroll
- monitor
- B. Core functionality
- parse_args
- Task: Connect WM_Central and WM_FO Through Kafka
- CentralAdminApiTests
- create_frame
- api_central.py
- FakeConsumer
- Task: Implement the Field Operator (WM_FO)
- prompts/README.md
- B. Core functionality
- WM_Central/kafka_service.py
- KafkaPublisher
- threading
- IrrigationController
- AuditedAdminAndRegistryTests
- .perform_health_check
- weather
- security.py
- Task: Complete the Kafka Irrigation Lifecycle
- FieldOperatorInteractiveTests
- WaterManagement Release 2 — Deployment and test runbook
- MonitorRegistrationTests
- kafka-init-topics.sh
- StationControls
- feed
- RegistryClient
- ControlAndMonitoringTests
- deliver
- MonitorConfig
- .run
- receive_message
- services
- environment
- LogConsumer
- setup-railway-local.sh
- ApiCentralTests
- ws1-monitor
- test_fo_file_runs.py
- Release 2, phase 2: progress and handoff
- test_wm_w.py
- WM_WS_M.py
- fo.js
- CityList
- environment
- _handler_type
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
- ._open
- OpenWeatherClient
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- audit_text.py
- WeatherHoldTests
- monitor.js
- .resolve_fault_if_needed
- WaterManagement (SD 26/27) - notes for Claude Code
- main
- RecordingPublisher
- WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)
- json
- EngineServer
- volumes
- CentralAdminServer
- parse_args
- _handler_type
- app.js
- EventFeed
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- front
- Release 2: progress and handoff
- package.json
- WM_WS_E.py
- RegistryServer
- Release 2: Front, Central logs and Monitor registration fixes (Claude Code)
- Release 2, phase 2: progress and handoff
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- fo
- AuditLog
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- .restore_keys
- Keyring
- Database
- WM_FO.py
- gen_certs.sh
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- ApiCentralClient
- Release 1 resilience fixes after the assessment (Claude Code)
- _BoundedHTTPServer
- CentralServices
- x-app-defaults
- engine
- environment
- volumes
- OfficeTests
- os
- Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)
- Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)
- Release 2: irrigation logic fixes (Claude Code, 2026-12-06)
- Release 2, phase 2: progress and handoff
- Release 2: progress and handoff
- context
- FakeCentral
- WaterManagement (SD 26/27) - notes for Claude Code
- CentralRecoveryTests
- .initialize
- ReloadingServerContext
- Release 2: Front, Central logs and Monitor registration fixes (Claude Code)
- menu.py
- .handle_activation_bytes
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- OneMessage
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- CentralSocketServer
- Release 2, phase 3: WM_W weather office and the weather hold (Claude Code)
- client_tls_context
- weather.js
- logging
- derive_verifier
- RuntimeServicesTests
- _outbox_loop
- _FakeApi
- StateManager
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- .setUp
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- environment
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- Release 2: QA pass against both correction guides (Claude Code)
- FakeProducer
- Release 1 resilience fixes after the assessment (Claude Code)
- MonitorWithoutEngineTests
- Release 1 resilience fixes after the assessment (Claude Code)
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- Changes
- .submit_concurrently
- _RegistryHTTPServer
- Release 2: runbook for the two-PC Docker test (Claude Code)
- WaterManagement (SD 26/27) - notes for Claude Code
- WaterManagement (SD 26/27) - notes for Claude Code
- WaterManagement (SD 26/27) - notes for Claude Code
- _Publisher

## God Nodes (most connected - your core abstractions)
1. `StateManager` - 132 edges
2. `envelope()` - 125 edges
3. `Database` - 119 edges
4. `feed()` - 108 edges
5. `CentralKafkaService` - 88 edges
6. `EngineKafkaService` - 77 edges
7. `FieldOperator` - 77 edges
8. `WateringStationEngine` - 75 edges
9. `WateringStationMonitor` - 66 edges
10. `IrrigationController` - 66 edges

## Surprising Connections (you probably didn't know these)
- `What was done` --references--> `CentralServices`  [INFERRED]
  prompts/release2_qa_pass.md → WM_Central/services.py
- `Notes for phase 3 (WM_W + weather hold)` --references--> `effective_status()`  [INFERRED]
  RELEASE2_PROGRESS 2.md → WM_Central/state_manager.py
- `Notes for phase 3 (WM_W + weather hold)` --references--> `effective_status()`  [INFERRED]
  RELEASE2_PROGRESS.md → WM_Central/state_manager.py
- `Core functionality (3 pts)` --references--> `effective_status()`  [INFERRED]
  TEST_SCENARIOS 2.md → WM_Central/state_manager.py
- `Core functionality (3 pts)` --references--> `effective_status()`  [INFERRED]
  TEST_SCENARIOS 3.md → WM_Central/state_manager.py

## Import Cycles
- 2-file cycle: `WM_Central/admin_api.py -> WM_Central/api_central.py -> WM_Central/admin_api.py`

## Communities (186 total, 44 thin omitted)

### Community 0 - "WaterManagement"
Cohesion: 0.10
Nodes (20): Central's domain (for the Front and the admin client), Configuration and implementation entry points, Functional checks, One-time setup on each PC, Release 2: API_Central and the Front (phase 2), Release 2 security: WM_Registry and TLS, Release 2: tokens, hot reload, key mismatch and runtime controls, Release 2 variables on Railway (Central service) (+12 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.11
Nodes (5): envelope(), EngineKafkaTests, FakePublisher, _command_age_seconds(), EngineKafkaService

### Community 2 - "StateManagerTests"
Cohesion: 0.14
Nodes (4): CommandOutcome, DisconnectOutcome, FaultOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.12
Nodes (13): auth_hello_message(), auth_response_message(), fault_message(), b64d(), proof_from_credential(), authenticate_socket(), wait_until(), BadInputTests (+5 more)

### Community 4 - "feed"
Cohesion: 0.15
Nodes (10): feed(), auth_fail_message(), fault_ack_message(), fault_nack_message(), nack_message(), b64e(), new_nonce(), Actor (+2 more)

### Community 5 - "database.py"
Cohesion: 0.09
Nodes (22): new_auth_token(), WeatherTokenConfigTests, EffectiveStatusWeatherTests, epoch_to_iso(), _fault(), utc_now(), AdminState, DenyReason (+14 more)

### Community 6 - "FieldOperator"
Cohesion: 0.11
Nodes (10): encode(), FieldOperatorFeedTests, FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), StationMenuSealedReplyTests, _age_seconds() (+2 more)

### Community 7 - "environment"
Cohesion: 0.04
Nodes (47): kafka, KAFKA_ADVERTISED_LISTENERS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME (+39 more)

### Community 8 - "CentralClient"
Cohesion: 0.12
Nodes (6): ConnectionClosedError, CentralClientTests, server(), HeartbeatClientTests, CentralClient, describe_auth_failure()

### Community 9 - ".registry_register"
Cohesion: 0.15
Nodes (5): CredentialStoreTests, _registry_error(), _seconds(), CredentialStore, main()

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
Cohesion: 0.09
Nodes (7): EngineOutageLogTests, events(), engine_config(), EngineTests, monitor(), _utc_now(), WateringStationEngine

### Community 18 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 20 - "CentralKafkaService"
Cohesion: 0.13
Nodes (4): ws_intelligible_again(), CentralKafkaService, notify(), LatestTelemetry

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 22 - "web_console.py"
Cohesion: 0.06
Nodes (30): events_payload(), ConsoleServerTests, refuse(), ApiError, ApiRequest, ConsoleServer, _dispatch(), do_GET() (+22 more)

### Community 23 - "WateringStationMonitor"
Cohesion: 0.11
Nodes (5): MonitorStatusTests, MonitorFaultWithoutCentralTests, _clock(), utc_timestamp(), WateringStationMonitor

### Community 26 - "monitor"
Cohesion: 0.33
Nodes (6): command, image, init, ports, restart, monitor

### Community 28 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 29 - "parse_args"
Cohesion: 0.27
Nodes (5): PanelOptionTests, FieldOperatorConfigTests, build_parser(), FieldOperatorConfig, parse_args()

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.22
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 32 - "create_frame"
Cohesion: 0.17
Nodes (6): calculate_lrc(), create_frame(), parse_frame(), FramingTests, MessageFactoryTests, ProtocolTests

### Community 33 - "api_central.py"
Cohesion: 0.15
Nodes (31): ws_unintelligible(), valid_ws_id(), _Owner, _actor(), _audit_denied(), _bearer(), _body(), _events() (+23 more)

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.25
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "prompts/README.md"
Cohesion: 0.33
Nodes (4): How these prompts were prepared, Prompt files, Suggested reading order, WaterManagement Development Prompts

### Community 37 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 38 - "WM_Central/kafka_service.py"
Cohesion: 0.07
Nodes (24): describe(), decode(), message_key(), MessageValidationError, utc_timestamp(), validate(), _aad(), is_sealed() (+16 more)

### Community 39 - "KafkaPublisher"
Cohesion: 0.05
Nodes (13): kafka_security_config(), KafkaConfigurationError, KafkaPublisher, report(), KafkaUnavailable, KafkaWorker, TopicPartition, _validate_ca_trust() (+5 more)

### Community 40 - "threading"
Cohesion: 0.13
Nodes (7): reset_feed(), wait_until(), build_parser(), EngineConfig, parse_args(), ControlRefused, IrrigationState

### Community 41 - "IrrigationController"
Cohesion: 0.11
Nodes (13): EngineControlsTests, EngineFeedTests, names(), _engine(), EngineWeatherTests, IrrigationTests, FlowMeter, FlowReading (+5 more)

### Community 42 - "AuditedAdminAndRegistryTests"
Cohesion: 0.16
Nodes (5): AuditedAdminAndRegistryTests, AuditedSocketTests, AuditStoreTests, AuditTestCase, _wait()

### Community 44 - "weather"
Cohesion: 0.07
Nodes (26): create_host_path, context, dockerfile, API_CENTRAL_URL, OPENWEATHER_API_KEY_FILE, WEATHER_API_TOKEN, WM_W_CITIES_FILE, WM_W_INTERVAL (+18 more)

### Community 45 - "security.py"
Cohesion: 0.20
Nodes (9): token_fingerprint(), check_api(), check_auth(), check_kafka(), http_get(), main(), read_env_file(), report() (+1 more)

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.09
Nodes (9): FieldOperatorInteractiveTests, start(), close_worker(), enter_q(), poll_once(), start(), start(), start() (+1 more)

### Community 48 - "WaterManagement Release 2 — Deployment and test runbook"
Cohesion: 0.11
Nodes (17): 0. What runs where, 2. One-time PKI (one person, one PC), 3.1 Variables, 3.2 Networking (Settings → Networking), 3.3 Exposing the Registry, 3.4 Deploy and check the logs, 3. Railway: Central service (Central + Registry + API_Central), 4. Railway: Front service (new) (+9 more)

### Community 51 - "StationControls"
Cohesion: 0.07
Nodes (12): _start(), StationMenuRequestTests, _Fixture, KeyChangedAtEngineTests, EngineManualStartTests, StationControls, failure(), guarded() (+4 more)

### Community 52 - "feed"
Cohesion: 0.14
Nodes (3): FileRunTests, FileRun, run_file()

### Community 53 - "RegistryClient"
Cohesion: 0.18
Nodes (4): RegistryApiTests, RegistryClientTests, _json(), RegistryClient

### Community 54 - "ControlAndMonitoringTests"
Cohesion: 0.09
Nodes (21): ws_out_of_service(), _audit_menu(), _confirmed(), control_loop(), execute_control_line(), execute_menu_choice(), format_station_table(), log_station_table() (+13 more)

### Community 55 - "deliver"
Cohesion: 0.13
Nodes (9): call(), deliver(), FieldOperatorConsoleTests, answer(), FieldOperatorTrackerTests, RecordingPublisher, FileRunRouteTests, run() (+1 more)

### Community 56 - "MonitorConfig"
Cohesion: 0.12
Nodes (6): MonitorOutageLogTests, MonitorFeedTests, FakeCentralClient, WMWSIntegrationTests, MonitorConfig, parse_args()

### Community 58 - ".run"
Cohesion: 0.12
Nodes (13): Design decisions, Prompt, Release 2, phase 3: WM_W weather office and the weather hold (Claude Code), Security (mapped to the course's security slides), Verification, What the PDF asks (pages 4–5) and where it is done, Design decisions, Prompt (+5 more)

### Community 59 - "receive_message"
Cohesion: 0.07
Nodes (30): auth_challenge_message(), auth_ok_message(), fault_resolved_message(), health_check_message(), heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), InvalidLRCError (+22 more)

### Community 60 - "services"
Cohesion: 0.10
Nodes (20): hostname, image, networks, ports, restart, volumes, name, networks (+12 more)

### Community 61 - "environment"
Cohesion: 0.17
Nodes (27): environment, AUDIT_LOG_PATH, CENTRAL_ADMIN_HOST, CENTRAL_ADMIN_PORT, CENTRAL_ADMIN_REQUIRE_HTTPS, CENTRAL_ADMIN_TOKEN, CENTRAL_SOCKET_PORT, CENTRAL_TLS_CERT_LOCATION (+19 more)

### Community 62 - "LogConsumer"
Cohesion: 0.11
Nodes (3): KafkaWorkerRetryTests, LogConsumer, RecordMessage

### Community 65 - "ws1-monitor"
Cohesion: 0.09
Nodes (24): condition, central, REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, depends_on, ws1-monitor, ws2-monitor (+16 more)

### Community 66 - "test_fo_file_runs.py"
Cohesion: 0.12
Nodes (13): ParseRequestLinesTests, RequestFileTests, _mode(), _now(), request_wait(), FileRequest, load_requests(), parse_request_lines() (+5 more)

### Community 67 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.06
Nodes (28): "All stations" actions (2026-12-06), Architecture as it stands, Configuration reference (new in phase 2), Decisions taken with the team, Front & Monitor fixes after team testing (2026-12-05), Front (`WM_Front/`, Node.js, no npm dependencies), Irrigation logic fixes (2026-12-06), Main files added or changed in phase 2 (+20 more)

### Community 68 - "test_wm_w.py"
Cohesion: 0.19
Nodes (9): ConfigTests, CentralRejected, CentralUnavailable, parse_args(), WeatherConfig, _fmt(), format_cities(), format_status() (+1 more)

### Community 69 - "WM_WS_M.py"
Cohesion: 0.09
Nodes (17): parse_bool(), SecurityConfigurationError, tls_settings_from_env(), pair(), TLSSettingsTests, What the AI found, 1. The error you got on Railway, ApiCentralConfigTests (+9 more)

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - "CityList"
Cohesion: 0.27
Nodes (4): CityListTests, CityList, clean_city(), location_key()

### Community 72 - "environment"
Cohesion: 0.13
Nodes (15): KAFKA_ADVERTISED_LISTENERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME, KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, KAFKA_LISTENERS (+7 more)

### Community 73 - "_handler_type"
Cohesion: 0.28
Nodes (12): security_headers(), _handler_type(), _bearer(), _checked_path(), do_DELETE(), do_GET(), do_POST(), do_PUT() (+4 more)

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
Cohesion: 0.21
Nodes (6): Release 2: Core (API_Central, Front, WM_W), Release 2: Core (API_Central, Front, WM_W), CentralLink, _fmt(), _now(), WeatherOffice

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.19
Nodes (15): context, dockerfile, build, build, build, build, build, build (+7 more)

### Community 82 - "connect_station"
Cohesion: 0.08
Nodes (6): ApiCentralWeatherTests, connect_station(), FakeClock, FakePublisher, Publisher, FakePublisher

### Community 83 - "server.js"
Cohesion: 0.05
Nodes (38): add(), category(), connect(), dispatch(), matches(), stop(), API_PATH, clientIp() (+30 more)

### Community 84 - "._open"
Cohesion: 0.13
Nodes (11): Bugs found, Prompt (as given by the team), Release 2: irrigation logic fixes (Claude Code, 2026-12-06), What the sentence meant, What was changed, Bugs found, Prompt (as given by the team), Release 2: irrigation logic fixes (Claude Code, 2026-12-06) (+3 more)

### Community 85 - "OpenWeatherClient"
Cohesion: 0.23
Nodes (6): EvaluateTests, FakeWeather, evaluate(), main(), OpenWeatherClient, Reading

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.17
Nodes (3): FieldOperatorCentralLivenessTests, Publisher, run()

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 88 - "audit_text.py"
Cohesion: 0.47
Nodes (10): _command(), _completed(), describe(), _mode(), _requested(), _station(), _stations(), _weather_cancelled() (+2 more)

### Community 90 - "monitor.js"
Cohesion: 0.38
Nodes (9): action(), banner(), describeError(), kv(), overallChip(), render(), renderPanel(), renderRegister() (+1 more)

### Community 91 - ".resolve_fault_if_needed"
Cohesion: 0.08
Nodes (24): Architecture as it stands, Bug fixed along the way (from phase 1a), Configuration reference (new in phase 2), Decisions taken with the team, Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks (+16 more)

### Community 93 - "main"
Cohesion: 0.16
Nodes (4): ApiKeySource, console_routes(), edit(), main()

### Community 95 - "WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)"
Cohesion: 0.06
Nodes (30): 0. What runs where, 1.1 Code and image, 1.2 Private files (never commit them; all are gitignored), 1.3 `.env.railway`, 1. One-time setup on BOTH PCs, 2. Before starting: is Railway up?, 3.1 Start WS_001 (terminal 1), 3.2 Start WS_002 (terminal 2) (+22 more)

### Community 96 - "json"
Cohesion: 0.19
Nodes (6): AdminClientError, CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu()

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "CentralAdminServer"
Cohesion: 0.24
Nodes (24): Design, Design, Design, API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`) (+16 more)

### Community 101 - "_handler_type"
Cohesion: 0.30
Nodes (14): _handler_type(), _actor(), _api(), _audit_command(), _authorize(), _client_ip(), do_DELETE(), do_GET() (+6 more)

### Community 102 - "app.js"
Cohesion: 0.11
Nodes (47): Decisions, Prompt (as given by the team), Release 2: "All stations" actions in Central (Claude Code, 2026-12-06), What was changed, act(), actAll(), api(), applyFiltersFromHash() (+39 more)

### Community 103 - "EventFeed"
Cohesion: 0.10
Nodes (10): EventFeed, EventPanelServer, do_GET(), _reply(), render_panel(), start_panel(), EventFeedTests, PanelPageTests (+2 more)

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

### Community 108 - "WM_WS_E.py"
Cohesion: 0.26
Nodes (7): configure_logging(), main(), _poll_worker(), start_command_thread(), command_loop(), run(), toggle_key()

### Community 110 - "Release 2: Front, Central logs and Monitor registration fixes (Claude Code)"
Cohesion: 0.29
Nodes (6): Diagnosis, Prompt (as given by the team, summarised), Release 2: Front, Central logs and Monitor registration fixes (Claude Code), Security notes (course slides), Verification, What was done

### Community 111 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.17
Nodes (11): Architecture as it stands, Configuration reference (new in phase 2), Decisions taken with the team, Front & Monitor fixes after team testing (2026-12-05), Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks (+3 more)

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
Cohesion: 0.21
Nodes (6): Phase 1c: audit log, Phase 1c: audit log, AuditLog, _canonical(), _hash(), _now()

### Community 116 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.29
Nodes (6): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification

### Community 117 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.40
Nodes (4): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)

### Community 120 - "Database"
Cohesion: 0.06
Nodes (11): new_station_key(), StationKeyDatabaseTests, DenyReasonMigrationTests, Database, _irrigation(), _operator(), _station(), IrrigationRecord (+3 more)

### Community 121 - "WM_FO.py"
Cohesion: 0.11
Nodes (16): reported_ip(), CentralUnavailable, _ActiveRequests, run(), console_snapshot(), _file_mode(), _FileRuns, _interactive_loop() (+8 more)

### Community 123 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 125 - "ApiCentralClient"
Cohesion: 0.34
Nodes (3): ApiClientTests, ApiCentralClient, _seg()

### Community 126 - "Release 1 resilience fixes after the assessment (Claude Code)"
Cohesion: 0.40
Nodes (4): Decisions taken with the team during planning, Prompt (as given by the team), Release 1 resilience fixes after the assessment (Claude Code), What was implemented

### Community 128 - "CentralServices"
Cohesion: 0.20
Nodes (5): Live run (on one Mac), Prompt, Release 2: QA pass against both correction guides (Claude Code), What was done, CentralServices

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
Cohesion: 0.24
Nodes (4): OfficeTests, owm(), CityState, WeatherError

### Community 134 - "os"
Cohesion: 0.15
Nodes (10): reloading_server_tls_context(), server_tls_context(), TLSSettings, build_test_pki(), client_context(), openssl_available(), server_context(), _second_pki() (+2 more)

### Community 135 - "Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)"
Cohesion: 0.40
Nodes (4): Decisions, Prompt (as given by the team), Release 2: "All stations" actions in Central (Claude Code, 2026-12-06), What was changed

### Community 136 - "Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code)"
Cohesion: 0.40
Nodes (4): Output, Prompt (summary of the team's request), Release 2: Railway deployment of the Front and Registry, and RUNBOOK.md (Claude Code), Security mapping (course slides)

### Community 137 - "Release 2: irrigation logic fixes (Claude Code, 2026-12-06)"
Cohesion: 0.33
Nodes (5): Bugs found, Prompt (as given by the team), Release 2: irrigation logic fixes (Claude Code, 2026-12-06), What the sentence meant, What was changed

### Community 138 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.20
Nodes (9): Architecture as it stands, Configuration reference (new in phase 2), Decisions taken with the team, Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks, Release 2, phase 2: progress and handoff (+1 more)

### Community 139 - "Release 2: progress and handoff"
Cohesion: 0.22
Nodes (8): Architecture as it stands, Configuration reference (new in Release 2), Main files added or changed, Notes for phase 3 (WM_W + weather hold), Open items / risks, Phase 1b: per-station encryption, Release 2: progress and handoff, Status

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

### Community 144 - ".initialize"
Cohesion: 0.21
Nodes (8): Operators "last seen", Operators "last seen", Operators "last seen", Operators "last seen", Operators "last seen", Operators "last seen", Connection, Operator

### Community 146 - "Release 2: Front, Central logs and Monitor registration fixes (Claude Code)"
Cohesion: 0.29
Nodes (6): Diagnosis, Prompt (as given by the team, summarised), Release 2: Front, Central logs and Monitor registration fixes (Claude Code), Security notes (course slides), Verification, What was done

### Community 147 - "menu.py"
Cohesion: 0.38
Nodes (5): execute_choice(), menu_loop(), _register_from_terminal(), start_menu(), _status_summary()

### Community 149 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.29
Nodes (6): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification

### Community 151 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.29
Nodes (6): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification

### Community 152 - "CentralSocketServer"
Cohesion: 0.15
Nodes (3): KeyChangedAtCentralTests, CentralSocketServer, _enable_keepalive()

### Community 153 - "Release 2, phase 3: WM_W weather office and the weather hold (Claude Code)"
Cohesion: 0.33
Nodes (5): Design decisions, Prompt, Release 2, phase 3: WM_W weather office and the weather hold (Claude Code), Security (mapped to the course's security slides), Verification

### Community 154 - "client_tls_context"
Cohesion: 0.24
Nodes (6): clean_location(), client_tls_context(), FailureLimiter, Phase 1a: Registry, PKI/TLS, authentication, Phase 1a: Registry, PKI/TLS, authentication, FailureLimiterTests

### Community 155 - "weather.js"
Cohesion: 0.70
Nodes (4): fmt(), post(), render(), weatherChip()

### Community 156 - "logging"
Cohesion: 0.12
Nodes (10): encryption_required(), ReloadableFile, write_atomic(), _parse(), SecuritySettings, valid_ttl(), configure_logging(), main() (+2 more)

### Community 157 - "derive_verifier"
Cohesion: 0.18
Nodes (7): compute_proof(), credential_matches(), derive_verifier(), new_credential(), new_salt(), verify_proof(), CredentialAndProofTests

### Community 158 - "RuntimeServicesTests"
Cohesion: 0.08
Nodes (20): Demo script (in this order, about 12 minutes), Findings left for the team (not changed by me), How it was checked, Release 1 regression (graded again in Release 2), Release 2: Deployment and General, Release 2 QA report (both correction guides), Release 2: Resilience (3 points; Release 1 lost points here), Release 2: Security (+12 more)

### Community 159 - "_outbox_loop"
Cohesion: 0.17
Nodes (5): Phase 3: WM_W weather office (2026-12-06), Phase 3: WM_W weather office (2026-12-06), Phase 3: WM_W weather office (2026-12-06), CentralOutboxLoopTests, _outbox_loop()

### Community 161 - "StateManager"
Cohesion: 0.10
Nodes (7): _weather_alert(), WeatherAlert, monitor_loop(), RegisterOutcome, StateManager, _utc_now(), test_restores_latest_persisted_volume_per_station()

### Community 162 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 165 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 166 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 167 - "environment"
Cohesion: 0.33
Nodes (6): REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, WS_AUTO_REGISTER, WS_AUTO_RENEW_TOKEN, environment

### Community 168 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 169 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 170 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 171 - "Release 2: QA pass against both correction guides (Claude Code)"
Cohesion: 0.40
Nodes (4): Live run (on one Mac), Prompt, Release 2: QA pass against both correction guides (Claude Code), What was done

### Community 173 - "Release 1 resilience fixes after the assessment (Claude Code)"
Cohesion: 0.40
Nodes (4): Decisions taken with the team during planning, Prompt (as given by the team), Release 1 resilience fixes after the assessment (Claude Code), What was implemented

### Community 175 - "Release 1 resilience fixes after the assessment (Claude Code)"
Cohesion: 0.40
Nodes (4): Decisions taken with the team during planning, Prompt (as given by the team), Release 1 resilience fixes after the assessment (Claude Code), What was implemented

### Community 176 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.40
Nodes (4): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)

### Community 177 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.40
Nodes (4): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)

### Community 178 - "Changes"
Cohesion: 0.40
Nodes (4): Changes, Diagnosis (read-only), Prompt, Release 2: "nothing can connect to WM_Central" on Railway (Claude Code, 2026-12-10)

### Community 181 - "Release 2: runbook for the two-PC Docker test (Claude Code)"
Cohesion: 0.50
Nodes (3): Prompt (as given by the team), Release 2: runbook for the two-PC Docker test (Claude Code), What was done

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 1054 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **44 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `feed()` connect `feed` to `EngineKafkaService`, `StateManagerTests`, `OfficeTests`, `FieldOperator`, `CentralClient`, `.registry_register`, `envelope`, `WateringStationEngine`, `CentralKafkaService`, `web_console.py`, `WateringStationMonitor`, `logging`, `api_central.py`, `WM_Central/kafka_service.py`, `threading`, `.perform_health_check`, `feed`, `ControlAndMonitoringTests`, `test_fo_file_runs.py`, `test_wm_w.py`, `WeatherOffice`, `.test_central_crash_during_irrigation_then_result_after_restart`, `WeatherHoldTests`, `.resolve_fault_if_needed`, `main`, `EngineServer`, `CentralAdminServer`, `EventFeed`, `RegistryServer`?**
  _High betweenness centrality (0.067) - this node is a cross-community bridge._
- **Are the 46 inferred relationships involving `StateManager` (e.g. with `Architecture as it stands` and `Architecture as it stands`) actually correct?**
  _`StateManager` has 46 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `WaterManagement` be split into smaller, more focused modules?**
  _Cohesion score 0.09523809523809523 - nodes in this community are weakly interconnected._
- **Why does `Database` connect `Database` to `StateManagerTests`, `database.py`, `os`, `.initialize`, `WateringStationEngine`, `CentralKafkaService`, `logging`, `_outbox_loop`, `StateManager`, `WM_Central/kafka_service.py`, `KafkaPublisher`, `threading`, `IrrigationController`, `AuditedAdminAndRegistryTests`, `MonitorRegistrationTests`, `MonitorConfig`, `WM_WS_M.py`, `connect_station`, `json`, `.restore_keys`?**
  _High betweenness centrality (0.049) - this node is a cross-community bridge._
- **Are the 25 inferred relationships involving `Database` (e.g. with `AuditTestCase` and `RealKafkaLifecycleTests`) actually correct?**
  _`Database` has 25 INFERRED edges - model-reasoned connections that need verification._
- **Should `EngineKafkaService` be split into smaller, more focused modules?**
  _Cohesion score 0.10722610722610723 - nodes in this community are weakly interconnected._