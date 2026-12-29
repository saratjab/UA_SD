# Graph Report - UA_SD  (2026-12-13)

## Corpus Check
- 210 files · ~180,401 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 11 file(s) not represented in the graph (top: (none) 5, .example 2, .properties 2)

## Summary
- 3549 nodes · 9954 edges · 189 communities (137 shown, 52 thin omitted)
- Extraction: 85% EXTRACTED · 15% INFERRED · 0% AMBIGUOUS · INFERRED: 1526 edges (avg confidence: 0.88)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `ef7458d5`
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
- receive_message
- Detailed Implementation Prompt — WM_WS_M
- kafka-railway-listeners.sh
- EndToEndKafkaEncryptionTests
- WateringStationEngine
- B. Core functionality
- VerifyKafkaCertificate.java
- CentralKafkaService
- project_context_and_monitor_impl.md
- ApiError
- WateringStationMonitor
- .enroll
- monitor
- B. Core functionality
- .run
- Task: Connect WM_Central and WM_FO Through Kafka
- CentralAdminApiTests
- create_frame
- api_central.py
- FakeConsumer
- Task: Implement the Field Operator (WM_FO)
- test_fo_file_runs.py
- B. Core functionality
- decode
- KafkaPublisher
- unittest
- IrrigationController
- AuditedAdminAndRegistryTests
- .perform_health_check
- weather
- .test_authenticated_tls_publish_consume_and_invalid_credentials
- Task: Complete the Kafka Irrigation Lifecycle
- FieldOperatorInteractiveTests
- WaterManagement Release 2 — Deployment and test runbook
- MonitorRegistrationTests
- kafka-init-topics.sh
- EngineKeyStore
- FileRun
- RegistryClient
- StateManager
- deliver
- feed
- WeatherHoldTests
- main
- services
- environment
- LogConsumer
- setup-railway-local.sh
- ApiCentralTests
- ws1-monitor
- RequestFileTests
- envelope
- StationControls
- TLSSettings
- fo.js
- CityList
- environment
- RegistryServer
- central
- ws1-engine
- ws2-engine
- fo
- .start
- kafka-init
- context
- IrrigationTests
- derive_verifier
- server.js
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- test_wm_w.py
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- test_component_consoles.py
- .flush_outbox
- monitor.js
- EventPanelServer
- WaterManagement (SD 26/27) - notes for Claude Code
- ApiCentralWeatherTests
- RecordingPublisher
- WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)
- admin_client.py
- EngineServer
- volumes
- CentralAdminServer
- database.py
- _handler_type
- app.js
- EventFeed
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- front
- Release 2, phase 2: progress and handoff
- package.json
- CentralRecoveryTests
- FakeProducer
- Release 2: Front, Central logs and Monitor registration fixes (Claude Code)
- deliver
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- fo
- AuditLog
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- SealingTests
- kafka_security_config
- Database
- WM_FO.py
- gen_certs.sh
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- ApiCentralClient
- Release 1 resilience fixes after the assessment (Claude Code)
- Any
- _parse
- x-app-defaults
- engine
- environment
- volumes
- OfficeTests
- os
- Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)
- prompts/README.md
- Release 2: irrigation logic fixes (Claude Code, 2026-12-06)
- Operator
- _Fixture
- context
- FakeCentral
- WaterManagement (SD 26/27) - notes for Claude Code
- WateringStationMonitor
- .submit_concurrently
- Release 2: interface text cleanup in Central and the Monitor (Claude Code, 2026-12-13)
- MonitorWithoutEngineTests
- menu.py
- .setUp
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- OneMessage
- RealKafkaPartitioningTests
- reset_feed
- parse_args
- FailureLimiter
- weather.js
- Release 2: Front, Central logs and Monitor registration fixes (Claude Code)
- show_event
- RuntimeServicesTests
- _FakeApi
- CentralServices
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- _Publisher
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- environment
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- Release 2, phase 1c: structured audit log at WM_Central (Claude Code)
- Release 2: QA pass against both correction guides (Claude Code)
- FakeProducer
- Release 1 resilience fixes after the assessment (Claude Code)
- EngineManualStartTests
- Release 1 resilience fixes after the assessment (Claude Code)
- ConsoleServerTests
- Changes
- _handler_type
- Release 2: runbook for the two-PC Docker test (Claude Code)
- WaterManagement (SD 26/27) - notes for Claude Code
- WaterManagement (SD 26/27) - notes for Claude Code
- WaterManagement (SD 26/27) - notes for Claude Code
- KafkaWorker
- Phase 1b: per-station encryption
- RecordMessage
- OneMessageConsumer
- Keyring
- Release 2: progress and handoff
- Release 2: progress and handoff

## God Nodes (most connected - your core abstractions)
1. `envelope()` - 125 edges
2. `StateManager` - 124 edges
3. `Database` - 117 edges
4. `feed()` - 109 edges
5. `CentralKafkaService` - 88 edges
6. `FieldOperator` - 78 edges
7. `EngineKafkaService` - 77 edges
8. `WateringStationEngine` - 74 edges
9. `IrrigationController` - 66 edges
10. `WateringStationMonitor` - 65 edges

## Surprising Connections (you probably didn't know these)
- `What was changed` --references--> `actAll()`  [INFERRED]
  prompts/release2_central_bulk_actions.md → WM_Front/public/app.js
- `Front (`WM_Front/`, Node.js, no npm dependencies)` --references--> `renderWeather()`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS 2.md → WM_Front/public/app.js
- `Front (`WM_Front/`, Node.js, no npm dependencies)` --references--> `renderWeather()`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS 3.md → WM_Front/public/app.js
- `Front (`WM_Front/`, Node.js, no npm dependencies)` --references--> `renderWeather()`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS 4.md → WM_Front/public/app.js
- `Front (`WM_Front/`, Node.js, no npm dependencies)` --references--> `renderWeather()`  [INFERRED]
  RELEASE2_PHASE2_PROGRESS 5.md → WM_Front/public/app.js

## Import Cycles
- 2-file cycle: `WM_Central/admin_api.py -> WM_Central/api_central.py -> WM_Central/admin_api.py`

## Communities (189 total, 52 thin omitted)

### Community 0 - "WaterManagement"
Cohesion: 0.10
Nodes (20): Central's domain (for the Front and the admin client), Configuration and implementation entry points, Functional checks, One-time setup on each PC, Release 2: API_Central and the Front (phase 2), Release 2 security: WM_Registry and TLS, Release 2: tokens, hot reload, key mismatch and runtime controls, Release 2 variables on Railway (Central service) (+12 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.13
Nodes (4): EngineKafkaTests, FakePublisher, EngineWeatherTests, EngineKafkaService

### Community 2 - "StateManagerTests"
Cohesion: 0.11
Nodes (5): CommandOutcome, DisconnectOutcome, FaultOutcome, RegisterOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.14
Nodes (11): auth_hello_message(), auth_response_message(), fault_resolved_message(), authenticate_socket(), wait_until(), BadInputTests, DisconnectTests, FaultTests (+3 more)

### Community 4 - "feed"
Cohesion: 0.12
Nodes (9): auth_fail_message(), fault_ack_message(), fault_nack_message(), nack_message(), Actor, CentralSocketServer, _enable_keepalive(), MonitorConnection (+1 more)

### Community 5 - "database.py"
Cohesion: 0.09
Nodes (28): message_key(), Configuration reference (new in phase 2), Configuration reference (new in phase 2), Configuration reference (new in phase 2), Configuration reference (new in phase 2), Configuration reference (new in phase 2), Configuration reference (new in phase 2), ApiCentralConfigTests (+20 more)

### Community 6 - "FieldOperator"
Cohesion: 0.15
Nodes (9): encode(), FieldOperatorFeedTests, FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), CentralUnavailable, FieldOperator (+1 more)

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

### Community 13 - "receive_message"
Cohesion: 0.12
Nodes (18): auth_challenge_message(), auth_ok_message(), heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), receive_message(), send_message(), SocketTests (+10 more)

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.17
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 17 - "WateringStationEngine"
Cohesion: 0.09
Nodes (7): EngineOutageLogTests, events(), WMWSIntegrationTests, engine_config(), EngineTests, _utc_now(), WateringStationEngine

### Community 18 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 20 - "CentralKafkaService"
Cohesion: 0.11
Nodes (6): describe(), MessageValidationError, ws_intelligible_again(), CentralKafkaService, notify(), LatestTelemetry

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 22 - "ApiError"
Cohesion: 0.16
Nodes (13): refuse(), ApiError, optional_positive_int(), optional_positive_number(), require_str(), request_available_stations(), console_routes(), cancel_file() (+5 more)

### Community 23 - "WateringStationMonitor"
Cohesion: 0.11
Nodes (6): MonitorOutageLogTests, MonitorStatusTests, MonitorFeedTests, MonitorFaultWithoutCentralTests, FakeCentralClient, MonitorConfig

### Community 26 - "monitor"
Cohesion: 0.33
Nodes (6): command, image, init, ports, restart, monitor

### Community 28 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 29 - ".run"
Cohesion: 0.09
Nodes (18): Design decisions, Prompt, Release 2, phase 3: WM_W weather office and the weather hold (Claude Code), Security (mapped to the course's security slides), Verification, What the PDF asks (pages 4–5) and where it is done, Design decisions, Prompt (+10 more)

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.22
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 32 - "create_frame"
Cohesion: 0.09
Nodes (18): calculate_lrc(), create_frame(), fault_message(), health_check_message(), InvalidLRCError, MalformedFrameError, parse_frame(), ProtocolError (+10 more)

### Community 33 - "api_central.py"
Cohesion: 0.11
Nodes (40): ws_unintelligible(), _Owner, _actor(), _audit_denied(), _bearer(), _body(), _events(), _forbidden() (+32 more)

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.25
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "test_fo_file_runs.py"
Cohesion: 0.16
Nodes (12): ParseRequestLinesTests, _mode(), _now(), request_wait(), FileRequest, load_requests(), parse_request_lines(), read_request_file() (+4 more)

### Community 37 - "B. Core functionality"
Cohesion: 0.05
Nodes (39): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+31 more)

### Community 38 - "decode"
Cohesion: 0.08
Nodes (21): decode(), validate(), encryption_required(), is_sealed(), must_seal(), NoStationKey, parse_outer(), Bugs found (+13 more)

### Community 39 - "KafkaPublisher"
Cohesion: 0.23
Nodes (3): KafkaPublisher, report(), KafkaUnavailable

### Community 40 - "unittest"
Cohesion: 0.12
Nodes (7): reported_ip(), _fails(), Release2ConfigTests, wait_until(), build_parser(), _env_bool(), parse_args()

### Community 41 - "IrrigationController"
Cohesion: 0.13
Nodes (9): EngineFeedTests, _engine(), IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, IrrigationTelemetry (+1 more)

### Community 42 - "AuditedAdminAndRegistryTests"
Cohesion: 0.16
Nodes (5): AuditedAdminAndRegistryTests, AuditedSocketTests, AuditStoreTests, AuditTestCase, _wait()

### Community 43 - ".perform_health_check"
Cohesion: 0.15
Nodes (7): Bug fixed along the way (from phase 1a), Bug fixed along the way (from phase 1a), Bug fixed along the way (from phase 1a), Bug fixed along the way (from phase 1a), Bug fixed along the way (from phase 1a), Bug fixed along the way (from phase 1a), MonitorTests

### Community 44 - "weather"
Cohesion: 0.07
Nodes (26): create_host_path, context, dockerfile, API_CENTRAL_URL, OPENWEATHER_API_KEY_FILE, WEATHER_API_TOKEN, WM_W_CITIES_FILE, WM_W_INTERVAL (+18 more)

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.09
Nodes (10): FieldOperatorInteractiveTests, start(), close_worker(), enter_q(), poll_once(), start(), start(), start() (+2 more)

### Community 48 - "WaterManagement Release 2 — Deployment and test runbook"
Cohesion: 0.11
Nodes (17): 0. What runs where, 2. One-time PKI (one person, one PC), 3.1 Variables, 3.2 Networking (Settings → Networking), 3.3 Exposing the Registry, 3.4 Deploy and check the logs, 3. Railway: Central service (Central + Registry + API_Central), 4. Railway: Front service (new) (+9 more)

### Community 49 - "MonitorRegistrationTests"
Cohesion: 0.18
Nodes (3): Result, MonitorRegistrationTests, reconnect()

### Community 51 - "EngineKeyStore"
Cohesion: 0.13
Nodes (4): SingleStationKeyring, StationMenuSealedReplyTests, _submit_and_wait(), EngineKeyStore

### Community 52 - "FileRun"
Cohesion: 0.13
Nodes (3): FileRunTests, FileRun, run_file()

### Community 53 - "RegistryClient"
Cohesion: 0.10
Nodes (15): token_fingerprint(), check_api(), check_auth(), check_kafka(), http_get(), main(), read_env_file(), report() (+7 more)

### Community 54 - "StateManager"
Cohesion: 0.06
Nodes (27): ws_out_of_service(), KeyChangedAtCentralTests, StationView, _audit_menu(), _confirmed(), control_loop(), execute_control_line(), execute_menu_choice() (+19 more)

### Community 55 - "deliver"
Cohesion: 0.12
Nodes (8): ConsoleServer, call(), FieldOperatorConsoleTests, answer(), RecordingPublisher, FileRunRouteTests, run(), wait_until()

### Community 56 - "feed"
Cohesion: 0.15
Nodes (8): feed(), Release 2: Core (API_Central, Front, WM_W), Release 2: Core (API_Central, Front, WM_W), _fmt(), _now(), WeatherOffice, console_routes(), edit()

### Community 58 - "WeatherHoldTests"
Cohesion: 0.09
Nodes (6): Connection, RuntimeServicesTests, WeatherHoldTests, _weather_alert(), WeatherAlert, FakePublisher

### Community 59 - "main"
Cohesion: 0.15
Nodes (9): MessageCipher, DictKeyring, configure_logging(), main(), _poll_worker(), start_command_thread(), command_loop(), run() (+1 more)

### Community 60 - "services"
Cohesion: 0.10
Nodes (20): hostname, image, networks, ports, restart, volumes, name, networks (+12 more)

### Community 61 - "environment"
Cohesion: 0.17
Nodes (27): environment, AUDIT_LOG_PATH, CENTRAL_ADMIN_HOST, CENTRAL_ADMIN_PORT, CENTRAL_ADMIN_REQUIRE_HTTPS, CENTRAL_ADMIN_TOKEN, CENTRAL_SOCKET_PORT, CENTRAL_TLS_CERT_LOCATION (+19 more)

### Community 65 - "ws1-monitor"
Cohesion: 0.09
Nodes (24): condition, central, REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, depends_on, ws1-monitor, ws2-monitor (+16 more)

### Community 68 - "StationControls"
Cohesion: 0.13
Nodes (9): EngineControlsTests, _Publisher, _start(), StationMenuRequestTests, ControlRefused, StationControls, failure(), start() (+1 more)

### Community 69 - "TLSSettings"
Cohesion: 0.15
Nodes (17): clean_location(), client_tls_context(), parse_bool(), reloading_server_tls_context(), SecurityConfigurationError, server_tls_context(), tls_settings_from_env(), pair() (+9 more)

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - "CityList"
Cohesion: 0.27
Nodes (4): CityListTests, CityList, clean_city(), location_key()

### Community 72 - "environment"
Cohesion: 0.13
Nodes (15): KAFKA_ADVERTISED_LISTENERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME, KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, KAFKA_LISTENERS (+7 more)

### Community 73 - "RegistryServer"
Cohesion: 0.28
Nodes (3): Release 2 – Monitor/Central messages name the console buttons, Release 2 – Postman collection for WM_Registry (Security aspect 1), RegistryServer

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

### Community 78 - ".start"
Cohesion: 0.20
Nodes (11): events_payload(), _dispatch(), do_GET(), do_POST(), _json(), _read_json(), _send(), _stream() (+3 more)

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.19
Nodes (15): context, dockerfile, build, build, build, build, build, build (+7 more)

### Community 82 - "derive_verifier"
Cohesion: 0.13
Nodes (16): _aad(), open_sealed(), seal(), UndecryptableMessage, b64d(), b64e(), compute_proof(), credential_matches() (+8 more)

### Community 83 - "server.js"
Cohesion: 0.05
Nodes (38): add(), category(), connect(), dispatch(), matches(), stop(), API_PATH, clientIp() (+30 more)

### Community 84 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.15
Nodes (10): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code), What was implemented, Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team) (+2 more)

### Community 85 - "test_wm_w.py"
Cohesion: 0.10
Nodes (13): ConfigTests, FakeWeather, build_parser(), parse_args(), WeatherConfig, ApiKeySource, evaluate(), main() (+5 more)

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.16
Nodes (3): FieldOperatorCentralLivenessTests, Publisher, run()

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 88 - "test_component_consoles.py"
Cohesion: 0.17
Nodes (8): names(), PanelOptionTests, _Closable, build_parser(), EngineConfig, parse_args(), IrrigationResult, IrrigationState

### Community 89 - ".flush_outbox"
Cohesion: 0.16
Nodes (6): utc_timestamp(), Phase 3: WM_W weather office (2026-12-06), Phase 3: WM_W weather office (2026-12-06), Phase 3: WM_W weather office (2026-12-06), CentralOutboxLoopTests, _outbox_loop()

### Community 90 - "monitor.js"
Cohesion: 0.33
Nodes (11): action(), banner(), describeError(), kv(), overallChip(), render(), renderAuth(), renderPanel() (+3 more)

### Community 91 - "EventPanelServer"
Cohesion: 0.17
Nodes (6): EventPanelServer, do_GET(), _reply(), render_panel(), start_panel(), PanelPageTests

### Community 95 - "WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)"
Cohesion: 0.06
Nodes (30): 0. What runs where, 1.1 Code and image, 1.2 Private files (never commit them; all are gitignored), 1.3 `.env.railway`, 1. One-time setup on BOTH PCs, 2. Before starting: is Railway up?, 3.1 Start WS_001 (terminal 1), 3.2 Start WS_002 (terminal 2) (+22 more)

### Community 96 - "admin_client.py"
Cohesion: 0.24
Nodes (6): AdminClientError, CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu()

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "CentralAdminServer"
Cohesion: 0.18
Nodes (25): Design, Design, Design, API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`), API_Central (`WM_Central/api_central.py`) (+17 more)

### Community 100 - "database.py"
Cohesion: 0.10
Nodes (12): ReloadableFile, write_atomic(), SecuritySettings, ApiRequest, render_page(), run_stream(), sse(), configure_logging() (+4 more)

### Community 101 - "_handler_type"
Cohesion: 0.25
Nodes (14): _handler_type(), _actor(), _api(), _audit_command(), _authorize(), _client_ip(), do_DELETE(), do_GET() (+6 more)

### Community 102 - "app.js"
Cohesion: 0.11
Nodes (47): Decisions, Prompt (as given by the team), Release 2: "All stations" actions in Central (Claude Code, 2026-12-06), What was changed, act(), actAll(), api(), applyFiltersFromHash() (+39 more)

### Community 103 - "EventFeed"
Cohesion: 0.17
Nodes (4): EventFeed, EventFeedTests, LiveStreamTests, parse_messages()

### Community 104 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 105 - "front"
Cohesion: 0.17
Nodes (12): API_CENTRAL_URL, API_READ_TOKEN, PORT, container_name, environment, image, init, networks (+4 more)

### Community 106 - "Release 2, phase 2: progress and handoff"
Cohesion: 0.05
Nodes (36): "All stations" actions (2026-12-06), Architecture as it stands, Decisions taken with the team, Front & Monitor fixes after team testing (2026-12-05), Front (`WM_Front/`, Node.js, no npm dependencies), Irrigation logic fixes (2026-12-06), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold) (+28 more)

### Community 107 - "package.json"
Cohesion: 0.17
Nodes (11): description, engines, node, main, name, private, scripts, start (+3 more)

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
Cohesion: 0.21
Nodes (6): Phase 1c: audit log, Phase 1c: audit log, AuditLog, _canonical(), _hash(), _now()

### Community 116 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.29
Nodes (6): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification

### Community 117 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.33
Nodes (5): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code), What was implemented

### Community 119 - "kafka_security_config"
Cohesion: 0.23
Nodes (4): kafka_security_config(), KafkaConfigurationError, _validate_ca_trust(), KafkaWorkerTests

### Community 120 - "Database"
Cohesion: 0.05
Nodes (19): new_station_key(), RealKafkaLifecycleTests, StationKeyDatabaseTests, DenyReasonMigrationTests, Database, epoch_to_iso(), _fault(), _irrigation() (+11 more)

### Community 121 - "WM_FO.py"
Cohesion: 0.12
Nodes (12): start_console(), _ActiveRequests, run(), console_snapshot(), _FileRuns, _is_quit(), main(), _poll_worker() (+4 more)

### Community 123 - "Release 2, phase 1c: structured audit log at WM_Central (Claude Code)"
Cohesion: 0.33
Nodes (5): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented

### Community 125 - "ApiCentralClient"
Cohesion: 0.28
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
Cohesion: 0.14
Nodes (8): EvaluateTests, OfficeTests, owm(), CityState, _fmt(), format_cities(), format_status(), run_menu()

### Community 134 - "os"
Cohesion: 0.17
Nodes (5): build_test_pki(), openssl_available(), _second_pki(), _served_certificate(), TLSHotReloadTests

### Community 135 - "Release 2: "All stations" actions in Central (Claude Code, 2026-12-06)"
Cohesion: 0.40
Nodes (4): Decisions, Prompt (as given by the team), Release 2: "All stations" actions in Central (Claude Code, 2026-12-06), What was changed

### Community 136 - "prompts/README.md"
Cohesion: 0.14
Nodes (10): How these prompts were prepared, Prompt files, Suggested reading order, WaterManagement Development Prompts, Prompt, Release 2 – Monitor console: Register / Log in screen (Claude Code), Output, Prompt (summary of the team's request) (+2 more)

### Community 137 - "Release 2: irrigation logic fixes (Claude Code, 2026-12-06)"
Cohesion: 0.33
Nodes (5): Bugs found, Prompt (as given by the team), Release 2: irrigation logic fixes (Claude Code, 2026-12-06), What the sentence meant, What was changed

### Community 138 - "Operator"
Cohesion: 0.07
Nodes (31): Architecture as it stands, Decisions taken with the team, Front (`WM_Front/`, Node.js, no npm dependencies), Main files added or changed in phase 2, Notes for phase 3 (WM_W + weather hold), Open items / risks, Operators "last seen", Release 2, phase 2: progress and handoff (+23 more)

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

### Community 143 - "WateringStationMonitor"
Cohesion: 0.15
Nodes (3): _clock(), utc_timestamp(), WateringStationMonitor

### Community 145 - "Release 2: interface text cleanup in Central and the Monitor (Claude Code, 2026-12-13)"
Cohesion: 0.50
Nodes (3): Prompt (as given by the team, summarised), Release 2: interface text cleanup in Central and the Monitor (Claude Code, 2026-12-13), What was changed

### Community 147 - "menu.py"
Cohesion: 0.44
Nodes (5): execute_choice(), menu_loop(), _register_from_terminal(), start_menu(), _status_summary()

### Community 149 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.13
Nodes (12): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification, Bug found during the live check, Prompts (as given by the team) (+4 more)

### Community 152 - "reset_feed"
Cohesion: 0.10
Nodes (5): reset_feed(), FakeClock, MonitorHeartbeatTests, Publisher, FakePublisher

### Community 153 - "parse_args"
Cohesion: 0.36
Nodes (4): FieldOperatorConfigTests, build_parser(), FieldOperatorConfig, parse_args()

### Community 155 - "weather.js"
Cohesion: 0.70
Nodes (4): fmt(), post(), render(), weatherChip()

### Community 156 - "Release 2: Front, Central logs and Monitor registration fixes (Claude Code)"
Cohesion: 0.29
Nodes (6): Diagnosis, Prompt (as given by the team, summarised), Release 2: Front, Central logs and Monitor registration fixes (Claude Code), Security notes (course slides), Verification, What was done

### Community 157 - "show_event"
Cohesion: 0.53
Nodes (3): _n(), _print(), show_event()

### Community 158 - "RuntimeServicesTests"
Cohesion: 0.08
Nodes (20): ReloadingServerContext, Demo script (in this order, about 12 minutes), Findings left for the team (not changed by me), How it was checked, Release 1 regression (graded again in Release 2), Release 2: Deployment and General, Release 2 QA report (both correction guides), Release 2: Resilience (3 points; Release 1 lost points here) (+12 more)

### Community 161 - "CentralServices"
Cohesion: 0.16
Nodes (5): Live run (on one Mac), Prompt, Release 2: QA pass against both correction guides (Claude Code), What was done, CentralServices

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
Cohesion: 0.29
Nodes (7): REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, WS_AUTO_LOGIN, WS_AUTO_REGISTER, WS_AUTO_RENEW_TOKEN, environment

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

### Community 178 - "Changes"
Cohesion: 0.33
Nodes (5): Changes, Diagnosis (read-only), Follow-up: Field Operators stay "Unable to connect to WM_Central", Prompt, Release 2: "nothing can connect to WM_Central" on Railway (Claude Code, 2026-12-10)

### Community 179 - "_handler_type"
Cohesion: 0.18
Nodes (13): security_headers(), _handler_type(), _bearer(), _checked_path(), do_DELETE(), do_GET(), do_POST(), do_PUT() (+5 more)

### Community 181 - "Release 2: runbook for the two-PC Docker test (Claude Code)"
Cohesion: 0.50
Nodes (3): Prompt (as given by the team), Release 2: runbook for the two-PC Docker test (Claude Code), What was done

### Community 185 - "KafkaWorker"
Cohesion: 0.30
Nodes (3): KafkaWorker, TopicPartition, KafkaWorkerCommitModeTests

### Community 198 - "Release 2: progress and handoff"
Cohesion: 0.25
Nodes (7): Architecture as it stands, Configuration reference (new in Release 2), Main files added or changed, Notes for phase 3 (WM_W + weather hold), Open items / risks, Release 2: progress and handoff, Status

### Community 199 - "Release 2: progress and handoff"
Cohesion: 0.25
Nodes (7): Architecture as it stands, Configuration reference (new in Release 2), Main files added or changed, Notes for phase 3 (WM_W + weather hold), Open items / risks, Release 2: progress and handoff, Status

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 1045 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **52 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `effective_status()` connect `database.py` to `B. Core functionality`, `Release 2: progress and handoff`, `Release 2: progress and handoff`, `Operator`, `Release 2, phase 2: progress and handoff`, `B. Core functionality`, `StateManager`, `B. Core functionality`, `.run`?**
  _High betweenness centrality (0.077) - this node is a cross-community bridge._
- **Are the 25 inferred relationships involving `StateManager` (e.g. with `Architecture as it stands` and `Architecture as it stands`) actually correct?**
  _`StateManager` has 25 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `WaterManagement` be split into smaller, more focused modules?**
  _Cohesion score 0.09523809523809523 - nodes in this community are weakly interconnected._
- **Why does `feed()` connect `feed` to `EngineKafkaService`, `feed`, `database.py`, `FieldOperator`, `OfficeTests`, `CentralClient`, `.registry_register`, `envelope`, `WateringStationMonitor`, `EndToEndKafkaEncryptionTests`, `WateringStationEngine`, `CentralKafkaService`, `ApiError`, `api_central.py`, `CentralServices`, `test_fo_file_runs.py`, `decode`, `unittest`, `.perform_health_check`, `MonitorRegistrationTests`, `_handler_type`, `FileRun`, `EngineKeyStore`, `StateManager`, `envelope`, `RegistryServer`, `.start`, `.test_central_crash_during_irrigation_then_result_after_restart`, `test_component_consoles.py`, `EventPanelServer`, `EngineServer`, `CentralAdminServer`, `database.py`, `EventFeed`, `Any`?**
  _High betweenness centrality (0.057) - this node is a cross-community bridge._
- **Are the 23 inferred relationships involving `Database` (e.g. with `AuditTestCase` and `RealKafkaLifecycleTests`) actually correct?**
  _`Database` has 23 INFERRED edges - model-reasoned connections that need verification._
- **Should `EngineKafkaService` be split into smaller, more focused modules?**
  _Cohesion score 0.12989840348330914 - nodes in this community are weakly interconnected._