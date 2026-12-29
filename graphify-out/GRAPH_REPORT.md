# Graph Report - UA_SD  (2026-12-13)

## Corpus Check
- 166 files · ~127,075 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 11 file(s) not represented in the graph (top: (none) 5, .example 2, .properties 2)

## Summary
- 3143 nodes · 9365 edges · 164 communities (109 shown, 55 thin omitted)
- Extraction: 86% EXTRACTED · 14% INFERRED · 0% AMBIGUOUS · INFERRED: 1276 edges (avg confidence: 0.87)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `a5c2db58`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- How to run it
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
- EngineKafkaService
- WateringStationEngine
- WM_W.py
- VerifyKafkaCertificate.java
- CentralKafkaService
- project_context_and_monitor_impl.md
- ApiError
- FakeCentralClient
- .enroll
- monitor
- Any
- WM_WS_M.py
- Task: Connect WM_Central and WM_FO Through Kafka
- CentralAdminApiTests
- create_frame
- api_central.py
- FakeConsumer
- Task: Implement the Field Operator (WM_FO)
- test_fo_file_runs.py
- ._one
- logging
- KafkaPublisher
- threading
- IrrigationController
- diagnose_railway.py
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
- WeatherOffice
- RuntimeServicesTests
- start_command_thread
- services
- environment
- LogConsumer
- setup-railway-local.sh
- ApiCentralTests
- ws1-monitor
- RequestFileTests
- .handle_activation_bytes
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
- parse_args
- kafka-init
- context
- .initialize
- b64e
- server.js
- ._apply_central_link
- test_wm_w.py
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- EndToEndKafkaEncryptionTests
- .test_an_outbox_error_does_not_stop_the_heartbeat
- monitor.js
- _BoundedHTTPServer
- WaterManagement (SD 26/27) - notes for Claude Code
- .registry_register
- RecordingPublisher
- WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)
- admin_client.py
- .test_contract_shapes
- volumes
- CentralAdminServer
- json
- _handler_type
- app.js
- EventFeed
- MonitorHeartbeatTests
- front
- TLSHotReloadTests
- package.json
- CentralRecoveryTests
- FakeProducer
- Release 2: Front, Central logs and Monitor registration fixes (Claude Code)
- ReloadableFile
- SchemaTests
- Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)
- fo
- AuditLog
- Release 2, phase 2: API_Central and the public Front (Claude Code)
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)
- _RegistryHTTPServer
- kafka_security_config
- Database
- WM_FO.py
- gen_certs.sh
- ._accept_loop
- ApiCentralClient
- Release 1 resilience fixes after the assessment
- main
- x-app-defaults
- engine
- environment
- volumes
- OfficeTests
- security.py
- ._ensure_central_registration
- Release 2: irrigation logic fixes (Claude Code, 2026-12-06)
- ._all
- context
- FakeCentral
- WaterManagement (SD 26/27) - notes for Claude Code
- WateringStationMonitor
- MonitorWithoutEngineTests
- menu.py
- OneMessage
- reset_feed
- parse_args
- FailureLimiter
- weather.js
- show_event
- ReloadingServerContext
- _FakeApi
- CentralServices
- environment
- .setUp
- _handler_type
- WaterManagement (SD 26/27) - notes for Claude Code
- WaterManagement (SD 26/27) - notes for Claude Code
- WaterManagement (SD 26/27) - notes for Claude Code
- KafkaWorker
- CentralSocketServer
- RecordMessage
- OneMessageConsumer
- Keyring

## God Nodes (most connected - your core abstractions)
1. `envelope()` - 125 edges
2. `Database` - 116 edges
3. `StateManager` - 116 edges
4. `feed()` - 109 edges
5. `CentralKafkaService` - 86 edges
6. `FieldOperator` - 78 edges
7. `EngineKafkaService` - 77 edges
8. `WateringStationEngine` - 74 edges
9. `IrrigationController` - 66 edges
10. `WateringStationMonitor` - 65 edges

## Surprising Connections (you probably didn't know these)
- `What was done` --references--> `_execute_command()`  [INFERRED]
  prompts/release2_front_monitor_fixes.md → WM_Central/admin_api.py
- `What was added` --references--> `parse_query_time()`  [INFERRED]
  prompts/release2_audit_query.md → WM_Central/audit.py
- `What was implemented` --references--> `AuditLog`  [INFERRED]
  prompts/release2_phase1c_audit.md → WM_Central/audit.py
- `What was changed` --references--> `actAll()`  [INFERRED]
  prompts/release2_central_bulk_actions.md → WM_Front/public/app.js
- `What the PDF asks (pages 4–5) and where it is done` --references--> `renderWeather()`  [INFERRED]
  prompts/release2_phase3_weather.md → WM_Front/public/app.js

## Import Cycles
- 2-file cycle: `WM_Central/admin_api.py -> WM_Central/api_central.py -> WM_Central/admin_api.py`

## Communities (164 total, 55 thin omitted)

### Community 0 - "How to run it"
Cohesion: 0.20
Nodes (9): Architecture, Deploy with Central in the cloud, How to run it, One-time setup, Overview, Requirements, Run a component without Docker, Run the whole system locally (+1 more)

### Community 2 - "StateManagerTests"
Cohesion: 0.08
Nodes (5): ApiCentralWeatherTests, CommandOutcome, DisconnectOutcome, RegisterOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.07
Nodes (20): auth_hello_message(), auth_response_message(), fault_message(), fault_resolved_message(), proof_from_credential(), AuditedAdminAndRegistryTests, AuditedSocketTests, AuditStoreTests (+12 more)

### Community 4 - "feed"
Cohesion: 0.13
Nodes (9): feed(), ws_intelligible_again(), auth_fail_message(), fault_ack_message(), fault_nack_message(), nack_message(), Actor, MonitorConnection (+1 more)

### Community 5 - "database.py"
Cohesion: 0.11
Nodes (17): WeatherTokenConfigTests, EffectiveStatusWeatherTests, WeatherHoldTests, AdminState, DenyReason, EndReason, IrrigationStatus, StationCredential (+9 more)

### Community 6 - "FieldOperator"
Cohesion: 0.09
Nodes (12): FieldOperatorFeedTests, FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), _Publisher, StationMenuSealedReplyTests, _age_seconds() (+4 more)

### Community 7 - "environment"
Cohesion: 0.04
Nodes (47): kafka, KAFKA_ADVERTISED_LISTENERS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME (+39 more)

### Community 8 - "CentralClient"
Cohesion: 0.10
Nodes (9): ConnectionClosedError, derive_verifier(), new_credential(), new_salt(), CentralClientTests, server(), HeartbeatClientTests, CentralClient (+1 more)

### Community 9 - ".registry_register"
Cohesion: 0.15
Nodes (5): CredentialStoreTests, _registry_error(), _seconds(), CredentialStore, main()

### Community 10 - "services"
Cohesion: 0.10
Nodes (33): create_host_path, depends_on, profiles, volumes, volumes, depends_on, profiles, volumes (+25 more)

### Community 12 - "envelope"
Cohesion: 0.16
Nodes (4): envelope(), FaultOutcome, CentralKafkaTests, submit()

### Community 13 - "receive_message"
Cohesion: 0.09
Nodes (21): auth_challenge_message(), auth_ok_message(), heartbeat_ack_message(), hello_ack_message(), receive_frame(), receive_message(), recv_exact(), send_message() (+13 more)

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.15
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 16 - "EngineKafkaService"
Cohesion: 0.13
Nodes (4): EngineFeedTests, EngineWeatherTests, _command_age_seconds(), EngineKafkaService

### Community 17 - "WateringStationEngine"
Cohesion: 0.11
Nodes (5): RealKafkaLifecycleTests, engine_config(), EngineTests, EngineConfig, WateringStationEngine

### Community 18 - "WM_W.py"
Cohesion: 0.12
Nodes (9): ConsoleServer, start_console(), ApiKeySource, console_routes(), _fmt(), format_cities(), format_status(), main() (+1 more)

### Community 20 - "CentralKafkaService"
Cohesion: 0.14
Nodes (5): describe(), CentralKafkaService, notify(), LatestTelemetry, _outbox_loop()

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 22 - "ApiError"
Cohesion: 0.14
Nodes (12): refuse(), ApiError, optional_positive_int(), optional_positive_number(), require_str(), request_available_stations(), console_routes(), cancel_file() (+4 more)

### Community 25 - ".enroll"
Cohesion: 0.09
Nodes (4): FaultTests, IrrigationTests, worker(), StationTests

### Community 26 - "monitor"
Cohesion: 0.33
Nodes (6): command, image, init, ports, restart, monitor

### Community 28 - "Any"
Cohesion: 0.20
Nodes (3): _irrigation(), utc_now(), IrrigationRecord

### Community 29 - "WM_WS_M.py"
Cohesion: 0.20
Nodes (10): parse_bool(), reloading_server_tls_context(), SecurityConfigurationError, pair(), ApiRequest, build_parser(), build_parser(), main() (+2 more)

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.22
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 32 - "create_frame"
Cohesion: 0.13
Nodes (10): calculate_lrc(), create_frame(), InvalidLRCError, MalformedFrameError, parse_frame(), ProtocolError, FramingTests, MessageFactoryTests (+2 more)

### Community 33 - "api_central.py"
Cohesion: 0.08
Nodes (53): valid_ws_id(), Files, Prompt (as given by the team), Release 2: audit log query — time range, exact event type, export (Claude Code), What was added, What was there before, AuditFromWhereTests, _actor() (+45 more)

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.25
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "test_fo_file_runs.py"
Cohesion: 0.16
Nodes (12): ParseRequestLinesTests, _mode(), _now(), request_wait(), FileRequest, load_requests(), parse_request_lines(), read_request_file() (+4 more)

### Community 38 - "logging"
Cohesion: 0.07
Nodes (27): decode(), encode(), message_key(), MessageValidationError, validate(), _aad(), encryption_required(), is_sealed() (+19 more)

### Community 39 - "KafkaPublisher"
Cohesion: 0.23
Nodes (3): KafkaPublisher, report(), KafkaUnavailable

### Community 40 - "threading"
Cohesion: 0.12
Nodes (10): PanelOptionTests, _fails(), build_parser(), parse_args(), ControlRefused, IrrigationState, build_parser(), _env_bool() (+2 more)

### Community 41 - "IrrigationController"
Cohesion: 0.14
Nodes (10): EngineControlsTests, _engine(), IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, IrrigationResult (+2 more)

### Community 42 - "diagnose_railway.py"
Cohesion: 0.29
Nodes (9): token_fingerprint(), check_api(), check_auth(), check_kafka(), http_get(), main(), read_env_file(), report() (+1 more)

### Community 44 - "weather"
Cohesion: 0.07
Nodes (26): create_host_path, context, dockerfile, API_CENTRAL_URL, OPENWEATHER_API_KEY_FILE, WEATHER_API_TOKEN, WM_W_CITIES_FILE, WM_W_INTERVAL (+18 more)

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.10
Nodes (8): FieldOperatorInteractiveTests, start(), close_worker(), enter_q(), poll_once(), start(), start(), start()

### Community 48 - "WaterManagement Release 2 — Deployment and test runbook"
Cohesion: 0.11
Nodes (17): 0. What runs where, 2. One-time PKI (one person, one PC), 3.1 Variables, 3.2 Networking (Settings → Networking), 3.3 Exposing the Registry, 3.4 Deploy and check the logs, 3. Railway: Central service (Central + Registry + API_Central), 4. Railway: Front service (new) (+9 more)

### Community 51 - "EngineKeyStore"
Cohesion: 0.07
Nodes (7): new_station_key(), SingleStationKeyring, _Fixture, KeyChangedAtEngineTests, DictKeyring, SealingTests, EngineKeyStore

### Community 52 - "FileRun"
Cohesion: 0.14
Nodes (3): FileRunTests, FileRun, run_file()

### Community 53 - "RegistryClient"
Cohesion: 0.17
Nodes (4): RegistryApiTests, RegistryClientTests, _json(), RegistryClient

### Community 54 - "StateManager"
Cohesion: 0.05
Nodes (31): utc_timestamp(), ws_out_of_service(), location_key(), _weather_alert(), StationView, WeatherAlert, _audit_menu(), _confirmed() (+23 more)

### Community 55 - "deliver"
Cohesion: 0.13
Nodes (9): call(), deliver(), FieldOperatorConsoleTests, answer(), FieldOperatorTrackerTests, RecordingPublisher, FileRunRouteTests, run() (+1 more)

### Community 56 - "WeatherOffice"
Cohesion: 0.15
Nodes (9): Design decisions, Prompt, Release 2, phase 3: WM_W weather office and the weather hold (Claude Code), Security (mapped to the course's security slides), Verification, What the PDF asks (pages 4–5) and where it is done, _fmt(), _now() (+1 more)

### Community 59 - "start_command_thread"
Cohesion: 0.67
Nodes (3): start_command_thread(), command_loop(), run()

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
Cohesion: 0.11
Nodes (9): _start(), StationMenuRequestTests, EngineManualStartTests, StationControls, failure(), guarded(), route(), start() (+1 more)

### Community 69 - "TLSSettings"
Cohesion: 0.29
Nodes (6): client_tls_context(), server_tls_context(), tls_settings_from_env(), TLSSettings, TLSSettingsTests, 1. The error you got on Railway

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - "CityList"
Cohesion: 0.26
Nodes (4): CityListTests, CityList, clean_city(), location_key()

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

### Community 78 - "parse_args"
Cohesion: 0.18
Nodes (4): ApiCentralConfigTests, Release2ConfigTests, CentralConfig, parse_args()

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.19
Nodes (15): context, dockerfile, build, build, build, build, build, build (+7 more)

### Community 82 - "b64e"
Cohesion: 0.19
Nodes (6): b64e(), compute_proof(), credential_matches(), new_nonce(), verify_proof(), CredentialAndProofTests

### Community 83 - "server.js"
Cohesion: 0.05
Nodes (38): add(), category(), connect(), dispatch(), matches(), stop(), API_PATH, clientIp() (+30 more)

### Community 84 - "._apply_central_link"
Cohesion: 0.33
Nodes (3): EngineOutageLogTests, events(), _utc_now()

### Community 85 - "test_wm_w.py"
Cohesion: 0.17
Nodes (11): ConfigTests, EvaluateTests, FakeWeather, build_parser(), parse_args(), WeatherConfig, evaluate(), main() (+3 more)

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.16
Nodes (3): FieldOperatorCentralLivenessTests, Publisher, run()

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 90 - "monitor.js"
Cohesion: 0.33
Nodes (11): action(), banner(), describeError(), kv(), overallChip(), render(), renderAuth(), renderPanel() (+3 more)

### Community 93 - ".registry_register"
Cohesion: 0.33
Nodes (4): clean_location(), _station(), RegistryResult, Station

### Community 95 - "WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)"
Cohesion: 0.06
Nodes (30): 0. What runs where, 1.1 Code and image, 1.2 Private files (never commit them; all are gitignored), 1.3 `.env.railway`, 1. One-time setup on BOTH PCs, 2. Before starting: is Railway up?, 3.1 Start WS_001 (terminal 1), 3.2 Start WS_002 (terminal 2) (+22 more)

### Community 96 - "admin_client.py"
Cohesion: 0.22
Nodes (7): format_status_response(), AdminClientError, CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu()

### Community 97 - ".test_contract_shapes"
Cohesion: 0.25
Nodes (5): health_check_message(), register_ack_message(), register_nack_message(), register_ws_message(), BuilderTests

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "CentralAdminServer"
Cohesion: 0.13
Nodes (13): Design, AdminConflict, _audit_rows(), CentralAdminServer, _execute_command(), _execute_system_command(), _execute_tamper(), _irrigation_row() (+5 more)

### Community 101 - "_handler_type"
Cohesion: 0.28
Nodes (14): _handler_type(), _actor(), _api(), _audit_command(), _authorize(), _client_ip(), do_DELETE(), do_GET() (+6 more)

### Community 102 - "app.js"
Cohesion: 0.10
Nodes (50): Decisions, Prompt (as given by the team), Release 2: "All stations" actions in Central (Claude Code, 2026-12-06), What was changed, act(), actAll(), api(), applyFiltersFromHash() (+42 more)

### Community 103 - "EventFeed"
Cohesion: 0.06
Nodes (23): EventFeed, EventPanelServer, do_GET(), _reply(), events_payload(), render_panel(), start_panel(), EventFeedTests (+15 more)

### Community 105 - "front"
Cohesion: 0.17
Nodes (12): API_CENTRAL_URL, API_READ_TOKEN, PORT, container_name, environment, image, init, networks (+4 more)

### Community 107 - "package.json"
Cohesion: 0.17
Nodes (11): description, engines, node, main, name, private, scripts, start (+3 more)

### Community 110 - "Release 2: Front, Central logs and Monitor registration fixes (Claude Code)"
Cohesion: 0.29
Nodes (6): Diagnosis, Prompt (as given by the team, summarised), Release 2: Front, Central logs and Monitor registration fixes (Claude Code), Security notes (course slides), Verification, What was done

### Community 113 - "Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code)"
Cohesion: 0.33
Nodes (5): Decisions taken with the team, Prompts (as given by the team), Release 2, phase 1a: WM_Registry, own PKI/TLS and challenge-response authentication (Claude Code), Security mechanisms used (from the slides), What was implemented

### Community 114 - "fo"
Cohesion: 0.22
Nodes (9): command, entrypoint, image, init, networks, ports, profiles, restart (+1 more)

### Community 115 - "AuditLog"
Cohesion: 0.13
Nodes (9): Design (mapped to the slides), Prompt (as given by the team), Release 2, phase 1c: structured audit log at WM_Central (Claude Code), Requirement (PDF), What was implemented, AuditLog, _canonical(), _hash() (+1 more)

### Community 116 - "Release 2, phase 2: API_Central and the public Front (Claude Code)"
Cohesion: 0.29
Nodes (6): Bug found during the live check, Prompts (as given by the team), Release 2, phase 2: API_Central and the public Front (Claude Code), Requirement (PDF), Security mechanisms (mapped to the slides), Verification

### Community 117 - "Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)"
Cohesion: 0.40
Nodes (4): Decision taken with the team, Design (mapped to the PDF and the slides), Prompt (as given by the team), Release 2, phase 1b: per-station encryption of the Central ↔ station channel (Claude Code)

### Community 119 - "kafka_security_config"
Cohesion: 0.18
Nodes (5): kafka_security_config(), KafkaConfigurationError, _validate_ca_trust(), RealKafkaPartitioningTests, KafkaWorkerTests

### Community 120 - "Database"
Cohesion: 0.16
Nodes (4): Database, epoch_to_iso(), IssuedToken, RegistrationResult

### Community 121 - "WM_FO.py"
Cohesion: 0.12
Nodes (15): CentralUnavailable, _ActiveRequests, run(), console_snapshot(), _file_mode(), _FileRuns, _interactive_loop(), _interactive_mode() (+7 more)

### Community 125 - "ApiCentralClient"
Cohesion: 0.20
Nodes (6): ApiClientTests, ApiCentralClient, CentralRejected, CentralUnavailable, _seg(), CentralLink

### Community 128 - "main"
Cohesion: 0.15
Nodes (5): _parse(), SecuritySettings, valid_ttl(), main(), _poll_worker()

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
Cohesion: 0.22
Nodes (4): OfficeTests, owm(), CityState, WeatherError

### Community 134 - "security.py"
Cohesion: 0.17
Nodes (6): write_atomic(), b64d(), new_auth_token(), build_test_pki(), openssl_available(), _served_certificate()

### Community 136 - "._ensure_central_registration"
Cohesion: 0.16
Nodes (5): Prompt, Release 2 – Monitor console: Register / Log in screen (Claude Code), Result, MonitorOutageLogTests, reconnect()

### Community 137 - "Release 2: irrigation logic fixes (Claude Code, 2026-12-06)"
Cohesion: 0.33
Nodes (5): Bugs found, Prompt (as given by the team), Release 2: irrigation logic fixes (Claude Code, 2026-12-06), What the sentence meant, What was changed

### Community 138 - "._all"
Cohesion: 0.23
Nodes (4): _fault(), _operator(), Fault, Operator

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

### Community 143 - "WateringStationMonitor"
Cohesion: 0.12
Nodes (7): MonitorStatusTests, MonitorFeedTests, names(), MonitorFaultWithoutCentralTests, _clock(), utc_timestamp(), WateringStationMonitor

### Community 147 - "menu.py"
Cohesion: 0.44
Nodes (5): execute_choice(), menu_loop(), _register_from_terminal(), start_menu(), _status_summary()

### Community 153 - "parse_args"
Cohesion: 0.36
Nodes (4): FieldOperatorConfigTests, build_parser(), FieldOperatorConfig, parse_args()

### Community 155 - "weather.js"
Cohesion: 0.70
Nodes (4): fmt(), post(), render(), weatherChip()

### Community 157 - "show_event"
Cohesion: 0.53
Nodes (3): _n(), _print(), show_event()

### Community 167 - "environment"
Cohesion: 0.29
Nodes (7): REGISTRY_ENROLLMENT_TOKEN, WM_CA_LOCATION, WM_REQUIRE_TLS, WS_AUTO_LOGIN, WS_AUTO_REGISTER, WS_AUTO_RENEW_TOKEN, environment

### Community 172 - ".setUp"
Cohesion: 0.13
Nodes (3): _Closable, FakeProducer, DatabaseKeyring

### Community 179 - "_handler_type"
Cohesion: 0.40
Nodes (12): security_headers(), _handler_type(), _bearer(), _checked_path(), do_DELETE(), do_GET(), do_POST(), do_PUT() (+4 more)

### Community 185 - "KafkaWorker"
Cohesion: 0.30
Nodes (3): KafkaWorker, TopicPartition, KafkaWorkerCommitModeTests

### Community 186 - "CentralSocketServer"
Cohesion: 0.17
Nodes (5): client_context(), server_context(), wait_until(), WMWSIntegrationTests, CentralSocketServer

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 785 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **55 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `feed()` connect `feed` to `EngineKafkaService`, `database.py`, `FieldOperator`, `security.py`, `OfficeTests`, `CentralClient`, `._ensure_central_registration`, `.registry_register`, `envelope`, `receive_message`, `WateringStationMonitor`, `EngineKafkaService`, `WateringStationEngine`, `WM_W.py`, `CentralKafkaService`, `ApiError`, `CentralAdminApiTests`, `api_central.py`, `CentralServices`, `test_fo_file_runs.py`, `logging`, `threading`, `.perform_health_check`, `EngineKeyStore`, `FileRun`, `StateManager`, `WeatherOffice`, `RegistryServer`, `._apply_central_link`, `.test_central_crash_during_irrigation_then_result_after_restart`, `CentralAdminServer`, `json`, `EventFeed`, `_RegistryHTTPServer`, `ApiCentralClient`?**
  _High betweenness centrality (0.074) - this node is a cross-community bridge._
- **Are the 22 inferred relationships involving `Database` (e.g. with `RealKafkaLifecycleTests` and `EndToEndKafkaEncryptionTests`) actually correct?**
  _`Database` has 22 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `StateManagerTests` be split into smaller, more focused modules?**
  _Cohesion score 0.07619738751814223 - nodes in this community are weakly interconnected._
- **Why does `Database` connect `Database` to `main`, `CentralAdminServer`, `database.py`, `security.py`, `._one`, `threading`, `._all`, `.setUp`, `SchemaTests`, `WateringStationEngine`, `.initialize`, `WM_WS_M.py`, `CentralKafkaService`, `StateManager`, `EndToEndKafkaEncryptionTests`, `CentralSocketServer`, `Any`, `.registry_register`?**
  _High betweenness centrality (0.060) - this node is a cross-community bridge._
- **Are the 17 inferred relationships involving `StateManager` (e.g. with `ApiCentralWeatherTests` and `RealKafkaLifecycleTests`) actually correct?**
  _`StateManager` has 17 INFERRED edges - model-reasoned connections that need verification._
- **Should `test_socket_server.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06564287865100873 - nodes in this community are weakly interconnected._