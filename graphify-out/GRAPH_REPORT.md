# Graph Report - UA_SD  (2026-12-29)

## Corpus Check
- 159 files · ~122,306 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 11 file(s) not represented in the graph (top: (none) 5, .example 2, .properties 2)

## Summary
- 3103 nodes · 9310 edges · 153 communities (105 shown, 48 thin omitted)
- Extraction: 87% EXTRACTED · 13% INFERRED · 0% AMBIGUOUS · INFERRED: 1255 edges (avg confidence: 0.87)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `65924158`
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
- MonitorConfig
- WateringStationEngine
- main
- VerifyKafkaCertificate.java
- CentralKafkaService
- project_context_and_monitor_impl.md
- ApiError
- .test_success_failure_key_and_disconnect_are_audited_with_ip
- .enroll
- monitor
- ConsoleServer
- WM_Central.py
- Task: Connect WM_Central and WM_FO Through Kafka
- CentralAdminApiTests
- create_frame
- api_central.py
- FakeConsumer
- Task: Implement the Field Operator (WM_FO)
- test_fo_file_runs.py
- WaterManagement Release 2 — Lab PCs (Windows, PowerShell)
- message_crypto.py
- KafkaPublisher
- test_component_consoles.py
- IrrigationController
- kafka_transport.py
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
- EventPanelServer
- start_command_thread
- services
- environment
- LogConsumer
- setup-railway-local.sh
- ApiCentralTests
- ws1-monitor
- ApiCentralWeatherTests
- .start_irrigation
- StationControls
- parse_args
- fo.js
- CityList
- environment
- .initialize
- central
- ws1-engine
- ws2-engine
- fo
- MessageValidationError
- kafka-init
- context
- EngineServer
- security.py
- server.js
- ._apply_central_link
- test_wm_w.py
- .test_central_crash_during_irrigation_then_result_after_restart
- engine.js
- EndToEndKafkaEncryptionTests
- .test_an_outbox_error_does_not_stop_the_heartbeat
- monitor.js
- .registry_register
- WaterManagement (SD 26/27) - notes for Claude Code
- _station
- RecordingPublisher
- WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)
- ._all
- SingleStationKeyring
- volumes
- DatabaseTestCase
- WM_W/config.py
- .handle_activation_bytes
- app.js
- EventFeed
- ConsoleServerTests
- front
- LiveStreamTests
- package.json
- CentralRecoveryTests
- _Fixture
- SealingTests
- SchemaTests
- Release 2, phase 1a: WM_Registry, PKI/TLS and challenge-response authentication
- fo
- AuditLog
- Release 2, phase 2: API_Central and the public Front
- Release 2, phase 1b: per-station encryption of the Central ↔ station channel
- kafka_security_config
- Database
- WM_FO.py
- gen_certs.sh
- ApiCentralClient
- Release 2: audit log query
- Release 2, phase 1c: structured audit log in WM_Central
- threading
- x-app-defaults
- engine
- environment
- volumes
- OfficeTests
- security.py
- Release 2, phase 3: WM_W weather office and the weather hold
- context
- FakeCentral
- WateringStationMonitor
- MonitorWithoutEngineTests
- menu.py
- OneMessage
- parse_args
- FailureLimiter
- weather.js
- show_event
- _FakeApi
- environment
- FakeProducer
- _handler_type
- KafkaWorker
- ._one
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
- `1. The error you got on Railway` --references--> `server_tls_context()`  [INFERRED]
  RUNBOOK 2.md → common/security.py
- `1. The error you got on Railway` --references--> `tls_settings_from_env()`  [INFERRED]
  RUNBOOK 2.md → common/security.py
- `EngineFeedTests` --uses--> `WateringStationEngine`  [INFERRED]
  tests/test_component_event_feeds.py → WM_WS/WM_WS_E/engine.py
- `EngineFeedTests` --uses--> `FlowMeter`  [INFERRED]
  tests/test_component_event_feeds.py → WM_WS/WM_WS_E/flow_meter.py
- `EngineFeedTests` --uses--> `IrrigationController`  [INFERRED]
  tests/test_component_event_feeds.py → WM_WS/WM_WS_E/irrigation.py

## Import Cycles
- 2-file cycle: `WM_Central/admin_api.py -> WM_Central/api_central.py -> WM_Central/admin_api.py`

## Communities (153 total, 48 thin omitted)

### Community 0 - "How to run it"
Cohesion: 0.18
Nodes (10): Architecture, Deploy with Central in the cloud, How to run it, One-time setup, Overview, Requirements, Run a component without Docker, Run the whole system locally (+2 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.10
Nodes (6): EngineKafkaTests, FakePublisher, EngineWeatherTests, _command_age_seconds(), EngineKafkaService, SolenoidValve

### Community 2 - "StateManagerTests"
Cohesion: 0.11
Nodes (5): CommandOutcome, DisconnectOutcome, FaultOutcome, RegisterOutcome, StateManagerTests

### Community 3 - "test_socket_server.py"
Cohesion: 0.15
Nodes (11): auth_hello_message(), auth_response_message(), fault_resolved_message(), proof_from_credential(), authenticate_socket(), wait_until(), DisconnectTests, FaultTests (+3 more)

### Community 4 - "feed"
Cohesion: 0.06
Nodes (18): feed(), auth_fail_message(), fault_ack_message(), fault_nack_message(), nack_message(), register_ack_message(), register_nack_message(), BuilderTests (+10 more)

### Community 5 - "database.py"
Cohesion: 0.15
Nodes (16): WeatherTokenConfigTests, EffectiveStatusWeatherTests, AdminState, DenyReason, EndReason, IrrigationStatus, StationCredential, StationStatus (+8 more)

### Community 6 - "FieldOperator"
Cohesion: 0.11
Nodes (12): encode(), FieldOperatorFeedTests, FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), StationMenuSealedReplyTests, submit() (+4 more)

### Community 7 - "environment"
Cohesion: 0.04
Nodes (47): kafka, KAFKA_ADVERTISED_LISTENERS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME (+39 more)

### Community 8 - "CentralClient"
Cohesion: 0.12
Nodes (5): ConnectionClosedError, CentralClientTests, serve(), HeartbeatClientTests, CentralClient

### Community 9 - ".registry_register"
Cohesion: 0.13
Nodes (6): CredentialStoreTests, describe_auth_failure(), _registry_error(), _seconds(), CredentialStore, main()

### Community 10 - "services"
Cohesion: 0.10
Nodes (33): create_host_path, depends_on, profiles, volumes, volumes, depends_on, profiles, volumes (+25 more)

### Community 13 - "receive_message"
Cohesion: 0.10
Nodes (21): auth_challenge_message(), auth_ok_message(), heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), receive_frame(), receive_message(), recv_exact() (+13 more)

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.15
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 16 - "MonitorConfig"
Cohesion: 0.12
Nodes (5): MonitorOutageLogTests, MonitorFeedTests, MonitorFaultWithoutCentralTests, FakeCentralClient, MonitorConfig

### Community 17 - "WateringStationEngine"
Cohesion: 0.10
Nodes (5): RealKafkaLifecycleTests, WMWSIntegrationTests, engine_config(), EngineTests, WateringStationEngine

### Community 18 - "main"
Cohesion: 0.19
Nodes (6): ApiKeySource, _fmt(), format_cities(), format_status(), main(), run_menu()

### Community 20 - "CentralKafkaService"
Cohesion: 0.11
Nodes (7): describe(), utc_timestamp(), ws_intelligible_again(), CentralKafkaService, notify(), LatestTelemetry, _outbox_loop()

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 22 - "ApiError"
Cohesion: 0.17
Nodes (14): ApiError, ApiRequest, optional_positive_int(), optional_positive_number(), require_str(), sse(), console_routes(), cancel_file() (+6 more)

### Community 23 - ".test_success_failure_key_and_disconnect_are_audited_with_ip"
Cohesion: 0.18
Nodes (4): fault_message(), AuditedSocketTests, _wait(), BadInputTests

### Community 25 - ".enroll"
Cohesion: 0.09
Nodes (4): FaultTests, IrrigationTests, worker(), StationTests

### Community 26 - "monitor"
Cohesion: 0.33
Nodes (6): command, image, init, ports, restart, monitor

### Community 28 - "ConsoleServer"
Cohesion: 0.12
Nodes (13): events_payload(), refuse(), ConsoleServer, _dispatch(), do_GET(), do_POST(), _json(), _read_json() (+5 more)

### Community 29 - "WM_Central.py"
Cohesion: 0.14
Nodes (8): ReloadableFile, _parse(), SecuritySettings, valid_ttl(), CentralServices, configure_logging(), main(), _poll_worker()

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
Cohesion: 0.06
Nodes (71): ws_unintelligible(), valid_ws_id(), AuditFromWhereTests, _Owner, AdminConflict, _execute_command(), _execute_system_command(), _execute_tamper() (+63 more)

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.25
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "test_fo_file_runs.py"
Cohesion: 0.12
Nodes (13): ParseRequestLinesTests, RequestFileTests, _mode(), _now(), request_wait(), FileRequest, load_requests(), parse_request_lines() (+5 more)

### Community 37 - "WaterManagement Release 2 — Lab PCs (Windows, PowerShell)"
Cohesion: 0.12
Nodes (15): 1. Setup (both PCs), 2. Check Railway, 3. PC1 — stations, 4. PC2 — Field Operators and WM_W, 5. Admin, 6. Stop, restart, kill, Field Operators and WM_W (PC2), OP_001 (terminal 1) (+7 more)

### Community 38 - "message_crypto.py"
Cohesion: 0.14
Nodes (11): _aad(), is_sealed(), must_seal(), NoStationKey, open_sealed(), parse_outer(), seal(), UndecryptableMessage (+3 more)

### Community 39 - "KafkaPublisher"
Cohesion: 0.16
Nodes (3): KafkaPublisher, report(), FakeProducer

### Community 40 - "test_component_consoles.py"
Cohesion: 0.16
Nodes (9): EngineFeedTests, names(), PanelOptionTests, _engine(), build_parser(), EngineConfig, parse_args(), ControlRefused (+1 more)

### Community 41 - "IrrigationController"
Cohesion: 0.14
Nodes (7): IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, IrrigationResult, IrrigationTelemetry

### Community 42 - "kafka_transport.py"
Cohesion: 0.12
Nodes (14): kafka_security_config(), KafkaConfigurationError, KafkaUnavailable, _validate_ca_trust(), token_fingerprint(), check_api(), check_auth(), check_kafka() (+6 more)

### Community 44 - "weather"
Cohesion: 0.07
Nodes (26): create_host_path, context, dockerfile, API_CENTRAL_URL, OPENWEATHER_API_KEY_FILE, WEATHER_API_TOKEN, WM_W_CITIES_FILE, WM_W_INTERVAL (+18 more)

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.25
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.09
Nodes (10): FieldOperatorInteractiveTests, start(), request_available_stations(), close_worker(), enter_q(), poll_once(), start(), start() (+2 more)

### Community 48 - "WaterManagement Release 2 — Deployment and test runbook"
Cohesion: 0.11
Nodes (18): 0. What runs where, 1. The error you got on Railway, 2. One-time PKI (one person, one PC), 3.1 Variables, 3.2 Networking (Settings → Networking), 3.3 Exposing the Registry, 3.4 Deploy and check the logs, 3. Railway: Central service (Central + Registry + API_Central) (+10 more)

### Community 52 - "FileRun"
Cohesion: 0.14
Nodes (3): FileRunTests, FileRun, run_file()

### Community 53 - "RegistryClient"
Cohesion: 0.16
Nodes (4): RegistryApiTests, RegistryClientTests, _json(), RegistryClient

### Community 54 - "StateManager"
Cohesion: 0.07
Nodes (26): ws_out_of_service(), _audit_menu(), _confirmed(), control_loop(), execute_control_line(), execute_menu_choice(), format_station_table(), log_station_table() (+18 more)

### Community 55 - "deliver"
Cohesion: 0.13
Nodes (9): call(), deliver(), FieldOperatorConsoleTests, answer(), FieldOperatorTrackerTests, RecordingPublisher, FileRunRouteTests, run() (+1 more)

### Community 56 - "WeatherOffice"
Cohesion: 0.27
Nodes (3): _fmt(), _now(), WeatherOffice

### Community 58 - "EventPanelServer"
Cohesion: 0.17
Nodes (6): EventPanelServer, do_GET(), _reply(), render_panel(), start_panel(), PanelPageTests

### Community 59 - "start_command_thread"
Cohesion: 0.40
Nodes (4): start_command_thread(), command_loop(), run(), toggle_key()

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
Cohesion: 0.10
Nodes (11): EngineControlsTests, _Publisher, _start(), StationMenuRequestTests, EngineManualStartTests, StationControls, failure(), guarded() (+3 more)

### Community 69 - "parse_args"
Cohesion: 0.16
Nodes (5): ApiCentralConfigTests, _fails(), Release2ConfigTests, CentralConfig, parse_args()

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - "CityList"
Cohesion: 0.27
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

### Community 78 - "MessageValidationError"
Cohesion: 0.26
Nodes (5): decode(), message_key(), MessageValidationError, validate(), KafkaContractTests

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.19
Nodes (15): context, dockerfile, build, build, build, build, build, build (+7 more)

### Community 82 - "security.py"
Cohesion: 0.15
Nodes (9): b64e(), compute_proof(), credential_matches(), derive_verifier(), new_credential(), new_nonce(), new_salt(), verify_proof() (+1 more)

### Community 83 - "server.js"
Cohesion: 0.05
Nodes (38): add(), category(), connect(), dispatch(), matches(), stop(), API_PATH, clientIp() (+30 more)

### Community 84 - "._apply_central_link"
Cohesion: 0.33
Nodes (3): EngineOutageLogTests, events(), _utc_now()

### Community 85 - "test_wm_w.py"
Cohesion: 0.19
Nodes (7): EvaluateTests, FakeWeather, CentralLink, evaluate(), main(), OpenWeatherClient, Reading

### Community 86 - ".test_central_crash_during_irrigation_then_result_after_restart"
Cohesion: 0.16
Nodes (3): FieldOperatorCentralLivenessTests, Publisher, run()

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 90 - "monitor.js"
Cohesion: 0.33
Nodes (11): action(), banner(), describeError(), kv(), overallChip(), render(), renderAuth(), renderPanel() (+3 more)

### Community 91 - ".registry_register"
Cohesion: 0.22
Nodes (6): clean_location(), epoch_to_iso(), _station(), IssuedToken, RegistryResult, Station

### Community 93 - "_station"
Cohesion: 0.29
Nodes (3): location_key(), _weather_alert(), WeatherAlert

### Community 95 - "WaterManagement Release 2 — Test runbook (2 lab PCs + Railway)"
Cohesion: 0.06
Nodes (30): 0. What runs where, 1.1 Code and image, 1.2 Private files (never commit them; all are gitignored), 1.3 `.env.railway`, 1. One-time setup on BOTH PCs, 2. Before starting: is Railway up?, 3.1 Start WS_001 (terminal 1), 3.2 Start WS_002 (terminal 2) (+22 more)

### Community 96 - "._all"
Cohesion: 0.26
Nodes (4): _fault(), _operator(), Fault, Operator

### Community 98 - "volumes"
Cohesion: 0.21
Nodes (15): create_host_path, volumes, bind, read_only, source, target, type, volumes (+7 more)

### Community 99 - "DatabaseTestCase"
Cohesion: 0.09
Nodes (7): reset_feed(), RuntimeServicesTests, WeatherHoldTests, CentralAdminServer, FakeClock, FakePublisher, FakePublisher

### Community 100 - "WM_W/config.py"
Cohesion: 0.36
Nodes (5): ConfigTests, build_parser(), parse_args(), WeatherConfig, read_api_key()

### Community 102 - "app.js"
Cohesion: 0.12
Nodes (46): act(), actAll(), api(), applyFiltersFromHash(), applySession(), bulkActions(), changed(), checkSession() (+38 more)

### Community 104 - "ConsoleServerTests"
Cohesion: 0.22
Nodes (3): ConsoleServerTests, origin_matches_host(), render_page()

### Community 105 - "front"
Cohesion: 0.17
Nodes (12): API_CENTRAL_URL, API_READ_TOKEN, PORT, container_name, environment, image, init, networks (+4 more)

### Community 106 - "LiveStreamTests"
Cohesion: 0.29
Nodes (3): LiveStreamTests, parse_messages(), run_stream()

### Community 107 - "package.json"
Cohesion: 0.17
Nodes (11): description, engines, node, main, name, private, scripts, start (+3 more)

### Community 110 - "SealingTests"
Cohesion: 0.13
Nodes (3): new_station_key(), DictKeyring, SealingTests

### Community 114 - "fo"
Cohesion: 0.22
Nodes (9): command, entrypoint, image, init, networks, ports, profiles, restart (+1 more)

### Community 115 - "AuditLog"
Cohesion: 0.21
Nodes (4): AuditLog, _canonical(), _hash(), _now()

### Community 120 - "Database"
Cohesion: 0.12
Nodes (5): Database, _irrigation(), utc_now(), IrrigationRecord, RegistrationResult

### Community 121 - "WM_FO.py"
Cohesion: 0.10
Nodes (14): CentralUnavailable, _ActiveRequests, run(), console_snapshot(), _file_mode(), _FileRuns, _is_quit(), main() (+6 more)

### Community 125 - "ApiCentralClient"
Cohesion: 0.25
Nodes (4): ApiClientTests, ApiCentralClient, CentralRejected, _seg()

### Community 128 - "threading"
Cohesion: 0.10
Nodes (13): encryption_required(), reported_ip(), _Closable, _audit_rows(), format_status_response(), AdminClientError, _format_ts(), parse_query_time() (+5 more)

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

### Community 134 - "security.py"
Cohesion: 0.07
Nodes (25): write_atomic(), client_tls_context(), new_auth_token(), parse_bool(), reloading_server_tls_context(), ReloadingServerContext, SecurityConfigurationError, server_tls_context() (+17 more)

### Community 140 - "context"
Cohesion: 0.60
Nodes (5): context, dockerfile, build, build, build

### Community 143 - "WateringStationMonitor"
Cohesion: 0.14
Nodes (4): MonitorStatusTests, _clock(), utc_timestamp(), WateringStationMonitor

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

### Community 179 - "_handler_type"
Cohesion: 0.10
Nodes (15): security_headers(), _BoundedHTTPServer, _handler_type(), _bearer(), _checked_path(), do_DELETE(), do_GET(), do_POST() (+7 more)

### Community 185 - "KafkaWorker"
Cohesion: 0.30
Nodes (3): KafkaWorker, TopicPartition, KafkaWorkerCommitModeTests

### Community 186 - "._one"
Cohesion: 0.11
Nodes (3): StationKeyDatabaseTests, wait_until(), DatabaseKeyring

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 760 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **48 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `feed()` connect `feed` to `EngineKafkaService`, `database.py`, `FieldOperator`, `CentralClient`, `.registry_register`, `envelope`, `MonitorConfig`, `WateringStationEngine`, `main`, `CentralKafkaService`, `ApiError`, `ConsoleServer`, `WM_Central.py`, `api_central.py`, `test_fo_file_runs.py`, `message_crypto.py`, `test_component_consoles.py`, `.perform_health_check`, `MonitorRegistrationTests`, `FileRun`, `StateManager`, `WeatherOffice`, `EventPanelServer`, `.start_irrigation`, `EngineServer`, `._apply_central_link`, `.test_central_crash_during_irrigation_then_result_after_restart`, `SingleStationKeyring`, `EventFeed`, `threading`, `OfficeTests`, `WateringStationMonitor`, `_handler_type`?**
  _High betweenness centrality (0.068) - this node is a cross-community bridge._
- **Are the 22 inferred relationships involving `Database` (e.g. with `RealKafkaLifecycleTests` and `EndToEndKafkaEncryptionTests`) actually correct?**
  _`Database` has 22 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `EngineKafkaService` be split into smaller, more focused modules?**
  _Cohesion score 0.1010230179028133 - nodes in this community are weakly interconnected._
- **Why does `envelope()` connect `envelope` to `EngineKafkaService`, `database.py`, `FieldOperator`, `WateringStationEngine`, `CentralKafkaService`, `KafkaPublisher`, `test_component_consoles.py`, `kafka_transport.py`, `deliver`, `ApiCentralTests`, `.start_irrigation`, `StationControls`, `MessageValidationError`, `.test_central_crash_during_irrigation_then_result_after_restart`, `EndToEndKafkaEncryptionTests`, `.handle_activation_bytes`, `CentralRecoveryTests`, `SealingTests`, `WM_FO.py`, `threading`?**
  _High betweenness centrality (0.045) - this node is a cross-community bridge._
- **Are the 17 inferred relationships involving `StateManager` (e.g. with `ApiCentralWeatherTests` and `RealKafkaLifecycleTests`) actually correct?**
  _`StateManager` has 17 INFERRED edges - model-reasoned connections that need verification._
- **Should `StateManagerTests` be split into smaller, more focused modules?**
  _Cohesion score 0.10676532769556026 - nodes in this community are weakly interconnected._