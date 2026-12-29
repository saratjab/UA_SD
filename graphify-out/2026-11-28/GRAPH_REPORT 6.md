# Graph Report - UA_SD  (2026-11-28)

## Corpus Check
- 102 files · ~72,749 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 9 file(s) not represented in the graph (top: (none) 3, .example 2, .properties 2)

## Summary
- 1948 nodes · 5276 edges · 97 communities (68 shown, 29 thin omitted)
- Extraction: 86% EXTRACTED · 14% INFERRED · 0% AMBIGUOUS · INFERRED: 748 edges (avg confidence: 0.88)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `25a3e0c6`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- WaterManagement
- EngineKafkaService
- StateManagerTests
- CentralSocketServer
- protocol.py
- database.py
- FieldOperator
- Database
- CentralClient
- WateringStationMonitor
- IrrigationTests
- KafkaTopicInitTests
- envelope
- MonitorTests
- Detailed Implementation Prompt — WM_WS_M
- kafka-railway-listeners.sh
- SocketTests
- WateringStationEngine
- KafkaPublisher
- VerifyKafkaCertificate.java
- StateManager
- project_context_and_monitor_impl.md
- StationTests
- engine
- test_admin_api.py
- WM_FO.py
- Task: Connect WM_Central and WM_FO Through Kafka
- CentralAdminApiTests
- create_frame
- ProtocolTests
- FakeConsumer
- Task: Implement the Field Operator (WM_FO)
- prompts/README.md
- B. Core functionality
- test_kafka_secure_integration.py
- KafkaWorker
- test_engine_kafka_service.py
- IrrigationController
- .test_authenticated_tls_publish_consume_and_invalid_credentials
- StateManager
- admin_api.py
- OneMessage
- Task: Complete the Kafka Irrigation Lifecycle
- FieldOperatorInteractiveTests
- test_wm_ws_integration.py
- EventFeed
- kafka-init-topics.sh
- WM_WS_E.py
- feed
- WM_Central/kafka_service.py
- test_fo_file_runs.py
- deliver
- central.js
- ApiError
- EngineServer
- services
- environment
- LogConsumer
- setup-railway-local.sh
- web_console.py
- ws1-monitor
- load_requests
- ._event
- StationControls
- _handler_type
- fo.js
- .start
- environment
- WaterManagement — run commands (Railway + 2 lab PCs)
- central
- ws1-engine
- ws2-engine
- fo
- EventPanelServer
- kafka-init
- context
- fo
- ConsoleServerTests
- console.js
- healthcheck
- OneMessageConsumer
- .check_central_liveness
- engine.js
- .mark_no_result
- ._apply_central_link
- monitor.js
- FakePublisher
- WaterManagement (SD 26/27) - notes for Claude Code
- EngineControlsTests
- RecordingPublisher

## God Nodes (most connected - your core abstractions)
1. `envelope()` - 93 edges
2. `Database` - 70 edges
3. `FieldOperator` - 69 edges
4. `StateManager` - 67 edges
5. `WateringStationEngine` - 67 edges
6. `EngineKafkaService` - 63 edges
7. `feed()` - 63 edges
8. `IrrigationController` - 60 edges
9. `CentralKafkaService` - 57 edges
10. `FlowMeter` - 51 edges

## Surprising Connections (you probably didn't know these)
- `Core functionality (3 pts)` --references--> `effective_status()`  [INFERRED]
  TEST_SCENARIOS.md → WM_Central/state_manager.py
- `main()` --uses--> `KafkaUnavailable`  [INFERRED]
  WM_Central/WM_Central.py → common/kafka_transport.py
- `RealKafkaLifecycleTests` --uses--> `Database`  [INFERRED]
  tests/test_kafka_real_integration.py → WM_Central/database.py
- `WMWSIntegrationTests` --uses--> `Database`  [INFERRED]
  tests/test_wm_ws_integration.py → WM_Central/database.py
- `RealKafkaLifecycleTests` --uses--> `CentralKafkaService`  [INFERRED]
  tests/test_kafka_real_integration.py → WM_Central/kafka_service.py

## Import Cycles
- None detected.

## Communities (97 total, 29 thin omitted)

### Community 0 - "WaterManagement"
Cohesion: 0.13
Nodes (14): Configuration and implementation entry points, Functional checks, One-time setup on each PC, Open Central's web console, Repository layout, Requirements, Run Dockerized FO and WS instances against Railway, Run the complete system locally with Docker (+6 more)

### Community 1 - "EngineKafkaService"
Cohesion: 0.15
Nodes (4): EngineKafkaTests, FakePublisher, EngineKafkaService, SolenoidValve

### Community 2 - "StateManagerTests"
Cohesion: 0.12
Nodes (3): CommandOutcome, FaultOutcome, StateManagerTests

### Community 3 - "CentralSocketServer"
Cohesion: 0.06
Nodes (21): fault_ack_message(), fault_message(), fault_nack_message(), fault_resolved_message(), nack_message(), register_ack_message(), register_nack_message(), register_ws_message() (+13 more)

### Community 4 - "protocol.py"
Cohesion: 0.15
Nodes (10): ConnectionClosedError, heartbeat_ack_message(), heartbeat_message(), hello_ack_message(), InvalidLRCError, MalformedFrameError, ProtocolError, receive_frame() (+2 more)

### Community 5 - "database.py"
Cohesion: 0.10
Nodes (15): utc_now(), AdminState, DenyReason, EndReason, IrrigationStatus, RegistrationResult, StationStatus, StationView (+7 more)

### Community 6 - "FieldOperator"
Cohesion: 0.10
Nodes (11): encode(), FieldOperatorFeedTests, names(), FieldOperatorKafkaTests, Publisher, worker_factory(), publish(), _age_seconds() (+3 more)

### Community 7 - "Database"
Cohesion: 0.07
Nodes (9): Database, _fault(), _irrigation(), _operator(), _station(), Fault, IrrigationRecord, Operator (+1 more)

### Community 8 - "CentralClient"
Cohesion: 0.13
Nodes (3): CentralClientTests, server(), CentralClient

### Community 9 - "WateringStationMonitor"
Cohesion: 0.11
Nodes (7): MonitorStatusTests, MonitorFeedTests, FakeCentralClient, MonitorConfig, utc_timestamp(), WateringStationMonitor, main()

### Community 12 - "envelope"
Cohesion: 0.09
Nodes (6): envelope(), CentralKafkaService, notify(), CentralKafkaTests, submit(), _outbox_loop()

### Community 14 - "Detailed Implementation Prompt — WM_WS_M"
Cohesion: 0.17
Nodes (12): Approved message contract, Central client, Concurrency, logging, and errors, Configuration, Detailed Implementation Prompt — WM_WS_M, Engine server and health monitoring, Framing and JSON messages, Inspect before editing (+4 more)

### Community 15 - "kafka-railway-listeners.sh"
Cohesion: 0.09
Nodes (25): fail(), KAFKA_OPTS, KAFKA_SSL_CLIENT_AUTH, KAFKA_SSL_KEY_PASSWORD, KAFKA_SSL_KEYSTORE_LOCATION, KAFKA_SSL_KEYSTORE_PASSWORD, KAFKA_SSL_KEYSTORE_TYPE, KAFKA_SSL_TRUSTSTORE_LOCATION (+17 more)

### Community 16 - "SocketTests"
Cohesion: 0.21
Nodes (8): receive_message(), send_message(), SocketTests, monitor(), answer(), answer_checks(), monitor(), monitor()

### Community 17 - "WateringStationEngine"
Cohesion: 0.12
Nodes (5): RealKafkaLifecycleTests, engine_config(), EngineTests, EngineConfig, WateringStationEngine

### Community 18 - "KafkaPublisher"
Cohesion: 0.14
Nodes (3): KafkaPublisher, report(), FakeProducer

### Community 20 - "StateManager"
Cohesion: 0.09
Nodes (7): RegisterOutcome, StateManager, FakeClock, Publisher, CentralEventFeedTests, FakePublisher, test_restores_latest_persisted_volume_per_station()

### Community 21 - "project_context_and_monitor_impl.md"
Cohesion: 0.18
Nodes (10): Assignment requirements for WM_WS_M, Communication boundaries, Completion report, Design and code quality, Project behavior for integration context, Project overview, Protocol and interface discipline, Repository-first workflow (+2 more)

### Community 26 - "engine"
Cohesion: 0.05
Nodes (42): create_host_path, context, dockerfile, build, command, depends_on, environment, image (+34 more)

### Community 28 - "test_admin_api.py"
Cohesion: 0.15
Nodes (8): reset_feed(), format_status_response(), AdminClientError, CentralAdminClient, _is_loopback(), main(), _menu_command(), run_menu()

### Community 29 - "WM_FO.py"
Cohesion: 0.09
Nodes (16): ConsoleServer, start_console(), CentralUnavailable, _ActiveRequests, console_snapshot(), _file_mode(), _FileRuns, _interactive_loop() (+8 more)

### Community 30 - "Task: Connect WM_Central and WM_FO Through Kafka"
Cohesion: 0.25
Nodes (8): Completion report, Operator responses, Reliability and configuration, Request flow, Review the relevant context, Scope and boundaries, Task: Connect WM_Central and WM_FO Through Kafka, Tests and documentation

### Community 31 - "CentralAdminApiTests"
Cohesion: 0.06
Nodes (9): FieldOperatorConfigTests, build_parser(), CentralConfig, parse_args(), CentralAdminApiTests, control(), build_parser(), FieldOperatorConfig (+1 more)

### Community 32 - "create_frame"
Cohesion: 0.19
Nodes (6): calculate_lrc(), create_frame(), health_check_message(), parse_frame(), FramingTests, MessageFactoryTests

### Community 35 - "Task: Implement the Field Operator (WM_FO)"
Cohesion: 0.29
Nodes (7): Implementation guidance, Kafka and configuration, Required behavior, Review the project first, Scope, Task: Implement the Field Operator (WM_FO), Tests and completion

### Community 36 - "prompts/README.md"
Cohesion: 0.22
Nodes (4): How these prompts were prepared, Prompt files, Suggested reading order, WaterManagement Development Prompts

### Community 37 - "B. Core functionality"
Cohesion: 0.05
Nodes (38): A1 — Cold start, nothing interacting, A2 — Central restart keeps the registry, A3 — Add instances on the fly, A4 — Parameters, no recompilation, A. Deployment and startup, B10 — Leak (Engine KO key) while idle and while watering, B11 — State priority, B12 — Duplicate station ID (registration denial) (+30 more)

### Community 39 - "KafkaWorker"
Cohesion: 0.15
Nodes (5): kafka_security_config(), KafkaConfigurationError, KafkaWorker, _validate_ca_trust(), KafkaWorkerTests

### Community 40 - "test_engine_kafka_service.py"
Cohesion: 0.19
Nodes (4): PanelOptionTests, build_parser(), parse_args(), IrrigationState

### Community 41 - "IrrigationController"
Cohesion: 0.15
Nodes (6): IrrigationTests, FlowMeter, FlowReading, IrrigationController, IrrigationRequest, IrrigationTelemetry

### Community 43 - "StateManager"
Cohesion: 0.09
Nodes (15): control_loop(), execute_control_line(), execute_menu_choice(), format_station_table(), log_station_table(), monitor_loop(), select_station_ids(), show_control_menu() (+7 more)

### Community 44 - "admin_api.py"
Cohesion: 0.12
Nodes (10): AdminConflict, _BoundedHTTPServer, CentralAdminServer, _console_state(), _execute_command(), _irrigation_row(), _irrigation_rows(), _overview() (+2 more)

### Community 46 - "Task: Complete the Kafka Irrigation Lifecycle"
Cohesion: 0.29
Nodes (7): Before coding, Central integration, Configuration, tests, and delivery, Engine integration and reliability, Scope and architecture, Task: Complete the Kafka Irrigation Lifecycle, Topics and message contract

### Community 47 - "FieldOperatorInteractiveTests"
Cohesion: 0.10
Nodes (8): FieldOperatorInteractiveTests, start(), close_worker(), enter_q(), poll_once(), start(), start(), start()

### Community 48 - "test_wm_ws_integration.py"
Cohesion: 0.16
Nodes (4): build_parser(), parse_args(), _clock(), configure_logging()

### Community 49 - "EventFeed"
Cohesion: 0.15
Nodes (6): EventFeed, render_panel(), EventFeedTests, PanelPageTests, LiveStreamTests, parse_messages()

### Community 51 - "WM_WS_E.py"
Cohesion: 0.17
Nodes (8): KafkaUnavailable, ControlRefused, configure_logging(), main(), _poll_worker(), start_command_thread(), command_loop(), run()

### Community 52 - "feed"
Cohesion: 0.14
Nodes (3): feed(), FileRunTests, FileRun

### Community 53 - "WM_Central/kafka_service.py"
Cohesion: 0.15
Nodes (10): describe(), decode(), message_key(), MessageValidationError, utc_timestamp(), validate(), KafkaContractTests, LatestTelemetry (+2 more)

### Community 54 - "test_fo_file_runs.py"
Cohesion: 0.16
Nodes (12): ParseRequestLinesTests, _mode(), _now(), request_wait(), FileRequest, load_requests(), parse_request_lines(), read_request_file() (+4 more)

### Community 55 - "deliver"
Cohesion: 0.12
Nodes (9): call(), deliver(), FieldOperatorConsoleTests, answer(), FieldOperatorTrackerTests, RecordingPublisher, FileRunRouteTests, run() (+1 more)

### Community 56 - "central.js"
Cohesion: 0.16
Nodes (22): applyState(), bulk(), changed(), confirmBlock(), control(), eligible(), humanError(), metric() (+14 more)

### Community 58 - "ApiError"
Cohesion: 0.13
Nodes (11): refuse(), ApiError, optional_positive_int(), optional_positive_number(), require_str(), request_available_stations(), console_routes(), cancel_file() (+3 more)

### Community 59 - "EngineServer"
Cohesion: 0.18
Nodes (3): WMWSIntegrationTests, EngineServerTests, EngineServer

### Community 60 - "services"
Cohesion: 0.09
Nodes (23): hostname, image, networks, ports, restart, volumes, name, networks (+15 more)

### Community 61 - "environment"
Cohesion: 0.25
Nodes (23): environment, CENTRAL_ADMIN_HOST, CENTRAL_ADMIN_PORT, CENTRAL_ADMIN_REQUIRE_HTTPS, CENTRAL_ADMIN_TOKEN, CENTRAL_SOCKET_PORT, KAFKA_BOOTSTRAP_SERVERS, KAFKA_PARTITIONS (+15 more)

### Community 62 - "LogConsumer"
Cohesion: 0.11
Nodes (3): KafkaWorkerRetryTests, LogConsumer, RecordMessage

### Community 64 - "web_console.py"
Cohesion: 0.19
Nodes (4): origin_matches_host(), render_page(), run_stream(), sse()

### Community 65 - "ws1-monitor"
Cohesion: 0.11
Nodes (18): condition, central, ws1-monitor, ws2-monitor, command, depends_on, image, init (+10 more)

### Community 67 - "._event"
Cohesion: 0.16
Nodes (3): EngineFeedTests, IrrigationResult, _command_age_seconds()

### Community 68 - "StationControls"
Cohesion: 0.19
Nodes (5): StationControls, failure(), guarded(), route(), start()

### Community 69 - "_handler_type"
Cohesion: 0.26
Nodes (15): parse_after(), security_headers(), _handler_type(), _authorize(), do_GET(), do_POST(), _https_ok(), _idempotency_key() (+7 more)

### Community 70 - "fo.js"
Cohesion: 0.25
Nodes (15): applyFileRun(), applyRequests(), fileRunning(), lineOutcome(), loadStations(), metric(), openRequest(), recovered() (+7 more)

### Community 71 - ".start"
Cohesion: 0.24
Nodes (10): events_payload(), ApiRequest, _dispatch(), do_GET(), do_POST(), _json(), _read_json(), _send() (+2 more)

### Community 72 - "environment"
Cohesion: 0.13
Nodes (15): KAFKA_ADVERTISED_LISTENERS, KAFKA_CONTROLLER_LISTENER_NAMES, KAFKA_CONTROLLER_QUORUM_VOTERS, KAFKA_DEFAULT_REPLICATION_FACTOR, KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS, KAFKA_INTER_BROKER_LISTENER_NAME, KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, KAFKA_LISTENERS (+7 more)

### Community 73 - "WaterManagement — run commands (Railway + 2 lab PCs)"
Cohesion: 0.13
Nodes (14): 0. Before every session (PC1 and PC2), 1. Central admin menu (any PC, own terminal), 2. PC2 — Watering stations (start these before the FOs), 3. PC1 — Field operators (each in its own terminal, stays in the foreground), 4. Quick test sequence, 5. Stop everything at the end, Check / follow logs, Engine menu (station's own controls) (+6 more)

### Community 74 - "central"
Cohesion: 0.14
Nodes (14): command, container_name, depends_on, image, init, networks, ports, restart (+6 more)

### Community 75 - "ws1-engine"
Cohesion: 0.15
Nodes (13): ws1-monitor, ws1-engine, command, depends_on, image, init, networks, ports (+5 more)

### Community 76 - "ws2-engine"
Cohesion: 0.15
Nodes (13): ws2-monitor, ws2-engine, command, depends_on, image, init, networks, ports (+5 more)

### Community 77 - "fo"
Cohesion: 0.17
Nodes (11): KAFKA_SSL_CA_LOCATION, command, entrypoint, environment, ports, networks, watermanagement, services (+3 more)

### Community 78 - "EventPanelServer"
Cohesion: 0.24
Nodes (4): EventPanelServer, do_GET(), _reply(), start_panel()

### Community 79 - "kafka-init"
Cohesion: 0.20
Nodes (10): kafka, condition, command, depends_on, entrypoint, image, networks, restart (+2 more)

### Community 80 - "context"
Cohesion: 0.39
Nodes (9): context, dockerfile, build, build, build, build, build, build (+1 more)

### Community 81 - "fo"
Cohesion: 0.22
Nodes (9): command, entrypoint, image, init, networks, ports, profiles, restart (+1 more)

### Community 83 - "console.js"
Cohesion: 0.36
Nodes (5): add(), category(), connect(), dispatch(), matches()

### Community 84 - "healthcheck"
Cohesion: 0.48
Nodes (7): healthcheck, interval, retries, start_period, test, timeout, healthcheck

### Community 87 - "engine.js"
Cohesion: 0.60
Nodes (3): banner(), metric(), render()

### Community 90 - "monitor.js"
Cohesion: 0.83
Nodes (3): banner(), kv(), render()

## Knowledge Gaps
- **18 isolated node(s):** `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD`, `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD` (+13 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 636 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **29 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `envelope()` connect `envelope` to `EngineKafkaService`, `StateManagerTests`, `._event`, `database.py`, `FieldOperator`, `test_kafka_secure_integration.py`, `test_engine_kafka_service.py`, `KafkaWorker`, `StateManager`, `WateringStationEngine`, `KafkaPublisher`, `WM_Central/kafka_service.py`, `deliver`, `test_admin_api.py`, `EngineControlsTests`, `CentralAdminApiTests`?**
  _High betweenness centrality (0.056) - this node is a cross-community bridge._
- **Are the 15 inferred relationships involving `Database` (e.g. with `RealKafkaLifecycleTests` and `WMWSIntegrationTests`) actually correct?**
  _`Database` has 15 INFERRED edges - model-reasoned connections that need verification._
- **What connects `KAFKA_OPTS`, `KAFKA_SSL_CLIENT_AUTH`, `KAFKA_SSL_KEY_PASSWORD` to the rest of the system?**
  _18 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `WaterManagement` be split into smaller, more focused modules?**
  _Cohesion score 0.13333333333333333 - nodes in this community are weakly interconnected._
- **Why does `StateManager` connect `StateManager` to `StateManagerTests`, `CentralSocketServer`, `database.py`, `test_kafka_secure_integration.py`, `Database`, `StateManager`, `envelope`, `test_wm_ws_integration.py`, `WateringStationEngine`, `WM_Central/kafka_service.py`, `EngineServer`, `test_admin_api.py`, `CentralAdminApiTests`?**
  _High betweenness centrality (0.055) - this node is a cross-community bridge._
- **Are the 19 inferred relationships involving `FieldOperator` (e.g. with `deliver()` and `FieldOperatorConsoleTests`) actually correct?**
  _`FieldOperator` has 19 INFERRED edges - model-reasoned connections that need verification._
- **Should `StateManagerTests` be split into smaller, more focused modules?**
  _Cohesion score 0.11707317073170732 - nodes in this community are weakly interconnected._