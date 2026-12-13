CREATE TABLE IF NOT EXISTS operators (
    operator_id TEXT    PRIMARY KEY CHECK (length(trim(operator_id)) > 0),
    name        TEXT,
    active      INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    last_seen_at TEXT,
    last_seen_ip TEXT
);

CREATE TABLE IF NOT EXISTS kafka_outbox (
    message_id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    message_key TEXT,
    message_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    delivered_at TEXT
);

CREATE INDEX IF NOT EXISTS ix_outbox_pending ON kafka_outbox (delivered_at);

CREATE TABLE IF NOT EXISTS watering_stations (
    ws_id         TEXT PRIMARY KEY CHECK (length(trim(ws_id)) > 0),
    location      TEXT NOT NULL    CHECK (length(trim(location)) > 0),
    admin_state   TEXT NOT NULL DEFAULT 'ACTIVE'
                  CHECK (admin_state IN ('ACTIVE', 'BLOCKED')),
    registered_at TEXT NOT NULL,
    last_seen_at  TEXT
);

CREATE TABLE IF NOT EXISTS faults (
    fault_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    ws_id       TEXT NOT NULL REFERENCES watering_stations (ws_id),
    fault_type  TEXT NOT NULL,
    details     TEXT,
    detected_at TEXT NOT NULL,
    resolved_at TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_faults_one_open_per_ws
    ON faults (ws_id) WHERE resolved_at IS NULL;


CREATE TABLE IF NOT EXISTS irrigations (
    irrigation_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id           TEXT NOT NULL UNIQUE,
    ws_id                TEXT NOT NULL REFERENCES watering_stations (ws_id),
    operator_id          TEXT          REFERENCES operators (operator_id),
    status               TEXT NOT NULL
                         CHECK (status IN ('DENIED', 'AUTHORIZED', 'WATERING', 'ENDED')),
    deny_reason          TEXT
                         CHECK (deny_reason IN ('WS_DISCONNECTED', 'WS_LEAK',
                                                'WS_OUT_OF_SERVICE', 'WS_BUSY',
                                                'OPERATOR_INACTIVE', 'ENGINE_BLOCKED',
                                                'ENGINE_FAILED', 'MONITOR_UNAVAILABLE',
                                                'WEATHER_ALERT')),
    requested_duration_s INTEGER CHECK (requested_duration_s IS NULL OR requested_duration_s > 0),
    requested_volume_l   REAL CHECK (requested_volume_l IS NULL OR requested_volume_l > 0),
    requested_at         TEXT NOT NULL,
    started_at           TEXT,
    ended_at             TEXT,
    duration_s           REAL,
    total_volume_l       REAL CHECK (total_volume_l IS NULL OR total_volume_l >= 0),
    end_reason           TEXT
                         CHECK (end_reason IN ('DURATION', 'TARGET_VOLUME', 'MANUAL', 'LEAK', 'BLOCKED',
                                               'DISCONNECTED', 'CENTRAL_RESTART')),

    CHECK ((status = 'DENIED') = (deny_reason IS NOT NULL)),
    CHECK ((status = 'ENDED') = (end_reason IS NOT NULL)),
    CHECK (status <> 'ENDED' OR ended_at IS NOT NULL)
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_irrigations_one_live_per_ws
    ON irrigations (ws_id) WHERE status IN ('AUTHORIZED', 'WATERING');
CREATE TABLE IF NOT EXISTS station_credentials (
    ws_id       TEXT PRIMARY KEY REFERENCES watering_stations (ws_id),
    salt        BLOB    NOT NULL,
    verifier    BLOB    NOT NULL,
    iterations  INTEGER NOT NULL CHECK (iterations >= 1000),
    key_version INTEGER NOT NULL DEFAULT 1 CHECK (key_version >= 1),
    issued_at   TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS station_tokens (
    ws_id         TEXT PRIMARY KEY REFERENCES watering_stations (ws_id),
    salt          BLOB    NOT NULL,
    verifier      BLOB    NOT NULL,
    iterations    INTEGER NOT NULL CHECK (iterations >= 1000),
    issued_at     TEXT    NOT NULL,
    expires_at    TEXT    NOT NULL,
    expires_epoch REAL    NOT NULL,
    ttl_seconds   REAL    NOT NULL CHECK (ttl_seconds > 0)
);


CREATE TABLE IF NOT EXISTS station_keys (
    ws_id       TEXT PRIMARY KEY REFERENCES watering_stations (ws_id),
    key         BLOB CHECK (key IS NULL OR length(key) = 32),
    key_version INTEGER NOT NULL CHECK (key_version >= 1),
    issued_at   TEXT NOT NULL,
    revoked_at  TEXT
);

CREATE TABLE IF NOT EXISTS audit_log (
    audit_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    category    TEXT NOT NULL,
    action      TEXT NOT NULL,
    outcome     TEXT NOT NULL CHECK (outcome IN ('SUCCESS', 'FAILURE', 'INFO', 'ALERT')),
    actor_type  TEXT NOT NULL,
    actor_id    TEXT,
    source_ip   TEXT,
    ws_id       TEXT,
    details     TEXT NOT NULL,
    prev_hash   TEXT NOT NULL,
    hash        TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_audit_ws ON audit_log (ws_id, audit_id);
CREATE INDEX IF NOT EXISTS ix_audit_action ON audit_log (action, audit_id);
CREATE INDEX IF NOT EXISTS ix_audit_ts ON audit_log (ts);

CREATE TRIGGER IF NOT EXISTS audit_log_no_update BEFORE UPDATE ON audit_log
BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_log_no_delete BEFORE DELETE ON audit_log
BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;

CREATE TABLE IF NOT EXISTS weather_alerts (
    location_key  TEXT PRIMARY KEY,
    location      TEXT NOT NULL,
    reason        TEXT NOT NULL,
    temperature_c REAL,
    conditions    TEXT,
    raised_at     TEXT NOT NULL,
    raised_by_ip  TEXT
);

CREATE TABLE IF NOT EXISTS station_key_tamper (
    ws_id       TEXT PRIMARY KEY REFERENCES watering_stations (ws_id),
    original    BLOB NOT NULL CHECK (length(original) = 32),
    key_version INTEGER NOT NULL,
    tampered_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rejected_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    topic       TEXT NOT NULL,
    ws_id       TEXT,
    key_version INTEGER,
    reason      TEXT NOT NULL,
    raw         BLOB NOT NULL,
    received_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_rejected_ws ON rejected_messages (ws_id);
