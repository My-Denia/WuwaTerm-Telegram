-- SQLite .dump from v0.20.12 with synthetic data.
PRAGMA user_version=1;
BEGIN TRANSACTION;
CREATE TABLE delivery_records (
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('delivering', 'delivery_unknown')),
    is_edit INTEGER NOT NULL CHECK (is_edit IN (0, 1)),
    update_id INTEGER,
    message_date_ts REAL,
    recorded_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    reason TEXT NOT NULL,
    expected_chunks INTEGER CHECK (expected_chunks IS NULL OR expected_chunks >= 1),
    lease_id INTEGER,
    source TEXT NOT NULL,
    chat_type TEXT NOT NULL,
    length_limit INTEGER NOT NULL CHECK (length_limit >= 1),
    PRIMARY KEY (chat_id, message_id)
) STRICT;
INSERT INTO "delivery_records" VALUES(-12,12,'delivery_unknown',1,NULL,1800000000.0,1800000000.0,1800000000.0,1800086400.0,'TimedOut',NULL,NULL,'direct','supergroup',4096);
CREATE TABLE queue_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT;
CREATE TABLE queue_tasks (
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    slot TEXT NOT NULL CHECK (slot IN ('active', 'supersede')),
    task_id TEXT NOT NULL,
    chat_type TEXT NOT NULL,
    plain TEXT NOT NULL,
    html TEXT,
    is_edit INTEGER NOT NULL CHECK (is_edit IN (0, 1)),
    update_id INTEGER,
    message_date_ts REAL,
    length_limit INTEGER NOT NULL CHECK (length_limit >= 1),
    state TEXT NOT NULL CHECK (
        (slot = 'active' AND state IN ('pending', 'translating', 'delivering'))
        OR (slot = 'supersede' AND state = 'pending')
    ),
    attempts INTEGER NOT NULL CHECK (attempts >= 0),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    next_attempt_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    last_reason TEXT NOT NULL,
    lease_id INTEGER,
    PRIMARY KEY (chat_id, message_id, slot)
) STRICT;
INSERT INTO "queue_tasks" VALUES(-12,11,'active','-12:11:1800000000000:1','supergroup','pending edit',NULL,1,120,1800000000.0,4096,'pending',0,1800000000.0,1800000000.0,1800000005.0,1800003600.0,'timeout',NULL);
CREATE INDEX idx_queue_tasks_due
    ON queue_tasks (slot, state, next_attempt_at, created_at);
CREATE INDEX idx_queue_tasks_expires
    ON queue_tasks (expires_at);
CREATE INDEX idx_delivery_records_state_expires
    ON delivery_records (state, expires_at);
COMMIT;
