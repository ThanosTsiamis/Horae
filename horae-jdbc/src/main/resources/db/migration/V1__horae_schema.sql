-- Horae initial schema. Use this with Flyway/Liquibase and set
-- horae.jdbc.initialize-schema=false so the runtime DDL does not compete with migrations.

CREATE TABLE IF NOT EXISTS horae_schedule (
    schedule_id        VARCHAR(200) NOT NULL PRIMARY KEY,
    job_group          VARCHAR(200) NOT NULL,
    job_name           VARCHAR(200) NOT NULL,
    tenant             VARCHAR(200) NOT NULL DEFAULT '',
    bucket             INTEGER NOT NULL DEFAULT 0,
    priority           INTEGER NOT NULL DEFAULT 5,
    next_fire_at       BIGINT NOT NULL,
    paused             BOOLEAN NOT NULL DEFAULT FALSE,
    owner              VARCHAR(100),
    lease_until        BIGINT,
    execution_id       VARCHAR(100),
    fire_id            VARCHAR(36),
    completed_shards   INTEGER NOT NULL DEFAULT 0,
    failures           INTEGER NOT NULL DEFAULT 0,
    successful_runs    BIGINT NOT NULL DEFAULT 0,
    failed_runs        BIGINT NOT NULL DEFAULT 0,
    catch_up_remaining INTEGER NOT NULL DEFAULT 0,
    misfire_policy     VARCHAR(30) NOT NULL
);

CREATE INDEX horae_due_idx ON horae_schedule (bucket, paused, next_fire_at);
CREATE INDEX horae_lease_idx ON horae_schedule (lease_until);

CREATE TABLE IF NOT EXISTS horae_attempt_history (
    execution_id VARCHAR(100) NOT NULL,
    schedule_id  VARCHAR(200) NOT NULL,
    job_group    VARCHAR(200) NOT NULL,
    job_name     VARCHAR(200) NOT NULL,
    tenant       VARCHAR(200) NOT NULL DEFAULT '',
    idempotency_key VARCHAR(500),
    attempt      INTEGER NOT NULL,
    started_at   BIGINT NOT NULL,
    ended_at     BIGINT NOT NULL,
    succeeded    BOOLEAN NOT NULL,
    error        VARCHAR(2000),
    trace_id     VARCHAR(64),
    PRIMARY KEY (execution_id, attempt)
);

CREATE TABLE IF NOT EXISTS horae_dead_letter (
    dead_id             VARCHAR(100) NOT NULL PRIMARY KEY,
    schedule_id         VARCHAR(200) NOT NULL,
    job_group           VARCHAR(200) NOT NULL,
    job_name            VARCHAR(200) NOT NULL,
    tenant              VARCHAR(200) NOT NULL DEFAULT '',
    idempotency_key     VARCHAR(500),
    error               VARCHAR(2000),
    attempts            INTEGER NOT NULL,
    exhausted_condition VARCHAR(30) NOT NULL,
    dead_lettered_at    BIGINT NOT NULL,
    expires_at          BIGINT,
    trace_id            VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS horae_calendar (
    name  VARCHAR(200) NOT NULL PRIMARY KEY,
    rules VARCHAR(4000) NOT NULL
);

CREATE TABLE IF NOT EXISTS horae_definition (
    schedule_id VARCHAR(200) NOT NULL PRIMARY KEY,
    tenant      VARCHAR(200) NOT NULL DEFAULT '',
    definition  CLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS horae_quota (
    tenant       VARCHAR(200) NOT NULL,
    window_start BIGINT NOT NULL,
    used         INTEGER NOT NULL,
    PRIMARY KEY (tenant, window_start)
);

CREATE TABLE IF NOT EXISTS horae_audit (
    event_id   VARCHAR(100) NOT NULL PRIMARY KEY,
    tenant     VARCHAR(200) NOT NULL,
    at_epoch   BIGINT NOT NULL,
    actor      VARCHAR(200) NOT NULL,
    roles      VARCHAR(1000) NOT NULL,
    permission VARCHAR(50) NOT NULL,
    action     VARCHAR(100) NOT NULL,
    target     VARCHAR(200),
    allowed    BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS horae_outbox (
    id           VARCHAR(200) NOT NULL PRIMARY KEY,
    topic        VARCHAR(500) NOT NULL,
    headers      CLOB NOT NULL,
    payload      CLOB,
    created_at   BIGINT NOT NULL,
    published_at BIGINT,
    lease_owner  VARCHAR(100),
    lease_until  BIGINT
);
