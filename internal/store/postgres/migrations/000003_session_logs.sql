-- +goose Up
-- schema_compat: unchanged. Only adds new tables that older releases do not touch.

CREATE TABLE session_logs (
    atespace    text        NOT NULL,
    name        text        NOT NULL,
    uid         text        NOT NULL UNIQUE,
    last_seq    bigint      NOT NULL DEFAULT 0,
    expire_time timestamptz,
    update_time timestamptz NOT NULL,
    data        jsonb       NOT NULL,
    saved_at    timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX session_logs_saved_at_idx ON session_logs (saved_at DESC, atespace, name);
CREATE INDEX session_logs_atespace_saved_at_idx ON session_logs (atespace, saved_at DESC, name);
CREATE INDEX session_logs_expire_time_idx ON session_logs (expire_time) WHERE expire_time IS NOT NULL;

CREATE TABLE session_log_events (
    session_uid     text        NOT NULL REFERENCES session_logs (uid) ON DELETE CASCADE,
    seq             bigint      NOT NULL,
    uid             text        NOT NULL,
    create_time     timestamptz NOT NULL,
    author          text        NOT NULL DEFAULT '',
    task_name       text        NOT NULL DEFAULT '',
    type            text        NOT NULL,
    idempotency_key text,
    blob_ref        text        NOT NULL DEFAULT '',
    payload         json,
    PRIMARY KEY (session_uid, seq)
);
CREATE UNIQUE INDEX session_log_events_idempotency_idx
    ON session_log_events (session_uid, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
