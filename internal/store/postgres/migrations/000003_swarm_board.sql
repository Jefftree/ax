-- +goose Up

-- Multi-swarm live coordination boards for ax-swarm workers.
CREATE TABLE swarm_boards (
    swarm_id   text        PRIMARY KEY,
    token_hash text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE swarm_board_entries (
    seq        bigserial   PRIMARY KEY,
    swarm_id   text        NOT NULL,
    kind       text        NOT NULL,
    sender     text        NOT NULL,
    recipient  text        NOT NULL DEFAULT '',
    body       text        NOT NULL,
    metadata   jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_swarm_board_entries_swarm_seq
    ON swarm_board_entries (swarm_id, seq);

CREATE TABLE swarm_board_claims (
    swarm_id   text        NOT NULL,
    path       text        NOT NULL,
    owner      text        NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (swarm_id, path)
);
CREATE INDEX idx_swarm_board_claims_expires
    ON swarm_board_claims (swarm_id, expires_at);
