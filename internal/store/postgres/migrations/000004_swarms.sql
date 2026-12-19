-- +goose Up

-- Server-managed multi-agent swarms and their append-only event stream.
CREATE TABLE swarms (
    atespace   text        NOT NULL,
    id         text        NOT NULL,
    state      text        NOT NULL,
    data       jsonb       NOT NULL,
    diff       text        NOT NULL DEFAULT '',
    last_seq   bigint      NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (atespace, id)
);
CREATE INDEX swarms_atespace_created_idx
    ON swarms (atespace, created_at DESC, id);
CREATE INDEX swarms_atespace_state_created_idx
    ON swarms (atespace, state, created_at DESC, id);

CREATE TABLE swarm_events (
    atespace   text        NOT NULL,
    swarm_id   text        NOT NULL,
    seq        bigint      NOT NULL,
    data       jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (atespace, swarm_id, seq),
    FOREIGN KEY (atespace, swarm_id) REFERENCES swarms (atespace, id) ON DELETE CASCADE
);
