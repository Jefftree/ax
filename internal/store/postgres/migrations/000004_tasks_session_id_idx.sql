-- +goose Up

CREATE INDEX tasks_session_id_idx ON tasks (md5(data #>> '{spec,sessionId}'), saved_at DESC, atespace, name);
