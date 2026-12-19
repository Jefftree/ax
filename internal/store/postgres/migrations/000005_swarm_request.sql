-- +goose Up

-- Persist the original CreateSwarmRequest payload so ContinueSwarm can resume
-- any terminal swarm from its starter files, config, and verified diff.
ALTER TABLE swarms ADD COLUMN request_data jsonb;
