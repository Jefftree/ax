// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package board

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const pgSchema = `
CREATE TABLE IF NOT EXISTS swarm_board_entries (
	seq        BIGSERIAL PRIMARY KEY,
	swarm_id   TEXT NOT NULL,
	kind       TEXT NOT NULL,
	sender     TEXT NOT NULL,
	recipient  TEXT NOT NULL DEFAULT '',
	body       TEXT NOT NULL,
	metadata   JSONB NOT NULL DEFAULT '{}'::jsonb,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_swarm_board_entries_swarm_seq
	ON swarm_board_entries (swarm_id, seq);

CREATE TABLE IF NOT EXISTS swarm_board_claims (
	swarm_id   TEXT NOT NULL,
	path       TEXT NOT NULL,
	owner      TEXT NOT NULL,
	expires_at TIMESTAMPTZ NOT NULL,
	PRIMARY KEY (swarm_id, path)
);
CREATE INDEX IF NOT EXISTS idx_swarm_board_claims_expires
	ON swarm_board_claims (swarm_id, expires_at);
`

const pgNotifyChannel = "swarm_board_events"

// PostgresStore is a PostgreSQL-backed Store using pgxpool. It uses advisory
// transaction locks for atomic file-lease overlap checks and LISTEN/NOTIFY for
// zero-polling cross-replica wakeups.
type PostgresStore struct {
	pool    *pgxpool.Pool
	swarmID string

	mu      sync.Mutex
	subs    map[uint64]*subscriber
	nextSub uint64
	closed  bool
	cancel  context.CancelFunc
}

// PostgresOptions controls optional PostgresStore initialization behavior.
type PostgresOptions struct {
	// SkipSchemaInit skips running CREATE TABLE IF NOT EXISTS when the caller
	// has already applied database migrations.
	SkipSchemaInit bool
	// DisableListen disables the dedicated background LISTEN connection when
	// callers only use request/response Read/Post/Claim operations.
	DisableListen bool
}

// NewPostgresStore ensures the board schema exists and starts a LISTEN loop.
func NewPostgresStore(ctx context.Context, pool *pgxpool.Pool, swarmID string) (*PostgresStore, error) {
	return NewPostgresStoreWithOptions(ctx, pool, swarmID, PostgresOptions{})
}

// NewPostgresStoreWithOptions constructs a PostgresStore with explicit schema
// and LISTEN options.
func NewPostgresStoreWithOptions(ctx context.Context, pool *pgxpool.Pool, swarmID string, opts PostgresOptions) (*PostgresStore, error) {
	if pool == nil {
		return nil, fmt.Errorf("pgx pool is required")
	}
	if swarmID == "" {
		swarmID = "default"
	}
	if !opts.SkipSchemaInit {
		if _, err := pool.Exec(ctx, pgSchema); err != nil {
			return nil, fmt.Errorf("init swarm board schema: %w", err)
		}
	}

	s := &PostgresStore{
		pool:    pool,
		swarmID: swarmID,
		subs:    make(map[uint64]*subscriber),
	}
	if !opts.DisableListen {
		listenCtx, cancel := context.WithCancel(context.Background())
		s.cancel = cancel
		go s.listenLoop(listenCtx)
	}
	return s, nil
}

// DeleteSwarmData removes all persisted board entries and claims for swarmID.
func DeleteSwarmData(ctx context.Context, pool *pgxpool.Pool, swarmID string) error {
	if pool == nil || swarmID == "" {
		return nil
	}
	if _, err := pool.Exec(ctx, "DELETE FROM swarm_board_entries WHERE swarm_id = $1", swarmID); err != nil {
		return fmt.Errorf("delete swarm board entries: %w", err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM swarm_board_claims WHERE swarm_id = $1", swarmID); err != nil {
		return fmt.Errorf("delete swarm board claims: %w", err)
	}
	return nil
}

// Post inserts an entry and emits a PostgreSQL NOTIFY payload.
func (s *PostgresStore) Post(ctx context.Context, entry Entry) (Entry, error) {
	if !ValidKind(entry.Kind) {
		return Entry{}, fmt.Errorf("invalid entry kind %q", entry.Kind)
	}
	if entry.From == "" {
		return Entry{}, fmt.Errorf("entry.from is required")
	}

	metaJSON, err := json.Marshal(entry.Metadata)
	if err != nil {
		return Entry{}, fmt.Errorf("marshal metadata: %w", err)
	}
	if entry.Metadata == nil {
		metaJSON = []byte("{}")
	}

	saved := cloneEntry(entry)
	err = s.pool.QueryRow(ctx, `
		INSERT INTO swarm_board_entries (swarm_id, kind, sender, recipient, body, metadata)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING seq, created_at
	`, s.swarmID, string(entry.Kind), entry.From, entry.To, entry.Body, metaJSON).
		Scan(&saved.Seq, &saved.CreatedAt)
	if err != nil {
		return Entry{}, fmt.Errorf("insert board entry: %w", err)
	}

	s.fanOut(saved)

	if payload, merr := json.Marshal(struct {
		SwarmID string `json:"swarm_id"`
		Entry   Entry  `json:"entry"`
	}{SwarmID: s.swarmID, Entry: saved}); merr == nil && len(payload) < 7500 {
		_, _ = s.pool.Exec(ctx, "SELECT pg_notify($1, $2)", pgNotifyChannel, string(payload))
	}

	return saved, nil
}

// Read returns entries with seq > sinceSeq matching filter.
func (s *PostgresStore) Read(ctx context.Context, sinceSeq int64, filter Filter) ([]Entry, error) {
	query := `
		SELECT seq, kind, sender, recipient, body, metadata, created_at
		FROM swarm_board_entries
		WHERE swarm_id = $1 AND seq > $2
	`
	args := []any{s.swarmID, sinceSeq}
	if filter.Kind != "" {
		args = append(args, string(filter.Kind))
		query += fmt.Sprintf(" AND kind = $%d", len(args))
	}
	if filter.From != "" {
		args = append(args, filter.From)
		query += fmt.Sprintf(" AND sender = $%d", len(args))
	}
	query += " ORDER BY seq ASC"
	if filter.Limit > 0 && filter.To == "" && filter.ExcludeFrom == "" {
		args = append(args, filter.Limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read board entries: %w", err)
	}
	defer rows.Close()

	var out []Entry
	for rows.Next() {
		var (
			e       Entry
			kindStr string
			metaRaw []byte
		)
		if err := rows.Scan(&e.Seq, &kindStr, &e.From, &e.To, &e.Body, &metaRaw, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan board entry: %w", err)
		}
		e.Kind = Kind(kindStr)
		if len(metaRaw) > 0 && string(metaRaw) != "{}" {
			_ = json.Unmarshal(metaRaw, &e.Metadata)
		}
		if filter.ExcludeFrom != "" && NormalizeTarget(e.From) == NormalizeTarget(filter.ExcludeFrom) {
			continue
		}
		if filter.To != "" && !MatchesTarget(e, filter.To) {
			continue
		}
		out = append(out, e)
		if filter.Limit > 0 && len(out) >= filter.Limit {
			break
		}
	}
	return out, rows.Err()
}

// Subscribe returns a channel receiving future matching entries.
func (s *PostgresStore) Subscribe(ctx context.Context, target string) (<-chan Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("board store is closed")
	}
	id := s.nextSub
	s.nextSub++
	sub := &subscriber{target: target, ch: make(chan Entry, subscriberBufferSize)}
	s.subs[id] = sub
	context.AfterFunc(ctx, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if cur, ok := s.subs[id]; ok {
			delete(s.subs, id)
			if !cur.closed {
				cur.closed = true
				close(cur.ch)
			}
		}
	})
	return sub.ch, nil
}

// Claim atomically acquires advisory leases using a per-swarm advisory lock.
func (s *PostgresStore) Claim(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]Claim, error) {
	if worker == "" {
		return nil, fmt.Errorf("worker is required")
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("ttl must be positive")
	}

	normalized := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		np := NormalizePath(p)
		if _, dup := seen[np]; dup {
			continue
		}
		seen[np] = struct{}{}
		normalized = append(normalized, np)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", s.swarmID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM swarm_board_claims WHERE swarm_id = $1 AND expires_at <= now()", s.swarmID); err != nil {
		return nil, err
	}

	rows, err := tx.Query(ctx, "SELECT path, owner, expires_at FROM swarm_board_claims WHERE swarm_id = $1", s.swarmID)
	if err != nil {
		return nil, err
	}
	var held []Claim
	for rows.Next() {
		var c Claim
		if err := rows.Scan(&c.Path, &c.Owner, &c.ExpiresAt); err != nil {
			rows.Close()
			return nil, err
		}
		held = append(held, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, req := range normalized {
		for _, h := range held {
			if h.Owner != worker && PathsOverlap(req, h.Path) {
				return nil, &ConflictError{
					Requested: req,
					Held:      h.Path,
					Owner:     h.Owner,
					ExpiresAt: h.ExpiresAt,
				}
			}
		}
	}

	expires := time.Now().UTC().Add(ttl)
	granted := make([]Claim, 0, len(normalized))
	for _, req := range normalized {
		_, err := tx.Exec(ctx, `
			INSERT INTO swarm_board_claims (swarm_id, path, owner, expires_at)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (swarm_id, path) DO UPDATE SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at
		`, s.swarmID, req, worker, expires)
		if err != nil {
			return nil, err
		}
		granted = append(granted, Claim{Path: req, Owner: worker, ExpiresAt: expires})
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return granted, nil
}

// Release releases claims held by worker (all claims if paths is empty).
func (s *PostgresStore) Release(ctx context.Context, worker string, paths []string) error {
	if worker == "" {
		return fmt.Errorf("worker is required")
	}
	if len(paths) == 0 {
		_, err := s.pool.Exec(ctx, "DELETE FROM swarm_board_claims WHERE swarm_id = $1 AND owner = $2", s.swarmID, worker)
		return err
	}
	norm := make([]string, len(paths))
	for i, p := range paths {
		norm[i] = NormalizePath(p)
	}
	_, err := s.pool.Exec(ctx, "DELETE FROM swarm_board_claims WHERE swarm_id = $1 AND owner = $2 AND path = ANY($3)", s.swarmID, worker, norm)
	return err
}

// Renew extends active leases held by worker on all specified paths.
func (s *PostgresStore) Renew(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]Claim, error) {
	if worker == "" {
		return nil, fmt.Errorf("worker is required")
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("ttl must be positive")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	expires := time.Now().UTC().Add(ttl)
	out := make([]Claim, 0, len(paths))
	for _, p := range paths {
		np := NormalizePath(p)
		tag, err := tx.Exec(ctx, `
			UPDATE swarm_board_claims
			SET expires_at = $1
			WHERE swarm_id = $2 AND path = $3 AND owner = $4 AND expires_at > now()
		`, expires, s.swarmID, np, worker)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() == 0 {
			return nil, fmt.Errorf("%w: %q", ErrClaimNotHeld, np)
		}
		out = append(out, Claim{Path: np, Owner: worker, ExpiresAt: expires})
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// ListClaims returns all unexpired claims sorted by path.
func (s *PostgresStore) ListClaims(ctx context.Context) ([]Claim, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT path, owner, expires_at
		FROM swarm_board_claims
		WHERE swarm_id = $1 AND expires_at > now()
		ORDER BY path ASC
	`, s.swarmID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Claim
	for rows.Next() {
		var c Claim
		if err := rows.Scan(&c.Path, &c.Owner, &c.ExpiresAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Close stops the LISTEN loop and closes all subscriber channels.
func (s *PostgresStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	for id, sub := range s.subs {
		delete(s.subs, id)
		if !sub.closed {
			sub.closed = true
			close(sub.ch)
		}
	}
	return nil
}

func (s *PostgresStore) fanOut(e Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sub := range s.subs {
		if sub.closed || !MatchesTarget(e, sub.target) {
			continue
		}
		select {
		case sub.ch <- cloneEntry(e):
		default:
		}
	}
}

func (s *PostgresStore) listenLoop(ctx context.Context) {
	for ctx.Err() == nil {
		conn, err := s.pool.Acquire(ctx)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		if _, err := conn.Exec(ctx, "LISTEN "+pgNotifyChannel); err != nil {
			conn.Release()
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		for ctx.Err() == nil {
			n, err := conn.Conn().WaitForNotification(ctx)
			if err != nil {
				break
			}
			var msg struct {
				SwarmID string `json:"swarm_id"`
				Entry   Entry  `json:"entry"`
			}
			if json.Unmarshal([]byte(n.Payload), &msg) == nil && msg.SwarmID == s.swarmID {
				s.fanOut(msg.Entry)
			}
		}
		conn.Release()
	}
}
