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

// Package service implements the server-side AX SwarmService gRPC control plane,
// persistent swarm/event storage, zero-hop in-process worker orchestration, and
// optional sandboxed verification.
package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/swarm/board"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	// ErrNotFound reports that the requested swarm does not exist.
	ErrNotFound = errors.New("swarm not found")
	// ErrAlreadyExists reports that a swarm with the same (atespace, id) exists.
	ErrAlreadyExists = errors.New("swarm already exists")
)

var (
	swarmMarshalOpts   = protojson.MarshalOptions{}
	swarmUnmarshalOpts = protojson.UnmarshalOptions{DiscardUnknown: true}
)

// SwarmRecord pairs a Swarm proto with its stored final unified diff.
type SwarmRecord struct {
	Swarm *v1alpha1.Swarm
	Diff  string
}

// BoardSummaryCounts holds lightweight per-swarm board aggregates without
// fetching full entry bodies.
type BoardSummaryCounts struct {
	EntryCount       int
	OracleInjections int
	ActiveClaimCount int
}

// SwarmStore persists server-managed swarms and their ordered event logs.
type SwarmStore interface {
	CreateSwarm(ctx context.Context, swarm *v1alpha1.Swarm) error
	UpdateSwarm(ctx context.Context, swarm *v1alpha1.Swarm, diff *string) error
	GetSwarm(ctx context.Context, atespace, id string) (*SwarmRecord, error)
	ListSwarms(ctx context.Context, atespace string, state v1alpha1.SwarmState, limit, offset int) ([]*v1alpha1.Swarm, error)
	SaveSwarmRequest(ctx context.Context, atespace, id string, req *v1alpha1.CreateSwarmRequest) error
	GetSwarmRequest(ctx context.Context, atespace, id string) (*v1alpha1.CreateSwarmRequest, error)
	AppendEvent(ctx context.Context, atespace, swarmID string, ev *v1alpha1.SwarmEvent) (*v1alpha1.SwarmEvent, error)
	ListEvents(ctx context.Context, atespace, swarmID string, sinceSeq int64) ([]*v1alpha1.SwarmEvent, error)
	SaveBoard(ctx context.Context, atespace, swarmID string, entries []board.Entry, claims []board.Claim) error
	GetBoard(ctx context.Context, atespace, swarmID string, sinceSeq int64, filter board.Filter) ([]board.Entry, []board.Claim, error)
	CountBoardSummaryBySwarm(ctx context.Context, atespace string, swarmIDs []string) (map[string]BoardSummaryCounts, error)
}

type swarmKey struct {
	atespace string
	id       string
}

func defaultAtespace(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

type memSwarmEntry struct {
	swarm        *v1alpha1.Swarm
	diff         string
	req          *v1alpha1.CreateSwarmRequest
	createdAt    time.Time
	events       []*v1alpha1.SwarmEvent
	boardEntries []board.Entry
	boardClaims  []board.Claim
}

// MemorySwarmStore is an in-memory, concurrency-safe SwarmStore implementation.
type MemorySwarmStore struct {
	mu      sync.RWMutex
	entries map[swarmKey]*memSwarmEntry
}

var _ SwarmStore = (*MemorySwarmStore)(nil)

// NewMemorySwarmStore creates an empty in-memory SwarmStore.
func NewMemorySwarmStore() *MemorySwarmStore {
	return &MemorySwarmStore{
		entries: make(map[swarmKey]*memSwarmEntry),
	}
}

func (s *MemorySwarmStore) CreateSwarm(_ context.Context, swarm *v1alpha1.Swarm) error {
	if swarm == nil || swarm.GetId() == "" {
		return errors.New("swarm id is required")
	}
	key := swarmKey{atespace: defaultAtespace(swarm.GetAtespace()), id: swarm.GetId()}
	cloned := proto.Clone(swarm).(*v1alpha1.Swarm)
	cloned.Atespace = key.atespace
	now := time.Now().UTC()
	if cloned.CreateTime == nil {
		cloned.CreateTime = timestamppb.New(now)
	}
	if cloned.UpdateTime == nil {
		cloned.UpdateTime = cloned.CreateTime
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[key]; exists {
		return fmt.Errorf("%w: %s/%s", ErrAlreadyExists, key.atespace, key.id)
	}
	s.entries[key] = &memSwarmEntry{
		swarm:     cloned,
		createdAt: cloned.CreateTime.AsTime(),
	}
	return nil
}

func (s *MemorySwarmStore) UpdateSwarm(_ context.Context, swarm *v1alpha1.Swarm, diff *string) error {
	if swarm == nil || swarm.GetId() == "" {
		return errors.New("swarm id is required")
	}
	key := swarmKey{atespace: defaultAtespace(swarm.GetAtespace()), id: swarm.GetId()}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	cloned := proto.Clone(swarm).(*v1alpha1.Swarm)
	cloned.Atespace = key.atespace
	// Preserve the authoritative monotonic event sequence.
	if entry.swarm.GetLastSeq() > cloned.GetLastSeq() {
		cloned.LastSeq = entry.swarm.GetLastSeq()
	}
	if cloned.CreateTime == nil {
		cloned.CreateTime = entry.swarm.GetCreateTime()
	}
	cloned.UpdateTime = timestamppb.Now()
	entry.swarm = cloned
	if diff != nil {
		entry.diff = *diff
	}
	return nil
}

func (s *MemorySwarmStore) GetSwarm(_ context.Context, atespace, id string) (*SwarmRecord, error) {
	key := swarmKey{atespace: defaultAtespace(atespace), id: id}

	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.entries[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	return &SwarmRecord{
		Swarm: proto.Clone(entry.swarm).(*v1alpha1.Swarm),
		Diff:  entry.diff,
	}, nil
}

func (s *MemorySwarmStore) ListSwarms(_ context.Context, atespace string, state v1alpha1.SwarmState, limit, offset int) ([]*v1alpha1.Swarm, error) {
	space := defaultAtespace(atespace)
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}

	s.mu.RLock()
	matched := make([]*memSwarmEntry, 0, len(s.entries))
	for key, entry := range s.entries {
		if key.atespace != space {
			continue
		}
		if state != v1alpha1.SwarmState_SWARM_STATE_UNSPECIFIED && entry.swarm.GetState() != state {
			continue
		}
		matched = append(matched, entry)
	}
	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].createdAt.Equal(matched[j].createdAt) {
			return matched[i].createdAt.After(matched[j].createdAt)
		}
		return matched[i].swarm.GetId() < matched[j].swarm.GetId()
	})
	if offset >= len(matched) {
		s.mu.RUnlock()
		return nil, nil
	}
	end := min(offset+limit, len(matched))
	out := make([]*v1alpha1.Swarm, 0, end-offset)
	for _, entry := range matched[offset:end] {
		out = append(out, proto.Clone(entry.swarm).(*v1alpha1.Swarm))
	}
	s.mu.RUnlock()
	return out, nil
}

func (s *MemorySwarmStore) SaveSwarmRequest(_ context.Context, atespace, id string, req *v1alpha1.CreateSwarmRequest) error {
	key := swarmKey{atespace: defaultAtespace(atespace), id: id}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	if req == nil {
		entry.req = nil
		return nil
	}
	entry.req = proto.Clone(req).(*v1alpha1.CreateSwarmRequest)
	return nil
}

func (s *MemorySwarmStore) GetSwarmRequest(_ context.Context, atespace, id string) (*v1alpha1.CreateSwarmRequest, error) {
	key := swarmKey{atespace: defaultAtespace(atespace), id: id}

	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.entries[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	if entry.req == nil {
		return nil, nil
	}
	return proto.Clone(entry.req).(*v1alpha1.CreateSwarmRequest), nil
}

func (s *MemorySwarmStore) AppendEvent(_ context.Context, atespace, swarmID string, ev *v1alpha1.SwarmEvent) (*v1alpha1.SwarmEvent, error) {
	if ev == nil {
		return nil, errors.New("event is required")
	}
	key := swarmKey{atespace: defaultAtespace(atespace), id: swarmID}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	nextSeq := entry.swarm.GetLastSeq() + 1
	saved := proto.Clone(ev).(*v1alpha1.SwarmEvent)
	saved.Seq = nextSeq
	if saved.Timestamp == nil {
		saved.Timestamp = timestamppb.Now()
	}
	entry.swarm.LastSeq = nextSeq
	entry.swarm.UpdateTime = saved.Timestamp
	entry.events = append(entry.events, saved)
	return proto.Clone(saved).(*v1alpha1.SwarmEvent), nil
}

func (s *MemorySwarmStore) ListEvents(_ context.Context, atespace, swarmID string, sinceSeq int64) ([]*v1alpha1.SwarmEvent, error) {
	key := swarmKey{atespace: defaultAtespace(atespace), id: swarmID}

	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.entries[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	out := make([]*v1alpha1.SwarmEvent, 0, len(entry.events))
	for _, ev := range entry.events {
		if ev.GetSeq() > sinceSeq {
			out = append(out, proto.Clone(ev).(*v1alpha1.SwarmEvent))
		}
	}
	return out, nil
}

func (s *MemorySwarmStore) SaveBoard(_ context.Context, atespace, swarmID string, entries []board.Entry, claims []board.Claim) error {
	key := swarmKey{atespace: defaultAtespace(atespace), id: swarmID}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	copiedEntries := make([]board.Entry, len(entries))
	for i, e := range entries {
		copied := e
		if len(e.Metadata) > 0 {
			copied.Metadata = make(map[string]string, len(e.Metadata))
			for k, v := range e.Metadata {
				copied.Metadata[k] = v
			}
		}
		copiedEntries[i] = copied
	}
	copiedClaims := make([]board.Claim, len(claims))
	copy(copiedClaims, claims)
	entry.boardEntries = copiedEntries
	entry.boardClaims = copiedClaims
	return nil
}

func (s *MemorySwarmStore) GetBoard(_ context.Context, atespace, swarmID string, sinceSeq int64, filter board.Filter) ([]board.Entry, []board.Claim, error) {
	key := swarmKey{atespace: defaultAtespace(atespace), id: swarmID}

	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.entries[key]
	if !ok {
		return nil, nil, fmt.Errorf("%w: %s/%s", ErrNotFound, key.atespace, key.id)
	}
	var outEntries []board.Entry
	for _, e := range entry.boardEntries {
		if e.Seq <= sinceSeq {
			continue
		}
		if filter.Kind != "" && e.Kind != filter.Kind {
			continue
		}
		if filter.From != "" && e.From != filter.From {
			continue
		}
		if filter.ExcludeFrom != "" && board.NormalizeTarget(e.From) == board.NormalizeTarget(filter.ExcludeFrom) {
			continue
		}
		if filter.To != "" && !board.MatchesTarget(e, filter.To) {
			continue
		}
		copied := e
		if len(e.Metadata) > 0 {
			copied.Metadata = make(map[string]string, len(e.Metadata))
			for k, v := range e.Metadata {
				copied.Metadata[k] = v
			}
		}
		outEntries = append(outEntries, copied)
		if filter.Limit > 0 && len(outEntries) >= filter.Limit {
			break
		}
	}
	now := time.Now().UTC()
	var outClaims []board.Claim
	for _, c := range entry.boardClaims {
		if c.ExpiresAt.After(now) {
			outClaims = append(outClaims, c)
		}
	}
	sort.Slice(outClaims, func(i, j int) bool { return outClaims[i].Path < outClaims[j].Path })
	return outEntries, outClaims, nil
}

func (s *MemorySwarmStore) CountBoardSummaryBySwarm(_ context.Context, atespace string, swarmIDs []string) (map[string]BoardSummaryCounts, error) {
	out := make(map[string]BoardSummaryCounts, len(swarmIDs))
	if len(swarmIDs) == 0 {
		return out, nil
	}
	space := defaultAtespace(atespace)
	now := time.Now().UTC()

	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, id := range swarmIDs {
		entry, ok := s.entries[swarmKey{atespace: space, id: id}]
		if !ok {
			continue
		}
		var c BoardSummaryCounts
		c.EntryCount = len(entry.boardEntries)
		for _, e := range entry.boardEntries {
			if e.Kind == board.KindArtifact && strings.TrimSpace(e.Metadata["oracle_file"]) != "" {
				c.OracleInjections++
			}
		}
		for _, cl := range entry.boardClaims {
			if cl.ExpiresAt.After(now) {
				c.ActiveClaimCount++
			}
		}
		out[id] = c
	}
	return out, nil
}

// PostgresSwarmStore persists swarms and their event logs in PostgreSQL using
// the swarms and swarm_events tables from migration 000004_swarms.sql.
type PostgresSwarmStore struct {
	pool *pgxpool.Pool
}

var _ SwarmStore = (*PostgresSwarmStore)(nil)

// NewPostgresSwarmStore constructs a SwarmStore sharing pool.
func NewPostgresSwarmStore(pool *pgxpool.Pool) *PostgresSwarmStore {
	return &PostgresSwarmStore{pool: pool}
}

func (s *PostgresSwarmStore) CreateSwarm(ctx context.Context, swarm *v1alpha1.Swarm) error {
	if swarm == nil || swarm.GetId() == "" {
		return errors.New("swarm id is required")
	}
	cloned := proto.Clone(swarm).(*v1alpha1.Swarm)
	cloned.Atespace = defaultAtespace(cloned.GetAtespace())
	now := time.Now().UTC()
	if cloned.CreateTime == nil {
		cloned.CreateTime = timestamppb.New(now)
	}
	if cloned.UpdateTime == nil {
		cloned.UpdateTime = cloned.CreateTime
	}
	data, err := swarmMarshalOpts.Marshal(cloned)
	if err != nil {
		return fmt.Errorf("marshaling swarm: %w", err)
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO swarms (atespace, id, state, data, diff, last_seq, created_at, updated_at)
		VALUES ($1, $2, $3, $4, '', $5, $6, $7)
	`, cloned.Atespace, cloned.Id, cloned.State.String(), data, cloned.LastSeq,
		cloned.CreateTime.AsTime().UTC(), cloned.UpdateTime.AsTime().UTC())
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return fmt.Errorf("%w: %s/%s", ErrAlreadyExists, cloned.Atespace, cloned.Id)
		}
		return fmt.Errorf("inserting swarm %s/%s: %w", cloned.Atespace, cloned.Id, err)
	}
	return nil
}

func (s *PostgresSwarmStore) UpdateSwarm(ctx context.Context, swarm *v1alpha1.Swarm, diff *string) error {
	if swarm == nil || swarm.GetId() == "" {
		return errors.New("swarm id is required")
	}
	cloned := proto.Clone(swarm).(*v1alpha1.Swarm)
	cloned.Atespace = defaultAtespace(cloned.GetAtespace())
	now := time.Now().UTC()
	cloned.UpdateTime = timestamppb.New(now)
	data, err := swarmMarshalOpts.Marshal(cloned)
	if err != nil {
		return fmt.Errorf("marshaling swarm: %w", err)
	}

	var tag pgconn.CommandTag
	if diff != nil {
		tag, err = s.pool.Exec(ctx, `
			UPDATE swarms
			SET state = $3, data = $4, diff = $5, updated_at = $6
			WHERE atespace = $1 AND id = $2
		`, cloned.Atespace, cloned.Id, cloned.State.String(), data, *diff, now)
	} else {
		tag, err = s.pool.Exec(ctx, `
			UPDATE swarms
			SET state = $3, data = $4, updated_at = $5
			WHERE atespace = $1 AND id = $2
		`, cloned.Atespace, cloned.Id, cloned.State.String(), data, now)
	}
	if err != nil {
		return fmt.Errorf("updating swarm %s/%s: %w", cloned.Atespace, cloned.Id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s/%s", ErrNotFound, cloned.Atespace, cloned.Id)
	}
	return nil
}

func (s *PostgresSwarmStore) GetSwarm(ctx context.Context, atespace, id string) (*SwarmRecord, error) {
	space := defaultAtespace(atespace)
	var (
		data      []byte
		diff      string
		lastSeq   int64
		updatedAt time.Time
	)
	err := s.pool.QueryRow(ctx, `
		SELECT data, diff, last_seq, updated_at
		FROM swarms
		WHERE atespace = $1 AND id = $2
	`, space, id).Scan(&data, &diff, &lastSeq, &updatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, space, id)
	}
	if err != nil {
		return nil, fmt.Errorf("getting swarm %s/%s: %w", space, id, err)
	}
	sw := &v1alpha1.Swarm{}
	if err := swarmUnmarshalOpts.Unmarshal(data, sw); err != nil {
		return nil, fmt.Errorf("unmarshaling swarm %s/%s: %w", space, id, err)
	}
	sw.LastSeq = lastSeq
	sw.UpdateTime = timestamppb.New(updatedAt.UTC())
	return &SwarmRecord{Swarm: sw, Diff: diff}, nil
}

func (s *PostgresSwarmStore) ListSwarms(ctx context.Context, atespace string, state v1alpha1.SwarmState, limit, offset int) ([]*v1alpha1.Swarm, error) {
	space := defaultAtespace(atespace)
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}

	var (
		rows pgx.Rows
		err  error
	)
	if state != v1alpha1.SwarmState_SWARM_STATE_UNSPECIFIED {
		rows, err = s.pool.Query(ctx, `
			SELECT data, last_seq, updated_at
			FROM swarms
			WHERE atespace = $1 AND state = $2
			ORDER BY created_at DESC, id ASC
			LIMIT $3 OFFSET $4
		`, space, state.String(), limit, offset)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT data, last_seq, updated_at
			FROM swarms
			WHERE atespace = $1
			ORDER BY created_at DESC, id ASC
			LIMIT $2 OFFSET $3
		`, space, limit, offset)
	}
	if err != nil {
		return nil, fmt.Errorf("listing swarms: %w", err)
	}
	defer rows.Close()

	var out []*v1alpha1.Swarm
	for rows.Next() {
		var (
			data      []byte
			lastSeq   int64
			updatedAt time.Time
		)
		if err := rows.Scan(&data, &lastSeq, &updatedAt); err != nil {
			return nil, fmt.Errorf("scanning swarm row: %w", err)
		}
		sw := &v1alpha1.Swarm{}
		if err := swarmUnmarshalOpts.Unmarshal(data, sw); err != nil {
			return nil, fmt.Errorf("unmarshaling swarm row: %w", err)
		}
		sw.LastSeq = lastSeq
		sw.UpdateTime = timestamppb.New(updatedAt.UTC())
		out = append(out, sw)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating swarm rows: %w", err)
	}
	return out, nil
}

func (s *PostgresSwarmStore) SaveSwarmRequest(ctx context.Context, atespace, id string, req *v1alpha1.CreateSwarmRequest) error {
	space := defaultAtespace(atespace)
	var data []byte
	if req != nil {
		var err error
		data, err = swarmMarshalOpts.Marshal(req)
		if err != nil {
			return fmt.Errorf("marshaling swarm request: %w", err)
		}
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE swarms
		SET request_data = $3
		WHERE atespace = $1 AND id = $2
	`, space, id, data)
	if err != nil {
		return fmt.Errorf("saving swarm request %s/%s: %w", space, id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s/%s", ErrNotFound, space, id)
	}
	return nil
}

func (s *PostgresSwarmStore) GetSwarmRequest(ctx context.Context, atespace, id string) (*v1alpha1.CreateSwarmRequest, error) {
	space := defaultAtespace(atespace)
	var data []byte
	err := s.pool.QueryRow(ctx, `
		SELECT request_data
		FROM swarms
		WHERE atespace = $1 AND id = $2
	`, space, id).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, space, id)
	}
	if err != nil {
		return nil, fmt.Errorf("getting swarm request %s/%s: %w", space, id, err)
	}
	if len(data) == 0 {
		return nil, nil
	}
	req := &v1alpha1.CreateSwarmRequest{}
	if err := swarmUnmarshalOpts.Unmarshal(data, req); err != nil {
		return nil, fmt.Errorf("unmarshaling swarm request %s/%s: %w", space, id, err)
	}
	return req, nil
}

func (s *PostgresSwarmStore) AppendEvent(ctx context.Context, atespace, swarmID string, ev *v1alpha1.SwarmEvent) (*v1alpha1.SwarmEvent, error) {
	if ev == nil {
		return nil, errors.New("event is required")
	}
	space := defaultAtespace(atespace)
	saved := proto.Clone(ev).(*v1alpha1.SwarmEvent)
	now := time.Now().UTC()
	if saved.Timestamp == nil {
		saved.Timestamp = timestamppb.New(now)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin append swarm event tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var nextSeq int64
	err = tx.QueryRow(ctx, `
		UPDATE swarms
		SET last_seq = last_seq + 1, updated_at = $3
		WHERE atespace = $1 AND id = $2
		RETURNING last_seq
	`, space, swarmID, now).Scan(&nextSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, space, swarmID)
	}
	if err != nil {
		return nil, fmt.Errorf("advancing swarm event seq: %w", err)
	}

	saved.Seq = nextSeq
	data, err := swarmMarshalOpts.Marshal(saved)
	if err != nil {
		return nil, fmt.Errorf("marshaling swarm event: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO swarm_events (atespace, swarm_id, seq, data, created_at)
		VALUES ($1, $2, $3, $4, $5)
	`, space, swarmID, nextSeq, data, saved.Timestamp.AsTime().UTC()); err != nil {
		return nil, fmt.Errorf("inserting swarm event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing swarm event: %w", err)
	}
	return saved, nil
}

func (s *PostgresSwarmStore) ListEvents(ctx context.Context, atespace, swarmID string, sinceSeq int64) ([]*v1alpha1.SwarmEvent, error) {
	space := defaultAtespace(atespace)
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM swarms WHERE atespace = $1 AND id = $2)`, space, swarmID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("checking swarm existence: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, space, swarmID)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT data
		FROM swarm_events
		WHERE atespace = $1 AND swarm_id = $2 AND seq > $3
		ORDER BY seq ASC
	`, space, swarmID, sinceSeq)
	if err != nil {
		return nil, fmt.Errorf("listing swarm events: %w", err)
	}
	defer rows.Close()

	var out []*v1alpha1.SwarmEvent
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, fmt.Errorf("scanning swarm event row: %w", err)
		}
		ev := &v1alpha1.SwarmEvent{}
		if err := swarmUnmarshalOpts.Unmarshal(data, ev); err != nil {
			return nil, fmt.Errorf("unmarshaling swarm event: %w", err)
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating swarm events: %w", err)
	}
	return out, nil
}

func (s *PostgresSwarmStore) SaveBoard(ctx context.Context, _ string, swarmID string, entries []board.Entry, claims []board.Claim) error {
	if len(entries) == 0 && len(claims) == 0 {
		return nil
	}
	ps, err := board.NewPostgresStoreWithOptions(ctx, s.pool, swarmID, board.PostgresOptions{
		SkipSchemaInit: true,
		DisableListen:  true,
	})
	if err != nil {
		return fmt.Errorf("init board store for %s: %w", swarmID, err)
	}
	defer func() { _ = ps.Close() }()
	for _, e := range entries {
		if _, err := ps.Post(ctx, e); err != nil {
			return fmt.Errorf("saving board entry for %s: %w", swarmID, err)
		}
	}
	now := time.Now().UTC()
	for _, c := range claims {
		ttl := time.Until(c.ExpiresAt)
		if c.ExpiresAt.After(now) && ttl > 0 {
			_, _ = ps.Claim(ctx, c.Owner, []string{c.Path}, ttl)
		}
	}
	return nil
}

func (s *PostgresSwarmStore) GetBoard(ctx context.Context, atespace, swarmID string, sinceSeq int64, filter board.Filter) ([]board.Entry, []board.Claim, error) {
	space := defaultAtespace(atespace)
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM swarms WHERE atespace = $1 AND id = $2)`, space, swarmID).Scan(&exists); err != nil {
		return nil, nil, fmt.Errorf("checking swarm existence: %w", err)
	}
	if !exists {
		return nil, nil, fmt.Errorf("%w: %s/%s", ErrNotFound, space, swarmID)
	}
	ps, err := board.NewPostgresStoreWithOptions(ctx, s.pool, swarmID, board.PostgresOptions{
		SkipSchemaInit: true,
		DisableListen:  true,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("open board store for %s: %w", swarmID, err)
	}
	defer func() { _ = ps.Close() }()
	entries, err := ps.Read(ctx, sinceSeq, filter)
	if err != nil {
		return nil, nil, fmt.Errorf("reading board entries for %s: %w", swarmID, err)
	}
	claims, err := ps.ListClaims(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("listing board claims for %s: %w", swarmID, err)
	}
	return entries, claims, nil
}

func (s *PostgresSwarmStore) CountBoardSummaryBySwarm(ctx context.Context, _ string, swarmIDs []string) (map[string]BoardSummaryCounts, error) {
	out := make(map[string]BoardSummaryCounts, len(swarmIDs))
	if len(swarmIDs) == 0 {
		return out, nil
	}

	rows, err := s.pool.Query(ctx, `
		SELECT
			swarm_id,
			COUNT(*)::int,
			COUNT(*) FILTER (
				WHERE kind = 'artifact'
				  AND NULLIF(btrim(COALESCE(metadata->>'oracle_file', '')), '') IS NOT NULL
			)::int
		FROM swarm_board_entries
		WHERE swarm_id = ANY($1)
		GROUP BY swarm_id
	`, swarmIDs)
	if err != nil {
		return nil, fmt.Errorf("counting board entries by swarm: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id      string
			entries int
			oracles int
		)
		if err := rows.Scan(&id, &entries, &oracles); err != nil {
			return nil, fmt.Errorf("scanning board entry counts: %w", err)
		}
		c := out[id]
		c.EntryCount = entries
		c.OracleInjections = oracles
		out[id] = c
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating board entry counts: %w", err)
	}

	claimRows, err := s.pool.Query(ctx, `
		SELECT swarm_id, COUNT(*)::int
		FROM swarm_board_claims
		WHERE swarm_id = ANY($1) AND expires_at > now()
		GROUP BY swarm_id
	`, swarmIDs)
	if err != nil {
		return nil, fmt.Errorf("counting board claims by swarm: %w", err)
	}
	defer claimRows.Close()
	for claimRows.Next() {
		var (
			id     string
			claims int
		)
		if err := claimRows.Scan(&id, &claims); err != nil {
			return nil, fmt.Errorf("scanning board claim counts: %w", err)
		}
		c := out[id]
		c.ActiveClaimCount = claims
		out[id] = c
	}
	if err := claimRows.Err(); err != nil {
		return nil, fmt.Errorf("iterating board claim counts: %w", err)
	}
	return out, nil
}
