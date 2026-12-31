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

package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	pgLockNotAvailable     = "55P03"
	sessionLockTimeout     = "2s"
	defaultSessionLockWait = 2 * time.Second
	defaultDeleteChunkSize = 5000
	listEventsInitBatch    = 16
	listEventsMaxBatch     = 256
)

// Sessions returns the SessionStore backed by this Store's connection pool.
func (s *Store) Sessions() store.SessionStore {
	return &sessionStore{
		pool:            s.pool,
		sem:             s.sessionSem,
		lockWaitTimeout: defaultSessionLockWait,
		deleteChunkSize: defaultDeleteChunkSize,
	}
}

// ListTasksBySession lists tasks whose spec.session_id equals sessionID,
// ordered by most recently created first, in atespace or across all atespaces
// when atespace is "" or "*". A limit <= 0 defaults to 50.
func (s *Store) ListTasksBySession(ctx context.Context, atespace, sessionID string, limit, offset int64) ([]*v1alpha1.Task, error) {
	if sessionID == "" || strings.ContainsRune(sessionID, 0) {
		return nil, nil
	}
	if limit <= 0 {
		limit = defaultPageLimit
	}
	query := `SELECT data FROM tasks WHERE md5(data #>> '{spec,sessionId}') = md5($1) AND data #>> '{spec,sessionId}' = $1`
	args := []any{sessionID}
	if atespace != "" && atespace != "*" {
		args = append(args, atespace)
		query += fmt.Sprintf(` AND atespace = $%d`, len(args))
	}
	query += ` ORDER BY saved_at DESC, atespace, name`
	args = append(args, limit)
	query += fmt.Sprintf(` LIMIT $%d`, len(args))
	if offset > 0 {
		args = append(args, offset)
		query += fmt.Sprintf(` OFFSET $%d`, len(args))
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("listing tasks by session: %w", err)
	}
	datas, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, fmt.Errorf("listing tasks by session: %w", err)
	}
	out := make([]*v1alpha1.Task, 0, len(datas))
	for _, data := range datas {
		task := &v1alpha1.Task{}
		if err := unmarshalOpts.Unmarshal(data, task); err != nil {
			slog.Warn("skipping unreadable record", "table", tasksTable, "error", err)
			continue
		}
		out = append(out, task)
	}
	return out, nil
}

type sessionStore struct {
	pool            *pgxpool.Pool
	sem             chan struct{}
	lockWaitTimeout time.Duration
	deleteChunkSize int
}

var _ store.SessionStore = (*sessionStore)(nil)

func (s *sessionStore) acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wait := s.lockWaitTimeout
	if wait <= 0 {
		wait = defaultSessionLockWait
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case s.sem <- struct{}{}:
		return func() { <-s.sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, store.ErrSessionBusy
	}
}

func mapSessionErr(ctx context.Context, op string, err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, store.ErrNotFound),
		errors.Is(err, store.ErrSessionExists),
		errors.Is(err, store.ErrSessionUIDMismatch),
		errors.Is(err, store.ErrSessionSeqMismatch),
		errors.Is(err, store.ErrIdempotencyMismatch),
		errors.Is(err, store.ErrInvalidExpireTime),
		errors.Is(err, store.ErrSessionBusy):
		return err
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgLockNotAvailable {
		return fmt.Errorf("%w: %w", store.ErrSessionBusy, err)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return fmt.Errorf("%s: %w", op, err)
}

func truncMicroUTC(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

func clearStoredSessionColumns(doc *v1alpha1.Session) {
	if doc.Metadata == nil {
		doc.Metadata = &v1alpha1.ObjectMeta{}
	}
	doc.Metadata.Owner = ""
	doc.Metadata.UpdateTime = nil
	doc.Metadata.DeleteTime = nil
	if len(doc.Metadata.Labels) == 0 {
		doc.Metadata.Labels = nil
	}
	if doc.Spec != nil {
		doc.Spec.ExpireTime = nil
	}
	doc.Status = nil
}

func populateSessionColumns(doc *v1alpha1.Session, uid string, lastSeq int64, expireTime *time.Time, updateTime time.Time) {
	if doc.ApiVersion == "" {
		doc.ApiVersion = v1alpha1.APIVersion
	}
	if doc.Kind == "" {
		doc.Kind = v1alpha1.KindSession
	}
	if doc.Metadata == nil {
		doc.Metadata = &v1alpha1.ObjectMeta{}
	}
	doc.Metadata.Uid = uid
	doc.Metadata.Owner = ""
	doc.Metadata.UpdateTime = timestamppb.New(truncMicroUTC(updateTime))
	doc.Metadata.DeleteTime = nil
	if expireTime != nil {
		if doc.Spec == nil {
			doc.Spec = &v1alpha1.SessionSpec{}
		}
		doc.Spec.ExpireTime = timestamppb.New(truncMicroUTC(*expireTime))
	} else if doc.Spec != nil {
		doc.Spec.ExpireTime = nil
	}
	doc.Status = &v1alpha1.SessionStatus{LastSeq: lastSeq}
}

func unmarshalSession(data []byte, uid string, lastSeq int64, expireTime *time.Time, updateTime time.Time) (*v1alpha1.Session, error) {
	var doc v1alpha1.Session
	if err := unmarshalOpts.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("unmarshaling session: %w", err)
	}
	populateSessionColumns(&doc, uid, lastSeq, expireTime, updateTime)
	return &doc, nil
}

func fetchLimitPlusOne(limit int64) int64 {
	if limit == math.MaxInt64 {
		return limit
	}
	return limit + 1
}

func setSessionLockTimeout(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '`+sessionLockTimeout+`'`)
	return err
}

func (s *sessionStore) Create(ctx context.Context, session *v1alpha1.Session) (*v1alpha1.Session, error) {
	if session == nil || session.GetMetadata().GetName() == "" {
		return nil, errors.New("session name is required")
	}
	var expireTime *time.Time
	if expTS := session.GetSpec().GetExpireTime(); expTS != nil {
		if err := expTS.CheckValid(); err != nil {
			return nil, fmt.Errorf("%w: %w", store.ErrInvalidExpireTime, err)
		}
		exp := truncMicroUTC(expTS.AsTime())
		expireTime = &exp
	}

	atespace := defaultAtespace(session.Metadata.Atespace)
	name := session.Metadata.Name
	doc := proto.CloneOf(session)
	if doc.ApiVersion == "" {
		doc.ApiVersion = v1alpha1.APIVersion
	}
	if doc.Kind == "" {
		doc.Kind = v1alpha1.KindSession
	}
	doc.Metadata.Atespace = atespace
	doc.Metadata.Name = name
	clearStoredSessionColumns(doc)

	release, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	var created *v1alpha1.Session
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := setSessionLockTimeout(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM session_logs
			WHERE atespace = $1 AND name = $2
			  AND expire_time IS NOT NULL AND expire_time <= clock_timestamp()`,
			atespace, name); err != nil {
			return err
		}
		var dbNow time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}
		dbNow = truncMicroUTC(dbNow)
		if expireTime != nil && !expireTime.After(dbNow) {
			return store.ErrInvalidExpireTime
		}

		uid := uuid.NewString()
		doc.Metadata.Uid = uid
		doc.Metadata.CreateTime = timestamppb.New(dbNow)
		data, err := protojson.Marshal(doc)
		if err != nil {
			return fmt.Errorf("marshaling session: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO session_logs (atespace, name, uid, last_seq, expire_time, update_time, data, saved_at)
			VALUES ($1, $2, $3, 0, $4, $5, $6, $7)
			ON CONFLICT (atespace, name) DO NOTHING`,
			atespace, name, uid, expireTime, dbNow, string(data), dbNow)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrSessionExists
		}
		populateSessionColumns(doc, uid, 0, expireTime, dbNow)
		created = doc
		return nil
	})
	if err != nil {
		return nil, mapSessionErr(ctx, "creating session", err)
	}
	return created, nil
}

func (s *sessionStore) Get(ctx context.Context, atespace, name string) (*v1alpha1.Session, error) {
	var (
		uid        string
		lastSeq    int64
		expireTime *time.Time
		updateTime time.Time
		data       []byte
	)
	err := s.pool.QueryRow(ctx, `
		WITH ts AS MATERIALIZED (SELECT clock_timestamp() AS now)
		SELECT uid, last_seq, expire_time, update_time, data
		FROM session_logs, ts
		WHERE atespace = $1 AND name = $2
		  AND (expire_time IS NULL OR expire_time > ts.now)`,
		defaultAtespace(atespace), name).Scan(&uid, &lastSeq, &expireTime, &updateTime, &data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, mapSessionErr(ctx, "getting session", err)
	}
	return unmarshalSession(data, uid, lastSeq, expireTime, updateTime)
}

func (s *sessionStore) List(ctx context.Context, atespace string, limit, offset int64, maxBytes int) ([]*v1alpha1.Session, bool, error) {
	if limit <= 0 {
		limit = defaultPageLimit
	}
	query := `
		WITH ts AS MATERIALIZED (SELECT clock_timestamp() AS now)
		SELECT uid, last_seq, expire_time, update_time, data
		FROM session_logs, ts
		WHERE (expire_time IS NULL OR expire_time > ts.now)`
	args := []any{}
	if atespace != "" && atespace != "*" {
		args = append(args, atespace)
		query += fmt.Sprintf(` AND atespace = $%d`, len(args))
	}
	query += ` ORDER BY saved_at DESC, atespace, name`
	args = append(args, fetchLimitPlusOne(limit))
	query += fmt.Sprintf(` LIMIT $%d`, len(args))
	if offset > 0 {
		args = append(args, offset)
		query += fmt.Sprintf(` OFFSET $%d`, len(args))
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, false, mapSessionErr(ctx, "listing sessions", err)
	}
	defer rows.Close()

	var (
		out        []*v1alpha1.Session
		hasMore    bool
		totalBytes int
	)
	for rows.Next() {
		if int64(len(out)) == limit {
			hasMore = true
			break
		}
		var (
			uid        string
			lastSeq    int64
			expireTime *time.Time
			updateTime time.Time
			data       []byte
		)
		if err := rows.Scan(&uid, &lastSeq, &expireTime, &updateTime, &data); err != nil {
			return nil, false, mapSessionErr(ctx, "scanning session", err)
		}
		item, err := unmarshalSession(data, uid, lastSeq, expireTime, updateTime)
		if err != nil {
			return nil, false, err
		}
		itemBytes := store.SessionWireBytes(item)
		if maxBytes > 0 && len(out) > 0 && totalBytes+itemBytes > maxBytes {
			hasMore = true
			break
		}
		out = append(out, item)
		totalBytes += itemBytes
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, mapSessionErr(ctx, "listing sessions", err)
	}
	return out, hasMore, nil
}

func (s *sessionStore) Delete(ctx context.Context, atespace, name string) error {
	atespace = defaultAtespace(atespace)
	release, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()

	var wasExpired bool
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := setSessionLockTimeout(ctx, tx); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `
			DELETE FROM session_logs
			WHERE atespace = $1 AND name = $2
			RETURNING (expire_time IS NOT NULL AND expire_time <= clock_timestamp())`,
			atespace, name).Scan(&wasExpired)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		return err
	})
	if err != nil {
		return mapSessionErr(ctx, "deleting session", err)
	}
	if wasExpired {
		return store.ErrNotFound
	}
	return nil
}

func scanSessionEvent(row pgx.Row) (*v1alpha1.SessionEvent, error) {
	var (
		ev         v1alpha1.SessionEvent
		createTime time.Time
		idemKey    *string
		payloadRaw *string
	)
	if err := row.Scan(
		&ev.Seq,
		&ev.Uid,
		&createTime,
		&ev.Author,
		&ev.TaskName,
		&ev.Type,
		&idemKey,
		&ev.BlobRef,
		&payloadRaw,
	); err != nil {
		return nil, err
	}
	ev.CreateTime = timestamppb.New(truncMicroUTC(createTime))
	if idemKey != nil {
		ev.IdempotencyKey = *idemKey
	}
	if payloadRaw != nil {
		payload, err := store.RoundTripStructJSON([]byte(*payloadRaw))
		if err != nil {
			return nil, err
		}
		ev.Payload = payload
	}
	return &ev, nil
}

func (s *sessionStore) AppendEvent(ctx context.Context, params store.AppendEventParams) (*v1alpha1.SessionEvent, error) {
	if params.Event == nil {
		return nil, errors.New("event is required")
	}
	var (
		payloadArg        *string
		normalizedPayload *structpb.Struct
	)
	if params.Event.Payload != nil {
		raw := params.PayloadJSON
		if len(raw) == 0 {
			var err error
			raw, err = store.CompactStructJSON(params.Event.Payload)
			if err != nil {
				return nil, err
			}
		}
		if !store.NeedsStructJSONRoundTrip(params.Event.Payload) {
			normalizedPayload = proto.CloneOf(params.Event.Payload)
		} else {
			var err error
			normalizedPayload, err = store.RoundTripStructJSON(raw)
			if err != nil {
				return nil, err
			}
		}
		encoded := string(raw)
		payloadArg = &encoded
	}
	normalizedIncoming := &v1alpha1.SessionEvent{
		Author:   params.Event.Author,
		TaskName: params.Event.TaskName,
		Type:     params.Event.Type,
		BlobRef:  params.Event.BlobRef,
		Payload:  normalizedPayload,
	}
	idemKey := params.Event.IdempotencyKey
	atespace := defaultAtespace(params.Atespace)

	release, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	var result *v1alpha1.SessionEvent
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := setSessionLockTimeout(ctx, tx); err != nil {
			return err
		}
		var (
			sessionUID string
			lastSeq    int64
			expireTime *time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT uid, last_seq, expire_time
			FROM session_logs
			WHERE atespace = $1 AND name = $2
			FOR UPDATE`,
			atespace, params.SessionName).Scan(&sessionUID, &lastSeq, &expireTime)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		var dbNow time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}
		dbNow = truncMicroUTC(dbNow)
		if expireTime != nil && !truncMicroUTC(*expireTime).After(dbNow) {
			return store.ErrNotFound
		}
		if params.ExpectedSessionUID != "" && params.ExpectedSessionUID != sessionUID {
			return store.ErrSessionUIDMismatch
		}
		if idemKey != "" {
			existing, err := scanSessionEvent(tx.QueryRow(ctx, `
				SELECT seq, uid, create_time, author, task_name, type, idempotency_key, blob_ref, payload::text
				FROM session_log_events
				WHERE session_uid = $1 AND idempotency_key = $2`,
				sessionUID, idemKey))
			if err == nil {
				if store.SameSessionEventBody(existing, normalizedIncoming) {
					result = existing
					return nil
				}
				return store.ErrIdempotencyMismatch
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		if params.ExpectedSeq != nil && *params.ExpectedSeq != lastSeq {
			return store.ErrSessionSeqMismatch
		}

		nextSeq := lastSeq + 1
		evUID := uuid.NewString()
		var idemArg *string
		if idemKey != "" {
			idemArg = &idemKey
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO session_log_events (
				session_uid, seq, uid, create_time, author, task_name, type, idempotency_key, blob_ref, payload
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
			sessionUID, nextSeq, evUID, dbNow,
			normalizedIncoming.Author, normalizedIncoming.TaskName, normalizedIncoming.Type,
			idemArg, normalizedIncoming.BlobRef, payloadArg); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE session_logs
			SET last_seq = $1, update_time = $2
			WHERE atespace = $3 AND name = $4`,
			nextSeq, dbNow, atespace, params.SessionName); err != nil {
			return err
		}
		result = &v1alpha1.SessionEvent{
			Seq:            nextSeq,
			Uid:            evUID,
			CreateTime:     timestamppb.New(dbNow),
			Author:         normalizedIncoming.Author,
			TaskName:       normalizedIncoming.TaskName,
			Type:           normalizedIncoming.Type,
			IdempotencyKey: idemKey,
			BlobRef:        normalizedIncoming.BlobRef,
			Payload:        normalizedPayload,
		}
		return nil
	})
	if err != nil {
		return nil, mapSessionErr(ctx, "appending session event", err)
	}
	return result, nil
}

func (s *sessionStore) ListEvents(ctx context.Context, params store.ListEventsParams) (store.ListEventsResult, error) {
	limit := params.Limit
	if limit <= 0 {
		limit = defaultPageLimit
	}
	atespace := defaultAtespace(params.Atespace)
	txOpts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

	var res store.ListEventsResult
	err := pgx.BeginTxFunc(ctx, s.pool, txOpts, func(tx pgx.Tx) error {
		var (
			uid        string
			expireTime *time.Time
			dbNow      time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT uid, expire_time, clock_timestamp()
			FROM session_logs
			WHERE atespace = $1 AND name = $2`,
			atespace, params.SessionName).Scan(&uid, &expireTime, &dbNow)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		if expireTime != nil && !truncMicroUTC(*expireTime).After(truncMicroUTC(dbNow)) {
			return store.ErrNotFound
		}
		if params.ExpectedSessionUID != "" && params.ExpectedSessionUID != uid {
			return store.ErrSessionUIDMismatch
		}
		if params.TokenSessionUID != "" && params.TokenSessionUID != uid {
			return store.ErrSessionUIDMismatch
		}

		query := `
			SELECT seq, uid, create_time, author, task_name, type, idempotency_key, blob_ref, payload::text
			FROM session_log_events
			WHERE session_uid = $1 AND seq > $2`
		if len(params.Types) > 0 {
			query += ` AND type = ANY($3::text[]) ORDER BY seq ASC LIMIT $4`
		} else {
			query += ` ORDER BY seq ASC LIMIT $3`
		}

		var (
			out        []*v1alpha1.SessionEvent
			hasMore    bool
			totalBytes int
		)
		fetchBatch := func(afterSeq, batchLimit int64) (batchCount, batchBytes, lastSeq int64, stop bool, err error) {
			args := make([]any, 0, 4)
			args = append(args, uid, afterSeq)
			if len(params.Types) > 0 {
				args = append(args, params.Types)
			}
			args = append(args, batchLimit)
			rows, err := tx.Query(ctx, query, args...)
			if err != nil {
				return 0, 0, 0, false, err
			}
			defer rows.Close()

			for rows.Next() {
				batchCount++
				if int64(len(out)) == limit {
					hasMore = true
					return batchCount, batchBytes, lastSeq, true, nil
				}
				ev, err := scanSessionEvent(rows)
				if err != nil {
					return 0, 0, 0, false, err
				}
				evBytes := store.SessionEventWireBytes(ev)
				if params.MaxBytes > 0 && len(out) > 0 && totalBytes+evBytes > params.MaxBytes {
					hasMore = true
					return batchCount, batchBytes, lastSeq, true, nil
				}
				out = append(out, ev)
				totalBytes += evBytes
				batchBytes += int64(evBytes)
				lastSeq = ev.Seq
			}
			if err := rows.Err(); err != nil {
				return 0, 0, 0, false, err
			}
			return batchCount, batchBytes, lastSeq, false, nil
		}

		cursor := params.AfterSeq
		batchSize := int64(listEventsInitBatch)
		for {
			remaining := limit - int64(len(out))
			batchLimit := fetchLimitPlusOne(remaining)
			if params.MaxBytes > 0 && batchLimit > batchSize {
				batchLimit = batchSize
			}
			batchCount, batchBytes, lastSeq, stop, err := fetchBatch(cursor, batchLimit)
			if err != nil {
				return err
			}
			if stop || batchCount < batchLimit {
				break
			}
			cursor = lastSeq
			if params.MaxBytes > 0 && batchSize < listEventsMaxBatch && batchBytes < int64(params.MaxBytes)/8 {
				batchSize = min(batchSize*4, listEventsMaxBatch)
			}
		}
		res = store.ListEventsResult{
			Events:     out,
			SessionUID: uid,
			HasMore:    hasMore,
		}
		return nil
	})
	if err != nil {
		return store.ListEventsResult{}, mapSessionErr(ctx, "listing session events", err)
	}
	return res, nil
}

func (s *sessionStore) DeleteExpired(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	chunkSize := s.deleteChunkSize
	if chunkSize <= 0 {
		chunkSize = defaultDeleteChunkSize
	}
	deleted := 0
	maxAttempts := max(limit*4, 16)
	for attempts := 0; deleted < limit && attempts < maxAttempts; attempts++ {
		if err := ctx.Err(); err != nil {
			return deleted, err
		}
		var victimUID string
		err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `
				SELECT uid FROM session_logs
				WHERE expire_time IS NOT NULL AND expire_time <= clock_timestamp()
				ORDER BY expire_time ASC, uid ASC
				LIMIT 1
				FOR UPDATE SKIP LOCKED`).Scan(&victimUID)
		})
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			return deleted, mapSessionErr(ctx, "selecting expired session", err)
		}

		// Delete events in bounded committed chunks so a large expired session
		// makes forward progress across reaper ticks without holding long locks.
		for {
			if err := ctx.Err(); err != nil {
				return deleted, err
			}
			tag, err := s.pool.Exec(ctx, `
				DELETE FROM session_log_events
				WHERE (session_uid, seq) IN (
					SELECT session_uid, seq FROM session_log_events
					WHERE session_uid = $1
					ORDER BY seq ASC
					LIMIT $2
				) AND EXISTS (
					SELECT 1 FROM session_logs
					WHERE uid = $1 AND expire_time IS NOT NULL AND expire_time <= clock_timestamp()
				)`, victimUID, chunkSize)
			if err != nil {
				return deleted, mapSessionErr(ctx, "deleting expired session events", err)
			}
			if tag.RowsAffected() < int64(chunkSize) {
				break
			}
		}

		if err := ctx.Err(); err != nil {
			return deleted, err
		}
		tag, err := s.pool.Exec(ctx, `
			DELETE FROM session_logs
			WHERE uid = $1 AND expire_time IS NOT NULL AND expire_time <= clock_timestamp()`,
			victimUID)
		if err != nil {
			return deleted, mapSessionErr(ctx, "deleting expired sessions", err)
		}
		if tag.RowsAffected() == 1 {
			deleted++
		}
	}
	return deleted, nil
}
