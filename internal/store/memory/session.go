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

package memory

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type sessionLogEntry struct {
	session *v1alpha1.Session
	savedAt time.Time
	events  []*v1alpha1.SessionEvent
	byIdem  map[string]int
}

func (e *sessionLogEntry) isExpired(now time.Time) bool {
	exp := e.session.GetSpec().GetExpireTime()
	return exp != nil && !exp.AsTime().After(now)
}

// SetClock overrides the clock used by SessionStore operations. Passing nil
// restores time.Now.
func (s *MemoryStore) SetClock(fn func() time.Time) {
	s.mu.Lock()
	s.clock = fn
	s.mu.Unlock()
}

func (s *MemoryStore) nowLocked() time.Time {
	fn := s.clock
	if fn == nil {
		fn = time.Now
	}
	return truncMicroUTC(fn())
}

func (s *MemoryStore) sessionLogsLocked() map[bindingKey]*sessionLogEntry {
	if s.sessionLogs == nil {
		s.sessionLogs = make(map[bindingKey]*sessionLogEntry)
	}
	return s.sessionLogs
}

// Sessions returns the SessionStore backed by this MemoryStore.
func (s *MemoryStore) Sessions() store.SessionStore {
	return &sessionStore{store: s}
}

// ListTasksBySession returns tasks whose spec.session_id equals sessionID, in
// atespace or across all atespaces when atespace is "" or "*". A limit <= 0
// defaults to 50.
func (s *MemoryStore) ListTasksBySession(_ context.Context, atespace, sessionID string, limit, offset int64) ([]*v1alpha1.Task, error) {
	if sessionID == "" || strings.ContainsRune(sessionID, 0) {
		return nil, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*v1alpha1.Task
	for _, t := range s.tasks {
		if (atespace == "" || atespace == "*" || t.Metadata.Atespace == atespace) &&
			t.GetSpec().GetSessionId() == sessionID {
			result = append(result, clone(t))
		}
	}
	sortByKey(result)
	return paginate(result, limit, offset), nil
}

type sessionStore struct {
	store *MemoryStore
}

var _ store.SessionStore = (*sessionStore)(nil)

func truncMicroUTC(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

func defaultAtespace(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

func (s *sessionStore) Create(_ context.Context, session *v1alpha1.Session) (*v1alpha1.Session, error) {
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
	cp := clone(session)

	s.store.mu.Lock()
	defer s.store.mu.Unlock()

	now := s.store.nowLocked()
	logs := s.store.sessionLogsLocked()
	if expireTime != nil {
		if !expireTime.After(now) {
			return nil, store.ErrInvalidExpireTime
		}
		if cp.Spec == nil {
			cp.Spec = &v1alpha1.SessionSpec{}
		}
		cp.Spec.ExpireTime = timestamppb.New(*expireTime)
	} else if cp.Spec != nil {
		cp.Spec.ExpireTime = nil
	}
	key := bindingKey{atespace: atespace, name: name}
	if cur, ok := logs[key]; ok && !cur.isExpired(now) {
		return nil, store.ErrSessionExists
	}

	nowTS := timestamppb.New(now)
	if cp.ApiVersion == "" {
		cp.ApiVersion = v1alpha1.APIVersion
	}
	if cp.Kind == "" {
		cp.Kind = v1alpha1.KindSession
	}
	cp.Metadata.Atespace = atespace
	cp.Metadata.Name = name
	cp.Metadata.Uid = uuid.NewString()
	cp.Metadata.Owner = ""
	cp.Metadata.CreateTime = nowTS
	cp.Metadata.UpdateTime = nowTS
	cp.Metadata.DeleteTime = nil
	if len(cp.Metadata.Labels) == 0 {
		cp.Metadata.Labels = nil
	}
	cp.Status = &v1alpha1.SessionStatus{LastSeq: 0}

	logs[key] = &sessionLogEntry{
		session: cp,
		savedAt: now,
		byIdem:  make(map[string]int),
	}
	return clone(cp), nil
}

func (s *sessionStore) Get(_ context.Context, atespace, name string) (*v1alpha1.Session, error) {
	s.store.mu.RLock()
	defer s.store.mu.RUnlock()

	entry, ok := s.store.sessionLogs[bindingKey{atespace: defaultAtespace(atespace), name: name}]
	if !ok || entry.isExpired(s.store.nowLocked()) {
		return nil, store.ErrNotFound
	}
	return clone(entry.session), nil
}

func (s *sessionStore) List(_ context.Context, atespace string, limit, offset int64, maxBytes int) ([]*v1alpha1.Session, bool, error) {
	if limit <= 0 {
		limit = defaultPageLimit
	}
	if offset < 0 {
		offset = 0
	}

	s.store.mu.RLock()
	defer s.store.mu.RUnlock()

	now := s.store.nowLocked()
	var matches []*sessionLogEntry
	for k, entry := range s.store.sessionLogs {
		if entry.isExpired(now) {
			continue
		}
		if atespace == "" || atespace == "*" || k.atespace == atespace {
			matches = append(matches, entry)
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		if !matches[i].savedAt.Equal(matches[j].savedAt) {
			return matches[i].savedAt.After(matches[j].savedAt)
		}
		mi, mj := matches[i].session.Metadata, matches[j].session.Metadata
		if mi.Atespace != mj.Atespace {
			return mi.Atespace < mj.Atespace
		}
		return mi.Name < mj.Name
	})
	if offset >= int64(len(matches)) {
		return nil, false, nil
	}

	var (
		out        []*v1alpha1.Session
		totalBytes int
	)
	for _, entry := range matches[offset:] {
		if int64(len(out)) == limit {
			return out, true, nil
		}
		item := clone(entry.session)
		itemBytes := store.SessionWireBytes(item)
		if maxBytes > 0 && len(out) > 0 && totalBytes+itemBytes > maxBytes {
			return out, true, nil
		}
		out = append(out, item)
		totalBytes += itemBytes
	}
	return out, false, nil
}

func (s *sessionStore) Delete(_ context.Context, atespace, name string) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()

	key := bindingKey{atespace: defaultAtespace(atespace), name: name}
	entry, ok := s.store.sessionLogs[key]
	if !ok {
		return store.ErrNotFound
	}
	expired := entry.isExpired(s.store.nowLocked())
	delete(s.store.sessionLogs, key)
	if expired {
		return store.ErrNotFound
	}
	return nil
}

func (s *sessionStore) AppendEvent(_ context.Context, params store.AppendEventParams) (*v1alpha1.SessionEvent, error) {
	if params.Event == nil {
		return nil, errors.New("event is required")
	}
	var normalizedPayload *structpb.Struct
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
			normalizedPayload = clone(params.Event.Payload)
		} else {
			var err error
			normalizedPayload, err = store.RoundTripStructJSON(raw)
			if err != nil {
				return nil, err
			}
		}
	}
	normalizedIncoming := &v1alpha1.SessionEvent{
		Author:   params.Event.Author,
		TaskName: params.Event.TaskName,
		Type:     params.Event.Type,
		BlobRef:  params.Event.BlobRef,
		Payload:  normalizedPayload,
	}
	idemKey := params.Event.IdempotencyKey

	s.store.mu.Lock()
	defer s.store.mu.Unlock()

	now := s.store.nowLocked()
	entry, ok := s.store.sessionLogs[bindingKey{atespace: defaultAtespace(params.Atespace), name: params.SessionName}]
	if !ok || entry.isExpired(now) {
		return nil, store.ErrNotFound
	}
	if params.ExpectedSessionUID != "" && params.ExpectedSessionUID != entry.session.Metadata.Uid {
		return nil, store.ErrSessionUIDMismatch
	}
	if idemKey != "" {
		if idx, ok := entry.byIdem[idemKey]; ok {
			existing := entry.events[idx]
			if store.SameSessionEventBody(existing, normalizedIncoming) {
				return clone(existing), nil
			}
			return nil, store.ErrIdempotencyMismatch
		}
	}
	if params.ExpectedSeq != nil && *params.ExpectedSeq != entry.session.GetStatus().GetLastSeq() {
		return nil, store.ErrSessionSeqMismatch
	}

	nextSeq := entry.session.GetStatus().GetLastSeq() + 1
	nowTS := timestamppb.New(now)
	ev := &v1alpha1.SessionEvent{
		Seq:            nextSeq,
		Uid:            uuid.NewString(),
		CreateTime:     nowTS,
		Author:         normalizedIncoming.Author,
		TaskName:       normalizedIncoming.TaskName,
		Type:           normalizedIncoming.Type,
		IdempotencyKey: idemKey,
		BlobRef:        normalizedIncoming.BlobRef,
		Payload:        normalizedPayload,
	}
	if idemKey != "" {
		entry.byIdem[idemKey] = len(entry.events)
	}
	entry.events = append(entry.events, ev)
	entry.session.Status = &v1alpha1.SessionStatus{LastSeq: nextSeq}
	entry.session.Metadata.UpdateTime = nowTS
	return clone(ev), nil
}

func (s *sessionStore) ListEvents(_ context.Context, params store.ListEventsParams) (store.ListEventsResult, error) {
	limit := params.Limit
	if limit <= 0 {
		limit = defaultPageLimit
	}
	var typeSet map[string]struct{}
	if len(params.Types) > 0 {
		typeSet = make(map[string]struct{}, len(params.Types))
		for _, typ := range params.Types {
			typeSet[typ] = struct{}{}
		}
	}

	s.store.mu.RLock()
	defer s.store.mu.RUnlock()

	entry, ok := s.store.sessionLogs[bindingKey{atespace: defaultAtespace(params.Atespace), name: params.SessionName}]
	if !ok || entry.isExpired(s.store.nowLocked()) {
		return store.ListEventsResult{}, store.ErrNotFound
	}
	uid := entry.session.Metadata.Uid
	if params.ExpectedSessionUID != "" && params.ExpectedSessionUID != uid {
		return store.ListEventsResult{}, store.ErrSessionUIDMismatch
	}
	if params.TokenSessionUID != "" && params.TokenSessionUID != uid {
		return store.ListEventsResult{}, store.ErrSessionUIDMismatch
	}

	var (
		events     []*v1alpha1.SessionEvent
		hasMore    bool
		totalBytes int
	)
	for i := max(params.AfterSeq, 0); i < int64(len(entry.events)); i++ {
		ev := entry.events[i]
		if typeSet != nil {
			if _, ok := typeSet[ev.Type]; !ok {
				continue
			}
		}
		if int64(len(events)) == limit {
			hasMore = true
			break
		}
		evBytes := store.SessionEventWireBytes(ev)
		if params.MaxBytes > 0 && len(events) > 0 && totalBytes+evBytes > params.MaxBytes {
			hasMore = true
			break
		}
		events = append(events, clone(ev))
		totalBytes += evBytes
	}
	return store.ListEventsResult{
		Events:     events,
		SessionUID: uid,
		HasMore:    hasMore,
	}, nil
}

func (s *sessionStore) DeleteExpired(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	s.store.mu.Lock()
	defer s.store.mu.Unlock()

	now := s.store.nowLocked()
	type victim struct {
		key        bindingKey
		expireTime time.Time
		uid        string
	}
	var victims []victim
	for k, entry := range s.store.sessionLogs {
		if entry.isExpired(now) {
			victims = append(victims, victim{
				key:        k,
				expireTime: entry.session.Spec.ExpireTime.AsTime(),
				uid:        entry.session.Metadata.Uid,
			})
		}
	}
	sort.Slice(victims, func(i, j int) bool {
		if !victims[i].expireTime.Equal(victims[j].expireTime) {
			return victims[i].expireTime.Before(victims[j].expireTime)
		}
		return victims[i].uid < victims[j].uid
	})
	n := min(limit, len(victims))
	for i := range n {
		delete(s.store.sessionLogs, victims[i].key)
	}
	return n, nil
}
