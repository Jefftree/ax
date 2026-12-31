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

package server

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	maxSessionPageBytes      = 3 * 1024 * 1024
	SessionReaperInterval    = time.Minute
	SessionReaperJitter      = 10 * time.Second
	SessionReaperBatchSize   = 1000
	sessionReaperTickTimeout = 30 * time.Second
)

// SessionServer implements the gRPC SessionService API.
type SessionServer struct {
	v1alpha1.UnimplementedSessionServiceServer
	sessions store.SessionStore
}

// NewSessionServer creates a SessionServer backed by sessions.
func NewSessionServer(sessions store.SessionStore) *SessionServer {
	return &SessionServer{sessions: sessions}
}

type eventsPageToken struct {
	Atespace    string   `json:"atespace"`
	SessionName string   `json:"session_name"`
	SessionUID  string   `json:"session_uid"`
	AfterSeq    int64    `json:"after_seq"`
	Types       []string `json:"types,omitempty"`
	LastSeq     int64    `json:"last_seq"`
}

func (s *SessionServer) CreateSession(ctx context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	// status is server-assigned; strip it before validation without mutating req.
	if req.Session != nil && req.Session.Status != nil {
		req = &v1alpha1.CreateSessionRequest{
			Session: &v1alpha1.Session{
				ApiVersion: req.Session.ApiVersion,
				Kind:       req.Session.Kind,
				Metadata:   req.Session.Metadata,
				Spec:       req.Session.Spec,
			},
		}
	}
	if errs := apivalidation.ValidateCreateSessionRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	in := req.GetSession()
	meta := in.GetMetadata()
	var spec *v1alpha1.SessionSpec
	if inSpec := in.GetSpec(); inSpec != nil {
		spec = &v1alpha1.SessionSpec{
			DisplayName: inSpec.GetDisplayName(),
			ExpireTime:  proto.CloneOf(inSpec.GetExpireTime()),
		}
	}
	// Copy only caller-settable fields; api_version/kind are normalized and
	// server-assigned metadata and status are always cleared on input.
	clean := &v1alpha1.Session{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindSession,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     meta.GetName(),
			Atespace: atespaceOrDefault(meta.GetAtespace()),
			Labels:   maps.Clone(meta.GetLabels()),
		},
		Spec: spec,
	}
	created, err := s.sessions.Create(ctx, clean)
	if err != nil {
		return nil, sessionStoreError(err, "creating session")
	}
	return created, nil
}

func (s *SessionServer) GetSession(ctx context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if errs := apivalidation.ValidateGetSessionRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	sess, err := s.sessions.Get(ctx, atespaceOrDefault(req.GetAtespace()), req.GetName())
	if err != nil {
		return nil, sessionStoreError(err, "getting session")
	}
	return sess, nil
}

func (s *SessionServer) ListSessions(ctx context.Context, req *v1alpha1.ListSessionsRequest) (*v1alpha1.ListSessionsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if errs := apivalidation.ValidateListSessionsRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := req.GetAtespace()
	offset, size, err := pageStart(atespace, req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	sessions, hasMore, err := s.sessions.List(ctx, atespace, size, offset, maxSessionPageBytes)
	if err != nil {
		return nil, sessionStoreError(err, "listing sessions")
	}
	var next string
	if hasMore && len(sessions) > 0 {
		next = encodePageToken(pageToken{Atespace: atespace, Offset: offset + int64(len(sessions))})
	}
	return &v1alpha1.ListSessionsResponse{Sessions: sessions, NextPageToken: next}, nil
}

func (s *SessionServer) DeleteSession(ctx context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if errs := apivalidation.ValidateDeleteSessionRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	if err := s.sessions.Delete(ctx, atespaceOrDefault(req.GetAtespace()), req.GetName()); err != nil {
		return nil, sessionStoreError(err, "deleting session")
	}
	return &emptypb.Empty{}, nil
}

func (s *SessionServer) AppendEvent(ctx context.Context, req *v1alpha1.AppendEventRequest) (*v1alpha1.SessionEvent, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	payloadJSON, errs := apivalidation.ValidateAndCompactAppendEventRequest(ctx, req)
	if len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	in := req.GetEvent()
	ev := &v1alpha1.SessionEvent{
		Author:         in.GetAuthor(),
		TaskName:       in.GetTaskName(),
		Type:           in.GetType(),
		IdempotencyKey: in.GetIdempotencyKey(),
		BlobRef:        in.GetBlobRef(),
		Payload:        in.GetPayload(),
	}
	appended, err := s.sessions.AppendEvent(ctx, store.AppendEventParams{
		Atespace:           atespaceOrDefault(req.GetAtespace()),
		SessionName:        req.GetSessionName(),
		Event:              ev,
		PayloadJSON:        payloadJSON,
		ExpectedSessionUID: req.GetExpectedSessionUid(),
		ExpectedSeq:        req.ExpectedSeq,
	})
	if err != nil {
		return nil, sessionStoreError(err, "appending event")
	}
	return appended, nil
}

func (s *SessionServer) ListEvents(ctx context.Context, req *v1alpha1.ListEventsRequest) (*v1alpha1.ListEventsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if errs := apivalidation.ValidateListEventsRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	var types []string
	if len(req.GetTypes()) > 0 {
		types = slices.Clone(req.GetTypes())
		slices.Sort(types)
		types = slices.Compact(types)
	}
	_, size, err := pageStart("", req.GetPageSize(), "")
	if err != nil {
		return nil, err
	}
	cursor := req.GetAfterSeq()
	tokenUID := ""
	if req.GetPageToken() != "" {
		var tok eventsPageToken
		if err := decodePageToken(req.GetPageToken(), &tok); err != nil ||
			tok.SessionUID == "" ||
			tok.LastSeq <= req.GetAfterSeq() ||
			tok.Atespace != atespace ||
			tok.SessionName != req.GetSessionName() ||
			tok.AfterSeq != req.GetAfterSeq() ||
			!slices.Equal(tok.Types, types) {
			return nil, status.Error(codes.InvalidArgument, "invalid page_token")
		}
		cursor = tok.LastSeq
		tokenUID = tok.SessionUID
	}
	res, err := s.sessions.ListEvents(ctx, store.ListEventsParams{
		Atespace:           atespace,
		SessionName:        req.GetSessionName(),
		AfterSeq:           cursor,
		Types:              types,
		ExpectedSessionUID: req.GetExpectedSessionUid(),
		TokenSessionUID:    tokenUID,
		Limit:              size,
		MaxBytes:           maxSessionPageBytes,
	})
	if err != nil {
		return nil, sessionStoreError(err, "listing events")
	}
	var next string
	if res.HasMore && len(res.Events) > 0 {
		next = encodePageToken(eventsPageToken{
			Atespace:    atespace,
			SessionName: req.GetSessionName(),
			SessionUID:  res.SessionUID,
			AfterSeq:    req.GetAfterSeq(),
			Types:       types,
			LastSeq:     res.Events[len(res.Events)-1].GetSeq(),
		})
	}
	return &v1alpha1.ListEventsResponse{Events: res.Events, NextPageToken: next}, nil
}

func sessionStoreError(err error, op string) error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, store.ErrSessionExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, store.ErrSessionUIDMismatch):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, store.ErrSessionSeqMismatch):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, store.ErrIdempotencyMismatch):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, store.ErrInvalidExpireTime):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, store.ErrSessionBusy):
		return status.Error(codes.Unavailable, store.ErrSessionBusy.Error())
	case errors.Is(err, context.Canceled):
		return status.FromContextError(context.Canceled).Err()
	case errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(context.DeadlineExceeded).Err()
	default:
		slog.Error(op, "error", err)
		return status.Errorf(codes.Internal, "%s failed", op)
	}
}

// RunSessionReaper deletes expired sessions in bounded batches until ctx is
// canceled. It runs one immediate pass on startup, then waits interval plus
// random jitter in [0, jitter) before each subsequent pass.
func RunSessionReaper(ctx context.Context, sessions store.SessionStore, interval, jitter time.Duration, batch int) {
	if interval <= 0 {
		interval = SessionReaperInterval
	}
	if batch <= 0 {
		batch = SessionReaperBatchSize
	}
	reapOnce := func() {
		tickCtx, cancel := context.WithTimeout(ctx, sessionReaperTickTimeout)
		defer cancel()
		if _, err := sessions.DeleteExpired(tickCtx, batch); err != nil && ctx.Err() == nil {
			slog.Warn("reaping expired sessions", "error", err)
		}
	}
	reapOnce()
	for {
		if ctx.Err() != nil {
			return
		}
		delay := interval
		if jitter > 0 {
			delay += rand.N(jitter)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			reapOnce()
		}
	}
}
