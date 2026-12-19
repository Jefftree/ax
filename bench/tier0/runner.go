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

// Package tier0 provides a fast, deterministic (<60s) benchmark and fault-
// injection suite for AX swarm runtimes.
package tier0

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrBudgetExceeded is returned when a dispatch would exceed the configured token budget.
	ErrBudgetExceeded = errors.New("token budget exceeded")
	// ErrConflict is returned when a concurrent patch conflicts with the repository head version.
	ErrConflict = errors.New("patch conflict")
)

// WorkerSpec configures a single worker in a swarm benchmark.
type WorkerSpec struct {
	Name          string
	TokensPerTurn int64
	WorkDelay     time.Duration
}

// WorkerHandle identifies a spawned worker.
type WorkerHandle struct {
	ID   string
	Name string
}

// Message is a work item dispatched to a worker.
type Message struct {
	Text           string
	IdempotencyKey string
	// EstimatedTokens is reserved upfront when a budget is configured.
	EstimatedTokens int64
}

// TurnResult captures the outcome of a worker turn.
type TurnResult struct {
	Output     string
	TokensUsed int64
	Err        string
}

// Patch represents an optimistic-concurrency edit against a shared key/file.
type Patch struct {
	BaseVersion int64
	File        string
	Content     string
}

// NativeCapabilities records which swarm invariants are enforced natively by
// the runtime rather than by a client-side wrapper.
type NativeCapabilities struct {
	ServerSideIdempotency bool `json:"server_side_idempotency"`
	ServerSideBudget      bool `json:"server_side_budget"`
	ServerSideQueue       bool `json:"server_side_queue"`
	SnapshotFork          bool `json:"snapshot_fork"`
	WorkspaceAttach       bool `json:"workspace_attach"`
	ConnectionPooling     bool `json:"connection_pooling"`
}

// FaultInjector exposes deterministic hooks for Tier 0 fault-injection tests.
type FaultInjector interface {
	// DropNextStream causes the next StreamEvents call for workerID to fail
	// after delivering afterEvents events, simulating a transient stream drop
	// (e.g. a 300s proxy/router timeout).
	DropNextStream(workerID string, afterEvents int)
	// CrashWorker transitions workerID's backing actor/agent into a crashed state
	// on its next or active turn.
	CrashWorker(workerID string)
	// ExecCount returns how many times workerID actually executed a turn payload.
	ExecCount(workerID string) int
}

// SwarmRunner is the extensible interface implemented by stock AX (baseline)
// and candidate AX-Swarm runtimes.
type SwarmRunner interface {
	Name() string
	Capabilities() NativeCapabilities
	Faults() FaultInjector

	Spawn(ctx context.Context, spec WorkerSpec) (WorkerHandle, error)
	Send(ctx context.Context, workerID string, msg Message) error
	WaitIdle(ctx context.Context, workerID string) (TurnResult, error)
	Delete(ctx context.Context, workerID string) error

	// RepoVersion returns the current monotonic version of the shared state.
	RepoVersion() int64
	// CommitPatch applies patch atomically if BaseVersion matches RepoVersion.
	CommitPatch(ctx context.Context, workerID string, patch Patch) (int64, error)

	// SetBudget configures a hard token ceiling (0 means unlimited).
	SetBudget(maxTokens int64)
	// TokensUsed returns the total tokens committed so far.
	TokensUsed() int64

	// ActiveActors returns the count of live Substrate actors still present.
	ActiveActors(ctx context.Context) (int, error)
	// Close shuts down background watchers and releases resources.
	Close()
}
