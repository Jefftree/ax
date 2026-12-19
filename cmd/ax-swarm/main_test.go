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

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/ax/internal/swarm/orchestrator"
)

type fakeSingleBackend struct {
	fn func(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error)
}

func (f fakeSingleBackend) RunWorker(ctx context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
	return f.fn(ctx, task)
}

func TestRunSingleModeAPIDriftTriggersRepairRetry(t *testing.T) {
	dir := t.TempDir()
	starter := `package h2mux

type Stream struct {
	ID uint32
}

func NewStream(id uint32) *Stream { return &Stream{ID: id} }
`
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/h2mux\n\ngo 1.22\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "stream.go"), []byte(starter), 0o644); err != nil {
		t.Fatal(err)
	}

	var calls []orchestrator.WorkerTask
	backend := fakeSingleBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
		calls = append(calls, task)
		switch task.WorkerID {
		case "single-1":
			drifted := `package h2mux

type Stream struct {
	ID uint32
}

func NewStream(id uint32, maxWin int64) *Stream { return &Stream{ID: id} }
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "stream.go"), []byte(drifted), 0o644); err != nil {
				return orchestrator.WorkerResult{}, err
			}
			return orchestrator.WorkerResult{Summary: "implemented stream", Tokens: 100}, nil
		case "single-api-repair":
			repaired := `package h2mux

type Stream struct {
	ID     uint32
	maxWin int64
}

func NewStream(id uint32) *Stream { return newStreamInternal(id, 65535) }
func newStreamInternal(id uint32, maxWin int64) *Stream { return &Stream{ID: id, maxWin: maxWin} }
`
			if err := os.WriteFile(filepath.Join(task.WorkDir, "stream.go"), []byte(repaired), 0o644); err != nil {
				return orchestrator.WorkerResult{}, err
			}
			return orchestrator.WorkerResult{Summary: "restored NewStream signature", Tokens: 40}, nil
		default:
			return orchestrator.WorkerResult{}, nil
		}
	}}

	res, err := runSingleMode(context.Background(), singleModeConfig{
		AbsDir:     dir,
		Prompt:     "Implement HTTP/2 Stream.",
		Backend:    backend,
		Agent:      "fast",
		MaxTurns:   25,
		MaxRetries: 1,
	})
	if err != nil {
		t.Fatalf("expected repair retry to succeed, got err=%v res=%+v", err, res)
	}
	if len(calls) != 2 {
		t.Fatalf("expected 2 worker calls (initial + api repair), got %d", len(calls))
	}
	if calls[1].WorkerID != "single-api-repair" {
		t.Fatalf("second call WorkerID = %q, want single-api-repair", calls[1].WorkerID)
	}
	if !strings.Contains(calls[1].Prompt, "API DRIFT: exported func NewStream changed") {
		t.Fatalf("repair prompt missing API DRIFT diagnostic:\n%s", calls[1].Prompt)
	}
	if res.Tokens != 140 || res.Merged != 1 {
		t.Fatalf("unexpected runJSON: %+v", res)
	}
}
