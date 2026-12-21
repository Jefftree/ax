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
	"errors"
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
	if calls[1].MaxTurns != 10 {
		t.Fatalf("single-api-repair MaxTurns = %d, want 10", calls[1].MaxTurns)
	}
}

func TestRunSingleModeSalvagesCleanPartialDiff(t *testing.T) {
	setupRepo := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/kv\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		starter := "package kv\n\nfunc Get(k string) (string, bool) { return \"\", false }\n"
		if err := os.WriteFile(filepath.Join(dir, "kv.go"), []byte(starter), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	t.Run("salvages compiling API-clean partial patch on worker error and exits rc=0", func(t *testing.T) {
		dir := setupRepo(t)
		cleanPatch := `diff --git a/kv.go b/kv.go
--- a/kv.go
+++ b/kv.go
@@ -1,3 +1,3 @@
 package kv
 
-func Get(k string) (string, bool) { return "", false }
+func Get(k string) (string, bool) { return k, true }
`
		backend := fakeSingleBackend{fn: func(_ context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
			return orchestrator.WorkerResult{
				Patch:  cleanPatch,
				Tokens: 200,
				Error:  "max turns reached",
			}, errors.New("max turns reached")
		}}
		res, err := runSingleMode(context.Background(), singleModeConfig{
			AbsDir:   dir,
			Prompt:   "Implement Get.",
			Backend:  backend,
			Agent:    "fast",
			MaxTurns: 25,
		})
		if err != nil {
			t.Fatalf("expected clean salvaged partial diff to clear error, got err=%v res=%+v", err, res)
		}
		if res.Merged != 1 || res.Error != "" {
			t.Fatalf("unexpected runJSON after salvage: %+v", res)
		}
		data, rerr := os.ReadFile(filepath.Join(dir, "kv.go"))
		if rerr != nil || !strings.Contains(string(data), "return k, true") {
			t.Fatalf("expected salvaged patch applied to kv.go, got err=%v src=%q", rerr, string(data))
		}
	})

	t.Run("hands compiling API-drifted partial patch to single-api-repair and succeeds when repaired", func(t *testing.T) {
		dir := setupRepo(t)
		driftedPatch := `diff --git a/kv.go b/kv.go
--- a/kv.go
+++ b/kv.go
@@ -1,3 +1,3 @@
 package kv
 
-func Get(k string) (string, bool) { return "", false }
+func Get(k string, extra int) (string, bool) { return k, true }
`
		repairPatch := `diff --git a/kv.go b/kv.go
--- a/kv.go
+++ b/kv.go
@@ -1,3 +1,3 @@
 package kv
 
-func Get(k string, extra int) (string, bool) { return k, true }
+func Get(k string) (string, bool) { return k, true }
`
		var sawRepair bool
		backend := fakeSingleBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
			switch task.WorkerID {
			case "single-1":
				return orchestrator.WorkerResult{
					Patch:  driftedPatch,
					Tokens: 150,
					Error:  "max turns reached",
				}, errors.New("max turns reached")
			case "single-api-repair":
				sawRepair = true
				return orchestrator.WorkerResult{
					Patch:  repairPatch,
					Tokens: 50,
				}, nil
			default:
				return orchestrator.WorkerResult{}, nil
			}
		}}
		res, err := runSingleMode(context.Background(), singleModeConfig{
			AbsDir:   dir,
			Prompt:   "Implement Get.",
			Backend:  backend,
			Agent:    "fast",
			MaxTurns: 25,
		})
		if err != nil {
			t.Fatalf("expected salvaged compiling API-drifted patch + single-api-repair to succeed, got err=%v res=%+v", err, res)
		}
		if !sawRepair || res.Merged != 1 || res.Error != "" {
			t.Fatalf("expected single-api-repair to run and succeed: sawRepair=%v res=%+v", sawRepair, res)
		}
		data, rerr := os.ReadFile(filepath.Join(dir, "kv.go"))
		if rerr != nil || !strings.Contains(string(data), "func Get(k string) (string, bool) { return k, true }") {
			t.Fatalf("expected repaired kv.go, got err=%v src=%q", rerr, string(data))
		}
	})

	t.Run("rolls back compiling API-drifted partial patch when single-api-repair also fails", func(t *testing.T) {
		dir := setupRepo(t)
		driftedPatch := `diff --git a/kv.go b/kv.go
--- a/kv.go
+++ b/kv.go
@@ -1,3 +1,3 @@
 package kv
 
-func Get(k string) (string, bool) { return "", false }
+func Get(k string, extra int) (string, bool) { return k, true }
`
		backend := fakeSingleBackend{fn: func(_ context.Context, _ orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
			return orchestrator.WorkerResult{
				Patch:  driftedPatch,
				Tokens: 150,
				Error:  "max turns reached",
			}, errors.New("max turns reached")
		}}
		res, err := runSingleMode(context.Background(), singleModeConfig{
			AbsDir:   dir,
			Prompt:   "Implement Get.",
			Backend:  backend,
			Agent:    "fast",
			MaxTurns: 25,
		})
		if err == nil {
			t.Fatalf("expected unrepairable API-drifted partial patch to fail salvage, got res=%+v", res)
		}
		if res.Merged != 0 {
			t.Fatalf("expected merged=0 after rollback, got %+v", res)
		}
		data, rerr := os.ReadFile(filepath.Join(dir, "kv.go"))
		if rerr != nil || !strings.Contains(string(data), `return "", false`) {
			t.Fatalf("failed salvage must not mutate kv.go, got err=%v src=%q", rerr, string(data))
		}
	})

	t.Run("salvages compiling API-clean partial patch from single-api-repair on rerr != nil", func(t *testing.T) {
		dir := setupRepo(t)
		driftedPatch := `diff --git a/kv.go b/kv.go
--- a/kv.go
+++ b/kv.go
@@ -1,3 +1,3 @@
 package kv
 
-func Get(k string) (string, bool) { return "", false }
+func Get(k string, extra int) (string, bool) { return k, true }
`
		repairPatch := `diff --git a/kv.go b/kv.go
--- a/kv.go
+++ b/kv.go
@@ -1,3 +1,3 @@
 package kv
 
-func Get(k string, extra int) (string, bool) { return k, true }
+func Get(k string) (string, bool) { return k, true }
`
		var gotRepairTurns int
		backend := fakeSingleBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
			switch task.WorkerID {
			case "single-1":
				return orchestrator.WorkerResult{Patch: driftedPatch, Tokens: 100}, nil
			case "single-api-repair":
				gotRepairTurns = task.MaxTurns
				return orchestrator.WorkerResult{
					Patch:  repairPatch,
					Tokens: 80,
					Error:  "max turns reached",
				}, errors.New("max turns reached")
			default:
				return orchestrator.WorkerResult{}, nil
			}
		}}
		res, err := runSingleMode(context.Background(), singleModeConfig{
			AbsDir:   dir,
			Prompt:   "Implement Get.",
			Backend:  backend,
			Agent:    "fast",
			MaxTurns: 25,
		})
		if err != nil {
			t.Fatalf("expected clean salvaged single-api-repair patch to succeed, got err=%v res=%+v", err, res)
		}
		if gotRepairTurns != 10 {
			t.Fatalf("single-api-repair MaxTurns = %d, want 10", gotRepairTurns)
		}
		if res.Merged != 1 || res.Error != "" {
			t.Fatalf("unexpected runJSON: %+v", res)
		}
	})
}
