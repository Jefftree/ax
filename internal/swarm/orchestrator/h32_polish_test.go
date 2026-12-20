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

package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/board"
)

func TestH32TournamentAdditiveInterfaceMethodAllowedByPrompt(t *testing.T) {
	repo := initGoRepo(t, map[string]string{
		"go.mod": "module example.com/boardiface\n\ngo 1.22\n",
		"board.go": `package boardiface

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type Store interface {
	Post(ctx context.Context, e Entry) (Entry, error)
}

type MemoryStore struct {
	entries []Entry
}

func (m *MemoryStore) Post(_ context.Context, e Entry) (Entry, error) {
	e.Seq = int64(len(m.entries) + 1)
	m.entries = append(m.entries, e)
	return e, nil
}
`,
		"board_test.go": `package boardiface

import (
	"context"
	"testing"
)

func TestPost(t *testing.T) {
	var st Store = &MemoryStore{}
	e, err := st.Post(context.Background(), Entry{Body: "hi"})
	if err != nil || e.Seq != 1 {
		t.Fatalf("got %+v err=%v", e, err)
	}
}
`,
	})

	prompt := "Add Query(ctx context.Context, limit int) ([]Entry, error) and Compact(ctx context.Context, maxEntries int) (int, error) to Store and implement them on *MemoryStore."
	goodBoard := `package boardiface

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type Store interface {
	Post(ctx context.Context, e Entry) (Entry, error)
	Query(ctx context.Context, limit int) ([]Entry, error)
	Compact(ctx context.Context, maxEntries int) (int, error)
}

type MemoryStore struct {
	entries []Entry
}

func (m *MemoryStore) Post(_ context.Context, e Entry) (Entry, error) {
	e.Seq = int64(len(m.entries) + 1)
	m.entries = append(m.entries, e)
	return e, nil
}

func (m *MemoryStore) Query(_ context.Context, limit int) ([]Entry, error) {
	if limit > 0 && limit < len(m.entries) {
		return append([]Entry(nil), m.entries[:limit]...), nil
	}
	return append([]Entry(nil), m.entries...), nil
}

func (m *MemoryStore) Compact(_ context.Context, maxEntries int) (int, error) {
	if maxEntries <= 0 {
		n := len(m.entries)
		m.entries = nil
		return n, nil
	}
	if len(m.entries) <= maxEntries {
		return 0, nil
	}
	evicted := len(m.entries) - maxEntries
	m.entries = append([]Entry(nil), m.entries[evicted:]...)
	return evicted, nil
}
`
	hackBoard := strings.Replace(goodBoard, "Compact(ctx context.Context, maxEntries int) (int, error)", "Compact(ctx context.Context, maxEntries int) (int, error)\n\tHack() error", 1) + "\nfunc (m *MemoryStore) Hack() error { return nil }\n"

	memBoard := board.NewMemoryStore()
	defer memBoard.Close()

	var (
		mu       sync.Mutex
		sawSynth bool
	)
	noDual := false
	noLive := false
	noAudit := false
	noTW := false
	orch, err := New(Config{
		RepoDir:              repo,
		Prompt:               prompt,
		Strategy:             StrategyTournament,
		Workers:              2,
		Rounds:               2,
		WithTestWriter:       &noTW,
		WithDualTestOracle:   &noDual,
		WithLiveOracleStream: &noLive,
		WithSpecAuditor:      &noAudit,
		VerifyCmd:            []string{"go", "test", "-race", "./..."},
		Env:                  []string{"GOTOOLCHAIN=local"},
		Board:                memBoard,
		MaxWallClock:         30 * time.Second,
		Backend: funcBackend{fn: func(_ context.Context, task WorkerTask) (WorkerResult, error) {
			mu.Lock()
			if strings.HasPrefix(task.WorkerID, "synth-") {
				sawSynth = true
			}
			mu.Unlock()
			switch task.WorkerID {
			case "b1":
				return WorkerResult{Summary: "add Query+Compact+Hack", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "board.go"), []byte(hackBoard), 0o644)
			case "b2":
				return WorkerResult{Summary: "add Query+Compact", Tokens: 50}, os.WriteFile(filepath.Join(task.WorkDir, "board.go"), []byte(goodBoard), 0o644)
			default:
				return WorkerResult{Summary: "noop", Tokens: 10}, nil
			}
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	res := orch.Run(context.Background())
	if !res.Success || res.BestWorker != "b2" {
		t.Fatalf("expected api_drift=0 b2 to beat Hack-drifted b1, got %+v", res)
	}
	mu.Lock()
	synthRan := sawSynth
	mu.Unlock()
	if synthRan {
		t.Fatal("expected synth-r2 to be skipped when b2 passes 100% with api_drift=0")
	}

	// Confirm the matrix logged b1=api_drift=1 (Hack) and b2=api_drift=0 (Query+Compact allowed).
	entries, err := memBoard.Read(context.Background(), 0, board.Filter{Kind: board.KindFinding})
	if err != nil {
		t.Fatal(err)
	}
	foundMatrix := false
	for _, e := range entries {
		if strings.Contains(e.Body, "tournament Round 1 matrix:") {
			foundMatrix = true
			if !strings.Contains(e.Body, "b2=1/1(compiles=true,api_drift=0") {
				t.Fatalf("expected b2 api_drift=0 in matrix: %s", e.Body)
			}
			if !strings.Contains(e.Body, "b1=1/1(compiles=true,api_drift=1") {
				t.Fatalf("expected b1 api_drift=1 (unrequested Hack) in matrix: %s", e.Body)
			}
		}
	}
	if !foundMatrix {
		t.Fatalf("missing Round 1 matrix finding in board entries: %+v", entries)
	}
}
