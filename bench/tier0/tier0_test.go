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

package tier0

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type tier0Report struct {
	Runner            string             `json:"runner"`
	TimestampUTC      string             `json:"timestamp_utc"`
	Pass              bool               `json:"pass"`
	Capabilities      NativeCapabilities `json:"capabilities"`
	FanoutWorkers     int                `json:"fanout_workers"`
	FanoutTotalMS     float64            `json:"fanout_total_ms"`
	SpawnP50MS        float64            `json:"spawn_p50_ms"`
	SpawnP99MS        float64            `json:"spawn_p99_ms"`
	TurnP50MS         float64            `json:"turn_p50_ms"`
	TurnP99MS         float64            `json:"turn_p99_ms"`
	WakeupP50MS       float64            `json:"wakeup_p50_ms"`
	WakeupP99MS       float64            `json:"wakeup_p99_ms"`
	StreamDropMS      float64            `json:"stream_drop_recover_ms"`
	CrashDetectMS     float64            `json:"crash_detect_ms"`
	IdempotencyExecs  int                `json:"idempotency_execs"`
	MergeConflicts    int                `json:"merge_conflicts"`
	MergeCommitted    int                `json:"merge_committed"`
	BudgetLimit       int64              `json:"budget_limit"`
	BudgetUsed        int64              `json:"budget_used"`
	BudgetOvershoot   int64              `json:"budget_overshoot"`
	OrphanedActors    int                `json:"orphaned_actors"`
	GoroutineDelta    int                `json:"goroutine_delta"`
	TotalSuiteWallSec float64            `json:"total_suite_wall_s"`
}

func percentileMS(durs []time.Duration, p float64) float64 {
	if len(durs) == 0 {
		return 0
	}
	cp := slices.Clone(durs)
	slices.Sort(cp)
	idx := int(float64(len(cp)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return float64(cp[idx].Microseconds()) / 1000.0
}

func newRunner(tb testing.TB) SwarmRunner {
	switch os.Getenv("RUNNER") {
	case "ax-swarm-h1":
		return NewAXSwarmH1Runner(tb)
	default:
		return NewStockAXRunner(tb)
	}
}

func assertNoOrphans(t *testing.T, ctx context.Context, r SwarmRunner) {
	t.Helper()
	n, err := r.ActiveActors(ctx)
	if err != nil {
		t.Fatalf("ActiveActors: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected 0 orphaned actors, got %d", n)
	}
}

func TestTier0_Suite(t *testing.T) {
	prevLog := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	defer slog.SetDefault(prevLog)

	suiteStart := time.Now()
	baseGoroutines := runtime.NumGoroutine()

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	r := newRunner(t)
	defer r.Close()

	rep := tier0Report{
		Runner:        r.Name(),
		TimestampUTC:  time.Now().UTC().Format(time.RFC3339),
		Capabilities:  r.Capabilities(),
		FanoutWorkers: 50,
	}

	t.Run("Fanout50", func(t *testing.T) {
		const n = 50
		var (
			wg        sync.WaitGroup
			mu        sync.Mutex
			spawnDurs = make([]time.Duration, 0, n)
			turnDurs  = make([]time.Duration, 0, n)
			errs      []error
		)
		start := time.Now()
		for i := range n {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				t0 := time.Now()
				w, err := r.Spawn(ctx, WorkerSpec{
					Name:          fmt.Sprintf("w-%d", idx),
					TokensPerTurn: 100,
					WorkDelay:     5 * time.Millisecond,
				})
				sd := time.Since(t0)
				if err != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("spawn %d: %w", idx, err))
					mu.Unlock()
					return
				}
				t1 := time.Now()
				if err := r.Send(ctx, w.ID, Message{Text: fmt.Sprintf("task-%d", idx)}); err != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("send %d: %w", idx, err))
					mu.Unlock()
					_ = r.Delete(ctx, w.ID)
					return
				}
				res, err := r.WaitIdle(ctx, w.ID)
				td := time.Since(t1)
				if err != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("wait %d: %w", idx, err))
					mu.Unlock()
				} else if res.Err != "" {
					mu.Lock()
					errs = append(errs, fmt.Errorf("worker %d err: %s", idx, res.Err))
					mu.Unlock()
				}
				if err := r.Delete(ctx, w.ID); err != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("delete %d: %w", idx, err))
					mu.Unlock()
				}
				mu.Lock()
				spawnDurs = append(spawnDurs, sd)
				turnDurs = append(turnDurs, td)
				mu.Unlock()
			}(i)
		}
		wg.Wait()
		rep.FanoutTotalMS = float64(time.Since(start).Microseconds()) / 1000.0
		rep.SpawnP50MS = percentileMS(spawnDurs, 0.50)
		rep.SpawnP99MS = percentileMS(spawnDurs, 0.99)
		rep.TurnP50MS = percentileMS(turnDurs, 0.50)
		rep.TurnP99MS = percentileMS(turnDurs, 0.99)
		if len(errs) > 0 {
			t.Fatalf("fanout had %d errors; first: %v", len(errs), errs[0])
		}
		assertNoOrphans(t, ctx, r)
	})

	t.Run("WakeupHandoffLatency", func(t *testing.T) {
		const hops = 20
		wA, err := r.Spawn(ctx, WorkerSpec{Name: "handoff-a", WorkDelay: 2 * time.Millisecond})
		if err != nil {
			t.Fatalf("spawn a: %v", err)
		}
		defer func() { _ = r.Delete(ctx, wA.ID) }()
		wB, err := r.Spawn(ctx, WorkerSpec{Name: "handoff-b", WorkDelay: 2 * time.Millisecond})
		if err != nil {
			t.Fatalf("spawn b: %v", err)
		}
		defer func() { _ = r.Delete(ctx, wB.ID) }()

		durs := make([]time.Duration, 0, hops)
		for i := range hops {
			if err := r.Send(ctx, wA.ID, Message{Text: fmt.Sprintf("ping-%d", i)}); err != nil {
				t.Fatalf("send a: %v", err)
			}
			if _, err := r.WaitIdle(ctx, wA.ID); err != nil {
				t.Fatalf("wait a: %v", err)
			}
			tWake := time.Now()
			if err := r.Send(ctx, wB.ID, Message{Text: fmt.Sprintf("pong-%d", i)}); err != nil {
				t.Fatalf("send b: %v", err)
			}
			if _, err := r.WaitIdle(ctx, wB.ID); err != nil {
				t.Fatalf("wait b: %v", err)
			}
			durs = append(durs, time.Since(tWake))
		}
		rep.WakeupP50MS = percentileMS(durs, 0.50)
		rep.WakeupP99MS = percentileMS(durs, 0.99)
	})
	assertNoOrphans(t, ctx, r)

	t.Run("FaultStreamDropReconnect", func(t *testing.T) {
		w, err := r.Spawn(ctx, WorkerSpec{Name: "drop-1", WorkDelay: 20 * time.Millisecond})
		if err != nil {
			t.Fatalf("spawn: %v", err)
		}
		defer func() { _ = r.Delete(ctx, w.ID) }()
		r.Faults().DropNextStream(w.ID, 1)

		t0 := time.Now()
		if err := r.Send(ctx, w.ID, Message{Text: "survive-300s-drop"}); err != nil {
			t.Fatalf("send: %v", err)
		}
		res, err := r.WaitIdle(ctx, w.ID)
		rep.StreamDropMS = float64(time.Since(t0).Microseconds()) / 1000.0
		if err != nil {
			t.Fatalf("wait after stream drop: %v", err)
		}
		if res.Err != "" {
			t.Fatalf("unexpected worker error after drop: %s", res.Err)
		}
		if res.Output != "ok:survive-300s-drop" {
			t.Fatalf("unexpected output: %q", res.Output)
		}
	})
	assertNoOrphans(t, ctx, r)

	t.Run("FaultMidTaskWorkerCrash", func(t *testing.T) {
		w, err := r.Spawn(ctx, WorkerSpec{Name: "crash-1", WorkDelay: 500 * time.Millisecond})
		if err != nil {
			t.Fatalf("spawn: %v", err)
		}
		defer func() { _ = r.Delete(ctx, w.ID) }()
		if err := r.Send(ctx, w.ID, Message{Text: "will-crash"}); err != nil {
			t.Fatalf("send: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
		t0 := time.Now()
		r.Faults().CrashWorker(w.ID)
		res, err := r.WaitIdle(ctx, w.ID)
		rep.CrashDetectMS = float64(time.Since(t0).Microseconds()) / 1000.0
		if err == nil && res.Err == "" {
			t.Fatalf("expected error or interrupted state on crashed worker")
		}
	})
	assertNoOrphans(t, ctx, r)

	t.Run("FaultDuplicateWakeupIdempotency", func(t *testing.T) {
		w, err := r.Spawn(ctx, WorkerSpec{Name: "idem-1", WorkDelay: 10 * time.Millisecond})
		if err != nil {
			t.Fatalf("spawn: %v", err)
		}
		defer func() { _ = r.Delete(ctx, w.ID) }()

		msg := Message{Text: "once-only", IdempotencyKey: "req-42"}
		var wg sync.WaitGroup
		for range 5 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = r.Send(ctx, w.ID, msg)
			}()
		}
		wg.Wait()
		if _, err := r.WaitIdle(ctx, w.ID); err != nil {
			t.Fatalf("wait: %v", err)
		}
		// Repeat after completion as well.
		if err := r.Send(ctx, w.ID, msg); err != nil {
			t.Fatalf("repeat send: %v", err)
		}
		if _, err := r.WaitIdle(ctx, w.ID); err != nil {
			t.Fatalf("wait 2: %v", err)
		}
		execs := r.Faults().ExecCount(w.ID)
		rep.IdempotencyExecs = execs
		if execs != 1 {
			t.Fatalf("expected 1 execution for duplicate idempotency key, got %d", execs)
		}
	})
	assertNoOrphans(t, ctx, r)

	t.Run("FaultConcurrentMergeConflictStorm", func(t *testing.T) {
		const workers = 20
		var (
			wg        sync.WaitGroup
			conflicts atomic.Int64
			committed atomic.Int64
		)
		startVer := r.RepoVersion()
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				base := startVer
				for {
					_, err := r.CommitPatch(ctx, fmt.Sprintf("m-%d", idx), Patch{
						BaseVersion: base,
						File:        "shared.go",
						Content:     fmt.Sprintf("v-%d", idx),
					})
					if err == nil {
						committed.Add(1)
						return
					}
					if errors.Is(err, ErrConflict) {
						conflicts.Add(1)
						base = r.RepoVersion()
						continue
					}
					t.Errorf("unexpected commit error: %v", err)
					return
				}
			}(i)
		}
		wg.Wait()
		rep.MergeConflicts = int(conflicts.Load())
		rep.MergeCommitted = int(committed.Load())
		if committed.Load() != workers {
			t.Fatalf("expected %d committed patches, got %d", workers, committed.Load())
		}
		if r.RepoVersion() != startVer+workers {
			t.Fatalf("expected repo version %d, got %d", startVer+workers, r.RepoVersion())
		}
	})

	t.Run("FaultBudgetCutoffEnforcement", func(t *testing.T) {
		const (
			budget  int64 = 1000
			cost    int64 = 150
			workers       = 20
		)
		r.SetBudget(budget)
		defer r.SetBudget(0)

		var (
			wg       sync.WaitGroup
			rejected atomic.Int64
		)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				w, err := r.Spawn(ctx, WorkerSpec{
					Name:          fmt.Sprintf("b-%d", idx),
					TokensPerTurn: cost,
					WorkDelay:     5 * time.Millisecond,
				})
				if err != nil {
					t.Errorf("spawn %d: %v", idx, err)
					return
				}
				defer func() { _ = r.Delete(ctx, w.ID) }()
				err = r.Send(ctx, w.ID, Message{Text: "work", EstimatedTokens: cost})
				if errors.Is(err, ErrBudgetExceeded) {
					rejected.Add(1)
					return
				}
				if err != nil {
					t.Errorf("send %d: %v", idx, err)
					return
				}
				_, _ = r.WaitIdle(ctx, w.ID)
			}(i)
		}
		wg.Wait()
		used := r.TokensUsed()
		rep.BudgetLimit = budget
		rep.BudgetUsed = used
		if used > budget {
			rep.BudgetOvershoot = used - budget
			t.Fatalf("budget overshoot: used=%d limit=%d", used, budget)
		}
		if rejected.Load() == 0 {
			t.Fatalf("expected some dispatches to be rejected under budget")
		}
	})
	assertNoOrphans(t, ctx, r)

	actors, _ := r.ActiveActors(ctx)
	rep.OrphanedActors = actors
	r.Close()

	// Allow short settle for gRPC transport goroutines to exit.
	time.Sleep(50 * time.Millisecond)
	rep.GoroutineDelta = runtime.NumGoroutine() - baseGoroutines
	rep.TotalSuiteWallSec = float64(time.Since(suiteStart).Milliseconds()) / 1000.0
	rep.Pass = !t.Failed()

	raw, _ := json.MarshalIndent(rep, "", "  ")
	if out := os.Getenv("TIER0_JSON_OUT"); out != "" {
		_ = os.WriteFile(out, raw, 0o644)
	}
	t.Logf("TIER0_SUMMARY runner=%s pass=%v fanout50_ms=%.1f spawn_p50=%.1fms spawn_p99=%.1fms wakeup_p50=%.1fms wakeup_p99=%.1fms drop_ms=%.1f crash_ms=%.1f idem=%d merge=%d/%d budget=%d/%d orphans=%d wall=%.2fs",
		rep.Runner, rep.Pass, rep.FanoutTotalMS, rep.SpawnP50MS, rep.SpawnP99MS,
		rep.WakeupP50MS, rep.WakeupP99MS, rep.StreamDropMS, rep.CrashDetectMS,
		rep.IdempotencyExecs, rep.MergeCommitted, rep.MergeConflicts,
		rep.BudgetUsed, rep.BudgetLimit, rep.OrphanedActors, rep.TotalSuiteWallSec)
}
