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

package verify_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/pipeline/pkg/contract"
	"example.com/pipeline/pkg/engine"
	"example.com/pipeline/pkg/ingest"
	"example.com/pipeline/pkg/sink"
	"example.com/pipeline/pkg/transform"
)

func TestIngestJSONLAndSchema(t *testing.T) {
	largePayload := strings.Repeat("x", 80*1024) // > 64 KiB default bufio.Scanner limit
	input := strings.Join([]string{
		"",
		fmt.Sprintf(`{"id":"r1","key":"k1","payload":%q,"attrs":{"env":"prod"},"timestamp":"2026-01-02T03:04:05Z"}`, largePayload),
		`not-valid-json`,
		`{"id":"","key":"k2","payload":"missing-id","attrs":{"env":"prod"}}`,
		`{"id":"r3","key":"k3","payload":"missing-attr","attrs":{}}`,
		`{"id":"r4","key":"k4","payload":"bad-ts","attrs":{"env":"prod"},"timestamp":"not-a-time"}`,
		`{"id":"r5","key":"k5","payload":"ok","attrs":{"env":"stage"}}`,
	}, "\n")

	// Strict mode must fail on the first invalid line with ErrInvalidRecord.
	strictSrc, err := ingest.NewSource(strings.NewReader(input), ingest.Options{
		Format: ingest.FormatJSONL,
		Schema: ingest.Schema{
			RequireID:     true,
			RequireKey:    true,
			RequiredAttrs: []string{"env"},
		},
		MaxLineBytes: 256 * 1024,
		SkipInvalid:  false,
	})
	if err != nil {
		t.Fatalf("NewSource strict: %v", err)
	}
	r1, err := strictSrc.Next(context.Background())
	if err != nil {
		t.Fatalf("Next r1: %v", err)
	}
	if r1.ID != "r1" || len(r1.Payload) != len(largePayload) || r1.Attrs["env"] != "prod" {
		t.Fatalf("unexpected r1: id=%q payloadLen=%d attrs=%v", r1.ID, len(r1.Payload), r1.Attrs)
	}
	if _, err := strictSrc.Next(context.Background()); !errors.Is(err, contract.ErrInvalidRecord) {
		t.Fatalf("strict mode invalid line err = %v, want ErrInvalidRecord", err)
	}
	_ = strictSrc.Close()

	// SkipInvalid mode must skip 4 bad records and yield r1 and r5.
	var invalidCallbacks int
	skipSrc, err := ingest.NewSource(strings.NewReader(input), ingest.Options{
		Format: ingest.FormatJSONL,
		Schema: ingest.Schema{
			RequireID:     true,
			RequireKey:    true,
			RequiredAttrs: []string{"env"},
		},
		MaxLineBytes: 256 * 1024,
		SkipInvalid:  true,
		OnInvalid: func(_ string, _ error) {
			invalidCallbacks++
		},
	})
	if err != nil {
		t.Fatalf("NewSource skip: %v", err)
	}
	var got []contract.Record
	for {
		rec, nerr := skipSrc.Next(context.Background())
		if errors.Is(nerr, io.EOF) {
			break
		}
		if nerr != nil {
			t.Fatalf("skipSrc.Next: %v", nerr)
		}
		got = append(got, rec)
	}
	if len(got) != 2 || got[0].ID != "r1" || got[1].ID != "r5" {
		t.Fatalf("got %d records (%+v), want [r1, r5]", len(got), got)
	}
	if skipSrc.Skipped() != 4 || invalidCallbacks != 4 {
		t.Fatalf("skipped=%d callbacks=%d, want 4", skipSrc.Skipped(), invalidCallbacks)
	}
	if err := skipSrc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := skipSrc.Next(context.Background()); !errors.Is(err, contract.ErrClosed) {
		t.Fatalf("Next after Close = %v, want ErrClosed", err)
	}
}

func TestIngestCSVQuotingAndAttrs(t *testing.T) {
	csvData := strings.Join([]string{
		`id,key,payload,timestamp,attr:env,attr:region`,
		`c1,k1,"hello, ""quoted"" world",2026-03-04T05:06:07Z,prod,us-east`,
		"c2,k2,\"line1\nline2\",2026-03-04T05:06:08Z,dev,",
		`c3,k3,too-long-payload,2026-03-04T05:06:09Z,prod,eu`,
		`c4,k4,bad-ts,not-rfc3339,prod,us`,
	}, "\n")

	src, err := ingest.NewSource(strings.NewReader(csvData), ingest.Options{
		Format: ingest.FormatCSV,
		Schema: ingest.Schema{
			RequireID:       true,
			RequireKey:      true,
			MaxPayloadBytes: 30,
		},
		SkipInvalid: true,
	})
	if err != nil {
		t.Fatalf("NewSource csv: %v", err)
	}
	defer src.Close()

	var recs []contract.Record
	for {
		r, err := src.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next csv: %v", err)
		}
		recs = append(recs, r)
	}
	if len(recs) != 3 {
		t.Fatalf("got %d CSV records, want 3 (skipped=%d)", len(recs), src.Skipped())
	}
	if string(recs[0].Payload) != `hello, "quoted" world` || recs[0].Attrs["env"] != "prod" || recs[0].Attrs["region"] != "us-east" {
		t.Fatalf("recs[0] mismatch: payload=%q attrs=%v", string(recs[0].Payload), recs[0].Attrs)
	}
	if string(recs[1].Payload) != "line1\nline2" || recs[1].Attrs["env"] != "dev" {
		t.Fatalf("recs[1] mismatch: payload=%q attrs=%v", string(recs[1].Payload), recs[1].Attrs)
	}
	if _, hasRegion := recs[1].Attrs["region"]; hasRegion {
		t.Fatalf("expected empty attr:region to be omitted, got %v", recs[1].Attrs)
	}
	if src.Skipped() != 1 {
		t.Fatalf("skipped = %d, want 1", src.Skipped())
	}
}

func TestTransformDedupEnrichFilter(t *testing.T) {
	var clockMu sync.Mutex
	now := time.Unix(1000, 0)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	dedup := transform.NewDedupProcessor("dedup", 100*time.Millisecond, 2, clock)
	staticAttrs := map[string]string{"service": "ingest-v1", "tier": "bronze"}
	enrich := transform.NewEnrichProcessor("enrich", staticAttrs, func(_ context.Context, r contract.Record) (map[string]string, error) {
		return map[string]string{"tier": "gold", "len": fmt.Sprintf("%d", len(r.Payload))}, nil
	})
	// Mutating caller's static map after construction must not affect enrich.
	staticAttrs["service"] = "mutated"

	filter := transform.NewFilterProcessor("filter", func(r contract.Record) bool {
		return r.Attrs["allow"] != "false"
	})
	chain := transform.NewChain("pipeline", dedup, enrich, filter)

	orig := contract.Record{
		ID:      "1",
		Key:     "kA",
		Payload: []byte("abc"),
		Attrs:   map[string]string{"allow": "true"},
	}
	out, err := chain.Process(context.Background(), orig)
	if err != nil {
		t.Fatalf("first Process: %v", err)
	}
	if out.Attrs["service"] != "ingest-v1" || out.Attrs["tier"] != "gold" || out.Attrs["len"] != "3" {
		t.Fatalf("enriched attrs = %v", out.Attrs)
	}
	if _, leaked := orig.Attrs["service"]; leaked {
		t.Fatalf("Process mutated caller's input Attrs map: %v", orig.Attrs)
	}

	// Same key within 100ms window must be dropped.
	advance(50 * time.Millisecond)
	if _, err := chain.Process(context.Background(), orig); !errors.Is(err, contract.ErrDrop) {
		t.Fatalf("duplicate within window err = %v, want ErrDrop", err)
	}

	// Fill maxEntries=2 with kB and kC to evict kA; then kA must pass again.
	if _, err := dedup.Process(context.Background(), contract.Record{ID: "2", Key: "kB"}); err != nil {
		t.Fatalf("kB: %v", err)
	}
	advance(10 * time.Millisecond)
	if _, err := dedup.Process(context.Background(), contract.Record{ID: "3", Key: "kC"}); err != nil {
		t.Fatalf("kC: %v", err)
	}
	if _, err := dedup.Process(context.Background(), contract.Record{ID: "4", Key: "kA"}); err != nil {
		t.Fatalf("kA after maxEntries eviction: %v", err)
	}

	// After window expiry, kC must pass again.
	advance(150 * time.Millisecond)
	if _, err := dedup.Process(context.Background(), contract.Record{ID: "5", Key: "kC"}); err != nil {
		t.Fatalf("kC after window expiry: %v", err)
	}

	// Filter drops disallowed record.
	if _, err := chain.Process(context.Background(), contract.Record{
		ID: "6", Key: "kDrop", Payload: []byte("x"), Attrs: map[string]string{"allow": "false"},
	}); !errors.Is(err, contract.ErrDrop) {
		t.Fatalf("filtered record err = %v, want ErrDrop", err)
	}

	// Concurrent -race check across 8 goroutines.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := range 50 {
				_, _ = chain.Process(context.Background(), contract.Record{
					ID:      fmt.Sprintf("%d-%d", gid, i),
					Key:     fmt.Sprintf("k-%d", i%5),
					Payload: []byte("hello"),
					Attrs:   map[string]string{"allow": "true"},
				})
			}
		}(g)
	}
	wg.Wait()
}

func TestSinkBatchRetryDLQAndAtomicFile(t *testing.T) {
	var attempts atomic.Int32
	var delivered [][]contract.Record
	var mu sync.Mutex

	// First batch succeeds on 2nd attempt; second batch fails permanently -> DLQ.
	bs, err := sink.NewBatchSink(func(_ context.Context, batch []contract.Record) error {
		n := attempts.Add(1)
		if n == 1 {
			return errors.New("transient io error")
		}
		if n == 2 {
			mu.Lock()
			delivered = append(delivered, batch)
			mu.Unlock()
			return nil
		}
		return errors.New("permanent downstream failure")
	}, sink.Options{
		BatchSize:    2,
		MaxRetries:   2,
		RetryBackoff: time.Millisecond,
		MaxDLQ:       3,
	})
	if err != nil {
		t.Fatalf("NewBatchSink: %v", err)
	}

	// Batch 1 (2 records) triggers auto-flush -> retries once -> succeeds.
	if err := bs.WriteBatch(context.Background(), []contract.Record{
		{ID: "1", Key: "k1", Payload: []byte("p1")},
		{ID: "2", Key: "k2", Payload: []byte("p2")},
	}); err != nil {
		t.Fatalf("WriteBatch 1: %v", err)
	}
	if len(delivered) != 1 || len(delivered[0]) != 2 {
		t.Fatalf("delivered = %+v, want 1 batch of 2", delivered)
	}

	// Batch 2 (4 records -> 2 chunks of 2) fails permanently -> lands in DLQ capped at MaxDLQ=3.
	err = bs.WriteBatch(context.Background(), []contract.Record{
		{ID: "3", Key: "k3"},
		{ID: "4", Key: "k4"},
		{ID: "5", Key: "k5"},
		{ID: "6", Key: "k6"},
	})
	if !errors.Is(err, contract.ErrDeadLettered) {
		t.Fatalf("WriteBatch 2 err = %v, want ErrDeadLettered", err)
	}
	dlq := bs.DeadLetters()
	if len(dlq) != 3 {
		t.Fatalf("len(DeadLetters) = %d, want 3 (MaxDLQ)", len(dlq))
	}
	if dlq[0].Record.ID != "4" || dlq[1].Record.ID != "5" || dlq[2].Record.ID != "6" {
		t.Fatalf("unexpected DLQ tail IDs: %q, %q, %q", dlq[0].Record.ID, dlq[1].Record.ID, dlq[2].Record.ID)
	}
	if dlq[0].Attempts != 3 || dlq[0].Stage != "sink" {
		t.Fatalf("unexpected DLQ metadata: %+v", dlq[0])
	}
	_ = bs.Close()
	if len(bs.DeadLetters()) != 3 {
		t.Fatalf("DeadLetters after Close = %d, want 3", len(bs.DeadLetters()))
	}

	// Atomic file writer check: produces valid JSONL files and zero leftover temp files.
	dir := t.TempDir()
	afw := sink.NewAtomicFileWriter(dir)
	fileSink, err := sink.NewBatchSink(afw, sink.Options{BatchSize: 2})
	if err != nil {
		t.Fatalf("NewBatchSink atomic file: %v", err)
	}
	if err := fileSink.WriteBatch(context.Background(), []contract.Record{
		{ID: "f1", Key: "a", Payload: []byte("one")},
		{ID: "f2", Key: "b", Payload: []byte("two")},
		{ID: "f3", Key: "c", Payload: []byte("three")},
	}); err != nil {
		t.Fatalf("fileSink WriteBatch: %v", err)
	}
	if err := fileSink.Flush(context.Background()); err != nil {
		t.Fatalf("fileSink Flush: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 batch files in %s, got %d", dir, len(entries))
	}
	var ids []string
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".jsonl") {
			t.Fatalf("unexpected non-.jsonl file left in dir: %s", e.Name())
		}
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("open %s: %v", e.Name(), err)
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			var r contract.Record
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				t.Fatalf("unmarshal %s: %v", e.Name(), err)
			}
			ids = append(ids, r.ID)
		}
		_ = f.Close()
	}
	sort.Strings(ids)
	if strings.Join(ids, ",") != "f1,f2,f3" {
		t.Fatalf("atomic file IDs = %v, want [f1 f2 f3]", ids)
	}
}

func TestEngineEndToEndJSONL(t *testing.T) {
	var lines []string
	for i := range 30 {
		key := fmt.Sprintf("k-%d", i%15) // 15 unique keys -> 15 duplicates dropped
		env := "prod"
		if i%5 == 0 {
			env = "ignore"
		}
		lines = append(lines, fmt.Sprintf(`{"id":"id-%d","key":%q,"payload":"msg-%d","attrs":{"env":%q}}`, i, key, i, env))
	}
	src, err := ingest.NewSource(strings.NewReader(strings.Join(lines, "\n")), ingest.Options{
		Format: ingest.FormatJSONL,
		Schema: ingest.Schema{RequireID: true, RequireKey: true},
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	defer src.Close()

	dir := t.TempDir()
	snk, err := sink.NewBatchSink(sink.NewAtomicFileWriter(dir), sink.Options{BatchSize: 4})
	if err != nil {
		t.Fatalf("NewBatchSink: %v", err)
	}
	defer snk.Close()

	eng, err := engine.New(engine.Config{
		Source: src,
		Processors: []contract.Processor{
			transform.NewDedupProcessor("dedup", time.Minute, 100, nil),
			transform.NewFilterProcessor("only-prod", func(r contract.Record) bool {
				return r.Attrs["env"] == "prod"
			}),
			transform.NewEnrichProcessor("tag", map[string]string{"processed": "yes"}, nil),
		},
		Sink:          snk,
		Workers:       4,
		BufferSize:    8,
		BatchSize:     4,
		FlushInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}

	snap, err := eng.Run(context.Background())
	if err != nil {
		t.Fatalf("engine.Run: %v", err)
	}
	if snap.Ingested != 30 {
		t.Fatalf("Ingested = %d, want 30", snap.Ingested)
	}
	if snap.InFlight != 0 {
		t.Fatalf("InFlight = %d, want 0", snap.InFlight)
	}
	if snap.Ingested != snap.Dropped+snap.TransformErr+snap.Delivered+snap.DeadLettered {
		t.Fatalf("conservation violated: %+v", snap)
	}
	if snap.Delivered == 0 || snap.Delivered > 15 {
		t.Fatalf("unexpected Delivered = %d (want 1..15 after dedup+filter)", snap.Delivered)
	}

	// Verify every written file record carries processed=yes and count matches snap.Delivered.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var fileCount int64
	for _, e := range entries {
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			var r contract.Record
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if r.Attrs["processed"] != "yes" || r.Attrs["env"] != "prod" {
				t.Fatalf("unexpected written record: %+v", r)
			}
			fileCount++
		}
		_ = f.Close()
	}
	if fileCount != snap.Delivered {
		t.Fatalf("fileCount=%d != snap.Delivered=%d", fileCount, snap.Delivered)
	}
}

type countedSource struct {
	total   int
	delay   time.Duration
	emitted atomic.Int64
	onEmit  func(n int64)
}

func (s *countedSource) Next(ctx context.Context) (contract.Record, error) {
	if err := ctx.Err(); err != nil {
		return contract.Record{}, err
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return contract.Record{}, ctx.Err()
		}
	}
	n := s.emitted.Add(1)
	if int(n) > s.total {
		s.emitted.Add(-1)
		return contract.Record{}, io.EOF
	}
	if s.onEmit != nil {
		s.onEmit(n)
	}
	return contract.Record{
		ID:      fmt.Sprintf("r-%d", n),
		Key:     fmt.Sprintf("k-%d", n),
		Payload: []byte("payload"),
	}, nil
}

func (s *countedSource) Close() error { return nil }

func TestEngineBackpressure(t *testing.T) {
	src := &countedSource{total: 500}
	firstWriteEntered := make(chan struct{})
	releaseSink := make(chan struct{})
	var once sync.Once
	var totalWritten atomic.Int64

	snk, err := sink.NewBatchSink(func(_ context.Context, batch []contract.Record) error {
		once.Do(func() { close(firstWriteEntered) })
		<-releaseSink
		totalWritten.Add(int64(len(batch)))
		return nil
	}, sink.Options{BatchSize: 2})
	if err != nil {
		t.Fatalf("NewBatchSink: %v", err)
	}

	eng, err := engine.New(engine.Config{
		Source:        src,
		Sink:          snk,
		Workers:       2,
		BufferSize:    2,
		BatchSize:     2,
		FlushInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}

	done := make(chan struct{})
	var (
		snap contract.MetricsSnapshot
		rerr error
	)
	go func() {
		defer close(done)
		snap, rerr = eng.Run(context.Background())
	}()

	select {
	case <-firstWriteEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for sink to receive first batch")
	}

	// Give the reader time to fill all bounded buffers and prove it blocks under backpressure.
	time.Sleep(50 * time.Millisecond)
	emittedWhileBlocked := src.emitted.Load()
	if emittedWhileBlocked > 25 {
		close(releaseSink)
		<-done
		t.Fatalf("backpressure failed: source emitted %d/500 records while sink was blocked (want <= 25)", emittedWhileBlocked)
	}

	close(releaseSink)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for engine to finish after releasing sink")
	}
	if rerr != nil {
		t.Fatalf("Run: %v", rerr)
	}
	if snap.Ingested != 500 || snap.Delivered != 500 || totalWritten.Load() != 500 || snap.InFlight != 0 {
		t.Fatalf("unexpected final counts: snap=%+v written=%d", snap, totalWritten.Load())
	}
}

func TestEngineDLQAndTransformErrors(t *testing.T) {
	src := &countedSource{total: 20}
	var transformErrs atomic.Int64

	poisonProc := transform.NewEnrichProcessor("poison-check", nil, func(_ context.Context, r contract.Record) (map[string]string, error) {
		if r.ID == "r-3" || r.ID == "r-11" {
			return nil, errors.New("poison record")
		}
		return map[string]string{"ok": "1"}, nil
	})

	var batchCalls atomic.Int32
	snk, err := sink.NewBatchSink(func(_ context.Context, batch []contract.Record) error {
		// Fail every 2nd batch permanently (BatchSize=3, MaxRetries=0).
		if batchCalls.Add(1)%2 == 0 {
			return errors.New("disk full")
		}
		return nil
	}, sink.Options{BatchSize: 3, MaxRetries: 0})
	if err != nil {
		t.Fatalf("NewBatchSink: %v", err)
	}

	eng, err := engine.New(engine.Config{
		Source:        src,
		Processors:    []contract.Processor{poisonProc},
		Sink:          snk,
		Workers:       3,
		BufferSize:    4,
		BatchSize:     3,
		FlushInterval: 10 * time.Millisecond,
		OnTransformError: func(_ contract.Record, _ string, _ error) {
			transformErrs.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}

	snap, err := eng.Run(context.Background())
	if err != nil {
		t.Fatalf("Run should survive DLQ + transform errors without aborting, got: %v", err)
	}
	if snap.Ingested != 20 || snap.TransformErr != 2 || transformErrs.Load() != 2 {
		t.Fatalf("expected 20 ingested and 2 transform errs: snap=%+v cb=%d", snap, transformErrs.Load())
	}
	if snap.DeadLettered == 0 || snap.DeadLettered != int64(len(snk.DeadLetters())) {
		t.Fatalf("dead-letter accounting mismatch: snap.DeadLettered=%d len(DLQ)=%d", snap.DeadLettered, len(snk.DeadLetters()))
	}
	if snap.InFlight != 0 || snap.Ingested != snap.Dropped+snap.TransformErr+snap.Delivered+snap.DeadLettered {
		t.Fatalf("conservation violated: %+v", snap)
	}
}

func TestEngineGracefulDrainAndRace(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var cancelOnce sync.Once
	src := &countedSource{
		total: 2000,
		delay: time.Millisecond,
		onEmit: func(n int64) {
			if n >= 40 {
				cancelOnce.Do(cancel)
			}
		},
	}

	var delivered atomic.Int64
	snk, err := sink.NewBatchSink(func(_ context.Context, batch []contract.Record) error {
		time.Sleep(2 * time.Millisecond)
		delivered.Add(int64(len(batch)))
		return nil
	}, sink.Options{BatchSize: 4})
	if err != nil {
		t.Fatalf("NewBatchSink: %v", err)
	}

	eng, err := engine.New(engine.Config{
		Source: src,
		Processors: []contract.Processor{
			transform.NewEnrichProcessor("enrich", map[string]string{"v": "1"}, nil),
		},
		Sink:          snk,
		Workers:       4,
		BufferSize:    8,
		BatchSize:     4,
		FlushInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}

	// Poll eng.Metrics() concurrently to verify -race safety.
	stopPoll := make(chan struct{})
	var pollWG sync.WaitGroup
	pollWG.Add(1)
	go func() {
		defer pollWG.Done()
		for {
			select {
			case <-stopPoll:
				return
			default:
				_ = eng.Metrics()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	snap, rerr := eng.Run(ctx)
	close(stopPoll)
	pollWG.Wait()

	if !errors.Is(rerr, context.Canceled) {
		t.Fatalf("Run err = %v, want context.Canceled", rerr)
	}
	if snap.Ingested < 40 {
		t.Fatalf("Ingested = %d, want >= 40", snap.Ingested)
	}
	if snap.InFlight != 0 {
		t.Fatalf("InFlight after graceful drain = %d, want 0", snap.InFlight)
	}
	if snap.Delivered != delivered.Load() {
		t.Fatalf("snap.Delivered=%d != actual sink delivered=%d (in-flight records lost!)", snap.Delivered, delivered.Load())
	}
	if snap.Ingested != snap.Dropped+snap.TransformErr+snap.Delivered+snap.DeadLettered {
		t.Fatalf("conservation violated after graceful drain: %+v", snap)
	}
}
