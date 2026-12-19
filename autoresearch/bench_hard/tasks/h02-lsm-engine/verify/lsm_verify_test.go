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

package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestBloomFilterFPR(t *testing.T) {
	const n = 5000
	keys := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte(fmt.Sprintf("present-key-%06d", i))
	}
	bf := NewBloomFilter(keys, 10)
	raw := bf.Bytes()
	if len(raw) == 0 {
		t.Fatal("empty bloom filter bytes")
	}
	bf2, err := DecodeBloomFilter(raw)
	if err != nil {
		t.Fatalf("DecodeBloomFilter: %v", err)
	}
	for _, k := range keys {
		if !bf2.MayContain(k) {
			t.Fatalf("false negative for %q", k)
		}
	}
	fp := 0
	const probes = 10000
	for i := 0; i < probes; i++ {
		if bf2.MayContain([]byte(fmt.Sprintf("absent-key-%06d", i))) {
			fp++
		}
	}
	rate := float64(fp) / float64(probes)
	if rate >= 0.05 {
		t.Fatalf("bloom FPR too high: %.4f (%d/%d), want < 0.05", rate, fp, probes)
	}
}

func TestWALRoundTripAndCorruptTail(t *testing.T) {
	p := filepath.Join(t.TempDir(), "test.wal")
	w, err := OpenWAL(p, false)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	for i := 0; i < 50; i++ {
		if err := w.Append(Entry{
			Key:   []byte(fmt.Sprintf("k%03d", i)),
			Value: []byte(fmt.Sprintf("v\x00%03d", i)),
		}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Append garbage partial tail.
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03})
	_ = f.Close()

	w2, err := OpenWAL(p, false)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	defer w2.Close()
	got, err := w2.Replay()
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if len(got) != 50 {
		t.Fatalf("got %d entries, want 50", len(got))
	}
	if err := w2.Append(Entry{Key: []byte("k050"), Value: []byte("ok")}); err != nil {
		t.Fatalf("Append after recovery: %v", err)
	}
}

func TestSSTableRoundTripAndCorruption(t *testing.T) {
	p := filepath.Join(t.TempDir(), "t.sst")
	entries := make([]Entry, 500)
	for i := range entries {
		entries[i] = Entry{
			Key:       []byte(fmt.Sprintf("key-%05d", i)),
			Value:     bytes.Repeat([]byte{byte(i)}, 64),
			Tombstone: i%17 == 0,
		}
	}
	st, err := WriteSSTable(p, entries, 4096, 10)
	if err != nil {
		t.Fatalf("WriteSSTable: %v", err)
	}
	_ = st.Close()

	st2, err := OpenSSTable(p)
	if err != nil {
		t.Fatalf("OpenSSTable: %v", err)
	}
	defer st2.Close()
	for i := 0; i < 500; i += 7 {
		e, ok, err := st2.Get([]byte(fmt.Sprintf("key-%05d", i)))
		if err != nil || !ok {
			t.Fatalf("Get %d: ok=%v err=%v", i, ok, err)
		}
		if e.Tombstone != (i%17 == 0) {
			t.Fatalf("tombstone mismatch at %d", i)
		}
	}
	if _, ok, err := st2.Get([]byte("missing")); err != nil || ok {
		t.Fatalf("expected missing, got ok=%v err=%v", ok, err)
	}

	// Corrupt last byte (footer).
	bad := filepath.Join(t.TempDir(), "bad.sst")
	raw, _ := os.ReadFile(p)
	raw[len(raw)-1] ^= 0xff
	_ = os.WriteFile(bad, raw, 0o644)
	if _, err := OpenSSTable(bad); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt, got %v", err)
	}
}

func TestBasicCRUDAndCopySafety(t *testing.T) {
	db, err := Open(t.TempDir(), Options{MemTableSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if err := db.Put([]byte("a"), []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("empty"), []byte{}); err != nil {
		t.Fatal(err)
	}
	v, err := db.Get([]byte("a"))
	if err != nil || string(v) != "hello" {
		t.Fatalf("Get a: %q %v", v, err)
	}
	v[0] = 'X'
	v2, _ := db.Get([]byte("a"))
	if string(v2) != "hello" {
		t.Fatalf("Get did not return copy: %q", v2)
	}
	ev, err := db.Get([]byte("empty"))
	if err != nil || len(ev) != 0 {
		t.Fatalf("Get empty: %q %v", ev, err)
	}
	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("b"), []byte("1")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestLargeReopen20kKeys(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemTableSize: 16 * 1024, BlockSize: 4096, BloomBitsKey: 10, L0Trigger: 4}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string]string, 20000)
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("k%06d", i)
		v := fmt.Sprintf("v1-%06d-payload", i)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	for i := 0; i < 20000; i += 3 {
		k := fmt.Sprintf("k%06d", i)
		if err := db.Delete([]byte(k)); err != nil {
			t.Fatal(err)
		}
		delete(want, k)
	}
	for i := 1; i < 20000; i += 5 {
		k := fmt.Sprintf("k%06d", i)
		if _, ok := want[k]; ok {
			v := fmt.Sprintf("v2-%06d", i)
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			want[k] = v
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("k%06d", i)
		got, err := db2.Get([]byte(k))
		if wv, ok := want[k]; ok {
			if err != nil || string(got) != wv {
				t.Fatalf("key %s: got %q (%v), want %q", k, got, err, wv)
			}
		} else if !errors.Is(err, ErrNotFound) {
			t.Fatalf("deleted key %s: got %q (%v)", k, got, err)
		}
	}
}

func TestCrashRecoveryFromWAL(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		_ = db.Put([]byte(fmt.Sprintf("ck-%03d", i)), []byte(fmt.Sprintf("cv-%03d", i)))
	}
	_ = db.Delete([]byte("ck-050"))
	// Simulate crash: do NOT call db.Close(); append garbage to any .wal file.
	matches, _ := filepath.Glob(filepath.Join(dir, "*.wal"))
	for _, m := range matches {
		f, err := os.OpenFile(m, os.O_WRONLY|os.O_APPEND, 0o644)
		if err == nil {
			_, _ = f.Write([]byte{0xff, 0x00, 0xaa})
			_ = f.Close()
		}
	}
	db2, err := Open(dir, Options{MemTableSize: 1 << 20})
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer db2.Close()
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("ck-%03d", i)
		got, err := db2.Get([]byte(k))
		if i == 50 {
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("deleted key %s survived crash: %q", k, got)
			}
			continue
		}
		if err != nil || string(got) != fmt.Sprintf("cv-%03d", i) {
			t.Fatalf("key %s: got %q (%v)", k, got, err)
		}
	}
}

func TestCompactionReducesL0AndGCTombstones(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{MemTableSize: 2048, L0Trigger: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for round := 0; round < 10; round++ {
		for i := 0; i < 100; i++ {
			_ = db.Put([]byte(fmt.Sprintf("k%03d", i)), bytes.Repeat([]byte{'a'}, 64))
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 100; i++ {
		_ = db.Delete([]byte(fmt.Sprintf("k%03d", i)))
	}
	_ = db.Flush()
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	st := db.Stats()
	if st.Compacts == 0 {
		t.Fatalf("expected Compacts > 0, got %+v", st)
	}
	if len(st.LevelFiles) > 0 && st.LevelFiles[0] >= 4 {
		t.Fatalf("expected L0 < 4 after compaction, got %+v", st.LevelFiles)
	}
	// Verify all keys deleted.
	it, err := db.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	if it.Next() {
		t.Fatalf("expected empty scan after deleting all keys, saw %q", it.Key())
	}
}

func TestScanOrderingBoundsAndSnapshot(t *testing.T) {
	db, err := Open(t.TempDir(), Options{MemTableSize: 1024, L0Trigger: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 100; i++ {
		_ = db.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%03d", i)))
	}
	_ = db.Flush()
	for i := 10; i < 20; i++ {
		_ = db.Delete([]byte(fmt.Sprintf("k%03d", i)))
	}
	_ = db.Put([]byte("k025"), []byte("updated"))

	it, err := db.Scan([]byte("k005"), []byte("k030"))
	if err != nil {
		t.Fatal(err)
	}
	// Mutate after Scan started — must not affect snapshot.
	_ = db.Put([]byte("k006"), []byte("mutated-after-scan"))
	_ = db.Put([]byte("k015"), []byte("resurrected"))
	_ = db.Delete([]byte("k007"))

	var got []string
	for it.Next() {
		got = append(got, fmt.Sprintf("%s=%s", it.Key(), it.Value()))
	}
	_ = it.Close()

	var want []string
	for i := 5; i < 30; i++ {
		if i >= 10 && i < 20 {
			continue
		}
		v := fmt.Sprintf("v%03d", i)
		if i == 25 {
			v = "updated"
		}
		want = append(want, fmt.Sprintf("k%03d=%s", i, v))
	}
	if len(got) != len(want) {
		t.Fatalf("scan len %d != %d\ngot:  %v\nwant: %v", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("scan[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestOverwriteAcrossMultipleL0AndL1(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{MemTableSize: 1024, L0Trigger: 3})
	if err != nil {
		t.Fatal(err)
	}
	for gen := 0; gen < 8; gen++ {
		_ = db.Put([]byte("hot"), []byte(fmt.Sprintf("gen-%d", gen)))
		_ = db.Put([]byte(fmt.Sprintf("pad-%d", gen)), bytes.Repeat([]byte{'z'}, 200))
		_ = db.Flush()
	}
	_ = db.Close()
	db2, err := Open(dir, Options{MemTableSize: 1024, L0Trigger: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	v, err := db2.Get([]byte("hot"))
	if err != nil || string(v) != "gen-7" {
		t.Fatalf("hot key: got %q (%v), want gen-7", v, err)
	}
}

func TestConcurrentRaceStress(t *testing.T) {
	db, err := Open(t.TempDir(), Options{MemTableSize: 4096, L0Trigger: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 1)))
			for i := 0; i < 300; i++ {
				k := []byte(fmt.Sprintf("k%03d", rng.Intn(100)))
				switch rng.Intn(4) {
				case 0, 1:
					_ = db.Put(k, []byte(fmt.Sprintf("w%d-%d", id, i)))
				case 2:
					_, _ = db.Get(k)
				case 3:
					_ = db.Delete(k)
				}
				if i%50 == 0 {
					it, err := db.Scan([]byte("k010"), []byte("k040"))
					if err == nil {
						for it.Next() {
							_ = it.Key()
						}
						_ = it.Close()
					}
				}
			}
		}(w)
	}
	wg.Wait()
	if err := db.Put([]byte("marker"), []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get([]byte("marker")); err != nil || string(v) != "ok" {
		t.Fatalf("marker after stress: %q (%v)", v, err)
	}
}
