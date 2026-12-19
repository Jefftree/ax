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

package kvstore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestBasicCRUDAndCopy(t *testing.T) {
	s, err := Open("", Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	if _, ok := s.Get("missing"); ok {
		t.Fatal("expected missing key")
	}
	orig := []byte("hello\nworld\x00!")
	if err := s.Set("k1", orig, 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	orig[0] = 'X'
	got, ok := s.Get("k1")
	if !ok || !bytes.Equal(got, []byte("hello\nworld\x00!")) {
		t.Fatalf("got %q ok=%v", got, ok)
	}
	got[0] = 'Y'
	got2, _ := s.Get("k1")
	if got2[0] != 'h' {
		t.Fatal("Get returned aliasing slice")
	}
	_ = s.Set("b", []byte("1"), 0)
	_ = s.Set("a", []byte("2"), 0)
	if ks := s.Keys(); !slices.Equal(ks, []string{"a", "b", "k1"}) {
		t.Fatalf("Keys = %v", ks)
	}
	if err := s.Delete("b"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, ok := s.Get("b"); ok {
		t.Fatal("expected b deleted")
	}
}

func TestTTLExpiration(t *testing.T) {
	now := time.Unix(1000, 0)
	s, err := Open("", Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	_ = s.Set("ephemeral", []byte("v"), 50*time.Millisecond)
	_ = s.Set("forever", []byte("p"), 0)
	now = now.Add(49 * time.Millisecond)
	if _, ok := s.Get("ephemeral"); !ok {
		t.Fatal("expired too early")
	}
	now = now.Add(2 * time.Millisecond)
	if _, ok := s.Get("ephemeral"); ok {
		t.Fatal("should be expired")
	}
	if ks := s.Keys(); !slices.Equal(ks, []string{"forever"}) {
		t.Fatalf("Keys after expiry = %v", ks)
	}
}

func TestWALPersistence(t *testing.T) {
	dir := t.TempDir()
	wal := filepath.Join(dir, "store.wal")
	now := time.Unix(2000, 0)
	s, err := Open(wal, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("Open1: %v", err)
	}
	bin := []byte{0, 1, 2, '\n', '\r', 255}
	_ = s.Set("bin", bin, 0)
	_ = s.Set("del", []byte("x"), 0)
	_ = s.Set("exp", []byte("y"), time.Second)
	_ = s.Delete("del")
	if err := s.Close(); err != nil {
		t.Fatalf("Close1: %v", err)
	}

	now = now.Add(2 * time.Second)
	s2, err := Open(wal, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("Open2: %v", err)
	}
	defer s2.Close()
	got, ok := s2.Get("bin")
	if !ok || !bytes.Equal(got, bin) {
		t.Fatalf("bin = %v ok=%v", got, ok)
	}
	if _, ok := s2.Get("del"); ok {
		t.Fatal("del resurrected")
	}
	if _, ok := s2.Get("exp"); ok {
		t.Fatal("exp resurrected")
	}
}

func TestHTTPAPI(t *testing.T) {
	s, err := Open("", Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	h := NewHandler(s)

	req := httptest.NewRequest(http.MethodPut, "/kv/foo?ttl=10s", bytes.NewBufferString("bar"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("PUT status = %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/kv/foo", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "bar" {
		t.Fatalf("GET = %d %q", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/kv", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var keys []string
	if err := json.Unmarshal(rec.Body.Bytes(), &keys); err != nil || !slices.Equal(keys, []string{"foo"}) {
		t.Fatalf("LIST = %s err=%v", rec.Body.String(), err)
	}

	req = httptest.NewRequest(http.MethodDelete, "/kv/foo", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE = %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/kv/foo", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET missing = %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPut, "/kv/bad?ttl=nope", bytes.NewBufferString("x"))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("PUT bad ttl = %d", rec.Code)
	}
}

func TestConcurrency(t *testing.T) {
	s, err := Open("", Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 100 {
				k := fmt.Sprintf("k-%d-%d", id, i%10)
				_ = s.Set(k, []byte("v"), 0)
				_, _ = s.Get(k)
				_ = s.Keys()
				if i%7 == 0 {
					_ = s.Delete(k)
				}
			}
		}(g)
	}
	wg.Wait()
}
