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

package gate

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/ax/internal/swarm/board"
)

func TestCheckExportedAPI(t *testing.T) {
	starterFiles := map[string]string{
		"go.mod": "module example.com/h2mux\n\ngo 1.22\n",
		"types.go": `package h2mux

import "time"

const DefaultMaxFrameSize = 16384

var StaticTable = []string{"a"}

type FrameType uint8
type AliasTime = time.Time

type Transport interface {
	Send(id uint32, payload []byte) error
}

type Conn struct{}

type Stream struct {
	ID      uint32
	Payload any
	priv    int
}
`,
		"stream.go": `package h2mux

func NewStream(id uint32) *Stream { return &Stream{ID: id} }
func (s *Stream) Transition(ft FrameType, outbound bool) error { return nil }
func (s *Stream) Read(p []byte) (int, error) { return 0, nil }
`,
	}

	t.Run("exact NewStream mutation is caught with crisp message", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		mutated := `package h2mux

func NewStream(id uint32, conn *Conn, sendWin, recvWin int64) *Stream { return &Stream{ID: id} }
func (s *Stream) Transition(ft FrameType, outbound bool) error { return nil }
func (s *Stream) Read(p []byte) (int, error) { return 0, nil }
`
		if err := os.WriteFile(filepath.Join(dir, "stream.go"), []byte(mutated), 0o644); err != nil {
			t.Fatal(err)
		}

		violations := CheckExportedAPI(orig, dir)
		if len(violations) != 1 {
			t.Fatalf("expected 1 violation, got %d: %v", len(violations), violations)
		}
		want := `API DRIFT: exported func NewStream changed from "func NewStream(uint32) *Stream" to "func NewStream(uint32, *Conn, int64, int64) *Stream"; restore the exact starter exported signature (use an unexported helper if extra params are needed)`
		if violations[0] != want {
			t.Fatalf("violation mismatch:\ngot:  %s\nwant: %s", violations[0], want)
		}
	})

	t.Run("adding unexported helper, extra struct fields, new methods, renamed params, any/interface{}, import alias, and cross-file move are allowed", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		// Replace types.go: add exported+unexported fields to Stream, remove unexported priv,
		// swap any -> interface{}, alias "time" as tm, and move NewStream here.
		typesUpdated := `package h2mux

import tm "time"

const (
	DefaultMaxFrameSize = 16384
	ExtraConst          = 42
)

var (
	StaticTable = []string{"a", "b"}
	ExtraVar    = "ok"
)

type FrameType uint8
type AliasTime = tm.Time

type Transport interface {
	Send(streamID uint32, data []byte) error
}

type Conn struct {
	mu int
}

type Stream struct {
	ID       uint32
	Payload  interface{}
	Extra    string
	internal *Conn
}

func NewStream(streamID uint32) *Stream { return newStreamInternal(streamID, nil) }
func newStreamInternal(id uint32, c *Conn) *Stream { return &Stream{ID: id, internal: c} }
func (s *Stream) ExtraMethod() int { return 1 }
`
		streamUpdated := `package h2mux

func (st *Stream) Transition(frameType FrameType, isOut bool) (err error) { return nil }
func (st *Stream) Read(buf []byte) (n int, err error) { return 0, nil }
func BrandNewHelper() string { return "hi" }
`
		if err := os.WriteFile(filepath.Join(dir, "types.go"), []byte(typesUpdated), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "stream.go"), []byte(streamUpdated), 0o644); err != nil {
			t.Fatal(err)
		}

		if violations := CheckExportedAPI(orig, dir); len(violations) != 0 {
			t.Fatalf("expected 0 violations for compatible additions, got: %v", violations)
		}
	})

	t.Run("changing exported struct field type, removing const/var, mutating method, widening interface, and changing defined type are all caught", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		badTypes := `package h2mux

import "time"

// DefaultMaxFrameSize const removed
// StaticTable var removed

type FrameType int
type AliasTime = time.Time

type Transport interface {
	Send(id uint32, payload []byte) error
	Close() error
}

type Conn struct{}

type Stream struct {
	ID      int64
	Payload any
}
`
		badStream := `package h2mux

func NewStream(id uint32) *Stream { return &Stream{ID: int64(id)} }
func (s Stream) Transition(ft FrameType, outbound bool) error { return nil }
func (s *Stream) Read(p []byte) (int, error) { return 0, nil }
`
		if err := os.WriteFile(filepath.Join(dir, "types.go"), []byte(badTypes), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "stream.go"), []byte(badStream), 0o644); err != nil {
			t.Fatal(err)
		}

		violations := CheckExportedAPI(orig, dir)
		joined := FormatAPIViolations(violations)
		for _, wantSubstr := range []string{
			`exported struct field Stream.ID changed type from "uint32" to "int64"`,
			`exported const DefaultMaxFrameSize was removed`,
			`exported var StaticTable was removed`,
			`exported type FrameType changed underlying type from "uint8" to "int"`,
			`exported interface Transport added unexpected method "Close() error"`,
			`exported method Stream.Transition changed from "func (*Stream) Transition(FrameType, bool) error" to "func (Stream) Transition(FrameType, bool) error"`,
		} {
			if !strings.Contains(joined, wantSubstr) {
				t.Fatalf("missing expected violation %q in:\n%s", wantSubstr, joined)
			}
		}
	})

	t.Run("syntax error in another file suppresses bogus removed-symbol noise while catching real mutations", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		if err := os.WriteFile(filepath.Join(dir, "types.go"), []byte("package h2mux\nfunc Broken(\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "stream.go"), []byte("package h2mux\nfunc NewStream(id uint32, extra int) *Stream { return nil }\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		violations := CheckExportedAPI(orig, dir)
		joined := FormatAPIViolations(violations)
		if !strings.Contains(joined, "exported func NewStream changed") {
			t.Fatalf("expected real NewStream mutation caught, got:\n%s", joined)
		}
		if strings.Contains(joined, "was removed") {
			t.Fatalf("did not expect bogus removed-symbol errors on syntax error, got:\n%s", joined)
		}
	})
}

func TestGateEnforcesExportedAPIContract(t *testing.T) {
	repo := initTestRepo(t, map[string]string{
		"go.mod": "module example.com/api\n\ngo 1.22\n",
		"stream.go": `package api

type Stream struct {
	ID uint32
}

func NewStream(id uint32) *Stream { return &Stream{ID: id} }
`,
	})
	b := board.NewMemoryStore()
	defer b.Close()

	g, err := New(context.Background(), Config{
		RepoDir:   repo,
		Mode:      ModeCollaborative,
		VerifyCmd: []string{"go", "build", "./..."},
		Env:       []string{"GOTOOLCHAIN=local"},
		Board:     b,
	})
	if err != nil {
		t.Fatal(err)
	}

	drifted := `package api

type Stream struct {
	ID uint32
}

func NewStream(id uint32, maxWin int64) *Stream { return &Stream{ID: id} }
`
	patch := makePatch(t, repo, "stream.go", drifted)

	// Even with SkipVerify: true (parallel collab wave), Submit MUST reject API drift.
	res := g.Submit(context.Background(), Submission{
		Worker:     "w1",
		Patch:      patch,
		SkipVerify: true,
	})
	if res.Accepted || res.Stage != "api_check" {
		t.Fatalf("expected api_check rejection, got %+v", res)
	}
	if !strings.Contains(res.Error, "API DRIFT: exported func NewStream changed") {
		t.Fatalf("unexpected error: %s", res.Error)
	}
	msgs, _ := b.Read(context.Background(), 0, board.Filter{To: "w1"})
	if len(msgs) != 1 || !strings.Contains(msgs[0].Body, "API DRIFT:") {
		t.Fatalf("expected targeted API DRIFT board rejection, got %+v", msgs)
	}

	// VerifyWith MUST also catch API drift if a drifted commit was seeded with SkipAPICheck.
	seedRes := g.Submit(context.Background(), Submission{
		Worker:       "seed",
		Patch:        patch,
		SkipVerify:   true,
		SkipAPICheck: true,
	})
	if !seedRes.Accepted {
		t.Fatalf("expected SkipAPICheck seed accepted, got %+v", seedRes)
	}
	vres := g.Verify(context.Background())
	if vres.Accepted || vres.Stage != "api_check" || !strings.Contains(vres.Error, "API DRIFT:") {
		t.Fatalf("expected Verify to reject drifted commit at api_check, got %+v", vres)
	}

	// Restoring exact signature with an unexported helper passes Submit and Verify.
	fixed := `package api

type Stream struct {
	ID     uint32
	maxWin int64
}

func NewStream(id uint32) *Stream { return newStreamWithWindow(id, 65535) }
func newStreamWithWindow(id uint32, maxWin int64) *Stream { return &Stream{ID: id, maxWin: maxWin} }
`
	fixPatch := makePatch(t, repo, "stream.go", fixed)
	okRes := g.Submit(context.Background(), Submission{
		Worker: "w1",
		Patch:  fixPatch,
	})
	if !okRes.Accepted {
		t.Fatalf("expected compatible fix accepted, got %+v", okRes)
	}
}

func TestCheckExportedAPIWithPromptAdditiveInterface(t *testing.T) {
	starterFiles := map[string]string{
		"go.mod": "module example.com/board\n\ngo 1.22\n",
		"board.go": `package board

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type Store interface {
	Post(ctx context.Context, e Entry) (Entry, error)
	Read(ctx context.Context, since int64) ([]Entry, error)
}
`,
	}

	prompt := "Add Query(ctx context.Context, opts QueryOptions) ([]Entry, error) and Compact(ctx context.Context, maxEntries int) (int, error) to Store."

	t.Run("prompt-requested additive methods on existing interface have zero drift", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		extended := `package board

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type QueryOptions struct {
	Limit int
}

type Store interface {
	Post(ctx context.Context, e Entry) (Entry, error)
	Read(ctx context.Context, since int64) ([]Entry, error)
	Query(ctx context.Context, opts QueryOptions) ([]Entry, error)
	Compact(ctx context.Context, maxEntries int) (int, error)
}
`
		if err := os.WriteFile(filepath.Join(dir, "board.go"), []byte(extended), 0o644); err != nil {
			t.Fatal(err)
		}

		if violations := CheckExportedAPIWithPrompt(orig, dir, prompt); len(violations) != 0 {
			t.Fatalf("expected 0 drift for prompt-requested Query & Compact, got: %v", violations)
		}

		// Backward-compatible CheckExportedAPI without prompt still flags widening.
		if strictViolations := CheckExportedAPI(orig, dir); len(strictViolations) != 2 {
			t.Fatalf("expected 2 violations without prompt, got %d: %v", len(strictViolations), strictViolations)
		}
	})

	t.Run("unrequested Hack method on Store is still flagged as drift", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		withHack := `package board

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type QueryOptions struct {
	Limit int
}

type Store interface {
	Post(ctx context.Context, e Entry) (Entry, error)
	Read(ctx context.Context, since int64) ([]Entry, error)
	Query(ctx context.Context, opts QueryOptions) ([]Entry, error)
	Compact(ctx context.Context, maxEntries int) (int, error)
	Hack() error
}
`
		if err := os.WriteFile(filepath.Join(dir, "board.go"), []byte(withHack), 0o644); err != nil {
			t.Fatal(err)
		}

		violations := CheckExportedAPIWithPrompt(orig, dir, prompt)
		if len(violations) != 1 || !strings.Contains(violations[0], `exported interface Store added unexpected method "Hack() error"`) {
			t.Fatalf("expected exactly 1 violation for Hack(), got: %v", violations)
		}
	})

	t.Run("identifier boundary and case sensitivity prevent accidental substring matches", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		withSubstr := `package board

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type Store interface {
	Post(ctx context.Context, e Entry) (Entry, error)
	Read(ctx context.Context, since int64) ([]Entry, error)
	Query() error
	Close() error
}
`
		if err := os.WriteFile(filepath.Join(dir, "board.go"), []byte(withSubstr), 0o644); err != nil {
			t.Fatal(err)
		}

		// "QueryOptions" must not match "Query", and lowercase "close" must not match "Close".
		narrowPrompt := "Define QueryOptions and close resources cleanly."
		violations := CheckExportedAPIWithPrompt(orig, dir, narrowPrompt)
		if len(violations) != 2 {
			t.Fatalf("expected 2 violations (Query and Close not exact idents), got %d: %v", len(violations), violations)
		}
	})

	t.Run("removing or changing existing Post signature on Store is still flagged as drift", func(t *testing.T) {
		dir := initTestRepo(t, starterFiles)
		orig := SnapshotExportedAPI(dir)

		mutatedPost := `package board

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type QueryOptions struct{}

type Store interface {
	Post(ctx context.Context, e Entry, extra bool) (Entry, error)
	Read(ctx context.Context, since int64) ([]Entry, error)
	Query(ctx context.Context, opts QueryOptions) ([]Entry, error)
	Compact(ctx context.Context, maxEntries int) (int, error)
}
`
		if err := os.WriteFile(filepath.Join(dir, "board.go"), []byte(mutatedPost), 0o644); err != nil {
			t.Fatal(err)
		}

		violations := CheckExportedAPIWithPrompt(orig, dir, prompt)
		joined := FormatAPIViolations(violations)
		if len(violations) == 0 || !strings.Contains(joined, "exported interface Store method Post changed") {
			t.Fatalf("expected Post mutation drift, got: %v", violations)
		}

		removedPost := `package board

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type QueryOptions struct{}

type Store interface {
	Read(ctx context.Context, since int64) ([]Entry, error)
	Query(ctx context.Context, opts QueryOptions) ([]Entry, error)
}
`
		if err := os.WriteFile(filepath.Join(dir, "board.go"), []byte(removedPost), 0o644); err != nil {
			t.Fatal(err)
		}
		violations = CheckExportedAPIWithPrompt(orig, dir, prompt)
		joined = FormatAPIViolations(violations)
		if len(violations) == 0 || !strings.Contains(joined, `exported interface Store lost method "Post(`) {
			t.Fatalf("expected Post removal drift, got: %v", violations)
		}
	})

	t.Run("Gate Submit and Verify respect Config.Prompt for additive interface methods", func(t *testing.T) {
		repo := initTestRepo(t, starterFiles)
		g, err := New(context.Background(), Config{
			RepoDir:   repo,
			Prompt:    prompt,
			Mode:      ModeCollaborative,
			VerifyCmd: []string{"go", "build", "./..."},
			Env:       []string{"GOTOOLCHAIN=local"},
		})
		if err != nil {
			t.Fatal(err)
		}

		good := `package board

import "context"

type Entry struct {
	Seq  int64
	Body string
}

type QueryOptions struct {
	Limit int
}

type Store interface {
	Post(ctx context.Context, e Entry) (Entry, error)
	Read(ctx context.Context, since int64) ([]Entry, error)
	Query(ctx context.Context, opts QueryOptions) ([]Entry, error)
	Compact(ctx context.Context, maxEntries int) (int, error)
}
`
		res := g.Submit(context.Background(), Submission{
			Worker: "b1",
			Patch:  makePatch(t, repo, "board.go", good),
		})
		if !res.Accepted {
			t.Fatalf("expected prompt-requested interface extension accepted, got %+v", res)
		}
		if vres := g.Verify(context.Background()); !vres.Accepted {
			t.Fatalf("expected Verify to accept prompt-requested interface extension, got %+v", vres)
		}

		bad := strings.Replace(good, "Compact(ctx context.Context, maxEntries int) (int, error)", "Compact(ctx context.Context, maxEntries int) (int, error)\n\tHack() error", 1)
		badRes := g.Submit(context.Background(), Submission{
			Worker:     "b2",
			Patch:      makePatch(t, repo, "board.go", bad),
			SkipVerify: true,
		})
		if badRes.Accepted || badRes.Stage != "api_check" || !strings.Contains(badRes.Error, "Hack() error") {
			t.Fatalf("expected unrequested Hack() rejected at api_check, got %+v", badRes)
		}
	})
}
