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

// Package board provides a shared coordination board, targeted mailbox, and
// advisory file-scope leases for swarm workers.
package board

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

// Kind identifies the category of a board entry.
type Kind string

const (
	// KindFinding records durable facts, hypotheses, or failing-test notes.
	KindFinding Kind = "finding"
	// KindMessage records a targeted @worker or @all wakeup message.
	KindMessage Kind = "message"
	// KindArtifact records a git patch/diff, snapshot tag, or verifier result.
	KindArtifact Kind = "artifact"
)

// ValidKind reports whether k is a supported board entry kind.
func ValidKind(k Kind) bool {
	switch k {
	case KindFinding, KindMessage, KindArtifact:
		return true
	default:
		return false
	}
}

// Entry is a single ordered item on the swarm board.
type Entry struct {
	Seq       int64             `json:"seq"`
	Kind      Kind              `json:"kind"`
	From      string            `json:"from"`
	To        string            `json:"to,omitempty"`
	Body      string            `json:"body"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	CreatedAt time.Time         `json:"created_at"`
}

// Filter narrows the entries returned by Read.
type Filter struct {
	Kind        Kind
	To          string
	From        string
	ExcludeFrom string
	Limit       int
}

// Claim represents an advisory lease on a repository path or directory prefix.
type Claim struct {
	Path      string    `json:"path"`
	Owner     string    `json:"owner"`
	ExpiresAt time.Time `json:"expires_at"`
}

// ConflictError is returned when a Claim overlaps an active lease held by
// another worker.
type ConflictError struct {
	Requested string
	Held      string
	Owner     string
	ExpiresAt time.Time
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("path %q conflicts with active claim %q owned by %q (expires %s)",
		e.Requested, e.Held, e.Owner, e.ExpiresAt.UTC().Format(time.RFC3339))
}

// ErrClaimNotHeld is returned by Renew when the worker does not hold an active
// lease on the requested path.
var ErrClaimNotHeld = errors.New("claim not held or expired")

// Store persists board entries, delivers event-driven subscriptions, and tracks
// advisory file-scope leases.
type Store interface {
	Post(ctx context.Context, entry Entry) (Entry, error)
	Read(ctx context.Context, sinceSeq int64, filter Filter) ([]Entry, error)
	Subscribe(ctx context.Context, target string) (<-chan Entry, error)
	Claim(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]Claim, error)
	Release(ctx context.Context, worker string, paths []string) error
	Renew(ctx context.Context, worker string, paths []string, ttl time.Duration) ([]Claim, error)
	ListClaims(ctx context.Context) ([]Claim, error)
	Close() error
}

// NormalizeTarget strips a leading '@' and trims whitespace for recipient checks.
func NormalizeTarget(target string) string {
	return strings.TrimPrefix(strings.TrimSpace(target), "@")
}

// MatchesTarget reports whether an entry should be delivered to a subscriber
// listening for target. An empty target subscribes to all entries.
func MatchesTarget(entry Entry, target string) bool {
	want := NormalizeTarget(target)
	if want == "" {
		return true
	}
	to := NormalizeTarget(entry.To)
	if to == "" || to == "all" {
		return true
	}
	return to == want
}

// NormalizePath canonicalizes a repository-relative path for lease comparison.
func NormalizePath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimSuffix(p, "/**")
	p = strings.TrimSuffix(p, "/*")
	if p == "" || p == "." || p == "*" || p == "**" || p == "/" {
		return "."
	}
	cleaned := path.Clean("/" + p)
	return strings.TrimPrefix(cleaned, "/")
}

// PathsOverlap reports whether two canonicalized repo paths overlap (identical
// or one is an ancestor directory of the other).
func PathsOverlap(a, b string) bool {
	a = NormalizePath(a)
	b = NormalizePath(b)
	if a == "." || b == "." || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func cloneMetadata(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneEntry(e Entry) Entry {
	e.Metadata = cloneMetadata(e.Metadata)
	return e
}
