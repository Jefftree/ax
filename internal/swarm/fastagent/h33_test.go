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

package fastagent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestH33EnsureGoTestTimeoutClampsBelowDefaultCmdTime(t *testing.T) {
	if maxGoTestTimeout >= defaultCmdTime {
		t.Fatalf("maxGoTestTimeout (%s) must be strictly below defaultCmdTime (%s)", maxGoTestTimeout, defaultCmdTime)
	}
	if defaultCmdTime-maxGoTestTimeout < 15*time.Second {
		t.Fatalf("expected >=15s headroom between maxGoTestTimeout (%s) and defaultCmdTime (%s)", maxGoTestTimeout, defaultCmdTime)
	}

	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "injects 15s when missing",
			in:   "go test -race -v ./...",
			want: "go test -timeout 15s -race -v ./...",
		},
		{
			name: "clamps -timeout 45s to 20s",
			in:   "go test -race -v -timeout 45s ./...",
			want: "go test -race -v -timeout 20s ./...",
		},
		{
			name: "clamps -timeout=45s to 20s",
			in:   "go test -race -timeout=45s ./...",
			want: "go test -race -timeout=20s ./...",
		},
		{
			name: "clamps -timeout 1m to 20s",
			in:   "go test -timeout 1m ./...",
			want: "go test -timeout 20s ./...",
		},
		{
			name: "clamps -timeout 0 (disabled) to 20s",
			in:   "go test -timeout 0 ./...",
			want: "go test -timeout 20s ./...",
		},
		{
			name: "clamps -test.timeout=45s to 20s",
			in:   "go test -test.timeout=45s ./...",
			want: "go test -test.timeout=20s ./...",
		},
		{
			name: "clamps --timeout 60s to 20s",
			in:   "go test --timeout 60s ./...",
			want: "go test --timeout 20s ./...",
		},
		{
			name: "preserves -timeout 20s",
			in:   "go test -race -timeout 20s ./...",
			want: "go test -race -timeout 20s ./...",
		},
		{
			name: "preserves -timeout 10s",
			in:   "go test -timeout 10s ./...",
			want: "go test -timeout 10s ./...",
		},
		{
			name: "clamps chained go test commands",
			in:   "go test -timeout 45s ./... && go test -race -timeout=1m30s ./...",
			want: "go test -timeout 20s ./... && go test -race -timeout=20s ./...",
		},
		{
			name: "ignores non-go-test commands with -timeout",
			in:   "curl -timeout 60s http://example.com",
			want: "curl -timeout 60s http://example.com",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ensureGoTestTimeout(tc.in); got != tc.want {
				t.Fatalf("ensureGoTestTimeout(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestH33RunCmdDistillsGoTestTimeoutBeforeSIGKILL(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/dl\n\ngo 1.22\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	testSrc := `package dl

import (
	"sync"
	"testing"
)

func TestHang(t *testing.T) {
	var mu sync.Mutex
	mu.Lock()
	mu.Lock()
}
`
	if err := os.WriteFile(filepath.Join(dir, "dl_test.go"), []byte(testSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	tb, err := newToolbox(dir, defaultCmdTime)
	if err != nil {
		t.Fatal(err)
	}
	rawArgs, _ := json.Marshal(map[string]string{"cmd": "GOTOOLCHAIN=local go test -v -timeout 1s ./..."})
	out := tb.runCmd(context.Background(), rawArgs)
	if out.timedOut {
		t.Fatalf("expected Go's own -timeout panic before SIGKILL, got timedOut=true output:\n%s", out.output)
	}
	if out.exitCode == 0 {
		t.Fatalf("expected non-zero exit code on deadlocked test, got 0")
	}
	if !strings.Contains(out.output, deadlockSummaryHeader) {
		t.Fatalf("expected DistillGoroutineDump summary in output, got:\n%s", out.output)
	}
}
