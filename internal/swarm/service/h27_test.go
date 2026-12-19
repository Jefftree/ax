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

package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/swarm/gate"
	"github.com/google/ax/internal/swarm/orchestrator"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

func TestSwarmServiceBestScoreHungZeroVsPassing(t *testing.T) {
	testFreeFiles := []*v1alpha1.File{
		{Path: "go.mod", Content: "module example.com/calc\n\ngo 1.22\n"},
		{Path: "calc.go", Content: "package calc\n\nfunc Add(a, b int) int { return 0 }\n"},
	}

	runTournamentCase := func(t *testing.T, id string, testOutput string, testErr error) *v1alpha1.Swarm {
		t.Helper()
		svc := New(Options{
			Store:       NewMemorySwarmStore(),
			TempBaseDir: t.TempDir(),
			BackendFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (orchestrator.WorkerBackend, func(context.Context) error, error) {
				return funcWorkerBackend{fn: func(_ context.Context, task orchestrator.WorkerTask) (orchestrator.WorkerResult, error) {
					switch task.Role {
					case "test-writer":
						src := "package calc\nimport \"testing\"\nfunc TestSpec_Add(t *testing.T) { if Add(2, 3) != 5 { t.Fatal(\"bad\") } }\n"
						if err := os.WriteFile(filepath.Join(task.WorkDir, "swarm_contract_test.go"), []byte(src), 0o644); err != nil {
							return orchestrator.WorkerResult{}, err
						}
						return orchestrator.WorkerResult{Summary: "wrote contract test", Tokens: 100}, nil
					default:
						src := "package calc\n\nfunc Add(a, b int) int { return a + b }\n"
						if err := os.WriteFile(filepath.Join(task.WorkDir, "calc.go"), []byte(src), 0o644); err != nil {
							return orchestrator.WorkerResult{}, err
						}
						return orchestrator.WorkerResult{Summary: "implemented Add", Tokens: 200}, nil
					}
				}}, nil, nil
			},
			VerifyRunnerFactory: func(_ context.Context, _ string, _ *v1alpha1.CreateSwarmRequest) (gate.VerifyRunner, func(context.Context) error, error) {
				return func(_ context.Context, _ string, _ []string, argv []string) (string, error) {
					if len(argv) >= 2 && argv[0] == "go" && argv[1] == "test" {
						// Distinguish tournament contract test runs (-race -v) from final test-free verify.
						if slices.Contains(argv, "-race") {
							return testOutput, testErr
						}
						return "?   \texample.com/calc\t[no test files]\n", nil
					}
					return "", nil
				}, nil, nil
			},
		})
		cl := startTestSwarmGRPCServer(t, svc)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		withTW := true
		withDual := false
		withAudit := false
		withStream := false
		created, err := cl.CreateSwarm(ctx, &v1alpha1.CreateSwarmRequest{
			Id:                   id,
			Prompt:               "Implement Add in calc.go.",
			Mode:                 "tournament",
			Workers:              2,
			Rounds:               1,
			WithTestWriter:       &withTW,
			WithDualTestOracle:   &withDual,
			WithLiveOracleStream: &withStream,
			WithSpecAuditor:      &withAudit,
			VerifyCmd:            "go test ./...",
			Files:                testFreeFiles,
		})
		if err != nil {
			t.Fatalf("CreateSwarm %s: %v", id, err)
		}
		st, err := cl.StreamSwarmEvents(ctx, &v1alpha1.StreamSwarmEventsRequest{Id: created.GetId()})
		if err != nil {
			t.Fatalf("StreamSwarmEvents %s: %v", id, err)
		}
		for {
			if _, err := st.Recv(); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("Recv %s: %v", id, err)
			}
		}
		got, err := cl.GetSwarm(ctx, &v1alpha1.GetSwarmRequest{Id: created.GetId()})
		if err != nil {
			t.Fatalf("GetSwarm %s: %v", id, err)
		}
		return got
	}

	t.Run("hung 0/0 keeps best_score 0.0 even when final test-free verify succeeds", func(t *testing.T) {
		got := runTournamentCase(t, "swarm-hung-zero", "panic: test timed out after 20s\n", context.DeadlineExceeded)
		if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
			t.Fatalf("state = %v (err=%q), want SUCCEEDED", got.GetState(), got.GetError())
		}
		if got.GetBestScore() != 0.0 {
			t.Fatalf("BestScore = %v on hung 0/0 (!testCmdOK), want 0.0 (must never be promoted to 1.0)", got.GetBestScore())
		}
	})

	t.Run("clean 10/10 passing contract tests scores 1.0", func(t *testing.T) {
		var sb strings.Builder
		for i := range 10 {
			fmt.Fprintf(&sb, "=== RUN   TestSpec_%d\n--- PASS: TestSpec_%d (0.00s)\n", i, i)
		}
		sb.WriteString("PASS\nok  \texample.com/calc\t0.01s\n")
		got := runTournamentCase(t, "swarm-clean-pass", sb.String(), nil)
		if got.GetState() != v1alpha1.SwarmState_SWARM_STATE_SUCCEEDED {
			t.Fatalf("state = %v (err=%q), want SUCCEEDED", got.GetState(), got.GetError())
		}
		if got.GetBestScore() != 1.0 {
			t.Fatalf("BestScore = %v on clean 10/10 pass, want 1.0", got.GetBestScore())
		}
	})
}
