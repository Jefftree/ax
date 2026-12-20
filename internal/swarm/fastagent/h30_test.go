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
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestH30ImmutableOracleEnforcement(t *testing.T) {
	t.Run("default worker refuses write_files and patch_file on swarm_contract*_test.go even with empty liveOracleFiles", func(t *testing.T) {
		dir := t.TempDir()
		chaosOrig := "package demo\nimport \"testing\"\nfunc TestChaos_NullSemantics(t *testing.T) { t.Fatal(\"strict\") }\n"
		specOrig := "package demo\nimport \"testing\"\nfunc TestSpec_Basic(t *testing.T) { t.Fatal(\"strict\") }\n"
		starterTest := "package demo\nimport \"testing\"\nfunc TestStarter(t *testing.T) {}\n"
		if err := os.WriteFile(filepath.Join(dir, "swarm_contract_chaos_test.go"), []byte(chaosOrig), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "swarm_contract_spec_test.go"), []byte(specOrig), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "starter_test.go"), []byte(starterTest), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "mvcc.go"), []byte("package demo\nfunc Run() int { return 0 }\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		var (
			writeResp map[string]any
			patchResp map[string]any
		)
		srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
			switch reqNum {
			case 1:
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "write_files",
							Args: mustRaw(t, map[string]any{
								"files": []map[string]string{
									{"path": "swarm_contract_chaos_test.go", "content": "package demo\n"},
									{"path": "swarm_contract_spec_test.go", "content": "package demo\n"},
									{"path": "swarm_contract_test.go", "content": "package demo\n"},
									{"path": "swarm_contract_equiv_test.go", "content": "package demo\n"},
									{"path": "sub/swarm_contract_extra_test.go", "content": "package sub\n"},
									{"path": "mvcc.go", "content": "package demo\nfunc Run() int { return 1 }\n"},
									{"path": "starter_test.go", "content": "package demo\nimport \"testing\"\nfunc TestStarter(t *testing.T) { _ = Run() }\n"},
								},
							}),
						},
					}}}}},
				}
			case 2:
				last := body.Contents[len(body.Contents)-1]
				if fr := last.Parts[0].FunctionResponse; fr != nil {
					writeResp, _ = fr.Response.(map[string]any)
				}
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
						FunctionCall: &FunctionCall{
							Name: "patch_file",
							Args: mustRaw(t, map[string]string{
								"path":    "swarm_contract_chaos_test.go",
								"old_str": "t.Fatal(\"strict\")",
								"new_str": "t.Log(\"weakened\")",
							}),
						},
					}}}}},
				}
			default:
				last := body.Contents[len(body.Contents)-1]
				if fr := last.Parts[0].FunctionResponse; fr != nil {
					patchResp, _ = fr.Response.(map[string]any)
				}
				return http.StatusOK, GenerateResponse{
					Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
						FunctionCall: &FunctionCall{Name: "done", Args: mustRaw(t, map[string]string{"summary": "done"})},
					}}}}},
				}
			}
		})

		client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		agent, err := New(Config{
			Client:            client,
			WorkDir:           dir,
			DisableLiveOracle: true, // Phase-2 synth-r2 / integrator-audit / synth-escalate mode
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := agent.Run(context.Background(), "fix mvcc.go"); err != nil {
			t.Fatalf("Run: %v", err)
		}

		filesMap, _ := writeResp["files"].(map[string]any)
		for _, blocked := range []string{
			"swarm_contract_chaos_test.go",
			"swarm_contract_spec_test.go",
			"swarm_contract_test.go",
			"swarm_contract_equiv_test.go",
			"sub/swarm_contract_extra_test.go",
		} {
			entry, _ := filesMap[blocked].(map[string]any)
			errStr, _ := entry["error"].(string)
			want := "refused to modify read-only oracle test file " + blocked + "; fix the implementation instead"
			if errStr != want {
				t.Fatalf("write_files(%q) error = %q, want %q", blocked, errStr, want)
			}
		}
		for _, allowed := range []string{"mvcc.go", "starter_test.go"} {
			entry, _ := filesMap[allowed].(map[string]any)
			if okVal, _ := entry["ok"].(bool); !okVal {
				t.Fatalf("expected write_files(%q) to succeed, got %+v", allowed, entry)
			}
		}

		patchErr, _ := patchResp["error"].(string)
		wantPatchErr := "refused to modify read-only oracle test file swarm_contract_chaos_test.go; fix the implementation instead"
		if patchErr != wantPatchErr {
			t.Fatalf("patch_file error = %q, want %q", patchErr, wantPatchErr)
		}

		gotChaos, err := os.ReadFile(filepath.Join(dir, "swarm_contract_chaos_test.go"))
		if err != nil || string(gotChaos) != chaosOrig {
			t.Fatalf("swarm_contract_chaos_test.go was modified: err=%v got=%q", err, string(gotChaos))
		}
		gotSpec, err := os.ReadFile(filepath.Join(dir, "swarm_contract_spec_test.go"))
		if err != nil || string(gotSpec) != specOrig {
			t.Fatalf("swarm_contract_spec_test.go was modified: err=%v got=%q", err, string(gotSpec))
		}
		for _, neverCreated := range []string{"swarm_contract_test.go", "swarm_contract_equiv_test.go", "sub/swarm_contract_extra_test.go"} {
			if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(neverCreated))); !os.IsNotExist(err) {
				t.Fatalf("expected %s not to be created, stat err=%v", neverCreated, err)
			}
		}
	})

	t.Run("AllowOracleWrite and TestWriterSystemPrompt allow test-writers to write and patch swarm_contract*_test.go", func(t *testing.T) {
		for _, tc := range []struct {
			name             string
			allowOracleWrite bool
			systemPrompt     string
			filename         string
		}{
			{
				name:             "AllowOracleWrite=true for w-equiv",
				allowOracleWrite: true,
				filename:         "swarm_contract_test.go",
			},
			{
				name:             "AllowOracleWrite=true for w-test-chaos",
				allowOracleWrite: true,
				systemPrompt:     TestWriterSystemPrompt,
				filename:         "swarm_contract_chaos_test.go",
			},
			{
				name:         "TestWriterSystemPrompt alone for w-test-spec",
				systemPrompt: TestWriterSystemPrompt,
				filename:     "swarm_contract_spec_test.go",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				var (
					writeOK bool
					patchOK bool
				)
				srv := newScriptedServer(t, func(reqNum int, _ *http.Request, body GenerateRequest) (int, any) {
					switch reqNum {
					case 1:
						return http.StatusOK, GenerateResponse{
							Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
								FunctionCall: &FunctionCall{
									Name: "write_files",
									Args: mustRaw(t, map[string]any{
										"files": []map[string]string{
											{"path": tc.filename, "content": "package demo\n// initial\n"},
										},
									}),
								},
							}}}}},
						}
					case 2:
						last := body.Contents[len(body.Contents)-1]
						if fr := last.Parts[0].FunctionResponse; fr != nil {
							resp, _ := fr.Response.(map[string]any)
							filesMap, _ := resp["files"].(map[string]any)
							entry, _ := filesMap[tc.filename].(map[string]any)
							writeOK, _ = entry["ok"].(bool)
						}
						return http.StatusOK, GenerateResponse{
							Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
								FunctionCall: &FunctionCall{
									Name: "patch_file",
									Args: mustRaw(t, map[string]string{
										"path":    tc.filename,
										"old_str": "// initial",
										"new_str": "// patched",
									}),
								},
							}}}}},
						}
					default:
						last := body.Contents[len(body.Contents)-1]
						if fr := last.Parts[0].FunctionResponse; fr != nil {
							resp, _ := fr.Response.(map[string]any)
							patchOK, _ = resp["ok"].(bool)
						}
						return http.StatusOK, GenerateResponse{
							Candidates: []Candidate{{Content: Content{Role: "model", Parts: []Part{{
								FunctionCall: &FunctionCall{Name: "done", Args: mustRaw(t, map[string]string{"summary": "wrote oracle"})},
							}}}}},
						}
					}
				})

				client, err := NewClient(ClientConfig{BaseURL: srv.URL, RetryBaseDelay: time.Millisecond})
				if err != nil {
					t.Fatal(err)
				}
				agent, err := New(Config{
					Client:           client,
					WorkDir:          dir,
					SystemPrompt:     tc.systemPrompt,
					AllowOracleWrite: tc.allowOracleWrite,
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := agent.Run(context.Background(), "author oracle"); err != nil {
					t.Fatalf("Run: %v", err)
				}
				if !writeOK || !patchOK {
					t.Fatalf("expected test-writer writeOK=%v patchOK=%v both true", writeOK, patchOK)
				}
				got, err := os.ReadFile(filepath.Join(dir, tc.filename))
				if err != nil || !strings.Contains(string(got), "// patched") {
					t.Fatalf("expected patched oracle file, err=%v content=%q", err, string(got))
				}
			})
		}
	})

	t.Run("checkpoint capture and restore never overwrite or delete swarm_contract*_test.go", func(t *testing.T) {
		dir := t.TempDir()
		chaosOrig := "package demo\n// canonical chaos\n"
		if err := os.WriteFile(filepath.Join(dir, "impl.go"), []byte("package demo\nfunc X() int { return 1 }\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "swarm_contract_chaos_test.go"), []byte(chaosOrig), 0o644); err != nil {
			t.Fatal(err)
		}
		tb, err := newToolbox(dir, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		snap, ok := captureGoCheckpoint(tb)
		if !ok {
			t.Fatal("expected captureGoCheckpoint ok")
		}
		if _, exists := snap["swarm_contract_chaos_test.go"]; exists {
			t.Fatal("captureGoCheckpoint must exclude swarm_contract_chaos_test.go")
		}
		// Even if an external actor later writes swarm_contract_spec_test.go, restoreGoCheckpoint must not remove it.
		specOrig := "package demo\n// canonical spec\n"
		if err := os.WriteFile(filepath.Join(dir, "swarm_contract_spec_test.go"), []byte(specOrig), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "impl.go"), []byte("package demo\nbroken syntax"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := restoreGoCheckpoint(tb, snap); err != nil {
			t.Fatalf("restoreGoCheckpoint: %v", err)
		}
		if got, err := os.ReadFile(filepath.Join(dir, "swarm_contract_spec_test.go")); err != nil || string(got) != specOrig {
			t.Fatalf("restoreGoCheckpoint must preserve swarm_contract_spec_test.go: err=%v got=%q", err, string(got))
		}
		if got, err := os.ReadFile(filepath.Join(dir, "swarm_contract_chaos_test.go")); err != nil || string(got) != chaosOrig {
			t.Fatalf("restoreGoCheckpoint must preserve swarm_contract_chaos_test.go: err=%v got=%q", err, string(got))
		}
	})
}
