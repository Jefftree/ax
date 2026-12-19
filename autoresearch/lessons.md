# AX-Swarm Autoresearch Lessons

Durable findings recorded across iterations.

## 2026-12-19: Stock `bench-v1-frozen` Baseline (`23f3ce6`)

### `bench/run_tier1.sh` live-cluster bugs (frozen; worked around in `autoresearch/scripts/run_tier1_live.sh`)
- `spec.workspace` was emitted as a scalar string instead of `spec.workspace.name: <ws>`, causing YAML/proto syntax error on task creation (`unexpected token "t1-...-ws"`).
- Did not wait for `Workspace` `Ready` or `Task` `Suspended` state transitions before starting dependent operations.
- Did not delete the 10 cold fan-out tasks before starting the 10 warm fan-out tasks, exhausting the 16-worker cluster pool.
- Invoked `ax logs` for stream-drop recovery, which does not exist on stock AX; replaced with `ax ssh` cancel + reconnect.
- Did not wait for the patch verification marker (`/workspace/repo/done`) during the 5-worker parallel patch + verify step.
- Snapshot-tag fork latency is not available on stock AX (`N/A`).

### Stock permission-mode behavior (Tier 2)
- `PERMISSION_MODE_BYPASS` is rejected by stock `ax-server` / `uniharness` without `-allow-bypass`.
- `PERMISSION_MODE_ACCEPT_EDITS` drops the session to `IDLE` after the first `run_command` tool call instead of prompting or continuing autonomously.
- `PERMISSION_MODE_ASK` works only when the client actively answers every prompt with `AnswerPermission` (`ALLOW`), requiring 104 approval round-trips across the baseline run.

### Baseline notes
- Tier 0: `fanout50_ms=1002.5`, `wall=2.81s` (pass).
- Tier 1 (`t1-1797650004-29623`): `fanout10_cold_ms=3504`, `workspace_setup_ms=1053`, `fanout10_warm_ms=3448`, `suspend_resume_rtt_ms=771`, `stream_drop_recovery_ms=3432`, `parallel_patch5_verify_ms=6476`, `snapshot_tag_fork_ms=N/A`.
- Tier 2 (`single-agent`, 5m timeout/task, task 01 solo + tasks 02-06 parallel): 5/6 passed (`0.8333`), sum wall clock `1231.19s`, total tokens `2,944,599`, composite score `0.006896`. `02-collab-scheduler` failed (`SCORE=0.0`, `259.69s`, `815,322` tokens).
- `autoresearch/scripts/deploy.sh` and `autoresearch/scripts/run_tier1_live.sh` capture the exact baseline deploy and live Tier 1 driver scripts for reproducibility without altering the frozen `bench/` tag.

## 2026-12-19: `exp/ax-swarm-v0` Live Evaluation (`7a950ab`)

### Live-verified fixes landed on `exp/ax-swarm-v0` (on top of `07a9283`)
- `a05d8a6`: Allowed runner task identity rebind on fork snapshots (`fork-` source tag, superseded by H3's `HeaderAllowReassign` + `updateAssignmentLocked`) and passed `GIT_CONFIG_COUNT=1 safe.directory=*` plus `chown -R` to workspace owner UID/GID in `gitInitScript` / `gitSyncPatchScript` when running as root.
- `df40bf0`: Dropped negative pathspecs (`:!.ax`, `:!.uniharness`) from `git add -A` in `gitDiffScript` and `gitSyncPatchScript` because git exits non-zero when a negative pathspec matches an already-excluded path.
- `7a950ab`: Skipped `.git` worktree pointer files (regular files named `.git`) in `hashAndCollectFiles` when hashing/uploading workspaces.

### 5 concrete bugs discovered in live `v0` runs
1. **Nested `go.mod` / duplicate package creation**: Workers created a nested `go.mod` or duplicate subdirectory package instead of editing starter `.go` files in `/workspace` in place, causing frozen verification to fail (`SCORE=0.0` on `01-collab-kvstore` and `03-collab-ratelimiter` in `v0-single`). Fix in H5: explicit prompt instruction + starter file listing + gate rejection of nested `go.mod` or zero-`.go`-file patches.
2. **`SelectStrategy` misclassified collab tasks as speculative**: Matching generic keywords like "race", "concurrent", or "thread-safe" in greenfield `PROMPT.md` files caused `SelectStrategy` to route collaborative tasks to `speculative` mode, burning 3x tokens and missing the decomposition benefit (`v0-auto` 1/6, 3.6M tokens). Fix in H5: inspect starter `.go` files (excluding `verify/`) and only choose `speculative` when the prompt asks to fix existing bugs/races/deadlocks/leaks or optimize existing code AND non-stub `.go` files exist.
3. **`ForkSession` serialized concurrent children**: Concurrent `ForkSession` calls serialized on the base session lock, producing staircase latencies (`478 / 1254 / 2243 ms` for 3 children in `fork-probe-v0.json`, avg `1325 ms`). Fix in H5: singleflight/cache the base session's `source_tag` while unmodified, releasing the lock before concurrent `CreateSession` calls, and invalidating on `SendEvents`, `ExecSession`, or `DeleteSession`.
4. **`SIGKILL`ed clients leak orphaned sandbox tasks**: When the benchmark runner killed `ax-swarm` at the 300s timeout (`04-collab-query`, `06-spec-optimize` in `v0-auto`), no cleanup RPC ran, leaving backing sandbox tasks running until manually deleted. Fix in H5: add optional `ttl_seconds` on `CreateSessionRequest` (default 600s in `AXBackend`), refresh `expires_at` on `SendEvents`/`ExecSession`/`StreamEvents`, and run a 30s background reaper in `UniharnessServer`.
5. **Token reporting & cached-token visibility**: Expose `PromptTokens`, `OutputTokens`, `CachedTokens`, and `ThoughtTokens` alongside total `tokens` in `WorkerResult` and `ax-swarm run` JSON output so non-cached cost is visible without breaking `bench/tier2/cmd/runner`.

## 2026-12-19: `exp/ax-swarm-h5` Wave A Evaluation (`c08f5a0`)

### Headline wins
- **4.39x parallel `ForkSession` speedup**: Singleflight `source_tag` caching eliminated the v0 staircase (`478 / 1254 / 2243 ms`, wall `2243 ms`) down to `511 / 509 / 509 ms` (wall `511 ms`, avg `509.7 ms`, `ready_wall_ms=972 ms` in `fork-probe-h5.json`).
- **5.32x composite score win with `fastagent`**: `h5-fast-flash-single` (`gemini-3-flash-preview`) scored `0.036707` vs stock baseline `0.006896` (5/6 passed, `837.86s` wall, `812,859` total tokens, `298,274` non-cached prompt + output).
- **2.01x win on `agy` single-agent**: `h5-agy-single` scored `0.013875` (5/6 passed, `1237.85s` wall, `1,455,550` total tokens, `370,268` non-cached prompt + output).

### Model stalls, 429s, and token normalization
- **`gemini-3.8-flash` stalled**: Hung on turn 3 (59 output tokens, 0 files written) across 5m/60s/40s timeouts, `--thinking-budget 0`, `--temp 1.0`, and `--max-output-tokens 4096`. `gemini-3-flash-preview` ran cleanly.
- **`gemini-3.1-pro-preview` hit quota 429s**: 4/6 tasks (`01`, `03`, `05`, `06`) failed with `429 RESOURCE_EXHAUSTED` under parallel load (1/6 passed).
- **Token normalization caveat**: `agy` reports `prompt_tokens` excluding `cached_tokens` (`total = prompt + cached + output`), while Gemini REST `fastagent` reports `promptTokenCount` inclusive of `cached_tokens` (`total = prompt + output + thought`). Always compare `non_cached_prompt_plus_output` (and `+ thought`) across harnesses.

### Root causes of H5 Wave A failures
1. **`collab` `BasePatch` double-apply bug (`h5-agy-auto` `01`, `03`, `04`)**:
   - In `orchestrator.runCollab`, when the coordinator commits `shared_types.go` (or when Wave 0 merges a patch), `g.BaseSHA()` advances past `g.OrigBaseSHA()`. Each subsequent worker receives both a local worktree `wt` checked out at the new `baseSHA` AND `task.BasePatch = git diff OrigBaseSHA..baseSHA`.
   - `axbackend.ensureWorkspace` hashes `task.WorkDir` (`wt`) and creates a brand-new remote workspace with `baseSHA` already baked into its root commit (confirmed in `ax-server` logs: `swarm-ws-9340293f71d15025` at `04:27:57Z` for `01`, `swarm-ws-9aaf5b79253cccfc` at `04:30:23Z` for `03`).
   - `axbackend.RunWorker` then unconditionally calls `syncBasePatch(ws.id, task.BasePatch)` because `task.BasePatch != ""`, running `git apply` of the already-present diff and failing immediately (`already exists in working directory` / `patch does not apply`). All worker sessions were deleted ~0.27s after resume with 0 worker tokens spent (`01` spent only `13,716` coordinator tokens in 39.5s; `03` spent only `11,765` in 25.8s).
   - For `04-collab-query`, Wave 0 started at `OrigBaseSHA` (`basePatch == ""`) and merged `lexer.go` + `types.go`; Wave 1 then hit the exact same double-apply failure, leaving `parser.go`, `eval.go`, and `agg.go` unimplemented.
   - `orchestrator.runCollab` also never populated `res.Error` when `res.Merged == 0`, producing the blank `"swarm did not succeed: "` message.
2. **`05-spec-racefix` timeout in `fastagent` (`h5-fast-3flash-single-05`)**:
   - `ExecSession` hit the outer 300s `DeadlineExceeded` (`04:25:01Z` -> `04:30:01Z`) and `bench/tier2` killed `ax-swarm` before JSON output, reporting 0 tokens and no per-turn stderr log.
   - Two latent bugs in `fastagent` can silently hang a 300s run: (a) `execShell` runs `exec.CommandContext(runCtx, "sh", "-c", command)` without `Setpgid`/process-group kill, `WaitDelay`, or a default `go test -timeout`, so a deadlocked test binary (such as `Cache.Swap`'s AB/BA deadlock in `05-spec-racefix`) keeps stdout/stderr pipes open for Go's default 10m timeout even after `sh` is killed at 30s; (b) `DefaultRequestTimeout = 90s` with `defaultMaxHTTPRetries = 4` lets a single stalled turn block up to 450s.
   - `axbackend.runFastWorker` also did not forward remaining `ctx` deadline as `--timeout` to `ax-swarm-agent` (default `10m`), so `ax-swarm-agent` was never given a chance to flush accumulated tokens on timeout.

## 2026-12-19: `exp/ax-swarm-h6` Wave A Evaluation (`2ca2b8f`)

### Headline wins
- **23.27x composite score win (6/6 passed) with `h6-fast-flash-single`**: `gemini-3-flash-preview` (`--mode single --thinking-budget 1024`) passed all 6 Tier 2 tasks in `430.88s` total wall clock and `433,860` total tokens (`400,750` prompt, `33,110` output, `183,130` cached, `250,730` non-cached prompt + output, `0` thought), scoring `0.160479` vs stock baseline `0.006896` (4.37x over H5's `0.036707`).
- **Slim `ax-fast-worker` image (`293.9 MiB` vs `739.7 MiB`)**: Native `fast` agent registration in `ax-server` enabled a lean `golang:1.27-bookworm` worker image without `uniharness`/`agy`. First-pull `fanout10_cold_ms` was `9221 ms`, dropping to `3293 ms` once warm on the node (`workspace_setup_ms=977 ms`, `fanout10_warm_ms=3555 ms`, `suspend_resume_rtt_ms=747 ms`). Parallel `ForkSession` averaged `462 ms` (`477 / 461 / 448 ms`, `ready_wall_ms=854 ms`).
- **`collab` mode working (5/6 passed, 6/6 workspace reuse)**: Fixing `BasePatch` double-apply and adding wave-level deferred verification + integrator lifted `h6-fast-flash-auto` from 1/6 (H5 `agy-auto`) to 5/6 (`816.85s` wall, `1,146,836` total tokens, `630,532` non-cached prompt + output, score `0.026687`, 3.87x vs baseline), reusing the cached workspace across all 6 tasks.

### Root causes & gaps discovered in H6 Wave A
1. **`gemini-4-neon` died on Turn 1 at ~91s (0/6 passed)**: Every task in `h6-fast-neon-single` failed with `backend failed: exit status 1 ()` at `91.06-91.40s` — `2 * DefaultRequestTimeout` (`45s` + 1 timeout retry) while waiting for `generateContent`. H7 raises the default per-request timeout to `120s` and forwards `--req-timeout` from `cmd/ax-swarm` -> `axbackend` -> `ax-swarm-agent`.
2. **`ax-swarm-agent` per-turn stderr was discarded**: `axbackend.runFastWorker` never forwarded `resp.GetStderr()` on success (and `bench/tier2` deletes task temp dirs after verify), so `wrapper.log` captured only the final JSON line and file timestamps.
3. **`h6-fast-flash-auto` `03-collab-ratelimiter` failed (`SCORE=0.0`, `223.72s`, `109,333` tokens, `merged=2`)**: `ax-swarm` exited `0` after merging only 2 of 3 workers and passing `go test ./...` (no hidden tests). All 4 starter `.go` files plus `shared_types.go` were written at `05:02` and `ratelimiter_test.go` at `05:03`, followed by ~2 minutes before exit at `05:05:07Z`. Because stderr and the temp workdir were not retained, the exact failing Go assertion cannot be recovered; structurally, `collab` prompts did not forbid editing outside `Assigned file scope` and instructed partial-wave workers to run `go test ./...`, causing sibling edits, conflicts, and dropped 3rd workers (`merged=2` across `01`, `03`, and `04`).
4. **`h6-fast-flash-auto` `04-collab-query` spent `478,816` tokens (`8.2x` single's `58,220`)**: `prompt=445,172`, `output=33,644` (`4.3x` single), `cached=273,651` (`61.5%` cache ratio), `172.75s`, `merged=2`. The high cache ratio and output volume reflect multi-turn accumulation plus redundant work across coordinator (uncapped turns with full write/shell tools), parallel workers (fighting partial-wave `go test ./...`), retries (fresh session with full inlined repo), and `runWaveIntegrator` (re-inlining the entire ~22 KB merged repo on every turn).
5. **`thought_tokens = 0` on `gemini-3-flash-preview` with `--thinking-budget 1024`**: `fastagent/client.go` parses `thoughtsTokenCount` correctly (H5 recorded `49,197` thought tokens on the same model when `--thinking-budget` was omitted). In H6, passing `--thinking-budget 1024` produced `0` thought tokens across all 12 runs (`prompt + output == total`). Gemini 3 deprecates `thinkingBudget` in favor of `thinkingLevel` (`MINIMAL`/`LOW`/`MEDIUM`/`HIGH`), and rejects requests setting both (`400 INVALID_ARGUMENT`). H7 adds `--thinking-level` (omitting `thinkingBudget` when set).
