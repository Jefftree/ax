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

## 2026-12-19: `exp/ax-swarm-h7` Track-1 Evaluation (`b0192a8`)

### Headline wins
- **47.59x composite score win (6/6 passed) with `h7-flash-low-single`**: `gemini-3-flash-preview` (`--mode single --thinking-level LOW`) passed all 6 Tier 2 tasks in `200.96s` total wall clock and `454,895` total tokens (`422,622` prompt, `32,273` output, `205,422` cached, `249,473` non-cached prompt + output, `0` thought), scoring `0.328172` vs stock baseline `0.006896` (2.04x over H6's `0.160479`).
- **Pre-warmed `GOCACHE` (`/opt/go-cache`, `369M`) halved wall clock**: Baking a writable pre-warmed Go stdlib + `-race` cache into `ax-fast-worker` dropped `go test -race` probe time to `3797 ms` cold / `1850 ms` warm (with `1.02s` test execution) and cut single-agent 6-task wall clock 2.14x vs H6 (`200.96s` vs `430.88s`), while warm `ForkSession` averaged `444.3 ms` (`ready_wall_ms=983 ms`).
- **Collab scope guard lifted `h7-flash-low-auto-t0` to `0.083182` (12.06x vs baseline, 3.12x vs H6 auto)**: Tasks `01`, `02`, and `03` all merged `3/3` workers cleanly and passed (`71.14s`, `40.64s`, `60.22s`), fixing H6's `03-collab-ratelimiter` sibling-edit failure, and cutting 6-task wall clock from `816.85s` to `346.28s`.

### Caveats & failure modes discovered in H7 Track-1
1. **`StopOnFirstPass` token-accounting and early-accept caveat (`05-spec-racefix`, `06-spec-optimize`)**: In `h7-flash-low-auto-t0`, `05` and `06` passed rapidly (`20.14s` / `24,084` reported tokens and `16.73s` / `15,085` reported tokens), but canceling sibling speculative workers on the first passing worker kills their `ExecSession` before `ax-swarm-agent` flushes its JSON summary. Reported token counts therefore undercount actual API spend by omitting canceled siblings' tokens; in addition, stopping on the first starter-test pass (`best.Score >= 1.0`) can preempt better candidates on optimization tasks where hidden perf targets are stricter than starter tests.
2. **High single-agent variance at `LOW` (`6/6` vs `3/6`) and `MINIMAL` pass-rate drop (`4/6`)**: `h7-flash-low-auto-t6000` routed all 6 Tier 2 tasks to `single` (all starter `.go` sizes <= 6000 B) using the same `gemini-3-flash-preview` + `LOW` settings as `h7-flash-low-single`, yet passed only `3/6` (`03` failed verify `SCORE=0.0`; `04` and `06` hit `max turns reached (20)`). `h7-flash-minimal-single` achieved a slightly higher composite score (`0.333746` vs `0.328172`) only because lower wall/tokens masked a pass-rate drop to `4/6` (`01` and `03` failed verify). Tier 2 easy tasks are saturated and noisy at `LOW`; multi-worker evaluation requires harder tasks (`bench-hard-v1-frozen`) and `MEDIUM` thinking.
3. **`04-collab-query` `w3` hit the 20-turn cap twice (`h7-flash-low-auto-t0`)**: While `w1` and `w2` succeeded and merged (`merged=2`), `w3` burned 20 turns on attempt 1 (`234,254` tokens) and 20 turns on retry (`254,051` tokens) iterating `patch_file`/`run_cmd` without calling `done`, accounting for `488,305` of the task's `585,849` tokens and leaving `04-collab-query` incomplete (`SCORE=0.0`).
4. **`gemini-4-neon` returned `tools=none` (`h7-neon-single-smoke`)**: Raising `--req-timeout` to `120s` allowed Turn 1 on `01-collab-kvstore` to finish instead of timing out (`222.8s`, `prompt=2,214`, `output=6,885`, `thought=9,499`, total `18,598`), but the model emitted a text-only response with zero tool calls (`tools=none`), modifying 0 files (`SCORE=0.0`).

## 2026-12-19: `exp/ax-swarm-h8` Tier 2b (`bench-hard-v1-frozen`) Evaluation (`3578732`)

### Headline wins
- **Eliminated `MAX_TOKENS` truncation across all hard tasks**: Raising `DefaultMaxOutputTokens` to `65536` (with `MAX_TOKENS` recovery nudge) dropped `max_tokens_hits` from 11+ worker turns in H7 to `0` across all `h8-hard-single` and `h8-hard-auto-3w` runs.
- **`h8-hard-single` doubled passes and jumped +75% mean score**: `2/6` passed (`mean_score=0.3500` vs H7's `0.2000`, `1039.35s` sum wall, `2,397,579` total / `638,404` non-cached tokens) — `h05-opt-columnar` passed (`PERF_MS=32.01ms`, `SCORE=1.0`, `91.9s`) and `h06-debug-heisenbug` passed (`8/8`, `SCORE=1.0`, `124.6s`).
- **`h8-hard-auto-3w` jumped 3.06x mean score over H7 auto and beat H8 single by 1.47x**: `mean_score=0.5154` vs H7 auto `0.1686` and H8 single `0.3500` (`1/6` full pass, `2207.70s` sum wall, `3,763,520` total / `1,386,875` non-cached tokens). `h06-debug-heisenbug` passed in `111.0s` (`8/8`, `cancelled_siblings=2`); `h01-raft-kv` reached `9/10` (`SCORE=0.90`, `merged=3`, parallel test-writer + `integrator-r1`/`integrator-r2`, missing only `TestReElectionAfterPartition`); `h05-opt-columnar` ran 2 speculative rounds (`PERF_MS=47.52ms`, `SCORE=0.8922`) instead of stopping early on starter-test pass.

### 3 bottlenecks exposed in H8 Tier 2b
1. **Non-streaming 120s `generateContent` timeout**: Unary `generateContent` with `--req-timeout=120s` (+ 1 retry = `~240s`) timed out Turn 1 on both `gemini-4-neon` smoke tasks (`h01` `243.0s`, `h06` `243.8s`, `0` tokens) and heavy `gemini-3-flash-preview` MEDIUM collab workers (`h02` `w2` `240.4s`, `h04` `w-test` `240.5s` and `w1` `240.5s`). Streaming SSE (`streamGenerateContent`) with idle-chunk heartbeats is needed so active generation is never killed by a fixed unary wall timeout.
2. **Multi-wave `collab` time-budget starvation**: On `h02-lsm-engine` (`2/10`, `merged=1`) and `h04-sql-mvcc` (`1/10`, `merged=1`), Turn-1 `240s` timeouts and retries in earlier waves consumed nearly the entire `480s` task budget, starving downstream Wave 2 (`w3` received only `~5s` per attempt before `context deadline exceeded`). Per-wave time caps or overlapping/flatter wave scheduling are required to keep one slow worker from starving dependent waves.
3. **429 `RESOURCE_EXHAUSTED` burst retries**: Under 3-way parallel `h8-hard-single` Batch 1, `h01-raft-kv` (turn 21, `1687ms`, `432,744` tokens) and `h02-lsm-engine` (turn 10, `1404ms`, `238,796` tokens) both aborted on `429 RESOURCE_EXHAUSTED` after minimal backoff instead of jittered exponential retry/pacing, discarding deep progress.

## 2026-12-19: H10 Substrate `v1.1.0` Infra Patches (`0cd565e5`) A/B Evaluation — Discarded & Rolled Back

### Controlled 3-rep A/B (+ Stock A-B-A & `w15` saturation check)
- **Primary `w10` (`10/16` workers, `ax-fast-worker:ax-swarm-h8`, 1 warm-up + 3 measured reps)**:
  - `burst10_create_ready_ms`: Stock A1 `411-482 ms` (med `470`), Stock A2 `436-467 ms` (med `450`) vs H10 `449-554 ms` (med `475`, +5 to +25 ms).
  - `fork10_wall_ms`: Stock A1 `467-513 ms` (med `478`), Stock A2 `468-646 ms` (med `491`) vs H10 `441-539 ms` (med `462`; warm run 2 `417-452 ms`, med `424`).
  - `fork10_ready_ms`: Stock A1 `893-983 ms` (med `897`), Stock A2 `882-1068 ms` (med `994`) vs H10 `864-1063 ms` (med `936`; warm run 2 `830-883 ms`).
  - `suspend10_wall_ms`: Stock A1 `100-116 ms` (med `115`), Stock A2 `106-126 ms` (med `114`) vs H10 `114-126 ms` (med `116`).
  - `resume10_ready_ms`: Stock A1 `314-350 ms` (med `349`), Stock A2 `313-379 ms` (med `329`) vs H10 `340-392 ms` (med `371`, +22 to +42 ms).
- **Saturation `w15` (`15/16` workers = `94%` pool fill, 1 warm-up + 3 measured reps)**:
  - H10 beat Stock on 5/5 metrics: `burst15_create_ready_ms` `595-615` -> `568-579 ms` (med `599 -> 571`, -4.7%, non-overlapping), `fork15_wall_ms` `489-573` -> `473-507 ms` (med `522 -> 476`, -8.8%), `fork15_ready_ms` `974-1093` -> `912-1048 ms` (med `1014 -> 960`, -5.3%), `suspend15_wall_ms` `133-146` -> `118-150 ms` (med `137 -> 135`), `resume15_ready_ms` `438-498` -> `381-456 ms` (med `454 -> 415`, -8.6%).

### Why H10 was rolled back to Stock `v1.1.0`
1. **No win on primary `w10` benchmark**: 4/5 medians regressed slightly (`+1 to +22 ms` vs Stock A1, confirmed by Stock A-B-A) while only `fork10_wall_ms` improved (driven by `objectstore-plugin` `CopyPrefix 8 -> 32` cutting `CreateTag` RPC p50 by `-27.6%`, `158.2 -> 114.5 ms`).
2. **Topology mismatch for `checkpointWriteSlots` (`2 -> 8`)**: `ax-workers` pods have `2 CPU / 6Gi` limits and default `ax-swarm` sessions book `2 CPU / 4Gi`, so each worker hosts at most 1 actor (`checkpointWriteSlots` never queues >1 checkpoint per pod, while raising `memoryReservedBytes` from `64 MiB` to `160 MiB` reduces reported worker capacity from `6.44 GiB` to `6.27 GiB`).
3. **Sub-second infra is not the bottleneck**: Stock Substrate `v1.1.0` already completes 10-worker burst/suspend/resume/fork in `0.1-0.9s` vs `100-480s` LLM turns in `bench_hard`, so maintaining 3 custom forked Substrate images for a `-28 to -54 ms` saturation-only win is not worth the drift. If upstreamed selectively, `objectstore-plugin` `CopyPrefix 8 -> 32` and `workercache` stale-cache retry at >90% pool saturation are the two pieces with verified live signal.

## 2026-12-19: `exp/ax-swarm-h11` Tier 2b (`bench-hard-v1-frozen`) Evaluation (`ba48901`)

### Headline wins
- **SSE `includeThoughts: true` unblocked streaming heartbeats**: Without `includeThoughts: true`, Gemini `streamGenerateContent` buffered silently during thinking until the first visible output token (`+5.4s` on trivial prompts, `>45-60s` on hard coding turns), triggering false chunk-idle timeouts. Enabling `includeThoughts: true` (discarding thought text from assistant history while keeping `thoughtSignature` intact) streamed thought chunks within `0.7-6.0s` TTFT across `gemini-3-flash-preview` and `gemini-4-neon`, eliminating H8's 240s unary Turn-1 timeouts and achieving `0` HTTP 429 aborts across all 14 H11 runs.
- **`h11-hard-single` hit 3/6 passed (`mean_score=0.5000`, `989.29s` wall, `3,075,997` total / `761,451` non-cached tokens)**: Up from H8's `2/6` (`0.3500`, `1039.35s`), with `h01-raft-kv` (`10/10`, `108.3s`), `h05-opt-columnar` (`PERF_MS=11.2ms` — 3.1x under the 35ms target, `160.5s`), and `h06-debug-heisenbug` (`8/8`, `187.1s`) all passing.
- **`h11-hard-auto-3w-board` cut total wall clock 31% vs H8 auto (`1518.86s` vs `2207.70s`) with live mid-turn board pushes**: `h06-debug-heisenbug` solved in `39.7s` total (`27.5s` agent wall, `49,460` total / `37,273` non-cached tokens, `cancelled_siblings=2`) — 4.7x faster and 10.2x cheaper in tokens than `h11-hard-single`; `h02-lsm-engine` jumped from `2/10` (H8 auto) and `0/10` (H11 single) to `9/10` (`SCORE=0.90`, `239.3s`, `merged=4`, missing only `TestLargeReopen20kKeys`).

### Root causes & friction exposed in H11 Tier 2b
1. **Horizontal file-splitting friction on tightly coupled Go packages (`h01`, `h03`, `h04`)**: Splitting a single Go package across 3 parallel `LOW`-thinking workers in Wave 0 produces fast initial drafts (`10-20s` per worker), but cross-file signature/invariant drift shifts the real work onto the serial `integrator`, which then burns its entire turn/wall budget repairing build and semantic mismatches:
   - `h03-http2-mux`: `integrator-w0` burned all 25 turns reconciling worker files and exited on a trivial compile error (`./conn.go:22:2: "fmt" imported and not used`, `SCORE=0.0`).
   - `h04-sql-mvcc`: `integrator-r1` hit a 45s idle timeout at turn 2; `integrator-r2` burned all 25 turns (`1.43M` tokens) and exited on a stray import syntax error (`./lexer.go:119:1: syntax error: imports must appear before other declarations`, `SCORE=0.0`).
   - `h01-raft-kv`: `integrator-r1` spent 9 turns (`184s` on turn 5 alone) before hitting the task deadline at turn 10, starving `integrator-r2` (`5s` left) and leaving a 45s deadlock in verify (`1/10`).
2. **Speculative `h05-opt-columnar` plateaued at `45.69ms` vs single's `11.2ms`**: All 3 `LOW`-thinking speculative workers converged on similar incremental optimizations (`SCORE=0.8996`, `141.4s`, `939,708` tokens across 2 rounds) without divergent algorithmic personas or `pprof` feedback to break out of the local optimum.
3. **`gemini-4-neon` unblocked Turn 1 but hit test-helper collision (`h06`) and Turn-2 idle timeout (`h01`)**: With `includeThoughts: true`, `gemini-4-neon` completed Turn 1 `write_files` on both `h01` (`239.4s`) and `h06` (`215.1s`, finishing in 4 turns / `255.8s`), but `h06` failed hidden verification purely because the agent's new `broker_unit_test.go` declared `type fakeClock` in package `heisenbroker`, colliding with `fakeClock` in frozen `broker_verify_test.go` (`fakeClock redeclared in this block`). `h01` timed out after 60s idle on Turn 2.

## 2026-12-19: `exp/ax-swarm-h12` Tier 2b (`bench-hard-v1-frozen`) Evaluation (`40c0ad9`)

### Headline wins
- **Highest Tier 2b mean score so far (`0.7958`, 3/6 full passes, `1767.18s` wall, `7,569,524` total / `2,141,511` non-cached tokens)**: Jumped `+0.3125` over `h11-hard-auto-3w-board` (`0.4833`, 1/6) and `+0.2958` over `h11-hard-single` (`0.5000`, 3/6), with zero 429s and zero `MAX_TOKENS` truncations.
- **Adversarial spec auditor (`w-review`) converted `h04-sql-mvcc` from `0/10` to `10/10` (`SCORE=1.0`, `427.2s`, `merged=5`)**: `w-review` completed in `2.54s` (`46,369` tokens), surfaced 5 concrete spec gaps (including incomplete `BTree.Delete` on internal nodes and range traversal bugs), and triggered `integrator-audit` to add targeted tests and fix all 5 gaps under `-race`.
- **Divergent personas + `pprof`-guided Round 2 synthesis solved `h05-opt-columnar` at `30.06ms` (`SCORE=1.0`, `165.3s`, 2 rounds)**: Up from H11 auto's `45.69ms` plateau (`SCORE=0.8996`), with `spec-3` hitting `32.86ms` in Round 1 and `pprof` CPU/alloc hotspots (`sort.partition_func` / `LatencyPercentilesByService`) feeding Round 2 synthesis down to `30.06ms` (under the 35ms target).
- **Phase wall-budget partitioning (`--wall-budget 440s`) unblocked `h02-lsm-engine` (`10/10`, `SCORE=1.0`, `395.6s`, `merged=5`) and lifted `h01-raft-kv` from `1/10` to `9/10` (`SCORE=0.90`, `262.3s`, `merged=4`)**.

### 3 surgical failure modes exposed in H12 Tier 2b
1. **`StopOnFirstPass` prematurely cancelled `spec-1` on test-free `h06-debug-heisenbug` (`7/8`, `SCORE=0.875`, `59.6s`)**: Because `h06` has zero starter `*_test.go` files, `go test ./...` passes trivially (`[no test files]`) for any compiling patch. `spec-2` (Data-Race persona) finished in `28.5s`, passed trivial `go test ./...` with `SCORE=1.0`, and triggered `StopOnFirstPass` — cancelling `spec-1` (Lock Hierarchy persona) and `spec-3` (Reproducer persona), leaving a 20s deadlock in hidden verification. On test-free repos, non-optimization speculative runs must skip `StopOnFirstPass` and let Round 2 synthesize the union of fixes across divergent personas.
2. **`w-review` phase timeout (`min(rem/3, 60s)`) aborted `h01-raft-kv` audit at `44.0s` (`9/10`, `TestReElectionAfterPartition`)**: With ~132s remaining after `integrator-r1`, `auditorTimeout` capped `w-review` at `44s`, killing it right before it could report the partition re-election gap (`context deadline exceeded`, `0` tokens). Raising `auditorTimeout` to `min(rem/2, 90s)` (floor `30s`) gives `w-review` headroom without starving `integrator-audit`.
3. **Trivial unused-import compile error again killed `h03-http2-mux` (`0/10`, `457.2s`, `1.65M` tokens)**: Identical to H11 (`./conn.go:22:2: "fmt" imported and not used`), motivating deterministic `go/parser` unused-import cleanup + monotonic compile-guard in H13.

## 2026-12-19: `exp/ax-swarm-h13` Tier 2b (`bench-hard-v1-frozen`) Evaluation (`d9ba89f`)

### Headline wins
- **First full pass on `gemini-4-neon` (`h13-hard-neon-h06`, `8/8`, `SCORE=1.0`, `409.2s` wall / `397.0s` agent, `445,793` total / `299,580` non-cached tokens)**: H13's auto-strip of newly created `*_test.go` files eliminated H11's `fakeClock` redeclaration collision against frozen `broker_verify_test.go`, and splitting `FirstByteTimeout` (`90s`) from `ChunkTimeout` (`60s`) let `gemini-4-neon` complete 9 turns without idle disconnects.
- **Fastest swarm optimization result on `h05-opt-columnar` (`16.37ms`, `SCORE=1.0`, `326.4s`)**: `h13-hard-collab-3w` hit `16.37ms` (2.14x under the `35ms` target, beating H12's `30.06ms`), while `h13-hard-tournament-2w` also passed at `30.98ms` (`171.4s`).
- **Both H13 surgical fixes verified live**:
  - `StopOnFirstPass` test-free guard fixed `h06-debug-heisenbug` in `h13-hard-collab-3w` (`8/8`, `SCORE=1.0`, `251.4s`, `0` cancelled siblings, Round-2 `spec-synth-r2` unified all fixes vs H12's `7/8`).
  - Raising `auditorTimeout` to `min(rem/2, 90s)` directly saved `h02-lsm-engine` (`10/10`, `SCORE=1.0`, `463.9s`): `w-review` finished in `45.2s` (past H12's `44s` cutoff) and triggered `integrator-audit` to resolve every gap.
- **`tournament` beat `collab` by `2.37x` (`~2.4x`) fewer tokens on `h06-debug-heisenbug`**: `h13-hard-tournament-2w` passed `8/8` in `218.4s` and `457,832` total tokens (`211,820` non-cached) vs `h13-hard-collab-3w`'s `251.4s` and `1,084,594` total tokens (`306,746` non-cached), with `w-review` running cleanly in Round 1.

### 4 concrete failure modes exposed in H13 (motivating H15)
1. **Starter exported API drift broke `h03-http2-mux` (`0/10`, `458.0s`, `1.64M` tokens)**: Unused-import cleanup resolved the H11/H12 `conn.go` compile error, revealing the next failure: workers mutated starter `NewStream(id uint32) *Stream` to take extra parameters, causing frozen `http2_verify_test.go:145` to fail with `not enough arguments in call to NewStream`. Needs a zero-dep `go/parser` exported API contract gate comparing `OrigBaseSHA` declarations against every candidate patch.
2. **`isTournamentOpt` false positive misrouted `h04-sql-mvcc` (`0/10`, `145.1s`, `0` tokens)**: Matching `< 500ms` in greenfield `PROMPT.md` without checking `hasNonStubGoFiles(repoDir)` caused `tournament` to route `h04-sql-mvcc` starter stubs into `runSpeculative` (`spec-1`/`spec-2` -> `no passing speculative submissions`).
3. **Tournament Phase-1 `MEDIUM` Turn-1 `MAX_TOKENS` wall-clock cliff (`h01` `0/10`, `h02` `0/10`)**: Running full-package `b1`, `b2`, and `w-test` at `MEDIUM` thinking in Phase 1 caused all 3 workers on `h01-raft-kv` to exhaust `65536` output+thought tokens on Turn 1 (`b1` `186.4s`, `b2` `192.5s`, `w-test` `183.8s`, `tools=none`, `finish=MAX_TOKENS`), leaving `< 30s` before the Phase-1 deadline and producing `0` merged candidates. Phase-1 tournament builders/`w-test` should use `ThinkingLevelWorker` (`LOW`) with incremental 1–2 file write instructions while keeping `MEDIUM` for Phase-2 synthesis and `w-review`.
4. **`w-review` skipped on `h04-sql-mvcc` (`9/10`, `430.5s`, failed only `TestGroupByHavingAggregates`)**: Requiring `>= 25%` (`110s`) remaining wall budget skipped `w-review` even though ~80s remained — plenty for a `3–45s` adversarial spec audit. Lowering the threshold to `min(60s, 15% of wall budget)` floored at `45s` recovers late-stage spec audits.

## 2026-12-19: `exp/ax-swarm-h15` Server-Side Control Plane E2E & Tier 2b (`bench-hard-v1-frozen`) Evaluation (`16ad3c3`)

### Headline wins
- **First end-to-end native server-side `ax swarm run` pass (`h15-server-e2e-01`, `01-collab-kvstore`, `SCORE=1.0`)**: `ax-server` cleanly applied `000004_swarms.sql` in-place (preserving cached workspaces), executed `SwarmService` in-process orchestration (`--mode tournament --workers 2`, `swarm_id=d32812b3-7583-423e-9ae2-55830a895ac6`, `180s` wall, `209,732` total / `138,635` non-cached tokens), streamed board events to the CLI, and passed frozen hidden verification (`1.15s`, `SCORE=1.0`).
- **Pooled warm memory-snapshot `SandboxVerifyRunner` resumed in `114ms` (`113.6ms`)**: Reusing suspended memory-snapshot verifier actors inside `ax-server` cut verifier resume latencies from `803–1227ms` (initial cold resumes) down to `237.9ms -> 128.7ms -> 136.7ms -> 113.6ms`.
- **`go/parser` Exported API Contract Gate caught live signature drift across both server E2E and `bench-hard`**:
  - On `h15-server-e2e-01`, both Round-1 builders dropped starter `ErrNotImplemented` (`api_drift=1`), which the tournament matrix surfaced directly to `synth-r2`, prompting `synth-r2` to restore `ErrNotImplemented` and pass cleanly.
  - On `h15-hard-collab-3w` `h03-http2-mux`, the gate rejected `w2`'s `stream.go` mutation at `stage=api_check` (`exported func NewStream changed from "func NewStream(uint32) *Stream" to "func NewStream(uint32, *Conn, int64, int64) *Stream"`).
  - On `h15-hard-tournament-2w` `h03-http2-mux`, `b1` and `b2` both held `api_drift=0` and reached `5/10` (`SCORE=0.50`, `434.1s`), breaking the `0/10` build-failure streak across H11, H12, H13, and H15 collab.
- **Tournament decisively beat collab on Tier 2b (`0.6667` vs `0.4840` mean score, `-23.8%` tokens, `-14.5%` wall)**:
  - `h15-hard-tournament-2w` jumped `+0.2834` over H13 tournament (`0.3833 -> 0.6667`, `2/6` full passes, `1668.20s` sum wall, `5,887,035` total / `1,926,872` non-cached tokens, `0` 429s, `0` `MAX_TOKENS` hits): `h02-lsm-engine` (`10/10`, `336.9s`), `h06-debug-heisenbug` (`8/8`, `364.3s`), `h04-sql-mvcc` (`9/10`, `285.9s`, fixed H13's `isTournamentOpt` misrouting), `h01-raft-kv` (`6/10`, `118.4s`), `h03-http2-mux` (`5/10`, `434.1s`), `h05-opt-columnar` (`0.0`, `128.6s`).
  - `h15-hard-collab-3w` regressed to `0.4840` (`2/6` passes, `1950.94s` wall, `7,725,614` total / `2,324,404` non-cached tokens) as horizontal file splitting caused unrecoverable compile mismatches across `h02`, `h03`, and `h04` (`0/10` build failures).

### 2 surgical gaps exposed in H15 (addressed in H16)
1. **`w-review` timed out at `57–75s` with `0` tokens under `MEDIUM` thinking**: `w-review` ran with `ThinkingLevel: MEDIUM` and hit `context deadline exceeded` with `0` reported tokens on `h15-server-e2e-01` (`75s`), `h15-hard-tournament-2w` `h02-lsm-engine` (`74s`), and `h06-debug-heisenbug` (`57s`), while completing in `2.8s` (`h04`) and `28.6s` (`h01`) when it did not over-think. Routing `w-review` to worker thinking (`LOW`) keeps audits fast (`3–15s`) and avoids burning wall clock on timed-out audits.
2. **Optimization speculative mode needs a differential equivalence oracle (`w-equiv`) (`h05-opt-columnar`, `SCORE=0.0`)**: In `h15-hard-tournament-2w`, `h05-opt-columnar` produced a fast `spec-synth-r2` optimization that passed the minimal starter tests but broke hidden `TestCorrectness` (`TopKPathsByBytes("") mismatch` on empty filter string `""`), turning a `0.90–1.00` task into `0.00`. Spawning a lightweight parallel `w-equiv` worker in Round 1 of optimization speculative runs to write differential equivalence tests (`swarm_contract_test.go`) against the starter reference — covering every exported method, empty filters `""`, empty ranges, concurrent `-race`, and input slice immutability — and gating candidate scoring and `spec-synth-r2` acceptance on it catches equivalence bugs before acceptance while stripping `swarm_contract_test.go` before returning the final diff.
