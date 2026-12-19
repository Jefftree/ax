# AX-Swarm Autoresearch Program

Goal: maximize multi-agent reliability, speed, and token efficiency for the
48-hour AX-Swarm prototype on branch `exp/ax-swarm` (isolated worktree).

## Primary Objective

`Score = PassRate / (NormWallClock * NormTokens)` (Tier 2), subject to:
- **Tier 0 gate**: `bench/run_tier0.sh` passes 100% under `-race` with 0 races,
  0 deadlocks, 0 orphaned actors, 0 budget overshoot, and idempotent wakeups.
- **Tier 1 gate** (when a live cluster is available): `bench/run_tier1.sh`
  shows no regression on cold/warm fan-out, suspend/resume, or patch turnaround.
- **Repo health**: `go test ./...` passes cleanly.

## Frozen Harness Rule

Do **not** edit `bench/` (tagged `bench-v1-frozen`) without explicit
justification logged in `lessons.md` and a new versioned tag.

## Loop

1. **Hypothesize**: pick one concrete, testable bottleneck across AX
   (`pkg/apis`, `internal/defaultagent`, `internal/controller`, `internal/server`),
   Agent Substrate (`/tmp/ax-swarm-substrate`), the agent harness, or a thin
   coordination layer on top. Stay architecture-agnostic.
2. **Minimal edit**: make the smallest clean change that tests the hypothesis.
   Keep Apache-2.0 headers on new `.go`/`.sh` files; no PII or internal details.
3. **Measure**:
   - Always run `./bench/run_tier0.sh` and `go test ./...`.
   - Run `./bench/run_tier1.sh --context <ctx>` when touching lifecycle/runtime.
   - Run `./bench/run_tier2.sh --backend <name>` on candidate improvements.
4. **Decide**:
   - **Keep** if Tier 0 passes and the target metric improves (or strictly unlocks
     a missing native capability with negligible latency overhead). Commit on
     `exp/ax-swarm`.
   - **Revert** otherwise (`git reset --hard <parent>`).
5. **Log**: append one row to `autoresearch/results.tsv` and record durable
   findings in `autoresearch/lessons.md`.
