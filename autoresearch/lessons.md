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
