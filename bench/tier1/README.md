# Tier 1: Live-Cluster Infrastructure Microbenchmark

Runs deterministic, zero-LLM-variance benchmarks against a real AX + Agent
Substrate cluster using a digest-pinned stub image.

## Usage

```bash
# Dry-run schema check (no cluster required)
./bench/run_tier1.sh --dry-run

# Live run against a cluster context
make build
./bench/run_tier1.sh \
  --context kind-ax-local \
  --image <registry>/stub@sha256:<64-hex> \
  --out /tmp/tier1.json
```

## Metrics

- `fanout10_cold_ms`: 10 workers created, resumed, and reaching `RUNNING` without a warm workspace snapshot.
- `fanout10_warm_ms`: 10 workers created, resumed, and reaching `RUNNING` from a pre-warmed `Workspace`.
- `snapshot_tag_fork_ms`: Time to fork a suspended actor via snapshot tag (`"N/A"` on stock AX baseline).
- `suspend_resume_rtt_ms`: Single worker `suspend` -> `resume` -> `RUNNING` round-trip.
- `stream_drop_recovery_ms`: Time to interrupt and re-attach a log stream.
- `parallel_patch5_verify_ms`: 5 workers concurrently writing and verifying a patch in isolated workspaces.
