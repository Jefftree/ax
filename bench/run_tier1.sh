#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Tier 1 live-cluster infrastructure microbenchmark (zero LLM variance).
# Measures real Substrate + AX latency using a deterministic stub command.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KUBE_CONTEXT=""
AX_BIN="${AX_BIN:-$ROOT_DIR/bin/ax}"
OUT_JSON=""
STUB_IMAGE="${AX_TIER1_IMAGE:-}"
ATESPACE="${AX_TIER1_ATESPACE:-default}"
WORKERS_FANOUT="${AX_TIER1_WORKERS:-10}"
WORKERS_PATCH="${AX_TIER1_PATCH_WORKERS:-5}"
DRY_RUN="false"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --context)
      KUBE_CONTEXT="$2"
      shift 2
      ;;
    --ax-bin)
      AX_BIN="$2"
      shift 2
      ;;
    --image)
      STUB_IMAGE="$2"
      shift 2
      ;;
    --atespace)
      ATESPACE="$2"
      shift 2
      ;;
    --out)
      OUT_JSON="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN="true"
      shift
      ;;
    *)
      echo "usage: $0 --context <kube-ctx> [--ax-bin path] [--image img@sha256:...] [--atespace ns] [--out path.json] [--dry-run]" >&2
      exit 2
      ;;
  esac
done

now_ms() {
  python3 -c 'import time; print(int(time.time() * 1000))'
}

if [[ "$DRY_RUN" == "true" ]]; then
  cat <<EOF
{
  "timestamp_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "context": "${KUBE_CONTEXT:-unset}",
  "dry_run": true,
  "metrics": {
    "fanout10_cold_ms": null,
    "fanout10_warm_ms": null,
    "snapshot_tag_fork_ms": "N/A",
    "suspend_resume_rtt_ms": null,
    "stream_drop_recovery_ms": null,
    "parallel_patch5_verify_ms": null
  }
}
EOF
  echo "TIER1_SUMMARY ctx=${KUBE_CONTEXT:-unset} dry_run=true"
  exit 0
fi

if [[ -z "$KUBE_CONTEXT" ]]; then
  echo "error: --context is required (or pass --dry-run)" >&2
  exit 2
fi

if [[ ! -x "$AX_BIN" ]]; then
  echo "error: ax binary not found at $AX_BIN (run 'make build' first or pass --ax-bin)" >&2
  exit 2
fi

if [[ -z "$STUB_IMAGE" ]]; then
  echo "error: --image <digest-pinned-image> (or AX_TIER1_IMAGE) is required; Substrate rejects tags" >&2
  exit 2
fi

if ! kubectl --context "$KUBE_CONTEXT" get ns ax-system >/dev/null 2>&1; then
  echo "error: ax-system namespace not reachable in context $KUBE_CONTEXT" >&2
  exit 1
fi

RUN_ID="t1-$(date -u +%s)-$RANDOM"
TMP_DIR="$(mktemp -d)"
CREATED_TASKS=()
CREATED_WORKSPACES=()

cleanup() {
  for t in "${CREATED_TASKS[@]}"; do
    "$AX_BIN" delete task "$t" --atespace "$ATESPACE" >/dev/null 2>&1 || true
  done
  for w in "${CREATED_WORKSPACES[@]}"; do
    "$AX_BIN" delete workspace "$w" --atespace "$ATESPACE" >/dev/null 2>&1 || true
  done
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

create_stub_task() {
  local name="$1"
  local ws="$2"
  local cmd="$3"
  local manifest="$TMP_DIR/${name}.yaml"
  cat >"$manifest" <<EOF
apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: ${name}
  atespace: ${ATESPACE}
spec:
  profile:
    image: ${STUB_IMAGE}
    resources:
      limits:
        cpu: "1000m"
        memory: "512Mi"
EOF
  if [[ -n "$ws" ]]; then
    echo "  workspace: ${ws}" >>"$manifest"
  fi
  cat >>"$manifest" <<EOF
  commands:
    - /bin/sh
    - -c
    - "${cmd}"
EOF
  "$AX_BIN" create -f "$manifest" >/dev/null
  CREATED_TASKS+=("$name")
}

wait_task_running() {
  local name="$1"
  local deadline=$(( $(date +%s) + 180 ))
  while (( $(date +%s) < deadline )); do
    local out
    out="$("$AX_BIN" get task "$name" --atespace "$ATESPACE" 2>/dev/null || true)"
    if grep -qi "RUNNING" <<<"$out"; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

# 1. Cold fan-out (10 workers without warm workspace snapshot)
T0="$(now_ms)"
pids=()
for i in $(seq 1 "$WORKERS_FANOUT"); do
  tname="${RUN_ID}-cold-${i}"
  create_stub_task "$tname" "" "echo ready && sleep 120"
  "$AX_BIN" resume "$tname" --atespace "$ATESPACE" >/dev/null &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
for i in $(seq 1 "$WORKERS_FANOUT"); do
  wait_task_running "${RUN_ID}-cold-${i}"
done
T1="$(now_ms)"
FANOUT_COLD_MS=$(( T1 - T0 ))

# 2. Suspend-to-resume wakeup round-trip latency (on worker 1)
T0="$(now_ms)"
"$AX_BIN" suspend "${RUN_ID}-cold-1" --atespace "$ATESPACE" >/dev/null
"$AX_BIN" resume "${RUN_ID}-cold-1" --atespace "$ATESPACE" >/dev/null
wait_task_running "${RUN_ID}-cold-1"
T1="$(now_ms)"
SUSPEND_RESUME_MS=$(( T1 - T0 ))

# 3. Warm fan-out (using a pre-warmed Workspace snapshot)
WS_NAME="${RUN_ID}-ws"
cat >"$TMP_DIR/${WS_NAME}.yaml" <<EOF
apiVersion: ax.io/v1alpha1
kind: Workspace
metadata:
  name: ${WS_NAME}
  atespace: ${ATESPACE}
spec:
  profile:
    image: ${STUB_IMAGE}
    resources:
      limits:
        cpu: "1000m"
        memory: "512Mi"
  setup:
    commands:
      - mkdir -p /workspace/repo && echo base > /workspace/repo/base.txt
EOF
"$AX_BIN" create -f "$TMP_DIR/${WS_NAME}.yaml" >/dev/null
CREATED_WORKSPACES+=("$WS_NAME")
sleep 2

T0="$(now_ms)"
pids=()
for i in $(seq 1 "$WORKERS_FANOUT"); do
  tname="${RUN_ID}-warm-${i}"
  create_stub_task "$tname" "$WS_NAME" "echo warm && sleep 120"
  "$AX_BIN" resume "$tname" --atespace "$ATESPACE" >/dev/null &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
for i in $(seq 1 "$WORKERS_FANOUT"); do
  wait_task_running "${RUN_ID}-warm-${i}"
done
T1="$(now_ms)"
FANOUT_WARM_MS=$(( T1 - T0 ))

# 4. Snapshot-tag fork latency (not exposed on stock AX CLI/API)
SNAPSHOT_FORK_JSON='"N/A"'
if "$AX_BIN" --help 2>&1 | grep -q "fork"; then
  T0="$(now_ms)"
  "$AX_BIN" fork "${RUN_ID}-warm-1" "${RUN_ID}-fork-1" --atespace "$ATESPACE" >/dev/null
  CREATED_TASKS+=("${RUN_ID}-fork-1")
  T1="$(now_ms)"
  SNAPSHOT_FORK_JSON="$(( T1 - T0 ))"
fi

# 5. Stream-drop recovery (simulate client cancel + reconnect to logs/exec stream)
STREAM_DROP_MS="null"
T0="$(now_ms)"
timeout 2 "$AX_BIN" logs "${RUN_ID}-warm-1" --atespace "$ATESPACE" -f >/dev/null 2>&1 || true
timeout 5 "$AX_BIN" logs "${RUN_ID}-warm-1" --atespace "$ATESPACE" -f >/dev/null 2>&1 || true
T1="$(now_ms)"
STREAM_DROP_MS=$(( T1 - T0 ))

# 6. 5-worker parallel patch + verify turnaround
T0="$(now_ms)"
pids=()
for i in $(seq 1 "$WORKERS_PATCH"); do
  tname="${RUN_ID}-patch-${i}"
  create_stub_task "$tname" "$WS_NAME" "echo patch-${i} > /workspace/repo/p${i}.txt && grep -q patch-${i} /workspace/repo/p${i}.txt && echo verified"
  "$AX_BIN" resume "$tname" --atespace "$ATESPACE" >/dev/null &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
T1="$(now_ms)"
PATCH5_MS=$(( T1 - T0 ))

RESULT_JSON="$(cat <<EOF
{
  "timestamp_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "context": "${KUBE_CONTEXT}",
  "atespace": "${ATESPACE}",
  "run_id": "${RUN_ID}",
  "dry_run": false,
  "metrics": {
    "fanout10_cold_ms": ${FANOUT_COLD_MS},
    "fanout10_warm_ms": ${FANOUT_WARM_MS},
    "snapshot_tag_fork_ms": ${SNAPSHOT_FORK_JSON},
    "suspend_resume_rtt_ms": ${SUSPEND_RESUME_MS},
    "stream_drop_recovery_ms": ${STREAM_DROP_MS},
    "parallel_patch5_verify_ms": ${PATCH5_MS}
  }
}
EOF
)"

if [[ -n "$OUT_JSON" ]]; then
  printf '%s\n' "$RESULT_JSON" >"$OUT_JSON"
fi
printf '%s\n' "$RESULT_JSON"
echo "TIER1_SUMMARY ctx=${KUBE_CONTEXT} cold10_ms=${FANOUT_COLD_MS} warm10_ms=${FANOUT_WARM_MS} fork_ms=${SNAPSHOT_FORK_JSON//\"/} suspend_resume_ms=${SUSPEND_RESUME_MS} drop_ms=${STREAM_DROP_MS} patch5_ms=${PATCH5_MS}"
