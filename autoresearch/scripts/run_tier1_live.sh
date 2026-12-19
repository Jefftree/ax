#!/usr/bin/env bash
set -euo pipefail

KUBE_CONTEXT="gke_jying-gke-dev_us-central1-c_ax-swarm-exp"
AX_BIN="${AX_BIN:-/usr/local/google/home/jying/workspace/ax/.worktrees/ax-swarm/bin/ax}"
STUB_IMAGE="gcr.io/jying-gke-dev/ax-uniharness:bench-v1-frozen-go@sha256:f27d90ccfb24dfe3f5ace41db362061cebc24c80ec856ae7ddb7ec39e6b0e8a5"
ATESPACE="default"
WORKERS_FANOUT=10
WORKERS_PATCH=5
OUT_JSON="${1:-/tmp/ax-swarm-baselines/tier1-stock.json}"

now_ms() {
  python3 -c 'import time; print(int(time.time() * 1000))'
}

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
  local debug="${4:-false}"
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
  debug: ${debug}
EOF
  if [[ -n "$ws" ]]; then
    cat >>"$manifest" <<EOF
  workspace:
    name: ${ws}
EOF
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

wait_task_state() {
  local name="$1"
  local want="$2"
  local deadline=$(( $(date +%s) + 180 ))
  while (( $(date +%s) < deadline )); do
    local out
    out="$("$AX_BIN" get task "$name" --atespace "$ATESPACE" 2>/dev/null || true)"
    if grep -qi "$want" <<<"$out"; then
      return 0
    fi
    sleep 0.5
  done
  echo "timeout waiting for task $name state $want (last: $("$AX_BIN" get task "$name" --atespace "$ATESPACE" 2>&1 || true))" >&2
  return 1
}

wait_ws_ready() {
  local name="$1"
  local deadline=$(( $(date +%s) + 180 ))
  while (( $(date +%s) < deadline )); do
    local out
    out="$("$AX_BIN" get workspace "$name" --atespace "$ATESPACE" 2>/dev/null || true)"
    if grep -qi "Ready" <<<"$out"; then
      return 0
    fi
    sleep 1
  done
  echo "timeout waiting for workspace $name Ready (last: $("$AX_BIN" get workspace "$name" --atespace "$ATESPACE" 2>&1 || true))" >&2
  return 1
}

echo "==> 1. Cold fan-out (${WORKERS_FANOUT} workers)..."
T0="$(now_ms)"
pids=()
for i in $(seq 1 "$WORKERS_FANOUT"); do
  tname="${RUN_ID}-cold-${i}"
  create_stub_task "$tname" "" "echo ready && sleep 180" false
  "$AX_BIN" resume task "$tname" --atespace "$ATESPACE" >/dev/null &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
for i in $(seq 1 "$WORKERS_FANOUT"); do
  wait_task_state "${RUN_ID}-cold-${i}" "Running"
done
T1="$(now_ms)"
FANOUT_COLD_MS=$(( T1 - T0 ))
echo "    fanout10_cold_ms=${FANOUT_COLD_MS}"

echo "==> 2. Suspend-to-resume RTT (worker 1)..."
T0="$(now_ms)"
"$AX_BIN" suspend task "${RUN_ID}-cold-1" --atespace "$ATESPACE" >/dev/null
wait_task_state "${RUN_ID}-cold-1" "Suspended"
"$AX_BIN" resume task "${RUN_ID}-cold-1" --atespace "$ATESPACE" >/dev/null
wait_task_state "${RUN_ID}-cold-1" "Running"
T1="$(now_ms)"
SUSPEND_RESUME_MS=$(( T1 - T0 ))
echo "    suspend_resume_rtt_ms=${SUSPEND_RESUME_MS}"

# Clean up cold tasks so we don't exhaust the 16-worker pool during warm fan-out.
echo "==> Cleaning up cold tasks..."
for i in $(seq 1 "$WORKERS_FANOUT"); do
  "$AX_BIN" delete task "${RUN_ID}-cold-${i}" --atespace "$ATESPACE" >/dev/null 2>&1 || true
done
CREATED_TASKS=()
sleep 2

echo "==> 3. Pre-warming Workspace snapshot..."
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
T_WS0="$(now_ms)"
"$AX_BIN" create -f "$TMP_DIR/${WS_NAME}.yaml" >/dev/null
CREATED_WORKSPACES+=("$WS_NAME")
wait_ws_ready "$WS_NAME"
T_WS1="$(now_ms)"
WS_WARM_MS=$(( T_WS1 - T_WS0 ))
echo "    workspace_setup_ms=${WS_WARM_MS}"

echo "==> 3b. Warm fan-out (${WORKERS_FANOUT} workers)..."
T0="$(now_ms)"
pids=()
for i in $(seq 1 "$WORKERS_FANOUT"); do
  tname="${RUN_ID}-warm-${i}"
  create_stub_task "$tname" "$WS_NAME" "echo warm && sleep 180" true
  "$AX_BIN" resume task "$tname" --atespace "$ATESPACE" >/dev/null &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
for i in $(seq 1 "$WORKERS_FANOUT"); do
  wait_task_state "${RUN_ID}-warm-${i}" "Running"
done
T1="$(now_ms)"
FANOUT_WARM_MS=$(( T1 - T0 ))
echo "    fanout10_warm_ms=${FANOUT_WARM_MS}"

echo "==> 4. Snapshot-tag fork latency..."
SNAPSHOT_FORK_JSON='"N/A"'

echo "==> 5. Stream-drop recovery (ax ssh cancel + reconnect, since ax logs does not exist on stock AX)..."
T0="$(now_ms)"
timeout 2 "$AX_BIN" ssh "${RUN_ID}-warm-1" --atespace "$ATESPACE" -- sh -c 'while true; do echo tick; sleep 0.2; done' >/dev/null 2>&1 || true
T_DROP="$(now_ms)"
"$AX_BIN" ssh "${RUN_ID}-warm-1" --atespace "$ATESPACE" -- sh -c 'echo reconnected' >/dev/null 2>&1
T1="$(now_ms)"
STREAM_RECONNECT_MS=$(( T1 - T_DROP ))
echo "    stream_drop_recovery_ms=${STREAM_RECONNECT_MS} (reconnect after forced drop)"

echo "==> 6. 5-worker parallel patch + verify turnaround (including Running + ssh verify)..."
T0="$(now_ms)"
pids=()
for i in $(seq 1 "$WORKERS_PATCH"); do
  tname="${RUN_ID}-patch-${i}"
  create_stub_task "$tname" "$WS_NAME" "echo patch-${i} > /workspace/repo/p${i}.txt && grep -q patch-${i} /workspace/repo/p${i}.txt && echo verified > /workspace/repo/done && sleep 120" true
  "$AX_BIN" resume task "$tname" --atespace "$ATESPACE" >/dev/null &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
for i in $(seq 1 "$WORKERS_PATCH"); do
  wait_task_state "${RUN_ID}-patch-${i}" "Running"
  "$AX_BIN" ssh "${RUN_ID}-patch-${i}" --atespace "$ATESPACE" -- sh -c 'for _ in $(seq 1 30); do [ -f /workspace/repo/done ] && exit 0; sleep 0.1; done; exit 1'
done
T1="$(now_ms)"
PATCH5_MS=$(( T1 - T0 ))
echo "    parallel_patch5_verify_ms=${PATCH5_MS}"

RESULT_JSON="$(cat <<EOF
{
  "timestamp_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "context": "${KUBE_CONTEXT}",
  "atespace": "${ATESPACE}",
  "run_id": "${RUN_ID}",
  "image": "${STUB_IMAGE}",
  "note": "Corrected live copy of frozen bench/run_tier1.sh (fixes spec.workspace.name YAML, waits for Workspace Ready & Suspended state, deletes cold tasks before warm fanout for 16-worker pool, uses ax ssh reconnect instead of missing ax logs, waits for patch verification marker).",
  "metrics": {
    "fanout10_cold_ms": ${FANOUT_COLD_MS},
    "workspace_setup_ms": ${WS_WARM_MS},
    "fanout10_warm_ms": ${FANOUT_WARM_MS},
    "snapshot_tag_fork_ms": ${SNAPSHOT_FORK_JSON},
    "suspend_resume_rtt_ms": ${SUSPEND_RESUME_MS},
    "stream_drop_recovery_ms": ${STREAM_RECONNECT_MS},
    "parallel_patch5_verify_ms": ${PATCH5_MS}
  }
}
EOF
)"

printf '%s\n' "$RESULT_JSON" >"$OUT_JSON"
printf '%s\n' "$RESULT_JSON"
echo "TIER1_SUMMARY ctx=${KUBE_CONTEXT} cold10_ms=${FANOUT_COLD_MS} warm10_ms=${FANOUT_WARM_MS} ws_setup_ms=${WS_WARM_MS} fork_ms=N/A suspend_resume_ms=${SUSPEND_RESUME_MS} drop_ms=${STREAM_RECONNECT_MS} patch5_ms=${PATCH5_MS}"
