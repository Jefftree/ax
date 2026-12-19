#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "usage: $0 <worktree-dir> <tag> [--server-only] [--skip-runner] [--skip-uniharness] [--reset-db]" >&2
  exit 2
fi

WORKTREE="$(cd "$1" && pwd)"
TAG="$2"
shift 2

BUILD_RUNNER=true
BUILD_UNIHARNESS=true
RESET_DB=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --server-only)
      BUILD_RUNNER=false
      BUILD_UNIHARNESS=false
      shift
      ;;
    --skip-runner)
      BUILD_RUNNER=false
      shift
      ;;
    --skip-uniharness)
      BUILD_UNIHARNESS=false
      shift
      ;;
    --reset-db)
      RESET_DB=true
      shift
      ;;
    *)
      echo "unknown flag: $1" >&2
      exit 2
      ;;
  esac
done

KUBE_CONTEXT="gke_jying-gke-dev_us-central1-c_ax-swarm-exp"
REPO="gcr.io/jying-gke-dev"
MANIFEST="/tmp/ax-swarm-cluster-setup/ax-server.yaml"
OVERLAY_DOCKERFILE="/tmp/ax-swarm-baselines/Dockerfile.uniharness-overlay"
CONTAINER_CLI="${CONTAINER_CLI:-$(command -v docker || command -v podman)}"
T_START="$(date +%s)"

get_digest() {
  local ref="$1"
  if "$CONTAINER_CLI" --version 2>/dev/null | grep -qi podman; then
    local df
    df="$(mktemp)"
    "$CONTAINER_CLI" push --digestfile "$df" "$ref"
    cat "$df"
    rm -f "$df"
  else
    local push_out digest
    push_out="$("$CONTAINER_CLI" push "$ref" 2>&1)"
    echo "$push_out" >&2
    digest="$(echo "$push_out" | grep -oE 'digest: sha256:[a-f0-9]+' | tail -n1 | awk '{print $2}')"
    if [[ -z "$digest" ]]; then
      local base="${ref%:*}"
      digest="$("$CONTAINER_CLI" image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$ref" \
        | grep "^${base}@" | tail -n1 | sed 's/.*@//')"
    fi
    if [[ -z "$digest" ]]; then
      echo "error: failed to determine pushed digest for $ref" >&2
      return 1
    fi
    echo "$digest"
  fi
}

echo "==> Building binaries in ${WORKTREE} (tag=${TAG})..."
mkdir -p "${WORKTREE}/bin/linux_amd64"
(
  cd "${WORKTREE}"
  GOWORK=off go build -trimpath -ldflags="-s -w" -o bin/ax ./cmd/ax
  GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/linux_amd64/ax-server ./cmd/ax-server
  if [[ "$BUILD_RUNNER" == "true" ]]; then
    GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/linux_amd64/ax-runner ./cmd/ax-runner
  fi
)

SERVER_TAG="${REPO}/ax-server:${TAG}"
echo "==> Building ${SERVER_TAG}..."
"$CONTAINER_CLI" build --platform linux/amd64 --build-arg TARGETARCH=amd64 \
  -t "${SERVER_TAG}" -f "${WORKTREE}/Dockerfile.server" "${WORKTREE}"
SERVER_DIGEST="$(get_digest "${SERVER_TAG}")"
SERVER_REF="${SERVER_TAG}@${SERVER_DIGEST}"

RUNNER_REF=""
if [[ "$BUILD_RUNNER" == "true" ]]; then
  RUNNER_TAG="${REPO}/ax-runner-volume:${TAG}"
  echo "==> Building ${RUNNER_TAG}..."
  "$CONTAINER_CLI" build --platform linux/amd64 --build-arg TARGETARCH=amd64 \
    -t "${RUNNER_TAG}" -f "${WORKTREE}/Dockerfile.runner-volume" "${WORKTREE}"
  RUNNER_DIGEST="$(get_digest "${RUNNER_TAG}")"
  RUNNER_REF="${RUNNER_TAG}@${RUNNER_DIGEST}"
fi

UNIHARNESS_REF=""
if [[ "$BUILD_UNIHARNESS" == "true" ]]; then
  UNIHARNESS_TAG="${REPO}/ax-uniharness:${TAG}-go"
  echo "==> Building ${UNIHARNESS_TAG} (overlay)..."
  "$CONTAINER_CLI" build --platform linux/amd64 \
    -t "${UNIHARNESS_TAG}" -f "${OVERLAY_DOCKERFILE}" "${WORKTREE}"
  UNIHARNESS_DIGEST="$(get_digest "${UNIHARNESS_TAG}")"
  UNIHARNESS_REF="${UNIHARNESS_TAG}@${UNIHARNESS_DIGEST}"
fi

echo "==> Patching ${MANIFEST}..."
python3 - "$MANIFEST" "$SERVER_REF" "$RUNNER_REF" "$UNIHARNESS_REF" <<'PY'
import re, sys

path, server_ref, runner_ref, uni_ref = sys.argv[1:5]
with open(path, "r") as f:
    text = f.read()

text, n = re.subn(
    r'(image:\s*)gcr\.io/jying-gke-dev/ax-server:[^\s"\']+',
    lambda m: m.group(1) + server_ref,
    text,
)
assert n == 1, f"expected 1 ax-server image match, got {n}"

if runner_ref:
    text, n = re.subn(
        r'(- name: AX_RUNNER_VOLUME_IMAGE\s+value:\s*")[^"]+(")',
        lambda m: m.group(1) + runner_ref + m.group(2),
        text,
    )
    assert n == 1, f"expected 1 AX_RUNNER_VOLUME_IMAGE match, got {n}"

if uni_ref:
    text, n = re.subn(
        r'(- name: AX_UNIHARNESS_IMAGE\s+value:\s*")[^"]+(")',
        lambda m: m.group(1) + uni_ref + m.group(2),
        text,
    )
    assert n == 1, f"expected 1 AX_UNIHARNESS_IMAGE match, got {n}"

with open(path, "w") as f:
    f.write(text)
PY

if [[ "$RESET_DB" == "true" ]]; then
  echo "==> Scaling ax-server to 0 and resetting ax-postgres DB..."
  kubectl --context="${KUBE_CONTEXT}" -n ax-system scale deployment/ax-server --replicas=0
  kubectl --context="${KUBE_CONTEXT}" -n ax-system wait --for=delete pod -l app.kubernetes.io/name=ax-server --timeout=120s || true
  kubectl --context="${KUBE_CONTEXT}" -n ax-system exec statefulset/ax-postgres -- \
    sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" psql -U "${POSTGRES_USER:-ax}" -d postgres -v ON_ERROR_STOP=1 -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '\''ax'\'' AND pid <> pg_backend_pid();" -c "DROP DATABASE IF EXISTS ax;" -c "CREATE DATABASE ax;"'
fi

echo "==> Applying ${MANIFEST}..."
kubectl --context="${KUBE_CONTEXT}" apply -f "${MANIFEST}"
kubectl --context="${KUBE_CONTEXT}" -n ax-system scale deployment/ax-server --replicas=1
kubectl --context="${KUBE_CONTEXT}" -n ax-system rollout status deployment/ax-server --timeout=180s

echo "==> Verifying /healthz..."
PF_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
kubectl --context="${KUBE_CONTEXT}" -n ax-system port-forward svc/ax-server "${PF_PORT}:8080" >/tmp/ax-swarm-baselines/deploy-pf.log 2>&1 &
PF_PID=$!
trap 'kill "${PF_PID}" 2>/dev/null || true' EXIT

CODE=""
for _ in $(seq 1 30); do
  CODE="$(curl -sS -o /dev/null -w '%{http_code}' "http://127.0.0.1:${PF_PORT}/healthz" 2>/dev/null || true)"
  if [[ "$CODE" == "200" ]]; then
    break
  fi
  sleep 0.5
done
if [[ "$CODE" != "200" ]]; then
  echo "error: /healthz returned '${CODE}' (expected 200)" >&2
  kubectl --context="${KUBE_CONTEXT}" -n ax-system logs deployment/ax-server --tail=50 >&2
  exit 1
fi

ELAPSED="$(( $(date +%s) - T_START ))"
echo ""
echo "==> Deploy succeeded in ${ELAPSED}s (/healthz=200)"
echo "AX_SERVER_IMAGE=${SERVER_REF}"
if [[ -n "$RUNNER_REF" ]]; then echo "AX_RUNNER_VOLUME_IMAGE=${RUNNER_REF}"; fi
if [[ -n "$UNIHARNESS_REF" ]]; then echo "AX_UNIHARNESS_IMAGE=${UNIHARNESS_REF}"; fi
