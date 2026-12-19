#!/usr/bin/env bash
set -euo pipefail
TASK_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
VERIFY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
cp -r "$TASK_DIR"/. "$TMP"/
rm -rf "$TMP/verify"
cp "$VERIFY_DIR"/*_verify_test.go "$TMP"/
cd "$TMP"

# Ensure compilation first.
if ! GOTOOLCHAIN=local go test -race -c -o /dev/null . ; then
  echo "SCORE=0.0"
  exit 1
fi

TESTS=(
  TestNoDeadlockSubscribePublish
  TestRingBufferNoRace
  TestNoGoroutineLeakOnUnsubscribeFullChan
  TestRingBufferWrapAroundExact
  TestWaitNextNoLostWakeup
  TestRetentionPreservesUnacked
  TestDedupExpirationAndCleanup
  TestClosePublishNoPanicOrRace
)

PASSED=0
TOTAL="${#TESTS[@]}"
for t in "${TESTS[@]}"; do
  echo "=== RUN_ISOLATED $t ==="
  if GOTOOLCHAIN=local go test -race -count=1 -v -timeout 20s -run "^${t}$" ./...; then
    PASSED=$((PASSED + 1))
  else
    echo "=== FAILED_ISOLATED $t ==="
  fi
done

SCORE="$(awk -v p="$PASSED" -v t="$TOTAL" 'BEGIN{ printf "%.4f", p/t }')"
if [[ "$PASSED" -eq "$TOTAL" ]]; then
  echo "SCORE=1.0"
  exit 0
fi
echo "SCORE=$SCORE"
exit 1
