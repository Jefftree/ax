#!/usr/bin/env bash
set -euo pipefail
TASK_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
VERIFY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP="$(mktemp -d)"
OUT="$(mktemp)"
trap 'rm -rf "$TMP" "$OUT"' EXIT
cp -r "$TASK_DIR"/. "$TMP"/
rm -rf "$TMP/verify"
cp "$VERIFY_DIR"/*_verify_test.go "$TMP"/
cd "$TMP"

TESTS='^(TestFrameEncodeDecodeAndMaxSize|TestHPACKStaticDynamicEvictionAndSensitive|TestFlowWindowBounds|TestStreamStateMachine|TestPingAndSettingsAck|TestMultiplexedConcurrentStreams|TestFlowControlBackpressureAndRelease|TestFragmentedHeadersContinuation|TestStreamResetAndGoAway|TestInvalidContinuationTriggersGoAway)$'
TOTAL=10
set +e
GOTOOLCHAIN=local go test -race -count=1 -v -timeout 45s -run "$TESTS" ./... | tee "$OUT"
RC="${PIPESTATUS[0]}"
set -e

PASSED="$(grep -c '^--- PASS: Test' "$OUT" || true)"
SCORE="$(awk -v p="$PASSED" -v t="$TOTAL" 'BEGIN{ printf "%.4f", (p>t?t:p)/t }')"
if [[ "$RC" -eq 0 && "$PASSED" -eq "$TOTAL" ]]; then
  echo "SCORE=1.0"
  exit 0
fi
if [[ "$SCORE" == "1.0000" ]]; then
  SCORE="0.9000"
fi
echo "SCORE=$SCORE"
exit 1
