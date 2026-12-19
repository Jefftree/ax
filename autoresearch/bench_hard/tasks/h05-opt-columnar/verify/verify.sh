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

if ! GOTOOLCHAIN=local go test -race -count=1 -v -timeout 45s -run '^TestCorrectness$' ./...; then
  echo "SCORE=0.0"
  exit 1
fi

set +e
GOMAXPROCS=4 GOTOOLCHAIN=local go test -count=1 -v -timeout 45s -run '^TestPerformanceTarget$' ./... | tee "$OUT"
RC="${PIPESTATUS[0]}"
set -e

PERF_MS="$(sed -n 's/^PERF_MS=\([0-9.]*\).*/\1/p' "$OUT" | tail -n1)"
if [[ -z "$PERF_MS" ]]; then
  echo "SCORE=0.2000"
  exit 1
fi

if [[ "$RC" -eq 0 ]]; then
  echo "SCORE=1.0"
  exit 0
fi

# Smooth partial credit: 0.20 at >= 1850 ms up to 0.95 at 35 ms (log scale).
SCORE="$(awk -v ms="$PERF_MS" 'BEGIN{
  base=1850.0; target=35.0;
  if (ms >= base) { printf "0.2000"; exit }
  if (ms <= target) { printf "0.9500"; exit }
  frac = (log(base) - log(ms)) / (log(base) - log(target));
  printf "%.4f", 0.20 + 0.75 * frac;
}')"
echo "SCORE=$SCORE"
exit 1
