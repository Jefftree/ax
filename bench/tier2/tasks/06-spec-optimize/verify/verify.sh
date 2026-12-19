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
if GOTOOLCHAIN=local go test -count=1 -timeout=30s -v -run '^Test(Correctness|PerformanceTarget)$' ./...; then
  echo "SCORE=1.0"
  exit 0
else
  echo "SCORE=0.0"
  exit 1
fi
