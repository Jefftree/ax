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

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_JSON=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out)
      OUT_JSON="$2"
      shift 2
      ;;
    *)
      echo "usage: $0 [--out path.json]" >&2
      exit 2
      ;;
  esac
done

TMP_JSON="$(mktemp)"
TMP_LOG="$(mktemp)"
trap 'rm -f "$TMP_JSON" "$TMP_LOG"' EXIT

cd "$ROOT_DIR"
set +e
TIER0_JSON_OUT="$TMP_JSON" go test -race -count=1 -timeout=60s -v ./bench/tier0/... >"$TMP_LOG" 2>&1
STATUS=$?
set -e

if [[ -n "$OUT_JSON" && -s "$TMP_JSON" ]]; then
  cp "$TMP_JSON" "$OUT_JSON"
fi

if [[ -s "$TMP_JSON" ]]; then
  cat "$TMP_JSON"
  echo
fi

SUMMARY="$(grep 'TIER0_SUMMARY' "$TMP_LOG" | tail -n1 | sed 's/^.*TIER0_SUMMARY /TIER0_SUMMARY /' || true)"
if [[ -n "$SUMMARY" ]]; then
  echo "$SUMMARY"
fi

if [[ $STATUS -ne 0 ]]; then
  echo "--- tier0 failure log ---" >&2
  cat "$TMP_LOG" >&2
  exit "$STATUS"
fi
