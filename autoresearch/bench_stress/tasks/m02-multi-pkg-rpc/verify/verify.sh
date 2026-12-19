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

TASK_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
VERIFY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TOTAL_TESTS=8

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

cp -r "$TASK_DIR"/. "$TMP"/
rm -rf "$TMP/verify"
mkdir -p "$TMP/verify_suite"
cp "$VERIFY_DIR"/*_verify_test.go "$TMP/verify_suite"/

cd "$TMP"
JSON_OUT="$TMP/gotest.json"
set +e
GOTOOLCHAIN=local go test -json -race -count=1 -timeout=45s ./verify_suite/... >"$JSON_OUT" 2>&1
RC=$?
set -e

python3 - "$JSON_OUT" "$RC" "$TOTAL_TESTS" <<'PY'
import json
import sys

path, rc_str, total_str = sys.argv[1], sys.argv[2], sys.argv[3]
rc = int(rc_str)
total = int(total_str)

passed = set()
failed = set()
race_detected = False

with open(path, "r", encoding="utf-8", errors="replace") as f:
    for raw in f:
        line = raw.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            sys.stdout.write(raw)
            if "DATA RACE" in raw:
                race_detected = True
            continue
        out = ev.get("Output", "")
        if out:
            sys.stdout.write(out)
            if "DATA RACE" in out:
                race_detected = True
        test = ev.get("Test", "")
        action = ev.get("Action", "")
        if test and "/" not in test:
            if action == "pass":
                passed.add(test)
            elif action == "fail":
                failed.add(test)

clean_passed = len(passed - failed)
if race_detected and clean_passed == total:
    clean_passed = max(0, total - 1)
if rc != 0 and clean_passed >= total:
    clean_passed = max(0, total - 1)

if clean_passed == 0:
    score_str = "0.0"
elif clean_passed == total and rc == 0 and not race_detected:
    score_str = "1.0"
else:
    score_str = f"{clean_passed / total:.3f}"

print(f"PASSED={clean_passed}/{total}")
print(f"SCORE={score_str}")
sys.exit(0 if (rc == 0 and clean_passed == total and not race_detected) else 1)
PY
