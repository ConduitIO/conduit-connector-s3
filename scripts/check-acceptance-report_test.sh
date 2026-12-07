#!/usr/bin/env bash
# Tests check-acceptance-report.sh against fixture reports. The gate must fail
# on every report below except "clean".
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
check="$here/check-acceptance-report.sh"
d="$(mktemp -d)"; trap 'rm -rf "$d"' EXIT
fail=0
# clean: SRC-03 passed, SRC-04 skipped as unclaimed.
clean='{"finished":true,"complete":true,"passed":true,"unexplained_skips":0,"expected_case_ids":["SRC-03","SRC-04","CORE-09"],"cases":[{"id":"SRC-03","outcome":"passed"},{"id":"SRC-04","outcome":"skipped","skip_kind":"unclaimed"},{"id":"CORE-09","outcome":"skipped","skip_kind":"replaced"}]}'
echo "$clean" > "$d/clean.json"
echo "${clean/'"finished":true'/'"finished":false'}" > "$d/unfinished.json"
echo "${clean/'"complete":true'/'"complete":false'}" > "$d/incomplete.json"
echo "${clean/'"passed":true'/'"passed":false'}" > "$d/notpassed.json"
echo '{"finished":true,"complete":true,"passed":false,"unexplained_skips":1,"cases":[{"id":"SRC-03","outcome":"skipped","skip_kind":"in_case"}]}' > "$d/skip-in-case.json"
echo '{"finished":true,"complete":true,"passed":false,"unexplained_skips":1,"cases":[{"id":"SRC-03","outcome":"skipped","skip_kind":"driver"}]}' > "$d/skip-driver.json"
# A report whose summary fields lie but whose case list shows a required skip.
echo '{"finished":true,"complete":true,"passed":true,"unexplained_skips":0,"cases":[{"id":"SRC-03","outcome":"skipped","skip_kind":"driver"}]}' > "$d/skip-hidden.json"
# summary says passed, but one case failed.
echo "${clean/'{"id":"SRC-03","outcome":"passed"}'/'{"id":"SRC-03","outcome":"failed"}'}" > "$d/case-failed.json"
# summary says passed, case list empty.
echo '{"finished":true,"complete":true,"passed":true,"unexplained_skips":0,"expected_case_ids":["SRC-03"],"cases":[]}' > "$d/no-cases.json"
# summary says passed, an expected case has no result.
echo "${clean/'"CORE-09"]'/'"CORE-09","DST-01"]'}" > "$d/missing-expected.json"
# no expected ids at all.
echo '{"finished":true,"complete":true,"passed":true,"unexplained_skips":0,"cases":[{"id":"SRC-03","outcome":"passed"}]}' > "$d/no-expected.json"
# a duplicate SRC-03 entry that failed.
echo "${clean/'{"id":"SRC-04"'/'{"id":"SRC-03","outcome":"failed"},{"id":"SRC-04"'}" > "$d/dup-failed.json"
# an unlisted SRC-99 that failed, and one skipped in_case.
echo "${clean/'{"id":"SRC-04"'/'{"id":"SRC-99","outcome":"failed"},{"id":"SRC-04"'}" > "$d/extra-failed.json"
echo "${clean/'{"id":"SRC-04"'/'{"id":"SRC-99","outcome":"skipped","skip_kind":"in_case"},{"id":"SRC-04"'}" > "$d/extra-skip.json"
# an unlisted SRC-99 that passed: still not the expected set.
echo "${clean/'{"id":"SRC-04"'/'{"id":"SRC-99","outcome":"passed"},{"id":"SRC-04"'}" > "$d/extra-passed.json"
expect() { # expect <0|1> <file>
  "$check" "$2" >/dev/null 2>&1; rc=$?
  if [ "$rc" -ne "$1" ]; then echo "FAIL: $(basename "$2") exit $rc, want $1"; fail=1; else echo "ok: $(basename "$2")"; fi
}
expect 0 "$d/clean.json"
for f in unfinished incomplete notpassed skip-in-case skip-driver skip-hidden case-failed no-cases missing-expected no-expected dup-failed extra-failed extra-skip extra-passed; do expect 1 "$d/$f.json"; done
expect 1 "$d/missing.json"
exit $fail
