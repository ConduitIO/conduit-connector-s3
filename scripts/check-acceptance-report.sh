#!/usr/bin/env bash
# Gate for the SDK acceptance report. Exit 0 only if the report exists, the run
# finished, every expected case has a result, nothing failed, and no case was
# skipped without an SDK-recognised reason. A skip by the driver or from inside
# a case still has a "result", so `complete` alone would pass it; the SDK
# records it in unexplained_skips and sets passed=false instead.
set -euo pipefail
report="${1:?usage: check-acceptance-report.sh <report.json>}"
[ -f "$report" ] || { echo "no acceptance report written"; exit 1; }
jq -e '.finished == true and .complete == true and .passed == true and .unexplained_skips == 0
  and (.expected_case_ids | length > 0)
  and ([.cases[] | select(.outcome == "passed" or (.outcome == "skipped" and (.skip_kind == "replaced" or .skip_kind == "unclaimed"))) | .id] as $ok
       | (.expected_case_ids - $ok) | length == 0)' \
  "$report" >/dev/null || {
  echo "acceptance report is not a clean pass (need finished, complete, passed, 0 unexplained skips, every expected case passed or skipped as replaced/unclaimed):"
  jq -c '{finished,complete,passed,unexplained_skips}' "$report" || true
  jq -r '.cases[] | select(.outcome != "passed" and .skip_kind != "replaced" and .skip_kind != "unclaimed") | "  \(.id)\t\(.outcome)\t\(.skip_kind // "")"' "$report" || true
  exit 1
}
jq -r '.cases[] | "\(.id)\t\(.outcome)\t\(.skip_kind // "")\t\(.reason // "")"' "$report" | sort
