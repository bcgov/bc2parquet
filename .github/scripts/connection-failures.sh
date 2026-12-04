#!/usr/bin/env bash
# Collect the retried requests in a replicate.py log: connections refused, reset or
# timed out, and 429/5xx responses, as logged by bcdata (WFS and catalogue requests)
# and filesource.py (file sources). Connections from GitHub-hosted runners to BC
# government servers are at times blocked for minutes (bcdata_py #264); this keeps a
# record, to show how often, to which hosts, and whether blocks follow runner IPs.
#
# Writes a count per host and kind of failure to the step summary, and, if any
# request was retried, connection-failures.txt (the run, the runner's IP and the log
# lines) for upload as an artifact.
#
#   connection-failures.sh <log file>
set -euo pipefail

log="$1"
out=connection-failures.txt
lines="$(grep -E ':(WARNING|ERROR):.*(retrying|Request to DataBC failed)' "$log" || true)"
if [ -z "$lines" ]; then
  echo "No retried requests." >> "$GITHUB_STEP_SUMMARY"
  exit 0
fi

ip="$(curl -sS --max-time 20 https://api.ipify.org 2>/dev/null || echo unknown)"
{
  echo "run ${GITHUB_RUN_ID} attempt ${GITHUB_RUN_ATTEMPT}, job ${GITHUB_JOB}, runner IP ${ip}"
  echo "$lines"
} > "$out"

# "<host> <kind of failure>" for each line
counts="$(echo "$lines" | while IFS= read -r line; do
  host="$(grep -oE "(https?://|host=\\\\?')[A-Za-z0-9.-]+" <<< "$line" | head -1 \
    | sed -E "s#^(https?://|host=\\\\?')##")"
  kind="$(grep -oE "Connection refused|Connection reset|timed out|Remote end closed|Path does not exist|Name or service not known|Network is unreachable|HTTP error: [0-9]+" <<< "$line" | head -1)"
  # bcdata's HTTP errors don't name the host: its logger does (bcdata.wfs, bcdata.bcdc)
  [ -n "$host" ] || host="$(grep -oE ':(WARNING|ERROR):[A-Za-z0-9_.]+' <<< "$line" | cut -d: -f3)"
  echo "${host:-unknown} | ${kind:-other}"
done | sort | uniq -c | sort -rn)"

{
  echo "### Retried requests (runner IP ${ip})"
  echo ""
  echo "| Requests | Host | Failure |"
  echo "|---|---|---|"
  echo "$counts" | sed -E 's/^ *([0-9]+) (.*)$/| \1 | \2 |/'
} >> "$GITHUB_STEP_SUMMARY"
echo "::warning::$(echo "$lines" | wc -l) request(s) retried, from runner IP ${ip}: see the job summary"
