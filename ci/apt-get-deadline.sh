#!/usr/bin/env bash
# Runs `sudo apt-get "$@"` with a deadline.
#
# apt-get has no overall time limit. When a mirror accepts a request and then sends nothing
# more, or only a trickle, apt-get waits for as long as the job lasts: CI jobs sat in
# `apt-get update` for 79 and 90 minutes until their own timeouts cancelled them.
#
# An attempt that reaches the deadline is stopped and repeated, three attempts in all. Any
# other outcome returns at once with apt-get's exit code, so callers keep their own error
# handling. The deadline is 120 seconds for `update` and 600 for every other command; both
# normally finish in under 30.
set -u

deadline=600
if [ "${1:-}" = "update" ]; then
  deadline=120
fi
deadline="${APT_GET_DEADLINE_SECONDS:-$deadline}"

rc=0
for attempt in 1 2 3; do
  rc=0
  sudo timeout --kill-after=10 "$deadline" apt-get "$@" || rc=$?
  # 124: timeout stopped apt-get with TERM. 137: apt-get ignored TERM and got KILL.
  if [ "$rc" -ne 124 ] && [ "$rc" -ne 137 ]; then
    exit "$rc"
  fi
  echo "##vso[task.logissue type=warning]apt-get ${1:-} did not finish in $deadline seconds (attempt $attempt of 3)"
done
exit "$rc"
