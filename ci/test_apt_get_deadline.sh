#!/usr/bin/env bash
# Checks ci/apt-get-deadline.sh against a fake sudo and a fake apt-get placed first on PATH.
# The fake apt-get reads its behaviour for each call from a file: "hang" sleeps past the
# deadline, a number exits with that code.
set -eu

here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cat > "$work/sudo" <<'EOF'
#!/usr/bin/env bash
exec "$@"
EOF
cat > "$work/apt-get" <<'EOF'
#!/usr/bin/env bash
n=$(( $(cat "$FAKE_DIR/calls") + 1 ))
echo "$n" > "$FAKE_DIR/calls"
echo "$*" >> "$FAKE_DIR/args"
action="$(sed -n "${n}p" "$FAKE_DIR/plan")"
if [ "$action" = "hang" ]; then
  sleep 30
fi
exit "${action:-0}"
EOF
chmod +x "$work/sudo" "$work/apt-get"

# run <expected exit code> <expected number of apt-get calls> <plan lines...> -- <apt-get arguments...>
run() {
  local want_rc=$1 want_calls=$2
  shift 2
  : > "$work/plan"
  : > "$work/args"
  echo 0 > "$work/calls"
  while [ "$1" != "--" ]; do
    echo "$1" >> "$work/plan"
    shift
  done
  shift
  local rc=0
  FAKE_DIR="$work" PATH="$work:$PATH" APT_GET_DEADLINE_SECONDS=1 \
    bash "$here/apt-get-deadline.sh" "$@" > "$work/out" 2>&1 || rc=$?
  if [ "$rc" -ne "$want_rc" ] || [ "$(cat "$work/calls")" -ne "$want_calls" ]; then
    echo "FAILED: apt-get $* with plan [$(tr '\n' ' ' < "$work/plan")]: exit code $rc, $(cat "$work/calls") calls; expected $want_rc and $want_calls"
    cat "$work/out"
    exit 1
  fi
}

run 0 1 0 -- update                                # success: one call
run 100 1 100 -- update                            # apt's own failure: returned at once, no retry
run 0 2 hang 0 -- update                           # one hang, then success
run 0 3 hang hang 0 -- install -y cmake nasm       # two hangs, then success
run 124 3 hang hang hang -- update                 # three hangs: gives up with timeout's code
grep -q "did not finish in 1 seconds (attempt 3 of 3)" "$work/out"

run 0 1 0 -- install -y cmake nasm                 # the arguments reach apt-get unchanged
[ "$(cat "$work/args")" = "install -y cmake nasm" ]

echo "apt-get-deadline.sh: all checks passed"
