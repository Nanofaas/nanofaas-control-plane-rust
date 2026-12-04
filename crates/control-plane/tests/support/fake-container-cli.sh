#!/bin/sh
# Immutable Docker-compatible fake CLI for the private adapter fixtures.
# Each test directory symlinks this file as fake-docker and supplies
# stdout-N, stderr-N and exit-N data files. This script is never opened for
# writing by the tests, avoiding Linux ETXTBSY during parallel test spawning.
dir=${0%/*}
log="$dir/argv.log"
counter="$dir/counter"

{
  for arg in "$@"; do printf '%s\037' "$arg"; done
  printf '\n'
} >> "$log"

n=$(cat "$counter" 2>/dev/null || echo 0)
n=$((n + 1))
printf '%s' "$n" > "$counter"

status=$(cat "$dir/exit-$n" 2>/dev/null || echo 99)
cat "$dir/stdout-$n" 2>/dev/null
cat "$dir/stderr-$n" >&2 2>/dev/null
exit "$status"
