#!/bin/sh
# An unused provider may be probed at startup, but must never receive work.
if [ "$#" -eq 1 ] && [ "$1" = version ]; then
    exit 0
fi
printf '%s\n' 'Unexpected Docker command in a fixture with no managed workloads' >&2
exit 2
