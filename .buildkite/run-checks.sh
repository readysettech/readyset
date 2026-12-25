#!/usr/bin/env bash
#
# Run a list of checks in one CI job, reporting every failure instead of stopping at the first.
#
# Usage: run-checks.sh 'name=command' ['name?=command' ...]
#
# Each command runs with `bash -c` in its own Buildkite log group. A name ending in `?` marks a
# soft check. Exits 1 if any hard check failed, otherwise 3 if any soft check failed, otherwise 0.
# Pipelines mark exit 3 as a soft failure.

set -uo pipefail

if [[ $# -eq 0 ]]; then
    echo "Usage: $0 'name=command' ['name?=command' ...]" >&2
    exit 2
fi

hard_failures=()
soft_failures=()

for check in "$@"; do
    name=${check%%=*}
    cmd=${check#*=}
    if [[ "$name" == "$check" || -z "$cmd" ]]; then
        echo "Malformed check (expected name=command): $check" >&2
        exit 2
    fi

    soft=0
    if [[ "$name" == *\? ]]; then
        soft=1
        name=${name%\?}
    fi

    # Start each marker on a new line; a check's output may not end with one.
    printf '\n--- :mag: %s\n' "$name"
    echo "\$ $cmd"
    if ! bash -c "$cmd"; then
        if (( soft )); then
            soft_failures+=("$name")
        else
            hard_failures+=("$name")
        fi
        # Expand this check's log group so the failure is visible.
        printf '\n^^^ +++\n'
    fi
done

if (( ${#hard_failures[@]} + ${#soft_failures[@]} == 0 )); then
    printf '\n--- All checks passed\n'
    exit 0
fi

printf '\n+++ Check summary\n'
for name in "${hard_failures[@]+"${hard_failures[@]}"}"; do
    echo "FAILED: $name"
done
for name in "${soft_failures[@]+"${soft_failures[@]}"}"; do
    echo "FAILED (soft): $name"
done

if (( ${#hard_failures[@]} > 0 )); then
    exit 1
fi
exit 3
