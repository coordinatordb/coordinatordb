#!/usr/bin/env bash
# Shared transport and publication rules for externally generated reference files.
# Call reference_init after checking required inputs, and reference_cleanup on exit.

reference_init() {
    : "${REFERENCE_URL:?Set REFERENCE_URL to a reference HTTP endpoint}"
    REFERENCE_HELPER="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/reference.py"
    REFERENCE_URL="$(python3 "$REFERENCE_HELPER" url "$REFERENCE_URL")" || return 1
    REFERENCE_WORK="$(mktemp -d)"
    REFERENCE_FAILURE="$REFERENCE_WORK/transport-failed"
    export REFERENCE_FAILURE
    # Keep failures visible even in nested command substitutions or parallel workers.
    curl() {
        command curl "$@" || {
            if [[ "${REFERENCE_RETRYING:-0}" != 1 ]]; then
                : > "$REFERENCE_FAILURE"
            fi
            return 1
        }
    }
    export -f curl
    local ready
    ready="$(curl -fsS --connect-timeout 5 --max-time 30 -G "$REFERENCE_URL" --data-urlencode 'query=SELECT 1 FORMAT TSV')" || {
        reference_cleanup
        echo "Reference endpoint is unavailable" >&2
        return 1
    }
    if [[ "$ready" != 1 ]]; then
        reference_cleanup
        echo "Reference endpoint returned an invalid readiness response" >&2
        return 1
    fi
    local version
    version="$(curl -fsS --connect-timeout 5 --max-time 30 -G "$REFERENCE_URL" --data-urlencode 'query=SELECT version() FORMAT TSV')" || {
        reference_cleanup
        echo "Cannot read the reference catalog version" >&2
        return 1
    }
    if [[ "$version" != 26.8.34.13 ]]; then
        reference_cleanup
        echo "Reference endpoint must provide catalog version 26.8.34.13" >&2
        return 1
    fi
}

reference_cleanup() {
    [[ -z "${REFERENCE_WORK:-}" ]] || rm -rf "$REFERENCE_WORK"
}

reference_url() {
    python3 "$REFERENCE_HELPER" url "$@"
}

reference_publish() {
    if [[ -e "$REFERENCE_FAILURE" ]]; then
        echo "Reference request failed; existing fixture retained" >&2
        rm -f "$1"
        return 1
    fi
    if LC_ALL=C grep -aEi 'c[l]ick[[:space:][:punct:]]*h[o]use' "$1" >/dev/null; then
        echo "Reference output contains excluded product wording; existing fixture retained" >&2
        rm -f "$1"
        return 1
    fi
    mv "$1" "$2"
}
