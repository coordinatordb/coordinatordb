#!/usr/bin/env bash
#
# Regenerates the golden files of coordinator-fileformat from an external reference
# server. Cargo never runs this script: the generated `*.tsv` files are committed and
# the tests read them with `include_str!`, so the test suite needs no reference service.
#
# Every `NAME.cases` file in this directory holds one case per line; a line starting
# with `#` and an empty line are skipped. The mode of a file is chosen by its name
# (see `run_mode` below), and its result goes to `NAME.tsv` as `case<TAB>result`:
#
# - `types` — a case is a type; the result is the hex of its binary encoding, as
#   `RowBinaryWithNamesAndTypes` writes it with
#   `output_format_binary_encode_types_in_binary_format = 1`.
# - `values` — a case is `TYPE<TAB>EXPR`, where TYPE is a type or a chain `T1>T2`; the
#   result is the TSV text of `[CAST(EXPR AS T1)]` and the hex of the `RowBinary`
#   encoding of that value cast to T2 (T1 when there is no chain).
#
# A case the reference rejects gets `!ERROR_NAME`; the tests fail on it, so every case
# must be valid.
#
# Usage: crates/coordinator-fileformat/tests/golden/gen.sh [NAME ...]
#   With no arguments every `.cases` file is regenerated.
#
# Requires Python 3, curl, xxd, and an externally managed REFERENCE_URL endpoint.

set -euo pipefail

: "${REFERENCE_URL:?Set REFERENCE_URL to a dedicated reference HTTP endpoint}"
DIR="$(cd "$(dirname "$0")" && pwd)"
source "$DIR/../../../coordinator/tests/golden/reference.sh"
reference_init
trap reference_cleanup EXIT
URL="$(reference_url "$REFERENCE_URL" print_pretty_type_names=0 default_format=TSV allow_suspicious_low_cardinality_types=1)"

# Run the query `$1` with the `{t:String}` parameter bound to `$2` and print the raw
# response.
query() {
    curl -sS -G "$URL" --data-urlencode "param_t=$2" --data-urlencode "query=$1"
}

# Print `!NAME` for the error response `$1` and return 0, or return 1 when it is no error.
print_error() {
    if [[ "$1" == Code:* ]]; then
        # The name is the last `(NAME)` before the server version; a message may span lines.
        printf '!%s\n' "$(printf '%s' "$1" | tr '\n' ' ' | LC_ALL=C sed -E 's/^.*\(([A-Z_0-9]+)\)( \(version .*\))?[[:space:]]*$/\1/')"
        return 0
    fi
    return 1
}

# The hex of the binary encoding of the type `$1`: the header of a one-column
# `RowBinaryWithNamesAndTypes` result is the column count 1, the name `x`, and the type.
binary_type() {
    local hex
    hex="$(query "SELECT defaultValueOfTypeName({t:String}) AS x LIMIT 0 FORMAT RowBinaryWithNamesAndTypes SETTINGS output_format_binary_encode_types_in_binary_format = 1" "$1" | xxd -p | tr -d '\n')"
    if [[ "$hex" != 010178* ]]; then
        print_error "$(printf '%s' "$hex" | xxd -r -p)" || printf '!UNEXPECTED_HEADER\n'
        return
    fi
    printf '%s\n' "${hex#010178}"
}

# The text and the `RowBinary` hex of the value `$2` of the type or chain `$1`.
row_binary() {
    local first="${1%%>*}" last="${1##*>}" body
    body="$(query "SELECT [a], hex(formatRow('RowBinary', CAST(a AS $last))) FROM (SELECT CAST($2 AS $first) AS a)" "")"
    print_error "$body" || printf '%s\n' "$body"
}

# Dispatch one case line by the mode of its file.
run_mode() {
    local mode="$1" line="$2"
    case "$mode" in
        types) binary_type "$line" ;;
        values) row_binary "${line%%$'\t'*}" "${line#*$'\t'}" ;;
        *) echo "unknown golden mode: $mode" >&2; exit 1 ;;
    esac
}

names=("$@")
if [[ ${#names[@]} -eq 0 ]]; then
    names=()
    for file in "$DIR"/*.cases; do names+=("$(basename "$file" .cases)"); done
fi

for name in "${names[@]}"; do
    out="$DIR/$name.tsv"
    : > "$out.tmp"
    while IFS= read -r line || [[ -n "$line" ]]; do
        if [[ -z "$line" || "$line" == \#* ]]; then continue; fi
        printf '%s\t%s\n' "$line" "$(run_mode "$name" "$line")" >> "$out.tmp"
    done < "$DIR/$name.cases"

    reference_publish "$out.tmp" "$out"
    echo "wrote $out ($(wc -l < "$out" | tr -d ' ') cases)"
done
