#!/usr/bin/env bash
# Regenerate complete reference column streams over an externally managed endpoint.
# Each columns.cases line is NAME<TAB>QUERY; Cargo only reads the committed results.
set -euo pipefail
: "${REFERENCE_URL:?Set REFERENCE_URL to a dedicated reference HTTP endpoint}"
DIR="$(cd "$(dirname "$0")" && pwd)"
source "$DIR/../../../coordinator/tests/golden/reference.sh"
reference_init
trap reference_cleanup EXIT
while IFS=$'\t' read -r name query; do
    if [[ -z "$name" || "$name" == \#* ]]; then continue; fi
    for format in Native TSV; do
        suffix="$(printf '%s' "$format" | tr '[:upper:]' '[:lower:]')"
        curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$query FORMAT $format" > "$DIR/$name.$suffix.tmp"
        reference_publish "$DIR/$name.$suffix.tmp" "$DIR/$name.$suffix"
    done
done < "$DIR/columns.cases"
