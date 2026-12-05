#!/usr/bin/env bash
#
# Regenerates the golden files of coordinator-types from an external reference
# server. Cargo never runs this script: the generated `*.tsv` files are committed and
# the tests read them with `include_str!`, so the test suite needs no reference service.
#
# Every `NAME.cases` file in this directory holds one case per line; a line starting
# with `#` and an empty line are skipped. The mode of a file is chosen by its name
# (see `run_mode` below), and its result goes to `NAME.tsv` as
# `case<TAB>result`, where `result` is the reference's TabSeparated output (TSV
# escapes, columns joined by tabs) or `!ERROR_NAME` when the query fails.
#
# Usage: crates/coordinator-types/tests/golden/gen.sh [NAME | PATH.cases ...]
#   A NAME is a `.cases` file of this directory; a PATH may name one in another
#   crate's golden directory. With no arguments every `.cases` file of this directory
#   and of the directories in `GOLDEN_DIRS` is regenerated.
#
# Requires Python 3, curl, and a dedicated REFERENCE_URL endpoint. Provision its user-files
# directory externally and pass the shared directory as REFERENCE_USER_FILES.

set -euo pipefail

# Use a dedicated reference endpoint: SQL fixtures create and drop test objects.
: "${REFERENCE_URL:?Set REFERENCE_URL to a dedicated reference HTTP endpoint}"
: "${REFERENCE_USER_FILES:?Set REFERENCE_USER_FILES to the externally provisioned user-files directory}"
[[ -r "$REFERENCE_USER_FILES/a.csv" ]] || { echo "REFERENCE_USER_FILES must contain a.csv" >&2; exit 1; }
DIR="$(cd "$(dirname "$0")" && pwd)"
source "$DIR/../../../coordinator/tests/golden/reference.sh"
reference_init
trap reference_cleanup EXIT
# The other crates whose golden files this script writes, relative to this directory.
GOLDEN_DIRS=(
    "$DIR/../../../coordinator-functions/tests/golden"
    "$DIR/../../../coordinator/tests/golden"
    "$DIR/../../../coordinator-collation/tests/golden"
    "$DIR/../../../coordinator-sql/tests/golden"
)
# The words the `collations` cases sort, one per line, TSV-escaped.
COLLATION_CORPUS="$DIR/../../../coordinator-collation/tests/golden/corpus.txt"
# The strings the `collations_stress` cases sort: deterministic random text over the code
# points the collation treats specially, one per line, TSV-escaped.
COLLATION_STRESS="$DIR/../../../coordinator-collation/tests/golden/stress.txt"
SESSION="golden$$"

# Queries that keep state between them run in one session; the stateless ones, which
# may run in parallel, in none.
BASE_URL="$(reference_url "$REFERENCE_URL" print_pretty_type_names=0 default_format=TSV)"
URL="$BASE_URL&session_id=$SESSION"
export BASE_URL

# Translate native statement spellings to reference spellings for the reference server.
reference_sql() {
    printf '%s' "$1" | sed -e 's/^CHANGE TABLE /ALTER TABLE /' -e 's/^change table /alter table /'
}

# Run one query in the shared session and print its result as one line (see
# `print_result`).
query() {
    print_result "$(curl -sS "$URL" --data-binary "$(reference_sql "$1")" || true)"
}

# Like `query`, with the `{t:String}` parameter of the query `$1` bound to `$2`, a
# TSV-escaped text: the engine unescapes a parameter value as a TabSeparated field, so
# the text of a case passes through as it is written.
query_text() {
    local body attempt success=0
    # Thousands of parallel requests can run out of local ports for a moment; a request
    # that never reached the server is sent again.
    for attempt in 1 2 3 4 5; do
        if body="$(REFERENCE_RETRYING=1 curl -sS --connect-timeout 5 -G "$BASE_URL" --data-urlencode "param_t=$2" --data-urlencode "query=$(reference_sql "$1")")"; then
            success=1
            break
        fi
        sleep "$attempt"
    done
    if [[ "$success" != 1 ]]; then
        : > "$REFERENCE_FAILURE"
        return 1
    fi
    print_result "$body"
}

# Print the response `$1` as one line: the TSV output, or `!NAME` for an error.
print_result() {
    local body="$1"
    if [[ "$body" == Code:* ]]; then
        # The name is the last `(NAME)` before the server version; a message may span lines.
        printf '!%s\n' "$(printf '%s' "$body" | tr '\n' ' ' | LC_ALL=C sed -E 's/^.*\(([A-Z_0-9]+)\)( \(version .*\))?[[:space:]]*$/\1/')"
    else
        # A multi-line result is joined with a literal `\n` so a case stays on one line.
        printf '%s' "$body" | awk 'BEGIN { ORS = "" } NR > 1 { print "\\n" } { print }'
        printf '\n'
    fi
}

# Quote `$1` as the body of an SQL string literal.
sql_string() {
    printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e "s/'/\\\\'/g"
}

# The canonical name the data type factory gives the type `$1`, or its error. This is
# the parse alone: the checks a column adds (suspicious LowCardinality, similar Variant
# members, `Nothing` in a table) are the `columns` mode. `Nothing` has no default value,
# so its NOT_IMPLEMENTED error means the name parsed.
type_name() {
    local out
    out="$(query "SELECT toTypeName(defaultValueOfTypeName('$(sql_string "$1")'))")"
    if [[ "$out" == '!NOT_IMPLEMENTED' ]]; then out='Nothing'; fi
    printf '%s\n' "$out"
}

# The type a column of type `$1` gets in a table, or the error CREATE TABLE raises.
column_type() {
    query "DROP TABLE IF EXISTS golden_t" >/dev/null
    local created
    created="$(query "CREATE TABLE golden_t (c $1) ENGINE = Memory")"
    if [[ "$created" == !* ]]; then printf '%s\n' "$created"; return; fi
    query "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 'golden_t'"
    query "DROP TABLE golden_t" >/dev/null
}

# A non-constant value of type `$1`: the type's default value, materialized so no
# function sees a constant argument.
value_of() {
    printf "materialize(defaultValueOfTypeName('%s'))" "$(sql_string "$1")"
}

# The least supertype of the types `$1` and `$2`: the element type of the array
# literal `[a, b]`, first with `use_variant_as_common_type = 1` (the default), then
# with it off (the strict supertype), as two tab-separated results.
supertype() {
    local sql="SELECT toTypeName([$(value_of "$1"), $(value_of "$2")])"
    printf '%s\t%s\n' "$(strip_array "$(query "$sql")")" \
        "$(strip_array "$(query "$sql SETTINGS use_variant_as_common_type = 0")")"
}

# `Array(T)` -> `T`; an error passes through.
strip_array() {
    if [[ "$1" == !* ]]; then printf '%s' "$1"; else printf '%s' "$1" | sed -E 's/^Array\((.*)\)$/\1/'; fi
}

# The result type of the function `$1` applied to values of the types in the
# remaining arguments.
result_type() {
    local fn="$1"; shift
    local args="" t out
    for t in "$@"; do args="${args:+$args, }$(value_of "$t")"; done
    out="$(query "SELECT toTypeName($fn($args))")"
    # arrayJoin expands the default empty array to no rows. Keep its expression type
    # check in the suite without mistaking that empty result for a scalar type name.
    if [[ "$fn" == arrayJoin && -z "$out" ]]; then out='SET_RETURNING'; fi
    printf '%s\n' "$out"
}

# The text `$2` (TSV-escaped) read as the type `$1` by `CAST(String AS T)`.
cast_text() {
    query_text "SELECT CAST(materialize({t:String}) AS $1)" "$2"
}

# The member a `Variant` type `$1` reads the text `$2` as, and the value, as two
# tab-separated results.
variant_cast() {
    query_text "SELECT variantType(v), v FROM (SELECT CAST(materialize({t:String}) AS $1) AS v)" "$2"
}

# The source value of a conversion as an SQL expression: the text `$2` (bound as
# `{t:String}`) read as the first type of the chain `$1` (`T1>T2>...`) and cast along
# the rest of it. The text `\N` is NULL of the first type. The value is a column, unless
# the chain starts with `=`: then it is a constant (`toDecimal32(x, 2)` needs one).
source_value() {
    local chain="$1" expr rest open="materialize(" close=")"
    if [[ "$chain" == =* ]]; then
        chain="${chain#=}" open="" close=""
    fi
    if [[ "$2" == '\N' ]]; then
        expr="${open}CAST(NULL AS ${chain%%>*})${close}"
    else
        expr="CAST(${open}{t:String}${close} AS ${chain%%>*})"
    fi
    rest="$chain"
    while [[ "$rest" == *'>'* ]]; do
        rest="${rest#*>}"
        expr="CAST($expr AS ${rest%%>*})"
    done
    printf '%s' "$expr"
}

# The order `ORDER BY` gives the values of the array text `$2` read as `Array(T1)` for
# the first type of the chain `$1` (`T1>T2>...`) and cast to `Array(T2)` and so on, for
# `ASC`, `DESC`, `ASC NULLS FIRST`, and `DESC NULLS FIRST`, as four tab-separated
# results. Each result lists the 1-based positions of the values in sorted order, ties
# broken by position, so the answer is exact.
ordering() {
    local chain="$1" text="$2" direction results=()
    local expr="CAST(materialize({t:String}) AS Array(${chain%%>*}))" rest="$chain"
    while [[ "$rest" == *'>'* ]]; do
        rest="${rest#*>}"
        expr="CAST($expr AS Array(${rest%%>*}))"
    done
    local values="SELECT $expr AS a"
    for direction in 'ASC' 'DESC' 'ASC NULLS FIRST' 'DESC NULLS FIRST'; do
        results+=("$(query_text "SELECT i FROM ($values) ARRAY JOIN arrayEnumerate(a) AS i
            ORDER BY a[i] $direction, i SETTINGS allow_suspicious_types_in_order_by = 1" "$text")")
    done
    local IFS=$'\t'
    printf '%s\n' "${results[*]}"
}

# One conversion case `$1`: `INDEX<TAB>CHAIN<TAB>TEXT<TAB>TARGET`. Prints the index, the
# case, and the results of CAST, accurateCast, accurateCastOrNull, and
# accurateCastOrDefault, tab-separated.
conversion() {
    local index="${1%%$'\t'*}" rest="${1#*$'\t'}"
    local chain="${rest%%$'\t'*}"; rest="${rest#*$'\t'}"
    local text="${rest%%$'\t'*}" target="${rest#*$'\t'}"
    local value target_name
    value="$(source_value "$chain" "$text")"
    target_name="$(sql_string "$target")"
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$index" "$chain" "$text" "$target" \
        "$(query_text "SELECT CAST($value AS $target)" "$text")" \
        "$(query_text "SELECT accurateCast($value, '$target_name')" "$text")" \
        "$(query_text "SELECT accurateCastOrNull($value, '$target_name')" "$text")" \
        "$(query_text "SELECT accurateCastOrDefault($value, '$target_name')" "$text")"
}
export -f source_value conversion query_text print_result sql_string reference_sql

# The `conversions` file: every `from` line crossed with every `to` line, run in
# parallel and written back in the order of the cross product.
run_conversions() {
    local cases="$1" out="$2" line index=0
    local froms=() tos=()
    while IFS= read -r line || [[ -n "$line" ]]; do
        case "$line" in
            from$'\t'*) froms+=("${line#from$'\t'}") ;;
            to$'\t'*) tos+=("${line#to$'\t'}") ;;
        esac
    done < "$cases"
    local from to
    for from in "${froms[@]}"; do
        for to in "${tos[@]}"; do
            index=$((index + 1))
            printf '%s\t%s\t%s\0' "$index" "$from" "$to"
        done
    done | xargs -0 -P 12 -n 1 bash -c 'conversion "$1"' _ | sort -t$'\t' -k1,1n | cut -f2- > "$out"
}

# One `operators`, `comparisons`, or `values` case: the function `$1` over the remaining arguments, pairs of a type
# chain (see `source_value`) and a text read as it. Prints the result type and the
# value as two tab-separated results; a value whose type is a string type is printed as
# the hex of its bytes, so a case's output stays text.
operator_case() {
    local fn="$1" args="" i=0 expr
    local params=()
    shift
    while [[ $# -ge 2 ]]; do
        i=$((i + 1))
        expr="$(source_value "$1" "$2" | sed "s/{t:String}/{p$i:String}/g")"
        args="${args:+$args, }$expr"
        params+=(--data-urlencode "param_p$i=$2")
        shift 2
    done
    local sql="SELECT toTypeName(r), if(toTypeName(r) LIKE '%String%', hex(toString(r)), toString(r)) FROM (SELECT $fn($args) AS r)"
    print_result "$(curl -sS -G "$BASE_URL" ${params[@]+"${params[@]}"} --data-urlencode "query=$sql")"
}

# One `operators`, `comparisons`, or `values` line, split at every tab: unlike the
# word splitting of the other modes, an empty field (the empty string as an argument's
# text) is kept.
operator_case_line() {
    local rest="$1" fields=()
    while [[ "$rest" == *$'\t'* ]]; do
        fields+=("${rest%%$'\t'*}")
        rest="${rest#*$'\t'}"
    done
    fields+=("$rest")
    operator_case "${fields[@]}"
}

# One line of the `type_inference` file: `setup<TAB>SQL` runs the statement and prints
# its result (empty on success); any other line is a query, printed as `query`
# prints it. Both run in the shared session, so the tables a setup line creates stay
# for the queries after it. An outer join NULL-extends the columns of its missing side
# (`join_use_nulls = 1`) and a table without an ENGINE clause is a Memory table, as in
# the engine under test.
type_inference() {
    local sql="$1"
    if [[ "$sql" == setup$'\t'* ]]; then sql="${sql#setup$'\t'}"; fi
    print_result "$(curl -sS "$URL&join_use_nulls=1&default_table_engine=Memory" --data-binary "$(reference_sql "$sql")" || true)"
}

# One `families` case. The line `system.data_type_families` prints the name of every
# family and alias, sorted and joined by `,`. Any other line is `TYPE<TAB>INSERT` or
# `TYPE<TAB>INSERT<TAB>READ`: a table with the one column `c TYPE`, the rest of an
# `INSERT INTO golden_f` statement, and the expression the row is read back with
# (`CAST(c AS String)` when there is none). Prints `toTypeName(c)` and the value read,
# tab-separated, or the error of the first statement that fails. The experimental
# types are enabled.
family() {
    if [[ "$1" == system.data_type_families ]]; then
        query "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.data_type_families ORDER BY name)"
        return
    fi
    local type="${1%%$'\t'*}" rest="${1#*$'\t'}" insert read="CAST(c AS String)" out sql
    insert="${rest%%$'\t'*}"
    if [[ "$rest" == *$'\t'* ]]; then read="${rest#*$'\t'}"; fi
    local url="$URL&allow_experimental_qbit_type=1&enable_time_time64_type=1"
    curl -sS "$url" --data-binary "DROP TABLE IF EXISTS golden_f" >/dev/null
    for sql in "CREATE TABLE golden_f (c $type) ENGINE = Memory" "INSERT INTO golden_f $insert"; do
        out="$(curl -sS "$url" --data-binary "$(reference_sql "$sql")" || true)"
        if [[ "$out" == Code:* ]]; then print_result "$out"; return; fi
    done
    print_result "$(curl -sS "$url" --data-binary "SELECT toTypeName(c), $read FROM golden_f" || true)"
    curl -sS "$url" --data-binary "DROP TABLE golden_f" >/dev/null
}

# One `collations` case: the collation name `$1`. Prints the 1-based positions of the
# words of the corpus file `$2` in the order `ORDER BY w COLLATE '$1'` gives them, ties
# broken by position, joined by `,`; or the error.
collation() {
    local words
    words="$(cat "$2")"
    # The lines become one TSV-escaped text, which the server unescapes into the words
    # joined by newlines.
    words="${words//$'\n'/\\n}"
    query_text "SELECT arrayStringConcat(groupArray(toString(i)), ',') FROM (
        SELECT i FROM (SELECT splitByChar('\n', {t:String}) AS a) ARRAY JOIN arrayEnumerate(a) AS i
        ORDER BY a[i] COLLATE '$(sql_string "$1")', i)" "$words"
}

# One line of an `sql_*` file, run in the file's own session and database `default` (see
# `start_sql_file`): `setup<TAB>SQL` runs a statement and prints nothing, or `!NAME`
# when it fails; `unordered<TAB>SQL` and any other line are queries, printed as their
# result types, then their rows, as `print_result` joins lines. The rows of an
# `unordered` query are sorted by bytes, as the test sorts this engine's.
sql_case() {
    local sql="$1" sorted=0 body
    case "$sql" in
        setup$'\t'*)
            print_result "$(curl -sS "$SQL_URL" --data-binary "$(reference_sql "${sql#setup$'\t'}")" || true)"
            return
            ;;
        unordered$'\t'*) sql="${sql#unordered$'\t'}" sorted=1 ;;
    esac
    # The sentinel preserves trailing empty TSV rows through command substitution.
    body="$(curl -sS "$SQL_URL&default_format=TSVWithNamesAndTypes" --data-binary "$(reference_sql "$sql")" || true; printf .)"
    body="${body%.}"
    if [[ "$body" == Code:* ]]; then print_result "$body"; return; fi
    # Adapt the named catalog metadata cells and keep ordinary reference values intact.
    if ! body="$(printf '%s' "$body" | python3 "$REFERENCE_HELPER" catalog "$sql" && printf .)"; then
        : > "$REFERENCE_FAILURE"
        return 1
    fi
    body="${body%.}"
    # Drop the names line; keep the types line first.
    body="${body#*$'\n'}"
    if [[ $sorted == 1 ]]; then
        body="$(printf '%s' "$body" | { IFS= read -r types; printf '%s\n' "$types"; LC_ALL=C sort; }; printf .)"
        body="${body%.}"
    fi
    print_result "$body"
}

# Give the `sql_*` file `$1` a session of its own and an empty database `default`, the
# name of this engine's database, so qualified names in the results read the same.
start_sql_file() {
    SQL_URL="$BASE_URL&session_id=golden$$_$1&database=default"
    curl -sS "$BASE_URL" --data-binary "DROP DATABASE IF EXISTS default SYNC" >/dev/null
    curl -sS "$BASE_URL" --data-binary "CREATE DATABASE default" >/dev/null
}

# One line of the `format` file, an SQL statement as it is written (not TSV-escaped):
# prints the reference's one-line text of it (`formatQuerySingleLine`) and its multi-line
# text (`formatQuery`), tab-separated and TSV-escaped; or `!NAME` when the engine does
# not parse it.
format_case() {
    query_text "SELECT formatQuerySingleLine({t:String}), formatQuery({t:String})" "$(printf '%s' "$1" | sed 's/\\/\\\\/g')"
}

# Dispatch one case line by the mode of its file. Cases with several fields separate
# them with tabs; the text of a cast case is the rest of the line after the type, and
# may be empty.
run_mode() {
    local mode="$1" line="$2"
    local IFS=$'\t'
    # A case's text may look like a glob (`[1,2]`); it must split, not expand.
    set -f
    # shellcheck disable=SC2206
    local fields=($line)
    local type="${line%%$'\t'*}" text="${line#*$'\t'}"
    case "$mode" in
        types) type_name "$line" ;;
        columns) column_type "$line" ;;
        supertype) supertype "${fields[0]}" "${fields[1]}" ;;
        result_types | functions | signatures | aggregates) result_type "${fields[@]}" ;;
        casts) cast_text "$type" "$text" ;;
        casts_or_null) cast_text "Nullable($type)" "$text" ;;
        variant_casts) variant_cast "$type" "$text" ;;
        orderings) ordering "$type" "$text" ;;
        type_inference) type_inference "$line" ;;
        families) family "$line" ;;
        collations) collation "$line" "$COLLATION_CORPUS" ;;
        collations_stress) collation "$line" "$COLLATION_STRESS" ;;
        operators | comparisons | values) operator_case_line "$line" ;;
        format) format_case "$line" ;;
        sql_*) sql_case "$line" ;;
        *) echo "unknown golden mode: $mode" >&2; exit 1 ;;
    esac
}

files=()
for arg in "$@"; do
    if [[ "$arg" == *.cases ]]; then files+=("$arg"); else files+=("$DIR/$arg.cases"); fi
done
if [[ ${#files[@]} -eq 0 ]]; then
    for dir in "$DIR" "${GOLDEN_DIRS[@]}"; do
        for file in "$dir"/*.cases; do files+=("$file"); done
    done
fi

for file in "${files[@]}"; do
    name="$(basename "$file" .cases)"
    out="${file%.cases}.tsv"
    if [[ "$name" == conversions ]]; then
        run_conversions "$file" "$out.tmp"
        reference_publish "$out.tmp" "$out"
        echo "wrote $out ($(wc -l < "$out" | tr -d ' ') cases)"
        continue
    fi
    if [[ "$name" == sql_* ]]; then start_sql_file "$name"; fi
    : > "$out.tmp"
    while IFS= read -r line || [[ -n "$line" ]]; do
        if [[ -z "$line" || "$line" == \#* ]]; then continue; fi
        # Paired SQL cases keep the reference statement on the left and publish the
        # project statement on the right. Other modes can contain literal tab fields.
        reference_case="$line"
        project_case="$line"
        if [[ "$name" == sql_* && "$line" == *$'\t=>\t'* ]]; then
            reference_case="${line%%$'\t=>\t'*}"
            project_case="${line#*$'\t=>\t'}"
        fi
        printf '%s\t%s\n' "$project_case" "$(run_mode "$name" "$reference_case")" >> "$out.tmp"
    done < "$file"

    reference_publish "$out.tmp" "$out"
    echo "wrote $out ($(wc -l < "$out" | tr -d ' ') cases)"
done
