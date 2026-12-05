#!/usr/bin/env bash
#
# Writes collation.bin, the collation data the crate embeds, and ../src/scripts.rs, its
# table of Script names, and prints the collation locales of the engine release the
# data matches (src/locales.rs) to stdout; the generator's report goes to stderr.
#
# Collation uses ICU4C 78.1 data from its source archive (icu/source/data/in/):
#
# * icudt78l.dat, the common data file: the root collation (coll/ucadata.icu) and the
#   collation bundles of the locales (coll/<locale>.res), CLDR 48;
# * nfc.nrm, the NFC data, which ICU builds into the library instead of the data file;
# * pnames.icu, the property names, for the script codes of `kr`.
#
# coordinator-collation-gen (crates/coordinator-collation-gen) resolves each collation
# locale's bundle chain as ICU does and writes the blob; see its docs for the layout.
#
# The data is (c) Unicode, Inc., under the Unicode License v3,
# https://www.unicode.org/license.txt (icu/LICENSE in the archive).
#
# Usage: generate.sh
#
# Needs Python 3, curl, shasum, tar, cargo, and REFERENCE_URL for the locale list.

set -euo pipefail

: "${REFERENCE_URL:?Set REFERENCE_URL to a reference HTTP endpoint}"
dir="$(cd "$(dirname "$0")" && pwd)"
source "$dir/../../coordinator/tests/golden/reference.sh"
reference_init
version=78.1
url="https://github.com/unicode-org/icu/releases/download/release-$version/icu4c-$version-sources.tgz"
sha256=6217f58ca39b23127605cfc6c7e0d3475fe4b0d63157011383d716cb41617886
in=icu/source/data/in

work="$(mktemp -d)"
trap 'rm -rf "$work"; reference_cleanup' EXIT

curl -fsSL -o "$work/icu.tgz" "$url"
echo "$sha256  $work/icu.tgz" | shasum -a 256 -c - >&2
tar -xzf "$work/icu.tgz" -C "$work" "$in/icudt78l.dat" "$in/nfc.nrm" "$in/pnames.icu"

curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=SELECT name FROM system.collations ORDER BY name FORMAT TSV" > "$work/locales.txt"

cargo run --quiet --release --manifest-path "$dir/../../../Cargo.toml" -p coordinator-collation-gen -- \
    --icu-version "$version" \
    --dat "$work/$in/icudt78l.dat" \
    --nfc "$work/$in/nfc.nrm" \
    --pnames "$work/$in/pnames.icu" \
    --locales "$work/locales.txt" \
    --blob "$dir/collation.bin" \
    --scripts "$dir/../src/scripts.rs"

cat "$work/locales.txt"
