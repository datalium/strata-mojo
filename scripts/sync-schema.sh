#!/usr/bin/env bash
# Copies schema/ (the JSON Schemas and shared fixtures) from a checkout of datalium/strata at one tag,
# and records where it came from in schema/SOURCE.md.
#
#   scripts/sync-schema.sh <path-to-strata-checkout> [tag]     (tag defaults to v1.0.0)
#
# Never edit schema/ by hand: change it upstream, then sync. The fixtures must stay byte-identical
# to Strata's, because they are how this engine proves it reads and writes the same wire formats.
set -euo pipefail

strata="${1:?usage: scripts/sync-schema.sh <path-to-strata-checkout> [tag]}"
tag="${2:-v1.0.0}"
repo_root="$(cd "$(dirname "$0")/.." && pwd)"

commit="$(git -C "$strata" rev-parse --verify "$tag^{commit}")"

rm -rf "$repo_root/schema"
git -C "$strata" archive --format=tar "$commit" schema | tar -x -C "$repo_root"

cat > "$repo_root/schema/SOURCE.md" <<EOF
# Where schema/ comes from

Copied from [datalium/strata](https://github.com/datalium/strata) by \`scripts/sync-schema.sh\`.
Don't edit it here: change it upstream, then sync again.

| | |
|:--|:--|
| Tag | \`$tag\` |
| Commit | \`$commit\` |

\`README.md\` in this folder is Strata's own; its links to \`../design/\` point into the Strata repository.
EOF

count="$(find "$repo_root/schema" -name '*.json' | wc -l | tr -d ' ')"
echo "schema/ synced from $tag ($commit): $count JSON files"
