#!/usr/bin/env bash
# Runs the tests: every tests/test_*.mojo, or the files given.
#
#   pixi run test                       every test file
#   pixi run test tests/test_json.mojo  one file
#
# Mojo 1.3 has no `mojo test`. Each test file is a program whose main() runs its test_* functions
# with std.testing's TestSuite. Tests run from the repository root, so they read schema/ by relative path.
set -uo pipefail
cd "$(dirname "$0")/.."

if [ $# -gt 0 ]; then
  files=("$@")
else
  files=(tests/test_*.mojo)
fi

failed=()
for file in "${files[@]}"; do
  if ! mojo run -I . "$file"; then
    failed+=("$file")
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "FAILED: ${failed[*]}" >&2
  exit 1
fi
