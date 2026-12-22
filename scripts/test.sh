#!/usr/bin/env bash
# Runs the tests: every tests/test_*.mojo, or the files given.
#
#   pixi run test                       every test file
#   pixi run test tests/test_json.mojo  one file
#
# Mojo 1.3 has no `mojo test`. Each test file is a program whose main() runs its test_* functions
# with std.testing's TestSuite. Tests run from the repository root, so they read schema/ by relative path.
#
# Each file is built, then run, rather than `mojo run`: a test can end while a thread the engine
# gave up on still runs, and `mojo run` frees the compiled code under it when main returns, which
# crashes the program after its tests passed (Mojo 1.3). A built program exits cleanly.
set -uo pipefail
cd "$(dirname "$0")/.."

if [ $# -gt 0 ]; then
  files=("$@")
else
  files=(tests/test_*.mojo)
fi

bin="$(mktemp -d)"
trap 'rm -rf "$bin"' EXIT

failed=()
for file in "${files[@]}"; do
  program="$bin/$(basename "$file" .mojo)"
  if ! { mojo build -I . "$file" -o "$program" && "$program"; }; then
    failed+=("$file")
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "FAILED: ${failed[*]}" >&2
  exit 1
fi
