#!/usr/bin/env bash
# Runs the tests: every tests/test_*.mojo, or the files given.
#
#   pixi run test                              every test file
#   pixi run test tests/test_json.mojo         one file
#   pixi run test --build-only                 build them, run nothing
#   STRATA_TEST_JOBS=2 pixi run test           build two at a time (default: one per core)
#   STRATA_MOJO_OPT=3 pixi run test            build optimized, as `mojo build` does by default
#
# Mojo 1.3 has no `mojo test`. Each test file is a program whose main() runs its test_* functions
# with std.testing's TestSuite. Tests run from the repository root, so they read schema/ by relative path.
#
# Each file is built, then run, rather than `mojo run`: a test can end while a thread the engine
# gave up on still runs, and `mojo run` frees the compiled code under it when main returns, which
# crashes the program after its tests passed (Mojo 1.3). A built program exits cleanly.
#
# Building takes nearly all the time, so the files are built several at a time, each into its own
# log. They then run one at a time, in order: timing tests stay honest on an idle machine.
#
# They are built without optimization (-O0) unless STRATA_MOJO_OPT says otherwise, as Rust's
# `cargo test` builds: optimizing takes most of a build's time, and the tests don't need fast code.
# CI builds them at -O3 once a week, for what only an optimized build shows.
set -uo pipefail
cd "$(dirname "$0")/.."

build_only=false
if [ "${1:-}" = "--build-only" ]; then
  build_only=true
  shift
fi

if [ $# -gt 0 ]; then
  files=("$@")
else
  files=(tests/test_*.mojo)
fi

jobs="${STRATA_TEST_JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)}"
opt="${STRATA_MOJO_OPT:-0}"
bin="$(mktemp -d)"
trap 'rm -rf "$bin"' EXIT

# Build: each file into $bin/<name>, its compiler output into $bin/<name>.log.
printf '%s\n' "${files[@]}" | xargs -P "$jobs" -n 1 bash -c '
  name="$(basename "$1" .mojo)"
  mojo build -I . --optimization-level '"$opt"' "$1" -o "'"$bin"'/$name" > "'"$bin"'/$name.log" 2>&1 || : > "'"$bin"'/$name.failed"
' _

failed=()
for file in "${files[@]}"; do
  name="$(basename "$file" .mojo)"
  cat "$bin/$name.log"
  if [ -e "$bin/$name.failed" ]; then
    echo "couldn't build $file" >&2
    failed+=("$file")
  elif ! $build_only && ! "$bin/$name"; then
    failed+=("$file")
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "FAILED: ${failed[*]}" >&2
  exit 1
fi
