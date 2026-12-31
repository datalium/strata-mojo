# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What this is

An experimental Mojo engine for Datalium Strata (github.com/datalium/strata, checked out beside this repo as `../strata`). It is experimental: not covered by Strata's 1.x promise, and not under Strata's strict-parity rule. Call it experimental, never a preview (strata-management ADR-0007); its public name is "Strata Framework for Mojo". The README says where it stands, in one line per feature, and what comes next; `docs/features.md` says what each feature does and doesn't do yet. A new feature gets a line in both.

## Running things

Mojo runs only on Linux and Apple-silicon macOS; on Windows it runs in WSL. Each machine's own setup (which WSL distribution, where the checkout is, how to call into it) goes in `CLAUDE.local.md`, which git ignores.

- `pixi run test`: every `tests/test_*.mojo`; `pixi run test tests/test_json.mojo` for one file. It builds each file and runs the binary, never `mojo run`: a thread the engine gave up on can outlive `main`, and `mojo run` frees the code under it at exit, which segfaults after every test passed (seen on CI's Linux runners, not on a fast machine).
- `pixi run format`: `mojo format strata tests`. Run it before finishing a change.
- The SQLite store loads SQLite's C library from the pixi environment (`libsqlite` in `pixi.toml`, found through `$CONDA_PREFIX`, which `pixi run` sets), or from the file `STRATA_SQLITE_LIBRARY` names.
- `tests/test_sqlite_interop.mojo` reads the files Strata's cross-engine test writes, when `STRATA_INTEROP_DIR` names their directory; its doc string has the commands.

## Rules

- **The wire format is Strata's.** Anything read or written (checkpoints, graph definitions, history and memory records) follows `schema/*.schema.json` exactly, and is tested against `schema/fixtures/`. Error codes and messages match the Rust and .NET engines'.
- **Never edit `schema/` by hand.** It is a byte-for-byte copy of one Strata tag (`schema/SOURCE.md`). Change it upstream, then `scripts/sync-schema.sh ../strata <tag>`.
- **Mojo is pinned to one minor version** (`pixi.toml`). Its standard library isn't stable between minors: moving to a new one is its own change, with every test passing.
- **Concurrency stays behind one internal layer** (`strata/_threads.mojo` for a group's branches, `strata/_attempt.mojo` for an attempt the engine may give up on, `strata/_channel.mojo` for a streaming run's thread and its bounded channel). Mojo's `async` is still unstable in 1.3. No third-party library's type (fp_mojo or any other) appears in the public API.
- **`from strata import ...` is the API.** `strata/__init__.mojo` re-exports every public name, so a module can move without breaking anyone: a new public name goes there too. A name the engine's modules share but users shouldn't call starts with `_`, and so does a module only the engine uses (`_sqlite`, `_threads`). Tests import from `strata`, and from a module only its `_` names. Each module is one part of the engine: `builder` (`StateGraph`), `graph` (`CompiledGraph` and the executor), `errors`, `result`, `options`, and the rest by subject; a module whose name starts with `_` is internal.
- **Commits are signed off** (`git commit -s`): pull requests need a passing DCO check, and are squash-merged.
- **Every behaviour comes with a test** in `tests/`, and every test file ends with `TestSuite.discover_tests[__functions_in_module()]().run()`.

## Mojo 1.3 notes

The Mojo notes live in `docs/mojo-notes.md`, for people and agents alike: what Mojo 1.3 can't do and how the engine works around it. Claude Code loads them with the line below. Check a note against the compiler before relying on it, and add to that file what a change teaches.

@docs/mojo-notes.md

## Ports from the Rust engine

Where a module ports Rust code, its docs name the Rust file and the Strata version, and its tests take their expected results from Rust's own tests (as `tests/test_validate.mojo` does). Keep the order of checks and the text of messages exactly as Rust has them.
