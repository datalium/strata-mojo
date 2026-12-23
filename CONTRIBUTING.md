# Contributing to the Mojo engine

Thanks for helping. This is an experimental Mojo engine for [Datalium Strata](https://github.com/datalium/strata), and an experimental preview: it isn't covered by Strata's 1.x stability promise, and its API may change in any version. Bugs and feature requests for Strata's Rust and .NET engines go to [datalium/strata](https://github.com/datalium/strata/issues). For anything bigger than a fix, open an issue first so we can agree on it.

## What you need

- **Linux** (x86-64 or ARM64) or **macOS** on Apple silicon. On Windows, use WSL.
- **[pixi](https://pixi.sh)**, which installs Mojo 1.3 and SQLite as `pixi.toml` pins them.

## Build and test

These are the commands CI runs, on Linux and on macOS:

```bash
pixi run format    # mojo format
pixi run test      # every test; or: pixi run test tests/test_json.mojo
```

## Rules the engine follows

- **The wire format is Strata's.** Everything it reads and writes (checkpoints, graph definitions, history and memory records) follows `schema/*.schema.json` exactly, and is tested against `schema/fixtures/`. Error codes and messages match the Rust and .NET engines'.
- **`schema/` is never edited here.** It is a copy of one Strata tag (`schema/SOURCE.md`). Change it in Strata, then run `scripts/sync-schema.sh`.
- **A port keeps Rust's behaviour.** Where a module ports Rust code, its docs name the Rust file and the Strata version, its checks run in Rust's order with Rust's messages, and its tests take their expected results from Rust's own tests.
- **Every behaviour comes with a test** in `tests/`.
- **`from strata import ...` is the API.** A new public name is re-exported from `strata/__init__.mojo`. A name only the engine uses starts with `_`, and so does a module only the engine uses.
- **Mojo has rough edges.** [docs/mojo-notes.md](docs/mojo-notes.md) lists what Mojo 1.3 can't do and how the engine works around it: read it before you change the engine, and add to it what your change teaches.
- **Mojo is pinned to one minor version.** Its standard library isn't stable between minors, so moving to a new one is its own change, with every test passing.

## Pull requests

- One change per pull request, with a clear title. PRs are squash-merged, so the title becomes the commit message.
- The `Engine on Linux` and `Engine on macOS` checks must pass.

### Sign your commits (DCO)

Every commit needs a `Signed-off-by` line. It certifies that you wrote the change, or otherwise have the right to submit it under the project's license, as the [Developer Certificate of Origin](https://developercertificate.org/) describes. Add it with `git commit -s`.

## License

By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE).
