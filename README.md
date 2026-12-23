# strata-mojo

Experimental Mojo engine for [Datalium Strata](https://github.com/datalium/strata), the type-safe agentic AI orchestration framework. It builds and checks state graphs, then runs them durably, writing the same checkpoints as the Rust and .NET engines and the `strata` CLI.

> **Experimental preview, not supported.** This isn't covered by Strata's 1.x stability promise, and its API may change in any version. What doesn't change is the wire format: it reads and writes exactly what Strata's schemas say.

Runnable examples, the Mojo twins of the Rust and .NET demos, are in [strata-mojo-demos](https://github.com/datalium/strata-mojo-demos).

## Where it stands

What it does, in short. Each line links to its section in [docs/features.md](docs/features.md), which says how it works and what it doesn't do yet.

**Building graphs**

- [Graphs](docs/features.md#graphs-that-run) of nodes and edges, plain and conditional, checked at compile time by [a port of Rust's validator](docs/features.md#graph-validation), with the same checks and messages
- [Subgraphs](docs/features.md#subgraphs): a compiled graph run as one node of another, its checkpoints nested
- [Parallel groups](docs/features.md#parallel-groups), with [a concurrency limit, branch timeouts and joins](docs/features.md#a-groups-options-and-joins) (all, first success, first matching, quorum)
- [Maps](docs/features.md#maps): one child graph run once per item of a list
- [Node metadata](docs/features.md#node-metadata) and [graph identity](docs/features.md#graph-identity) (a graph's id and version, with migrations)
- [Graph definitions](docs/features.md#graph-definitions) read and written in Strata's format, for `strata graph validate`

**Running them durably**

- [Runs of a thread](docs/features.md#runs-of-a-thread), checkpointed [in memory](docs/features.md#checkpoint-stores) or in [a SQLite file](docs/features.md#a-sqlite-store) the Rust and .NET engines and the `strata` CLI read too
- [Interrupt boundaries and resume](docs/features.md#interrupt-boundaries-and-resume) with a human's decision, [reject routes](docs/features.md#reject-routes), and [ending a thread](docs/features.md#ending-a-thread)
- [Retries and fallbacks](docs/features.md#retries-and-fallbacks), [timeouts, cancellation and deadlines](docs/features.md#timeouts-and-cancellation)
- [A node's context](docs/features.md#a-nodes-context) (its thread, attempt, decision, run id, metadata and token) and [run options](docs/features.md#run-options)
- [Streaming](docs/features.md#streaming): chunks handed over as the run makes them
- [Listing threads and reading a log](docs/features.md#listing-threads-and-reading-a-log)

**Strata's wire format**

- [A strict JSON reader and writer](docs/features.md#a-strict-json-reader-and-writer), and [state as JSON](docs/features.md#state-as-json) through Mojo's reflection
- [Checkpoints](docs/features.md#checkpoints) as Strata's schema has them, and [every shared fixture](docs/features.md#the-shared-fixtures) written back unchanged

**0.6.0** is all of this, on Mojo 1.3, imported from `strata`. [CHANGELOG.md](CHANGELOG.md) lists what it leaves out, and the formats it reads and writes.

A first graph, as in Strata's README:

```mojo
from strata import StateGraph


@fieldwise_init
struct Greeting(Copyable):
    var name: String
    var message: String


def compose(var s: Greeting) -> Greeting:
    s.message = "Hello, " + s.name
    return s^


def punctuate(var s: Greeting) -> Greeting:
    s.message += "!"
    return s^


def main() raises:
    var graph = StateGraph[Greeting]()
    graph.add_node("Compose", compose)
    graph.add_node("Punctuate", punctuate)
    graph.add_edge("Compose", "Punctuate")

    var result = graph.compile().run(Greeting("Ada", ""))  # compile() checks the graph
    if result.is_completed():
        print(result.state.value().message)  # Hello, Ada!
```

A run of a thread saves where it stops, and a human answers it:

```mojo
from strata import HumanSignal, InMemoryCheckpointStore, StateGraph

# graph: PrepareWireTransfer -> ExecuteWireTransfer, its state a Defaultable struct
graph.add_interrupt_boundary("PrepareWireTransfer")
var compiled = graph.compile()
var store = InMemoryCheckpointStore()

var frozen = compiled.run("thread-1", state, store)  # frozen.is_interrupted()
var done = compiled.resume(
    "thread-1",
    HumanSignal.approve("admin_01").with_override("approved_by", "admin_01"),
    store,
)
```

To keep threads across restarts, open a SQLite file instead: `var store = SqliteCheckpointStore.open("strata.sqlite")`. A file Rust or .NET wrote works too.

`graph.add_interrupt_boundary_with_reject("PrepareWireTransfer", "Cancel")` gives the boundary somewhere to go on `HumanSignal.reject(reviewer)`.

A run that streams hands over what its nodes write as they write it:

```mojo
var run = compiled.run_streaming("thread-1", state, store)
while True:
    var chunk = run.recv()  # node_start, token, node_end, retry or error
    if not chunk:
        break
    print(chunk.value())  # token Talk: Hel
var result = run^.result()
```

When nobody will answer, `compiled.end_with("thread-1", ThreadEnd.by("oncall"), store)` ends the thread instead: its result `is_cancelled()`, and a later resume is refused.

A failed run leaves a `failed` checkpoint, which `resume` re-enters at the node that failed. Resuming reads the state back into a default one, so its type is `Defaultable`.

Mojo 1.3 can keep a function in a list only if it captures nothing, so handlers, conditions, branches and reducers are plain functions: what they need comes in the state, and for a node that takes one, in its context. A group's branches run on threads, so a branch must be safe to run beside the others. A node that a timeout, a token or a deadline can stop runs on a thread too, so its handler must be safe to run off the caller's thread. A run blocks the thread that starts it, so a token is cancelled from another.

**Later:** the SQLite store's leases, deltas and offload; Postgres and Redis stores; MCP, model clients and tool schemas generated at compile time.

## How it relates to Strata

- **One wire format.** Checkpoints, graph definitions, history and memory records follow Strata's JSON Schemas, so the Rust and .NET engines and the `strata` CLI can read what this engine writes, and the other way round. The fixtures in `schema/fixtures/` prove it.
- **`schema/` is never edited here.** Change it in Strata, then run `scripts/sync-schema.sh <path-to-strata> <tag>`.
- **Not under the strict-parity rule.** Strata's features don't wait for this engine, and this engine catches up in its own time.
- **Concurrency sits behind one internal layer.** Mojo's own `async` is still unstable (Mojo 1.3), so a parallel group's branches start on POSIX threads (`strata/_threads.mojo`), and a streaming run on one of its own, writing to a bounded channel (`strata/_channel.mojo`). Libraries such as fp_mojo can be tried behind that layer, and no library's type appears in the public API.
- **Build a program that gives up on work, rather than `mojo run` it.** A branch or an attempt the engine gave up on (a timeout, a cancellation, a group whose join was met) keeps its thread until its handler returns. If the program ends first, `mojo run` frees the compiled code under that thread and the program crashes as it exits, after its work is done (Mojo 1.3). A program built with `mojo build` exits cleanly; `scripts/test.sh` builds each test for this reason.

## Getting started

Mojo runs on Linux (x86-64 and ARM64) and on macOS with Apple silicon. On Windows, use WSL. Mojo doesn't run natively on Windows or on Intel Macs.

1. Install [pixi](https://pixi.sh): `curl -fsSL https://pixi.sh/install.sh | sh`
2. From the repository root:

```bash
pixi install       # Mojo 1.3, pinned in pixi.toml
pixi run test      # every test; or: pixi run test tests/test_json.mojo
pixi run format    # mojo format
```

`tests/test_sqlite_interop.mojo` reads the SQLite files Strata's cross-engine test writes, when `STRATA_INTEROP_DIR` names their directory; its doc string says how to make them.

In VS Code on Windows, open the folder from WSL (`code .` in the Ubuntu terminal) and install the Mojo extension in the WSL window.

## Layout

| Path | What it holds |
|:--|:--|
| `strata/` | The engine, a Mojo package: import from `strata` itself, whose `__init__.mojo` re-exports every public name. A name or module that starts with `_` is the engine's own |
| `docs/` | `features.md`: what the engine does, feature by feature. `mojo-notes.md`: what Mojo 1.3 can't do, and how the engine works around it |
| `tests/` | One program per file. Mojo 1.3 has no `mojo test`, so each file's `main()` runs its `test_*` functions with `TestSuite` |
| `schema/` | Strata's JSON Schemas and shared fixtures, copied from one tag |
| `scripts/` | `test.sh` (runs the tests), `sync-schema.sh` (copies `schema/` from Strata) |
| `.github/` | CI (`pixi run format` and `pixi run test`, on Linux and on macOS), issue and PR templates |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md): the rules the engine follows, and how to sign your commits. Report a security issue privately, as [SECURITY.md](SECURITY.md) says.

## License

Apache License 2.0. See [LICENSE](LICENSE).
