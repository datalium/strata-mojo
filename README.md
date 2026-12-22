# strata-mojo

Experimental Mojo engine for [Datalium Strata](https://github.com/datalium/strata), the type-safe agentic AI orchestration framework. It builds and checks state graphs, then runs them durably, writing the same checkpoints as the Rust and .NET engines and the `strata` CLI.

> **Experimental preview, not supported.** This isn't covered by Strata's 1.x stability promise, and its API may change in any version. What doesn't change is the wire format: it reads and writes exactly what Strata's schemas say.

Runnable examples, the Mojo twins of the Rust and .NET demos, are in [strata-mojo-demos](https://github.com/datalium/strata-mojo-demos).

## Where it stands

| Done | |
|:--|:--|
| A strict JSON reader and writer (`strata/json.mojo`) | Mojo's standard library has none. Numbers keep the text they were written with, and strings are escaped as serde_json escapes them, so values are written back unchanged. |
| The shared fixtures | `schema/` is copied from Strata `v1.0.0` (`schema/SOURCE.md`), and every one of its JSON files parses and writes back unchanged. |
| Graph definitions (`strata/definition.mojo`) | Read from the wire format at every level (subgraphs, maps, groups, waits, boundaries, identities), or built with `add_node` / `add_edge` / `add_guarded_edge`. A graph built here, groups included, is written out as Rust exports it (`definition_to_json`), for `strata graph validate`, and so is a definition read with subgraphs. |
| Graph validation (`strata/validate.mojo`) | A port of Rust's validator: all 11 `STRATA_ERR_*` checks, in the same order, with the same nodes and messages. It gives Rust's verdict on all 25 `graph-validation` fixtures. |
| Graphs that run (`strata/builder.mojo`, `strata/graph.mojo`) | `StateGraph[S]`: nodes that take a state and return a new one, plain and conditional edges, `compile()` through the validator, and `run(state)`. Edges are tried in the order added, as in Rust; a hop limit stops a loop that never ends. Handlers can't capture variables yet (see below). |
| State as JSON (`strata/state.mojo`) | `state_to_json` / `parse_state` walk a state struct's fields with Mojo's reflection, as serde writes a struct: `String`, `Int`, `Float64`, `Bool`, lists and optionals of those, and nested structs. Any other field type is a compile error, unless it writes and reads itself (`JsonField`). Reading needs a default state (`Defaultable`). |
| Checkpoints (`strata/checkpoint.mojo`) | Read and written as `checkpoint.schema.json` has them, nested levels included. All 22 checkpoint fixtures write back to the same JSON, and `checkpoint_version_of` (Rust's rule) gives each the `schema_version` Rust wrote it with. |
| Checkpoint stores (`strata/store.mojo`) | The `CheckpointStore` trait (`save`, `load`, and `load_latest` / `save_if_latest`, a compare-and-set on the thread's log) and `InMemoryCheckpointStore`, which keeps each thread's whole log, as Rust's does. |
| Runs of a thread (`strata/graph.mojo`) | `run(thread_id, state, store)`: a run that fails at a node or at the hop limit saves a `failed` checkpoint first, as Rust's does, with the last committed state and `error`, `error_kind`, `attempts` and `strata.hops` in its metadata. Its `created_at` is UTC to the second, from libc's clock (`strata/clock.mojo`). |
| Interrupt boundaries and resume (`strata/graph.mojo`, `strata/signal.mojo`) | `add_interrupt_boundary(name)` freezes a run after that node with an `interrupted` checkpoint. `resume(thread_id, signal, store)` continues it, or re-runs the node of a failed or cancelled checkpoint, with a `HumanSignal`'s overrides applied and its decision recorded. It refuses what Rust refuses, with Rust's messages, before writing anything, and stamps `resumed_at` so a checkpoint is resumed once. A failure after an approval writes Rust's shared `decision-failed.json` fixture exactly. |
| Reject routes (`strata/builder.mojo`, `strata/graph.mojo`) | `add_interrupt_boundary_with_reject(name, on_reject)`: a resume that rejects the boundary continues at `on_reject` instead of the next node, with its overrides applied and the rejection recorded as the decision. As in Rust, only the boundary's own interrupted checkpoint takes the route; the route is a guarded `on_reject` edge in the definition (so a route to a missing node is a dangling edge), and a run never follows it. The export matches the shared `reject-route.json` fixture. |
| Ending a thread (`strata/graph.mojo`, `strata/result.mojo`) | `end(thread_id, store)`, or `end_with(thread_id, ThreadEnd.by("oncall"), store)` to say who, ends a thread where it stands, as in Rust (`design/28-Ending-A-Thread.md`): a waiting, failed, cancelled or `running` thread gets an `ended` checkpoint at every level, which no resume takes, and the result is cancelled (`CANCEL_ENDED`) with its last state and where it stood. Ending it again changes nothing. A resumed, completed or unknown thread, and another graph's, are refused with Rust's messages, before anything is written. The save is conditional, so an end and a resume racing on one thread can't both win. A live end writes the shared `ended.json` and `nested-ended.json` exactly. `end_with` takes run options too, for metadata of its own. Not yet: an observer, and leases. |
| Run options (`strata/context.mojo`) | `run_with`, `resume_with` and `end_with` take `RunOptions().with_metadata("tenant", "acme").with_run_id("r-1").with_max_node_hops(20)`, as in Rust: the metadata goes on every checkpoint the run writes, beside the engine's keys, and to every node as `NodeContext.metadata()`; a resume or an end lays it over the stored caller keys. `NodeContext.run_id()` is the given id or a fresh UUID v7. The hop limit replaces the compiled one for that run only. Reserved keys (`error`, `strata.*`, ...), an empty key or run id, and a limit below 1 are refused with Rust's messages before anything is written. A cancellation token and a deadline stop a run (next row). Not yet: history, services, an observer, leases and a scheduler. |
| Timeouts and cancellation (`strata/cancel.mojo`, `strata/graph.mojo`) | `set_timeout("Charge", 10_000)` limits each attempt of a node, as in Rust (`design/17-Async-Execution.md`): one that runs over is a transient failure (`node 'Charge' timed out after 10000 ms`), retried or fallen back from by a fallible node's policy, and failing any other node's run; on a group it covers the whole group. `RunOptions().with_cancellation(token)` and `.with_deadline(ms)` stop a run before the next node, before a retry, or while a node runs, with a `cancelled` checkpoint at that node holding the state it started with (`cancel_reason` `requested` or `deadline`), which a resume re-enters once; no retry or fallback follows a cancellation. The engine stops waiting for an attempt it gives up on: the handler runs on its own thread, its result dropped, and its `NodeContext.cancellation()` is cancelled so it can stop. A live cancellation writes the shared `cancelled.json` exactly, and `compile()` refuses the timeouts Rust refuses, with Rust's messages. A cancellation inside a subgraph nests the child's `cancelled` checkpoint, and a subgraph node's timeout stops its child (next row). Not yet: branch timeouts. |
| Subgraphs (`strata/graph.mojo`, `strata/_subgraph.mojo`) | `add_subgraph("Work", child, input, output)` runs a compiled graph whose state is a type of its own as one node of another, as in Rust (`design/15-Subgraph-Composition.md`): `input` makes the child's state, `output` folds the child's result into the state the node started with, and the node's edges, boundary, timeout and recovery policy are a node's. A child failure fails the node (`subgraph 'Work' failed at 'Send' after 1 attempt(s): ...`), transient when the child's own recovery ran out on a transient one, so the parent's policy retries the whole child, and fatal otherwise; the parent's `failed` checkpoint nests the child's. A child that freezes at a boundary freezes the whole run at the node (`design/16-Nested-Interrupts.md`), nesting its checkpoint to any depth; `resume` re-enters the child where it froze (or failed, or was stopped) without calling `input` again, with the signal's overrides on the innermost state. A cancellation reaches every depth, and a subgraph node's timeout stops its child, which records `cancel_reason` `timeout`. A resume checks every level first (version, identity, hops, state) and names it (`at level [Work]`). Child nodes are named by path (`Work/Send`) and told the outermost thread. The export holds the child's definition. A live run writes the shared `nested.json`, `nested-failed.json`, `nested-cancelled.json` and `metadata-nested.json` exactly, and resumes each. A child's chunks stream under the node (`Work/Talk`). Not yet: a signal for an outer level (`LevelSignals`). |
| A node's context (`strata/context.mojo`) | A node added with a `def(var S, NodeContext) raises -> S` handler gets a `NodeContext`, as in Rust: its thread, its name, its attempt (retries included, for a fallible node), `last_failure()` in a fallback, and `decision()`, the answer to the boundary last answered (who, approved or not, the typed overrides, when). Every node after a resume sees it until another boundary is answered, a reject route sees the rejection, and a retry of a failed checkpoint keeps the original approver. It also has the run's id and metadata (`run_id()`, `metadata()`, from run options) and its attempt's own token (`cancellation()`), and in a run that streams, its `stream()`. Not yet: a context for a group's branches, and Rust's history and services. |
| Parallel groups (`strata/parallel.mojo`) | `add_parallel_group(name, branches, reducer)`: a node whose branches all start from its entry state and run at once, each on its own thread, and whose reducer merges their states in declaration order. As in Rust, the default `All` join fails the group at the first branch that fails (`branch 'b': bad input`), without waiting for the others; a resume runs the whole group again; and `compile()` refuses a group with no branches or two of one name, with Rust's messages. The export is `kind: "parallel_group"`, which `strata graph validate` accepts. |
| A group's options and joins (`strata/parallel.mojo`) | `add_parallel_group_with(name, branches, reducer, ParallelGroupOptions().with_max_concurrency(3).with_branch_timeout(45_000).keep_succeeded())`, as in Rust (`design/26-Parallel-Group-Controls-And-Joins.md`): at most `n` branches at once, started in declaration order; each branch's own timeout, from when it starts (a transient failure of that branch, `TIMED_OUT`); a join, `JoinPolicy.all()` (the default), `first_success()`, `first_matching(predicate)` or `quorum(n)`, met by the branches that succeed first, after which the rest lost the race and are given up on; and what a join that can't be met does: fail the group (at once, or once every branch finished with `with_cancel_siblings_on_failure(False)`), or `keep_succeeded()` and reduce over what succeeded. `add_parallel_group_with_outcomes` hands the reducer every branch's outcome (status, state or error) and the deciding branches. The group's failure, its kind and its hint are Rust's. `compile()` refuses a limit or a timeout below 1 and a quorum the group can't meet. A join is exported, so the export matches the shared `joins.json` exactly. Not yet: run events (`JoinDecided`, a branch's end reason), and a branch's context, so a branch given up on runs on unaware, its result dropped. |
| Maps (`strata/map.mojo`) | `add_map("Investigate", items, key, child, input, reducer)`, as in Rust (`design/27-Map-Fan-Out.md`): one node that runs a compiled child graph once per item of a list read from its state, each item named by its key and run at a level of its own (`Investigate/h1/assess`), at most 8 at once by default, the reducer getting the children's states in list order. `add_map_with` and `add_map_with_outcomes` take `MapOptions`: a group's options under item names (limit, item timeout, join, partial results) and `with_max_items(n)`. More items than that, an empty key, a key with `/` and a repeated key fail the map fatally before any item starts, with Rust's messages. An item the map gives up on winds down: its child stops at its own node and the map waits for it; a cancelled run or the map's own timeout winds every item down. The map's failure, its kind and its hint are Rust's (`item 'b': failed at 'assess' after 1 attempt(s): rate limited`); a retry or a resume runs every item again. `compile()` refuses a limit below 1 and a child with an interrupt boundary at any depth. The export is `kind: "map"` at `1.3.0`, matching the shared `map.json` exactly. An item's chunks stream under its key (`Investigate/h1/assess`). Not yet: run events (`MapExpanded`). |
| Node metadata (`strata/builder.mojo`, `strata/definition.mojo`) | `set_node_metadata("Triage", {"agent": "triage"})` describes a node of any kind, and `ParallelBranches.set_metadata("Kubernetes", {...})` a branch, as in Rust (`design/22-Graph-Structure-In-Definitions.md`): string pairs the engine never reads, exported with their keys sorted. Setting it again replaces it; adding the node again keeps it. `compile()` refuses metadata for a name that isn't a node or a branch, an empty key and a `strata.` key, with Rust's messages. A definition read from JSON keeps it, so the shared `hierarchy.json` is written exactly, and reads and writes back unchanged. |
| Streaming (`strata/streaming.mojo`, `strata/graph.mojo`) | `run_streaming(thread_id, state, store)` and `resume_streaming(thread_id, signal, store)` (and their `_with` forms) run on a thread of their own and hand over chunks as the run makes them, as in Rust (STRATA-SPEC-001): `recv()` until it returns None, then `result()`. `add_streaming_node(name, handler)` takes a `def(var S, StreamContext) raises -> S`, whose `emit_token` writes `token` chunks; a node with a context writes through `NodeContext.stream()`, and a group's `streaming_branch` through its own (`Gather/a`). Every node is wrapped in `node_start` and `node_end`, a retry is announced with `retry` and a node that gives up with `error`, all named by path. The channel holds 1024 chunks and a full one makes the sender wait, so nothing is dropped; a stopped run doesn't wait to send the engine's own chunks. A plain run refuses a streaming node, and a group, subgraph or map that needs a stream, with Rust's messages. Not yet: `recover_streaming`, async handlers, a `StreamContext` made by hand. |
| Retries and fallbacks (`strata/recovery.mojo`, `strata/graph.mojo`) | `add_fallible_node(name, handler)` adds a node whose handler raises a `NodeError` (transient, fatal, or transient after a hinted wait), and `set_recovery_policy(name, RecoveryPolicy.retry(n).with_backoff(...).with_fallback(node))` says what its failure leads to, as in Rust: a transient failure is retried from the state the node started with, after an exponential, jittered backoff or the failure's hint; then the run goes on at the fallback, whose `NodeContext.last_failure()` says why, or fails with a `failed` checkpoint recording the attempts and the hint. Retries aren't hops; a fallback is. A parallel group is fallible too (`fallible_branch`), and a retry runs all its branches again. The fallback is an `on_failure` edge in the export, which matches the shared `fallback-pipeline.json` fixture, and a run that gives up writes the shared `failed.json` checkpoint exactly. `compile()` refuses the policies Rust refuses, with Rust's messages. A node timeout is a transient failure its policy retries, and a cancelled run's backoff ends at once. |
| Graph identity (`strata/options.mojo`, `strata/graph.mojo`) | `compile_with(CompileOptions().with_graph_id("wire-transfer").with_graph_version("2"))` names the graph, as in Rust (`design/31-Graph-Identity.md`): every checkpoint it writes says so (`graph`, `schema_version` `1.6.0`), its export has an `identity`, and a resume refuses a thread another graph or version wrote, with Rust's messages, before writing anything. A thread with no identity, such as one written before identities, resumes under any graph. `with_migration(f)` lets a new version take an old version's threads: `f` gets the stored checkpoint and returns it as the new version resumes it (a node renamed, the state reshaped), or None to refuse it. `owns(checkpoint)` says whether a graph takes a thread, and `ThreadQuery.with_graph` lists one graph's threads. A thread Rust wrote with an identity resumes here under the same one, and the shared `identified.json` checkpoint and `identity.json` definition match. |
| Listing threads and reading a log (`strata/query.mojo`) | `list_threads(ThreadQuery)` and `get_log(thread_id, after, limit)` on both stores, Rust's `CheckpointQuery`: threads newest first, each a `ThreadSummary` of its latest checkpoint (state, where it waits, metadata, wait, graph), filtered by state, metadata, a time window, `due_by` and graph, and paged by a cursor in the format every engine and the CLI share. Both stores answer the shared `checkpoint-query/cases.json` exactly as Rust's and .NET's do, and `strata thread list` lists a file written here in the same order. |
| A SQLite store (`strata/sqlite_store.mojo`) | `SqliteCheckpointStore.open(path)` keeps each thread's log in the file Rust's, .NET's and the CLI's SQLite stores use: the same tables, trigger and migrations, and the same rows (every `checkpoint-log` row and column fixture). A file Rust wrote opens, migrates and resumes, and `strata thread list` / `checkpoint log` read a file this store wrote. It calls SQLite's C library (`strata/sqlite.mojo`), which pixi installs. Not yet: leases, purging, deltas and offload (a delta or offloaded row is refused when loaded, and listed by the version it restores to). |

**0.6.0** is everything above, on Mojo 1.3, imported from `strata`. [CHANGELOG.md](CHANGELOG.md) lists what it leaves out, and the formats it reads and writes.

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

Mojo (1.3 as 1.2) can keep a function in a list only if it captures nothing, so handlers, conditions, branches and reducers are plain functions: what they need comes in the state, and for a node that takes one, in its context. A group's branches run on threads, so a branch must be safe to run beside the others. A node that a timeout, a token or a deadline can stop runs on a thread too, so its handler must be safe to run off the caller's thread. A run blocks the thread that starts it, so a token is cancelled from another.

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
| `strata/` | The engine, a Mojo package. Import from the package itself (`from strata import StateGraph, parse_json`): `strata/__init__.mojo` re-exports every public name. Each module is one part of the engine, as the table above says; a name or a module that starts with `_` is the engine's own |
| `tests/` | One program per file. Mojo 1.3 has no `mojo test`, so each file's `main()` runs its `test_*` functions with `TestSuite` |
| `schema/` | Strata's JSON Schemas and shared fixtures, copied from one tag |
| `scripts/` | `test.sh` (runs the tests), `sync-schema.sh` (copies `schema/` from Strata) |
| `.github/` | CI (`pixi run format` and `pixi run test`, on Linux and on macOS), issue and PR templates |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md): the rules the engine follows, and how to sign your commits. Report a security issue privately, as [SECURITY.md](SECURITY.md) says.

## License

Apache License 2.0. See [LICENSE](LICENSE).
