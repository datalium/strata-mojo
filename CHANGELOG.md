# Changelog

What changed in each version of strata-mojo-preview, newest first.

This is a private preview. It isn't covered by Strata's 1.x stability promise, and any version may change its API. What doesn't change is the wire format: everything it reads and writes follows Strata's schemas (`schema/`, copied from one Strata tag). Each entry ends with the formats that version writes and reads.

## 0.6.0 (2026-12-22)

The API is imported from `strata`, `graph.mojo` is split, and what only the engine uses starts with `_`: import paths change, and nothing the engine does, reads or writes does. It still ports Strata `1.0.0` and needs Mojo 1.3.

### Changed

- **Import from `strata`.** `strata/__init__.mojo` re-exports every public name, so `from strata import StateGraph, RecoveryPolicy, InMemoryCheckpointStore` works whichever module defines them.
- **`strata/graph.mojo` is split.** It held 3,839 lines: the builder, the executor, and everything a run takes and returns. Now `StateGraph` is `strata.builder`; `StrataError` and its kinds (`NODE_FAILED` and the rest) `strata.errors`; `GraphExecutionResult`, `Interruption`, `Cancellation`, the `CANCEL_*` reasons and `ThreadEnd` `strata.result`; `CompileOptions`, `Migration` and `HOPS_KEY` `strata.options`; and `StreamingRun` `strata.streaming`. `strata.graph` keeps `CompiledGraph` and the executor. The code moved as it was. Code that imported any of these from `strata.graph` imports them from `strata` now (or from their new module).
- **The private halves of subgraphs and maps** moved beside them: running a subgraph's child is `strata/_subgraph.mojo`, running a map's items the new `strata/_map.mojo`.
- **What only the engine uses starts with `_`**, so every name without one is the API. The helpers its modules share: `_caller_metadata` and `_is_reserved_metadata_key` (`strata.context`), `_is_supported_checkpoint_version`, `_version_text` and the `_metadata_*` and `_wait_*` JSON helpers (`strata.checkpoint`), `_kind_name` (`strata.json`), `_MapNode` (`strata.map`), `_ParallelGroup`, `_join_failure`, `_group_failure`, `_branch_failure`, `_outcomes_of` and `_any_succeeded` (`strata.parallel`), the query helpers (`_check_limit`, `_page_from_latest` and the like), `_jitter_sample`, `_apply_overrides`, `_END_ATTEMPTS`, and `validate`'s `_check` (`validate` and `compile_message` are the API). The SQLite store's table definitions and schema constants are `_` names too, and the C binding under it is `strata._sqlite` (was `strata.sqlite`). `JoinKind`, the kinds `JoinPolicy.kind` holds, stays public.

### Wire formats

As in 0.5.0.

## 0.5.0 (2026-12-21)

Ending a thread, run options, timeouts and cancellation, subgraphs, a group's options and joins, maps, node metadata and token streaming. It still ports Strata `1.0.0` and needs Mojo 1.3.

### Added

- **Ending a thread** (`design/28-Ending-A-Thread.md`), a port of Rust's: `CompiledGraph.end(thread_id, store)` and `end_with(thread_id, ThreadEnd.by(who), store)`. A thread waiting at a boundary, stopped by a failure or a cancellation, or left `running` (by a Rust or .NET run whose process died) gets an `ended` checkpoint, which no resume takes. Every level is ended where it stood, with its state, decision and graph, no `next_node` and no wait; its metadata is the stored caller keys plus `strata.end_reason` (`requested`) and, with `ThreadEnd.by`, `strata.ended_by`. Ending an ended thread returns the same result and writes nothing. A thread with no checkpoint, a resumed one, a completed one, another graph's thread and a state that doesn't read back are refused with Rust's messages, and nothing is written. The save goes through `save_if_latest`, so an end and a resume racing on one thread can't both win; an end that loses loads the thread again and decides again, three times at most. A live end writes the shared `checkpoint-lifecycle/ended.json` and `nested-ended.json` exactly.
- **Cancelled results**: `GraphExecutionResult.cancellation` and `is_cancelled()`, Rust's `GraphExecutionResult::Cancelled`, with the thread, the node, the reason (`CANCEL_ENDED`, the only one yet) and where it stood at every level (`stopped_at`). The state is the last committed one. `is_completed()` is false for a cancelled result.
- **Node timeouts and cancellation** (`design/17-Async-Execution.md`), a port of Rust's. `StateGraph.set_timeout(node, ms)` limits each attempt of a node: one that runs over is a transient failure, `node '<name>' timed out after <n> ms`, which a fallible node's recovery policy retries (each retry with the whole timeout) or falls back from, and which fails any other node's run with a `failed` checkpoint; on a parallel group it covers the whole group. `compile()` refuses, after the recovery policies, a timeout on a name that isn't a node and one below 1 ms, with Rust's messages. `RunOptions.with_cancellation(token)` (`strata/cancel.mojo`'s `CancellationToken`, cancelled from another thread) and `with_deadline(ms)` (milliseconds since 1970; `strata.clock.now_milliseconds()`) stop a run before the next node (before the hop limit is looked at), before a retry (a backoff is cut short), or while a node runs. A stopped run saves a `cancelled` checkpoint at that node, holding the state it started with, with `next_node` the node itself, the run's metadata, `cancel_reason` `requested` (or `deadline` when only the deadline passed) and, under a hop limit, `strata.hops`, and returns cancelled with `CANCEL_REQUESTED` or `CANCEL_DEADLINE`. A cancellation reaches no recovery policy. A resume re-enters a cancelled thread once, at the node's first attempt; a run or resume started already stopped runs nothing (a resume stamps its checkpoint first) and saves its `cancelled` checkpoint where it would have started. A live cancellation writes the shared `checkpoint-lifecycle/cancelled.json` exactly, and a resume of that fixture re-enters `Charge`.
- **The engine never waits for an attempt it gave up on** (`strata/_attempt.mojo`), as in Rust: an attempt that a timeout, a token or a deadline can stop runs on a thread of its own, and the engine stops waiting the moment one of them fires. A thread can't be stopped, so the handler runs on, its result dropped; its `NodeContext.cancellation()`, a token of the attempt's own, is cancelled then, so a handler that checks it can stop. Cancelling that token doesn't cancel the run. An attempt nothing can stop still runs on the caller's thread, as before.
- **Subgraphs** (`design/15-Subgraph-Composition.md`), a port of Rust's: `StateGraph.add_subgraph(name, child, input, output)` adds a node that runs `child`, a `CompiledGraph[T]` whose state is a type of its own, inside the parent's run. `input` (`def(S) -> T`) makes the child's first state and `output` (`def(S, var T) -> S`) folds its final state into the state the node started with. To the rest of the graph it is one fallible node, with a node's edges, boundary, timeout and recovery policy; the child's own policies run first. A child failure fails the node with Rust's messages: `subgraph '<name>' failed at '<child node>' after <n> attempt(s): <message>`, transient (with the child's retry hint) when the child's recovery ran out on a transient failure, so the parent's policy retries the whole child, and fatal otherwise; `subgraph '<name>' hit its hop limit: ...`; and `subgraph '<name>': <message>` for anything else, such as a routing gap. A fallback gets the state from before the node. The parent's `failed` checkpoint nests the child's own `failed` one when it left one. `child` is copied, so one compiled graph can back several nodes; its state must be one `strata.state` writes and reads. Subgraphs nest to any depth.
- **Interrupt boundaries inside a subgraph** (`design/16-Nested-Interrupts.md`): a child that freezes at a boundary freezes the whole run at the subgraph node, which is its own `next_node`, holding the state the node started with and nesting the child's checkpoint (named after the node, `schema_version` `1.1.0` on the parent). `resume` re-enters the child where it froze, without calling `input` again, the signal's overrides applied to the innermost state and its decision recorded there; a retry of the resumed node re-enters the same place, so nobody is asked twice. A freeze isn't a failure, so no policy sees it. A failed or cancelled nested thread resumes the same way, keeping what a human answered. A parent boundary on the subgraph node applies once its child completes. A live run writes the shared `nested.json`, `nested-failed.json` and `metadata-nested.json` exactly, and resumes each.
- **Cancellation inside a subgraph**: a cancelled run or a passed deadline stops the child at its running node, and the parent's `cancelled` checkpoint nests the child's (the shared `nested-cancelled.json`, which a live run writes exactly). A subgraph node's timeout stops its child, which records `cancel_reason` `timeout` (`CANCEL_TIMEOUT`), and is a transient failure of the node whose `failed` checkpoint nests the `cancelled` child, so a resume re-enters it where it stopped. A child is run, not given up on: stopped, it stops at its own node and hands its checkpoint back. A resume started cancelled re-enters every level before stopping, so the cancelled checkpoint keeps the human's overrides.
- **Interrupted results say where they wait**: `Interruption.waiting_at`, Rust's `waiting_at`, one node per level from the outermost in (`["Work", "Approve"]`); a cancelled result's `stopped_at` covers every level too.
- **Node paths**: `NodeContext.node_path()` is `<subgraph>/<node>` inside a subgraph, to any depth, and `NodeFailure.node_path` in a fallback likewise; `NodeContext.thread_id()` is the outermost thread at every depth. `NodeFailure.timed_out` now says whether the final attempt ran over the node's timeout (it was always False).
- **Resume checks every level first**, as Rust's `check_resume` and `adopt` do: a nested level's `schema_version`, its graph identity (or migration), its `strata.hops`, where it resumes and its state, each refusal naming the level (`thread 't' at level [Work] ...`), before anything is stamped.
- **Parallel group options and joins** (`design/26-Parallel-Group-Controls-And-Joins.md`), a port of Rust's: `StateGraph.add_parallel_group_with(name, branches, reducer, options)` and `add_parallel_group_with_outcomes(name, branches, reducer, options)`, with `ParallelGroupOptions` (`strata/parallel.mojo`):
  - `with_max_concurrency(n)`: at most `n` branches run at once, the rest starting in declaration order as running ones settle. A branch the group gives up on frees its slot at once, though its handler may still be running.
  - `with_branch_timeout(ms)`: each branch's own timeout, from when it starts, so a branch the limit held back isn't charged for its wait. A branch that runs over is a transient failure of that branch, `branch '<name>' timed out after <ms> ms`.
  - `with_join(JoinPolicy...)`: `all()` (the default), `first_success()`, `first_matching(predicate)` (`.described(text)` for the export) or `quorum(n)`, met by the first branches to succeed, in the order the group saw them settle. The branches still running then lost the race: the group stops waiting for them, and the ones the limit held back never start. The predicate is asked once per success until the join is decided, and never after.
  - `with_partial(PartialResults.KEEP_SUCCEEDED)` (`keep_succeeded()`) and `with_cancel_siblings_on_failure(False)`: a failure matters only once the join can't be met. Then the group fails at once (the default), fails once every running branch finished, or reduces over every branch with the join flagged unmet, failing only if none succeeded.
  - The plain reducer gets the deciding branches' states when the join was met, else every succeeded branch's, in declaration order. The outcomes reducer gets `BranchOutcomes`: every branch's `BranchOutcome` (name, `BranchStatus` `succeeded` / `failed` / `timed_out` / `cancelled`, state, error) in declaration order, `join_met`, and the `deciding` branches in the order they met the join.
  - The group's failure is Rust's: `no branch matched the join (<n> succeeded)` or `quorum of <n> not reached: <k> of <m> branches succeeded` first, then each failed branch in declaration order. It is transient if a retry could meet the join (each transient failure counting as a branch that might succeed), with the longest hint among the failures; otherwise fatal.
  - `compile()` refuses, after a group's branch checks, a `max_concurrency` below 1 and a branch timeout below 1 ms, with Rust's messages for 0, and the structural check refuses a quorum below 1 or above the branch count (`STRATA_ERR_INVALID_QUORUM`).
  - A join other than the default (`all()` failing the group) is exported as the group's `join` (`policy`, `count`, `condition`, `partial`), as Rust exports it, and puts its level at `schema_version` `1.2.0`. The export matches the shared `graph-export/joins.json` exactly, and the fixture reads and writes back unchanged.
- **Maps** (`design/27-Map-Fan-Out.md`), a port of Rust's (`strata/map.mojo`): `StateGraph.add_map(name, items, key, child, input, reducer)` adds one node that runs `child`, a `CompiledGraph[T]`, once per item `items` reads from the state the node is given. `key` names each item, `input` makes its child state, and each runs at a level of its own, its nodes' paths `<map>/<key>/<node>`, its own hop limit, the outermost thread in its context. The plain reducer gets the children's final states in list order.
  - `add_map_with(..., options)` and `add_map_with_outcomes(..., options)` take `MapOptions`: a parallel group's options under item names, `with_max_concurrency(n)` (8 by default, `MapOptions.DEFAULT_MAX_CONCURRENCY`), `with_item_timeout(ms)`, `with_join(...)`, `keep_succeeded()`, `with_cancel_siblings_on_failure(False)`, and `with_max_items(n)`. The outcomes reducer gets every item's `BranchOutcome`, named by its key.
  - More items than `max_items`, an empty key, a key containing `/` and two items with one key fail the map fatally before any item starts, with Rust's messages (`map 'Investigate': items 0 and 2 have the same key 'h1'`).
  - The map's failure is a group's with `item` for `branch`: `item 'b': failed at 'assess' after 1 attempt(s): rate limited`, transient with the child's hint when the child's own recovery ran out on a transient failure; `item 'a': hit its hop limit: ...`; `item 'a': item 'a' timed out after <ms> ms`; `no items to run` for an empty race; `quorum of 3 not reached: 0 of 2 items succeeded`. A failed map nests no checkpoint, and a retry or a resume runs every item again.
  - An item winds down: when the map gives up on it (a loser, a sibling of a failure, one that ran over its timeout) its child stops at its own node, and the map waits for it before reporting it. One that succeeded anyway counts as succeeded. A cancelled run, a passed deadline or the map's own timeout winds every item down, and the map is stopped as any node is: a `cancelled` checkpoint at the map, or a transient `node '<map>' timed out after <ms> ms`.
  - To the rest of the graph a map is one fallible node and one hop: its edges, boundary, timeout and recovery policy are a node's. `compile()` refuses, after the groups' checks, a `max_concurrency` or `max_items` below 1, an item timeout below 1 ms, and a child graph with an interrupt boundary at any depth (`map 'Investigate' runs a graph with an interrupt boundary at 'Review/assess'; a map item can't freeze`); the structural check refuses a map quorum below 1.
  - The export is `kind: "map"` with the child's definition as its `graph`, and its join when it isn't the default; a level with a map is `schema_version` `1.3.0`. It matches the shared `graph-export/map.json` exactly (with node metadata, below), and that fixture reads and writes back unchanged. `definition_to_json` writes a map, which it refused before.
- **Node and branch metadata** (`design/22-Graph-Structure-In-Definitions.md`), a port of Rust's: `StateGraph.set_node_metadata(node, {"agent": "triage"})` describes a node of any kind (a group, a subgraph and a map included), and `ParallelBranches.set_metadata(branch, metadata)` a group's branch. Keys and values are strings, which the engine never reads. Setting it again replaces it, and adding the node again keeps it.
  - The export writes each node's and branch's `metadata` with its keys sorted (null when there is none), and leaves out metadata for a name that isn't a node or a branch. The incident graph of the design doc exports the shared `graph-export/hierarchy.json` exactly, and `map.json` now matches exactly too.
  - `compile()` refuses, after the timeouts, metadata for a name that isn't a node (names in byte order), then for a branch its group doesn't have (groups in node order), an empty key and a key starting `strata.`, with Rust's messages: `metadata set for 'Ghost', which does not exist`, `metadata set for branch 'Ghost' of parallel group 'G', which does not exist`, `metadata on node 'A' has an empty key`, `metadata key 'strata.x' on node 'Triage' is reserved`.
  - Metadata doesn't change a level's `schema_version`.
- **Streaming** (STRATA-SPEC-001), a port of Rust's (`strata/streaming.mojo`):
  - `CompiledGraph.run_streaming(thread_id, state, store)` and `resume_streaming(thread_id, signal, store)`, with `run_streaming_with` and `resume_streaming_with` taking `RunOptions`, start the run on a thread of its own and return a `StreamingRun`: `recv()` gives each `StreamChunk` (`chunk_type`, `node_name`, `content`) in the order the run sent them, then None once the run has ended, however it ended; `result()` gives what `run_with` or `resume_with` would have, dropping the chunks nobody received. The store stays borrowed until then. Dropped without its result, the run's next token raises `ChannelClosed` and the drop waits for the run to end. If the thread can't be started, the run goes on the caller's thread with an unbounded channel.
  - `StateGraph.add_streaming_node(name, handler)` takes a `def(var S, StreamContext) raises -> S`. `StreamContext.emit_token(token)` and `emit_diagnostic(chunk_type, message)` write a chunk named by the node's path, waiting while the channel is full, and raise `ChannelClosed` once the run has ended. A node with a context writes through `NodeContext.stream()`, present exactly when the run streams. `ParallelBranches.streaming_branch(name, handler)` adds a branch that writes through a context named `<group>/<branch>`.
  - The engine wraps every node in `node_start` and `node_end` (content the node's own name, `node_name` its path), sends `retry` with the failed attempt's message before a retry, and `error` with the message when a node gives up, whether it falls back or fails the run. A node that fails, falls back, freezes inside its child or is stopped gets no `node_end`; a boundary node gets it before the run freezes. A subgraph's nodes stream under it (`Work/Talk`) and a map item's under its key (`Investigate/h1/assess`), to any depth, between the node's own start and end.
  - A resume streams from the node it resumes into; a subgraph node resumed into starts again, its child's chunks following under it. A resume that can't start (no checkpoint, one already resumed) and options that can't be used end the stream with no chunks and a failed result.
  - The channel holds 1024 chunks (`DEFAULT_CHANNEL_CAPACITY`), and a full one makes a node's or branch's send wait for room, so nothing is dropped. The engine's own chunks wait too, unless the run is stopped meanwhile: then a `node_start` isn't sent and the run is cancelled at that node, and an end, retry or error chunk is dropped.
  - A plain run refuses, with an `ExecutionAborted` result and no checkpoint, a streaming node (`node 'Greet' is a streaming node but this run has no StreamContext — use run_streaming instead of run`) and a group with a streaming branch, a subgraph whose child streams at any depth or a map whose child does (`node 'Work' is a parallel group with a streaming branch, or a subgraph that streams, but this run has no StreamContext — use run_streaming instead of run`), before any of it runs. A plain resume into such a subgraph goes ahead, and fails at a streaming node it reaches (`subgraph 'Work': node 'Talk' is a streaming node but ...`). `CompiledGraph.needs_stream()` says whether a graph needs one.
- **Run options** (`strata/context.mojo`), the parts of Rust's `RunOptions` this engine can use yet: `run_with(thread_id, state, store, options)`, `resume_with(thread_id, signal, store, options)` and `end_with(thread_id, end, store, options)` take `RunOptions().with_metadata(key, value)`, `.with_run_id(id)` and `.with_max_node_hops(n)`. The metadata is stamped on every checkpoint the run writes, beside the engine's own keys, and handed to every node as `NodeContext.metadata()`; a resume or an end lays it over the caller keys of the checkpoint it loaded. `NodeContext.run_id()` is the run's id, or a fresh UUID v7 per run (`strata/_ids.mojo`, from libc's clock and `getentropy`). The hop limit replaces the compiled one for that run only. A reserved metadata key (`error`, `error_kind`, `attempts`, `cancel_reason`, any `strata.` key), an empty key or run id, and a hop limit below 1 are refused with Rust's messages before anything is loaded or written.

### Changed

- **A definition keeps metadata** (`strata/definition.mojo`): `GraphNodeDefinition.metadata` and `branch_metadata` (one per branch) are read from JSON, and `definition_to_json` writes them with their keys sorted, as Rust's `BTreeMap` does. It wrote `null` for every one before, so `hierarchy.json` and `map.json` didn't write back unchanged. A `metadata` that isn't an object of strings is refused.
- **A definition keeps a group's whole join** (`strata/definition.mojo`): `GraphNodeDefinition.join`, a `GraphJoinDefinition` with the `policy`, `count`, `condition` and `partial` Rust's has, replaces the `has_join`, `join_policy` and `join_count` fields, and `definition_to_json` writes it, so a definition with a join reads and writes back unchanged. It wrote a group without its join before.
- **A resume carries the caller's metadata forward**, as Rust's does: every checkpoint a resumed run writes has the caller keys of the checkpoint it resumed (a thread Rust or .NET wrote with run metadata, say), which a resume dropped before. The stamp keeps the stored metadata as it was.

### Fixed

- **A program using `std.subprocess` and the engine compiles.** The engine declared C's `free` taking an `Int`, and the standard library declares it taking a pointer, so a program with both failed at LLVM lowering (`existing function with conflicting signature`). In 0.4.0 the engine's declaration was compiled only into a program that ran a parallel group; before this fix, it was compiled into any program that uses `StateGraph`, even one that never runs a graph. The engine now calls the standard library's own `free`, and `tests/test_beside_the_stdlib.mojo` compiles the engine's C calls beside the standard library's.

### Not yet

- **Parallel groups:** no run events (Rust's `JoinDecided`, and a `BranchCompleted`'s reason). A branch has no context, so a branch the group gives up on can't see that it was, and runs on until it returns, its result dropped, as a Rust sync branch does.
- **Run options:** history, services, an observer, a lease, a scheduler and a priority. A parallel group's branches still get no context, so they can't read the metadata or see a token.
- **Ending a thread:** no observer; no leases, so nothing stops a `running` thread's run, if it is alive after all, from writing after the end (Rust refuses the end while a live lease holds the thread); and no wait timeouts, so nothing ends a thread with `strata.end_reason` `timed_out`.
- **Maps:** no run events (`MapExpanded`, an item's `BranchStarted` and `BranchCompleted`). A node an item's child gives up on runs on, its result dropped, as any node does here: an item winds down at its child's level, not inside a node.
- **Subgraphs:** no signal for an outer level (`LevelSignals`: a resume's signal always reaches the innermost level). The child's mappers can't raise, as Rust's can't. A wait for a token wakes every 5 ms to look at it; a timeout and a deadline wake it exactly. Both are read against the wall clock.
- **Streaming:** no `recover_streaming` (this engine has no durable runs), no async handlers or emits (`emit_token` is Rust's `emit_token_blocking`), and no `StreamContext` made by hand (`StreamContext::channel`).

### Wire formats

As in 0.4.0, and an end writes `ended` checkpoints: `1.4.0`, or `1.6.0` for a thread with a graph identity. A cancelled run writes `cancelled` checkpoints: `1.2.0`, `1.3.0` with a decision, or `1.6.0` with a graph identity. A run that stops inside a subgraph writes a nested checkpoint: `1.1.0`, or the version its levels' content needs (`1.2.0` with a cancelled level, `1.3.0` with a decision, `1.6.0` with an identity), each nested level with its own chain's version. An export of a graph with a subgraph holds the child's definition (`kind: "subgraph"`, `graph`). A level with a group's `join` exports `1.2.0`, and one with a map `1.3.0` (the template under `graph`), unless it needs a later version. The SQLite checkpoint log stays at version `2`.

## 0.4.0 (2026-12-20)

The same engine on Mojo 1.3. Nothing it does, reads or writes changed. It still ports Strata `1.0.0`, and now needs Mojo 1.3 (pinned in `pixi.toml`); 0.3.0 doesn't compile on 1.3. It is a new minor version because code built with it must move to Mojo 1.3 too, which 1.3's own changes can break (`String.find`, for one, now returns an `Optional`).

### Changed

- **Mojo 1.3.** Three places read a value in a call whose result is assigned into it, which 1.3 refuses as aliasing: the clock's zero padding, and `schema_version` after a migration and on a saved checkpoint. The reflection, C-text and numeric-limit names 1.3 renamed (`FieldAt`, `ImmAnyOrigin`, `StringSpan`, `Int.max`) replace the deprecated ones, so the build has no warnings. `mojo format` from 1.3 changes nothing.
- **Handlers still can't capture.** 1.3 adds closures with capture lists, but each is a type of its own, which a graph's handler slots (`thin` functions) refuse. What a handler needs still comes in the state or its context.

### Wire formats

The same as 0.3.0.

## 0.3.0 (2026-12-20)

What a service needs to keep running when things go wrong and graphs change: nodes that retry and fall back, and graphs that know which threads are theirs. It still ports Strata `1.0.0` and needs Mojo 1.2.

### Added

- **Retries and fallbacks** (`strata/recovery.mojo`), a port of Rust's `RecoveryPolicy`: `add_fallible_node(name, handler)` takes a handler that raises a `NodeError` (`transient`, `fatal` or `transient_after` a hint in milliseconds), plain or with a `NodeContext`, and `set_recovery_policy(name, policy)` sets `retry(n)`, `with_backoff(initial_ms, max_ms, jitter)` (`BackoffJitter.full()`, `equal()` or `none()`) and `with_fallback(node)`. A transient failure is retried from the state the node started with, after the backoff or the failure's hint capped at the max; a fatal one, or one that runs out of retries, goes on at the fallback with that state, and the fallback's `NodeContext.last_failure()` gives the `NodeFailure`; with no fallback the run fails with `NodeFailed` and the attempts made. Retries count as one hop; a fallback is a hop of its own. `NodeContext.attempt()` now counts the retries.
- **Fallible groups**: `ParallelBranches.fallible_branch(name, handler)`, and a recovery policy on a group. As in Rust, a group's failure names every branch that had failed when it gave up, and is fatal if any of them was, otherwise transient with the longest hint; a retry runs every branch again.
- **Failed checkpoints** record `error_kind` `transient` or `fatal`, `attempts` with the retries, and `strata.retry_after_ms` when the final failure carried a hint, as Rust's do; a run that gives up after retrying writes the shared `checkpoint-lifecycle/failed.json` exactly.
- **Graph identity** (`design/31-Graph-Identity.md`), a port of Rust's: `CompileOptions.with_graph_id(id)`, `with_graph_version(version)` and `with_migration(f)`, and `CompiledGraph.identity()` and `owns(checkpoint)`. A graph with an identity writes it as `graph` on every checkpoint (`schema_version` `1.6.0`; a graph without one writes what it did before). A resume checks it after the thread's version, status and earlier resume, and before anything else: another id is refused, and so is another version unless the migration takes the thread; a graph with no identity refuses a thread that has one; a thread with none resumes under any graph. The migration gets the stored checkpoint and returns it as this version resumes it, or None to refuse; the engine keeps the stored thread id and stamps it with this graph's identity. Unlike Rust's, a migration may raise, which refuses the thread with its message. `compile()` refuses a blank id or version, and a version or a migration without an id, with Rust's messages. The shared `checkpoint-lifecycle/identified.json` is what a live freeze writes.
- **Definitions with an identity**: a compiled graph's `to_definition()` has its `identity` (`1.5.0`, or `1.6.0` with a boundary). `definition_to_json` writes each level's identity, and subgraph levels, so the shared `graph-export/identity.json` reads and writes back unchanged.
- **Export and compile**: a fallback is a guarded `on_failure` edge in `to_definition()`, after the ordinary edges and before reject routes, so the export matches the shared `graph-export/fallback-pipeline.json`. `compile()` refuses a policy on a name that isn't a fallible node, a fallback to a missing node and a backoff whose max is below its initial delay, with Rust's messages and in Rust's order.

### Not in 0.3.0

What 0.2.0 left out, less retries, fallbacks and backoff, plus:

- **Failures:** no node timeouts, and a run can't be cancelled while it waits out a backoff: a Mojo thread can't be stopped.
- **A node's context:** a group's branches still don't get one, so a group used as a fallback can't hand `last_failure` to its branches.
- **Graph identity:** no nested levels (there are no subgraphs to run yet), no ending a thread, event signals or wake driver to check it, no run events, and no `check_shape` of a definition's identity.

### Wire formats

As in 0.2.0: the same checkpoint and graph definition versions are read, and the SQLite checkpoint log stays at version `2`. What is written changes:

- **Checkpoints:** a graph with an identity writes `1.6.0`, with a `graph` object on every checkpoint. A graph without one writes what 0.2.0 wrote. A failed checkpoint's `error_kind` can now be `transient`, and its metadata can carry `strata.retry_after_ms`.
- **Graph definitions:** a compiled graph with an identity exports `1.5.0` (`1.6.0` with an interrupt boundary), with an `identity` object; a fallback is a guarded `on_failure` edge. `definition_to_json` now writes subgraph levels and each level's identity.

## 0.2.0 (2026-12-19)

What a human-in-the-loop service needs from the engine: a node that reads the decision that resumed it, and a way to find the threads waiting for one. It still ports Strata `1.0.0` and needs Mojo 1.2.

### Added

- **A node's context** (`strata/context.mojo`): `add_node(name, handler)` also takes a `def(var S, NodeContext) raises -> S`. The node gets its thread id, its name and attempt, and `decision()`, the answer to the most recent interrupt boundary of its level, as Rust's `NodeContext::decision` gives it: set by the resume that answered the boundary, kept by a retry of a failed checkpoint, replaced by the next boundary answered. A group's branches don't get one yet.
- **Listing threads and reading a log** (`strata/query.mojo`): both stores implement `CheckpointQuery`, a port of Rust's. `list_threads(ThreadQuery)` gives a page of `ThreadSummary`s, newest first, filtered by state, metadata, a time window, `due_by` and the writing graph, with a cursor in the format every engine and the CLI share; `get_log` gives a thread's checkpoints, oldest first. Both stores answer the shared `checkpoint-query/cases.json`. Times are the stored text (`YYYY-MM-DDTHH:MM:SSZ`), and a query refuses any other shape. The SQLite store lists a delta or offloaded row by the version it restores to, as Rust's does, but still won't load one.

### Not in 0.2.0

What 0.1.0 left out, less thread listing, plus:

- **A node's context:** a group's branches don't get one, and it has none of Rust's cancellation, stream, history, services or run metadata.
- **Stores:** the SQLite store has no leases, purging, group commit, deltas, value offload or read-only opens.

### Wire formats

As in 0.1.0: the same checkpoint and graph definition versions are read and written, and the SQLite checkpoint log stays at version `2`. Added:

- **Thread listing cursors:** base64url, without padding, of the compact JSON `["updated_at","thread_id"]`, the format Rust's and .NET's stores give and take.
- **Listing:** the SQLite store lists a row stored as a delta or with offloaded values (`1.8.0`, `1.9.0`) by the `checkpoint_version` its envelope records, as Rust's does. Loading one is still refused.

## 0.1.0 (2026-12-16)

The first version: a Mojo engine that builds, checks and runs Strata state graphs durably. The Rust and .NET engines and the `strata` CLI read the checkpoints it writes, and it reads theirs. It ports Strata `1.0.0` and needs Mojo 1.2 (pinned in `pixi.toml`).

### What it has

- **Graphs** (`strata/graph.mojo`): `StateGraph[S]`, with plain and conditional edges tried in the order added, and a hop limit. `compile()` runs a port of Rust's validator (`strata/validate.mojo`): all 11 `STRATA_ERR_*` checks, in Rust's order and with its messages. It gives Rust's verdict on all 25 `graph-validation` fixtures.
- **Durable runs:**
  - `run(thread_id, state, store)` saves a `failed` checkpoint when a node fails or the hop limit is reached.
  - `add_interrupt_boundary` stops a run with an `interrupted` checkpoint.
  - `resume(thread_id, signal, store)` continues it with a `HumanSignal`'s overrides and decision, or re-runs the node a failed or cancelled checkpoint stopped at. It refuses what Rust refuses, with Rust's messages.
  - `add_interrupt_boundary_with_reject` sends a rejection somewhere else.
- **Parallel groups** (`strata/parallel.mojo`): `add_parallel_group`, whose branches run at once on POSIX threads. The reducer merges their results in declaration order, and Rust's default `All` join fails the group at the first branch that fails.
- **Checkpoint stores:**
  - `InMemoryCheckpointStore`.
  - `SqliteCheckpointStore`, in the same file Rust's, .NET's and the CLI's SQLite stores use. A file one of them wrote opens and resumes here, and `strata thread list` reads a file written here.
- **JSON:**
  - A strict reader and writer (`strata/json.mojo`) that writes values back unchanged.
  - State structs written and read through reflection (`strata/state.mojo`).
  - Checkpoints and graph definitions read at every level.
  - A graph built here exported as Rust exports it (`definition_to_json`), for `strata graph validate`.

### Not in 0.1.0

- **Failures:** no retries, fallbacks or backoff. A node that fails fails the run after one attempt.
- **Node kinds:**
  - A parallel group's options: a concurrency limit, branch timeouts, the other joins and partial results.
  - Subgraphs, maps and waits are read from a definition, but can't be built or run, and the export refuses them.
- **Runs:** no streaming, cancellation, timeouts or run events.
- **Stores:**
  - The SQLite store has no leases, thread listing, purging, group commit, deltas, value offload or read-only opens.
  - There are no Postgres or Redis stores.
- **AI:** no MCP, model clients or generated tool schemas.
- **Handlers:** handlers, conditions, branches and reducers can't capture variables. Mojo 1.2 keeps only plain functions in a list, so whatever they need comes in the state.

### Wire formats

- **Checkpoints** (`checkpoint.schema.json`):
  - Reads `schema_version` `1.0.0` to `1.7.0`.
  - Writes the lowest version a checkpoint's content needs, as Rust's `checkpoint_version_of` does. A run here writes `1.0.0`, or `1.3.0` once a checkpoint carries a human decision.
  - A row stored as a delta or with offloaded values (`1.8.0`, `1.9.0`) is refused.
- **Graph definitions** (`graph-definition.schema.json`):
  - Reads every node kind.
  - Writes `1.0.0`; `1.1.0` with a parallel group; `1.6.0` with an interrupt boundary.
- **SQLite checkpoint log:**
  - The `checkpoints` component is at version `2`.
  - An older file is migrated when it is opened. A file at a newer version is refused.
