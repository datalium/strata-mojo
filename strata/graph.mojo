"""Graphs that run: nodes that take a state and return a new one, joined by edges.

A port of the parts of Rust's `strata-core/src/graph.rs`, the executor loop in `checkpoint.rs` and
`subgraph.rs` that a Mojo graph can hold, at Strata v1.0.0. This module is `CompiledGraph`, which
runs a graph; `StateGraph` builds one (`strata.builder`), `CompileOptions` is `strata.options`, and
how a run ends is `strata.result` and `strata.errors`. What follows is what each part does to a run:

- `StateGraph[S]` is built with `add_node`, `add_edge`, `add_conditional_edge` and
  `set_entry_point`. The first node added is the entry point, unless one is set. Adding a name
  again replaces its handler and keeps its place.
- `compile()` checks the graph with `strata.validate` and raises with the same message a refused
  compile gives in Rust and .NET.
- `run(state)` starts at the entry point. After each node it tries that node's edges in the order
  they were added and follows the first that matches: a conditional edge when its condition holds
  for the new state, a plain edge always. A node with no edges ends the run. A node with edges
  of which none matched fails it (`NoMatchingEdge`).
- `CompileOptions.with_max_node_hops(n)` stops a run before it would start node `n + 1`
  (`HopLimitExceeded`), as Rust's loop circuit breaker does. There is no limit by default.
- `run(thread_id, state, store)` is a run of a thread, as Rust's `run` is. A run that fails at a
  node or at the hop limit saves a `failed` checkpoint to `store` before it returns, as Rust's
  does: it holds the last state a node committed, is suspended at the node that failed (or that
  the limit refused to start), whose name is also its `next_node`, and says why in `metadata`:
  `error` (the message), `error_kind` (`fatal` or `transient`, or `hop_limit`), `attempts` (for a
  node that failed, retries included), `strata.retry_after_ms` (when the final failure carried a
  hint) and, while the graph has a hop limit, `strata.hops` (the nodes started before that one).
  A run that completes, or that no edge matched, saves nothing, as a run that isn't durable saves
  nothing in Rust. A store that raises fails the run (`Store`), and so does a state that can't be
  written as JSON (`ExecutionAborted`).
- `add_interrupt_boundary(name)` makes a node an interrupt boundary (STRATA-SPEC-002): once it
  finishes, a run of a thread picks the edge it would follow, saves an `interrupted` checkpoint
  whose `next_node` is that edge's node (none when the node has no edges), and returns
  interrupted, with the state. A name that isn't a node never triggers, as in Rust.
- `resume(thread_id, signal, store)` continues a thread from its latest checkpoint: an
  interrupted one at its `next_node`, a failed or cancelled one at the node that stopped, with
  the last committed state. Everything that can refuse it is checked before anything is written,
  with Rust's messages: no checkpoint, a `schema_version` this build doesn't read, a running,
  ended or completed thread, a checkpoint already resumed, another graph's thread (see
  `with_graph_id` below), a wait for an event or a timer, a bad `strata.hops`, nowhere to resume
  at, overrides that don't fit the state, and a child nested under a node that isn't a subgraph.
  Then it stamps the checkpoint's `resumed_at` through `save_if_latest`, so of two resumes of one
  checkpoint only one goes on.
  The signal's overrides replace top-level fields of the saved state; answering a boundary
  records a `decision` that every checkpoint the run writes afterwards carries, while a resume
  of a failed or cancelled checkpoint keeps the decision it had. The hop count goes on from
  `strata.hops`. Reading the state back needs a default to fill, so `resume` needs a
  `Defaultable` state type, as `strata.state.parse_state` does.
- `end(thread_id, store)` and `end_with(thread_id, ThreadEnd.by(who), store)` end a thread where
  it stands (`design/28-Ending-A-Thread.md`), as Rust's do: a thread waiting at a boundary (at
  any depth, and whatever it waits for), stopped by a failure or a cancellation, or left
  `running`, gets an `ended` checkpoint, which no resume takes. Every level becomes `ended`,
  keeping where it stood (a running level's next node), its state, its decision and its graph,
  with no `next_node` and no wait, and with the stored caller keys plus `strata.end_reason`
  (`requested`) and `strata.ended_by` as metadata; the stopped run's engine keys aren't carried
  over. The result is cancelled (`CANCEL_ENDED`), with the state and where it stood. Ending an
  ended thread returns the same result and writes nothing. Refused with `ExecutionAborted`, and
  nothing written: no checkpoint, a `schema_version` this build doesn't read, a resumed thread
  (it may still be running), a completed one, another graph's thread (the identity rules a
  resume follows, migration included), and a state that doesn't read back. The save goes
  through `save_if_latest`: if the thread changed since it was loaded, the end loads it again
  and decides again, at most three times. There are no leases, so nothing stops a running
  thread's run, if it is alive after all, from writing after the end, as in Rust without one.
- `add_interrupt_boundary_with_reject(name, on_reject)` gives a boundary a reject route
  (`design/21-Typed-Human-Signals.md`): a resume that answers the boundary's own interrupted
  checkpoint with `is_approved` false continues at `on_reject` instead of `next_node`, its
  overrides applied and its decision recorded. An approval, a boundary with no route, and a failed
  or cancelled checkpoint go on as before. A boundary with no outgoing edge freezes with no
  `next_node`: an approval of it is refused, and a rejection takes the route. The route is a
  guarded `on_reject` edge in `to_definition()`, after the ordinary edges, in node declaration
  order, so `compile()` refuses one to a node that doesn't exist, or on a name that isn't a node,
  as a dangling edge; a run never routes over it. Marking a boundary again replaces its route, and
  `add_interrupt_boundary` removes it. The route isn't saved in the checkpoint: a resume uses the
  graph's current one.
- `add_parallel_group(name, branches, reducer)` adds a parallel group (`strata.parallel`,
  `design/14-Parallel-Execution.md`): a node whose branches all start from the state it was given
  and run at once, each on a thread of its own, and whose `reducer` merges what they return. To
  the rest of the graph it is one node: its edges, boundary, hop and failure are a node's. At the
  first branch seen to fail the group fails at once (`NodeFailed` at the group, one attempt,
  `branch 'b': bad input`), and the failed checkpoint holds the state the group started with.
  Branches aren't saved: a resume runs the whole group again. `compile()` refuses a group with no
  branches, or two of one name, with Rust's messages, before it checks the graph's structure.
  Adding a name again, as a node or a group, replaces what it was.
- `add_parallel_group_with(name, branches, reducer, options)` and
  `add_parallel_group_with_outcomes(name, branches, reducer, options)` add a group run as
  `ParallelGroupOptions` say (`design/26-Parallel-Group-Controls-And-Joins.md`): a concurrency
  limit, a timeout per branch, a join (all, first success, first matching, a quorum) and what a
  join that can't be met does (`strata.parallel` has the rules). The second reducer gets every
  branch's outcome and how the join went. A join other than the default is exported as the
  group's `join`, and puts its level at `schema_version` '1.2.0'. `compile()` refuses, after a
  group's branch checks, a limit below 1 and a branch timeout below 1 ms, with Rust's messages,
  and the structural check refuses a quorum the group can't meet (`STRATA_ERR_INVALID_QUORUM`).
- `set_node_metadata(name, metadata)` describes a node of any kind in the exported definition,
  and `ParallelBranches.set_metadata(branch, metadata)` a group's branch, as Rust's
  (`design/22-Graph-Structure-In-Definitions.md`): string keys and values, such as the agent a
  node runs, which the engine never reads, exported with their keys sorted. Setting it again
  replaces it, and adding the node again keeps it. `compile()` refuses, after the timeouts,
  metadata for a name that isn't a node (in name order), then for a branch its group doesn't
  have (groups in node order), an empty key and a key starting `strata.`, with Rust's messages.
  The export leaves out metadata for a name that isn't a node or a branch.
- `add_fallible_node(name, handler)` adds a node whose handler raises a `NodeError`
  (`strata.recovery`: transient, fatal, or transient after a hinted wait), and
  `set_recovery_policy(name, policy)` says what its failure leads to, as Rust's
  `RecoveryPolicy` does (`design/04-Error-Recovery.md`, `design/25-Retry-Backoff.md`): a
  transient failure is retried up to `max_retries` more times, each attempt from a copy of the
  state the node started with, after the policy's backoff if it has one; then, or at once for a
  fatal failure, the run goes on at the policy's fallback with that state, the fallback's
  `NodeContext.last_failure()` saying why; with no fallback the run fails (`NodeFailed`, the
  attempts made). Retries are part of the node's hop; the fallback is a hop of its own. A
  parallel group is fallible too: its failure is fatal unless a retry could meet its join (for
  the default join, unless no failed branch's was fatal), and a retry runs every branch again. The fallback is a guarded `on_failure` edge in
  `to_definition()`, after the ordinary edges and before the reject routes, in node declaration
  order. `compile()` refuses, after the group checks and in node order, a policy on a name that
  isn't a fallible node, a fallback to a node that doesn't exist, and a backoff whose max is
  below its initial delay, with Rust's messages. A resume of a failed node runs it again under
  its policy, from its first attempt.
- `CompileOptions.with_graph_id(id)` / `with_graph_version(version)` give the graph an identity
  (`design/31-Graph-Identity.md`), as Rust's do: every checkpoint it writes carries it as `graph`
  (and so is `schema_version` '1.6.0'), and its `to_definition()` has it as `identity`. A resume
  then refuses, before anything is written, a thread another graph id wrote, one this id wrote at
  another version, and a graph with no identity refuses any thread that has one. A thread with no
  identity (written before identities, or by a graph without one) is resumed by any graph. A
  migration (`with_migration`) takes another version's thread: it is given the checkpoint and
  returns it as this version resumes it, which gets the stored thread id and this graph's
  identity, and every later check, and the stamp, use it. `owns(checkpoint)` says, without
  resuming, whether the graph takes a thread. `compile()` refuses a blank id or version, and a
  version or a migration without an id, with Rust's messages.
- `run(state)` is a run with no thread, which saves nothing. At a boundary it stops and returns
  interrupted, with nothing to resume from.

A handler is a `def(var S) raises -> S`, or a `def(var S, NodeContext) raises -> S` for a node
that reads its context (`strata.context`): the thread, its own name, and the decision of the
boundary last answered. A condition is a `def(S) -> Bool`. All are `thin`: Mojo 1.2 can keep a
function in a list only when it captures nothing, so a handler gets what it needs from the state
and its context. A handler added with `add_node` that raises fails the run (`NodeFailed`, one
attempt, `error_kind` `fatal`), with the handler's own message; it is never retried.

- `run_with`, `resume_with` and `end_with` take `strata.context.RunOptions`, as Rust's do: its
  metadata is stamped on every checkpoint the run writes, beside the engine's keys (it shares
  the `metadata` map, so the engine's keys and the `strata.` prefix are refused), and handed to
  every node as `NodeContext.metadata()`. A resume and an end settle theirs from the caller keys
  of the checkpoint they loaded, as stored, with the options' laid over them; the resume's stamp
  keeps the stored metadata. Its run id is every node's `NodeContext.run_id()`, or a fresh UUID
  v7 per run (`strata._ids`). Its hop limit replaces the compiled one for that run, and a level
  with a limit in effect records `strata.hops`. Options `RunOptions.validate` refuses fail the
  call with `ExecutionAborted` before anything is loaded or written.
- `set_timeout(node, ms)` limits each attempt of a node (`design/17-Async-Execution.md`), as
  Rust's does: an attempt that runs over is a transient failure, `node '<name>' timed out after
  <n> ms`, which a fallible node's policy retries (with the whole timeout again) or falls back
  from, and which fails any other node's run with a `failed` checkpoint. On a parallel group it
  covers the whole group. `compile()` refuses, after the recovery policies, a timeout on a name
  that isn't a node and one below 1 ms, in node order and then byte order.
- `RunOptions.with_cancellation(token)` and `with_deadline(ms)` stop a run (`strata.cancel`), as
  Rust's do: the run is checked before each node starts (before the hop limit), before each
  retry, and while each node runs. A stopped run saves a `cancelled` checkpoint at the node that
  was running or about to start, holding the state that node started with, with `next_node` the
  same node, the run's metadata, `cancel_reason` (`requested`, or `deadline` when only the
  deadline passed) and, under a hop limit, `strata.hops`; it returns cancelled
  (`CANCEL_REQUESTED` or `CANCEL_DEADLINE`) with that state. A cancellation isn't a failure: no
  retry or fallback follows it. A resume takes a cancelled checkpoint as it takes a failed one,
  once, re-entering the node at its first attempt. A run or resume started already stopped runs
  nothing (a resume stamps its checkpoint first) and saves its `cancelled` checkpoint at the node
  it would have started. A cancellation that comes while a boundary's checkpoint is saved lets
  the save finish, and the run returns interrupted.
- The engine never waits for an attempt it gave up on (`strata._attempt`): an attempt that a
  timeout, a token or a deadline can stop runs on a thread of its own, which the engine stops
  waiting for the moment one of them fires. A thread can't be stopped, so the handler runs on,
  its result dropped, and its `NodeContext.cancellation()` is cancelled so it can stop by itself.
  A node nothing can stop runs on the caller's thread, as before.

- `add_subgraph(name, child, input, output)` runs a compiled graph whose state is another type as
  one node (`design/15-Subgraph-Composition.md`, `design/16-Nested-Interrupts.md`), as Rust's
  `run_subgraph` does: `input` makes the child's state from the node's, the child runs at a level of
  its own (its checkpoints named after the node, its nodes' paths under it, the outermost thread in
  their contexts, its own hop limit), and `output` folds its result into the state the node started
  with. The child runs against a store that keeps only its last checkpoint (`strata._subgraph`'s
  `_CaptureStore`): a child that freezes at a boundary freezes the run at the node, which is its own
  `next_node`, nesting that checkpoint; one that fails at a node fails the node, transient when the
  child recorded a transient failure and fatal otherwise, with its `failed` checkpoint nested in the
  parent's; any other failure is fatal and nests nothing. A child isn't given up on: it runs on the
  caller's thread with the run's token and deadline and the node's timeout among what stops it
  (`Stops.within`), so when one fires it stops at its own node and hands back a `cancelled`
  checkpoint, `cancel_reason` `timeout` when only the node's timeout fired. The parent nests it in
  its own `cancelled` checkpoint, or, for a timeout, in the `failed` one of a transient failure. A
  resume of a nested checkpoint checks every level (`_check_resume`, `_adopt`), then re-enters each
  subgraph node with its child's checkpoint, which each retry of the node re-enters too; only the
  innermost level gets the signal's overrides and records its decision. A run resuming into a
  subgraph node isn't stopped before it, so a stopped resume re-enters every level and stops at the
  innermost.
- `add_map(name, items, key, child, input, reducer)`, `add_map_with(..., options)` and
  `add_map_with_outcomes(..., options)` add a map (`strata.map`, `design/27-Map-Fan-Out.md`), as
  Rust's: one node that runs a compiled child graph once per item of a list read from its state,
  each item named by its key and run at a level of its own (`<map>/<key>/<node>`), on the
  parallel group's runner with `MapOptions` (a group's options, the limit bounded at 8 by default,
  and `max_items`). Bad keys and too many items fail it fatally before any item starts. Its items
  wind down: when the map gives up on one, or the map itself is stopped (`Stops.for_item`), the
  item's child stops at its own node and the map waits for it. A stopped map is a stopped node: a
  `cancelled` checkpoint, or for its own timeout a transient failure, nesting nothing.
  `compile()` refuses, after the groups' checks, a map's limits below 1 and a child with an
  interrupt boundary at any depth, with Rust's messages. A level with a map exports
  `schema_version` '1.3.0'.
- `run_streaming` and `resume_streaming` (STRATA-SPEC-001, `strata.streaming`), as Rust's: the run
  goes on a thread of its own (`strata.streaming`'s `_streaming_main`) and returns a `StreamingRun`,
  which borrows the store and reads the run's bounded channel (`strata._channel`). The run's
  `StreamContext` rides in its scope (`_RunScope.stream`) down to every level and item, and each
  node's is named by its path. `_execute` sends each node's `node_start` (after the hop count,
  before anything else runs), `retry` before a backoff, `error` when the node gives up, and
  `node_end` once the node's state is committed, before routing. These wait for room while the run
  isn't stopped (`strata.streaming`'s `_tell`); a stopped run cancels at a node whose start found no
  room, except one resumed into. Without a stream, a node that needs one (`_needs_stream`) is
  refused before it runs.

Not here yet: boundary timeouts, signals for outer levels, durable runs (a `running` checkpoint
after each node), leases, waits, and the rest of Rust's run options (history, services, an observer, a
lease, a scheduler). A failed run's result keeps no state, as in Rust, where the last committed
state is in the failed checkpoint.
"""

from std.collections import Dict
from std.iter import downcast

from strata._attempt import NodeWork, Stops, attempt, wait_out
from strata._ids import uuid_v7
from strata._subgraph import Subgraph, SubgraphCall, SubgraphOutcome
from strata.builder import StateGraph
from strata.checkpoint import (
    SCHEMA_VERSION,
    STATUS_CANCELLED,
    STATUS_COMPLETED,
    STATUS_ENDED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    STATUS_RUNNING,
    WAIT_EVENT,
    WAIT_TIMER,
    Checkpoint,
    CheckpointLevel,
    GraphIdentity,
    HumanDecision,
    checkpoint_version_of,
    _is_supported_checkpoint_version,
    _version_text,
)
from strata.clock import now_utc
from strata.context import NodeContext, RunOptions, _caller_metadata
from strata.definition import (
    BOUNDARY_GRAPH_SCHEMA_VERSION,
    IDENTITY_GRAPH_SCHEMA_VERSION,
    GraphDefinition,
)
from strata.errors import StrataError
from strata.map import _MapNode
from strata.options import HOPS_KEY, CompileOptions, Migration
from strata.parallel import _ParallelGroup
from strata.recovery import (
    RETRY_AFTER_KEY,
    NodeError,
    NodeFailure,
    RecoveryPolicy,
    _jitter_sample,
)
from strata.result import (
    CANCEL_DEADLINE,
    CANCEL_ENDED,
    CANCEL_REASON_KEY,
    CANCEL_REQUESTED,
    CANCEL_TIMEOUT,
    Cancellation,
    GraphExecutionResult,
    Interruption,
    ThreadEnd,
)
from strata.signal import HumanSignal, _apply_overrides
from strata.state import parse_state, state_to_json
from strata.store import CheckpointStore, LatestCheckpoint
from strata.streaming import (
    StreamChunkType,
    StreamContext,
    StreamingRun,
    _StreamingTask,
    _streaming_main,
    _tell,
)


comptime _END_ATTEMPTS = 3
"""How many times an end loads a thread that changed under it before giving up."""


@fieldwise_init
struct _RunScope(Copyable):
    """What every node and checkpoint of one run, resume or end shares."""

    var thread_id: String
    """The outermost thread, which every node at every depth is told; empty in a run with no
    thread."""
    var level_id: String
    """The thread id this level's checkpoints carry: `thread_id` at the outermost level, the
    subgraph node's name in its child."""
    var prefix: String
    """What this level's node paths start with: empty at the outermost level, `Work/` in the
    child of the subgraph node `Work`."""
    var run_id: String
    var metadata: Dict[String, String]
    """The run's caller metadata, settled: a resume's with the stored caller keys under it."""
    var hop_limit: Optional[Int]
    """The limit in effect: the run's own, or the compiled one."""
    var stops: Stops
    """What can stop the level: the run's token and deadline, and the timeouts of the subgraph
    nodes it runs inside."""
    var stream: Optional[StreamContext]
    """The run's stream, in a run that streams: each node's chunks are named `prefix` + its
    name."""

    def cancel_reason(self) -> String:
        """Why a stopped level stopped, as Rust's `wire_reason`: `requested` when the run's token
        was cancelled, even if its deadline passed too, then `deadline`, and otherwise `timeout`:
        an enclosing subgraph node's timeout stopped this level while the run goes on.
        """
        if self.stops.requested():
            return CANCEL_REQUESTED
        if self.stops.past_deadline():
            return CANCEL_DEADLINE
        return CANCEL_TIMEOUT

    def checkpoint_metadata(
        self, var engine: Optional[Dict[String, String]]
    ) -> Optional[Dict[String, String]]:
        """What a checkpoint of this run holds in `metadata`, as Rust's
        `run_metadata::for_checkpoint`: the run's keys and `engine`'s, which can't collide, or
        `engine` alone (None when it is) when the run has none."""
        if len(self.metadata) == 0:
            return engine^
        var merged = self.metadata.copy()
        if engine:
            for entry in engine.value().items():
                merged[entry.key] = entry.value
        return merged^


struct CompiledGraph[S: Copyable & Deinitable](Copyable, Movable):
    """A checked graph, ready to run. Node and edge names are resolved to indices once, here.
    A copy shares its subgraphs' children.
    """

    var _definition: GraphDefinition
    var _max_node_hops: Optional[Int]
    var _identity: Optional[GraphIdentity]
    var _migration: Optional[Migration]
    var _entry: Int
    var _names: List[String]
    var _handlers: List[Optional[StateGraph[Self.S].Handler]]
    """For each node, its handler; None for a group or a node that takes a context."""
    var _context_handlers: List[Optional[StateGraph[Self.S].ContextHandler]]
    """For each node, its handler that takes a context; None for any other node."""
    var _fallible_handlers: List[Optional[StateGraph[Self.S].FallibleHandler]]
    var _fallible_context_handlers: List[
        Optional[StateGraph[Self.S].FallibleContextHandler]
    ]
    var _policies: List[RecoveryPolicy]
    """For each node, its recovery policy: the default for a node with none."""
    var _fallbacks: List[Int]
    """For each node, its policy's fallback node; -1 for none."""
    var _groups: List[Optional[_ParallelGroup[Self.S]]]
    """For each node, its group; None for a plain node."""
    var _timeouts: List[Optional[Int]]
    """For each node, its timeout in milliseconds; None for none."""
    var _subgraphs: List[Optional[Subgraph[Self.S]]]
    """For each node, its child graph; None for a node that isn't a subgraph."""
    var _maps: List[Optional[_MapNode[Self.S]]]
    """For each node, its map; None for a node that isn't a map."""
    var _edges_from: List[List[Int]]
    """For each node, its edges' indices in the order they were added."""
    var _edge_to: List[Int]
    var _conditions: List[Optional[StateGraph[Self.S].Condition]]
    var _boundary: List[Bool]
    """For each node, whether it is an interrupt boundary."""
    var _reject_routes: Dict[String, String]
    """Each boundary's reject route, by boundary name. Not an edge a run routes over."""
    var _streaming_handlers: List[Optional[StateGraph[Self.S].StreamingHandler]]
    var _needs_stream: List[Bool]
    """For each node, whether it runs only in a run that streams: a streaming node, a group with
    a streaming branch, or a subgraph or map whose child needs one, as Rust's `needs_stream`."""

    def __init__(
        out self, graph: StateGraph[Self.S], options: CompileOptions
    ) raises:
        self._definition = graph.to_definition()
        self._identity = options.identity()
        self._migration = options.migration
        if self._identity:
            # Rust's `graph_version_of`: a boundary needs '1.6.0', an identity '1.5.0'.
            ref exported = self._definition.levels[0]
            exported.identity = self._identity.copy()
            if exported.schema_version != BOUNDARY_GRAPH_SCHEMA_VERSION:
                exported.schema_version = IDENTITY_GRAPH_SCHEMA_VERSION
        self._reject_routes = graph._reject_routes.copy()
        self._max_node_hops = options.max_node_hops
        self._names = List[String]()
        self._handlers = List[Optional[StateGraph[Self.S].Handler]]()
        self._context_handlers = List[
            Optional[StateGraph[Self.S].ContextHandler]
        ]()
        self._fallible_handlers = List[
            Optional[StateGraph[Self.S].FallibleHandler]
        ]()
        self._fallible_context_handlers = List[
            Optional[StateGraph[Self.S].FallibleContextHandler]
        ]()
        self._policies = List[RecoveryPolicy]()
        self._fallbacks = List[Int]()
        self._groups = List[Optional[_ParallelGroup[Self.S]]]()
        self._timeouts = List[Optional[Int]]()
        self._subgraphs = List[Optional[Subgraph[Self.S]]]()
        self._maps = List[Optional[_MapNode[Self.S]]]()
        self._streaming_handlers = List[
            Optional[StateGraph[Self.S].StreamingHandler]
        ]()
        self._needs_stream = List[Bool]()
        self._edges_from = List[List[Int]]()
        var ids = Dict[String, Int]()
        var routing = graph._routing_definition()
        ref top = routing.levels[0]
        for node in top.nodes:
            ids[node.name] = len(self._names)
            self._names.append(node.name)
            self._handlers.append(graph._handlers.get(node.name))
            self._context_handlers.append(
                graph._context_handlers.get(node.name)
            )
            self._fallible_handlers.append(
                graph._fallible_handlers.get(node.name)
            )
            self._fallible_context_handlers.append(
                graph._fallible_context_handlers.get(node.name)
            )
            self._streaming_handlers.append(
                graph._streaming_handlers.get(node.name)
            )
            var streams = (
                node.name in graph._streaming_handlers
                or node.name in graph._streaming_children
            )
            if node.name in graph._groups:
                ref group = graph._groups[node.name]
                streams = streams or group.branches.has_streaming_branch()
                self._groups.append(group.copy())
            else:
                self._groups.append(None)
            self._needs_stream.append(streams)
            self._policies.append(
                graph._policies.get(node.name, RecoveryPolicy())
            )
            self._timeouts.append(graph._timeouts.get(node.name))
            self._subgraphs.append(graph._subgraphs.get(node.name))
            self._maps.append(graph._maps.get(node.name))
            self._edges_from.append(List[Int]())
        for policy in self._policies:
            if policy.fallback:
                self._fallbacks.append(ids[policy.fallback.value()])
            else:
                self._fallbacks.append(-1)
        self._entry = ids[top.entry_point]
        self._edge_to = List[Int]()
        for index in range(len(top.edges)):
            self._edges_from[ids[top.edges[index].from_]].append(index)
            self._edge_to.append(ids[top.edges[index].to])
        self._conditions = graph._conditions.copy()
        self._boundary = List[Bool]()
        for node in top.nodes:
            self._boundary.append(node.is_boundary)

    def needs_stream(self) -> Bool:
        """Whether a run of this graph needs a stream (`run_streaming`): it has a streaming node,
        a group with a streaming branch, or a subgraph or map whose own child does, as Rust's
        `needs_stream`."""
        for streams in self._needs_stream:
            if streams:
                return True
        return False

    def max_node_hops(self) -> Optional[Int]:
        """The hop limit it was compiled with, or None for none."""
        return self._max_node_hops

    def identity(self) -> Optional[GraphIdentity]:
        """The identity it was compiled with (`CompileOptions.with_graph_id` /
        `with_graph_version`), or None for none."""
        return self._identity.copy()

    def owns(self, checkpoint: Checkpoint) -> Bool:
        """Whether this graph takes a thread whose latest checkpoint is `checkpoint`, as Rust's
        `owns`: its outermost level has no identity (written before identities, or by a graph
        without one), or this graph's id with this graph's version, or with any version when
        this graph has a migration (which may still refuse it)."""
        ref stored = checkpoint.levels[0].graph
        if not stored:
            return True
        if not self._identity:
            return False
        ref own = self._identity.value()
        return own == stored.value() or (
            own.id == stored.value().id and Bool(self._migration)
        )

    def to_definition(self) -> GraphDefinition:
        """What `StateGraph.to_definition` gave for the graph this came from, reject routes
        included, with the identity it was compiled with: a level with one is '1.5.0', or
        '1.6.0' with a boundary."""
        return self._definition.copy()

    def run(self, var state: Self.S) -> GraphExecutionResult[Self.S]:
        """Runs from the entry point until a node with no edges, and returns the final state; or
        stops at the first node that fails, has no matching edge, or would pass the hop limit.
        It has no thread, so it saves nothing, and at an interrupt boundary it stops and returns
        interrupted, with nothing to resume from.
        """
        var store = _NoStore()
        return self._execute[saves=False](
            self._scope(String(), RunOptions(), Dict[String, String]()),
            state^,
            store,
            self._entry,
            0,
            None,
            None,
        )

    def run[
        Store: CheckpointStore
    ](
        self, thread_id: String, var state: Self.S, mut store: Store
    ) -> GraphExecutionResult[Self.S]:
        """`run(state)` as thread `thread_id`: a run that stops at an interrupt boundary saves an
        `interrupted` checkpoint to `store`, and one that fails at a node or at the hop limit a
        `failed` one. The state is written with `strata.state.state_to_json`, so its type must
        be one that can be.
        """
        return self.run_with(thread_id, state^, store, RunOptions())

    def run_with[
        Store: CheckpointStore
    ](
        self,
        thread_id: String,
        var state: Self.S,
        mut store: Store,
        options: RunOptions,
    ) -> GraphExecutionResult[Self.S]:
        """`run(thread_id, state, store)` with `options`, as Rust's `run_with`: its metadata on
        every checkpoint the run writes and in every node's context, its run id, and its hop
        limit in place of the compiled one. Options that can't be used (`RunOptions.validate`)
        fail the run with `ExecutionAborted` before anything is written.
        """
        return self._run_with(thread_id, state^, store, options, None)

    def _run_with[
        Store: CheckpointStore
    ](
        self,
        thread_id: String,
        var state: Self.S,
        mut store: Store,
        options: RunOptions,
        stream: Optional[StreamContext],
    ) -> GraphExecutionResult[Self.S]:
        var refusal = options.validate()
        if refusal:
            return _refused[Self.S](refusal.value())
        return self._execute[saves=True](
            self._scope(thread_id, options, options.metadata, stream),
            state^,
            store,
            self._entry,
            0,
            None,
            None,
        )

    def _scope(
        self,
        thread_id: String,
        options: RunOptions,
        metadata: Dict[String, String],
        stream: Optional[StreamContext] = None,
    ) -> _RunScope:
        """The scope of a run of `thread_id` with `options` and its settled `metadata`, streaming
        to `stream` when it has one.
        """
        var hop_limit = self._max_node_hops
        if options.max_node_hops:
            hop_limit = options.max_node_hops
        return _RunScope(
            thread_id,
            thread_id,
            String(),
            options.run_id.or_else(uuid_v7()),
            metadata.copy(),
            hop_limit,
            Stops(options.cancellation, options.deadline_ms),
            stream.copy(),
        )

    def resume[
        Store: CheckpointStore
    ](
        self, thread_id: String, signal: HumanSignal, mut store: Store
    ) -> GraphExecutionResult[Self.S]:
        """Continues thread `thread_id` from its latest checkpoint in `store`, answered by
        `signal`: an interrupted checkpoint at its `next_node`, a failed or cancelled one at the
        node that stopped. A resume that is refused fails with `ExecutionAborted` and writes
        nothing; one that goes on first stamps the checkpoint's `resumed_at`, so it can't be
        resumed again.
        """
        return self.resume_with(thread_id, signal, store, RunOptions())

    def resume_with[
        Store: CheckpointStore
    ](
        self,
        thread_id: String,
        signal: HumanSignal,
        mut store: Store,
        options: RunOptions,
    ) -> GraphExecutionResult[Self.S]:
        """`resume` with `options`, as Rust's `resume_with`: the resumed run's metadata is the
        caller keys of the checkpoint it resumes with `options`' laid over them, on every
        checkpoint it writes and in every node's context. The stamp keeps the stored metadata.
        Options that can't be used are refused before anything is loaded.
        """
        return self._resume_with(thread_id, signal, store, options, None)

    def _resume_with[
        Store: CheckpointStore
    ](
        self,
        thread_id: String,
        signal: HumanSignal,
        mut store: Store,
        options: RunOptions,
        stream: Optional[StreamContext],
    ) -> GraphExecutionResult[Self.S]:
        comptime assert conforms_to(Self.S, Defaultable), (
            "resume reads the state back into a default one, so the state type"
            " must be Defaultable"
        )
        var options_refusal = options.validate()
        if options_refusal:
            return _refused[Self.S](options_refusal.value())
        var loaded: Optional[LatestCheckpoint]
        try:
            loaded = store.load_latest(thread_id)
        except e:
            return GraphExecutionResult[Self.S](
                error=StrataError.store(String(), String(e))
            )
        if not loaded:
            return _refused[Self.S](
                "no checkpoint found for thread '" + thread_id + "'"
            )
        var checkpoint = loaded.value().checkpoint.copy()
        var sequence = loaded.value().sequence
        # The run's metadata is settled from the checkpoint as stored, before a migration.
        var scope = self._scope(
            thread_id,
            options,
            _caller_metadata(checkpoint.levels[0].metadata, options.metadata),
            stream,
        )
        return self._resume_checkpoint[root=True](
            checkpoint^, sequence, signal, scope, store
        )

    def _resume_checkpoint[
        Store: CheckpointStore, root: Bool
    ](
        self,
        var checkpoint: Checkpoint,
        sequence: Optional[Int],
        signal: HumanSignal,
        run: _RunScope,
        mut store: Store,
    ) -> GraphExecutionResult[Self.S]:
        """Resumes `checkpoint`, a level of thread `run.level_id` and every level nested in it, as
        Rust's `resume_checkpoint_at`: at the outermost level (`root`) the thread's latest
        checkpoint, `sequence` in its log, which is stamped through `save_if_latest` before
        anything runs; in a subgraph's child the checkpoint nested in its parent's, which nothing
        stamps. Everything that can refuse it is checked first, at every level.
        """
        comptime assert conforms_to(Self.S, Defaultable)
        var thread_id = run.level_id
        var problem = self._resume_problem(checkpoint, thread_id, root)
        if problem:
            return _refused[Self.S](problem.value())
        # Then the graph that wrote it, at every level. Every check after this one, and the stamp,
        # use the checkpoint as this graph takes it: migrated, when another version wrote it.
        try:
            var adopted = self._adopt(checkpoint, thread_id, List[String]())
            if adopted:
                checkpoint = adopted.take()
        except e:
            return _refused[Self.S](String(e))
        # Everything else that can refuse the resume, at every level, before the checkpoint is
        # stamped, so a resume that can't start leaves the thread resumable.
        var refusal = self._check_resume(
            checkpoint, signal, thread_id, List[String]()
        )
        if refusal:
            return _refused[Self.S](refusal.value())

        # Checked: none of these can fail any more.
        ref top = checkpoint.levels[0]
        var hops = 0
        try:
            hops = _stored_hops(top)
        except:
            pass
        var nested = len(checkpoint.levels) > 1
        var route = self._route_for(checkpoint, signal)
        var start = route.or_else(top.next_node.or_else(String()))
        # With a child nested inside, this level's state is the one its subgraph node started
        # with, and the signal is the child's; with none, the signal's overrides apply here.
        var overrides = List[Tuple[String, String]]()
        var decided_overrides = String("{}")
        if not nested:
            try:
                overrides = signal.effective_overrides()
                decided_overrides = signal.overrides_json()
            except:
                pass
        var state: Self.S
        try:
            state = self._rehydrate(
                _apply_overrides(top.frozen_state, overrides)
            )
        except e:
            return _refused[Self.S](
                "failed to rehydrate state for thread '"
                + thread_id
                + "': "
                + String(e)
            )

        # Only a level interrupted at its own boundary is answered by this resume, and records
        # the human's decision; a failed or cancelled one, and one with a child nested inside,
        # keeps the decision it carries.
        var now = now_utc()
        var decision = top.decision.copy()
        if top.status == STATUS_INTERRUPTED and not nested:
            decision = HumanDecision(
                top.suspended_node.or_else(String()),
                signal.is_approved,
                signal.reviewer,
                decided_overrides,
                now,
            )
        comptime if root:
            var stamped = checkpoint.copy()
            stamped.levels[0].resumed_at = now
            try:
                if not store.save_if_latest(stamped^, sequence):
                    return _refused[Self.S](
                        "checkpoint for thread '"
                        + thread_id
                        + "' changed before it could be resumed: another"
                        " resume or end got there first"
                    )
            except e:
                return GraphExecutionResult[Self.S](
                    error=StrataError.store(start, String(e))
                )

        var current = self._index_of(start)
        if current < 0:
            return GraphExecutionResult[Self.S](
                error=StrataError.node_not_found(start)
            )
        var resume = Optional[_NestedResume]()
        if nested:
            resume = _NestedResume(_inner(checkpoint), signal.copy())
        return self._execute[saves=True](
            run, state^, store, current, hops, decision, resume^
        )

    def _check_resume(
        self,
        checkpoint: Checkpoint,
        signal: HumanSignal,
        thread_id: String,
        path: List[String],
    ) -> Optional[String]:
        """Why `checkpoint`, the level at `path` (empty at the outermost) of thread `thread_id`,
        can't be resumed with `signal`, as Rust's `check_resume`; None if it can. In order: a
        nested level's `schema_version`, a bad `strata.hops`, a wait a human can't answer (the
        innermost level only), nowhere to resume at, overrides that don't fit, a state that
        doesn't read back, and then, for a level with a child nested inside, the child's own
        level under the subgraph node it resumes at, or a node that isn't a subgraph.
        """
        comptime assert conforms_to(Self.S, Defaultable)
        ref top = checkpoint.levels[0]
        var at = _at_level(path)
        var thread = "thread '" + thread_id + "'"
        if len(path) > 0 and not _is_supported_checkpoint_version(
            top.schema_version
        ):
            return (
                "checkpoint for "
                + thread
                + at
                + " has unsupported schema_version '"
                + top.schema_version
                + "'"
            )
        # Resetting the count of a hand-edited log would defeat the breaker, so refuse it.
        try:
            _ = _stored_hops(top)
        except e:
            return (
                "checkpoint for "
                + thread
                + at
                + " has an invalid '"
                + HOPS_KEY
                + "' value '"
                + String(e)
                + "'"
            )
        var nested = len(checkpoint.levels) > 1
        if not nested:
            var wait_problem = _wait_problem(top, thread_id, path)
            if wait_problem:
                return wait_problem.value()
        # A rejection of the boundary's own interrupted checkpoint takes its reject route, which a
        # boundary with no outgoing edge, and so no next node, may have.
        var route = self._route_for(checkpoint, signal)
        var start: String
        if route:
            start = route.value()
        elif top.next_node:
            start = top.next_node.value()
        else:
            return (
                "checkpoint for "
                + thread
                + at
                + " has no next_node to resume from"
            )
        var overrides = List[Tuple[String, String]]()
        if not nested:
            try:
                overrides = signal.effective_overrides()
            except e:
                return "cannot resume " + thread + ": " + String(e)
        try:
            _ = self._rehydrate(_apply_overrides(top.frozen_state, overrides))
        except e:
            return (
                "failed to rehydrate state for "
                + thread
                + at
                + ": "
                + String(e)
            )
        if not nested:
            return None
        var index = self._index_of(start)
        if index < 0 or not self._subgraphs[index]:
            return (
                "checkpoint nests a child graph under '"
                + start
                + "', which is not a subgraph node"
            )
        var child_path = path.copy()
        child_path.append(start)
        return (
            self._subgraphs[index]
            .value()
            .check_resume(_inner(checkpoint), signal, thread_id, child_path)
        )

    def _resume_problem(
        self, checkpoint: Checkpoint, thread_id: String, root: Bool
    ) -> Optional[String]:
        """Why a checkpoint can't be resumed at all, as Rust checks it first: its version, its
        status and an earlier resume. Only the outermost level (`root`) is refused for running:
        a nested level is whatever its outermost is. The graph that wrote it is checked next
        (`_adopt`)."""
        ref top = checkpoint.levels[0]
        var thread = "thread '" + thread_id + "'"
        if not _is_supported_checkpoint_version(top.schema_version):
            return (
                "checkpoint for "
                + thread
                + " has unsupported schema_version '"
                + top.schema_version
                + "'"
            )
        if root and top.status == STATUS_RUNNING:
            return (
                thread
                + " is running: only a waiting, failed or cancelled thread can"
                " be resumed"
            )
        if top.status == STATUS_ENDED:
            return thread + " was ended: an ended thread can't be resumed"
        if top.status == STATUS_COMPLETED:
            return (
                "checkpoint for "
                + thread
                + " is not resumable (status: Completed): only an interrupted,"
                " failed or cancelled checkpoint can be"
            )
        if top.resumed_at:
            return "checkpoint for " + thread + " was already resumed"
        return None

    def run_streaming[
        Store: CheckpointStore, origin: MutOrigin, //
    ](
        self, thread_id: String, var state: Self.S, ref[origin] store: Store
    ) -> StreamingRun[Self.S, Store, origin]:
        """`run(thread_id, state, store)` on a thread of its own, streaming its chunks as it goes,
        as Rust's `run_streaming` (STRATA-SPEC-001): read them with `StreamingRun.recv()` until it
        returns None, which it does however the run ends, then take `result()`.

        Every node, streaming or not, is wrapped in a `NODE_START` and a `NODE_END` named by its
        path; a streaming node, a node's `NodeContext.stream()` and a group's streaming branch
        (`<group>/<branch>`) write `TOKEN`s between them; a fallible node about to be retried
        sends a `RETRY`, and one that gives up an `ERROR`. A subgraph's and a map item's nodes
        stream too, named under it (`Work/Talk`, `Investigate/h1/assess`), between the node's own
        start and end. A node that fails, freezes inside its child or is stopped gets no
        `NODE_END`. `store` is borrowed by the run until `result()`: don't use it meanwhile.
        """
        return self.run_streaming_with(thread_id, state^, store, RunOptions())

    def run_streaming_with[
        Store: CheckpointStore, origin: MutOrigin, //
    ](
        self,
        thread_id: String,
        var state: Self.S,
        ref[origin] store: Store,
        options: RunOptions,
    ) -> StreamingRun[Self.S, Store, origin]:
        """`run_streaming` with `options`, as `run_with` takes them. Options that can't be used
        end the stream with no chunks, and the result says why."""
        var task = _StreamingTask[Self.S, Store](
            self.copy(), thread_id, options.copy()
        )
        task.state = state^
        return StreamingRun[Self.S, Store, origin](
            store, task^, _streaming_main[Self.S, Store, False]
        )

    def resume_streaming[
        Store: CheckpointStore, origin: MutOrigin, //
    ](
        self, thread_id: String, signal: HumanSignal, ref[origin] store: Store
    ) -> StreamingRun[Self.S, Store, origin]:
        """`resume(thread_id, signal, store)` streamed as `run_streaming` streams a run, as
        Rust's `resume_streaming`: the stream starts at the node the run resumes into, with a
        `NODE_START` for it, and says nothing about the nodes that ran before. When the
        checkpoint nests a child's, the subgraph node starts again (its first `NODE_START` never
        got a `NODE_END`) and the child's chunks follow, named under it. A checkpoint that can't
        be resumed ends the stream with no chunks, and the result says why, as `resume` would.
        """
        return self.resume_streaming_with(
            thread_id, signal, store, RunOptions()
        )

    def resume_streaming_with[
        Store: CheckpointStore, origin: MutOrigin, //
    ](
        self,
        thread_id: String,
        signal: HumanSignal,
        ref[origin] store: Store,
        options: RunOptions,
    ) -> StreamingRun[Self.S, Store, origin]:
        """`resume_streaming` with `options`, as `resume_with` takes them."""
        comptime assert conforms_to(Self.S, Defaultable), (
            "resume reads the state back into a default one, so the state type"
            " must be Defaultable"
        )
        var task = _StreamingTask[Self.S, Store](
            self.copy(), thread_id, options.copy()
        )
        task.signal = signal.copy()
        return StreamingRun[Self.S, Store, origin](
            store, task^, _streaming_main[Self.S, Store, True]
        )

    def end[
        Store: CheckpointStore
    ](self, thread_id: String, mut store: Store) -> GraphExecutionResult[
        Self.S
    ]:
        """Ends thread `thread_id` where it stands, as Rust's `end`: see `end_with`, here with
        no one named as having ended it."""
        return self.end_with(thread_id, ThreadEnd(), store)

    def end_with[
        Store: CheckpointStore
    ](
        self,
        thread_id: String,
        end: ThreadEnd,
        mut store: Store,
        options: RunOptions = RunOptions(),
    ) -> GraphExecutionResult[Self.S]:
        """Ends thread `thread_id` where it stands, as Rust's `end_with`
        (`design/28-Ending-A-Thread.md`): a thread waiting at an interrupt boundary (at any
        depth), stopped by a failure or a cancellation, or left `running`, gets an `ended`
        checkpoint and can't be resumed again. Returns cancelled (`CANCEL_ENDED`) with where
        the thread stood and its last committed state.

        Ending an ended thread returns the same result and writes nothing. A thread with no
        checkpoint, a completed one, one whose resume began (it may still be running), one
        another graph wrote and one whose state doesn't read back are refused with
        `ExecutionAborted`, and nothing is written. A `running` thread is ended at the node
        that was to run: this engine has no leases, so nothing stops a run that is alive after
        all from writing after the end, as in Rust without a lease.

        The save is conditional (`save_if_latest`): if the thread changes between the load and
        the save, the end loads it again and decides again, up to three times.

        `options`' metadata is laid over the stored caller keys, as a resume's is. Its run id,
        hop limit, token and deadline don't apply: nothing runs. Options that can't be used are
        refused before anything is loaded.
        """
        comptime assert conforms_to(Self.S, Defaultable), (
            "end reads the state back into a default one, so the state type"
            " must be Defaultable"
        )
        var options_refusal = options.validate()
        if options_refusal:
            return _refused[Self.S](options_refusal.value())
        # The caller keys of the checkpoint first loaded, which Rust's end adopts once.
        var caller = Dict[String, String]()
        for attempt in range(1, _END_ATTEMPTS + 1):
            var loaded: Optional[LatestCheckpoint]
            try:
                loaded = store.load_latest(thread_id)
            except e:
                return GraphExecutionResult[Self.S](
                    error=StrataError.store(String(), String(e))
                )
            if not loaded:
                return _refused[Self.S](
                    "no checkpoint found for thread '" + thread_id + "'"
                )
            var checkpoint = loaded.value().checkpoint.copy()
            var sequence = loaded.value().sequence
            if attempt == 1:
                caller = _caller_metadata(
                    checkpoint.levels[0].metadata, options.metadata
                )
            var refusal = _end_refusal(checkpoint, thread_id)
            if refusal:
                return _refused[Self.S](refusal.value())
            # Another graph's thread is refused, and another version's migrated.
            try:
                var adopted = self._adopt(checkpoint, thread_id, List[String]())
                if adopted:
                    checkpoint = adopted.take()
            except e:
                return _refused[Self.S](String(e))
            # A running thread stands at the node that was to run, at every level.
            if checkpoint.levels[0].status == STATUS_RUNNING:
                for ref level in checkpoint.levels:
                    if level.next_node:
                        level.suspended_node = level.next_node.copy()

            var state: Self.S
            try:
                state = self._rehydrate(checkpoint.levels[0].frozen_state)
            except e:
                return _refused[Self.S](
                    "failed to rehydrate state for thread '"
                    + thread_id
                    + "': "
                    + String(e)
                )
            # Already ended: the same answer, and nothing to write.
            if checkpoint.levels[0].status == STATUS_ENDED:
                return _ended[Self.S](thread_id, checkpoint, state^)

            var ended = _ended_checkpoint(checkpoint, end, caller, now_utc())
            var saved: Bool
            try:
                saved = store.save_if_latest(ended^, sequence)
            except e:
                return GraphExecutionResult[Self.S](
                    error=StrataError.store(String(), String(e))
                )
            if saved:
                return _ended[Self.S](thread_id, checkpoint, state^)
            # Something was saved since the load: a resume, another end, a new run. Decide
            # again.
        return _refused[Self.S](
            "thread '" + thread_id + "' kept changing while it was being ended"
        )

    def _adopt(
        self, checkpoint: Checkpoint, thread_id: String, path: List[String]
    ) raises -> Optional[Checkpoint]:
        """`checkpoint`, the level at `path` (empty at the outermost) of thread `thread_id` and
        the levels nested in it, as this graph takes it, as Rust's `adopt`
        (`design/31-Graph-Identity.md`, "The rule"): None when every level is taken as it is;
        otherwise the checkpoint with the levels that changed. A level with no identity, or this
        graph's, is taken as it is; one this graph's id wrote at another version is the
        migration's, with the stored thread id, this graph's identity and the `schema_version` its
        content needs; any other raises with why. A nested level is then the child's to take, if
        the node it resumes at is a subgraph node; one under any other node is left alone, for
        the resume to refuse."""
        var migrated = Optional[Checkpoint]()
        ref top = checkpoint.levels[0]
        if top.graph and not (
            self._identity and self._identity.value() == top.graph.value()
        ):
            ref stored = top.graph.value()
            var written = (
                "thread '"
                + thread_id
                + "'"
                + _at_level(path)
                + " was written by graph "
                + String(stored)
            )
            if not self._identity:
                raise Error(written + ", and this graph has no identity")
            ref own = self._identity.value()
            if own.id != stored.id:
                raise Error(written + ", not " + String(own))
            var versions = written + ", not " + _version_text(own.version)
            if not self._migration:
                raise Error(versions + ", and this graph has no migration")
            var returned: Optional[Checkpoint]
            try:
                returned = self._migration.value()(checkpoint.copy())
            except e:
                raise Error(
                    versions
                    + ", and this graph's migration refused it: "
                    + String(e)
                )
            if not returned or len(returned.value().levels) == 0:
                raise Error(
                    versions + ", and this graph's migration refused it"
                )
            var level = returned.take()
            level.levels[0].thread_id = top.thread_id
            level.levels[0].graph = own.copy()
            var version = checkpoint_version_of(level)
            level.levels[0].schema_version = version^
            migrated = level^

        var taken = migrated.value().copy() if migrated else checkpoint.copy()
        if len(taken.levels) < 2 or not taken.levels[0].next_node:
            return migrated^
        var node = taken.levels[0].next_node.value()
        var index = self._index_of(node)
        if index < 0 or not self._subgraphs[index]:
            return migrated^
        var child_path = path.copy()
        child_path.append(node)
        var adopted = (
            self._subgraphs[index]
            .value()
            .adopt(_inner(taken), thread_id, child_path)
        )
        if not adopted:
            return migrated^
        var levels = List[CheckpointLevel]()
        levels.append(taken.levels[0].copy())
        for level in adopted.value().levels:
            levels.append(level.copy())
        var result = Checkpoint(levels=levels^)
        var version = checkpoint_version_of(result)
        result.levels[0].schema_version = version^
        return result^

    def _route_for(
        self, checkpoint: Checkpoint, signal: HumanSignal
    ) -> Optional[String]:
        """The reject route a resume of `checkpoint` with `signal` continues at instead of its
        next node, as Rust's `route_for`: only when the checkpoint is interrupted at this graph's
        own boundary (no child nested), the boundary has a route, and the signal rejects.
        """
        ref top = checkpoint.levels[0]
        if (
            len(checkpoint.levels) > 1
            or top.status != STATUS_INTERRUPTED
            or signal.is_approved
            or not top.suspended_node
        ):
            return None
        var node = top.suspended_node.value()
        if node not in self._reject_routes:
            return None
        return self._reject_routes.get(node, String())

    def _rehydrate(self, text: String) raises -> Self.S:
        """The state read back from JSON text, into a default one."""
        comptime assert conforms_to(Self.S, Defaultable)
        var state = parse_state[
            downcast[Self.S, Defaultable & Movable & Deinitable]
        ](text)
        return rebind_var[Self.S](state^)

    def _index_of(self, name: String) -> Int:
        for i in range(len(self._names)):
            if self._names[i] == name:
                return i
        return -1

    def _execute[
        Store: CheckpointStore, saves: Bool
    ](
        self,
        run: _RunScope,
        var state: Self.S,
        mut store: Store,
        start: Int,
        hops_before: Int,
        decision: Optional[HumanDecision],
        var resume: Optional[_NestedResume],
    ) -> GraphExecutionResult[Self.S]:
        """The executor loop, from node `start`, `hops_before` nodes already started by earlier
        runs of the thread, every checkpoint it writes carrying `decision`. `resume` is the
        child's checkpoint when the run resumes into the subgraph node `start`: each attempt of
        that node goes on from it, and the node isn't stopped before it starts, so its child is
        re-entered and stops at its own node. A node's retries are part of its hop; going on at
        its fallback is a hop of its own."""
        var current = start
        var hops = hops_before
        # Why the node before failed, while its fallback runs.
        var last_failure = Optional[NodeFailure]()
        # Only the first node is resumed into, and only a subgraph node can be.
        if resume and not self._subgraphs[current]:
            return _refused[Self.S](
                "checkpoint nests a child graph under '"
                + self._names[current]
                + "', which is not a subgraph node"
            )
        while True:
            # A stopped run starts nothing more: it is cancelled at the node it would have
            # started, before the hop limit is looked at, as in Rust.
            comptime if saves:
                if not resume and run.stops.stopped():
                    return self._cancel_at(
                        run, current, state^, hops, decision, store, None
                    )
            if run.hop_limit and hops >= run.hop_limit.value():
                var error = StrataError.hop_limit_exceeded(
                    self._names[current], hops, run.hop_limit.value()
                )
                comptime if saves:
                    var metadata = Dict[String, String]()
                    metadata["error"] = error.message
                    metadata["error_kind"] = "hop_limit"
                    metadata[HOPS_KEY] = String(hops)
                    return self._failed(
                        run,
                        current,
                        state,
                        metadata^,
                        decision,
                        store,
                        error^,
                        "at '"
                        + self._names[current]
                        + "' on reaching the hop limit",
                        _resumed_child(resume),
                    )
                return GraphExecutionResult[Self.S](error=error^)
            hops += 1
            # In a run that streams, every node starts with a NODE_START. A full channel holds it
            # back, unless the run is stopped meanwhile: then it never started.
            var stream = Optional[StreamContext]()
            if run.stream:
                stream = run.stream.value().for_node(
                    run.prefix + self._names[current]
                )
                if not _tell(
                    stream.value(),
                    StreamChunkType.NODE_START,
                    self._names[current],
                    run.stops,
                    Bool(resume),
                ):
                    comptime if saves:
                        return self._cancel_at(
                            run,
                            current,
                            state^,
                            hops - 1,
                            decision,
                            store,
                            None,
                        )
            elif self._needs_stream[current]:
                if self._streaming_handlers[current]:
                    return _refused[Self.S](
                        "node '"
                        + self._names[current]
                        + "' is a streaming node but this run has no"
                        " StreamContext — use run_streaming instead of run"
                    )
                # Not when resuming into a subgraph: its child may have streamed before it
                # froze, and if it reaches a streaming node after all, it fails there.
                if not resume:
                    return _refused[Self.S](
                        "node '"
                        + self._names[current]
                        + "' is a parallel group with a streaming branch, or a"
                        " subgraph that streams, but this run has no"
                        " StreamContext — use run_streaming instead of run"
                    )
            ref policy = self._policies[current]
            # A node takes its state by value, so a run that may have to save the state a node
            # started with, retry the node from it or fall back with it keeps a copy of it.
            var committed = Optional[Self.S]()
            if saves or policy.max_retries > 0 or self._fallbacks[current] >= 0:
                committed = state.copy()
            var first = Optional[Self.S](state^)
            var done = Optional[Self.S]()
            var error = NodeError.fatal(String())
            # Where the last attempt's child stopped, for a subgraph node's failed checkpoint.
            var child = Optional[Checkpoint]()
            var timed_out = False
            var attempts = 0
            while True:
                attempts += 1
                var given: Self.S
                if first:
                    given = first.take()
                else:
                    # Cancelled while it waited out a backoff: no retry starts.
                    comptime if saves:
                        if not resume and run.stops.stopped():
                            return self._cancel_at(
                                run,
                                current,
                                committed.take(),
                                hops - 1,
                                decision,
                                store,
                                None,
                            )
                    given = committed.value().copy()
                ref subgraph = self._subgraphs[current]
                ref fan = self._maps[current]
                if subgraph or fan:
                    # A child is run, not given up on: stopped, it stops at its own node and
                    # hands its checkpoint back. A map's items wind down so too, and hand back
                    # nothing.
                    var ran: SubgraphOutcome[Self.S]
                    if subgraph:
                        ran = subgraph.value().run(
                            self._call(current, run, resume), given
                        )
                    else:
                        ran = fan.value().run(
                            self._call(current, run, None), given
                        )
                    if ran.frozen:
                        return self._freeze_around_child[saves=saves](
                            run,
                            current,
                            given^,
                            ran.child.take(),
                            hops - 1,
                            decision,
                            store,
                        )
                    swap(child, ran.child)
                    if ran.cancelled:
                        comptime if saves:
                            if run.stops.stopped():
                                return self._cancel_at(
                                    run,
                                    current,
                                    given^,
                                    hops - 1,
                                    decision,
                                    store,
                                    child^,
                                )
                        # Only the node's own timeout stops its child while the run goes on.
                        error = self._timed_out(current)
                        timed_out = True
                    elif ran.error:
                        error = ran.error.take()
                        timed_out = False
                    else:
                        done = ran.state.take()
                        break
                else:
                    var outcome = attempt(
                        self._work(
                            current, run, decision, attempts, last_failure
                        ),
                        given^,
                        self._timeouts[current],
                        run.stops,
                    )
                    if outcome.state:
                        done = outcome.state.take()
                        break
                    if outcome.error:
                        error = outcome.error.take()
                        timed_out = False
                    else:
                        # Given up on: a cancellation if the run was stopped, even if the
                        # node's timeout elapsed too, and otherwise the timeout, a transient
                        # failure.
                        comptime if saves:
                            if run.stops.stopped():
                                return self._cancel_at(
                                    run,
                                    current,
                                    committed.take(),
                                    hops - 1,
                                    decision,
                                    store,
                                    None,
                                )
                        error = self._timed_out(current)
                        timed_out = True
                if not error.is_transient() or attempts > policy.max_retries:
                    break
                # What the failed attempt streamed can't be recalled, so the reader is told.
                if stream:
                    _ = _tell(
                        stream.value(),
                        StreamChunkType.RETRY,
                        error.message(),
                        run.stops,
                        False,
                    )
                if policy.backoff:
                    var delay = policy.backoff.value().delay_before(
                        attempts, error.retry_after_ms(), _jitter_sample()
                    )
                    wait_out(delay, run.stops)
            # The node is left: only the first one is resumed into.
            resume = None
            if stream:
                if done:
                    _ = _tell(
                        stream.value(),
                        StreamChunkType.NODE_END,
                        self._names[current],
                        run.stops,
                        False,
                    )
                else:
                    _ = _tell(
                        stream.value(),
                        StreamChunkType.ERROR,
                        error.message(),
                        run.stops,
                        False,
                    )
            if done:
                state = done.take()
                last_failure = None
            elif self._fallbacks[current] >= 0:
                # The fallback runs on the state the failed node started with, and is told why.
                last_failure = NodeFailure(
                    self._names[current],
                    run.prefix + self._names[current],
                    error.copy(),
                    attempts,
                    timed_out,
                )
                state = committed.take()
                current = self._fallbacks[current]
                continue
            else:
                var failed = StrataError.node_failed(
                    self._names[current], attempts, error.message()
                )
                comptime if saves:
                    var metadata = Dict[String, String]()
                    metadata["error"] = failed.message
                    metadata["error_kind"] = error.kind()
                    metadata["attempts"] = String(attempts)
                    if error.retry_after_ms():
                        metadata[RETRY_AFTER_KEY] = String(
                            error.retry_after_ms().value()
                        )
                    if run.hop_limit:
                        metadata[HOPS_KEY] = String(hops - 1)
                    return self._failed(
                        run,
                        current,
                        committed.value(),
                        metadata^,
                        decision,
                        store,
                        failed^,
                        "after '" + self._names[current] + "' failed",
                        child^,
                    )
                return GraphExecutionResult[Self.S](error=failed^)
            ref edges = self._edges_from[current]
            var next = -1
            for edge in edges:
                if self._takes(edge, state):
                    next = self._edge_to[edge]
                    break
            if len(edges) > 0 and next < 0:
                return GraphExecutionResult[Self.S](
                    error=StrataError.no_matching_edge(self._names[current])
                )
            if self._boundary[current]:
                return self._freeze[saves=saves](
                    run, current, next, state^, hops, decision, store
                )
            if next < 0:
                return GraphExecutionResult[Self.S](state=state^)
            current = next

    def _timed_out(self, node: Int) -> NodeError:
        """The transient failure of an attempt of `node` that ran over its timeout.
        """
        return NodeError.transient(
            "node '"
            + self._names[node]
            + "' timed out after "
            + String(self._timeouts[node].or_else(0))
            + " ms"
        )

    def _call(
        self, node: Int, run: _RunScope, resume: Optional[_NestedResume]
    ) -> SubgraphCall:
        """What an attempt of the subgraph node `node` gives its child: the run, the node's
        timeout from now among what stops it, and the child's checkpoint when resuming into it.
        """
        var checkpoint = Optional[Checkpoint]()
        var signal = HumanSignal()
        if resume:
            checkpoint = resume.value().checkpoint.copy()
            signal = resume.value().signal.copy()
        return SubgraphCall(
            self._names[node],
            run.prefix + self._names[node],
            run.thread_id,
            run.run_id,
            run.metadata.copy(),
            run.stops.within(self._timeouts[node]),
            checkpoint^,
            signal^,
            run.stream.copy(),
        )

    def _work(
        self,
        node: Int,
        run: _RunScope,
        decision: Optional[HumanDecision],
        attempt: Int,
        last_failure: Optional[NodeFailure],
    ) -> NodeWork[Self.S]:
        """What attempt `attempt` of node `node` runs (`strata._attempt.NodeWork`): its handler,
        given a context made from `run`, `decision` and `last_failure` when it takes one, or its
        group's branches and reducer. A node added with `add_node` is never retried, so its
        context's attempt is always 1."""
        ref group = self._groups[node]
        if group:
            var work = NodeWork[Self.S](self._bare(node, run))
            work.group = group.value().copy()
            return work^
        ref fallible = self._fallible_handlers[node]
        if fallible:
            var work = NodeWork[Self.S](self._bare(node, run))
            work.fallible = fallible
            return work^
        ref fallible_with_context = self._fallible_context_handlers[node]
        if fallible_with_context:
            var work = NodeWork[Self.S](
                self._context(node, run, decision, attempt, last_failure)
            )
            work.fallible_context_handler = fallible_with_context
            return work^
        ref with_context = self._context_handlers[node]
        if with_context:
            var work = NodeWork[Self.S](
                self._context(node, run, decision, 1, last_failure)
            )
            work.context_handler = with_context
            return work^
        var work = NodeWork[Self.S](self._bare(node, run))
        work.handler = self._handlers[node]
        work.streaming_handler = self._streaming_handlers[node]
        return work^

    def _bare(self, node: Int, run: _RunScope) -> NodeContext:
        """The context of node `node` with only its thread and its name and path.
        """
        var context = NodeContext(run.thread_id, self._names[node])
        context._node_path = run.prefix + self._names[node]
        if run.stream:
            context._stream = run.stream.value().for_node(context._node_path)
        return context^

    def _context(
        self,
        node: Int,
        run: _RunScope,
        decision: Optional[HumanDecision],
        attempt: Int,
        last_failure: Optional[NodeFailure],
    ) -> NodeContext:
        var context = (
            self._bare(node, run).with_attempt(attempt).with_run_id(run.run_id)
        )
        context._metadata = run.metadata.copy()
        if decision:
            context = context^.with_decision(decision.value().copy())
        if last_failure:
            context = context^.with_last_failure(last_failure.value().copy())
        return context^

    def _freeze[
        Store: CheckpointStore, saves: Bool
    ](
        self,
        run: _RunScope,
        node: Int,
        next: Int,
        var state: Self.S,
        hops: Int,
        decision: Optional[HumanDecision],
        mut store: Store,
    ) -> GraphExecutionResult[Self.S]:
        """Stops the run after boundary `node`, which committed `state`: saves an `interrupted`
        checkpoint whose `next_node` is `next` (-1 for none), then returns interrupted.
        """
        ref name = self._names[node]
        var next_node = Optional[String]()
        if next >= 0:
            next_node = self._names[next]
        comptime if saves:
            var frozen_state: String
            try:
                frozen_state = state_to_json(state)
            except e:
                return GraphExecutionResult[Self.S](
                    error=StrataError.execution_aborted(
                        name,
                        "failed to freeze state at '"
                        + name
                        + "': "
                        + String(e),
                    )
                )
            # A resume goes on to the next node, so the boundary is among the hops made.
            var engine = Optional[Dict[String, String]]()
            if run.hop_limit:
                var hop_count = Dict[String, String]()
                hop_count[HOPS_KEY] = String(hops)
                engine = hop_count^
            var checkpoint = _checkpoint(
                run.level_id,
                STATUS_INTERRUPTED,
                name,
                next_node,
                frozen_state^,
                run.checkpoint_metadata(engine^),
                decision,
                self._identity,
            )
            try:
                store.save(checkpoint^)
            except e:
                return GraphExecutionResult[Self.S](
                    error=StrataError.store(name, String(e))
                )
        var waiting_at = List[String]()
        waiting_at.append(name)
        return GraphExecutionResult[Self.S](
            state=state^,
            interruption=Interruption(
                run.thread_id, name, next_node.or_else(String()), waiting_at^
            ),
        )

    def _freeze_around_child[
        Store: CheckpointStore, saves: Bool
    ](
        self,
        run: _RunScope,
        node: Int,
        var state: Self.S,
        var child: Checkpoint,
        hops: Int,
        decision: Optional[HumanDecision],
        mut store: Store,
    ) -> GraphExecutionResult[Self.S]:
        """Stops the run at the subgraph node `node`, whose child froze at a boundary of its own
        (`design/16-Nested-Interrupts.md`), as Rust's `freeze_around_child`: saves an
        `interrupted` checkpoint at `node`, which is also its `next_node`, holding `state`, the
        state the node started with, and nesting `child`, the child's checkpoint; then returns
        interrupted at `node`. A child freezing isn't a failure: no policy sees it.
        """
        ref name = self._names[node]
        var waiting_at = List[String]()
        waiting_at.append(name)
        for level in child.levels:
            waiting_at.append(level.suspended_node.or_else(String()))
        comptime if saves:
            var frozen_state: String
            try:
                frozen_state = state_to_json(state)
            except e:
                return GraphExecutionResult[Self.S](
                    error=StrataError.execution_aborted(
                        name,
                        "failed to freeze state at '"
                        + name
                        + "': "
                        + String(e),
                    )
                )
            # A resume re-enters the node, so it isn't among the hops made.
            var engine = Optional[Dict[String, String]]()
            if run.hop_limit:
                var hop_count = Dict[String, String]()
                hop_count[HOPS_KEY] = String(hops)
                engine = hop_count^
            var checkpoint = _checkpoint(
                run.level_id,
                STATUS_INTERRUPTED,
                name,
                Optional[String](name),
                frozen_state^,
                run.checkpoint_metadata(engine^),
                decision,
                self._identity,
                Optional[Checkpoint](child^),
            )
            try:
                store.save(checkpoint^)
            except e:
                return GraphExecutionResult[Self.S](
                    error=StrataError.store(name, String(e))
                )
        return GraphExecutionResult[Self.S](
            state=state^,
            interruption=Interruption(run.thread_id, name, name, waiting_at^),
        )

    def _failed[
        Store: CheckpointStore
    ](
        self,
        run: _RunScope,
        node: Int,
        state: Self.S,
        var metadata: Dict[String, String],
        decision: Optional[HumanDecision],
        mut store: Store,
        var error: StrataError,
        where_: String,
        var child: Optional[Checkpoint],
    ) -> GraphExecutionResult[Self.S]:
        """Saves the `failed` checkpoint of a run that stopped at `node` holding `state`, then
        returns `error`; or the error that kept it from being saved. `where_` says where, in the
        message of a state that can't be written. `child` is where a subgraph node's child
        stopped, which the checkpoint nests so a resume re-enters the child there.
        """
        ref name = self._names[node]
        var frozen_state: String
        try:
            frozen_state = state_to_json(state)
        except e:
            return GraphExecutionResult[Self.S](
                error=StrataError.execution_aborted(
                    name, "failed to persist state " + where_ + ": " + String(e)
                )
            )
        var checkpoint = _checkpoint(
            run.level_id,
            STATUS_FAILED,
            name,
            Optional[String](name),
            frozen_state^,
            run.checkpoint_metadata(Optional[Dict[String, String]](metadata^)),
            decision,
            self._identity,
            child,
        )
        try:
            store.save(checkpoint^)
        except e:
            return GraphExecutionResult[Self.S](
                error=StrataError.store(name, String(e))
            )
        return GraphExecutionResult[Self.S](error=error^)

    def _cancel_at[
        Store: CheckpointStore
    ](
        self,
        run: _RunScope,
        node: Int,
        var state: Self.S,
        hops: Int,
        decision: Optional[HumanDecision],
        mut store: Store,
        var child: Optional[Checkpoint],
    ) -> GraphExecutionResult[Self.S]:
        """Ends a stopped run at `node`, the node that was running or about to start, as Rust's
        `cancel_at`: saves a `cancelled` checkpoint holding `state`, the last committed state,
        suspended at `node`, which is also its `next_node`, with the level's `cancel_reason` (and
        `strata.hops`, the `hops` made before `node`, while a limit is in effect) in its
        metadata, nesting `child` (where a subgraph node's child stopped), then returns
        cancelled; or the error that kept it from being saved.
        """
        ref name = self._names[node]
        var frozen_state: String
        try:
            frozen_state = state_to_json(state)
        except e:
            return GraphExecutionResult[Self.S](
                error=StrataError.execution_aborted(
                    name,
                    "failed to persist state at '"
                    + name
                    + "' on cancellation: "
                    + String(e),
                )
            )
        var stopped_at = List[String]()
        stopped_at.append(name)
        if child:
            for level in child.value().levels:
                stopped_at.append(level.suspended_node.or_else(String()))
        var reason = run.cancel_reason()
        var engine = Dict[String, String]()
        engine[CANCEL_REASON_KEY] = reason
        if run.hop_limit:
            engine[HOPS_KEY] = String(hops)
        var checkpoint = _checkpoint(
            run.level_id,
            STATUS_CANCELLED,
            name,
            Optional[String](name),
            frozen_state^,
            run.checkpoint_metadata(Optional[Dict[String, String]](engine^)),
            decision,
            self._identity,
            child,
        )
        try:
            store.save(checkpoint^)
        except e:
            return GraphExecutionResult[Self.S](
                error=StrataError.store(name, String(e))
            )
        return GraphExecutionResult[Self.S](
            state=state^,
            cancellation=Cancellation(run.thread_id, name, reason, stopped_at^),
        )

    def _takes(self, edge: Int, state: Self.S) -> Bool:
        ref condition = self._conditions[edge]
        if condition:
            return condition.value()(state)
        return True


struct _NoStore(CheckpointStore):
    """The store of a run with no thread, which saves nothing."""

    def __init__(out self):
        pass

    def save(mut self, var checkpoint: Checkpoint) raises:
        pass

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        return None


@fieldwise_init
struct _NestedResume(Copyable):
    """What a run resuming into a subgraph node hands it: the child's checkpoint, and the signal
    that reaches the innermost level."""

    var checkpoint: Checkpoint
    var signal: HumanSignal


def _inner(checkpoint: Checkpoint) -> Checkpoint:
    """The levels nested in `checkpoint`'s outermost: its child's checkpoint."""
    var levels = List[CheckpointLevel]()
    for i in range(1, len(checkpoint.levels)):
        levels.append(checkpoint.levels[i].copy())
    return Checkpoint(levels=levels^)


def _resumed_child(resume: Optional[_NestedResume]) -> Optional[Checkpoint]:
    """The child's checkpoint a run was resuming into, if it was."""
    if resume:
        return resume.value().checkpoint.copy()
    return None


def _at_level(path: List[String]) -> String:
    """How a message names the level at `path`, as Rust's: nothing at the outermost level, and
    ` at level [Work/Inner]` below it."""
    if len(path) == 0:
        return String()
    return " at level [" + _joined(path) + "]"


def _joined(parts: List[String]) -> String:
    """`parts` joined with `/`, as a node path is."""
    var out = String()
    for i in range(len(parts)):
        if i > 0:
            out += "/"
        out += parts[i]
    return out^


def _refused[
    S: Copyable & Deinitable
](message: String) -> GraphExecutionResult[S]:
    """A resume refused before anything was written."""
    return GraphExecutionResult[S](
        error=StrataError.execution_aborted(String(), message)
    )


def _end_refusal(checkpoint: Checkpoint, thread_id: String) -> Optional[String]:
    """Why a thread whose latest checkpoint is `checkpoint` can't be ended, as Rust's
    `end_refusal`: its version, an earlier resume, or its completion."""
    ref top = checkpoint.levels[0]
    var thread = "thread '" + thread_id + "'"
    if not _is_supported_checkpoint_version(top.schema_version):
        return (
            "checkpoint for "
            + thread
            + " has unsupported schema_version '"
            + top.schema_version
            + "'"
        )
    if top.resumed_at:
        return (
            thread
            + " was resumed at "
            + top.resumed_at.value()
            + " and may still be running: only a waiting, failed or cancelled"
            " thread can be ended"
        )
    if top.status == STATUS_COMPLETED:
        return (
            thread
            + " has completed: only a waiting, failed or cancelled thread can"
            " be ended"
        )
    return None


def _ended_checkpoint(
    checkpoint: Checkpoint,
    end: ThreadEnd,
    caller: Dict[String, String],
    now: String,
) -> Checkpoint:
    """`checkpoint` ended where it stands, at every level, as Rust's `ended_checkpoint`: each
    keeps where it stood, its state, its decision and its graph, has no next node or wait, and
    carries the caller's keys with the end's reason and who ended it, instead of the engine keys
    of the stop it ends. Each level's `schema_version` is the one its own chain needs.
    """
    var metadata = caller.copy()
    metadata[ThreadEnd.REASON_KEY] = end.reason
    if end.ended_by:
        metadata[ThreadEnd.ENDED_BY_KEY] = end.ended_by.value()
    var levels = List[CheckpointLevel]()
    for level in checkpoint.levels:
        levels.append(
            CheckpointLevel(
                SCHEMA_VERSION,
                level.thread_id,
                STATUS_ENDED,
                level.suspended_node.copy(),
                None,
                level.frozen_state,
                Optional[Dict[String, String]](metadata.copy()),
                now,
                None,
                level.decision.copy(),
                None,
                level.graph.copy(),
            )
        )
    # Rust versions each level on its own: by what its own chain holds.
    for depth in range(len(levels)):
        var chain = List[CheckpointLevel]()
        for i in range(depth, len(levels)):
            chain.append(levels[i].copy())
        var version = checkpoint_version_of(Checkpoint(levels=chain^))
        levels[depth].schema_version = version^
    return Checkpoint(levels=levels^)


def _ended[
    S: Copyable & Deinitable
](
    thread_id: String, checkpoint: Checkpoint, var state: S
) -> GraphExecutionResult[S]:
    """An ended thread's result: where `checkpoint` stood, and `state`."""
    var stopped_at = List[String]()
    for level in checkpoint.levels:
        if level.suspended_node:
            stopped_at.append(level.suspended_node.value())
    return GraphExecutionResult[S](
        state=state^,
        cancellation=Cancellation(
            thread_id,
            checkpoint.levels[0].suspended_node.or_else(String()),
            CANCEL_ENDED,
            stopped_at^,
        ),
    )


def _stored_hops(level: CheckpointLevel) raises -> Int:
    """The hops a level resumes from: its `strata.hops`, or 0 when it has none. Raises with the
    stored text when it isn't a whole number that fits Rust's `u32`."""
    if not level.metadata or HOPS_KEY not in level.metadata.value():
        return 0
    var stored = level.metadata.value()[HOPS_KEY]
    var digits = stored.byte_length() > 0 and stored.byte_length() <= 10
    for byte in stored.as_bytes():
        digits = digits and Int(byte) >= ord("0") and Int(byte) <= ord("9")
    if not digits or Int(stored) > 4294967295:
        raise Error(stored)
    return Int(stored)


def _wait_problem(
    level: CheckpointLevel, thread_id: String, path: List[String]
) -> Optional[String]:
    """Why a human's answer can't resume a level, at `path`, that waits for an event or a timer,
    as Rust's `wake_problem` says it."""
    if level.status != STATUS_INTERRUPTED or not level.wait:
        return None
    ref wait = level.wait.value()
    var levels = path.copy()
    levels.append(level.suspended_node.or_else(String()))
    var at = "[" + _joined(levels) + "]"
    if wait.kind == WAIT_EVENT:
        return (
            "thread '"
            + thread_id
            + "' is waiting for event '"
            + wait.event_type.or_else(String())
            + "' at "
            + at
            + ": only a signal of that event answers it"
        )
    if wait.kind == WAIT_TIMER:
        return (
            "thread '"
            + thread_id
            + "' is waiting for a timer at "
            + at
            + " until "
            + wait.wake_at.or_else(String())
            + ": it wakes when due"
        )
    return None


def _checkpoint(
    thread_id: String,
    status: String,
    suspended_node: String,
    next_node: Optional[String],
    var frozen_state: String,
    var metadata: Optional[Dict[String, String]],
    decision: Optional[HumanDecision],
    graph: Optional[GraphIdentity],
    nested: Optional[Checkpoint] = None,
) -> Checkpoint:
    """A checkpoint written now by the graph `graph` identifies, nesting `nested` (a subgraph's
    child's, already versioned) when there is one, at the version its whole content needs.
    """
    var checkpoint = Checkpoint(
        CheckpointLevel(
            SCHEMA_VERSION,
            thread_id,
            status,
            Optional[String](suspended_node),
            next_node,
            frozen_state^,
            metadata^,
            now_utc(),
            None,
            decision.copy(),
            None,
            graph.copy(),
        )
    )
    if nested:
        for level in nested.value().levels:
            checkpoint.levels.append(level.copy())
    var version = checkpoint_version_of(checkpoint)
    checkpoint.levels[0].schema_version = version^
    return checkpoint^
