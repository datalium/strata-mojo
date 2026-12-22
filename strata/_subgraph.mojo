"""A subgraph node as a graph keeps it (`design/15-Subgraph-Composition.md`): a compiled child graph
whose state is another type, behind a handle typed only by the parent's state.

A `CompiledGraph[S]` can't list a `CompiledGraph[T]` for every `T`, so `StateGraph.add_subgraph`
puts the child, its `input` and its `output` on the heap, and keeps a `Subgraph[S]`: their address
and the thin functions, made for that `T`, that run the child, check a resume of it, adopt a
checkpoint it wrote and describe it. Copies of a handle share the child; the last to go frees it.

`SubgraphCall` is what one attempt of the node gives its child, and `SubgraphOutcome` what comes
back: the parent's new state, the child's checkpoint when it froze at a boundary or was stopped,
or a failure, with the child's `failed` checkpoint when it left one. `_run_subgraph` is the function
that runs it: the child runs at a level of its own against a store that keeps only its last
checkpoint (`_CaptureStore`, which a map's items use too), and `_child_failure` makes a failed
child the node's failure, as Rust's `subgraph.rs` does.
"""

from std.atomic import Atomic
from std.collections import Dict
from std.memory import Pointer
from std.sys import size_of

from strata._attempt import Stops
from strata._threads import _free, _malloc
from strata.checkpoint import (
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    Checkpoint,
)
from strata.definition import GraphDefinition
from strata.errors import HOP_LIMIT_EXCEEDED, NODE_FAILED, StrataError
from strata.graph import CompiledGraph, _RunScope
from strata.recovery import RETRY_AFTER_KEY, NodeError
from strata.result import GraphExecutionResult
from strata.signal import HumanSignal
from strata.store import CheckpointStore
from strata.streaming import StreamContext


@fieldwise_init
struct SubgraphCall(Copyable):
    """What one attempt of a subgraph node gives its child."""

    var node: String
    """The subgraph node's name: the thread id of the child's checkpoints."""
    var path: String
    """The subgraph node's path, under which the child's nodes are named."""
    var thread_id: String
    """The outermost thread, which every node at any depth is told."""
    var run_id: String
    var metadata: Dict[String, String]
    """The run's caller metadata, on every checkpoint the child writes too."""
    var stops: Stops
    """What stops the child: the run's token and deadline, and the node's timeout."""
    var resume: Optional[Checkpoint]
    """The child's own checkpoint, when the run resumes into the node: the child goes on from it
    instead of starting."""
    var signal: HumanSignal
    """The resume's signal, which reaches the innermost level."""
    var stream: Optional[StreamContext]
    """The run's stream, in a run that streams: the child's chunks are named under `path`."""


struct SubgraphOutcome[S: Copyable & Deinitable](Movable):
    """How a child run ended, for the subgraph node: with the parent's new `state`; frozen at a
    boundary or stopped by a cancellation, with the child's checkpoint in `child`; or failed with
    `error`, and in `child` the child's `failed` checkpoint when it left one."""

    var state: Optional[Self.S]
    var error: Optional[NodeError]
    var child: Optional[Checkpoint]
    var frozen: Bool
    var cancelled: Bool

    def __init__(out self):
        self.state = None
        self.error = None
        self.child = None
        self.frozen = False
        self.cancelled = False


struct Subgraph[S: Copyable & Deinitable](Copyable):
    """A child graph and its mappers, shared and counted, with the functions that use them.
    """

    comptime Runner = def(Int, SubgraphCall, Self.S) thin -> SubgraphOutcome[
        Self.S
    ]
    comptime Checker = def(
        Int, Checkpoint, HumanSignal, String, List[String]
    ) thin -> Optional[String]
    comptime Adopter = def(
        Int, Checkpoint, String, List[String]
    ) thin raises -> Optional[Checkpoint]
    comptime Describer = def(Int) thin -> GraphDefinition
    comptime Releaser = def(Int) thin

    var _address: Int
    var _copies: Int
    """The address of an `Atomic[Int]`: how many handles share the child."""
    var _runner: Self.Runner
    var _checker: Self.Checker
    var _adopter: Self.Adopter
    var _describer: Self.Describer
    var _releaser: Self.Releaser

    def __init__(
        out self,
        address: Int,
        runner: Self.Runner,
        checker: Self.Checker,
        adopter: Self.Adopter,
        describer: Self.Describer,
        releaser: Self.Releaser,
    ):
        """Takes the child at `address`, which `releaser` frees when the last handle goes.
        """
        self._address = address
        self._copies = _malloc(size_of[Atomic[Int]]())
        Pointer[Atomic[Int], MutAnyOrigin](
            unsafe_from_address=self._copies
        ).unsafe_write(Atomic[Int](1))
        self._runner = runner
        self._checker = checker
        self._adopter = adopter
        self._describer = describer
        self._releaser = releaser

    def __init__(out self, *, copy: Self):
        self._address = copy._address
        self._copies = copy._copies
        self._runner = copy._runner
        self._checker = copy._checker
        self._adopter = copy._adopter
        self._describer = copy._describer
        self._releaser = copy._releaser
        _ = Pointer[Atomic[Int], MutAnyOrigin](
            unsafe_from_address=self._copies
        )[].fetch_add(1)

    def __deinit__(deinit self):
        if (
            Pointer[Atomic[Int], MutAnyOrigin](
                unsafe_from_address=self._copies
            )[].fetch_sub(1)
            == 1
        ):
            self._releaser(self._address)
            _free(self._copies)

    def run(self, call: SubgraphCall, state: Self.S) -> SubgraphOutcome[Self.S]:
        """Runs the child for the node that started with `state`, or resumes it from
        `call.resume`, and maps its result back."""
        return self._runner(self._address, call, state)

    def check_resume(
        self,
        checkpoint: Checkpoint,
        signal: HumanSignal,
        thread_id: String,
        path: List[String],
    ) -> Optional[String]:
        """Why the child can't be resumed from `checkpoint` (its levels, from the child's in), the
        child's level at `path` of thread `thread_id`; None if it can."""
        return self._checker(self._address, checkpoint, signal, thread_id, path)

    def adopt(
        self, checkpoint: Checkpoint, thread_id: String, path: List[String]
    ) raises -> Optional[Checkpoint]:
        """`checkpoint` (the child's levels) as the child graph takes it; raises with why not.
        """
        return self._adopter(self._address, checkpoint, thread_id, path)

    def definition(self) -> GraphDefinition:
        """The child graph's definition."""
        return self._describer(self._address)


struct _CaptureStore(CheckpointStore):
    """The store a subgraph's child runs against, as Rust's `CapturingStore`: nothing it writes is
    kept, as the child isn't a thread of its own, but the last checkpoint is, so the child's
    failure kind can reach the parent and a child that froze, failed or was stopped hands its
    checkpoint up to be nested in the parent's."""

    var last: Optional[Checkpoint]

    def __init__(out self):
        self.last = None

    def save(mut self, var checkpoint: Checkpoint) raises:
        self.last = checkpoint^

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        return None


struct _SubgraphBox[S: Copyable & Deinitable, T: Copyable & Deinitable](
    Movable
):
    """What a subgraph node's handle points at: the child graph and its two mappers.
    """

    var child: CompiledGraph[Self.T]
    var input: def(Self.S) thin -> Self.T
    var output: def(Self.S, var Self.T) thin -> Self.S

    def __init__(
        out self,
        var child: CompiledGraph[Self.T],
        input: def(Self.S) thin -> Self.T,
        output: def(Self.S, var Self.T) thin -> Self.S,
    ):
        self.child = child^
        self.input = input
        self.output = output


def _boxed[
    S: Copyable & Deinitable, T: Copyable & Deinitable
](address: Int) -> Pointer[_SubgraphBox[S, T], MutAnyOrigin]:
    return Pointer[_SubgraphBox[S, T], MutAnyOrigin](
        unsafe_from_address=address
    )


def _run_subgraph[
    S: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
](address: Int, call: SubgraphCall, state: S) -> SubgraphOutcome[S]:
    """Runs the child at `address` for a subgraph node that started with `state`, as Rust's
    `run_subgraph`: from its entry point on what `input` makes of `state`, or, resuming into the
    node, from the child's checkpoint in `call`, without calling `input` again. Its result goes
    through `output`. It runs at a level of its own, against a store that only keeps the last
    checkpoint, which a child that froze, was stopped or failed at a node hands back.
    """
    ref box = _boxed[S, T](address)[]
    var store = _CaptureStore()
    var scope = _RunScope(
        call.thread_id,
        call.node,
        call.path + "/",
        call.run_id,
        call.metadata.copy(),
        box.child._max_node_hops,
        call.stops.copy(),
        call.stream.copy(),
    )
    var result: GraphExecutionResult[T]
    if call.resume:
        result = box.child._resume_checkpoint[root=False](
            call.resume.value().copy(), None, call.signal, scope, store
        )
    else:
        result = box.child._execute[saves=True](
            scope, box.input(state), store, box.child._entry, 0, None, None
        )
    var captured = Optional[Checkpoint]()
    swap(captured, store.last)
    var outcome = SubgraphOutcome[S]()
    if result.interruption:
        if captured and captured.value().levels[0].status == STATUS_INTERRUPTED:
            outcome.frozen = True
            outcome.child = captured^
        else:
            outcome.error = NodeError.fatal(
                "subgraph '"
                + call.node
                + "' froze at '"
                + result.interruption.value().suspended_node
                + "' but its checkpoint was not captured"
            )
        return outcome^
    if result.cancellation:
        if captured and captured.value().levels[0].status == STATUS_CANCELLED:
            outcome.cancelled = True
            outcome.child = captured^
        else:
            outcome.error = NodeError.fatal(
                "subgraph '"
                + call.node
                + "' was cancelled at '"
                + result.cancellation.value().node
                + "' but its checkpoint was not captured"
            )
        return outcome^
    if result.error:
        _child_failure(
            Optional[String](call.node),
            result.error.value(),
            captured^,
            outcome,
        )
        return outcome^
    outcome.state = box.output(state, result.state.take())
    return outcome^


def _child_failure[
    S: Copyable & Deinitable
](
    node: Optional[String],
    error: StrataError,
    var captured: Optional[Checkpoint],
    mut outcome: SubgraphOutcome[S],
):
    """What a child run that failed with `error` becomes on the subgraph node `node`, or on a map
    item when `node` is None, as Rust's `child_failure`: a node failure is transient, with the
    retry hint the child recorded, when the child's `failed` checkpoint says its own recovery ran
    out on a transient failure, and fatal otherwise; hitting its hop limit is fatal; anything else
    (a routing gap, a refusal, a store's failure) is fatal and its message. A subgraph's messages
    start with its name; an item's don't, as its map names it. The child's `failed` checkpoint,
    when `captured` is one, goes with a node failure or a hop limit, for the parent to nest.
    """
    var named = String()
    if node:
        named = "subgraph '" + node.value() + "' "
    var failed = Optional[Checkpoint]()
    if captured and captured.value().levels[0].status == STATUS_FAILED:
        failed = captured^
    if error.kind == NODE_FAILED:
        var transient = False
        var hint = Optional[Int]()
        if failed and failed.value().levels[0].metadata:
            ref metadata = failed.value().levels[0].metadata.value()
            transient = metadata.get("error_kind", String()) == "transient"
            var stored = metadata.get(RETRY_AFTER_KEY)
            if stored:
                try:
                    hint = Int(stored.value())
                except:
                    pass
        var message = (
            named
            + "failed at '"
            + error.node
            + "' after "
            + String(error.attempts)
            + " attempt(s): "
            + error.message
        )
        if transient and hint:
            outcome.error = NodeError.transient_after(message, hint.value())
        elif transient:
            outcome.error = NodeError.transient(message)
        else:
            outcome.error = NodeError.fatal(message)
        outcome.child = failed^
    elif error.kind == HOP_LIMIT_EXCEEDED:
        outcome.error = NodeError.fatal(
            named + "hit its hop limit: " + error.message
        )
        outcome.child = failed^
    elif node:
        outcome.error = NodeError.fatal(
            "subgraph '" + node.value() + "': " + error.message
        )
    else:
        outcome.error = NodeError.fatal(error.message)


def _check_subgraph[
    S: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
](
    address: Int,
    checkpoint: Checkpoint,
    signal: HumanSignal,
    thread_id: String,
    path: List[String],
) -> Optional[String]:
    return _boxed[S, T](address)[].child._check_resume(
        checkpoint, signal, thread_id, path
    )


def _adopt_subgraph[
    S: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
](
    address: Int, checkpoint: Checkpoint, thread_id: String, path: List[String]
) raises -> Optional[Checkpoint]:
    return _boxed[S, T](address)[].child._adopt(checkpoint, thread_id, path)


def _describe_subgraph[
    S: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
](address: Int) -> GraphDefinition:
    return _boxed[S, T](address)[].child.to_definition()


def _release_subgraph[
    S: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
](address: Int):
    _ = _boxed[S, T](address).unsafe_take_pointee()
    _free(address)
