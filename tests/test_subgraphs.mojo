"""Subgraphs (`design/15-Subgraph-Composition.md`), a child's interrupt boundaries
(`design/16-Nested-Interrupts.md`) and stopping a run inside a subgraph
(`design/17-Async-Execution.md`), as Rust's.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/subgraphs.rs`,
`tests/nested_interrupts.rs` (with the shared `nested.json` and `nested-failed.json` fixtures) and
the subgraph tests of `tests/cancellation.rs` (with `nested-cancelled.json`). The export test is
`design/22`'s `graph-export/identity.json`.

Rust's tests count handler calls through captured counters. A Mojo handler can't capture, so the
tests that count keep a `Probe` on the heap, its address in a `Doc` state that a parent and its
child both use (the input mapper hands the address down). The tests that compare with a fixture
use `Order` and `Job`, the fixtures' own shapes, and cancel their run from a thread of their own.
Every handler that waits gives up after `PATIENCE_MS`, so a broken engine fails a test instead of
hanging it.

Not ported: streaming, a panic in a child (Mojo has no unwinding), and a signal for an outer level
(`LevelSignals`), which this engine doesn't have: a signal always reaches the innermost level.
"""

from std.atomic import Atomic
from std.collections import Dict
from std.ffi import c_int, external_call
from std.memory import OpaquePointer, Pointer
from std.sys import size_of
from std.sys._libc import free
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_true,
)
from std.time import sleep

from strata import (
    CANCELLED_CHECKPOINT_SCHEMA_VERSION,
    CANCEL_ENDED,
    CANCEL_REQUESTED,
    CANCEL_TIMEOUT,
    DECISION_CHECKPOINT_SCHEMA_VERSION,
    EXECUTION_ABORTED,
    NESTED_CHECKPOINT_SCHEMA_VERSION,
    NODE_FAILED,
    SCHEMA_VERSION,
    STATUS_CANCELLED,
    STATUS_ENDED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    CancellationToken,
    Checkpoint,
    CheckpointStore,
    CompileOptions,
    CompiledGraph,
    GraphExecutionResult,
    GraphIdentity,
    HumanSignal,
    InMemoryCheckpointStore,
    Interruption,
    NodeContext,
    NodeError,
    RecoveryPolicy,
    RunOptions,
    StateGraph,
    StrataError,
    checkpoint_to_json,
    definition_to_json,
    parse_state,
    read_checkpoint,
    read_graph_definition,
)

comptime PATIENCE_MS = 5000
"""How long a waiting handler waits before it gives up by itself."""

comptime LIFECYCLE = "schema/fixtures/checkpoint-lifecycle/"
comptime IDENTITY_EXPORT = "schema/fixtures/graph-export/identity.json"


# The fixtures' shapes: a parent `Order`, and a child `Job` of a different type on purpose.


@fieldwise_init
struct Order(Copyable, Defaultable):
    var amount: Int
    var log: List[String]
    var approved_by: Optional[String]

    def __init__(out self):
        self = Self(0, List[String](), None)


def order(amount: Int) -> Order:
    return Order(amount, List[String](), None)


@fieldwise_init
struct Job(Copyable, Defaultable):
    var n: Int
    var trail: List[String]
    var approved_by: Optional[String]

    def __init__(out self):
        self = Self(0, List[String](), None)


def to_job(o: Order) -> Job:
    return Job(o.amount, List[String](), None)


def from_job(entry: Order, var job: Job) -> Order:
    var next = entry.copy()
    next.amount = job.n
    for step in job.trail:
        next.log.append(step)
    next.approved_by = job.approved_by
    return next^


def keep_own_log(entry: Order, var job: Job) -> Order:
    """An output mapper that keeps the parent's own log rather than the child's.
    """
    return Order(job.n, entry.log.copy(), None)


def same_job(j: Job) -> Job:
    return Job(j.n, List[String](), None)


def inner_result(entry: Job, var inner: Job) -> Job:
    var next = entry.copy()
    next.n = inner.n
    for step in inner.trail:
        next.trail.append(step)
    next.approved_by = inner.approved_by
    return next^


def prepared(var o: Order) -> Order:
    o.log.append("prepared")
    return o^


def finished(var o: Order) -> Order:
    o.log.append("finished")
    return o^


def fell_back(var o: Order) -> Order:
    o.log.append("fell back")
    return o^


def routed(var o: Order) -> Order:
    o.log.append("routed")
    return o^


def large_order(o: Order) -> Bool:
    return o.amount >= 100


def double(var j: Job) -> Job:
    j.n *= 2
    j.trail.append("double")
    return j^


def add_one(var j: Job) -> Job:
    j.n += 1
    j.trail.append("add_one")
    return j^


def only(var j: Job) -> Job:
    j.n += 1
    j.trail.append("only")
    return j^


def grow(var j: Job) -> Job:
    j.n += 4
    j.trail.append("grow")
    return j^


def done(var j: Job) -> Job:
    j.trail.append("done")
    return j^


def below_ten(j: Job) -> Bool:
    return j.n < 10


def never(j: Job) -> Bool:
    return False


def add_fifty(var j: Job) -> Job:
    j.n += 50
    j.trail.append("double")
    return j^


def boom(var j: Job) raises NodeError -> Job:
    raise NodeError.fatal("boom")


def small(var j: Job) -> Job:
    j.n += 1
    j.trail.append("small")
    return j^


def large(var j: Job) -> Job:
    j.n += 1000
    j.trail.append("large")
    return j^


def bonus(var j: Job) -> Job:
    j.n += 1000
    j.trail.append("bonus")
    return j^


def draft(var j: Job) -> Job:
    j.n *= 2
    j.trail.append("draft")
    return j^


def approve(var j: Job) -> Job:
    j.trail.append("approve")
    return j^


def send(var j: Job) -> Job:
    j.n += 1
    j.trail.append("send")
    return j^


def mailbox_closed(var j: Job) raises NodeError -> Job:
    raise NodeError.fatal("mailbox closed")


def first(var j: Job) -> Job:
    j.trail.append("first")
    return j^


def second(var j: Job) -> Job:
    j.trail.append("second")
    return j^


def last(var j: Job) -> Job:
    j.trail.append("last")
    return j^


def open_(var j: Job) -> Job:
    j.trail.append("open")
    return j^


def close(var j: Job) -> Job:
    j.trail.append("close")
    return j^


def record_path(var j: Job, ctx: NodeContext) -> Job:
    j.trail.append(ctx.node_path())
    j.trail.append(ctx.thread_id())
    return j^


def job_waits(var j: Job, ctx: NodeContext) -> Job:
    """A `Send` that waits until its token is cancelled (or `PATIENCE_MS` passes).
    """
    var token = ctx.cancellation()
    var waited = 0
    while not token.is_cancelled() and waited < PATIENCE_MS:
        sleep(0.001)
        waited += 1
    return j^


def arithmetic_child() raises -> CompiledGraph[Job]:
    """`Double` -> `AddOne`: `n -> 2n + 1`."""
    var graph = StateGraph[Job]()
    graph.add_node("Double", double)
    graph.add_node("AddOne", add_one)
    graph.add_edge("Double", "AddOne")
    return graph.compile()


def review_child() raises -> CompiledGraph[Job]:
    """`Draft` (n * 2) -> `Approve` (an interrupt boundary) -> `Send` (n + 1).
    """
    var graph = StateGraph[Job]()
    graph.add_node("Draft", draft)
    graph.add_node("Approve", approve)
    graph.add_interrupt_boundary("Approve")
    graph.add_node("Send", send)
    graph.add_edge("Draft", "Approve")
    graph.add_edge("Approve", "Send")
    return graph.compile()


def review_child_whose_send_fails() raises -> CompiledGraph[Job]:
    """`review_child`, but `Send` fails fatally: what `nested-failed.json` records.
    """
    var graph = StateGraph[Job]()
    graph.add_node("Draft", draft)
    graph.add_node("Approve", approve)
    graph.add_interrupt_boundary("Approve")
    graph.add_fallible_node("Send", mailbox_closed)
    graph.add_edge("Draft", "Approve")
    graph.add_edge("Approve", "Send")
    return graph.compile()


def middle_child(grandchild: CompiledGraph[Job]) raises -> CompiledGraph[Job]:
    """`Open` -> `Inner` (a subgraph running `grandchild`) -> `Close`."""
    var graph = StateGraph[Job]()
    graph.add_node("Open", open_)
    graph.add_subgraph("Inner", grandchild, same_job, inner_result)
    graph.add_node("Close", close)
    graph.add_edge("Open", "Inner")
    graph.add_edge("Inner", "Close")
    return graph.compile()


def parent_around(child: CompiledGraph[Job]) -> StateGraph[Order]:
    """`Prepare` -> `Work` (the subgraph) -> `Finish`."""
    var graph = StateGraph[Order]()
    graph.add_node("Prepare", prepared)
    graph.add_subgraph("Work", child, to_job, from_job)
    graph.add_node("Finish", finished)
    graph.add_edge("Prepare", "Work")
    graph.add_edge("Work", "Finish")
    return graph^


def graph_around(
    child: CompiledGraph[Job], policy: Optional[RecoveryPolicy] = None
) raises -> CompiledGraph[Order]:
    """`parent_around(child)`, with `policy` on `Work` and, when it falls back, a `Fallback`
    node."""
    var graph = parent_around(child)
    if policy:
        if policy.value().fallback:
            graph.add_node("Fallback", fell_back)
        graph.set_recovery_policy("Work", policy.value().copy())
    return graph.compile()


def approve_as(who: String) -> HumanSignal:
    return HumanSignal.approve("token").with_override("approved_by", who)


# The counted shape: one `Doc` for parent and child, with a `Probe` on the heap.


struct Probe(Movable):
    """What one test's handlers share. Never freed: a handler the engine gave up on may still be
    running when its test returns."""

    var calls: Atomic[Int]
    """Calls to `Flaky`, from 1."""
    var failures: Int
    """How many calls to `Flaky` fail."""
    var fatal: Bool
    """Whether they fail fatally."""
    var inputs: Atomic[Int]
    var drafts: Atomic[Int]
    var approvals: Atomic[Int]
    var sends: Atomic[Int]
    var failing_sends: Int
    """How many calls to a failing `Send` fail."""
    var released: Atomic[Int]
    """Whether a hanging node, called again, does its work at once instead of waiting."""
    var cancel_run: Atomic[Int]
    """Whether a hanging node cancels `run_token` as it starts."""
    var run_token: CancellationToken
    var tokens: List[CancellationToken]
    """Every token a hanging node was given."""

    def __init__(out self):
        self.calls = Atomic[Int](0)
        self.failures = 0
        self.fatal = False
        self.inputs = Atomic[Int](0)
        self.drafts = Atomic[Int](0)
        self.approvals = Atomic[Int](0)
        self.sends = Atomic[Int](0)
        self.failing_sends = 0
        self.released = Atomic[Int](0)
        self.cancel_run = Atomic[Int](0)
        self.run_token = CancellationToken()
        self.tokens = List[CancellationToken]()

    def saw_cancel(self) -> Bool:
        if len(self.tokens) == 0:
            return False
        for token in self.tokens:
            if not token.is_cancelled():
                return False
        return True


def probe(address: Int) -> Pointer[Probe, MutAnyOrigin]:
    return Pointer[Probe, MutAnyOrigin](unsafe_from_address=address)


@fieldwise_init
struct Doc(Copyable, Defaultable):
    var steps: List[String]
    var note: Optional[String]
    var probe: Int
    """The address of the test's `Probe`."""

    def __init__(out self):
        self = Self(List[String](), None, 0)


def doc() -> Doc:
    """A fresh doc, with a fresh `Probe`."""
    var address = external_call["malloc", Int](size_of[Probe]())
    probe(address).unsafe_write(Probe())
    return Doc(List[String](), None, address)


def failing(failures: Int, fatal: Bool) -> Doc:
    """A doc whose `Flaky` fails its first `failures` calls, fatally or not."""
    var d = doc()
    probe(d.probe)[].failures = failures
    probe(d.probe)[].fatal = fatal
    return d^


def failing_sends(count: Int) -> Doc:
    """A doc whose failing `Send` fails its first `count` calls."""
    var d = doc()
    probe(d.probe)[].failing_sends = count
    return d^


def to_child(d: Doc) -> Doc:
    _ = probe(d.probe)[].inputs.fetch_add(1)
    return Doc(List[String](), d.note, d.probe)


def from_child(entry: Doc, var result: Doc) -> Doc:
    var merged = entry.copy()
    for step in result.steps:
        merged.steps.append(step)
    merged.note = result.note
    return merged^


def pass_doc(d: Doc) -> Doc:
    return d.copy()


def take_result(entry: Doc, var result: Doc) -> Doc:
    return result^


def d_prepare(var d: Doc) -> Doc:
    d.steps.append("prepare")
    return d^


def d_finish(var d: Doc) -> Doc:
    d.steps.append("finish")
    return d^


def d_fallback(var d: Doc) -> Doc:
    d.steps.append("fell back")
    return d^


def d_flaky(var d: Doc) raises NodeError -> Doc:
    """Rust's `flaky_child` node: fails its first `failures` calls, then works.
    """
    var p = probe(d.probe)
    var call = p[].calls.fetch_add(1) + 1
    if call <= p[].failures:
        var message = "call " + String(call) + " failed"
        if p[].fatal:
            raise NodeError.fatal(message)
        raise NodeError.transient(message)
    d.steps.append("flaky")
    return d^


def d_draft(var d: Doc) -> Doc:
    _ = probe(d.probe)[].drafts.fetch_add(1)
    d.steps.append("draft")
    return d^


def d_approve(var d: Doc) -> Doc:
    _ = probe(d.probe)[].approvals.fetch_add(1)
    d.steps.append("approve")
    return d^


def d_send(var d: Doc) -> Doc:
    d.steps.append("send")
    return d^


def d_send_fails(var d: Doc) raises NodeError -> Doc:
    """A `Send` that fails its first `failing_sends` calls fatally, `mailbox closed`.
    """
    var p = probe(d.probe)
    var call = p[].sends.fetch_add(1) + 1
    if call <= p[].failing_sends:
        raise NodeError.fatal("mailbox closed")
    d.steps.append("send")
    return d^


def d_send_busy(var d: Doc) raises NodeError -> Doc:
    """A `Send` whose first call fails transiently."""
    if probe(d.probe)[].sends.fetch_add(1) == 0:
        raise NodeError.transient("mail server busy")
    d.steps.append("send")
    return d^


def d_hang(var d: Doc, ctx: NodeContext) -> Doc:
    """Rust's `Hang` as `Send`: once released, sends at once; otherwise keeps its token, cancels
    the run if the probe says so, and waits until its token is cancelled."""
    var p = probe(d.probe)
    if p[].released.load() != 0:
        d.steps.append("send")
        return d^
    var token = ctx.cancellation()
    p[].tokens.append(token.copy())
    if p[].cancel_run.load() != 0:
        p[].run_token.cancel()
    var waited = 0
    while (
        not token.is_cancelled()
        and p[].released.load() == 0
        and waited < PATIENCE_MS
    ):
        sleep(0.001)
        waited += 1
    return d^


def flaky_child(own_retries: Int) raises -> CompiledGraph[Doc]:
    """A child whose only node is `Flaky`, with `own_retries` retries of its own.
    """
    var graph = StateGraph[Doc]()
    graph.add_fallible_node("Flaky", d_flaky)
    graph.set_recovery_policy("Flaky", RecoveryPolicy.retry(own_retries))
    return graph.compile()


def hanging_child() raises -> CompiledGraph[Doc]:
    """`Draft` -> `Send`, where `Send` hangs."""
    var graph = StateGraph[Doc]()
    graph.add_node("Draft", d_draft)
    graph.add_node("Send", d_hang)
    graph.add_edge("Draft", "Send")
    return graph.compile()


def counted_review_child() raises -> CompiledGraph[Doc]:
    """`Draft` -> `Approve` (a boundary) -> `Send`, counting drafts and approvals.
    """
    var graph = StateGraph[Doc]()
    graph.add_node("Draft", d_draft)
    graph.add_node("Approve", d_approve)
    graph.add_interrupt_boundary("Approve")
    graph.add_node("Send", d_send)
    graph.add_edge("Draft", "Approve")
    graph.add_edge("Approve", "Send")
    return graph.compile()


def sending_child(fails: Bool) raises -> CompiledGraph[Doc]:
    """`Approve` (a boundary, counted) -> `Send`, which fails as the probe says (`fails`) or
    fails its first call transiently."""
    var graph = StateGraph[Doc]()
    graph.add_node("Approve", d_approve)
    graph.add_interrupt_boundary("Approve")
    if fails:
        graph.add_fallible_node("Send", d_send_fails)
    else:
        graph.add_fallible_node("Send", d_send_busy)
    graph.add_edge("Approve", "Send")
    return graph.compile()


def doc_parent(child: CompiledGraph[Doc]) -> StateGraph[Doc]:
    """`Prepare` -> `Work` (the subgraph) -> `Finish`, for a `Doc`."""
    var graph = StateGraph[Doc]()
    graph.add_node("Prepare", d_prepare)
    graph.add_subgraph("Work", child, to_child, from_child)
    graph.add_node("Finish", d_finish)
    graph.add_edge("Prepare", "Work")
    graph.add_edge("Work", "Finish")
    return graph^


def doc_graph(
    child: CompiledGraph[Doc], policy: Optional[RecoveryPolicy] = None
) raises -> CompiledGraph[Doc]:
    var graph = doc_parent(child)
    if policy:
        if policy.value().fallback:
            graph.add_node("Fallback", d_fallback)
        graph.set_recovery_policy("Work", policy.value().copy())
    return graph.compile()


def options_of(d: Doc) -> RunOptions:
    """Run options with the probe's token as the run's."""
    return RunOptions().with_cancellation(probe(d.probe)[].run_token)


def cancelling(var d: Doc) -> Doc:
    """`d`, with its hanging node cancelling the run's token as it starts."""
    _ = probe(d.probe)[].cancel_run.fetch_add(1)
    return d^


# Assertions.


def completed[
    S: Copyable & Deinitable
](var result: GraphExecutionResult[S]) raises -> S:
    if not result.is_completed():
        if result.error:
            raise Error(
                "expected Completed, got " + String(result.error.value())
            )
        if result.interruption:
            raise Error("expected Completed, got Interrupted")
        raise Error("expected Completed, got Cancelled")
    return result.state.take()


def interrupted[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> Interruption:
    if not result.interruption:
        if result.error:
            raise Error(
                "expected Interrupted, got " + String(result.error.value())
            )
        raise Error("expected Interrupted")
    return result.interruption.value().copy()


def failed[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> StrataError:
    if not result.error:
        raise Error("expected Failed")
    return result.error.value().copy()


def strings(*items: String) -> List[String]:
    var list = List[String]()
    for item in items:
        list.append(item)
    return list^


def assert_strings(actual: List[String], expected: List[String]) raises:
    var shown = String()
    for item in actual:
        shown += item + ","
    assert_equal(len(actual), len(expected), shown)
    for index in range(len(expected)):
        assert_equal(actual[index], expected[index])


def saved(
    store: InMemoryCheckpointStore, thread_id: String
) raises -> Checkpoint:
    """The thread's latest checkpoint; raises when nothing was saved."""
    var checkpoint = store.load(thread_id)
    if not checkpoint:
        raise Error("nothing was saved for thread '" + thread_id + "'")
    return checkpoint.value().copy()


def where_(checkpoint: Checkpoint) -> List[String]:
    """Where a checkpoint stands at every level, as Rust's `waiting_at`."""
    var path = List[String]()
    for level in checkpoint.levels:
        path.append(level.suspended_node.or_else(String()))
    return path^


def without_timestamps(var checkpoint: Checkpoint) -> String:
    """The checkpoint as JSON, with its `created_at` and `decided_at` blanked at every level: a
    live run sets them to now."""
    for ref level in checkpoint.levels:
        level.created_at = String()
        if level.decision:
            level.decision.value().decided_at = String()
    return checkpoint_to_json(checkpoint)


def compile_error(graph: StateGraph[Order]) -> String:
    try:
        _ = graph.compile()
    except e:
        return String(e)
    return "compiled"


@fieldwise_init
struct _Later(Movable):
    var token: CancellationToken
    var ms: Int


def _cancel_later_main(address: Int) -> Int:
    var later = Pointer[_Later, MutAnyOrigin](
        unsafe_from_address=address
    ).unsafe_take_pointee()
    free(OpaquePointer[MutAnyOrigin](unsafe_from_address=address))
    sleep(Float64(later.ms) / 1000.0)
    later.token.cancel()
    return 0


def cancel_later(token: CancellationToken, ms: Int) raises:
    """Cancels `token` after `ms`, from a thread of its own."""
    var address = external_call["malloc", Int](size_of[_Later]())
    Pointer[_Later, MutAnyOrigin](unsafe_from_address=address).unsafe_write(
        _Later(token.copy(), ms)
    )
    var thread = 0
    if (
        external_call["pthread_create", c_int](
            Pointer(to=thread), 0, _cancel_later_main, address
        )
        != 0
    ):
        raise Error("couldn't start the cancelling thread")
    _ = external_call["pthread_detach", c_int](thread)


# Running a subgraph (`tests/subgraphs.rs`).


def test_a_child_graph_with_its_own_state_type_runs_as_one_node() raises:
    var graph = graph_around(arithmetic_child())
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", order(5), store))

    assert_equal(result.amount, 11)
    assert_strings(
        result.log, strings("prepared", "double", "add_one", "finished")
    )
    assert_equal(store.thread_count(), 0)


def test_a_child_starts_at_its_own_entry_point() raises:
    var child = StateGraph[Job]()
    child.add_node("AddOne", add_one)
    child.add_node("Double", double)
    child.set_entry_point("Double")
    child.add_edge("Double", "AddOne")
    var store = InMemoryCheckpointStore()

    var result = completed(
        graph_around(child.compile()).run("t", order(5), store)
    )

    assert_equal(result.amount, 11)
    assert_strings(
        result.log, strings("prepared", "double", "add_one", "finished")
    )


def test_a_run_with_no_thread_runs_a_subgraph_too() raises:
    var result = completed(graph_around(arithmetic_child()).run(order(5)))

    assert_equal(result.amount, 11)


def test_the_output_mapper_receives_the_state_the_node_started_with() raises:
    var child = StateGraph[Job]()
    child.add_node("Only", only)
    var graph = StateGraph[Order]()
    graph.add_node("Prepare", prepared)
    graph.add_subgraph("Work", child.compile(), to_job, keep_own_log)
    graph.add_edge("Prepare", "Work")
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", order(1), store))

    assert_equal(result.amount, 2)
    assert_strings(result.log, strings("prepared"))


def test_the_childs_own_conditional_edges_run_inside_the_node() raises:
    var child = StateGraph[Job]()
    child.add_node("Grow", grow)
    child.add_node("Done", done)
    child.add_conditional_edge("Grow", "Grow", below_ten)
    child.add_edge("Grow", "Done")
    var store = InMemoryCheckpointStore()

    var result = completed(
        graph_around(child.compile()).run("t", order(1), store)
    )

    assert_equal(result.amount, 13)
    assert_strings(
        result.log,
        strings("prepared", "grow", "grow", "grow", "done", "finished"),
    )


def test_a_child_recovers_itself_and_the_parent_never_sees_the_failure() raises:
    # Fails twice, works on the third attempt; the child's own policy allows two retries.
    var graph = doc_graph(flaky_child(2), RecoveryPolicy())
    var store = InMemoryCheckpointStore()
    var d = failing(2, False)
    var address = d.probe

    var result = completed(graph.run("t", d^, store))

    assert_equal(probe(address)[].calls.load(), 3)
    assert_strings(result.steps, strings("prepare", "flaky", "finish"))
    assert_equal(store.thread_count(), 0)


def test_a_fatal_child_failure_fails_the_parent_node_and_persists_the_parents_state() raises:
    var graph = doc_graph(flaky_child(5))
    var store = InMemoryCheckpointStore()
    var d = failing(1000, True)
    var address = d.probe

    var error = failed(graph.run("order-1", d^, store))

    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Work")
    assert_equal(error.attempts, 1)
    assert_equal(
        error.message,
        "subgraph 'Work' failed at 'Flaky' after 1 attempt(s): call 1 failed",
    )
    # The child's own policy would allow retries, but a fatal error skips them.
    assert_equal(probe(address)[].calls.load(), 1)
    # The one checkpoint is the parent's, holding its state from before the subgraph node ran.
    assert_equal(store.thread_count(), 1)
    var checkpoint = saved(store, "order-1")
    ref top = checkpoint.levels[0]
    assert_equal(top.status, STATUS_FAILED)
    assert_equal(top.suspended_node.value(), "Work")
    assert_strings(parse_state[Doc](top.frozen_state).steps, strings("prepare"))
    assert_equal(top.metadata.value()["error_kind"], "fatal")
    # It nests the child's own failed checkpoint, named after the subgraph node.
    assert_equal(len(checkpoint.levels), 2)
    assert_equal(top.schema_version, NESTED_CHECKPOINT_SCHEMA_VERSION)
    ref child = checkpoint.levels[1]
    assert_equal(child.thread_id, "Work")
    assert_equal(child.status, STATUS_FAILED)
    assert_equal(child.suspended_node.value(), "Flaky")
    assert_equal(child.metadata.value()["error"], "call 1 failed")


def test_a_transient_child_failure_is_transient_to_the_parent_and_a_retry_reruns_the_whole_child() raises:
    # Every attempt fails. The child retries once (2 calls a child run); the parent retries
    # twice (3 child runs): 6 calls.
    var graph = doc_graph(flaky_child(1), RecoveryPolicy.retry(2))
    var store = InMemoryCheckpointStore()
    var d = failing(1000, False)
    var address = d.probe

    var error = failed(graph.run("t", d^, store))

    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.attempts, 3)
    assert_equal(probe(address)[].calls.load(), 6)
    assert_equal(
        saved(store, "t").levels[0].metadata.value()["error_kind"],
        "transient",
    )


def test_a_fatal_child_failure_is_not_retried_by_the_parents_policy() raises:
    var graph = doc_graph(flaky_child(0), RecoveryPolicy.retry(5))
    var store = InMemoryCheckpointStore()
    var d = failing(1000, True)
    var address = d.probe

    var error = failed(graph.run("t", d^, store))

    assert_equal(error.attempts, 1)
    assert_equal(probe(address)[].calls.load(), 1)


def test_a_transient_child_failure_recovers_when_the_parent_retries() raises:
    # The child has no retry of its own; the first run fails, the second works.
    var graph = doc_graph(flaky_child(0), RecoveryPolicy.retry(1))
    var store = InMemoryCheckpointStore()
    var d = failing(1, False)
    var address = d.probe

    var result = completed(graph.run("t", d^, store))

    assert_equal(probe(address)[].calls.load(), 2)
    assert_strings(result.steps, strings("prepare", "flaky", "finish"))


def test_a_fallback_runs_on_the_state_from_before_the_subgraph() raises:
    # The child does real work, then fails: none of it may leak.
    var child = StateGraph[Job]()
    child.add_node("Double", add_fifty)
    child.add_fallible_node("Boom", boom)
    child.add_edge("Double", "Boom")
    var graph = graph_around(
        child.compile(), RecoveryPolicy().with_fallback("Fallback")
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", order(5), store))

    assert_equal(result.amount, 5)
    assert_strings(result.log, strings("prepared", "fell back"))
    assert_equal(store.thread_count(), 0)


def test_a_childs_routing_gap_is_a_fatal_failure() raises:
    var child = StateGraph[Job]()
    child.add_node("Start", done)
    child.add_node("Never", done)
    child.add_conditional_edge("Start", "Never", never)
    var graph = graph_around(child.compile(), RecoveryPolicy.retry(3))
    var store = InMemoryCheckpointStore()

    var error = failed(graph.run("t", order(1), store))

    # Retrying can't fix a routing gap.
    assert_equal(error.attempts, 1)
    assert_equal(
        error.message,
        "subgraph 'Work': no outgoing edge condition matched for node 'Start'",
    )
    # The child left no failed checkpoint of its own, so nothing is nested.
    var checkpoint = saved(store, "t")
    assert_equal(len(checkpoint.levels), 1)
    assert_equal(checkpoint.levels[0].suspended_node.value(), "Work")
    assert_equal(checkpoint.levels[0].schema_version, SCHEMA_VERSION)


def test_subgraphs_nest() raises:
    var middle = StateGraph[Job]()
    middle.add_subgraph("Inner", arithmetic_child(), same_job, inner_result)
    middle.add_node("Bonus", bonus)
    middle.add_edge("Inner", "Bonus")
    var store = InMemoryCheckpointStore()

    var result = completed(
        graph_around(middle.compile()).run("t", order(5), store)
    )

    assert_equal(result.amount, 1011)
    assert_strings(
        result.log,
        strings("prepared", "double", "add_one", "bonus", "finished"),
    )


def test_a_failure_deep_in_a_nested_subgraph_reaches_the_top_with_its_kind() raises:
    var middle = StateGraph[Doc]()
    middle.add_subgraph("Inner", flaky_child(0), pass_doc, take_result)
    var graph = doc_graph(middle.compile(), RecoveryPolicy.retry(4))
    var store = InMemoryCheckpointStore()
    var d = failing(1000, True)
    var address = d.probe

    var error = failed(graph.run("t", d^, store))

    # Still fatal two levels up.
    assert_equal(error.attempts, 1)
    assert_equal(
        error.message,
        (
            "subgraph 'Work' failed at 'Inner' after 1 attempt(s): subgraph"
            " 'Inner' failed at 'Flaky' after 1 attempt(s): call 1 failed"
        ),
    )
    assert_equal(probe(address)[].calls.load(), 1)
    # A failed checkpoint at every level.
    assert_strings(where_(saved(store, "t")), strings("Work", "Inner", "Flaky"))


def test_one_child_graph_can_back_several_nodes() raises:
    var child = arithmetic_child()
    var graph = StateGraph[Order]()
    graph.add_subgraph("First", child, to_job, from_job)
    graph.add_subgraph("Second", child, to_job, from_job)
    graph.add_edge("First", "Second")
    var store = InMemoryCheckpointStore()

    # 1 -> 3 -> 7
    assert_equal(completed(graph.compile().run("t", order(1), store)).amount, 7)


def test_a_subgraph_can_be_the_parents_interrupt_boundary() raises:
    var builder = parent_around(arithmetic_child())
    builder.add_interrupt_boundary("Work")
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", order(5), store)

    var stop = interrupted(result)
    assert_equal(stop.suspended_node, "Work")
    assert_equal(stop.next_node, "Finish")
    assert_equal(result.state.value().amount, 11)
    var resumed = completed(graph.resume("t", HumanSignal(), store))
    assert_equal(resumed.amount, 11)
    assert_strings(
        resumed.log, strings("prepared", "double", "add_one", "finished")
    )


def test_a_supervisor_routes_to_one_of_several_subgraphs() raises:
    var small_child = StateGraph[Job]()
    small_child.add_node("Small", small)
    var large_child = StateGraph[Job]()
    large_child.add_node("Large", large)
    var builder = StateGraph[Order]()
    builder.add_node("Supervisor", routed)
    builder.add_subgraph("SmallAgent", small_child.compile(), to_job, from_job)
    builder.add_subgraph("LargeAgent", large_child.compile(), to_job, from_job)
    builder.add_conditional_edge("Supervisor", "LargeAgent", large_order)
    builder.add_edge("Supervisor", "SmallAgent")
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()

    var small_result = completed(graph.run("a", order(5), store))
    var large_result = completed(graph.run("b", order(500), store))

    assert_strings(small_result.log, strings("routed", "small"))
    assert_strings(large_result.log, strings("routed", "large"))
    assert_equal(large_result.amount, 1500)


def test_a_boundary_naming_a_node_the_child_does_not_have_never_triggers() raises:
    var child = StateGraph[Job]()
    child.add_node("Only", only)
    child.add_interrupt_boundary("Ghost")
    var store = InMemoryCheckpointStore()

    assert_equal(
        completed(
            graph_around(child.compile()).run("t", order(1), store)
        ).amount,
        2,
    )


def test_a_recovery_policy_and_a_timeout_can_be_set_on_a_subgraph_node() raises:
    # A subgraph counts as fallible, so `compile()` takes a policy on it.
    var graph = parent_around(arithmetic_child())
    graph.set_recovery_policy("Work", RecoveryPolicy.retry(1))
    graph.set_timeout("Work", 1000)
    assert_equal(compile_error(graph), "compiled")


def test_adding_a_subgraphs_name_again_as_a_plain_node_replaces_it() raises:
    var graph = parent_around(arithmetic_child())
    graph.add_node("Work", prepared)
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", order(5), store))

    assert_strings(result.log, strings("prepared", "prepared", "finished"))
    # A plain node can't carry a policy any more.
    graph.set_recovery_policy("Work", RecoveryPolicy.retry(1))
    assert_equal(
        compile_error(graph),
        "recovery policy set for 'Work', which is not a fallible node",
    )


def test_a_childs_nodes_are_told_their_path_and_the_outermost_thread() raises:
    var leaf = StateGraph[Job]()
    leaf.add_node("Leaf", record_path)
    var middle = StateGraph[Job]()
    middle.add_subgraph("Inner", leaf.compile(), same_job, inner_result)
    var store = InMemoryCheckpointStore()

    var result = completed(
        graph_around(middle.compile()).run("t", order(1), store)
    )

    assert_strings(
        result.log, strings("prepared", "Work/Inner/Leaf", "t", "finished")
    )


def recover(var j: Job, ctx: NodeContext) -> Job:
    var failure = ctx.last_failure().value().copy()
    j.trail.append(failure.node)
    j.trail.append(failure.node_path)
    j.trail.append("timed out" if failure.timed_out else "failed")
    return j^


def test_a_fallback_inside_a_subgraph_is_told_the_failed_nodes_path() raises:
    var child = StateGraph[Job]()
    child.add_fallible_node("Boom", boom)
    child.add_node("Recover", recover)
    child.set_recovery_policy("Boom", RecoveryPolicy().with_fallback("Recover"))
    var store = InMemoryCheckpointStore()

    var result = completed(
        graph_around(child.compile()).run("t", order(1), store)
    )

    assert_strings(
        result.log,
        strings("prepared", "Boom", "Work/Boom", "failed", "finished"),
    )


def test_the_childs_hop_limit_is_its_own_and_the_runs_is_the_outermost_levels() raises:
    var limited = StateGraph[Job]()
    limited.add_node("Double", double)
    limited.add_node("AddOne", add_one)
    limited.add_edge("Double", "AddOne")
    var store = InMemoryCheckpointStore()

    # The run's limit of 3 counts the parent's three nodes, not the child's two.
    var options = RunOptions().with_max_node_hops(3)
    assert_equal(
        completed(
            graph_around(limited.compile()).run_with(
                "a", order(5), store, options
            )
        ).amount,
        11,
    )

    # A child's own limit stops the child, which fails the node fatally.
    var graph = graph_around(
        limited.compile_with(CompileOptions().with_max_node_hops(1)),
        RecoveryPolicy.retry(2),
    )
    var error = failed(graph.run("b", order(5), store))
    assert_equal(error.attempts, 1)
    assert_equal(
        error.message,
        (
            "subgraph 'Work' hit its hop limit: hop limit of 1 reached: node"
            " 'AddOne' would be hop 2"
        ),
    )
    var checkpoint = saved(store, "b")
    assert_strings(where_(checkpoint), strings("Work", "AddOne"))
    assert_equal(
        checkpoint.levels[1].metadata.value()["error_kind"], "hop_limit"
    )


def test_a_subgraph_node_is_exported_with_its_childs_definition() raises:
    var probe_graph = StateGraph[Job]()
    probe_graph.add_node("Probe", only)
    var remediation = StateGraph[Job]()
    remediation.add_node("Apply", only)
    remediation.add_subgraph(
        "Check", probe_graph.compile(), same_job, inner_result
    )
    remediation.add_edge("Apply", "Check")
    var incident = StateGraph[Order]()
    incident.add_node("Plan", prepared)
    incident.add_subgraph(
        "Remediate",
        remediation.compile_with(CompileOptions().with_graph_id("remediation")),
        to_job,
        from_job,
    )
    incident.add_node("Report", finished)
    incident.add_edge("Plan", "Remediate")
    incident.add_edge("Remediate", "Report")
    var graph = incident.compile_with(
        CompileOptions().with_graph_id("incident").with_graph_version("1")
    )

    assert_equal(
        definition_to_json(graph.to_definition()),
        definition_to_json(read_graph_definition(IDENTITY_EXPORT)),
    )


# A child's boundaries (`tests/nested_interrupts.rs`).


def test_a_childs_boundary_freezes_the_whole_run_at_the_subgraph_node() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", order(5), store)

    var stop = interrupted(result)
    assert_equal(stop.suspended_node, "Work")
    # A resume re-enters the subgraph node, so that is where it continues.
    assert_equal(stop.next_node, "Work")
    assert_strings(stop.waiting_at, strings("Work", "Approve"))
    # The state the node started with, not the child's.
    assert_equal(result.state.value().amount, 5)
    assert_strings(result.state.value().log, strings("prepared"))


def test_a_flat_freeze_reports_the_boundary_as_where_it_is_waiting() raises:
    var child = StateGraph[Job]()
    child.add_node("Approve", approve)
    child.add_interrupt_boundary("Approve")
    var store = InMemoryCheckpointStore()

    var stop = interrupted(child.compile().run("t", Job(), store))

    assert_strings(stop.waiting_at, strings("Approve"))


def test_the_parents_checkpoint_nests_the_childs() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = graph.run("t", order(5), store)

    var checkpoint = saved(store, "t")
    assert_equal(len(checkpoint.levels), 2)
    ref parent = checkpoint.levels[0]
    assert_equal(parent.schema_version, NESTED_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(parent.status, STATUS_INTERRUPTED)
    assert_equal(parent.suspended_node.value(), "Work")
    assert_equal(parent.next_node.value(), "Work")
    assert_equal(parse_state[Order](parent.frozen_state).amount, 5)
    ref child = checkpoint.levels[1]
    # A nested checkpoint is named after the subgraph node it belongs to.
    assert_equal(child.thread_id, "Work")
    assert_equal(child.schema_version, SCHEMA_VERSION)
    assert_equal(child.status, STATUS_INTERRUPTED)
    assert_equal(child.suspended_node.value(), "Approve")
    assert_equal(child.next_node.value(), "Send")
    var job = parse_state[Job](child.frozen_state)
    assert_equal(job.n, 10)
    assert_strings(job.trail, strings("draft", "approve"))


def test_resume_continues_the_child_from_where_it_froze_then_the_parent() raises:
    var graph = doc_graph(counted_review_child())
    var store = InMemoryCheckpointStore()
    var d = doc()
    var address = d.probe
    _ = interrupted(graph.run("t", d^, store))

    var result = completed(graph.resume("t", HumanSignal(), store))

    assert_strings(
        result.steps, strings("prepare", "draft", "approve", "send", "finish")
    )
    # The child picked up after `Approve`: neither its input mapper nor `Draft` ran again.
    assert_equal(probe(address)[].inputs.load(), 1)
    assert_equal(probe(address)[].drafts.load(), 1)


def test_only_the_resumed_subgraph_node_re_enters_its_child() raises:
    var graph = StateGraph[Order]()
    graph.add_node("Prepare", prepared)
    graph.add_subgraph("Work", review_child(), to_job, from_job)
    graph.add_subgraph("Again", review_child(), to_job, from_job)
    graph.add_node("Finish", finished)
    graph.add_edge("Prepare", "Work")
    graph.add_edge("Work", "Again")
    graph.add_edge("Again", "Finish")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(compiled.run("t", order(5), store))

    var stop = interrupted(compiled.resume("t", HumanSignal(), store))

    # `Again` runs its child from the start, and asks again.
    assert_strings(stop.waiting_at, strings("Again", "Approve"))
    var level = saved(store, "t").levels[1].copy()
    assert_equal(level.thread_id, "Again")
    var job = parse_state[Job](level.frozen_state)
    assert_equal(job.n, 22)
    assert_strings(job.trail, strings("draft", "approve"))


def test_field_overrides_reach_the_childs_state_and_not_the_parents() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    # Only the parent has a `log`, and it isn't what was reviewed.
    var signal = (
        HumanSignal.approve("token")
        .with_override("approved_by", "admin_01")
        .with_override("log", "tampered")
    )

    var result = completed(graph.resume("t", signal, store))

    assert_equal(result.approved_by.value(), "admin_01")
    assert_strings(
        result.log,
        strings("prepared", "draft", "approve", "send", "finished"),
    )
    # The child answered its boundary, so the child's level would carry the decision; the parent's
    # keeps none.


def test_the_resumed_checkpoint_keeps_its_nested_child_and_is_stamped() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    _ = completed(graph.resume("t", HumanSignal(), store))

    var resumed = saved(store, "t")

    assert_true(Bool(resumed.levels[0].resumed_at))
    assert_equal(len(resumed.levels), 2)


def test_a_second_resume_of_the_same_nested_checkpoint_is_refused() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    _ = completed(graph.resume("t", HumanSignal(), store))

    var error = failed(graph.resume("t", HumanSignal(), store))

    assert_equal(error.kind, EXECUTION_ABORTED)
    assert_equal(error.message, "checkpoint for thread 't' was already resumed")


def test_a_second_boundary_in_the_child_freezes_again_with_a_fresh_nested_checkpoint() raises:
    var child = StateGraph[Job]()
    child.add_node("First", first)
    child.add_interrupt_boundary("First")
    child.add_node("Second", second)
    child.add_interrupt_boundary("Second")
    child.add_node("Last", last)
    child.add_edge("First", "Second")
    child.add_edge("Second", "Last")
    var graph = parent_around(child.compile()).compile()
    var store = InMemoryCheckpointStore()

    _ = interrupted(graph.run("t", order(1), store))
    assert_strings(where_(saved(store, "t")), strings("Work", "First"))

    var stop = interrupted(graph.resume("t", HumanSignal(), store))
    assert_equal(stop.suspended_node, "Work")
    assert_strings(stop.waiting_at, strings("Work", "Second"))
    var again = saved(store, "t")
    # A new freeze, not the old one.
    assert_false(Bool(again.levels[0].resumed_at))
    assert_strings(where_(again), strings("Work", "Second"))

    var result = completed(graph.resume("t", HumanSignal(), store))
    assert_strings(
        result.log, strings("prepared", "first", "second", "last", "finished")
    )


def test_nesting_goes_to_any_depth() raises:
    var graph = parent_around(middle_child(review_child())).compile()
    var store = InMemoryCheckpointStore()

    var stop = interrupted(graph.run("t", order(5), store))
    assert_equal(stop.suspended_node, "Work")
    assert_equal(stop.next_node, "Work")
    assert_strings(stop.waiting_at, strings("Work", "Inner", "Approve"))

    var checkpoint = saved(store, "t")
    assert_equal(len(checkpoint.levels), 3)
    assert_equal(checkpoint.levels[1].thread_id, "Work")
    assert_equal(checkpoint.levels[1].suspended_node.value(), "Inner")
    assert_equal(
        checkpoint.levels[1].schema_version, NESTED_CHECKPOINT_SCHEMA_VERSION
    )
    assert_equal(checkpoint.levels[2].thread_id, "Inner")
    assert_equal(checkpoint.levels[2].suspended_node.value(), "Approve")
    assert_equal(checkpoint.levels[2].schema_version, SCHEMA_VERSION)

    var result = completed(graph.resume("t", approve_as("admin_02"), store))
    assert_strings(
        result.log,
        strings(
            "prepared",
            "open",
            "draft",
            "approve",
            "send",
            "close",
            "finished",
        ),
    )
    assert_equal(result.amount, 11)
    # The override travelled down to the grandchild and back up.
    assert_equal(result.approved_by.value(), "admin_02")


def test_the_subgraph_node_can_be_a_parent_boundary_after_its_child_completes() raises:
    var builder = parent_around(review_child())
    builder.add_interrupt_boundary("Work")
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()

    # First stop: inside the child.
    _ = interrupted(graph.run("t", order(5), store))
    assert_equal(len(saved(store, "t").levels), 2)

    # The child completes on resume, so the parent's own boundary on the node applies now: an
    # ordinary checkpoint, nesting nothing.
    var result = graph.resume("t", HumanSignal(), store)
    var stop = interrupted(result)
    assert_equal(stop.suspended_node, "Work")
    assert_equal(stop.next_node, "Finish")
    assert_equal(result.state.value().amount, 11)
    var plain = saved(store, "t")
    assert_equal(plain.levels[0].schema_version, SCHEMA_VERSION)
    assert_equal(len(plain.levels), 1)

    var state = completed(graph.resume("t", HumanSignal(), store))
    assert_strings(
        state.log, strings("prepared", "draft", "approve", "send", "finished")
    )


def test_a_childs_freeze_is_not_a_failure_so_the_recovery_policy_stays_out() raises:
    var graph = graph_around(
        review_child(), RecoveryPolicy.retry(3).with_fallback("Fallback")
    )
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", order(5), store)

    assert_equal(interrupted(result).suspended_node, "Work")
    # No fallback ran and nothing was retried.
    assert_strings(result.state.value().log, strings("prepared"))
    assert_equal(saved(store, "t").levels[0].status, STATUS_INTERRUPTED)


def test_a_retry_of_a_resumed_child_resumes_from_the_same_checkpoint() raises:
    var graph = doc_graph(sending_child(False), RecoveryPolicy.retry(1))
    var store = InMemoryCheckpointStore()
    var d = doc()
    var address = d.probe
    _ = interrupted(graph.run("t", d^, store))

    var result = completed(graph.resume("t", HumanSignal(), store))

    # `Send` failed once and the parent retried: it re-entered the child at the same place, so
    # nobody was asked twice.
    assert_equal(probe(address)[].sends.load(), 2)
    assert_equal(probe(address)[].approvals.load(), 1)
    assert_strings(
        result.steps, strings("prepare", "approve", "send", "finish")
    )


def test_a_child_that_fails_after_resume_persists_a_failed_checkpoint_at_the_subgraph_node() raises:
    var child = StateGraph[Job]()
    child.add_node("Approve", approve)
    child.add_interrupt_boundary("Approve")
    child.add_fallible_node("Send", mailbox_closed)
    child.add_edge("Approve", "Send")
    var graph = parent_around(child.compile()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))

    var error = failed(graph.resume("t", HumanSignal(), store))

    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Work")
    assert_true("mailbox closed" in error.message, error.message)
    var checkpoint = saved(store, "t")
    assert_equal(checkpoint.levels[0].status, STATUS_FAILED)
    assert_equal(checkpoint.levels[0].suspended_node.value(), "Work")
    # The child answered its boundary, so it carries that decision, and both levels are 1.3.0.
    assert_equal(
        checkpoint.levels[0].schema_version, DECISION_CHECKPOINT_SCHEMA_VERSION
    )
    assert_equal(len(checkpoint.levels), 2)
    assert_equal(checkpoint.levels[1].status, STATUS_FAILED)
    assert_equal(checkpoint.levels[1].suspended_node.value(), "Send")


def test_a_checkpoint_with_an_unsupported_schema_version_is_refused() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    var checkpoint = saved(store, "t")
    checkpoint.levels[0].schema_version = "2.0.0"
    store.save(checkpoint^)

    var error = failed(graph.resume("t", HumanSignal(), store))

    assert_equal(error.kind, EXECUTION_ABORTED)
    assert_true(
        "unsupported schema_version '2.0.0'" in error.message, error.message
    )


def test_a_nested_level_with_an_unsupported_schema_version_is_refused_by_its_path() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    var checkpoint = saved(store, "t")
    checkpoint.levels[1].schema_version = "2.0.0"
    store.save(checkpoint^)

    var error = failed(graph.resume("t", HumanSignal(), store))

    assert_equal(
        error.message,
        (
            "checkpoint for thread 't' at level [Work] has unsupported"
            " schema_version '2.0.0'"
        ),
    )
    # Refused before anything was written: the thread can still be resumed.
    assert_equal(len(store.log("t")), 2)


def test_a_nested_level_with_a_bad_hop_count_is_refused_by_its_path() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    var checkpoint = saved(store, "t")
    var metadata = Dict[String, String]()
    metadata["strata.hops"] = "many"
    checkpoint.levels[1].metadata = metadata^
    store.save(checkpoint^)

    var error = failed(graph.resume("t", HumanSignal(), store))

    assert_equal(
        error.message,
        (
            "checkpoint for thread 't' at level [Work] has an invalid"
            " 'strata.hops' value 'many'"
        ),
    )


def test_a_checkpoint_nesting_a_child_under_a_node_that_is_not_a_subgraph_is_refused() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    var checkpoint = saved(store, "t")
    checkpoint.levels[0].next_node = String("Prepare")
    store.save(checkpoint^)

    var error = failed(graph.resume("t", HumanSignal(), store))

    assert_equal(
        error.message,
        (
            "checkpoint nests a child graph under 'Prepare', which is not a"
            " subgraph node"
        ),
    )


def test_a_nested_level_another_graph_wrote_is_refused_by_its_path() raises:
    var child = review_child()
    var identified = StateGraph[Job]()
    identified.add_node("Draft", draft)
    identified.add_node("Approve", approve)
    identified.add_interrupt_boundary("Approve")
    identified.add_node("Send", send)
    identified.add_edge("Draft", "Approve")
    identified.add_edge("Approve", "Send")
    var graph = parent_around(
        identified.compile_with(CompileOptions().with_graph_id("review"))
    ).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    var checkpoint = saved(store, "t")
    assert_equal(
        checkpoint.levels[1].graph.value(), GraphIdentity("review", None)
    )
    checkpoint.levels[1].graph = GraphIdentity("drafting", None)
    store.save(checkpoint^)

    var error = failed(graph.resume("t", HumanSignal(), store))

    assert_equal(
        error.message,
        (
            "thread 't' at level [Work] was written by graph 'drafting'"
            " unversioned, not 'review' unversioned"
        ),
    )
    # A child graph with no identity refuses it too.
    var plain = parent_around(child).compile()
    assert_true(
        "and this graph has no identity"
        in failed(plain.resume("t", HumanSignal(), store)).message
    )


def test_ending_a_nested_thread_ends_every_level() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))

    var result = graph.end("t", store)

    assert_equal(result.cancellation.value().reason, CANCEL_ENDED)
    assert_strings(
        result.cancellation.value().stopped_at, strings("Work", "Approve")
    )
    var ended = saved(store, "t")
    assert_equal(ended.levels[0].status, STATUS_ENDED)
    assert_equal(ended.levels[1].status, STATUS_ENDED)


def test_freezing_matches_the_shared_nested_fixture_at_every_level() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()

    _ = interrupted(graph.run("thread_nested_demo", order(5), store))

    assert_equal(
        without_timestamps(saved(store, "thread_nested_demo")),
        without_timestamps(read_checkpoint(LIFECYCLE + "nested.json")),
    )


def test_freezing_with_metadata_matches_the_shared_metadata_nested_fixture() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    var options = (
        RunOptions()
        .with_metadata("incident", "INC-284891")
        .with_metadata("tenant", "acme")
    )

    _ = interrupted(
        graph.run_with("thread_metadata_demo", order(5), store, options)
    )

    assert_equal(
        without_timestamps(saved(store, "thread_metadata_demo")),
        without_timestamps(read_checkpoint(LIFECYCLE + "metadata-nested.json")),
    )


def test_resuming_the_shared_nested_fixture_produces_the_expected_completed_state() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    store.save(read_checkpoint(LIFECYCLE + "nested.json"))

    var result = completed(
        graph.resume("thread_nested_demo", approve_as("admin_01"), store)
    )

    assert_equal(result.amount, 11)
    assert_strings(
        result.log,
        strings("prepared", "draft", "approve", "send", "finished"),
    )
    assert_equal(result.approved_by.value(), "admin_01")


# Resuming a failed nested thread (`tests/nested_interrupts.rs`).


def test_a_failed_child_leaves_the_childs_failed_checkpoint_nested_in_the_parents() raises:
    var graph = doc_graph(sending_child(True))
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", failing_sends(1), store))

    var error = failed(
        graph.resume(
            "t",
            HumanSignal.approve("token").with_override("note", "admin_01"),
            store,
        )
    )

    assert_equal(error.kind, NODE_FAILED)
    var checkpoint = saved(store, "t")
    ref parent = checkpoint.levels[0]
    assert_equal(parent.status, STATUS_FAILED)
    assert_equal(parent.schema_version, DECISION_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(parent.suspended_node.value(), "Work")
    assert_equal(parent.next_node.value(), "Work")
    # The parent's is the state the subgraph node started with...
    assert_strings(
        parse_state[Doc](parent.frozen_state).steps, strings("prepare")
    )
    assert_false(Bool(parent.resumed_at))
    assert_true("mailbox closed" in parent.metadata.value()["error"])
    assert_false(Bool(parent.decision))
    # ...and the child's holds what the human answered, and where it stopped.
    ref child = checkpoint.levels[1]
    assert_equal(child.thread_id, "Work")
    assert_equal(child.status, STATUS_FAILED)
    assert_equal(child.schema_version, DECISION_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(child.decision.value().boundary, "Approve")
    assert_equal(child.suspended_node.value(), "Send")
    assert_equal(child.next_node.value(), "Send")
    var job = parse_state[Doc](child.frozen_state)
    assert_equal(job.note.value(), "admin_01")
    assert_strings(job.steps, strings("approve"))
    assert_equal(child.metadata.value()["error"], "mailbox closed")
    assert_strings(where_(checkpoint), strings("Work", "Send"))


def test_resuming_a_failed_nested_thread_re_enters_the_child_without_asking_again() raises:
    var graph = doc_graph(sending_child(True))
    var store = InMemoryCheckpointStore()
    var d = failing_sends(1)
    var address = d.probe
    _ = interrupted(graph.run("t", d^, store))
    _ = failed(
        graph.resume(
            "t",
            HumanSignal.approve("token").with_override("note", "admin_01"),
            store,
        )
    )

    # No signal this time: the human's earlier answer is in the checkpoint.
    var result = completed(graph.resume("t", HumanSignal(), store))

    assert_equal(probe(address)[].approvals.load(), 1)
    assert_equal(probe(address)[].sends.load(), 2)
    assert_equal(result.note.value(), "admin_01")
    assert_strings(
        result.steps, strings("prepare", "approve", "send", "finish")
    )
    # The failure it recovered from is spent.
    assert_true(Bool(saved(store, "t").levels[0].resumed_at))
    assert_equal(
        failed(graph.resume("t", HumanSignal(), store)).message,
        "checkpoint for thread 't' was already resumed",
    )


def test_a_signal_on_a_failed_resume_reaches_the_childs_committed_state() raises:
    var graph = parent_around(review_child_whose_send_fails()).compile()
    var working = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("t", order(5), store))
    _ = failed(graph.resume("t", approve_as("admin_01"), store))

    var result = completed(working.resume("t", approve_as("admin_02"), store))

    assert_equal(result.approved_by.value(), "admin_02")


def test_a_child_that_fails_again_on_resume_leaves_a_fresh_failed_checkpoint() raises:
    var graph = doc_graph(sending_child(True))
    var store = InMemoryCheckpointStore()
    var d = failing_sends(2)
    var address = d.probe
    _ = interrupted(graph.run("t", d^, store))
    _ = failed(
        graph.resume(
            "t",
            HumanSignal.approve("token").with_override("note", "admin_01"),
            store,
        )
    )

    _ = failed(graph.resume("t", HumanSignal(), store))

    # Still resumable, and still remembering the answer.
    var again = saved(store, "t")
    assert_equal(again.levels[0].status, STATUS_FAILED)
    assert_false(Bool(again.levels[0].resumed_at))
    assert_equal(
        parse_state[Doc](again.levels[1].frozen_state).note.value(),
        "admin_01",
    )
    var result = completed(graph.resume("t", HumanSignal(), store))
    assert_equal(probe(address)[].sends.load(), 3)
    assert_equal(result.note.value(), "admin_01")


def test_a_failure_three_levels_down_nests_a_failed_checkpoint_at_every_level_and_resumes() raises:
    var middle = StateGraph[Doc]()
    middle.add_subgraph("Inner", sending_child(True), pass_doc, take_result)
    var graph = doc_graph(middle.compile())
    var store = InMemoryCheckpointStore()
    var d = failing_sends(1)
    var address = d.probe
    _ = interrupted(graph.run("t", d^, store))
    _ = failed(
        graph.resume(
            "t",
            HumanSignal.approve("token").with_override("note", "admin_01"),
            store,
        )
    )

    var checkpoint = saved(store, "t")
    assert_strings(where_(checkpoint), strings("Work", "Inner", "Send"))
    ref middle_level = checkpoint.levels[1]
    assert_equal(middle_level.status, STATUS_FAILED)
    assert_equal(
        middle_level.schema_version, DECISION_CHECKPOINT_SCHEMA_VERSION
    )
    assert_false(Bool(middle_level.decision))
    ref grandchild = checkpoint.levels[2]
    assert_equal(grandchild.status, STATUS_FAILED)
    assert_equal(grandchild.decision.value().boundary, "Approve")

    var result = completed(graph.resume("t", HumanSignal(), store))

    assert_equal(probe(address)[].approvals.load(), 1)
    assert_equal(probe(address)[].sends.load(), 2)
    assert_equal(result.note.value(), "admin_01")
    assert_strings(
        result.steps, strings("prepare", "approve", "send", "finish")
    )


def test_failing_matches_the_shared_nested_failed_fixture_at_every_level() raises:
    var graph = parent_around(review_child_whose_send_fails()).compile()
    var store = InMemoryCheckpointStore()
    _ = interrupted(graph.run("thread_nested_failed_demo", order(5), store))

    _ = failed(
        graph.resume("thread_nested_failed_demo", approve_as("admin_01"), store)
    )

    assert_equal(
        without_timestamps(saved(store, "thread_nested_failed_demo")),
        without_timestamps(read_checkpoint(LIFECYCLE + "nested-failed.json")),
    )


def test_resuming_the_shared_nested_failed_fixture_completes_from_the_failed_node() raises:
    var graph = parent_around(review_child()).compile()
    var store = InMemoryCheckpointStore()
    store.save(read_checkpoint(LIFECYCLE + "nested-failed.json"))

    var result = completed(
        graph.resume("thread_nested_failed_demo", HumanSignal(), store)
    )

    assert_equal(result.amount, 11)
    assert_strings(
        result.log,
        strings("prepared", "draft", "approve", "send", "finished"),
    )
    assert_equal(result.approved_by.value(), "admin_01")


# Stopping a run inside a subgraph (`tests/cancellation.rs`).


def test_cancelled_inside_a_subgraph_nests_the_childs_checkpoint_and_resumes_there() raises:
    var graph = doc_graph(hanging_child())
    var store = InMemoryCheckpointStore()
    var d = cancelling(doc())
    var address = d.probe
    var options = options_of(d)

    var result = graph.run_with("t", d^, store, options)

    var cancellation = result.cancellation.value().copy()
    assert_equal(cancellation.node, "Work")
    assert_equal(cancellation.reason, CANCEL_REQUESTED)
    assert_strings(cancellation.stopped_at, strings("Work", "Send"))
    var checkpoint = saved(store, "t")
    ref parent = checkpoint.levels[0]
    assert_equal(parent.status, STATUS_CANCELLED)
    assert_equal(parent.schema_version, CANCELLED_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(parent.suspended_node.value(), "Work")
    assert_equal(parent.next_node.value(), "Work")
    assert_strings(
        parse_state[Doc](parent.frozen_state).steps, strings("prepare")
    )
    ref child = checkpoint.levels[1]
    assert_equal(child.status, STATUS_CANCELLED)
    assert_equal(child.schema_version, CANCELLED_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(child.thread_id, "Work")
    assert_equal(child.suspended_node.value(), "Send")
    assert_equal(child.next_node.value(), "Send")
    assert_strings(parse_state[Doc](child.frozen_state).steps, strings("draft"))
    assert_equal(child.metadata.value()["cancel_reason"], CANCEL_REQUESTED)
    assert_true(probe(address)[].saw_cancel(), "Send's token wasn't cancelled")

    _ = probe(address)[].released.fetch_add(1)
    var resumed = completed(graph.resume("t", HumanSignal(), store))

    assert_strings(resumed.steps, strings("prepare", "draft", "send", "finish"))
    assert_equal(probe(address)[].drafts.load(), 1)
    assert_equal(probe(address)[].inputs.load(), 1)


def test_cancellation_reaches_a_grandchild() raises:
    var middle = StateGraph[Doc]()
    middle.add_subgraph("Inner", hanging_child(), pass_doc, take_result)
    var graph = doc_graph(middle.compile())
    var store = InMemoryCheckpointStore()
    var d = cancelling(doc())
    var address = d.probe
    var options = options_of(d)

    var result = graph.run_with("t", d^, store, options)

    assert_strings(
        result.cancellation.value().stopped_at,
        strings("Work", "Inner", "Send"),
    )
    assert_strings(where_(saved(store, "t")), strings("Work", "Inner", "Send"))
    assert_true(probe(address)[].saw_cancel())


def test_a_subgraph_nodes_timeout_fails_it_and_nests_where_the_child_stopped() raises:
    var builder = doc_parent(hanging_child())
    builder.set_timeout("Work", 100)
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()
    var d = doc()
    var address = d.probe

    var error = failed(graph.run("t", d^, store))

    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Work")
    assert_equal(error.message, "node 'Work' timed out after 100 ms")
    var checkpoint = saved(store, "t")
    assert_equal(checkpoint.levels[0].status, STATUS_FAILED)
    assert_equal(
        checkpoint.levels[0].schema_version,
        CANCELLED_CHECKPOINT_SCHEMA_VERSION,
    )
    assert_equal(
        checkpoint.levels[0].metadata.value()["error_kind"], "transient"
    )
    assert_equal(len(checkpoint.levels), 2)
    assert_equal(checkpoint.levels[1].status, STATUS_CANCELLED)
    assert_equal(checkpoint.levels[1].suspended_node.value(), "Send")
    assert_equal(
        checkpoint.levels[1].metadata.value()["cancel_reason"], CANCEL_TIMEOUT
    )
    assert_true(probe(address)[].saw_cancel())

    # A resume re-enters the child where it was stopped: `Draft` doesn't run again.
    _ = probe(address)[].released.fetch_add(1)
    var resumed = completed(graph.resume("t", HumanSignal(), store))
    assert_strings(resumed.steps, strings("prepare", "draft", "send", "finish"))
    assert_equal(probe(address)[].drafts.load(), 1)


def test_a_subgraph_nodes_timeout_is_retried_from_where_the_child_stopped() raises:
    var builder = doc_parent(hanging_child())
    builder.set_timeout("Work", 100)
    builder.set_recovery_policy("Work", RecoveryPolicy.retry(1))
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()
    var d = doc()
    var address = d.probe

    var error = failed(graph.run("t", d^, store))

    # Each attempt runs the child again from its start, and each times out.
    assert_equal(error.attempts, 2)
    assert_equal(probe(address)[].drafts.load(), 2)
    assert_equal(probe(address)[].inputs.load(), 2)


def test_a_resume_started_cancelled_keeps_the_humans_answer_in_a_nested_thread() raises:
    var graph = doc_graph(counted_review_child())
    var store = InMemoryCheckpointStore()
    var d = doc()
    var address = d.probe
    _ = interrupted(graph.run("t", d^, store))
    var token = CancellationToken()
    token.cancel()

    var result = graph.resume_with(
        "t",
        HumanSignal.approve("token").with_override("note", "admin"),
        store,
        RunOptions().with_cancellation(token),
    )

    # Every level was re-entered before the run stopped, at the child's next node.
    assert_strings(
        result.cancellation.value().stopped_at, strings("Work", "Send")
    )
    var checkpoint = saved(store, "t")
    assert_equal(
        parse_state[Doc](checkpoint.levels[1].frozen_state).note.value(),
        "admin",
    )

    var resumed = completed(graph.resume("t", HumanSignal(), store))
    assert_strings(
        resumed.steps,
        strings("prepare", "draft", "approve", "send", "finish"),
    )
    assert_equal(resumed.note.value(), "admin")
    assert_equal(probe(address)[].drafts.load(), 1)


def order_graph(send_works: Bool) raises -> CompiledGraph[Order]:
    """`Prepare` -> `Work` (child: `Draft` -> `Send`) -> `Finish`: what `nested-cancelled.json`
    records, cancelled at `Send`, which waits for its token unless it works."""
    var child = StateGraph[Job]()
    child.add_node("Draft", draft)
    if send_works:
        child.add_node("Send", send)
    else:
        child.add_node("Send", job_waits)
    child.add_edge("Draft", "Send")
    return parent_around(child.compile()).compile()


def test_cancelling_inside_a_subgraph_matches_the_shared_nested_fixture() raises:
    var graph = order_graph(False)
    var store = InMemoryCheckpointStore()
    var token = CancellationToken()
    cancel_later(token, 100)

    var result = graph.run_with(
        "thread_nested_cancelled_demo",
        order(5),
        store,
        RunOptions().with_cancellation(token),
    )

    assert_strings(
        result.cancellation.value().stopped_at, strings("Work", "Send")
    )
    assert_equal(
        without_timestamps(saved(store, "thread_nested_cancelled_demo")),
        without_timestamps(
            read_checkpoint(LIFECYCLE + "nested-cancelled.json")
        ),
    )


def test_resuming_the_shared_nested_cancelled_fixture_re_enters_the_child() raises:
    var graph = order_graph(True)
    var store = InMemoryCheckpointStore()
    store.save(read_checkpoint(LIFECYCLE + "nested-cancelled.json"))

    var result = completed(
        graph.resume(
            "thread_nested_cancelled_demo",
            HumanSignal.approve("x").with_override("approved_by", "admin_01"),
            store,
        )
    )

    # `Draft` didn't run again (n is 10 from the fixture, + 1 by `Send`), and the override
    # reached the child.
    assert_equal(result.amount, 11)
    assert_strings(result.log, strings("prepared", "draft", "send", "finished"))
    assert_equal(result.approved_by.value(), "admin_01")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
