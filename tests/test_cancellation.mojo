"""Cancellation, deadlines and node timeouts, as Rust's (`design/17-Async-Execution.md`).

The expected results are Rust's own, from strata-core at v1.0.0: `tests/cancellation.rs` (cancel
before, during and between nodes; the deadline; timeouts retried, fallen back and failed; a
cancelled node never reaching its recovery policy; groups; resuming a cancelled thread once; the
shared `checkpoint-lifecycle/cancelled.json` fixture; a handler's own token) and the timeout checks
in `StateGraph::compile_with` (`src/graph.rs`).

Rust's tests cancel a run from the test while a handler waits, and count calls through captured
counters. A Mojo handler can't capture, so these keep a `Probe` on the heap, its address in the
state: a handler that is to cancel the run cancels the run's token, which the probe holds, as it
starts, then waits; a handler records its calls and the tokens it was given there. The fixture's
state has no room for a probe, so that test cancels its run from a thread of its own
(`cancel_later`). Every handler that waits gives up after `PATIENCE_MS`, so a broken engine fails a
test instead of hanging it.

Not ported here: cancelling inside a subgraph, which `test_subgraphs.mojo` covers, and streaming. A group's branches
get no context in this engine, so the group tests can't check that each branch saw its token
cancelled.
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
    CANCEL_DEADLINE,
    CANCEL_REQUESTED,
    EXECUTION_ABORTED,
    HOPS_KEY,
    NODE_FAILED,
    STATUS_CANCELLED,
    STATUS_FAILED,
    BackoffJitter,
    CancellationToken,
    Checkpoint,
    CompileOptions,
    GraphExecutionResult,
    HumanSignal,
    InMemoryCheckpointStore,
    NodeContext,
    NodeError,
    ParallelBranches,
    RecoveryPolicy,
    RunOptions,
    StateGraph,
    checkpoint_from_json,
    json_equal,
    now_milliseconds,
    parse_json,
    read_json_file,
)

comptime PATIENCE_MS = 5000
"""How long a waiting handler waits before it gives up by itself."""


struct Probe(Movable):
    """What one test's handlers share. Never freed: a handler the engine gave up on may still be
    running when its test returns."""

    var calls: Atomic[Int]
    """Calls to the slow node, from 1."""
    var prepares: Atomic[Int]
    var cancel_run: Atomic[Int]
    """Whether the slow node cancels `run_token` as it starts."""
    var released: Atomic[Int]
    """Whether the slow node, called again, does its work at once instead of waiting."""
    var gate: Atomic[Int]
    """Opened (1) to let a blocked handler return."""
    var finished: Atomic[Int]
    """Set by a blocked handler once its gate opened."""
    var run_token: CancellationToken
    var tokens: List[CancellationToken]
    """Every token a waiting handler was given, in call order."""
    var attempts: List[Int]
    """`ctx.attempt()` at each call to the slow node."""

    def __init__(out self):
        self.calls = Atomic[Int](0)
        self.prepares = Atomic[Int](0)
        self.cancel_run = Atomic[Int](0)
        self.released = Atomic[Int](0)
        self.gate = Atomic[Int](0)
        self.finished = Atomic[Int](0)
        self.run_token = CancellationToken()
        self.tokens = List[CancellationToken]()
        self.attempts = List[Int]()

    def saw_cancel(self) -> Bool:
        """Every token a waiting handler was given has been cancelled."""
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
    var note: String
    var probe: Int
    """The address of the test's `Probe`."""

    def __init__(out self):
        self = Self(List[String](), String(), 0)


def doc() -> Doc:
    """A fresh doc, with a fresh `Probe`."""
    var address = external_call["malloc", Int](size_of[Probe]())
    probe(address).unsafe_write(Probe())
    return Doc(List[String](), String(), address)


def cancelling() -> Doc:
    """A doc whose slow node cancels the run's token as it starts."""
    var d = doc()
    _ = probe(d.probe)[].cancel_run.fetch_add(1)
    return d^


def options_of(d: Doc) -> RunOptions:
    """Run options with the probe's token as the run's."""
    return RunOptions().with_cancellation(probe(d.probe)[].run_token)


def already_cancelled() -> RunOptions:
    var token = CancellationToken()
    token.cancel()
    return RunOptions().with_cancellation(token)


def wait_for(token: CancellationToken, p: Pointer[Probe, MutAnyOrigin]):
    """Waits until `token` is cancelled, the probe is released, or `PATIENCE_MS` passes.
    """
    var waited = 0
    while (
        not token.is_cancelled()
        and p[].released.load() == 0
        and waited < PATIENCE_MS
    ):
        sleep(0.001)
        waited += 1


def wait_for_gate(p: Pointer[Probe, MutAnyOrigin]):
    """Waits until the probe's gate opens, or `PATIENCE_MS` passes."""
    var waited = 0
    while p[].gate.load() == 0 and waited < PATIENCE_MS:
        sleep(0.001)
        waited += 1


def prepare(var d: Doc) -> Doc:
    _ = probe(d.probe)[].prepares.fetch_add(1)
    d.steps.append("prepare")
    return d^


def finish(var d: Doc) -> Doc:
    d.steps.append("finish")
    return d^


def fallback_node(var d: Doc) -> Doc:
    d.steps.append("fallback")
    return d^


def hang(var d: Doc, ctx: NodeContext) -> Doc:
    """Rust's `Hang`: once released, does its work at once; otherwise keeps its token, cancels
    the run if the probe says so, and waits until its token is cancelled."""
    var p = probe(d.probe)
    _ = p[].calls.fetch_add(1)
    p[].attempts.append(ctx.attempt())
    if p[].released.load() != 0:
        d.steps.append("slow")
        return d^
    var token = ctx.cancellation()
    p[].tokens.append(token.copy())
    if p[].cancel_run.load() != 0:
        p[].run_token.cancel()
    wait_for(token, p)
    return d^


def hang_fallible(var d: Doc, ctx: NodeContext) raises NodeError -> Doc:
    return hang(d^, ctx)


def hang_first(var d: Doc, ctx: NodeContext) raises NodeError -> Doc:
    """Waits on its first attempt, until it is given up on; does its work on any other.
    """
    if ctx.attempt() == 1:
        return hang(d^, ctx)
    _ = probe(d.probe)[].calls.fetch_add(1)
    d.steps.append("slow")
    return d^


def block(var d: Doc) -> Doc:
    """A handler with no context, which can't see a token: cancels the run if the probe says so,
    then blocks until the probe's gate opens."""
    var p = probe(d.probe)
    if p[].cancel_run.load() != 0:
        p[].run_token.cancel()
    wait_for_gate(p)
    _ = p[].finished.fetch_add(1)
    return d^


def quick(var d: Doc) -> Doc:
    return d^


def keep_entry(entry: Doc, var branches: List[Doc]) -> Doc:
    return entry.copy()


def around_hang() -> StateGraph[Doc]:
    """`Prepare` -> `Slow` -> `Finish`, with `Slow` a waiting node."""
    var graph = StateGraph[Doc]()
    graph.add_node("Prepare", prepare)
    graph.add_node("Slow", hang)
    graph.add_node("Finish", finish)
    graph.add_edge("Prepare", "Slow")
    graph.add_edge("Slow", "Finish")
    return graph^


def around(var graph: StateGraph[Doc]) -> StateGraph[Doc]:
    """`Prepare` -> `Slow` -> `Finish` around the `Slow` already in `graph`."""
    graph.add_node("Prepare", prepare)
    graph.add_node("Finish", finish)
    graph.add_edge("Prepare", "Slow")
    graph.add_edge("Slow", "Finish")
    graph.set_entry_point("Prepare")
    return graph^


def completed(var result: GraphExecutionResult[Doc]) raises -> Doc:
    if not result.is_completed():
        if result.error:
            raise Error(
                "expected Completed, got " + String(result.error.value())
            )
        if result.cancellation:
            raise Error(
                "expected Completed, got Cancelled at "
                + result.cancellation.value().node
            )
        raise Error("expected Completed")
    return result.state.take()


def assert_cancelled(result: GraphExecutionResult[Doc]) raises:
    if result.error:
        raise Error("expected Cancelled, got " + String(result.error.value()))
    assert_true(result.is_cancelled(), "expected Cancelled")
    assert_false(result.is_completed())


def strings(*items: String) -> List[String]:
    var list = List[String]()
    for item in items:
        list.append(item)
    return list^


def assert_strings(actual: List[String], expected: List[String]) raises:
    assert_equal(len(actual), len(expected))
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


def compile_error(graph: StateGraph[Doc]) -> String:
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
    """Cancels `token` after `ms`, from a thread of its own: how a caller cancels a run, which
    blocks the thread that started it."""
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


# Tokens.


def test_a_token_s_copies_share_one_flag() raises:
    var token = CancellationToken()
    var copy = token.copy()
    assert_false(token.is_cancelled())
    copy.cancel()
    assert_true(token.is_cancelled())
    copy.cancel()
    assert_true(copy.is_cancelled())


def test_a_hand_built_context_s_token_is_never_cancelled_unless_given_one() raises:
    var ctx = NodeContext("t", "A")
    assert_false(ctx.cancellation().is_cancelled())
    var token = CancellationToken()
    var given = NodeContext("t", "A").with_cancellation(token)
    token.cancel()
    assert_true(given.cancellation().is_cancelled())


# Cancelling a run.


def test_cancelling_during_a_node_persists_a_cancelled_checkpoint_at_that_node() raises:
    var start = cancelling()
    var p = probe(start.probe)
    var options = options_of(start)
    var store = InMemoryCheckpointStore()

    var result = (
        around_hang()
        .compile()
        .run_with("thread_cancel", start^, store, options)
    )

    assert_cancelled(result)
    ref cancellation = result.cancellation.value()
    assert_equal(cancellation.thread_id, "thread_cancel")
    assert_equal(cancellation.node, "Slow")
    assert_equal(cancellation.reason, CANCEL_REQUESTED)
    assert_strings(cancellation.stopped_at, strings("Slow"))
    assert_strings(result.state.value().steps, strings("prepare"))
    assert_true(p[].saw_cancel())

    var checkpoint = saved(store, "thread_cancel")
    assert_equal(len(checkpoint.levels), 1)
    ref level = checkpoint.levels[0]
    assert_equal(level.status, STATUS_CANCELLED)
    assert_equal(level.schema_version, "1.2.0")
    assert_equal(level.suspended_node.or_else("<none>"), "Slow")
    assert_equal(level.next_node.or_else("<none>"), "Slow")
    var frozen = parse_json(level.frozen_state)
    var steps = frozen.get(frozen.root, "steps")
    assert_equal(frozen.len(steps), 1)
    assert_equal(frozen.string(frozen.item(steps, 0)), "prepare")
    ref metadata = level.metadata.value()
    assert_equal(len(metadata), 1)
    assert_equal(metadata["cancel_reason"], "requested")
    assert_false(level.resumed_at)


def test_a_run_started_already_cancelled_runs_nothing() raises:
    var start = doc()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()

    var result = (
        around_hang()
        .compile()
        .run_with("t", start^, store, already_cancelled())
    )

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Prepare")
    assert_equal(len(result.state.value().steps), 0)
    assert_equal(p[].prepares.load(), 0)
    var level = saved(store, "t").levels[0].copy()
    assert_equal(level.status, STATUS_CANCELLED)
    assert_equal(level.next_node.or_else("<none>"), "Prepare")


def cancel_then_pass(d: Doc) -> Bool:
    """An edge condition that cancels the run, as Rust's test does: it runs once the node before
    it has committed, so the cancellation lands between nodes."""
    probe(d.probe)[].run_token.cancel()
    return True


def test_cancelling_between_nodes_stops_before_the_next_one_with_the_committed_state() raises:
    var start = doc()
    var options = options_of(start)
    var graph = StateGraph[Doc]()
    graph.add_node("Prepare", prepare)
    graph.add_node("Finish", finish)
    graph.add_conditional_edge("Prepare", "Finish", cancel_then_pass)
    var store = InMemoryCheckpointStore()

    var result = graph.compile().run_with("t", start^, store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Finish")
    assert_strings(result.state.value().steps, strings("prepare"))


def test_the_deadline_ends_the_run_as_cancelled_with_reason_deadline() raises:
    var start = doc()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()
    var options = RunOptions().with_deadline(now_milliseconds() + 150)

    var result = around_hang().compile().run_with("t", start^, store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Slow")
    assert_equal(result.cancellation.value().reason, CANCEL_DEADLINE)
    var level = saved(store, "t").levels[0].copy()
    assert_equal(level.metadata.value()["cancel_reason"], "deadline")
    assert_true(p[].saw_cancel())


def test_a_deadline_already_passed_runs_nothing() raises:
    var store = InMemoryCheckpointStore()
    var options = RunOptions().with_deadline(now_milliseconds() - 1000)

    var result = around_hang().compile().run_with("t", doc(), store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Prepare")
    assert_equal(result.cancellation.value().reason, CANCEL_DEADLINE)


def test_a_cancelled_token_makes_the_reason_requested_even_past_the_deadline() raises:
    var store = InMemoryCheckpointStore()
    var options = already_cancelled().with_deadline(now_milliseconds() - 1000)

    var result = around_hang().compile().run_with("t", doc(), store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().reason, CANCEL_REQUESTED)
    var level = saved(store, "t").levels[0].copy()
    assert_equal(level.metadata.value()["cancel_reason"], "requested")


def test_a_node_that_can_t_see_its_token_is_abandoned_not_waited_for() raises:
    var start = cancelling()
    var p = probe(start.probe)
    var options = options_of(start)
    var graph = StateGraph[Doc]()
    graph.add_node("Slow", block)
    var store = InMemoryCheckpointStore()

    var result = around(graph^).compile().run_with("t", start^, store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Slow")
    # The run is over while the handler is still blocked.
    assert_equal(p[].finished.load(), 0)
    _ = p[].gate.fetch_add(1)


def test_cancellation_is_not_a_failure_nothing_is_retried_and_no_fallback_runs() raises:
    var start = cancelling()
    var p = probe(start.probe)
    var options = options_of(start)
    var graph = StateGraph[Doc]()
    graph.add_fallible_node("Slow", hang_fallible)
    graph.add_node("Fallback", fallback_node)
    graph.set_recovery_policy(
        "Slow", RecoveryPolicy.retry(3).with_fallback("Fallback")
    )
    var store = InMemoryCheckpointStore()

    var result = around(graph^).compile().run_with("t", start^, store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Slow")
    assert_equal(p[].calls.load(), 1)
    for step in result.state.value().steps:
        assert_true(step != "fallback")


def fail_then_cancel(var d: Doc, ctx: NodeContext) raises NodeError -> Doc:
    """Cancels the run as it fails transiently, so the cancellation lands during the backoff.
    """
    var p = probe(d.probe)
    _ = p[].calls.fetch_add(1)
    p[].attempts.append(ctx.attempt())
    if p[].released.load() != 0:
        d.steps.append("slow")
        return d^
    p[].run_token.cancel()
    raise NodeError.transient("busy")


def test_a_cancellation_during_a_backoff_ends_the_wait_and_a_resume_starts_at_attempt_one() raises:
    var start = doc()
    var p = probe(start.probe)
    var options = options_of(start)
    var graph = StateGraph[Doc]()
    graph.add_fallible_node("Slow", fail_then_cancel)
    graph.set_recovery_policy(
        "Slow",
        RecoveryPolicy.retry(1).with_backoff(3000, 3000, BackoffJitter.none()),
    )
    var compiled = around(graph^).compile()
    var store = InMemoryCheckpointStore()

    var started = now_milliseconds()
    var result = compiled.run_with("t", start^, store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Slow")
    assert_true(now_milliseconds() - started < 2000, "the backoff ran out")
    # No retry started: one given up on would still have run by now.
    sleep(0.05)
    assert_equal(p[].calls.load(), 1)

    _ = p[].released.fetch_add(1)
    var resumed = completed(
        compiled.resume("t", HumanSignal.approve("x"), store)
    )
    assert_strings(resumed.steps, strings("prepare", "slow", "finish"))
    assert_equal(len(p[].attempts), 2)
    assert_equal(p[].attempts[1], 1)


# Timeouts.


def test_a_timeout_is_a_transient_failure_that_is_retried() raises:
    var start = doc()
    var p = probe(start.probe)
    var graph = StateGraph[Doc]()
    graph.add_fallible_node("Slow", hang_first)
    graph.set_timeout("Slow", 100)
    graph.set_recovery_policy("Slow", RecoveryPolicy.retry(1))
    var store = InMemoryCheckpointStore()

    var result = completed(around(graph^).compile().run("t", start^, store))

    assert_strings(result.steps, strings("prepare", "slow", "finish"))
    assert_equal(p[].calls.load(), 2)
    assert_true(p[].saw_cancel())


def test_an_exhausted_timeout_fails_even_a_plain_node_with_a_failed_checkpoint() raises:
    var store = InMemoryCheckpointStore()
    var graph = around_hang()
    graph.set_timeout("Slow", 50)

    var result = graph.compile().run("t", doc(), store)

    assert_true(result.is_failed())
    ref error = result.error.value()
    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Slow")
    assert_equal(error.attempts, 1)
    assert_equal(error.message, "node 'Slow' timed out after 50 ms")
    var level = saved(store, "t").levels[0].copy()
    assert_equal(level.status, STATUS_FAILED)
    assert_equal(level.schema_version, "1.0.0")
    assert_equal(level.metadata.value()["error_kind"], "transient")
    assert_equal(
        level.metadata.value()["error"], "node 'Slow' timed out after 50 ms"
    )


def test_a_timeout_routes_to_the_fallback_with_the_pre_failure_state() raises:
    var graph = StateGraph[Doc]()
    graph.add_fallible_node("Slow", hang_fallible)
    graph.add_node("Fallback", fallback_node)
    graph.set_timeout("Slow", 50)
    graph.set_recovery_policy(
        "Slow", RecoveryPolicy().with_fallback("Fallback")
    )
    var store = InMemoryCheckpointStore()

    var result = completed(around(graph^).compile().run("t", doc(), store))

    assert_strings(result.steps, strings("prepare", "fallback"))


def fallback_reads_failure(var d: Doc, ctx: NodeContext) -> Doc:
    var failure = ctx.last_failure().value().copy()
    d.steps.append("fallback")
    d.steps.append("timed out" if failure.timed_out else "failed")
    return d^


def test_a_fallback_is_told_the_node_timed_out() raises:
    var graph = StateGraph[Doc]()
    graph.add_fallible_node("Slow", hang_fallible)
    graph.add_node("Fallback", fallback_reads_failure)
    graph.set_timeout("Slow", 50)
    graph.set_recovery_policy(
        "Slow", RecoveryPolicy().with_fallback("Fallback")
    )
    var store = InMemoryCheckpointStore()

    var result = completed(around(graph^).compile().run("t", doc(), store))

    assert_strings(result.steps, strings("prepare", "fallback", "timed out"))


def test_a_timeout_abandons_a_node_that_can_t_see_its_token() raises:
    var start = doc()
    var p = probe(start.probe)
    var graph = StateGraph[Doc]()
    graph.add_node("Slow", block)
    graph.set_timeout("Slow", 50)
    var store = InMemoryCheckpointStore()

    var result = around(graph^).compile().run("t", start^, store)

    assert_true(result.is_failed())
    assert_equal(
        result.error.value().message, "node 'Slow' timed out after 50 ms"
    )
    assert_equal(p[].finished.load(), 0)
    _ = p[].gate.fetch_add(1)


def test_a_run_with_no_thread_honours_a_timeout() raises:
    var graph = around_hang()
    graph.set_timeout("Slow", 50)

    var result = graph.compile().run(doc())

    assert_true(result.is_failed())
    assert_equal(result.error.value().kind, NODE_FAILED)
    assert_equal(
        result.error.value().message, "node 'Slow' timed out after 50 ms"
    )


def test_a_node_that_finishes_in_time_is_untouched_by_its_timeout() raises:
    var start = doc()
    _ = probe(start.probe)[].released.fetch_add(1)
    var graph = around_hang()
    graph.set_timeout("Slow", 5000)
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", start^, store))

    assert_strings(result.steps, strings("prepare", "slow", "finish"))


def test_a_timeout_must_be_positive_and_name_a_node() raises:
    var zero = StateGraph[Doc]()
    zero.add_node("A", finish)
    zero.set_timeout("A", 0)
    assert_equal(
        compile_error(zero), "timeout for 'A' must be greater than zero"
    )

    var negative = StateGraph[Doc]()
    negative.add_node("A", finish)
    negative.set_timeout("A", -5)
    assert_equal(
        compile_error(negative), "timeout for 'A' must be greater than zero"
    )

    var missing = StateGraph[Doc]()
    missing.add_node("A", finish)
    missing.set_timeout("Missing", 1000)
    assert_equal(
        compile_error(missing),
        "timeout set for 'Missing', which does not exist",
    )


def test_timeouts_are_checked_in_node_order_then_strays_in_byte_order() raises:
    var graph = StateGraph[Doc]()
    graph.add_node("B", finish)
    graph.add_node("A", finish)
    graph.add_edge("B", "A")
    graph.set_timeout("Zed", 1000)
    graph.set_timeout("Missing", 1000)
    graph.set_timeout("A", 0)
    graph.set_timeout("B", 0)
    assert_equal(
        compile_error(graph), "timeout for 'B' must be greater than zero"
    )
    graph.set_timeout("B", 10)
    assert_equal(
        compile_error(graph), "timeout for 'A' must be greater than zero"
    )
    graph.set_timeout("A", 10)
    assert_equal(
        compile_error(graph), "timeout set for 'Missing', which does not exist"
    )


def test_a_timeout_is_checked_after_the_recovery_policies() raises:
    var graph = StateGraph[Doc]()
    graph.add_node("A", finish)
    graph.set_timeout("A", 0)
    graph.set_recovery_policy("A", RecoveryPolicy.retry(1))
    assert_equal(
        compile_error(graph),
        "recovery policy set for 'A', which is not a fallible node",
    )


def test_adding_a_node_again_keeps_its_timeout() raises:
    var graph = StateGraph[Doc]()
    graph.add_node("Slow", finish)
    graph.set_timeout("Slow", 50)
    graph.add_node("Slow", hang)
    var store = InMemoryCheckpointStore()

    var result = around(graph^).compile().run("t", doc(), store)

    assert_true(result.is_failed())
    assert_equal(
        result.error.value().message, "node 'Slow' timed out after 50 ms"
    )


# Groups.


def test_cancelling_a_group_cancels_it_at_the_group_s_node() raises:
    var start = cancelling()
    var p = probe(start.probe)
    var options = options_of(start)
    var branches = (
        ParallelBranches[Doc]().branch("Acme", block).branch("Globex", block)
    )
    var graph = StateGraph[Doc]()
    graph.add_parallel_group("Slow", branches^, keep_entry)
    var store = InMemoryCheckpointStore()

    var result = around(graph^).compile().run_with("t", start^, store, options)

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Slow")
    assert_strings(result.state.value().steps, strings("prepare"))
    _ = p[].gate.fetch_add(1)


def test_a_timeout_on_a_group_covers_the_whole_group() raises:
    var start = doc()
    var p = probe(start.probe)
    var branches = (
        ParallelBranches[Doc]().branch("Acme", block).branch("Quick", quick)
    )
    var graph = StateGraph[Doc]()
    graph.add_parallel_group("Slow", branches^, keep_entry)
    graph.set_timeout("Slow", 50)
    var store = InMemoryCheckpointStore()

    var result = around(graph^).compile().run("t", start^, store)

    assert_true(result.is_failed())
    assert_equal(
        result.error.value().message, "node 'Slow' timed out after 50 ms"
    )
    _ = p[].gate.fetch_add(1)


# Resuming.


def test_a_cancelled_thread_resumes_once_at_the_node_it_stopped() raises:
    var start = cancelling()
    var p = probe(start.probe)
    var options = options_of(start)
    var graph = around_hang().compile()
    var store = InMemoryCheckpointStore()

    assert_cancelled(graph.run_with("t", start^, store, options))

    _ = p[].released.fetch_add(1)
    var resumed = completed(
        graph.resume(
            "t", HumanSignal.approve("x").with_override("note", "fixed"), store
        )
    )
    assert_strings(resumed.steps, strings("prepare", "slow", "finish"))
    assert_equal(resumed.note, "fixed")
    assert_equal(p[].prepares.load(), 1)

    var again = graph.resume("t", HumanSignal.approve("x"), store)
    assert_true(again.is_failed())
    assert_equal(again.error.value().kind, EXECUTION_ABORTED)
    assert_equal(
        again.error.value().message,
        "checkpoint for thread 't' was already resumed",
    )


def test_a_resume_started_cancelled_is_stamped_then_cancelled_where_it_would_go_on() raises:
    var graph = StateGraph[Doc]()
    graph.add_node("Prepare", prepare)
    graph.add_node("Finish", finish)
    graph.add_edge("Prepare", "Finish")
    graph.add_interrupt_boundary("Prepare")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    assert_true(compiled.run("t", doc(), store).is_interrupted())

    var result = compiled.resume_with(
        "t", HumanSignal.approve("ann"), store, already_cancelled()
    )

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Finish")
    # The log: the interrupted checkpoint, its stamp, then the cancelled one.
    var log = store.log("t")
    assert_equal(len(log), 3)
    assert_equal(log[1].levels[0].status, "interrupted")
    assert_true(Bool(log[1].levels[0].resumed_at))
    ref level = log[2].levels[0]
    assert_equal(level.status, STATUS_CANCELLED)
    assert_equal(level.next_node.or_else("<none>"), "Finish")
    # The resume answered the boundary, so its cancelled checkpoint carries the decision, and is
    # versioned for it.
    assert_equal(level.decision.value().reviewer, "ann")
    assert_equal(level.schema_version, "1.3.0")


def test_a_stopped_run_is_cancelled_before_the_hop_limit_is_looked_at() raises:
    var graph = StateGraph[Doc]()
    graph.add_node("Prepare", prepare)
    graph.add_node("Finish", finish)
    graph.add_edge("Prepare", "Finish")
    graph.add_interrupt_boundary("Prepare")
    var compiled = graph.compile_with(CompileOptions().with_max_node_hops(1))
    var store = InMemoryCheckpointStore()
    assert_true(compiled.run("t", doc(), store).is_interrupted())

    # One hop made, at the limit: the resume would trip the breaker at `Finish`, but it is
    # cancelled first, as in Rust.
    var result = compiled.resume_with(
        "t", HumanSignal.approve("x"), store, already_cancelled()
    )

    assert_cancelled(result)
    assert_equal(result.cancellation.value().node, "Finish")
    var level = saved(store, "t").levels[0].copy()
    assert_equal(level.status, STATUS_CANCELLED)
    assert_equal(level.metadata.value()[HOPS_KEY], "1")


# What a cancelled checkpoint carries.


def test_a_cancelled_checkpoint_carries_the_run_metadata_beside_the_reason() raises:
    var options = already_cancelled().with_metadata("tenant", "acme")
    var store = InMemoryCheckpointStore()

    _ = around_hang().compile().run_with("t", doc(), store, options)

    var metadata = saved(store, "t").levels[0].metadata.value().copy()
    assert_equal(len(metadata), 2)
    assert_equal(metadata["tenant"], "acme")
    assert_equal(metadata["cancel_reason"], "requested")


def test_a_cancelled_checkpoint_records_the_hops_made_before_its_node() raises:
    var start = cancelling()
    var options = options_of(start)
    var store = InMemoryCheckpointStore()

    _ = (
        around_hang()
        .compile_with(CompileOptions().with_max_node_hops(10))
        .run_with("t", start^, store, options)
    )

    var level = saved(store, "t").levels[0].copy()
    assert_equal(level.metadata.value()[HOPS_KEY], "1")
    assert_equal(level.metadata.value()["cancel_reason"], "requested")


def test_a_cancelled_checkpoint_of_a_graph_with_an_identity_carries_it() raises:
    var store = InMemoryCheckpointStore()

    _ = (
        around_hang()
        .compile_with(
            CompileOptions().with_graph_id("pay").with_graph_version("2")
        )
        .run_with("t", doc(), store, already_cancelled())
    )

    var level = saved(store, "t").levels[0].copy()
    assert_equal(level.status, STATUS_CANCELLED)
    assert_equal(level.schema_version, "1.6.0")
    assert_equal(level.graph.value().id, "pay")


# The shared fixture.


@fieldwise_init
struct Payment(Copyable, Defaultable):
    var prepared: Bool
    var charged: Bool
    var notes: List[String]

    def __init__(out self):
        self = Self(False, False, List[String]())


def prepare_payment(var p: Payment) -> Payment:
    p.prepared = True
    p.notes.append("prepared")
    return p^


def charge_hangs(var p: Payment, ctx: NodeContext) -> Payment:
    """Waits until its token is cancelled, or `PATIENCE_MS` passes."""
    var token = ctx.cancellation()
    var waited = 0
    while not token.is_cancelled() and waited < PATIENCE_MS:
        sleep(0.001)
        waited += 1
    return p^


def charge_works(var p: Payment, ctx: NodeContext) -> Payment:
    p.charged = True
    p.notes.append("charged")
    return p^


def payment_graph(works: Bool) -> StateGraph[Payment]:
    """`Prepare` -> `Charge`: what `cancelled.json` records, cancelled at `Charge`.
    """
    var graph = StateGraph[Payment]()
    graph.add_node("Prepare", prepare_payment)
    if works:
        graph.add_node("Charge", charge_works)
    else:
        graph.add_node("Charge", charge_hangs)
    graph.add_edge("Prepare", "Charge")
    return graph^


def test_cancelling_produces_a_checkpoint_matching_the_shared_fixture() raises:
    var token = CancellationToken()
    var store = InMemoryCheckpointStore()
    cancel_later(token, 100)

    var result = (
        payment_graph(False)
        .compile()
        .run_with(
            "thread_cancelled_demo",
            Payment(),
            store,
            RunOptions().with_cancellation(token),
        )
    )

    assert_true(result.is_cancelled())
    var fixture_doc = read_json_file(
        "schema/fixtures/checkpoint-lifecycle/cancelled.json"
    )
    var fixture = checkpoint_from_json(fixture_doc, fixture_doc.root)
    ref expected = fixture.levels[0]
    var persisted = saved(store, "thread_cancelled_demo")
    assert_equal(len(persisted.levels), 1)
    ref level = persisted.levels[0]
    assert_equal(level.schema_version, expected.schema_version)
    assert_equal(level.thread_id, expected.thread_id)
    assert_equal(level.status, expected.status)
    assert_equal(
        level.suspended_node.or_else("<none>"), expected.suspended_node.value()
    )
    assert_equal(level.next_node.or_else("<none>"), expected.next_node.value())
    var saved = parse_json(level.frozen_state)
    var wanted = parse_json(expected.frozen_state)
    assert_true(json_equal(saved, saved.root, wanted, wanted.root))
    ref metadata = level.metadata.value()
    ref wanted_metadata = expected.metadata.value()
    assert_equal(len(metadata), len(wanted_metadata))
    for entry in wanted_metadata.items():
        assert_equal(metadata[entry.key], entry.value)
    assert_false(level.resumed_at)
    assert_false(level.decision)
    assert_false(level.wait)
    assert_false(level.graph)


def test_resuming_the_shared_fixture_re_enters_the_node_that_was_stopped() raises:
    var fixture_doc = read_json_file(
        "schema/fixtures/checkpoint-lifecycle/cancelled.json"
    )
    var store = InMemoryCheckpointStore()
    store.save(checkpoint_from_json(fixture_doc, fixture_doc.root))

    var result = (
        payment_graph(True)
        .compile()
        .resume("thread_cancelled_demo", HumanSignal.approve("x"), store)
    )

    assert_true(result.is_completed())
    ref state = result.state.value()
    # `Prepare` did not run again: its note is the fixture's.
    assert_true(state.prepared and state.charged)
    assert_strings(state.notes, strings("prepared", "charged"))


# A handler's own token.


def cancel_own(var d: Doc, ctx: NodeContext) -> Doc:
    ctx.cancellation().cancel()
    d.steps.append("asked")
    return d^


def after_own(var d: Doc, ctx: NodeContext) -> Doc:
    if ctx.cancellation().is_cancelled():
        d.steps.append("after saw a cancelled token")
    else:
        d.steps.append("after")
    return d^


def own_token_graph() -> StateGraph[Doc]:
    var graph = StateGraph[Doc]()
    graph.add_node("Ask", cancel_own)
    graph.add_node("After", after_own)
    graph.add_edge("Ask", "After")
    return graph^


def test_a_handler_s_token_is_its_own_and_cancelling_it_does_not_cancel_the_run() raises:
    var store = InMemoryCheckpointStore()
    var plain = completed(own_token_graph().compile().run("t", doc(), store))
    assert_strings(plain.steps, strings("asked", "after"))

    # With a run token, each attempt has a token of its own, which the engine watches no more
    # than it watches a handler.
    var start = doc()
    var options = options_of(start)
    var watched = completed(
        own_token_graph().compile().run_with("u", start^, store, options)
    )
    assert_strings(watched.steps, strings("asked", "after"))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
