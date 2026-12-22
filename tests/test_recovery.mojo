"""Retries, backoff and fallbacks, as Rust's: a fallible node's `RecoveryPolicy` decides what its
failure leads to.

The expected results are Rust's own, from strata-core and strata-memory at v1.0.0: the recovery
tests of `strata-memory/src/checkpoint.rs` (its Prepare -> Charge payment graph, and the shared
`checkpoint-lifecycle/failed.json` fixture its failed checkpoint is), `tests/retry_backoff.rs`,
`retries_are_not_hops` and `a_fallback_node_is_a_hop` in `tests/hop_limit.rs`,
`the_attempt_counts_retries_from_one` in `tests/node_context.rs`, the fallback tests of
`tests/graph_export.rs` (and the shared `graph-export/fallback-pipeline.json` fixture), the group
recovery tests of `tests/parallel_groups.rs`, and the policy checks in `StateGraph::compile_with`
(`src/graph.rs`).

Rust's handlers count their calls through captured counters, and its backoff tests read the delays
from run events on a paused clock. A Mojo 1.2 handler can't capture, and a Mojo run has no events
and no clock to pause, so these keep a `Probe` on the heap, its address in the state, and check
the delays as `RetryBackoff.delay_before` computes them and as the attempts' start times show
them, in milliseconds. Rust's tests of cancellation, deadlines and timeouts are ported in
`test_cancellation.mojo`; its tests of subgraphs, streaming and branch contexts have no
counterpart here: the Mojo engine has none of those.
"""

from std.atomic import Atomic
from std.ffi import external_call
from std.memory import Pointer
from std.sys import size_of
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)
from std.time import perf_counter_ns, sleep

from strata import (
    FATAL,
    HOP_LIMIT_EXCEEDED,
    NODE_FAILED,
    RETRY_AFTER_KEY,
    STATUS_FAILED,
    TRANSIENT,
    BackoffJitter,
    CompileOptions,
    GraphEdgeDefinition,
    GraphExecutionResult,
    HumanSignal,
    InMemoryCheckpointStore,
    NodeContext,
    NodeError,
    NodeFailure,
    ParallelBranches,
    RecoveryPolicy,
    RetryBackoff,
    StateGraph,
    checkpoint_from_json,
    definition_to_json,
    json_equal,
    parse_json,
    read_json_file,
    validate,
)
from strata.parallel import _group_failure
from strata.recovery import _jitter_sample


struct Probe(Movable):
    """What one test's handlers share. Never freed: a branch a failed group gave up on may still
    be running when its test returns."""

    var calls: Atomic[Int]
    """Calls to `Charge` (or to the flaky branch), from 1."""
    var errors: List[NodeError]
    """What `Charge`'s calls fail with: call n with `errors[n - 1]`, while there is one."""
    var always: Optional[NodeError]
    """What every call fails with after `errors` runs out; None to succeed."""
    var starts: List[Int]
    """When each call to `Charge` started, from `perf_counter_ns`."""
    var attempts: List[Int]
    """`ctx.attempt()` at each call to `Charge`."""
    var charge_saw_failure: Atomic[Int]
    """Calls to `Charge` whose context had a `last_failure`."""
    var fallback_calls: Atomic[Int]
    var fallback_failures: Int
    """How many of `Fallback`'s first calls fail, transiently, with `busy`."""
    var fallback_saw: List[String]
    """What each call to `Fallback` saw in `last_failure`, as `seen` writes it."""
    var steady_calls: Atomic[Int]

    def __init__(out self):
        self.calls = Atomic[Int](0)
        self.errors = List[NodeError]()
        self.always = None
        self.starts = List[Int]()
        self.attempts = List[Int]()
        self.charge_saw_failure = Atomic[Int](0)
        self.fallback_calls = Atomic[Int](0)
        self.fallback_failures = 0
        self.fallback_saw = List[String]()
        self.steady_calls = Atomic[Int](0)


def probe(s: Job) -> Pointer[Probe, MutAnyOrigin]:
    return Pointer[Probe, MutAnyOrigin](unsafe_from_address=s.probe)


@fieldwise_init
struct Job(Copyable, Defaultable):
    var prepared: Bool
    var charged: Bool
    var notes: List[String]
    var trail: List[String]
    var results: List[String]
    var probe: Int
    """The address of the test's `Probe`."""

    def __init__(out self):
        self = Self(
            False, False, List[String](), List[String](), List[String](), 0
        )


def job() -> Job:
    """A fresh job, with a fresh `Probe` whose `Charge` succeeds."""
    var address = external_call["malloc", Int](size_of[Probe]())
    Pointer[Probe, MutAnyOrigin](unsafe_from_address=address).unsafe_write(
        Probe()
    )
    return Job(
        False, False, List[String](), List[String](), List[String](), address
    )


def failing(var errors: List[NodeError]) -> Job:
    """A job whose `Charge` fails with `errors`, one per call, then succeeds."""
    var s = job()
    probe(s)[].errors = errors^
    return s^


def failing_always(error: NodeError) -> Job:
    """A job whose `Charge` fails with `error` on every call."""
    var s = job()
    probe(s)[].always = error.copy()
    return s^


def seen(failure: Optional[NodeFailure]) -> String:
    """A `last_failure` as one line: `none`, or its fields joined with `|`."""
    if not failure:
        return "none"
    ref f = failure.value()
    var hint = String("none")
    if f.error.retry_after_ms():
        hint = String(f.error.retry_after_ms().value())
    return (
        f.node
        + "|"
        + f.node_path
        + "|"
        + f.error.kind()
        + "|"
        + f.error.message()
        + "|"
        + hint
        + "|"
        + String(f.attempts)
        + "|"
        + String(f.timed_out)
    )


def prepare(var s: Job) -> Job:
    s.prepared = True
    return s^


def charge(var s: Job, ctx: NodeContext) raises NodeError -> Job:
    """Records the call, builds a changed state (which a failed call's error throws away), then
    fails as the probe says."""
    ref p = probe(s)[]
    var call = p.calls.fetch_add(1) + 1
    p.starts.append(perf_counter_ns())
    p.attempts.append(ctx.attempt())
    if ctx.last_failure():
        _ = p.charge_saw_failure.fetch_add(1)
    s.charged = True
    s.notes.append("partial work in call " + String(call))
    if call <= len(p.errors):
        raise p.errors[call - 1].copy()
    if p.always:
        raise p.always.value().copy()
    return s^


def fallback(var s: Job, ctx: NodeContext) raises NodeError -> Job:
    ref p = probe(s)[]
    var call = p.fallback_calls.fetch_add(1) + 1
    p.fallback_saw.append(seen(ctx.last_failure()))
    if call <= p.fallback_failures:
        raise NodeError.transient("busy")
    s.notes.append("fell back")
    s.trail.append("Fallback")
    return s^


def after(var s: Job, ctx: NodeContext) -> Job:
    s.trail.append("After:" + seen(ctx.last_failure()))
    return s^


def payment(
    var policy: RecoveryPolicy, with_fallback: Bool = True
) -> StateGraph[Job]:
    """Prepare -> Charge -> After, and, when `with_fallback`, Fallback -> After with nothing
    else leading to Fallback: only `policy`'s fallback route can reach it."""
    var graph = StateGraph[Job]()
    graph.add_node("Prepare", prepare)
    graph.add_fallible_node("Charge", charge)
    graph.add_node("After", after)
    graph.add_edge("Prepare", "Charge")
    graph.add_edge("Charge", "After")
    if with_fallback:
        graph.add_fallible_node("Fallback", fallback)
        graph.add_edge("Fallback", "After")
    graph.set_recovery_policy("Charge", policy^)
    return graph^


def completed(var result: GraphExecutionResult[Job]) raises -> Job:
    if not result.is_completed():
        if result.error:
            raise Error(
                "expected Completed, got " + String(result.error.value())
            )
        raise Error("expected Completed")
    return result.state.take()


def strings(*items: String) -> List[String]:
    var list = List[String]()
    for item in items:
        list.append(item)
    return list^


def assert_strings(actual: List[String], expected: List[String]) raises:
    assert_equal(len(actual), len(expected))
    for index in range(len(expected)):
        assert_equal(actual[index], expected[index])


def compile_error(graph: StateGraph[Job]) -> String:
    try:
        _ = graph.compile()
    except e:
        return String(e)
    return "compiled"


# The executor (Rust's `checkpoint.rs` recovery tests).


def test_a_transient_failure_is_retried_until_it_succeeds() raises:
    var errors = List[NodeError]()
    errors.append(NodeError.transient("gateway timeout"))
    errors.append(NodeError.transient("gateway timeout"))
    var start = failing(errors^)
    var p = probe(start)

    var state = completed(
        payment(RecoveryPolicy.retry(3), with_fallback=False)
        .compile()
        .run(start^)
    )

    assert_true(state.charged)
    # Only the successful third attempt's work was committed.
    assert_strings(state.notes, strings("partial work in call 3"))
    assert_equal(p[].calls.load(), 3)


def test_exhausted_retries_go_on_at_the_fallback_with_the_pre_failure_state() raises:
    var start = failing_always(NodeError.transient("gateway timeout"))
    var p = probe(start)

    var state = completed(
        payment(RecoveryPolicy.retry(2).with_fallback("Fallback"))
        .compile()
        .run(start^)
    )

    # `Prepare` committed, `Charge`'s partial work was rolled back, `Fallback` ran on what was
    # left.
    assert_true(state.prepared)
    assert_false(state.charged)
    assert_strings(state.notes, strings("fell back"))
    assert_strings(state.trail, strings("Fallback", "After:none"))
    # 1 initial attempt + 2 retries.
    assert_equal(p[].calls.load(), 3)


def test_a_fatal_error_skips_retries_and_goes_straight_to_the_fallback() raises:
    var start = failing_always(NodeError.fatal("card declined"))
    var p = probe(start)

    _ = completed(
        payment(RecoveryPolicy.retry(5).with_fallback("Fallback"))
        .compile()
        .run(start^)
    )

    assert_equal(p[].calls.load(), 1)


@fieldwise_init
struct Payment(Copyable, Defaultable):
    """Rust's `PaymentState`, as the shared failed-checkpoint fixture holds it.
    """

    var prepared: Bool
    var charged: Bool
    var notes: List[String]

    def __init__(out self):
        self = Self(False, False, List[String]())


def prepare_payment(var s: Payment) -> Payment:
    s.prepared = True
    return s^


def gateway_timeout(var s: Payment) raises NodeError -> Payment:
    s.charged = True
    s.notes.append("partial work")
    raise NodeError.transient("gateway timeout")


def test_terminal_failure_without_a_fallback_saves_the_shared_failed_checkpoint() raises:
    var graph = StateGraph[Payment]()
    graph.add_node("Prepare", prepare_payment)
    graph.add_fallible_node("Charge", gateway_timeout)
    graph.add_edge("Prepare", "Charge")
    graph.set_recovery_policy("Charge", RecoveryPolicy.retry(1))
    var store = InMemoryCheckpointStore()

    var result = graph.compile().run("thread_recovery_demo", Payment(), store)

    assert_true(result.is_failed())
    ref error = result.error.value()
    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Charge")
    assert_equal(error.attempts, 2)
    assert_equal(error.message, "gateway timeout")

    var fixture_doc = read_json_file(
        "schema/fixtures/checkpoint-lifecycle/failed.json"
    )
    var fixture = checkpoint_from_json(fixture_doc, fixture_doc.root)
    ref expected = fixture.levels[0]
    var persisted = store.load("thread_recovery_demo").value().copy()
    ref level = persisted.levels[0]
    assert_equal(level.schema_version, expected.schema_version)
    assert_equal(level.thread_id, expected.thread_id)
    assert_equal(level.status, STATUS_FAILED)
    assert_equal(level.status, expected.status)
    assert_equal(level.suspended_node.value(), expected.suspended_node.value())
    assert_equal(level.next_node.value(), expected.next_node.value())
    # Rollback: the last committed state (after `Prepare`), not the failed attempts' work.
    var saved = parse_json(level.frozen_state)
    var wanted = parse_json(expected.frozen_state)
    assert_true(json_equal(saved, saved.root, wanted, wanted.root))
    ref metadata = level.metadata.value()
    ref wanted_metadata = expected.metadata.value()
    assert_equal(len(metadata), len(wanted_metadata))
    for entry in wanted_metadata.items():
        assert_equal(metadata[entry.key], entry.value)
    assert_false(level.resumed_at)


def test_a_fallible_node_with_the_default_policy_fails_on_the_first_error() raises:
    var start = failing_always(NodeError.transient("gateway timeout"))
    var p = probe(start)
    var store = InMemoryCheckpointStore()

    var result = (
        payment(RecoveryPolicy(), with_fallback=False)
        .compile()
        .run("t", start^, store)
    )

    assert_true(result.is_failed())
    assert_equal(result.error.value().attempts, 1)
    assert_equal(p[].calls.load(), 1)
    ref level = store.load("t").value().levels[0]
    assert_equal(level.status, STATUS_FAILED)
    assert_equal(level.metadata.value()["attempts"], "1")
    assert_equal(level.metadata.value()["error_kind"], TRANSIENT)


def test_a_fallible_node_with_no_policy_at_all_fails_on_the_first_error() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Prepare", prepare)
    graph.add_fallible_node("Charge", charge)
    graph.add_edge("Prepare", "Charge")
    var start = failing_always(NodeError.fatal("card declined"))
    var p = probe(start)
    var store = InMemoryCheckpointStore()

    var result = graph.compile().run("t", start^, store)

    assert_true(result.is_failed())
    assert_equal(String(result.error.value()), "card declined")
    assert_equal(result.error.value().attempts, 1)
    assert_equal(p[].calls.load(), 1)
    assert_equal(
        store.load("t").value().levels[0].metadata.value()["error_kind"], FATAL
    )


def test_the_attempt_counts_retries_from_one() raises:
    var errors = List[NodeError]()
    errors.append(NodeError.transient("timeout"))
    errors.append(NodeError.transient("timeout"))
    var start = failing(errors^)
    var p = probe(start)

    _ = completed(
        payment(RecoveryPolicy.retry(2), with_fallback=False)
        .compile()
        .run(start^)
    )

    assert_equal(len(p[].attempts), 3)
    for index in range(3):
        assert_equal(p[].attempts[index], index + 1)


def test_a_resume_of_a_failed_fallible_node_gets_its_retries_again() raises:
    var start = failing_always(NodeError.transient("gateway timeout"))
    var p = probe(start)
    var graph = payment(RecoveryPolicy.retry(1), with_fallback=False).compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", start^, store).is_failed())
    assert_equal(p[].calls.load(), 2)

    var resumed = graph.resume("t", HumanSignal(True, "ops"), store)

    # The resume runs the node again under its policy: two more attempts, not one.
    assert_true(resumed.is_failed())
    assert_equal(resumed.error.value().attempts, 2)
    assert_equal(String(resumed.error.value()), "gateway timeout")
    assert_equal(p[].calls.load(), 4)


# The fallback's `last_failure` (Rust's `retry_backoff.rs`).


def test_the_fallback_sees_why_a_transient_failure_ran_out_of_retries() raises:
    var start = failing_always(NodeError.transient_after("rate limited", 20))
    var p = probe(start)

    var state = completed(
        payment(
            RecoveryPolicy.retry(1)
            .with_backoff(10, 50, BackoffJitter.full())
            .with_fallback("Fallback")
        )
        .compile()
        .run(start^)
    )

    assert_strings(state.trail, strings("Fallback", "After:none"))
    assert_strings(
        p[].fallback_saw,
        strings("Charge|Charge|transient|rate limited|20|2|False"),
    )
    # Nobody else sees it: not the failing node, nor the node after the fallback.
    assert_equal(p[].charge_saw_failure.load(), 0)


def test_the_fallback_sees_a_fatal_failure_after_one_attempt() raises:
    var start = failing_always(NodeError.fatal("card declined"))
    var p = probe(start)

    _ = completed(
        payment(RecoveryPolicy.retry(3).with_fallback("Fallback"))
        .compile()
        .run(start^)
    )

    assert_strings(
        p[].fallback_saw,
        strings("Charge|Charge|fatal|card declined|none|1|False"),
    )


def test_every_attempt_of_a_retried_fallback_sees_it() raises:
    var start = failing_always(NodeError.fatal("card declined"))
    var p = probe(start)
    p[].fallback_failures = 1
    var graph = payment(RecoveryPolicy().with_fallback("Fallback"))
    graph.set_recovery_policy("Fallback", RecoveryPolicy.retry(1))

    _ = completed(graph.compile().run(start^))

    assert_equal(len(p[].fallback_saw), 2)
    for saw in p[].fallback_saw:
        assert_true("|card declined|" in saw)


def test_a_fallback_a_resume_starts_at_sees_no_failure() raises:
    var start = failing_always(NodeError.fatal("card declined"))
    var p = probe(start)
    p[].fallback_failures = 1
    var graph = payment(RecoveryPolicy().with_fallback("Fallback")).compile()
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", start^, store)

    # The fallback failed too, with no policy of its own: the run stops there, with the state
    # the fallback started from.
    assert_true(result.is_failed())
    assert_equal(result.error.value().node, "Fallback")
    assert_equal(String(result.error.value()), "busy")
    ref level = store.load("t").value().levels[0]
    assert_equal(level.suspended_node.value(), "Fallback")
    assert_equal(level.metadata.value()["error_kind"], TRANSIENT)
    var frozen = parse_json(level.frozen_state)
    assert_true(frozen.boolean(frozen.get(frozen.root, "prepared")))
    assert_false(frozen.boolean(frozen.get(frozen.root, "charged")))

    var state = completed(graph.resume("t", HumanSignal(True, "ops"), store))

    assert_strings(state.trail, strings("Fallback", "After:none"))
    assert_equal(len(p[].fallback_saw), 2)
    assert_equal(p[].fallback_saw[1], "none")


def test_a_hand_built_context_carries_a_failure_and_an_attempt() raises:
    var context = NodeContext("t", "Fallback")
    assert_false(context.last_failure())
    assert_equal(context.attempt(), 1)

    context = context^.with_attempt(3).with_last_failure(
        NodeFailure("rca", NodeError.transient_after("slow", 1500))
        .with_node_path("investigate/rca")
        .with_attempts(4)
    )

    assert_equal(context.attempt(), 3)
    assert_equal(
        seen(context.last_failure()),
        "rca|investigate/rca|transient|slow|1500|4|False",
    )


# Backoff (Rust's `retry_backoff.rs`).


def test_without_backoff_retries_start_at_once_hint_or_not() raises:
    var errors = List[NodeError]()
    errors.append(NodeError.transient_after("rate limited", 5000))
    errors.append(NodeError.transient("blip"))
    var start = failing(errors^)
    var p = probe(start)
    var began = perf_counter_ns()

    _ = completed(
        payment(RecoveryPolicy.retry(2), with_fallback=False)
        .compile()
        .run(start^)
    )

    assert_equal(p[].calls.load(), 3)
    # Without a backoff the 5 s hint is ignored.
    assert_true(perf_counter_ns() - began < 1_000_000_000)


def test_delays_double_from_initial_and_stop_at_max() raises:
    var backoff = RetryBackoff(1000, 5000, BackoffJitter.none())
    var expected = [1000, 2000, 4000, 5000, 5000]
    for retry in range(1, 6):
        assert_equal(
            backoff.delay_before(retry, None, _jitter_sample()),
            expected[retry - 1],
        )


def test_each_retry_starts_no_sooner_than_its_delay() raises:
    var errors = List[NodeError]()
    for _ in range(5):
        errors.append(NodeError.transient("blip"))
    var start = failing(errors^)
    var p = probe(start)

    _ = completed(
        payment(
            RecoveryPolicy.retry(5).with_backoff(10, 50, BackoffJitter.none()),
            with_fallback=False,
        )
        .compile()
        .run(start^)
    )

    var delays = [10, 20, 40, 50, 50]
    assert_equal(len(p[].starts), 6)
    for index in range(1, 6):
        var gap_ms = Int(p[].starts[index] - p[].starts[index - 1]) // 1_000_000
        assert_true(
            gap_ms >= delays[index - 1],
            "attempt " + String(index + 1) + " started early",
        )


def jitter_stays_within_its_bounds(
    jitter: BackoffJitter, floor: Float64
) raises:
    var ceilings = [1000, 2000, 4000, 8000, 8000]
    var backoff = RetryBackoff(1000, 8000, jitter)
    var below_ceiling = False
    for _ in range(5):
        for retry in range(1, 6):
            var ceiling = ceilings[retry - 1]
            var delay = backoff.delay_before(retry, None, _jitter_sample())
            assert_true(
                Float64(delay) >= Float64(ceiling) * floor and delay <= ceiling,
                String(delay) + " is outside its bounds",
            )
            below_ceiling = (
                below_ceiling or Float64(delay) < Float64(ceiling) * 0.99
            )
    # Jittered: not every delay sits at its ceiling.
    assert_true(below_ceiling)


def test_full_jitter_stays_within_zero_and_the_ceiling() raises:
    jitter_stays_within_its_bounds(BackoffJitter.full(), 0.0)


def test_equal_jitter_stays_within_half_the_ceiling_and_the_ceiling() raises:
    jitter_stays_within_its_bounds(BackoffJitter.equal(), 0.5)


def test_the_hint_replaces_the_delay_up_to_max_unjittered() raises:
    var backoff = RetryBackoff(1000, 10000, BackoffJitter.full())
    for sample in [0.0, 0.5, 0.999]:
        assert_equal(backoff.delay_before(1, 3000, sample), 3000)
        assert_equal(backoff.delay_before(2, 60000, sample), 10000)
        # The earlier hints don't carry over: back to full jitter under 4 s.
        assert_true(backoff.delay_before(3, None, sample) <= 4000)


def test_a_run_waits_out_the_hint() raises:
    var errors = List[NodeError]()
    errors.append(NodeError.transient_after("rate limited", 60))
    var start = failing(errors^)
    var p = probe(start)

    _ = completed(
        payment(
            RecoveryPolicy.retry(1).with_backoff(1, 1000, BackoffJitter.full()),
            with_fallback=False,
        )
        .compile()
        .run(start^)
    )

    assert_equal(len(p[].starts), 2)
    assert_true(Int(p[].starts[1] - p[].starts[0]) // 1_000_000 >= 60)


def test_jitter_samples_are_in_zero_to_one_and_vary() raises:
    var first = _jitter_sample()
    var varied = False
    for _ in range(100):
        var sample = _jitter_sample()
        assert_true(sample >= 0.0 and sample < 1.0)
        varied = varied or sample != first
    assert_true(varied)


def test_a_failed_checkpoint_records_the_hint() raises:
    var store = InMemoryCheckpointStore()
    var start = failing_always(NodeError.transient_after("rate limited", 3000))

    var result = (
        payment(RecoveryPolicy(), with_fallback=False)
        .compile()
        .run("t", start^, store)
    )

    assert_true(result.is_failed())
    ref metadata = store.load("t").value().levels[0].metadata.value()
    assert_equal(metadata[RETRY_AFTER_KEY], "3000")
    assert_equal(metadata["error_kind"], TRANSIENT)


def test_a_failed_checkpoint_without_a_hint_has_no_key() raises:
    var store = InMemoryCheckpointStore()
    var start = failing_always(NodeError.transient("blip"))

    var result = (
        payment(RecoveryPolicy(), with_fallback=False)
        .compile()
        .run("t", start^, store)
    )

    assert_true(result.is_failed())
    assert_false(
        RETRY_AFTER_KEY in store.load("t").value().levels[0].metadata.value()
    )


# Hops (Rust's `hop_limit.rs`).


def flaky_then_end() -> StateGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Charge", charge)
    graph.add_node("After", after)
    graph.add_edge("Charge", "After")
    graph.set_recovery_policy("Charge", RecoveryPolicy.retry(3))
    return graph^


def two_blips() -> Job:
    var errors = List[NodeError]()
    errors.append(NodeError.transient("blip"))
    errors.append(NodeError.transient("blip"))
    return failing(errors^)


def test_retries_are_not_hops() raises:
    var start = two_blips()
    var p = probe(start)
    _ = completed(
        flaky_then_end()
        .compile_with(CompileOptions().with_max_node_hops(2))
        .run(start^)
    )
    assert_equal(p[].calls.load(), 3)

    var tripped = (
        flaky_then_end()
        .compile_with(CompileOptions().with_max_node_hops(1))
        .run(two_blips())
    )

    assert_true(tripped.is_failed())
    ref error = tripped.error.value()
    assert_equal(error.kind, HOP_LIMIT_EXCEEDED)
    assert_equal(error.node, "After")
    assert_equal(error.hops, 1)


def rescued() -> StateGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Charge", charge)
    graph.add_fallible_node("Fallback", fallback)
    graph.add_node("After", after)
    graph.add_edge("Charge", "After")
    graph.add_edge("Fallback", "After")
    graph.set_recovery_policy(
        "Charge", RecoveryPolicy().with_fallback("Fallback")
    )
    return graph^


def test_a_fallback_node_is_a_hop() raises:
    _ = completed(
        rescued()
        .compile_with(CompileOptions().with_max_node_hops(3))
        .run(failing_always(NodeError.fatal("down")))
    )

    var tripped = (
        rescued()
        .compile_with(CompileOptions().with_max_node_hops(2))
        .run(failing_always(NodeError.fatal("down")))
    )

    assert_true(tripped.is_failed())
    ref error = tripped.error.value()
    assert_equal(error.kind, HOP_LIMIT_EXCEEDED)
    assert_equal(error.node, "After")
    assert_equal(error.hops, 2)


# Parallel groups (Rust's `parallel_groups.rs`).


def merge(base: Job, var outputs: List[Job]) -> Job:
    var merged = base.copy()
    for output in outputs:
        for result in output.results:
            merged.results.append(result)
    return merged^


def group_around(
    var branches: ParallelBranches[Job],
    var policy: RecoveryPolicy,
    with_fallback: Bool = False,
) -> StateGraph[Job]:
    """Prepare -> Gather (the group) -> After, and, when `with_fallback`, Fallback -> After.
    """
    var graph = StateGraph[Job]()
    graph.add_node("Prepare", prepare)
    graph.add_parallel_group("Gather", branches^, merge)
    graph.add_node("After", after)
    graph.add_edge("Prepare", "Gather")
    graph.add_edge("Gather", "After")
    if with_fallback:
        graph.add_fallible_node("Fallback", fallback)
        graph.add_edge("Fallback", "After")
    graph.set_recovery_policy("Gather", policy^)
    return graph^


def slow_timeout(var s: Job) raises NodeError -> Job:
    sleep(0.3)
    raise NodeError.transient("timeout")


def bad_input(var s: Job) raises NodeError -> Job:
    raise NodeError.fatal("bad input")


def fine(var s: Job) -> Job:
    s.results.append("fine")
    return s^


def test_a_fatal_branch_makes_the_group_fatal() raises:
    var branches = (
        ParallelBranches[Job]()
        .fallible_branch("flaky", slow_timeout)
        .fallible_branch("broken", bad_input)
        .branch("fine", fine)
    )
    # Would retry five times, and then fall back, if the group were treated as transient.
    var store = InMemoryCheckpointStore()
    var graph = group_around(branches^, RecoveryPolicy.retry(5))

    var result = graph.compile().run("t", job(), store)

    assert_true(result.is_failed())
    ref error = result.error.value()
    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Gather")
    assert_equal(error.attempts, 1)
    assert_equal(String(error), "branch 'broken': bad input")
    assert_equal(
        store.load("t").value().levels[0].metadata.value()["error_kind"], FATAL
    )


def flaky_twice(var s: Job) raises NodeError -> Job:
    if probe(s)[].calls.fetch_add(1) < 2:
        raise NodeError.transient("timeout")
    s.results.append("flaky")
    return s^


def steady(var s: Job) -> Job:
    _ = probe(s)[].steady_calls.fetch_add(1)
    s.results.append("steady")
    return s^


def test_a_transient_failure_retries_the_whole_group() raises:
    var branches = (
        ParallelBranches[Job]()
        .fallible_branch("flaky", flaky_twice)
        .branch("steady", steady)
    )
    var start = job()
    var p = probe(start)

    var state = completed(
        group_around(branches^, RecoveryPolicy.retry(3)).compile().run(start^)
    )

    assert_strings(state.results, strings("flaky", "steady"))
    assert_equal(p[].calls.load(), 3)
    # Every attempt starts every branch; the last one's `steady` is the one merged.
    var steady_runs = p[].steady_calls.load()
    assert_true(steady_runs >= 1 and steady_runs <= 3)


def outage(var s: Job) raises NodeError -> Job:
    raise NodeError.transient("outage")


def test_an_unrecoverable_group_goes_on_at_the_fallback_on_the_pre_group_state() raises:
    var branches = (
        ParallelBranches[Job]()
        .branch("ok", fine)
        .fallible_branch("down", outage)
    )
    var start = job()
    var p = probe(start)

    var state = completed(
        group_around(
            branches^,
            RecoveryPolicy.retry(1).with_fallback("Fallback"),
            with_fallback=True,
        )
        .compile()
        .run(start^)
    )

    # `ok`'s result was discarded with the failed group; `Fallback` saw `Prepare`'s state.
    assert_equal(len(state.results), 0)
    assert_true(state.prepared)
    assert_strings(state.notes, strings("fell back"))
    assert_strings(
        p[].fallback_saw,
        strings("Gather|Gather|transient|branch 'down': outage|none|2|False"),
    )


def test_a_group_s_failure_is_fatal_if_any_branch_s_is_and_takes_the_longest_hint() raises:
    var names = strings("a", "b", "c")
    var hinted = List[NodeError]()
    hinted.append(NodeError.transient_after("rate limited", 2000))
    hinted.append(NodeError.transient_after("rate limited", 5000))
    hinted.append(NodeError.transient("blip"))

    assert_true(
        _group_failure(names, hinted)
        == NodeError.transient_after(
            (
                "branch 'a': rate limited; branch 'b': rate limited; branch"
                " 'c': blip"
            ),
            5000,
        )
    )

    var with_fatal = hinted.copy()
    with_fatal[2] = NodeError.fatal("bad input")
    var failure = _group_failure(names, with_fatal)
    assert_false(failure.is_transient())
    assert_false(failure.retry_after_ms())

    var plain = List[NodeError]()
    plain.append(NodeError.transient("timeout"))
    assert_true(
        _group_failure(strings("a"), plain)
        == NodeError.transient("branch 'a': timeout")
    )


def rate_limited(var s: Job) raises NodeError -> Job:
    raise NodeError.transient_after("rate limited", 3000)


def test_a_group_s_failed_checkpoint_records_its_hint() raises:
    var branches = ParallelBranches[Job]().fallible_branch("ask", rate_limited)
    var store = InMemoryCheckpointStore()

    var result = (
        group_around(branches^, RecoveryPolicy())
        .compile()
        .run("t", job(), store)
    )

    assert_true(result.is_failed())
    assert_equal(String(result.error.value()), "branch 'ask': rate limited")
    ref metadata = store.load("t").value().levels[0].metadata.value()
    assert_equal(metadata["error_kind"], TRANSIENT)
    assert_equal(metadata[RETRY_AFTER_KEY], "3000")


# Compile checks (Rust's `StateGraph::compile_with` and `checkpoint.rs` tests).


def same(var s: Job) -> Job:
    return s^


def same_fallible(var s: Job) raises NodeError -> Job:
    return s^


def test_compile_rejects_a_recovery_policy_on_a_node_that_is_not_fallible() raises:
    var graph = StateGraph[Job]()
    graph.add_node("A", same)
    graph.set_recovery_policy("A", RecoveryPolicy.retry(1))

    assert_equal(
        compile_error(graph),
        "recovery policy set for 'A', which is not a fallible node",
    )


def test_compile_rejects_a_recovery_policy_on_a_name_that_is_not_a_node() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("A", same_fallible)
    graph.set_recovery_policy("Ghost", RecoveryPolicy.retry(1))

    assert_equal(
        compile_error(graph),
        "recovery policy set for 'Ghost', which is not a fallible node",
    )


def test_compile_rejects_a_fallback_that_names_a_missing_node() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("A", same_fallible)
    graph.set_recovery_policy(
        "A", RecoveryPolicy.retry(1).with_fallback("Nowhere")
    )

    assert_equal(
        compile_error(graph),
        "recovery policy for 'A' falls back to 'Nowhere', which does not exist",
    )


def test_a_backoff_whose_max_is_below_its_initial_delay_is_refused() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Charge", same_fallible)
    graph.set_recovery_policy(
        "Charge",
        RecoveryPolicy.retry(1).with_backoff(2000, 1000, BackoffJitter.none()),
    )

    assert_equal(
        compile_error(graph),
        (
            "recovery policy for 'Charge' has a backoff whose max (1000 ms) is"
            " below its initial delay (2000 ms)"
        ),
    )


def test_policies_are_checked_in_node_order_after_the_groups() raises:
    var graph = StateGraph[Job]()
    graph.add_node("First", same)
    graph.add_node("Second", same)
    graph.add_edge("First", "Second")
    graph.set_recovery_policy("Second", RecoveryPolicy.retry(1))
    graph.set_recovery_policy("Ghost", RecoveryPolicy.retry(1))
    graph.set_recovery_policy("First", RecoveryPolicy.retry(1))
    assert_equal(
        compile_error(graph),
        "recovery policy set for 'First', which is not a fallible node",
    )

    graph.add_parallel_group("Second", ParallelBranches[Job](), merge)
    graph.add_fallible_node("First", same_fallible)
    assert_equal(
        compile_error(graph), "parallel group 'Second' has no branches"
    )


def test_a_policy_is_kept_when_its_node_is_added_again() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Charge", charge)
    graph.set_recovery_policy("Charge", RecoveryPolicy.retry(2))
    graph.add_fallible_node("Charge", charge)
    var start = two_blips()
    var p = probe(start)

    _ = completed(graph.compile().run(start^))

    assert_equal(p[].calls.load(), 3)


def test_a_fallback_only_node_is_reachable_only_through_the_recovery_policy() raises:
    assert_equal(
        compile_error(
            payment(RecoveryPolicy.retry(1).with_fallback("Fallback"))
        ),
        "compiled",
    )

    var message = compile_error(payment(RecoveryPolicy.retry(1)))

    assert_true("[STRATA_ERR_ORPHAN]" in message, message)
    assert_true("'Fallback'" in message, message)


# Export (Rust's `graph_export.rs`).


def noop(var s: Job) -> Job:
    return s^


def ship_again(s: Job) -> Bool:
    return len(s.notes) < 3


def fallback_pipeline() -> StateGraph[Job]:
    """Node `Charge` fails over to `ManualReview`, which no ordinary edge enters.
    """
    var graph = StateGraph[Job]()
    graph.add_node("Intake", noop)
    graph.add_fallible_node("Charge", same_fallible)
    graph.add_node("Ship", noop)
    graph.add_node("ManualReview", noop)
    graph.add_edge("Intake", "Charge")
    graph.add_edge("Charge", "Ship")
    graph.add_conditional_edge("Ship", "Intake", ship_again)
    graph.set_recovery_policy(
        "Charge", RecoveryPolicy.retry(2).with_fallback("ManualReview")
    )
    return graph^


def test_the_export_matches_the_shared_fallback_fixture() raises:
    var fixture = read_json_file(
        "schema/fixtures/graph-export/fallback-pipeline.json"
    )
    var exported = parse_json(
        definition_to_json(fallback_pipeline().to_definition())
    )
    assert_true(json_equal(exported, exported.root, fixture, fixture.root))
    # A compiled graph exports what its builder did.
    var compiled = parse_json(
        definition_to_json(fallback_pipeline().compile().to_definition())
    )
    assert_true(json_equal(compiled, compiled.root, fixture, fixture.root))


def test_a_node_reachable_only_through_a_fallback_is_not_an_orphan_in_the_export() raises:
    var definition = fallback_pipeline().to_definition()
    assert_equal(len(validate(definition)), 0)

    # ...which is what the executor's own edge list, without the fallback edge, would get wrong.
    var routing_only = definition.copy()
    var kept = List[GraphEdgeDefinition]()
    for edge in routing_only.levels[0].edges:
        if edge.condition.or_else(String()) != "on_failure":
            kept.append(edge.copy())
    routing_only.levels[0].edges = kept^
    # Without the fallback, nothing can reach an end either: Ship's only edge loops back.
    var errors = validate(routing_only)
    var found = List[String]()
    for error in errors:
        found.append(error.code + " " + error.node)
    assert_strings(
        found,
        strings(
            "STRATA_ERR_ORPHAN ManualReview",
            "STRATA_ERR_NO_TERMINAL Intake",
            "STRATA_ERR_NO_TERMINAL Charge",
            "STRATA_ERR_NO_TERMINAL Ship",
        ),
    )


def test_fallback_edges_follow_node_declaration_order_and_come_before_reject_routes() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("First", same_fallible)
    graph.add_fallible_node("Second", same_fallible)
    graph.add_fallible_node("Third", same_fallible)
    graph.add_node("Rescue", noop)
    graph.add_node("Abort", noop)
    graph.add_edge("First", "Second")
    graph.add_edge("Second", "Third")
    graph.add_edge("Third", "Rescue")
    graph.add_interrupt_boundary_with_reject("First", "Abort")
    graph.set_recovery_policy("Third", RecoveryPolicy().with_fallback("Rescue"))
    graph.set_recovery_policy("First", RecoveryPolicy().with_fallback("Rescue"))
    graph.set_recovery_policy(
        "Second", RecoveryPolicy().with_fallback("Rescue")
    )

    var described = List[String]()
    for edge in graph.to_definition().levels[0].edges:
        described.append(
            edge.from_ + "->" + edge.to + " " + edge.condition.or_else(String())
        )
        if edge.condition:
            assert_true(edge.guarded)

    assert_strings(
        described,
        strings(
            "First->Second ",
            "Second->Third ",
            "Third->Rescue ",
            "First->Rescue on_failure",
            "Second->Rescue on_failure",
            "Third->Rescue on_failure",
            "First->Abort on_reject",
        ),
    )


def test_a_fallback_to_a_missing_node_is_flagged_by_the_export() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Charge", same_fallible)
    graph.add_node("Ship", noop)
    graph.add_edge("Charge", "Ship")
    graph.set_recovery_policy("Charge", RecoveryPolicy().with_fallback("Nope"))

    # `compile()` refuses the policy before it validates anything...
    assert_equal(
        compile_error(graph),
        (
            "recovery policy for 'Charge' falls back to 'Nope', which does not"
            " exist"
        ),
    )
    # ...and the export, which is what the CLI reads, shows the same fault.
    var errors = validate(graph.to_definition())
    assert_equal(len(errors), 1)
    assert_equal(errors[0].code, "STRATA_ERR_DANGLING_EDGE")
    assert_equal(errors[0].node, "Charge")
    assert_equal(errors[0].related_node.value(), "Nope")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
