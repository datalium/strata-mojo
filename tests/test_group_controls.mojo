"""A parallel group's controls (`design/26-Parallel-Group-Controls-And-Joins.md`, SG-07), as Rust's:
the concurrency limit, per-branch timeouts, partial results and sibling cancellation.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/group_controls.rs`, and
the option checks in `StateGraph::compile_with` (`src/graph.rs`). Rust's tests run on tokio's
paused clock and keep what they see in captured variables; a Mojo handler captures nothing and
this engine's clock is the wall clock, so these keep a `Probe` of atomic counters on the heap,
carry its address in the state, and scale Rust's seconds down to milliseconds. An outcomes
reducer writes what it was handed into the state's `notes`.

Rust's tests also read the run's events (a `BranchCompleted`'s reason) and each branch's token;
this engine has no run events yet, and a group's branches get no context, so those checks become
what can be seen here: what the reducer got, and whether the group waited for a branch. Its test
of a branch that ignores its token being given up on when a sibling fails is
`test_parallel.mojo`'s `test_a_failing_branch_fails_the_group_at_once`, and its test of a run
cancelled while a branch ignores its token is `test_cancellation.mojo`'s
`test_cancelling_a_group_cancels_it_at_the_group_s_node`.
"""

from std.atomic import Atomic
from std.ffi import external_call
from std.memory import Pointer
from std.sys import size_of
from std.testing import TestSuite, assert_equal, assert_false, assert_true
from std.time import sleep

from strata import (
    BranchOutcomes,
    BranchStatus,
    CompiledGraph,
    GraphExecutionResult,
    InMemoryCheckpointStore,
    NodeError,
    ParallelBranches,
    ParallelGroupOptions,
    StateGraph,
)


struct Probe(Movable):
    """What the branches of one test share. Never freed: a branch a group gave up on may still be
    running when its test returns."""

    var in_flight: Atomic[Int]
    var peak: Atomic[Int]
    var starts: Atomic[Int]
    """Tickets handed out as branches start, from 1."""
    var a_start: Atomic[Int]
    var b_start: Atomic[Int]
    var c_start: Atomic[Int]
    var d_start: Atomic[Int]
    var e_start: Atomic[Int]
    var gate: Atomic[Int]
    """Opened (set to 1) by the test, to let a hanging branch finish."""
    var b_done: Atomic[Int]

    def __init__(out self):
        self.in_flight = Atomic[Int](0)
        self.peak = Atomic[Int](0)
        self.starts = Atomic[Int](0)
        self.a_start = Atomic[Int](0)
        self.b_start = Atomic[Int](0)
        self.c_start = Atomic[Int](0)
        self.d_start = Atomic[Int](0)
        self.e_start = Atomic[Int](0)
        self.gate = Atomic[Int](0)
        self.b_done = Atomic[Int](0)


def new_probe() -> Int:
    var address = external_call["malloc", Int](size_of[Probe]())
    Pointer[Probe, MutAnyOrigin](unsafe_from_address=address).unsafe_write(
        Probe()
    )
    return address


def probe(address: Int) -> Pointer[Probe, MutAnyOrigin]:
    return Pointer[Probe, MutAnyOrigin](unsafe_from_address=address)


@fieldwise_init
struct Job(Copyable, Defaultable):
    var n: Int
    var trail: List[String]
    var notes: List[String]
    """What an outcomes reducer was handed."""
    var probe: Int

    def __init__(out self):
        self = Self(0, List[String](), List[String](), 0)


def job() -> Job:
    return Job(0, List[String](), List[String](), new_probe())


def done(var j: Job, branch: String) -> Job:
    j.trail.append(branch)
    return j^


def hang(j: Job):
    """Waits until the test opens the probe's gate."""
    while probe(j.probe)[].gate.load() == 0:
        sleep(0.002)


def open_gate(j: Job):
    _ = probe(j.probe)[].gate.fetch_add(1)


# The branches, by name.


def telemetry(var j: Job) -> Job:
    return done(j^, "telemetry")


def kubernetes(var j: Job) -> Job:
    """Rust's 3600 s: longer than any timeout here."""
    hang(j)
    return done(j^, "kubernetes")


def database(var j: Job) -> Job:
    """Rust's 10 s, well within the 45 s (here 300 ms) timeout."""
    sleep(0.05)
    return done(j^, "database")


def first(var j: Job) -> Job:
    sleep(0.15)
    return done(j^, "first")


def second(var j: Job) -> Job:
    sleep(0.15)
    return done(j^, "second")


def ok_a(var j: Job) -> Job:
    return done(j^, "a")


def ok_c(var j: Job) -> Job:
    return done(j^, "c")


def ok_d(var j: Job) -> Job:
    return done(j^, "d")


def bad_query(var j: Job) raises NodeError -> Job:
    raise NodeError.fatal("bad query")


def api_down(var j: Job) raises NodeError -> Job:
    raise NodeError.transient("api down")


def fatal_x(var j: Job) raises NodeError -> Job:
    raise NodeError.fatal("x")


def busy_2s(var j: Job) raises NodeError -> Job:
    raise NodeError.transient_after("429", 2000)


def busy_5s(var j: Job) raises NodeError -> Job:
    raise NodeError.transient_after("429", 5000)


def slow_b(var j: Job) -> Job:
    """Takes a while, then says it finished."""
    sleep(0.2)
    _ = probe(j.probe)[].b_done.fetch_add(1)
    return done(j^, "b")


def tracked(var j: Job, name: String, seconds: Float64) -> Job:
    """Records when it started and how many ran beside it, then takes `seconds`.
    """
    var p = probe(j.probe)
    var ticket = p[].starts.fetch_add(1) + 1
    if name == "a":
        p[].a_start.store(ticket)
    elif name == "b":
        p[].b_start.store(ticket)
    elif name == "c":
        p[].c_start.store(ticket)
    elif name == "d":
        p[].d_start.store(ticket)
    else:
        p[].e_start.store(ticket)
    var now = p[].in_flight.fetch_add(1) + 1
    _ = p[].peak.max(now)
    sleep(seconds)
    _ = p[].in_flight.fetch_sub(1)
    return done(j^, name)


# Two at a time: `a` and `b` start at 0 ms, `c` in `a`'s slot at 20, `d` in `c`'s at 40, and `e`
# in `b`'s at 60, so each later start is 20 ms after the one before.


def tracked_a(var j: Job) -> Job:
    return tracked(j^, "a", 0.02)


def tracked_b(var j: Job) -> Job:
    return tracked(j^, "b", 0.06)


def tracked_c(var j: Job) -> Job:
    return tracked(j^, "c", 0.02)


def tracked_d(var j: Job) -> Job:
    return tracked(j^, "d", 0.04)


def tracked_e(var j: Job) -> Job:
    return tracked(j^, "e", 0.02)


# Reducers.


def concat(entry: Job, var results: List[Job]) -> Job:
    """Every result's trail, in the order the reducer is given them."""
    var merged = entry.copy()
    for result in results:
        for step in result.trail:
            merged.trail.append(step)
    return merged^


def each_trail(entry: Job, var results: List[Job]) -> Job:
    """Notes each state it was handed, by its trail."""
    var merged = entry.copy()
    for result in results:
        var trail = String()
        for step in result.trail:
            trail += step
        merged.notes.append(trail)
    return merged^


def keep_entry(entry: Job, var results: List[Job]) -> Job:
    return entry.copy()


def keep_outcomes(entry: Job, var results: BranchOutcomes[Job]) -> Job:
    """The succeeded branches' trails, in declaration order, with what it was handed in `notes`:
    `met` or `unmet`, the deciding branches, then each outcome as `<name> <status>`, its error's
    kind and message after it, and `state <trail>` when it has a state."""
    var merged = entry.copy()
    merged.trail.clear()
    for state in results.succeeded():
        for step in state.trail:
            merged.trail.append(step)
    merged.notes.append("met" if results.join_met else "unmet")
    var deciding = String("deciding:")
    for name in results.deciding:
        deciding += " " + name
    merged.notes.append(deciding)
    for outcome in results.outcomes:
        var line = outcome.name + " " + outcome.status
        if outcome.error:
            ref error = outcome.error.value()
            line += (
                " "
                + ("transient" if error.is_transient() else "fatal")
                + " "
                + error.message()
            )
        if outcome.state:
            line += " state"
            for step in outcome.state.value().trail:
                line += " " + step
        merged.notes.append(line)
    return merged^


# Helpers.


def strings(*items: String) -> List[String]:
    var list = List[String]()
    for item in items:
        list.append(item)
    return list^


def assert_strings(actual: List[String], expected: List[String]) raises:
    var shown = String()
    for item in actual:
        shown += item + " | "
    assert_equal(len(actual), len(expected), shown)
    for index in range(len(expected)):
        assert_equal(actual[index], expected[index], shown)


def completed(var result: GraphExecutionResult[Job]) raises -> Job:
    if not result.is_completed():
        if result.error:
            raise Error(
                "expected Completed, got " + String(result.error.value())
            )
        raise Error("expected Completed")
    return result.state.take()


def failed_message(result: GraphExecutionResult[Job]) raises -> String:
    if not result.error:
        raise Error("expected Failed")
    return result.error.value().message


def error_metadata(
    store: InMemoryCheckpointStore, key: String
) raises -> String:
    var checkpoint = store.load("t")
    return checkpoint.value().levels[0].metadata.value()[key]


def group(
    var branches: ParallelBranches[Job], var options: ParallelGroupOptions[Job]
) raises -> CompiledGraph[Job]:
    """A group named `Investigate` of `branches`, whose reducer is `keep_outcomes`.
    """
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with_outcomes(
        "Investigate", branches^, keep_outcomes, options^
    )
    return graph.compile()


def compile_error(var options: ParallelGroupOptions[Job]) -> String:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "G", ParallelBranches[Job]().branch("a", ok_a), keep_entry, options^
    )
    try:
        _ = graph.compile()
    except e:
        return String(e)
    return "compiled"


# Rust's tests.


def test_the_concurrency_limit_holds_and_branches_start_in_declaration_order() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Investigate",
        ParallelBranches[Job]()
        .branch("a", tracked_a)
        .branch("b", tracked_b)
        .branch("c", tracked_c)
        .branch("d", tracked_d)
        .branch("e", tracked_e),
        concat,
        ParallelGroupOptions[Job]().with_max_concurrency(2),
    )
    var start = job()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", start^, store))

    assert_strings(result.trail, strings("a", "b", "c", "d", "e"))
    assert_equal(p[].peak.load(), 2)
    # `a` and `b` start together, in either order; then the rest, one per slot freed.
    assert_equal(p[].a_start.load() + p[].b_start.load(), 3)
    assert_equal(p[].c_start.load(), 3)
    assert_equal(p[].d_start.load(), 4)
    assert_equal(p[].e_start.load(), 5)


def test_a_branch_timeout_times_out_only_that_branch() raises:
    var graph = group(
        ParallelBranches[Job]()
        .branch("telemetry", telemetry)
        .branch("kubernetes", kubernetes)
        .branch("database", database),
        ParallelGroupOptions[Job]().with_branch_timeout(300).keep_succeeded(),
    )
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", start.copy(), store))
    open_gate(start)

    assert_strings(result.trail, strings("telemetry", "database"))
    assert_strings(
        result.notes,
        strings(
            "unmet",
            "deciding:",
            "telemetry succeeded state telemetry",
            (
                "kubernetes timed_out transient branch 'kubernetes' timed out"
                " after 300 ms"
            ),
            "database succeeded state database",
        ),
    )


def test_a_queued_branch_is_not_charged_for_its_wait() raises:
    # One at a time, 150 ms each, 250 ms each: the second would time out if its clock started
    # with the first's.
    var graph = group(
        ParallelBranches[Job]().branch("first", first).branch("second", second),
        ParallelGroupOptions[Job]()
        .with_branch_timeout(250)
        .with_max_concurrency(1),
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", job(), store))

    assert_strings(result.trail, strings("first", "second"))


def test_keep_succeeded_hands_every_outcome_to_the_reducer_in_declaration_order() raises:
    var graph = group(
        ParallelBranches[Job]()
        .branch("a", ok_a)
        .fallible_branch("b", bad_query)
        .fallible_branch("c", api_down)
        .branch("d", ok_d),
        ParallelGroupOptions[Job]().keep_succeeded(),
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", job(), store))

    assert_strings(result.trail, strings("a", "d"))
    # No branch was cancelled for its siblings' failures.
    assert_strings(
        result.notes,
        strings(
            "unmet",
            "deciding:",
            "a succeeded state a",
            "b failed fatal bad query",
            "c failed transient api down",
            "d succeeded state d",
        ),
    )


def test_the_plain_reducer_gets_the_succeeded_states_under_keep_succeeded() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Investigate",
        ParallelBranches[Job]()
        .branch("a", ok_a)
        .fallible_branch("b", fatal_x)
        .branch("c", ok_c),
        each_trail,
        ParallelGroupOptions[Job]().keep_succeeded(),
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", job(), store))

    assert_strings(result.notes, strings("a", "c"))


def test_when_every_branch_fails_the_group_fails_with_the_longest_hint() raises:
    var graph = group(
        ParallelBranches[Job]()
        .fallible_branch("a", busy_2s)
        .fallible_branch("b", busy_5s),
        ParallelGroupOptions[Job]().keep_succeeded(),
    )
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", job(), store)

    assert_equal(failed_message(result), "branch 'a': 429; branch 'b': 429")
    assert_equal(error_metadata(store, "error_kind"), "transient")
    assert_equal(error_metadata(store, "strata.retry_after_ms"), "5000")


def test_under_all_a_fatal_failure_makes_the_group_fatal() raises:
    var graph = group(
        ParallelBranches[Job]()
        .fallible_branch("a", api_down)
        .fallible_branch("b", bad_query),
        ParallelGroupOptions[Job]().keep_succeeded(),
    )
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", job(), store)

    _ = failed_message(result)
    assert_equal(error_metadata(store, "error_kind"), "fatal")


def fail_fast(cancel_siblings: Bool) raises -> CompiledGraph[Job]:
    """`a` fails at once; `b` takes 200 ms, then says it finished."""
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Investigate",
        ParallelBranches[Job]()
        .fallible_branch("a", bad_query)
        .branch("b", slow_b),
        keep_entry,
        ParallelGroupOptions[Job]().with_cancel_siblings_on_failure(
            cancel_siblings
        ),
    )
    return graph.compile()


def test_by_default_a_failure_cancels_the_siblings() raises:
    var start = job()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()

    var result = fail_fast(True).run("t", start^, store)

    assert_equal(failed_message(result), "branch 'a': bad query")
    # The group didn't wait for `b`.
    assert_equal(p[].b_done.load(), 0)


def test_without_sibling_cancellation_every_branch_finishes_before_the_group_fails() raises:
    var start = job()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()

    var result = fail_fast(False).run("t", start^, store)

    assert_equal(failed_message(result), "branch 'a': bad query")
    assert_equal(p[].b_done.load(), 1)


def test_a_branch_that_ignores_its_token_still_times_out() raises:
    # Every branch here ignores its token (it has none): the group gives up on `kubernetes` by
    # itself, and `telemetry`'s result stands.
    var graph = group(
        ParallelBranches[Job]()
        .branch("telemetry", telemetry)
        .branch("kubernetes", kubernetes),
        ParallelGroupOptions[Job]().with_branch_timeout(100).keep_succeeded(),
    )
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", start.copy(), store))
    open_gate(start)

    assert_strings(result.trail, strings("telemetry"))
    assert_true(
        result.notes[3].startswith("kubernetes timed_out"), result.notes[3]
    )


def test_bad_options_are_refused_at_compile() raises:
    assert_equal(
        compile_error(ParallelGroupOptions[Job]().with_max_concurrency(0)),
        "parallel group 'G' has a max_concurrency of 0; it must be at least 1",
    )
    assert_equal(
        compile_error(ParallelGroupOptions[Job]().with_branch_timeout(0)),
        (
            "parallel group 'G' has a branch timeout of zero; it must be"
            " greater than zero"
        ),
    )


# This engine's own.


def test_a_limit_or_timeout_below_zero_is_refused_too() raises:
    # Rust's are unsigned; a Mojo `Int` isn't.
    assert_equal(
        compile_error(ParallelGroupOptions[Job]().with_max_concurrency(-1)),
        "parallel group 'G' has a max_concurrency of -1; it must be at least 1",
    )
    assert_equal(
        compile_error(ParallelGroupOptions[Job]().with_branch_timeout(-5)),
        (
            "parallel group 'G' has a branch timeout of -5 ms; it must be"
            " greater than zero"
        ),
    )


def test_the_options_are_checked_after_the_branches() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "G",
        ParallelBranches[Job]().branch("a", ok_a).branch("a", ok_a),
        keep_entry,
        ParallelGroupOptions[Job]().with_max_concurrency(0),
    )

    try:
        _ = graph.compile()
        raise Error("compiled")
    except e:
        assert_equal(
            String(e), "parallel group 'G' has more than one branch named 'a'"
        )


def test_a_timed_out_branch_fails_an_all_group_transiently() raises:
    var graph = group(
        ParallelBranches[Job]()
        .branch("telemetry", telemetry)
        .branch("kubernetes", kubernetes),
        ParallelGroupOptions[Job]().with_branch_timeout(100),
    )
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", start.copy(), store)
    open_gate(start)

    assert_equal(
        failed_message(result),
        "branch 'kubernetes': branch 'kubernetes' timed out after 100 ms",
    )
    assert_equal(error_metadata(store, "error_kind"), "transient")


def test_a_limit_above_the_branch_count_runs_every_branch_at_once() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Investigate",
        ParallelBranches[Job]().branch("a", tracked_a).branch("b", tracked_b),
        concat,
        ParallelGroupOptions[Job]().with_max_concurrency(10),
    )
    var start = job()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", start^, store))

    assert_strings(result.trail, strings("a", "b"))
    assert_equal(p[].peak.load(), 2)


def test_without_options_the_plain_reducer_gets_every_state_in_declaration_order() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group(
        "Investigate",
        ParallelBranches[Job]().branch("b", slow_b).branch("a", ok_a),
        concat,
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", job(), store))

    assert_strings(result.trail, strings("b", "a"))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
