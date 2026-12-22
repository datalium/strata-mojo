"""A parallel group's joins (`design/26-Parallel-Group-Controls-And-Joins.md`, SG-08), as Rust's:
`first_success`, `first_matching`, `quorum`, losers given up on, races that go on after a failure
or can't be won, partial results when nothing matched, and the join in the definition.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/group_joins.rs`, with the
shared `graph-export/joins.json` fixture. Each branch here is a model's answer: `n` is its
confidence in percent. As in `test_group_controls.mojo`, a `Probe` on the heap stands in for what
Rust's tests capture, Rust's paused clock becomes short real delays, and an outcomes reducer writes
what it was handed into the state's `notes`. Where Rust reads the run's events (`JoinDecided`, a
loser's `LostRace`) or a branch's token, these read the outcomes instead: this engine has no run
events yet, and a group's branches get no context.

Not ported: a predicate or a branch that fails as a bug (a Mojo predicate can't raise, and a
branch that raises fails as a `NodeError`); the branches that settled as the group gave up, which
Rust's tests set up with gates on tokio's scheduler and real threads can't (the test of the
predicate says what that leaves unchecked); and Rust's
`check_shape` refusals of a misplaced join, which this engine's definition reader doesn't make.
The invalid-quorum fixture is `test_validate.mojo`'s.
"""

from std.atomic import Atomic
from std.ffi import external_call
from std.memory import Pointer
from std.sys import size_of
from std.testing import TestSuite, assert_equal, assert_false, assert_true
from std.time import sleep

from strata import (
    COMPOSITE_GRAPH_SCHEMA_VERSION,
    JOIN_GRAPH_SCHEMA_VERSION,
    BranchOutcomes,
    CompiledGraph,
    GraphExecutionResult,
    InMemoryCheckpointStore,
    JoinPolicy,
    NodeError,
    ParallelBranches,
    ParallelGroupOptions,
    StateGraph,
    definition_to_json,
    json_equal,
    parse_json,
    read_graph_definition,
    read_json_file,
    validate,
)

comptime JOINS_EXPORT = "schema/fixtures/graph-export/joins.json"


struct Probe(Movable):
    """What the branches of one test share. Never freed: a branch a group gave up on may still be
    running when its test returns."""

    var gate: Atomic[Int]
    """Opened (set to 1) by the test, to let a hanging branch finish."""
    var starts: Atomic[Int]
    var asked: Atomic[Int]
    """How often the predicate was asked."""
    var returned: Atomic[Int]
    """How many of `high` and `higher` have returned."""

    def __init__(out self):
        self.gate = Atomic[Int](0)
        self.starts = Atomic[Int](0)
        self.asked = Atomic[Int](0)
        self.returned = Atomic[Int](0)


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
    """A model's confidence, in percent."""
    var trail: List[String]
    var notes: List[String]
    """What a reducer was handed."""
    var probe: Int

    def __init__(out self):
        self = Self(0, List[String](), List[String](), 0)


def job() -> Job:
    return Job(0, List[String](), List[String](), new_probe())


def answer(var j: Job, name: String, confidence: Int, delay: Float64) -> Job:
    """Answers with `confidence` after `delay` seconds."""
    _ = probe(j.probe)[].starts.fetch_add(1)
    if delay > 0:
        sleep(delay)
    j.n = confidence
    j.trail.append(name)
    return j^


def hang(var j: Job, name: String) -> Job:
    """Answers only once the test opens the probe's gate."""
    _ = probe(j.probe)[].starts.fetch_add(1)
    while probe(j.probe)[].gate.load() == 0:
        sleep(0.002)
    j.trail.append(name)
    return j^


def open_gate(j: Job):
    _ = probe(j.probe)[].gate.fetch_add(1)


# The branches, by what they answer and when.


def openai_hangs(var j: Job) -> Job:
    return hang(j^, "openai")


def local_hangs(var j: Job) -> Job:
    return hang(j^, "local")


def openai_50(var j: Job) -> Job:
    return answer(j^, "openai", 50, 0)


def openai_80(var j: Job) -> Job:
    return answer(j^, "openai", 80, 0)


def openai_95(var j: Job) -> Job:
    return answer(j^, "openai", 95, 0)


def openai_70_later(var j: Job) -> Job:
    return answer(j^, "openai", 70, 0.05)


def anthropic_80(var j: Job) -> Job:
    return answer(j^, "anthropic", 80, 0)


def anthropic_90(var j: Job) -> Job:
    return answer(j^, "anthropic", 90, 0)


def anthropic_70(var j: Job) -> Job:
    return answer(j^, "anthropic", 70, 0)


def anthropic_80_later(var j: Job) -> Job:
    return answer(j^, "anthropic", 80, 0.05)


def anthropic_95_later(var j: Job) -> Job:
    return answer(j^, "anthropic", 95, 0.05)


def local_99(var j: Job) -> Job:
    return answer(j^, "local", 99, 0)


def local_60(var j: Job) -> Job:
    return answer(j^, "local", 60, 0)


def http_500(var j: Job) raises NodeError -> Job:
    raise NodeError.transient("500")


def refused(var j: Job) raises NodeError -> Job:
    raise NodeError.fatal("refused")


def refused_later(var j: Job) raises NodeError -> Job:
    sleep(0.05)
    raise NodeError.fatal("refused")


def crashed_later(var j: Job) raises NodeError -> Job:
    sleep(0.05)
    raise NodeError.fatal("crashed")


def low(var j: Job) -> Job:
    return answer(j^, "low", 50, 0)


def after_low_is_asked(var j: Job, name: String, confidence: Int) -> Job:
    """Answers once the predicate has been asked about `low`, so `low` is seen first.
    """
    while probe(j.probe)[].asked.load() == 0:
        sleep(0.002)
    var answered = answer(j^, name, confidence, 0)
    _ = probe(answered.probe)[].returned.fetch_add(1)
    return answered^


def high(var j: Job) -> Job:
    return after_low_is_asked(j^, "high", 95)


def higher(var j: Job) -> Job:
    return after_low_is_asked(j^, "higher", 99)


def slow(var j: Job) -> Job:
    return hang(j^, "slow")


def same(var j: Job) -> Job:
    return j^


# Predicates and reducers.


def confident(j: Job) -> Bool:
    return j.n >= 90


def confident_once_both_answered(j: Job) -> Bool:
    """`confident`, counting each time it is asked. Asked about `low`, it waits until `high` and
    `higher` have both answered, so both have settled before the group looks again.
    """
    var p = probe(j.probe)
    _ = p[].asked.fetch_add(1)
    if j.n < 90:
        while p[].returned.load() < 2:
            sleep(0.002)
    return j.n >= 90


def deciding_outcomes(entry: Job, var results: BranchOutcomes[Job]) -> Job:
    """The deciding branches' trails, in declaration order, with what it was handed in `notes`:
    `met` or `unmet`, the deciding branches in the order they decided, then each branch's
    status."""
    var merged = entry.copy()
    for outcome in results.outcomes:
        var decided = False
        for name in results.deciding:
            decided = decided or name == outcome.name
        if decided:
            for step in outcome.state.value().trail:
                merged.trail.append(step)
    merged.notes.append("met" if results.join_met else "unmet")
    var deciding = String("deciding:")
    for name in results.deciding:
        deciding += " " + name
    merged.notes.append(deciding)
    for outcome in results.outcomes:
        merged.notes.append(outcome.name + " " + outcome.status)
    return merged^


def best(entry: Job, var results: BranchOutcomes[Job]) -> Job:
    """The most confident succeeded answer, with `deciding_outcomes`' notes."""
    var notes = deciding_outcomes(entry, results.copy()).notes.copy()
    var chosen = entry.copy()
    var found = False
    for state in results.succeeded():
        if not found or state.n > chosen.n:
            chosen = state.copy()
            found = True
    chosen.notes = notes^
    return chosen^


def confidences(entry: Job, var results: List[Job]) -> Job:
    """Notes each state's confidence, in the order the reducer is given them."""
    var merged = entry.copy()
    for result in results:
        merged.notes.append(String(result.n))
    return merged^


def first_state(entry: Job, var results: List[Job]) -> Job:
    return entry.copy()


def keep(entry: Job, var results: BranchOutcomes[Job]) -> Job:
    return entry.copy()


def take_child(entry: Job, var done: Job) -> Job:
    return done^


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


def error_kind(store: InMemoryCheckpointStore) raises -> String:
    var checkpoint = store.load("t")
    return checkpoint.value().levels[0].metadata.value()["error_kind"]


def race(
    var branches: ParallelBranches[Job], var options: ParallelGroupOptions[Job]
) raises -> CompiledGraph[Job]:
    """A group named `Race`, whose reducer is `deciding_outcomes`."""
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with_outcomes(
        "Race", branches^, deciding_outcomes, options^
    )
    return graph.compile()


# Rust's tests.


def test_first_success_reduces_as_soon_as_one_branch_succeeds_and_cancels_the_rest() raises:
    var graph = race(
        ParallelBranches[Job]()
        .branch("openai", openai_hangs)
        .branch("anthropic", anthropic_80)
        .branch("local", local_hangs),
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].first_success()),
    )
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", start.copy(), store))
    open_gate(start)

    assert_strings(result.trail, strings("anthropic"))
    assert_strings(
        result.notes,
        strings(
            "met",
            "deciding: anthropic",
            "openai cancelled",
            "anthropic succeeded",
            "local cancelled",
        ),
    )


def test_first_matching_waits_for_a_result_that_passes_the_predicate() raises:
    var graph = race(
        ParallelBranches[Job]()
        .branch("openai", openai_50)
        .branch("anthropic", anthropic_95_later)
        .branch("local", local_hangs),
        ParallelGroupOptions[Job]().with_join(
            JoinPolicy[Job].first_matching(confident)
        ),
    )
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", start.copy(), store))
    open_gate(start)

    assert_strings(result.trail, strings("anthropic"))
    assert_strings(
        result.notes,
        strings(
            "met",
            "deciding: anthropic",
            "openai succeeded",
            "anthropic succeeded",
            "local cancelled",
        ),
    )


def test_a_quorum_is_met_by_the_first_branches_to_succeed() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Race",
        ParallelBranches[Job]()
        .branch("openai", openai_70_later)
        .branch("anthropic", anthropic_80)
        .branch("local", local_hangs),
        confidences,
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].quorum(2)),
    )
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", start.copy(), store))
    open_gate(start)

    # The plain reducer gets the deciding states, in declaration order.
    assert_strings(result.notes, strings("70", "80"))


def test_branches_held_back_by_the_limit_never_start_once_the_race_is_won() raises:
    var graph = race(
        ParallelBranches[Job]()
        .branch("openai", openai_80)
        .branch("anthropic", anthropic_90)
        .branch("local", local_99),
        ParallelGroupOptions[Job]()
        .with_join(JoinPolicy[Job].first_success())
        .with_max_concurrency(1),
    )
    var start = job()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", start^, store))

    assert_strings(result.trail, strings("openai"))
    assert_equal(p[].starts.load(), 1)
    assert_strings(
        result.notes,
        strings(
            "met",
            "deciding: openai",
            "openai succeeded",
            "anthropic cancelled",
            "local cancelled",
        ),
    )


def test_a_race_goes_on_after_a_failure_while_it_can_still_be_won() raises:
    var graph = race(
        ParallelBranches[Job]()
        .fallible_branch("openai", http_500)
        .branch("anthropic", anthropic_80_later),
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].first_success()),
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", job(), store))

    assert_strings(result.trail, strings("anthropic"))
    assert_strings(
        result.notes,
        strings(
            "met", "deciding: anthropic", "openai failed", "anthropic succeeded"
        ),
    )


def test_a_race_that_can_no_longer_be_won_fails_transiently_if_any_failure_was() raises:
    var graph = race(
        ParallelBranches[Job]()
        .fallible_branch("openai", http_500)
        .fallible_branch("anthropic", refused),
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].first_success()),
    )
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", job(), store)

    assert_equal(
        failed_message(result),
        "branch 'openai': 500; branch 'anthropic': refused",
    )
    assert_equal(error_kind(store), "transient")


def test_an_unmet_quorum_fails_and_says_so() raises:
    # The failures come after `openai`'s answer, as on Rust's paused clock.
    var graph = race(
        ParallelBranches[Job]()
        .branch("openai", openai_80)
        .fallible_branch("anthropic", refused_later)
        .fallible_branch("local", crashed_later),
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].quorum(2)),
    )
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", job(), store)

    assert_equal(
        failed_message(result),
        (
            "quorum of 2 not reached: 1 of 3 branches succeeded; branch"
            " 'anthropic': refused; branch 'local': crashed"
        ),
    )
    assert_equal(error_kind(store), "fatal")


def test_with_no_match_keep_succeeded_reduces_over_every_answer() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with_outcomes(
        "Race",
        ParallelBranches[Job]()
        .branch("openai", openai_50)
        .branch("anthropic", anthropic_70)
        .branch("local", local_60),
        best,
        ParallelGroupOptions[Job]()
        .with_join(JoinPolicy[Job].first_matching(confident))
        .keep_succeeded(),
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.compile().run("t", job(), store))

    assert_strings(result.trail, strings("anthropic"))
    assert_strings(
        result.notes,
        strings(
            "unmet",
            "deciding:",
            "openai succeeded",
            "anthropic succeeded",
            "local succeeded",
        ),
    )


def test_with_no_match_fail_group_fails_the_group() raises:
    var graph = race(
        ParallelBranches[Job]()
        .branch("openai", openai_50)
        .branch("anthropic", anthropic_70),
        ParallelGroupOptions[Job]().with_join(
            JoinPolicy[Job].first_matching(confident)
        ),
    )
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", job(), store)

    assert_equal(
        failed_message(result), "no branch matched the join (2 succeeded)"
    )
    assert_equal(error_kind(store), "transient")


def test_a_race_inside_a_subgraph_reports_under_the_subgraph() raises:
    var child = race(
        ParallelBranches[Job]()
        .branch("openai", openai_95)
        .branch("local", local_hangs),
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].first_success()),
    )
    var parent = StateGraph[Job]()
    parent.add_subgraph("Rca", child, same_state, take_child)
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = completed(parent.compile().run("t", start.copy(), store))
    open_gate(start)

    assert_strings(result.trail, strings("openai"))


def same_state(j: Job) -> Job:
    return j.copy()


def test_the_predicate_is_asked_once_per_success_until_the_join_is_decided() raises:
    # `low` doesn't match; `high` and `higher` both answer while the predicate is asked about it,
    # so whichever is seen first decides. Whether the other has been seen to settle by the time
    # the group gives up depends on which thread takes the lock first, so unlike Rust's test this
    # can't pin down that a success settled by then isn't asked about, or that it is reported as
    # it ended rather than as cancelled.
    var graph = race(
        ParallelBranches[Job]()
        .branch("low", low)
        .branch("high", high)
        .branch("higher", higher)
        .branch("slow", slow),
        ParallelGroupOptions[Job]().with_join(
            JoinPolicy[Job].first_matching(confident_once_both_answered)
        ),
    )
    var start = job()
    var p = probe(start.probe)
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", start.copy(), store))
    open_gate(start)

    assert_equal(p[].asked.load(), 2)
    assert_equal(len(result.trail), 1)
    assert_true(
        result.trail[0] == "high" or result.trail[0] == "higher",
        result.trail[0],
    )
    assert_equal(result.notes[0], "met")
    assert_equal(result.notes[2], "low succeeded")
    assert_equal(result.notes[5], "slow cancelled")


# The join in the definition.


def named(*names: String) -> ParallelBranches[Job]:
    var branches = ParallelBranches[Job]()
    for name in names:
        branches = branches^.branch(name, same)
    return branches^


def joins() -> StateGraph[Job]:
    """The graph `joins.json` describes."""
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with_outcomes(
        "Specialists",
        named("telemetry", "kubernetes", "database"),
        keep,
        ParallelGroupOptions[Job]()
        .keep_succeeded()
        .with_branch_timeout(45_000)
        .with_max_concurrency(2),
    )
    graph.add_parallel_group_with_outcomes(
        "Race",
        named("openai", "anthropic", "local"),
        keep,
        ParallelGroupOptions[Job]()
        .with_join(
            JoinPolicy[Job]
            .first_matching(confident)
            .described("validated, confidence >= 0.9")
        )
        .keep_succeeded(),
    )
    graph.add_parallel_group_with(
        "Fastest",
        named("primary", "secondary"),
        first_state,
        ParallelGroupOptions[Job]()
        .with_join(JoinPolicy[Job].first_success())
        .with_cancel_siblings_on_failure(False),
    )
    graph.add_parallel_group_with(
        "Majority",
        named("openai", "anthropic", "local"),
        first_state,
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].quorum(2)),
    )
    graph.add_parallel_group_with(
        "Plain", named("a", "b"), first_state, ParallelGroupOptions[Job]()
    )
    graph.add_edge("Specialists", "Race")
    graph.add_edge("Race", "Fastest")
    graph.add_edge("Fastest", "Majority")
    graph.add_edge("Majority", "Plain")
    graph.set_entry_point("Specialists")
    return graph^


def test_the_join_is_exported_as_the_shared_fixture_has_it() raises:
    var exported = parse_json(
        definition_to_json(joins().compile().to_definition())
    )
    var expected = read_json_file(JOINS_EXPORT)

    assert_true(json_equal(exported, exported.root, expected, expected.root))


def test_the_joins_fixture_round_trips_and_validates() raises:
    var definition = read_graph_definition(JOINS_EXPORT)

    var written = parse_json(definition_to_json(definition))
    var fixture = read_json_file(JOINS_EXPORT)
    assert_true(json_equal(written, written.root, fixture, fixture.root))
    assert_equal(len(validate(definition)), 0)


def test_a_group_with_default_options_exports_no_join() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Plain",
        named("a"),
        first_state,
        ParallelGroupOptions[Job]().with_max_concurrency(1),
    )
    var definition = graph.to_definition()

    assert_equal(
        definition.levels[0].schema_version, COMPOSITE_GRAPH_SCHEMA_VERSION
    )
    assert_false('"join"' in definition_to_json(definition))


def test_compile_refuses_a_quorum_above_the_branch_count() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Vote",
        named("a", "b"),
        first_state,
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].quorum(3)),
    )

    var message = String("compiled")
    try:
        _ = graph.compile()
    except e:
        message = String(e)

    assert_true(
        "[STRATA_ERR_INVALID_QUORUM] Parallel group 'Vote' has a quorum of"
        " 3, which isn't between 1 and its 2 branches."
        in message,
        message,
    )


# This engine's own.


def test_a_quorum_s_deciding_branches_are_in_the_order_they_succeeded() raises:
    var graph = race(
        ParallelBranches[Job]()
        .branch("openai", openai_70_later)
        .branch("anthropic", anthropic_80)
        .branch("local", local_hangs),
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].quorum(2)),
    )
    var start = job()
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", start.copy(), store))
    open_gate(start)

    # Rust's `decided Race quorum met [anthropic,openai]`.
    assert_equal(result.notes[1], "deciding: anthropic openai")
    assert_equal(result.notes[4], "local cancelled")


def test_a_join_puts_its_level_at_1_2_0() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group_with(
        "Fastest",
        named("a", "b"),
        first_state,
        ParallelGroupOptions[Job]().with_join(JoinPolicy[Job].first_success()),
    )

    assert_equal(
        graph.to_definition().levels[0].schema_version,
        JOIN_GRAPH_SCHEMA_VERSION,
    )


def test_a_description_is_kept_only_for_first_matching() raises:
    var join = JoinPolicy[Job].quorum(2).described("most of them")

    assert_false(Bool(join.description))


def test_an_unmet_quorum_with_keep_succeeded_reduces_over_what_succeeded() raises:
    var graph = race(
        ParallelBranches[Job]()
        .branch("openai", openai_80)
        .fallible_branch("anthropic", refused_later)
        .fallible_branch("local", crashed_later),
        ParallelGroupOptions[Job]()
        .with_join(JoinPolicy[Job].quorum(2))
        .keep_succeeded(),
    )
    var store = InMemoryCheckpointStore()

    var result = completed(graph.run("t", job(), store))

    assert_strings(
        result.notes,
        strings(
            "unmet",
            "deciding:",
            "openai succeeded",
            "anthropic failed",
            "local failed",
        ),
    )


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
