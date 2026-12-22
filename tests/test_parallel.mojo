"""Parallel groups, as Rust's: branches run at once from the group's entry state, and a reducer
merges them in declaration order.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/parallel_groups.rs` (its
graph Prepare -> Gather (the group) -> Finish, and its `concat` reducer), and the group checks in
`StateGraph::compile_with` (`src/graph.rs`). Rust's branches count calls and wait on gates they
capture; a Mojo 1.2 handler captures nothing, so these keep a `Probe` of atomic counters on the
heap and carry its address in the state. Rust's tests of a group's retries and fallback are in
`tests/test_recovery.mojo`, and of a group's options and joins in `tests/test_group_controls.mojo`
and `tests/test_group_joins.mojo`; its tests of streaming, async branches and panics have no
counterpart here yet: the Mojo engine has none of those.
"""

from std.atomic import Atomic
from std.ffi import external_call
from std.memory import Pointer
from std.sys import size_of
from std.testing import TestSuite, assert_equal, assert_false, assert_true
from std.time import perf_counter_ns, sleep

from strata import (
    COMPOSITE_GRAPH_SCHEMA_VERSION,
    KIND_PARALLEL_GROUP,
    KIND_PLAIN,
    NODE_FAILED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    HumanSignal,
    InMemoryCheckpointStore,
    ParallelBranches,
    StateGraph,
    definition_to_json,
    graph_definition_from_json,
    json_equal,
    parse_json,
    validate,
)


struct Probe(Movable):
    """What the branches of one test share. Never freed: a branch a failed group gave up on may
    still be running when its test returns."""

    var in_flight: Atomic[Int]
    var peak: Atomic[Int]
    var finished: Atomic[Int]
    """Tickets handed out as branches finish, from 1."""
    var slow_at: Atomic[Int]
    var medium_at: Atomic[Int]
    var fast_at: Atomic[Int]
    var gate: Atomic[Int]
    """Opened (set to 1) by the test, to let `blocking` finish."""
    var blocking_done: Atomic[Int]
    var a_calls: Atomic[Int]

    def __init__(out self):
        self.in_flight = Atomic[Int](0)
        self.peak = Atomic[Int](0)
        self.finished = Atomic[Int](0)
        self.slow_at = Atomic[Int](0)
        self.medium_at = Atomic[Int](0)
        self.fast_at = Atomic[Int](0)
        self.gate = Atomic[Int](0)
        self.blocking_done = Atomic[Int](0)
        self.a_calls = Atomic[Int](0)


def new_probe() -> Int:
    """A fresh `Probe` on the heap: its address."""
    var address = external_call["malloc", Int](size_of[Probe]())
    Pointer[Probe, MutAnyOrigin](unsafe_from_address=address).unsafe_write(
        Probe()
    )
    return address


def probe(s: Report) -> Pointer[Probe, MutAnyOrigin]:
    return Pointer[Probe, MutAnyOrigin](unsafe_from_address=s.probe)


@fieldwise_init
struct Report(Copyable, Defaultable):
    var seed: Int
    var results: List[String]
    var notes: List[String]
    var probe: Int
    """The address of the test's `Probe`."""

    def __init__(out self):
        self = Self(0, List[String](), List[String](), 0)


def report() -> Report:
    return Report(7, List[String](), List[String](), new_probe())


def prepare(var s: Report) -> Report:
    s.notes.append("prepared")
    return s^


def finish(var s: Report) -> Report:
    s.notes.append("finished")
    return s^


def concat(base: Report, var outputs: List[Report]) -> Report:
    """Every branch's `results`, in the order the reducer is given them, after the entry state's.
    """
    var merged = base.copy()
    for output in outputs:
        for result in output.results:
            merged.results.append(result)
    return merged^


def labelled(var s: Report, label: String, delay: Float64) -> Report:
    """A branch that records `label` into `results` after `delay` seconds."""
    if delay > 0:
        sleep(delay)
    s.results.append(label)
    return s^


def a(var s: Report) -> Report:
    _ = probe(s)[].a_calls.fetch_add(1)
    return labelled(s^, "a", 0)


def b(var s: Report) -> Report:
    return labelled(s^, "b", 0)


def graph_around(var branches: ParallelBranches[Report]) -> StateGraph[Report]:
    """`Prepare` -> `Gather` (the parallel group) -> `Finish`."""
    var graph = StateGraph[Report]()
    graph.add_node("Prepare", prepare)
    graph.add_parallel_group("Gather", branches^, concat)
    graph.add_node("Finish", finish)
    graph.add_edge("Prepare", "Gather")
    graph.add_edge("Gather", "Finish")
    return graph^


def a_and_b() -> ParallelBranches[Report]:
    return ParallelBranches[Report]().branch("a", a).branch("b", b)


def compile_error(graph: StateGraph[Report]) -> String:
    """What `compile()` raised, or `<compiled>`."""
    try:
        _ = graph.compile()
    except e:
        return String(e)
    return "<compiled>"


# Running


def counted(var s: Report) -> Report:
    ref p = probe(s)[]
    var now = p.in_flight.fetch_add(1) + 1
    p.peak.max(now)
    sleep(0.2)
    _ = p.in_flight.fetch_sub(1)
    return s^


def test_branches_run_concurrently_not_one_after_another() raises:
    var branches = (
        ParallelBranches[Report]()
        .branch("a", counted)
        .branch("b", counted)
        .branch("c", counted)
    )
    var entry = report()
    var address = entry.probe
    var store = InMemoryCheckpointStore()

    var result = graph_around(branches^).compile().run("t", entry^, store)

    assert_true(result.is_completed())
    # Run one after another the peak would be 1.
    assert_equal(
        Pointer[Probe, MutAnyOrigin](unsafe_from_address=address)[].peak.load(),
        3,
    )


def finishing(var s: Report, label: String, delay: Float64) -> Report:
    var out = labelled(s^, label, delay)
    ref p = probe(out)[]
    var ticket = p.finished.fetch_add(1) + 1
    if label == "slow":
        _ = p.slow_at.fetch_add(ticket)
    elif label == "medium":
        _ = p.medium_at.fetch_add(ticket)
    else:
        _ = p.fast_at.fetch_add(ticket)
    return out^


def slow(var s: Report) -> Report:
    return finishing(s^, "slow", 0.24)


def medium(var s: Report) -> Report:
    return finishing(s^, "medium", 0.12)


def fast(var s: Report) -> Report:
    return finishing(s^, "fast", 0.01)


def test_results_reach_the_reducer_in_declaration_order_not_completion_order() raises:
    # Declared slowest-first, so they complete in the reverse order.
    var branches = (
        ParallelBranches[Report]()
        .branch("slow", slow)
        .branch("medium", medium)
        .branch("fast", fast)
    )
    var entry = report()
    var p = probe(entry)

    var result = graph_around(branches^).compile().run(entry^)

    assert_equal(p[].fast_at.load(), 1)
    assert_equal(p[].medium_at.load(), 2)
    assert_equal(p[].slow_at.load(), 3)
    assert_equal(result.state.value().results, ["slow", "medium", "fast"])


def only_after_prepare(var s: Report, label: String) raises -> Report:
    # Branches can't see each other's work: both start from `Prepare`'s output.
    if len(s.notes) != 1 or s.notes[0] != "prepared" or len(s.results) != 0:
        raise Error("branch " + label + " saw another's work")
    s.results.append(label)
    s.notes.append("seen by " + label)
    return s^


def first(var s: Report) raises -> Report:
    return only_after_prepare(s^, "a")


def second(var s: Report) raises -> Report:
    return only_after_prepare(s^, "b")


def with_base(base: Report, var outputs: List[Report]) -> Report:
    var merged = base.copy()
    merged.notes.append("base seed " + String(base.seed))
    for output in outputs:
        for result in output.results:
            merged.results.append(result)
    return merged^


def test_every_branch_starts_from_the_entry_state_and_the_reducer_sees_it_as_the_base() raises:
    var graph = StateGraph[Report]()
    graph.add_node("Prepare", prepare)
    graph.add_parallel_group(
        "Gather",
        ParallelBranches[Report]().branch("a", first).branch("b", second),
        with_base,
    )
    graph.add_edge("Prepare", "Gather")

    var result = graph.compile().run(report())

    assert_true(result.is_completed())
    ref state = result.state.value()
    assert_equal(state.results, ["a", "b"])
    # A branch's own notes are its, and the reducer here keeps only its results.
    assert_equal(state.notes, ["prepared", "base seed 7"])


def test_the_merged_state_flows_on_through_ordinary_edges() raises:
    var store = InMemoryCheckpointStore()

    var result = graph_around(a_and_b()).compile().run("t", report(), store)

    assert_true(result.is_completed())
    ref state = result.state.value()
    assert_equal(state.results, ["a", "b"])
    assert_equal(state.notes, ["prepared", "finished"])
    # A run that completes saves nothing, as before.
    assert_false(store.load("t"))


def test_a_run_with_no_thread_runs_a_group_too() raises:
    var result = graph_around(a_and_b()).compile().run(report())

    assert_true(result.is_completed())
    assert_equal(result.state.value().results, ["a", "b"])


def card_declined(var s: Report) raises -> Report:
    raise Error("card declined")


def blocking(var s: Report) -> Report:
    ref p = probe(s)[]
    var waited = 0
    while p.gate.load() == 0 and waited < 2000:
        sleep(0.005)
        waited += 1
    _ = p.blocking_done.fetch_add(1)
    return s^


def test_a_failing_branch_fails_the_group_at_once() raises:
    var branches = (
        ParallelBranches[Report]()
        .branch("broken", card_declined)
        .branch("blocking", blocking)
    )
    var entry = report()
    var p = probe(entry)
    var store = InMemoryCheckpointStore()

    var result = (
        graph_around(branches^).compile().run("thread_failed", entry^, store)
    )

    assert_true(result.is_failed())
    ref error = result.error.value()
    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Gather")
    assert_equal(error.attempts, 1)
    # The sibling still running is not a failure.
    assert_equal(String(error), "branch 'broken': card declined")
    # The group didn't wait for it: it can't be stopped, only left to finish.
    assert_equal(p[].blocking_done.load(), 0)

    var persisted = store.load("thread_failed").value().copy()
    ref level = persisted.levels[0]
    assert_equal(level.status, STATUS_FAILED)
    assert_equal(level.suspended_node.value(), "Gather")
    assert_equal(level.next_node.value(), "Gather")
    # The last committed state: after `Prepare`, before any branch's work.
    var saved = parse_json(level.frozen_state)
    var expected = parse_json(
        '{"seed":7,"results":[],"notes":["prepared"],"probe":'
        + String(entry_probe(level.frozen_state))
        + "}"
    )
    assert_true(json_equal(saved, saved.root, expected, expected.root))
    assert_equal(level.metadata.value()["error_kind"], "fatal")
    assert_equal(
        level.metadata.value()["error"], "branch 'broken': card declined"
    )

    # Once let go, the branch left behind finishes on its own.
    p[].gate.max(1)
    var waited = 0
    while p[].blocking_done.load() == 0 and waited < 1000:
        sleep(0.005)
        waited += 1
    assert_equal(p[].blocking_done.load(), 1)


def entry_probe(frozen_state: String) raises -> Int:
    var doc = parse_json(frozen_state)
    return doc.int(doc.get(doc.root, "probe"))


def timing_out_later(var s: Report) raises -> Report:
    sleep(0.3)
    raise Error("timeout")


def bad_input(var s: Report) raises -> Report:
    raise Error("bad input")


def fine(var s: Report) -> Report:
    return labelled(s^, "fine", 0)


def test_only_the_failure_that_decided_the_group_is_named() raises:
    # `flaky` would fail too, but later: the group has failed by then.
    var branches = (
        ParallelBranches[Report]()
        .branch("flaky", timing_out_later)
        .branch("broken", bad_input)
        .branch("fine", fine)
    )

    var result = graph_around(branches^).compile().run(report())

    assert_true(result.is_failed())
    assert_equal(result.error.value().attempts, 1)
    assert_equal(String(result.error.value()), "branch 'broken': bad input")


def test_a_group_can_be_an_interrupt_boundary_and_freezes_the_merged_state() raises:
    var graph = StateGraph[Report]()
    graph.add_parallel_group("Gather", a_and_b(), concat)
    graph.add_interrupt_boundary("Gather")
    graph.add_node("Finish", finish)
    graph.add_edge("Gather", "Finish")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()

    var frozen = compiled.run("t", report(), store)

    assert_true(frozen.is_interrupted())
    ref interruption = frozen.interruption.value()
    assert_equal(interruption.suspended_node, "Gather")
    assert_equal(interruption.next_node, "Finish")
    assert_equal(frozen.state.value().results, ["a", "b"])
    assert_equal(store.load("t").value().levels[0].status, STATUS_INTERRUPTED)

    var resumed = compiled.resume("t", HumanSignal(), store)

    assert_true(resumed.is_completed())
    assert_equal(resumed.state.value().results, ["a", "b"])
    assert_equal(resumed.state.value().notes, ["finished"])


def picky(var s: Report) raises -> Report:
    if s.seed == 7:
        raise Error("seed 7 is unlucky")
    s.results.append("picky")
    return s^


def test_a_resume_of_a_failed_group_runs_every_branch_again() raises:
    var graph = graph_around(
        ParallelBranches[Report]().branch("a", a).branch("picky", picky)
    )
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    var entry = report()
    var p = probe(entry)

    var failed = compiled.run("t", entry^, store)

    assert_true(failed.is_failed())
    assert_equal(
        String(failed.error.value()), "branch 'picky': seed 7 is unlucky"
    )

    # Branches aren't saved: `a`, which had succeeded, runs again with `picky`.
    var resumed = compiled.resume(
        "t", HumanSignal().with_override("seed", 8), store
    )

    assert_true(resumed.is_completed())
    ref state = resumed.state.value()
    assert_equal(state.results, ["a", "picky"])
    assert_equal(state.notes, ["prepared", "finished"])
    assert_equal(state.seed, 8)
    var waited = 0
    while p[].a_calls.load() < 2 and waited < 1000:
        sleep(0.005)
        waited += 1
    assert_equal(p[].a_calls.load(), 2)


def numbered(var s: Report) -> Report:
    s.results.append("x")
    return s^


def count_outputs(base: Report, var outputs: List[Report]) -> Report:
    var merged = base.copy()
    merged.notes.append(String(len(outputs)))
    for output in outputs:
        for result in output.results:
            merged.results.append(result)
    return merged^


def test_a_group_of_many_branches_gives_the_reducer_one_state_each() raises:
    var branches = ParallelBranches[Report]()
    for index in range(64):
        branches = branches^.branch("branch-" + String(index), numbered)
    var graph = StateGraph[Report]()
    graph.add_parallel_group("Gather", branches^, count_outputs)

    for _ in range(5):
        var result = graph.compile().run(report())
        assert_true(result.is_completed())
        assert_equal(result.state.value().notes, ["64"])
        assert_equal(len(result.state.value().results), 64)


def test_a_group_s_hop_counts_once_however_many_branches_it_has() raises:
    from strata import HOP_LIMIT_EXCEEDED, CompileOptions

    var compiled = graph_around(a_and_b()).compile_with(
        CompileOptions().with_max_node_hops(2)
    )

    var result = compiled.run(report())

    assert_true(result.is_failed())
    assert_equal(result.error.value().kind, HOP_LIMIT_EXCEEDED)
    assert_equal(result.error.value().node, "Finish")


# Compiling


def test_compile_rejects_a_group_with_no_branches() raises:
    var graph = StateGraph[Report]()
    graph.add_parallel_group("Gather", ParallelBranches[Report](), concat)

    assert_equal(
        compile_error(graph), "parallel group 'Gather' has no branches"
    )


def test_compile_rejects_duplicate_branch_names() raises:
    var graph = StateGraph[Report]()
    graph.add_parallel_group(
        "Gather",
        ParallelBranches[Report]().branch("a", a).branch("a", a),
        concat,
    )

    assert_equal(
        compile_error(graph),
        "parallel group 'Gather' has more than one branch named 'a'",
    )


def test_groups_are_checked_in_node_order_before_the_structure() raises:
    var empty_first = StateGraph[Report]()
    empty_first.add_parallel_group("One", ParallelBranches[Report](), concat)
    empty_first.add_parallel_group(
        "Two", ParallelBranches[Report]().branch("a", a).branch("a", b), concat
    )
    # `Two` is an orphan too, which the structural check would report.
    assert_equal(
        compile_error(empty_first), "parallel group 'One' has no branches"
    )

    var duplicate_first = StateGraph[Report]()
    duplicate_first.add_parallel_group(
        "One", ParallelBranches[Report]().branch("a", a).branch("a", b), concat
    )
    duplicate_first.add_parallel_group(
        "Two", ParallelBranches[Report](), concat
    )
    assert_equal(
        compile_error(duplicate_first),
        "parallel group 'One' has more than one branch named 'a'",
    )


def test_a_sound_group_still_gets_the_structural_check() raises:
    var graph = StateGraph[Report]()
    graph.add_parallel_group("Gather", a_and_b(), concat)
    graph.add_node("Stray", finish)

    var message = compile_error(graph)

    assert_true("[STRATA_ERR_ORPHAN] Node 'Stray'" in message, message)


def test_re_adding_a_name_replaces_a_group_and_its_compile_checks() raises:
    # An empty group would be rejected, but it was replaced by a plain node.
    var graph = StateGraph[Report]()
    graph.add_parallel_group("Gather", ParallelBranches[Report](), concat)
    graph.add_node("Gather", finish)

    var result = graph.compile().run(report())

    assert_true(result.is_completed())
    assert_equal(result.state.value().notes, ["finished"])
    assert_equal(graph.to_definition().levels[0].nodes[0].kind, KIND_PLAIN)
    assert_equal(graph.to_definition().levels[0].schema_version, "1.0.0")


def test_re_adding_a_node_as_a_group_replaces_it_in_its_place() raises:
    var graph = StateGraph[Report]()
    graph.add_node("Prepare", prepare)
    graph.add_node("Gather", finish)
    graph.add_edge("Prepare", "Gather")
    graph.add_parallel_group("Gather", a_and_b(), concat)

    var result = graph.compile().run(report())

    assert_true(result.is_completed())
    assert_equal(result.state.value().results, ["a", "b"])
    assert_equal(result.state.value().notes, ["prepared"])
    ref nodes = graph.to_definition().levels[0].nodes
    assert_equal(len(nodes), 2)
    assert_equal(nodes[1].name, "Gather")
    assert_equal(nodes[1].kind, KIND_PARALLEL_GROUP)


# Definitions


def test_the_definition_has_the_group_and_its_branches() raises:
    var definition = graph_around(a_and_b()).to_definition()

    ref top = definition.levels[0]
    assert_equal(top.schema_version, COMPOSITE_GRAPH_SCHEMA_VERSION)
    assert_equal(top.nodes[1].name, "Gather")
    assert_equal(top.nodes[1].kind, KIND_PARALLEL_GROUP)
    assert_equal(top.nodes[1].branches, ["a", "b"])
    assert_equal(top.nodes[0].kind, KIND_PLAIN)


def test_a_group_written_as_json_matches_rust_s_export() raises:
    var text = definition_to_json(graph_around(a_and_b()).to_definition())

    assert_equal(
        text,
        '{"schema_version":"1.1.0","entry_point":"Prepare","nodes":['
        + '{"name":"Prepare","metadata":null},'
        + '{"name":"Gather","metadata":null,"kind":"parallel_group","branches":['
        + '{"name":"a","metadata":null},{"name":"b","metadata":null}]},'
        + '{"name":"Finish","metadata":null}],"edges":['
        + '{"from":"Prepare","to":"Gather","guarded":false,"condition":null},'
        + '{"from":"Gather","to":"Finish","guarded":false,"condition":null}]}',
    )
    # Read back, it is the same graph, and a valid one.
    var back = graph_definition_from_json(parse_json(text))
    assert_equal(back.levels[0].nodes[1].branches, ["a", "b"])
    assert_equal(len(validate(back)), 0)


def test_a_group_that_is_a_boundary_writes_its_interrupt_after_its_branches() raises:
    var graph = graph_around(a_and_b())
    graph.add_interrupt_boundary("Gather")

    var text = definition_to_json(graph.to_definition())

    assert_equal(
        text,
        '{"schema_version":"1.6.0","entry_point":"Prepare","nodes":['
        + '{"name":"Prepare","metadata":null},'
        + '{"name":"Gather","metadata":null,"kind":"parallel_group","branches":['
        + '{"name":"a","metadata":null},{"name":"b","metadata":null}],'
        + '"interrupt":{"timeout_ms":null}},'
        + '{"name":"Finish","metadata":null}],"edges":['
        + '{"from":"Prepare","to":"Gather","guarded":false,"condition":null},'
        + '{"from":"Gather","to":"Finish","guarded":false,"condition":null}]}',
    )


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
