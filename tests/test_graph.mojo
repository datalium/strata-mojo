"""Graphs with handlers compile through the validator and run as Rust's executor runs them.

The expected results are Rust's own, from strata-core at v1.0.0: the README's first graph,
`src/checkpoint.rs` (`conditional_edge_routes_based_on_runtime_state`,
`no_matching_conditional_edge_fails_at_runtime`,
`of_two_matching_edges_the_first_added_is_taken_and_an_edge_after_an_unconditional_one_never_is`)
and `tests/hop_limit.rs`. Rust's tests also count how often each handler and condition ran,
through captured counters; a Mojo 1.2 handler can't capture, so these check the path in the state
instead.
"""

from std.testing import (
    TestSuite,
    assert_equal,
    assert_true,
    assert_false,
    assert_raises,
)

from strata import (
    HOP_LIMIT_EXCEEDED,
    NODE_FAILED,
    NO_MATCHING_EDGE,
    CompileOptions,
    GraphExecutionResult,
    StateGraph,
)


# The README's first graph.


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


def test_the_readme_graph_says_hello() raises:
    var graph = StateGraph[Greeting]()
    graph.add_node("Compose", compose)
    graph.add_node("Punctuate", punctuate)
    graph.add_edge("Compose", "Punctuate")

    var result = graph.compile().run(Greeting("Ada", ""))

    assert_true(result.is_completed())
    assert_false(result.is_failed())
    assert_equal(result.state.value().message, "Hello, Ada!")


def test_without_its_edge_the_readme_graph_does_not_compile() raises:
    var graph = StateGraph[Greeting]()
    graph.add_node("Compose", compose)
    graph.add_node("Punctuate", punctuate)

    with assert_raises(
        contains=(
            "Graph compilation failed:\n[STRATA_ERR_ORPHAN] Node 'Punctuate' is"
            " isolated and unreachable from the entry point 'Compose'."
        )
    ):
        _ = graph.compile()


# Routing: a state with a number and the path it took.


@fieldwise_init
struct Routing(Copyable):
    var n: Int
    var path: List[String]


def routing(n: Int) -> Routing:
    return Routing(n, List[String]())


def classify(var s: Routing) -> Routing:
    s.path.append("Classify")
    return s^


def even_path(var s: Routing) -> Routing:
    s.path.append("EvenPath")
    return s^


def odd_path(var s: Routing) -> Routing:
    s.path.append("OddPath")
    return s^


def small(var s: Routing) -> Routing:
    s.path.append("Small")
    return s^


def even(var s: Routing) -> Routing:
    s.path.append("Even")
    return s^


def other(var s: Routing) -> Routing:
    s.path.append("Other")
    return s^


def never(var s: Routing) -> Routing:
    s.path.append("Never")
    return s^


def is_even(s: Routing) -> Bool:
    return s.n % 2 == 0


def is_small(s: Routing) -> Bool:
    return s.n < 10


def always(s: Routing) -> Bool:
    return True


def path_of(result: GraphExecutionResult[Routing]) raises -> String:
    assert_true(result.is_completed())
    return " ".join(result.state.value().path)


def test_a_conditional_edge_routes_on_the_state_the_node_returned() raises:
    var graph = StateGraph[Routing]()
    graph.add_node("Classify", classify)
    graph.add_node("EvenPath", even_path)
    graph.add_node("OddPath", odd_path)
    # The conditional edge is the "if", the plain edge added after it the "else".
    graph.add_conditional_edge("Classify", "EvenPath", is_even)
    graph.add_edge("Classify", "OddPath")
    var compiled = graph.compile()

    assert_equal(path_of(compiled.run(routing(4))), "Classify EvenPath")
    assert_equal(path_of(compiled.run(routing(3))), "Classify OddPath")


def test_of_two_matching_edges_the_first_added_is_taken() raises:
    var graph = StateGraph[Routing]()
    graph.add_node("Classify", classify)
    graph.add_node("Small", small)
    graph.add_node("Even", even)
    graph.add_node("Other", other)
    graph.add_node("Never", never)
    graph.add_conditional_edge("Classify", "Small", is_small)
    graph.add_conditional_edge("Classify", "Even", is_even)
    graph.add_edge("Classify", "Other")
    graph.add_conditional_edge("Classify", "Never", always)
    var compiled = graph.compile()

    # 4 matches both conditional edges, 12 the second only, 13 neither.
    assert_equal(path_of(compiled.run(routing(4))), "Classify Small")
    assert_equal(path_of(compiled.run(routing(12))), "Classify Even")
    assert_equal(path_of(compiled.run(routing(13))), "Classify Other")


def same(var n: Int) -> Int:
    return n


def no(n: Int) -> Bool:
    return False


def test_no_matching_conditional_edge_fails_the_run() raises:
    var graph = StateGraph[Int]()
    graph.add_node("A", same)
    graph.add_node("B", same)
    graph.add_conditional_edge("A", "B", no)

    var result = graph.compile().run(1)

    assert_true(result.is_failed())
    assert_false(result.is_completed())
    ref error = result.error.value()
    assert_equal(error.kind, NO_MATCHING_EDGE)
    assert_equal(error.node, "A")
    assert_equal(
        String(error), "no outgoing edge condition matched for node 'A'"
    )


# Loops and the hop limit, as tests/hop_limit.rs builds them: `A` (n + 1) -> `B` -> back to `A`
# while n < stop_at, else `Done`. With stop_at s the run is 2s + 1 hops: A B A B ... A B Done.
# Rust's `stop_at` is captured by the condition; here it is in the state.


@fieldwise_init
struct Job(Copyable):
    var n: Int
    var stop_at: Int
    var trail: List[String]


def job(stop_at: Int) -> Job:
    return Job(0, stop_at, List[String]())


def bump(var job: Job) -> Job:
    job.n += 1
    job.trail.append("A")
    return job^


def step_b(var job: Job) -> Job:
    job.trail.append("B")
    return job^


def done(var job: Job) -> Job:
    job.trail.append("done")
    return job^


def again(job: Job) -> Bool:
    return job.n < job.stop_at


def looping() -> StateGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_node("A", bump)
    graph.add_node("B", step_b)
    graph.add_node("Done", done)
    graph.add_edge("A", "B")
    graph.add_conditional_edge("B", "A", again)
    graph.add_edge("B", "Done")
    return graph^


def test_without_a_limit_a_long_loop_completes() raises:
    var compiled = looping().compile()

    var result = compiled.run(job(25))

    assert_true(result.is_completed())
    assert_equal(len(result.state.value().trail), 51)
    assert_false(Bool(compiled.max_node_hops()))


def test_a_loop_that_never_exits_is_stopped_before_hop_n_plus_one() raises:
    var compiled = looping().compile_with(
        CompileOptions().with_max_node_hops(5)
    )

    var result = compiled.run(job(Int.max))

    assert_true(result.is_failed())
    ref error = result.error.value()
    assert_equal(error.kind, HOP_LIMIT_EXCEEDED)
    assert_equal(error.node, "B")
    assert_equal(error.hops, 5)
    assert_equal(error.limit, 5)
    assert_equal(
        String(error), "hop limit of 5 reached: node 'B' would be hop 6"
    )
    assert_equal(compiled.max_node_hops().value(), 5)


def test_a_loop_that_ends_at_or_before_the_limit_is_untouched() raises:
    for max in [5, 6]:
        var compiled = looping().compile_with(
            CompileOptions().with_max_node_hops(max)
        )

        var result = compiled.run(job(2))

        assert_true(result.is_completed())
        assert_equal(" ".join(result.state.value().trail), "A B A B done")


def test_a_limit_below_one_is_refused() raises:
    for max in [0, -1]:
        with assert_raises(contains="max_node_hops must be at least 1"):
            _ = looping().compile_with(CompileOptions().with_max_node_hops(max))


def test_a_loop_without_a_condition_does_not_compile() raises:
    var graph = StateGraph[Job]()
    graph.add_node("A", bump)
    graph.add_node("B", step_b)
    graph.add_node("Done", done)
    graph.add_edge("A", "B")
    graph.add_edge("B", "A")
    graph.add_edge("B", "Done")

    with assert_raises(contains="[STRATA_ERR_UNGUARDED_CYCLE]"):
        _ = graph.compile()


# Failing nodes.


def refuse(var job: Job) raises -> Job:
    raise Error("the model is unavailable")


def test_a_handler_that_raises_fails_the_run_at_its_node() raises:
    var graph = StateGraph[Job]()
    graph.add_node("A", bump)
    graph.add_node("Call", refuse)
    graph.add_node("Done", done)
    graph.add_edge("A", "Call")
    graph.add_edge("Call", "Done")

    var result = graph.compile().run(job(0))

    assert_true(result.is_failed())
    ref error = result.error.value()
    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Call")
    assert_equal(error.attempts, 1)
    assert_equal(String(error), "the model is unavailable")


# Building.


def test_adding_a_name_again_replaces_its_handler_and_keeps_its_place() raises:
    var graph = StateGraph[Job]()
    graph.add_node("A", step_b)
    graph.add_node("Done", done)
    graph.add_node("A", bump)
    graph.add_edge("A", "Done")

    var definition = graph.to_definition()
    assert_equal(definition.levels[0].entry_point, "A")
    assert_equal(len(definition.levels[0].nodes), 2)
    assert_equal(definition.levels[0].nodes[0].name, "A")

    var result = graph.compile().run(job(0))
    assert_equal(" ".join(result.state.value().trail), "A done")


def test_set_entry_point_overrides_the_first_node() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Done", done)
    graph.add_node("A", bump)
    graph.add_edge("A", "Done")
    graph.set_entry_point("A")

    var result = graph.compile().run(job(0))
    assert_equal(" ".join(result.state.value().trail), "A done")


def test_the_definition_marks_conditional_edges_guarded() raises:
    var graph = looping()

    var definition = graph.compile().to_definition()

    ref edges = definition.levels[0].edges
    assert_equal(len(edges), 3)
    assert_false(edges[0].guarded)
    assert_true(edges[1].guarded)
    assert_equal(edges[1].from_, "B")
    assert_equal(edges[1].to, "A")
    assert_false(edges[1].condition)
    assert_false(edges[2].guarded)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
