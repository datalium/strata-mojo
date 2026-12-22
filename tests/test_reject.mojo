"""A boundary's reject route, as Rust's: a rejection continues there instead of the next node.

The expected results are Rust's own, from strata-core at v1.0.0: the reject-route, validation and
export tests of `tests/human_signals.rs` (its flat reference graph Plan -> Approve -> Apply, with
Approve rejecting to Abort, and the shared `graph-export/reject-route.json` fixture), and
`a_boundary_whose_only_edge_is_its_reject_route_ends_the_run` in `src/graph.rs`. Rust's nodes
count their calls through captured counters; a Mojo 1.2 handler can't capture, so these keep a
trail of the nodes that ran in the state, and read the decision from the checkpoints the run
writes. `tests/test_context.mojo` has the reject route reading the decision from its context.
"""

from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from strata import (
    ERR_DANGLING_EDGE,
    EXECUTION_ABORTED,
    NODE_FAILED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    CompiledGraph,
    GraphExecutionResult,
    HumanSignal,
    InMemoryCheckpointStore,
    StateGraph,
    definition_to_json,
    json_equal,
    parse_json,
    read_json_file,
    validate,
)


# The flat reference graph: Plan -> Approve (a boundary, rejecting to Abort) -> Apply. Apply fails
# while `fail_apply` is set.


@fieldwise_init
struct Remediation(Copyable, Defaultable):
    var trail: String
    """The nodes that ran, in order, joined by commas."""
    var replicas: Int
    var fail_apply: Bool

    def __init__(out self):
        self = Self(String(), 0, False)


def visit(mut trail: String, node: String):
    trail += node if trail.byte_length() == 0 else "," + node


def plan(var s: Remediation) -> Remediation:
    visit(s.trail, "Plan")
    s.replicas = 2
    return s^


def approve_node(var s: Remediation) -> Remediation:
    visit(s.trail, "Approve")
    return s^


def apply(var s: Remediation) raises -> Remediation:
    if s.fail_apply:
        raise Error("cluster unreachable")
    visit(s.trail, "Apply")
    return s^


def abort(var s: Remediation) -> Remediation:
    visit(s.trail, "Abort")
    return s^


def remediate(reject_route: Bool) -> StateGraph[Remediation]:
    var graph = StateGraph[Remediation]()
    graph.add_node("Plan", plan)
    graph.add_node("Approve", approve_node)
    graph.add_node("Apply", apply)
    graph.add_node("Abort", abort)
    graph.add_edge("Plan", "Approve")
    graph.add_edge("Approve", "Apply")
    if reject_route:
        graph.add_interrupt_boundary_with_reject("Approve", "Abort")
    else:
        graph.add_interrupt_boundary("Approve")
        graph.add_edge("Apply", "Abort")
    return graph^


def fresh() -> Remediation:
    return Remediation()


def approve(reviewer: String) -> HumanSignal:
    return HumanSignal.approve(reviewer)


def reject(reviewer: String) -> HumanSignal:
    return HumanSignal.reject(reviewer)


def completed[
    S: Copyable & Deinitable
](var result: GraphExecutionResult[S]) raises -> S:
    if result.is_failed():
        raise Error(
            "expected completed, failed: " + String(result.error.value())
        )
    assert_true(result.is_completed(), "expected completed")
    return result.state.take()


def refused[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> String:
    assert_true(result.is_failed(), "expected a refusal")
    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    return String(result.error.value())


# The route.


def test_a_rejection_continues_at_the_reject_route() raises:
    var graph = remediate(True).compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", fresh(), store).is_interrupted())

    var state = completed(graph.resume("t", reject("bob"), store))

    assert_equal(state.trail, "Plan,Approve,Abort")


def test_an_approval_continues_at_the_next_node() raises:
    var graph = remediate(True).compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", fresh(), store).is_interrupted())

    var state = completed(graph.resume("t", approve("alice"), store))

    assert_equal(state.trail, "Plan,Approve,Apply")


def test_a_rejection_without_a_route_continues_at_the_next_node() raises:
    var graph = remediate(False).compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", fresh(), store).is_interrupted())

    var state = completed(graph.resume("t", reject("bob"), store))

    assert_equal(state.trail, "Plan,Approve,Apply,Abort")


def test_overrides_apply_on_a_rejection() raises:
    var graph = remediate(True).compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", fresh(), store).is_interrupted())

    var state = completed(
        graph.resume("t", reject("bob").with_override("replicas", 9), store)
    )

    assert_equal(state.replicas, 9)
    assert_equal(state.trail, "Plan,Approve,Abort")


def test_a_rejection_is_recorded_as_the_decision() raises:
    # Abort is a boundary too, so the run freezes after it, and its checkpoint carries the
    # decision the rejection recorded.
    var builder = remediate(True)
    builder.add_interrupt_boundary("Abort")
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", fresh(), store).is_interrupted())

    var result = graph.resume(
        "t", reject("bob").with_override("replicas", 9), store
    )

    assert_true(result.is_interrupted())
    var frozen = store.load("t").value().copy()
    ref level = frozen.levels[0]
    assert_equal(level.suspended_node.value(), "Abort")
    ref decision = level.decision.value()
    assert_equal(decision.boundary, "Approve")
    assert_false(decision.is_approved)
    assert_equal(decision.reviewer, "bob")
    assert_equal(decision.overrides, '{"replicas":9}')


def test_a_failed_checkpoint_ignores_is_approved() raises:
    var graph = remediate(True).compile()
    var store = InMemoryCheckpointStore()
    var start = fresh()
    start.fail_apply = True
    assert_true(graph.run("t", start^, store).is_interrupted())
    assert_true(graph.resume("t", approve("alice"), store).is_failed())
    assert_equal(store.load("t").value().levels[0].status, STATUS_FAILED)

    var state = completed(
        graph.resume(
            "t", reject("bob").with_override("fail_apply", False), store
        )
    )

    # The failed node is re-entered, whatever the signal says.
    assert_equal(state.trail, "Plan,Approve,Apply")


def test_a_boundary_node_that_failed_is_re_entered_even_on_a_rejection() raises:
    # The boundary itself failed, so its failed checkpoint is suspended at it: a resume re-runs
    # it rather than taking its route, and it freezes for the human again.
    var graph = gate_graph().compile()
    var store = InMemoryCheckpointStore()
    var start = Count()
    start.fail_gate = True
    var failed = graph.run("t", start^, store)
    assert_equal(failed.error.value().kind, NODE_FAILED)
    assert_equal(
        store.load("t").value().levels[0].suspended_node.value(), "Approve"
    )

    var result = graph.resume(
        "t", reject("bob").with_override("fail_gate", False), store
    )

    assert_true(result.is_interrupted())
    assert_equal(result.state.value().trail, "Approve")
    var frozen = store.load("t").value().copy()
    assert_equal(frozen.levels[0].status, STATUS_INTERRUPTED)
    assert_false(Bool(frozen.levels[0].decision))


# Small graphs over a count.


@fieldwise_init
struct Count(Copyable, Defaultable):
    var n: Int
    var trail: String
    var fail_gate: Bool

    def __init__(out self):
        self = Self(0, String(), False)


def draft(var s: Count) -> Count:
    visit(s.trail, "Draft")
    s.n += 1
    return s^


def gate(var s: Count) raises -> Count:
    if s.fail_gate:
        raise Error("flaky")
    visit(s.trail, "Approve")
    return s^


def revise(var s: Count) -> Count:
    visit(s.trail, "Revise")
    s.n += 10
    return s^


def publish(var s: Count) -> Count:
    visit(s.trail, "Publish")
    return s^


def undo(var s: Count) -> Count:
    visit(s.trail, "Undo")
    return s^


def same(var s: Count) -> Count:
    return s^


def gate_graph() -> StateGraph[Count]:
    """Approve (a boundary, rejecting to Abort) -> Apply."""
    var graph = StateGraph[Count]()
    graph.add_node("Approve", gate)
    graph.add_interrupt_boundary_with_reject("Approve", "Abort")
    graph.add_node("Apply", publish)
    graph.add_node("Abort", undo)
    graph.add_edge("Approve", "Apply")
    return graph^


def test_reject_and_revise_loops_back_to_the_boundary() raises:
    var builder = StateGraph[Count]()
    builder.add_node("Draft", draft)
    builder.add_node("Approve", gate)
    builder.add_interrupt_boundary_with_reject("Approve", "Revise")
    builder.add_node("Revise", revise)
    builder.add_node("Publish", publish)
    builder.add_edge("Draft", "Approve")
    builder.add_edge("Approve", "Publish")
    builder.add_edge("Revise", "Approve")
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", Count(), store).is_interrupted())

    assert_true(graph.resume("t", reject("bob"), store).is_interrupted())
    assert_equal(
        store.load("t").value().levels[0].decision.value().reviewer, "bob"
    )
    var state = completed(graph.resume("t", approve("alice"), store))

    assert_equal(state.n, 11)
    assert_equal(state.trail, "Draft,Approve,Revise,Approve,Publish")


def test_a_boundary_with_no_outgoing_edge_refuses_an_approval_and_routes_a_rejection() raises:
    var builder = StateGraph[Count]()
    builder.add_node("Last", same)
    builder.add_interrupt_boundary_with_reject("Last", "Undo")
    builder.add_node("Undo", undo)
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()
    var frozen = graph.run("t", Count(), store)
    assert_true(frozen.is_interrupted())
    assert_equal(frozen.interruption.value().next_node, "")

    assert_equal(
        refused(graph.resume("t", approve("alice"), store)),
        "checkpoint for thread 't' has no next_node to resume from",
    )
    assert_false(Bool(store.load("t").value().levels[0].resumed_at))

    var state = completed(graph.resume("t", reject("bob"), store))
    assert_equal(state.trail, "Undo")


def test_a_run_never_routes_over_a_reject_route() raises:
    # Approve's only edge is its route back to Draft, so an approval has nowhere to go: the run
    # freezes with no next node rather than looping back, and compile() takes the graph.
    var builder = StateGraph[Count]()
    builder.add_node("Draft", draft)
    builder.add_node("Approve", gate)
    builder.add_edge("Draft", "Approve")
    builder.add_interrupt_boundary_with_reject("Approve", "Draft")
    var graph = builder.compile()
    var store = InMemoryCheckpointStore()

    var frozen = graph.run("t", Count(), store)

    assert_true(frozen.is_interrupted())
    assert_equal(frozen.interruption.value().next_node, "")
    assert_false(Bool(store.load("t").value().levels[0].next_node))
    assert_true(graph.resume("t", reject("bob"), store).is_interrupted())
    assert_equal(
        store.load("t").value().levels[0].frozen_state,
        '{"n":2,"trail":"Draft,Approve,Draft,Approve","fail_gate":false}',
    )


# Validation and export.


def test_the_export_matches_the_shared_reject_route_fixture() raises:
    var exported = parse_json(
        definition_to_json(remediate(True).to_definition())
    )
    var fixture = read_json_file(
        "schema/fixtures/graph-export/reject-route.json"
    )
    assert_true(json_equal(exported, exported.root, fixture, fixture.root))
    # A compiled graph exports the same.
    var compiled = parse_json(
        definition_to_json(remediate(True).compile().to_definition())
    )
    assert_true(json_equal(compiled, compiled.root, fixture, fixture.root))


def test_reject_edges_follow_the_ordinary_edges_in_node_declaration_order() raises:
    var graph = StateGraph[Count]()
    for name in ["A", "B", "C", "NoB", "NoC", "NoGhost"]:
        graph.add_node(name, same)
    graph.add_edge("A", "B")
    graph.add_edge("B", "C")
    graph.add_interrupt_boundary_with_reject("C", "NoC")
    graph.add_interrupt_boundary_with_reject("Ghost", "NoGhost")
    graph.add_interrupt_boundary_with_reject("B", "NoB")

    var edges = graph.to_definition().levels[0].edges.copy()

    var described = List[String]()
    for edge in edges:
        described.append(
            edge.from_ + "->" + edge.to + " " + edge.condition.or_else(String())
        )
        if edge.condition:
            assert_true(edge.guarded)
    assert_equal(len(described), 5)
    assert_equal(described[0], "A->B ")
    assert_equal(described[1], "B->C ")
    assert_equal(described[2], "B->NoB on_reject")
    assert_equal(described[3], "C->NoC on_reject")
    # A route on a name that isn't a node comes last.
    assert_equal(described[4], "Ghost->NoGhost on_reject")


def test_a_node_reachable_only_by_rejection_is_not_an_orphan() raises:
    var compiled = remediate(True).compile()
    assert_equal(len(validate(compiled.to_definition())), 0)


def test_a_reject_route_to_a_missing_node_is_a_dangling_edge() raises:
    var graph = StateGraph[Count]()
    graph.add_node("Approve", same)
    graph.add_interrupt_boundary_with_reject("Approve", "Nope")

    var errors = validate(graph.to_definition())

    assert_equal(len(errors), 1)
    assert_equal(errors[0].code, ERR_DANGLING_EDGE)
    assert_equal(errors[0].node, "Approve")
    assert_equal(errors[0].related_node.value(), "Nope")
    with assert_raises(contains="[STRATA_ERR_DANGLING_EDGE]"):
        _ = graph.compile()


def test_a_reject_route_on_a_name_that_is_not_a_node_is_a_dangling_edge() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", same)
    graph.add_node("Undo", same)
    graph.add_edge("A", "Undo")
    graph.add_interrupt_boundary_with_reject("Ghost", "Undo")

    var errors = validate(graph.to_definition())

    assert_equal(len(errors), 1)
    assert_equal(errors[0].code, ERR_DANGLING_EDGE)
    with assert_raises(contains="[STRATA_ERR_DANGLING_EDGE]"):
        _ = graph.compile()


def test_marking_a_boundary_again_without_a_route_removes_it() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", same)
    graph.add_node("B", same)
    graph.add_edge("A", "B")
    graph.add_interrupt_boundary_with_reject("A", "B")
    graph.add_interrupt_boundary("A")

    var definition = graph.to_definition()

    for edge in definition.levels[0].edges:
        assert_false(Bool(edge.condition))
    assert_true(definition.levels[0].nodes[0].is_boundary)


def test_marking_a_boundary_again_with_a_route_replaces_it() raises:
    var graph = StateGraph[Count]()
    for name in ["A", "B", "C"]:
        graph.add_node(name, same)
    graph.add_edge("A", "B")
    graph.add_interrupt_boundary_with_reject("A", "B")
    graph.add_interrupt_boundary_with_reject("A", "C")

    var edges = graph.to_definition().levels[0].edges.copy()

    assert_equal(len(edges), 2)
    assert_equal(edges[1].to, "C")


def test_a_graph_with_no_boundary_still_exports_at_1_0_0() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", same)
    var exported = parse_json(definition_to_json(graph.to_definition()))
    assert_equal(
        exported.string(exported.get(exported.root, "schema_version")), "1.0.0"
    )


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
