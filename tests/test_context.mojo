"""A node's context, and the decision in it, as Rust's.

The expected results are Rust's own, from strata-core at v1.0.0: the decision tests of
`tests/human_signals.rs` (`a_fresh_run_has_no_decision`,
`every_node_and_branch_after_the_boundary_sees_the_decision` without its branches,
`answering_a_second_boundary_replaces_the_decision`,
`a_failure_after_an_approval_carries_the_decision_and_a_retry_keeps_it`, and the flat reference
graph's reject route), and `NodeContext::new` in `src/context.rs`. Rust's nodes push what they saw
to a shared list; a Mojo 1.2 handler can't capture one, so these write it into the state.
"""

from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_true,
)

from strata import (
    NODE_FAILED,
    STATUS_FAILED,
    GraphExecutionResult,
    HumanDecision,
    HumanSignal,
    InMemoryCheckpointStore,
    NodeContext,
    ParallelBranches,
    StateGraph,
)


@fieldwise_init
struct Seen(Copyable, Defaultable):
    """What each node saw, one line per node that ran: see `sighting`."""

    var seen: List[String]
    var note: String
    var fail: Bool
    var outcome: String

    def __init__(out self):
        self = Self(List[String](), String(), False, String())


def sighting(ctx: NodeContext) -> String:
    """`node: none`, or `node: boundary approved|rejected reviewer overrides decided_at`.
    """
    var decision = ctx.decision()
    if not decision:
        return ctx.node_path() + ": none"
    ref d = decision.value()
    return (
        ctx.node_path()
        + ": "
        + d.boundary
        + (" approved " if d.is_approved else " rejected ")
        + d.reviewer
        + " "
        + d.overrides
        + " "
        + d.decided_at
    )


def record(var s: Seen, ctx: NodeContext) -> Seen:
    s.seen.append(sighting(ctx))
    return s^


def same(var s: Seen) -> Seen:
    return s^


def reviewer(ctx: NodeContext) -> String:
    var decision = ctx.decision()
    return decision.value().reviewer if decision else String()


def completed(var result: GraphExecutionResult[Seen]) raises -> Seen:
    if result.is_failed():
        raise Error(
            "expected completed, failed: " + String(result.error.value())
        )
    assert_true(result.is_completed(), "expected completed")
    return result.state.take()


def at(s: Seen, node: String) raises -> String:
    """What `node` saw the last time it ran: its line without the node's name.
    """
    var found = Optional[String]()
    for line in s.seen:
        if line.startswith(node + ": "):
            found = String(line[byte = node.byte_length() + 2 :])
    if not found:
        raise Error(node + " didn't run")
    return found.value()


# The context itself.


def test_a_hand_built_context_is_attempt_one_with_no_decision() raises:
    var ctx = NodeContext("t", "Draft")

    assert_equal(ctx.thread_id(), "t")
    assert_equal(ctx.node(), "Draft")
    assert_equal(ctx.node_path(), "Draft")
    assert_equal(ctx.attempt(), 1)
    assert_false(Bool(ctx.decision()))

    var decided = ctx^.with_decision(
        HumanDecision("Approve", True, "alice", "{}", "2026-12-18T00:00:00Z")
    )
    assert_equal(decided.decision().value().reviewer, "alice")


def names(var s: Seen, ctx: NodeContext) -> Seen:
    s.seen.append(
        ctx.thread_id()
        + "/"
        + ctx.node()
        + "/"
        + ctx.node_path()
        + "/"
        + String(ctx.attempt())
    )
    return s^


def test_a_node_is_told_its_thread_and_its_name() raises:
    var graph = StateGraph[Seen]()
    graph.add_node("Only", names)
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()

    var state = completed(compiled.run("t-7", Seen(), store))
    assert_equal(state.seen, ["t-7/Only/Only/1"])

    # A run with no thread has no thread id.
    var unthreaded = completed(compiled.run(Seen()))
    assert_equal(unthreaded.seen, ["/Only/Only/1"])


# Decisions.


def test_a_fresh_run_has_no_decision() raises:
    var graph = StateGraph[Seen]()
    graph.add_node("Only", record)
    var store = InMemoryCheckpointStore()

    var state = completed(graph.compile().run("t", Seen(), store))

    assert_equal(at(state, "Only"), "none")


def test_every_node_after_the_boundary_sees_the_decision() raises:
    var graph = StateGraph[Seen]()
    graph.add_node("Before", record)
    graph.add_node("Approve", same)
    graph.add_interrupt_boundary("Approve")
    graph.add_node("Next", record)
    graph.add_node("Last", record)
    graph.add_edge("Before", "Approve")
    graph.add_edge("Approve", "Next")
    graph.add_edge("Next", "Last")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    assert_true(compiled.run("t", Seen(), store).is_interrupted())

    var state = completed(
        compiled.resume(
            "t", HumanSignal.approve("alice").with_override("note", "ok"), store
        )
    )

    assert_equal(at(state, "Before"), "none")
    # Made when the resume stamped the checkpoint it answered.
    var decided_at = store.log("t")[1].levels[0].resumed_at.value()
    assert_true(decided_at.byte_length() > 0)
    assert_equal(
        at(state, "Next"), 'Approve approved alice {"note":"ok"} ' + decided_at
    )
    assert_equal(at(state, "Last"), at(state, "Next"))
    assert_equal(state.note, "ok")


def test_answering_a_second_boundary_replaces_the_decision() raises:
    var graph = StateGraph[Seen]()
    graph.add_node("First", same)
    graph.add_node("Middle", record)
    graph.add_node("Second", same)
    graph.add_node("End", record)
    graph.add_edge("First", "Middle")
    graph.add_edge("Middle", "Second")
    graph.add_edge("Second", "End")
    graph.add_interrupt_boundary("First")
    graph.add_interrupt_boundary("Second")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    assert_true(compiled.run("t", Seen(), store).is_interrupted())
    assert_true(
        compiled.resume(
            "t", HumanSignal.approve("alice"), store
        ).is_interrupted()
    )

    var state = completed(
        compiled.resume("t", HumanSignal.approve("bob"), store)
    )

    assert_true(at(state, "Middle").startswith("First approved alice {} "))
    assert_true(at(state, "End").startswith("Second approved bob {} "))


# The flat reference graph: Plan -> Approve (a boundary, rejecting to Abort) -> Apply. Apply
# fails while `fail` is set; Abort and Apply both say who decided.


def apply(var s: Seen, ctx: NodeContext) raises -> Seen:
    s.seen.append(sighting(ctx))
    if s.fail:
        raise Error("cluster unreachable")
    s.outcome = "applied, approved by " + reviewer(ctx)
    return s^


def abort(var s: Seen, ctx: NodeContext) -> Seen:
    s.seen.append(sighting(ctx))
    s.outcome = "aborted by " + reviewer(ctx)
    return s^


def remediate() raises -> StateGraph[Seen]:
    var graph = StateGraph[Seen]()
    graph.add_node("Plan", same)
    graph.add_node("Approve", same)
    graph.add_node("Apply", apply)
    graph.add_node("Abort", abort)
    graph.add_edge("Plan", "Approve")
    graph.add_edge("Approve", "Apply")
    graph.add_interrupt_boundary_with_reject("Approve", "Abort")
    return graph^


def test_a_failure_after_an_approval_carries_the_decision_and_a_retry_keeps_it() raises:
    var graph = remediate().compile()
    var store = InMemoryCheckpointStore()
    var start = Seen()
    start.fail = True
    assert_true(graph.run("t", start^, store).is_interrupted())

    var failed = graph.resume("t", HumanSignal.approve("alice@acme.io"), store)
    assert_equal(failed.error.value().kind, NODE_FAILED)
    var latest = store.load("t").value().copy()
    assert_equal(latest.levels[0].status, STATUS_FAILED)
    assert_equal(latest.levels[0].decision.value().reviewer, "alice@acme.io")

    # The operator retries, clearing the failure: Apply runs again and still sees Alice's
    # approval, not the retry's reviewer.
    var state = completed(
        graph.resume(
            "t",
            HumanSignal.approve("bob@ops").with_override("fail", False),
            store,
        )
    )

    assert_equal(state.outcome, "applied, approved by alice@acme.io")
    assert_true(
        at(state, "Apply").startswith("Approve approved alice@acme.io ")
    )


def test_the_reject_route_sees_the_rejection() raises:
    var graph = remediate().compile()
    var store = InMemoryCheckpointStore()
    assert_true(graph.run("t", Seen(), store).is_interrupted())

    var state = completed(
        graph.resume(
            "t",
            HumanSignal.reject("bob").with_override("note", "wrong replicas"),
            store,
        )
    )

    assert_equal(state.outcome, "aborted by bob")
    assert_true(
        at(state, "Abort").startswith(
            'Approve rejected bob {"note":"wrong replicas"} '
        )
    )
    assert_equal(state.note, "wrong replicas")


# Adding a name again.


def plain(var s: Seen) -> Seen:
    s.seen.append("plain")
    return s^


def with_context(var s: Seen, ctx: NodeContext) -> Seen:
    s.seen.append("with context")
    return s^


def merge(base: Seen, var branches: List[Seen]) -> Seen:
    var merged = base.copy()
    merged.seen.append("group")
    return merged^


def test_adding_a_name_again_replaces_what_it_was() raises:
    var to_plain = StateGraph[Seen]()
    to_plain.add_node("X", with_context)
    to_plain.add_node("X", plain)
    assert_equal(completed(to_plain.compile().run(Seen())).seen, ["plain"])

    var to_context = StateGraph[Seen]()
    to_context.add_node("X", plain)
    to_context.add_node("X", with_context)
    assert_equal(
        completed(to_context.compile().run(Seen())).seen, ["with context"]
    )

    var from_group = StateGraph[Seen]()
    from_group.add_parallel_group(
        "X", ParallelBranches[Seen]().branch("A", same), merge
    )
    from_group.add_node("X", with_context)
    assert_equal(
        completed(from_group.compile().run(Seen())).seen, ["with context"]
    )

    var to_group = StateGraph[Seen]()
    to_group.add_node("X", with_context)
    to_group.add_parallel_group(
        "X", ParallelBranches[Seen]().branch("A", same), merge
    )
    assert_equal(completed(to_group.compile().run(Seen())).seen, ["group"])


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
