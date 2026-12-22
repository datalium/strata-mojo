"""Interrupt boundaries freeze a run of a thread, and `resume` continues it, as Rust's do.

The expected results are Rust's own, from strata-core at v1.0.0: `src/checkpoint.rs` (the
STRATA-SPEC-002 wire-transfer tests, `resume_without_a_checkpoint_fails`,
`resume_of_an_already_resumed_checkpoint_fails`,
`a_boundary_or_a_wait_with_no_outgoing_edge_refuses_its_resume_and_writes_nothing`, and the
failed-checkpoint resume tests), `tests/human_signals.rs` (the shared `decision-failed.json`
fixture and the decision tests) and `tests/hop_limit.rs` (the count across resumes). Rust's tests
count handler calls through captured counters, and fail a node "the first time" through one; a
Mojo 1.2 handler can't capture, so these keep a trail in the state and fail a node through a
field a resume overrides.
"""

from std.collections import Dict
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_true,
)

from strata import (
    CANCELLED_CHECKPOINT_SCHEMA_VERSION,
    DECISION_CHECKPOINT_SCHEMA_VERSION,
    EXECUTION_ABORTED,
    HOPS_KEY,
    HOP_LIMIT_EXCEEDED,
    NODE_FAILED,
    NODE_NOT_FOUND,
    SCHEMA_VERSION,
    STATUS_CANCELLED,
    STATUS_COMPLETED,
    STATUS_ENDED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    STATUS_RUNNING,
    STORE,
    WAIT_EVENT,
    WAIT_TIMER,
    Checkpoint,
    CheckpointStore,
    CheckpointWait,
    CompileOptions,
    CompiledGraph,
    GraphExecutionResult,
    GraphIdentity,
    HumanSignal,
    InMemoryCheckpointStore,
    JsonDocument,
    JsonField,
    LatestCheckpoint,
    NodeContext,
    StateGraph,
    checkpoint_to_json,
    json_string,
    read_checkpoint,
)


# The STRATA-SPEC-002 wire transfer: freeze after preparing it, resume with an approval to send it.


@fieldwise_init
struct WireTransfer(Copyable, Defaultable):
    var invoice_generated: Bool
    var amount: Float64
    var currency: String
    var approved_by: Optional[String]
    var is_completed: Bool

    def __init__(out self):
        self = Self(False, 0.0, String(), None, False)


def initial_state() -> WireTransfer:
    return WireTransfer(False, 4200.5, "USD", None, False)


def prepare(var s: WireTransfer) -> WireTransfer:
    s.invoice_generated = True
    return s^


def execute(var s: WireTransfer) -> WireTransfer:
    s.is_completed = True
    return s^


def wire_transfer() raises -> CompiledGraph[WireTransfer]:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_interrupt_boundary("PrepareWireTransfer")
    graph.add_node("ExecuteWireTransfer", execute)
    graph.add_edge("PrepareWireTransfer", "ExecuteWireTransfer")
    return graph.compile()


def message_of[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> String:
    assert_true(result.is_failed())
    return String(result.error.value())


def test_a_run_freezes_at_the_interrupt_boundary_and_flushes_to_the_store() raises:
    var store = InMemoryCheckpointStore()

    var result = wire_transfer().run("thread_hitl_demo", initial_state(), store)

    assert_true(result.is_interrupted())
    assert_false(result.is_completed())
    ref interruption = result.interruption.value()
    assert_equal(interruption.thread_id, "thread_hitl_demo")
    assert_equal(interruption.suspended_node, "PrepareWireTransfer")
    assert_equal(interruption.next_node, "ExecuteWireTransfer")
    assert_true(result.state.value().invoice_generated)
    assert_false(result.state.value().is_completed)

    # The checkpoint is in the store, whatever the result said.
    var persisted = store.load("thread_hitl_demo").value().copy()
    ref level = persisted.levels[0]
    assert_equal(level.schema_version, SCHEMA_VERSION)
    assert_equal(level.status, STATUS_INTERRUPTED)
    assert_equal(level.suspended_node.value(), "PrepareWireTransfer")
    assert_equal(level.next_node.value(), "ExecuteWireTransfer")
    assert_equal(
        level.frozen_state,
        '{"invoice_generated":true,"amount":4200.5,"currency":"USD",'
        + '"approved_by":null,"is_completed":false}',
    )
    assert_false(Bool(level.metadata))
    assert_false(Bool(level.resumed_at))
    assert_false(Bool(level.decision))


def test_a_resume_applies_the_overrides_and_completes_the_graph() raises:
    var graph = wire_transfer()
    var store = InMemoryCheckpointStore()
    _ = graph.run("thread_hitl_demo", initial_state(), store)

    var signal = HumanSignal.approve("token-abc").with_override(
        "approved_by", "admin_01"
    )
    var result = graph.resume("thread_hitl_demo", signal, store)

    assert_true(result.is_completed())
    ref state = result.state.value()
    assert_true(state.invoice_generated)
    assert_equal(state.amount, 4200.5)
    assert_equal(state.currency, "USD")
    assert_equal(state.approved_by.value(), "admin_01")
    assert_true(state.is_completed)

    # The checkpoint stays in the log, stamped: the stamp is a copy of it, saved after it.
    var log = store.log("thread_hitl_demo")
    assert_equal(len(log), 2)
    assert_false(Bool(log[0].levels[0].resumed_at))
    assert_true(Bool(log[1].levels[0].resumed_at))
    assert_equal(log[1].levels[0].status, STATUS_INTERRUPTED)
    assert_equal(log[1].levels[0].frozen_state, log[0].levels[0].frozen_state)
    # The decision goes on the checkpoints written after the resume, not on the stamp.
    assert_false(Bool(log[1].levels[0].decision))


def test_a_resume_without_a_checkpoint_fails() raises:
    var store = InMemoryCheckpointStore()

    var result = wire_transfer().resume("does-not-exist", HumanSignal(), store)

    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    assert_equal(
        message_of(result), "no checkpoint found for thread 'does-not-exist'"
    )


def test_a_resume_of_an_already_resumed_checkpoint_fails() raises:
    var graph = wire_transfer()
    var store = InMemoryCheckpointStore()
    _ = graph.run("thread_hitl_demo", initial_state(), store)
    _ = graph.resume("thread_hitl_demo", HumanSignal(), store)

    var result = graph.resume("thread_hitl_demo", HumanSignal(), store)

    assert_equal(
        message_of(result),
        "checkpoint for thread 'thread_hitl_demo' was already resumed",
    )


def test_a_boundary_with_no_outgoing_edge_refuses_its_resume_and_writes_nothing() raises:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("Review", prepare)
    graph.add_interrupt_boundary("Review")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()

    var frozen = compiled.run("lone", initial_state(), store)
    assert_true(frozen.is_interrupted())
    assert_equal(frozen.interruption.value().next_node, "")
    assert_false(Bool(store.load("lone").value().levels[0].next_node))

    var result = compiled.resume("lone", HumanSignal.approve("alice"), store)

    assert_equal(
        message_of(result),
        "checkpoint for thread 'lone' has no next_node to resume from",
    )
    assert_equal(len(store.log("lone")), 1)
    assert_false(Bool(store.load("lone").value().levels[0].resumed_at))


def test_a_boundary_that_no_edge_matched_fails_the_run_and_saves_nothing() raises:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("Review", prepare)
    graph.add_node("Never", execute)
    graph.add_conditional_edge("Review", "Never", never)
    graph.add_interrupt_boundary("Review")
    var store = InMemoryCheckpointStore()

    var result = graph.compile().run("t", initial_state(), store)

    assert_equal(
        message_of(result),
        "no outgoing edge condition matched for node 'Review'",
    )
    assert_equal(store.thread_count(), 0)


def never(s: WireTransfer) -> Bool:
    return False


def test_a_name_that_is_not_a_node_never_triggers() raises:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_node("ExecuteWireTransfer", execute)
    graph.add_edge("PrepareWireTransfer", "ExecuteWireTransfer")
    graph.add_interrupt_boundary("Elsewhere")
    var store = InMemoryCheckpointStore()

    var result = graph.compile().run("t", initial_state(), store)

    assert_true(result.is_completed())
    assert_equal(store.thread_count(), 0)


def test_the_definition_marks_the_boundary() raises:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_node("ExecuteWireTransfer", execute)
    graph.add_edge("PrepareWireTransfer", "ExecuteWireTransfer")
    graph.add_interrupt_boundary("PrepareWireTransfer")

    var definition = graph.to_definition()

    ref nodes = definition.levels[0].nodes
    assert_true(nodes[0].is_boundary)
    assert_false(nodes[1].is_boundary)


def test_a_run_with_no_thread_stops_at_a_boundary_and_saves_nothing() raises:
    var result = wire_transfer().run(initial_state())

    assert_true(result.is_interrupted())
    assert_equal(result.interruption.value().thread_id, "")
    assert_equal(result.interruption.value().next_node, "ExecuteWireTransfer")
    assert_false(result.state.value().is_completed)


# What a resume refuses, before anything is written.


def refusal(var checkpoint: Checkpoint, signal: HumanSignal) raises -> String:
    """The message a resume of `checkpoint` (as thread 't') is refused with. Checks that the
    thread's log is as it was."""
    var store = InMemoryCheckpointStore()
    store.save(checkpoint^)

    var result = wire_transfer().resume("t", signal, store)

    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    assert_equal(len(store.log("t")), 1)
    assert_false(Bool(store.load("t").value().levels[0].resumed_at))
    return String(result.error.value())


def frozen() raises -> Checkpoint:
    """The wire transfer's interrupted checkpoint, as thread 't'."""
    var store = InMemoryCheckpointStore()
    _ = wire_transfer().run("t", initial_state(), store)
    return store.load("t").value().copy()


def test_a_checkpoint_of_a_version_this_build_does_not_read_is_refused() raises:
    var checkpoint = frozen()
    checkpoint.levels[0].schema_version = "2.0.0"

    assert_equal(
        refusal(checkpoint^, HumanSignal()),
        "checkpoint for thread 't' has unsupported schema_version '2.0.0'",
    )


def test_a_running_ended_or_completed_thread_is_refused() raises:
    var running = frozen()
    running.levels[0].status = STATUS_RUNNING
    assert_equal(
        refusal(running^, HumanSignal()),
        (
            "thread 't' is running: only a waiting, failed or cancelled thread"
            " can be resumed"
        ),
    )

    var ended = frozen()
    ended.levels[0].status = STATUS_ENDED
    assert_equal(
        refusal(ended^, HumanSignal()),
        "thread 't' was ended: an ended thread can't be resumed",
    )

    var completed = frozen()
    completed.levels[0].status = STATUS_COMPLETED
    completed.levels[0].next_node = None
    assert_equal(
        refusal(completed^, HumanSignal()),
        (
            "checkpoint for thread 't' is not resumable (status: Completed):"
            " only an interrupted, failed or cancelled checkpoint can be"
        ),
    )


def test_another_graph_s_thread_is_refused() raises:
    var checkpoint = frozen()
    checkpoint.levels[0].graph = GraphIdentity("incident", String("2"))
    assert_equal(
        refusal(checkpoint^, HumanSignal()),
        (
            "thread 't' was written by graph 'incident' version 2, and this"
            " graph has no identity"
        ),
    )

    var unversioned = frozen()
    unversioned.levels[0].graph = GraphIdentity("incident", None)
    assert_equal(
        refusal(unversioned^, HumanSignal()),
        (
            "thread 't' was written by graph 'incident' unversioned, and this"
            " graph has no identity"
        ),
    )


def test_a_wait_for_an_event_or_a_timer_is_not_answered_by_a_human() raises:
    var event = frozen()
    event.levels[0].wait = CheckpointWait(WAIT_EVENT, String("reviewed"), None)
    assert_equal(
        refusal(event^, HumanSignal.approve("alice")),
        (
            "thread 't' is waiting for event 'reviewed' at"
            " [PrepareWireTransfer]: only a signal of that event answers it"
        ),
    )

    var timer = frozen()
    timer.levels[0].wait = CheckpointWait(
        WAIT_TIMER, None, String("2026-12-31T00:00:00Z")
    )
    assert_equal(
        refusal(timer^, HumanSignal.approve("alice")),
        (
            "thread 't' is waiting for a timer at [PrepareWireTransfer] until"
            " 2026-12-31T00:00:00Z: it wakes when due"
        ),
    )


def test_a_malformed_hop_count_is_refused() raises:
    for value in ["-1", "x", "", "4294967296", "1.5"]:
        var checkpoint = frozen()
        var metadata = Dict[String, String]()
        metadata[HOPS_KEY] = value
        checkpoint.levels[0].metadata = metadata^
        assert_equal(
            refusal(checkpoint^, HumanSignal()),
            "checkpoint for thread 't' has an invalid 'strata.hops' value '"
            + value
            + "'",
        )


def test_overrides_that_do_not_fit_the_state_are_refused() raises:
    var message = refusal(
        frozen(),
        HumanSignal.approve("op").with_override("invoice_generated", "yes"),
    )
    assert_true(
        message.startswith("failed to rehydrate state for thread 't': "),
        message,
    )
    assert_true("invoice_generated" in message, message)

    var not_json = refusal(
        frozen(), HumanSignal.approve("op").with_json_override("amount", "{1")
    )
    assert_true(
        not_json.startswith(
            "cannot resume thread 't': override 'amount' is not JSON: "
        ),
        not_json,
    )


def test_a_child_nested_under_a_node_that_is_not_a_subgraph_is_refused() raises:
    var checkpoint = frozen()
    var child = checkpoint.levels[0].copy()
    child.thread_id = "ExecuteWireTransfer"
    checkpoint.levels.append(child^)

    assert_equal(
        refusal(checkpoint^, HumanSignal()),
        (
            "checkpoint nests a child graph under 'ExecuteWireTransfer', which"
            " is not a subgraph node"
        ),
    )


def test_a_next_node_the_graph_does_not_have_fails_once_stamped() raises:
    var checkpoint = frozen()
    checkpoint.levels[0].next_node = String("Gone")
    var store = InMemoryCheckpointStore()
    store.save(checkpoint^)

    var result = wire_transfer().resume("t", HumanSignal(), store)

    assert_equal(result.error.value().kind, NODE_NOT_FOUND)
    assert_equal(message_of(result), "node 'Gone' not found")
    assert_true(Bool(store.load("t").value().levels[0].resumed_at))


# Two resumes of one checkpoint, and a store that fails.


struct RacingStore(CheckpointStore):
    """An in-memory store in which another resume saves to the thread between a resume's load
    and its stamp."""

    var inner: InMemoryCheckpointStore

    def __init__(out self):
        self.inner = InMemoryCheckpointStore()

    def save(mut self, var checkpoint: Checkpoint) raises:
        self.inner.save(checkpoint^)

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        return self.inner.load(thread_id)

    def load_latest(
        self, thread_id: String
    ) raises -> Optional[LatestCheckpoint]:
        return self.inner.load_latest(thread_id)

    def save_if_latest(
        mut self, var checkpoint: Checkpoint, expected_sequence: Optional[Int]
    ) raises -> Bool:
        var other = checkpoint.copy()
        self.inner.save(other^)
        return self.inner.save_if_latest(checkpoint^, expected_sequence)


def test_of_two_resumes_of_one_checkpoint_only_one_goes_on() raises:
    var store = RacingStore()
    store.save(frozen())

    var result = wire_transfer().resume("t", HumanSignal.approve("bob"), store)

    assert_equal(
        message_of(result),
        (
            "checkpoint for thread 't' changed before it could be resumed:"
            " another resume or end got there first"
        ),
    )
    # The other resume's save, and not this one's.
    assert_equal(len(store.inner.log("t")), 2)


struct UnreadableStore(CheckpointStore):
    def __init__(out self):
        pass

    def save(mut self, var checkpoint: Checkpoint) raises:
        pass

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        raise Error("the database is down")


def test_a_store_that_fails_to_load_fails_the_resume_with_its_message() raises:
    var store = UnreadableStore()

    var result = wire_transfer().resume("t", HumanSignal(), store)

    assert_equal(result.error.value().kind, STORE)
    assert_equal(message_of(result), "the database is down")


# Failed and cancelled checkpoints: re-entered at the node that stopped, with the committed state.


@fieldwise_init
struct Payment(Copyable, Defaultable):
    var prepared: Bool
    var charged: Bool
    var fail_charge: Bool
    var trail: List[String]

    def __init__(out self):
        self = Self(False, False, False, List[String]())


def payment() -> Payment:
    return Payment(False, False, True, List[String]())


def prepare_payment(var s: Payment) -> Payment:
    s.prepared = True
    s.trail.append("prepare")
    return s^


def charge(var s: Payment) raises -> Payment:
    s.trail.append("charge")
    if s.fail_charge:
        raise Error("card declined")
    s.charged = True
    return s^


def payments() raises -> CompiledGraph[Payment]:
    var graph = StateGraph[Payment]()
    graph.add_node("Prepare", prepare_payment)
    graph.add_node("Charge", charge)
    graph.add_edge("Prepare", "Charge")
    return graph.compile()


def test_a_failed_checkpoint_resumes_at_the_node_that_failed_with_its_committed_state() raises:
    var graph = payments()
    var store = InMemoryCheckpointStore()
    assert_equal(
        graph.run("t", payment(), store).error.value().kind, NODE_FAILED
    )

    var result = graph.resume(
        "t",
        HumanSignal.approve("op").with_override("fail_charge", False),
        store,
    )

    assert_true(result.is_completed())
    ref state = result.state.value()
    assert_true(state.prepared and state.charged)
    # Prepare did not run again, and nothing from the failed call leaked.
    assert_equal(" ".join(state.trail), "prepare charge")
    assert_true(Bool(store.load("t").value().levels[0].resumed_at))


def test_resuming_a_failed_checkpoint_applies_the_overrides() raises:
    var graph = payments()
    var store = InMemoryCheckpointStore()
    _ = graph.run("t", payment(), store)

    # A string in a bool field: rehydrating refuses it, which proves the override reached the
    # failed node's state.
    var result = graph.resume(
        "t",
        HumanSignal.approve("op").with_override("prepared", "not-a-bool"),
        store,
    )

    assert_true(
        message_of(result).startswith(
            "failed to rehydrate state for thread 't'"
        )
    )
    assert_false(Bool(store.load("t").value().levels[0].resumed_at))


def test_a_failed_checkpoint_can_only_be_resumed_once_per_failure() raises:
    var graph = payments()
    var store = InMemoryCheckpointStore()
    _ = graph.run("t", payment(), store)

    # The resume fails again, which writes a fresh failed checkpoint...
    assert_equal(
        graph.resume("t", HumanSignal(), store).error.value().kind, NODE_FAILED
    )
    var again = store.load("t").value().copy()
    assert_equal(again.levels[0].status, STATUS_FAILED)
    assert_false(Bool(again.levels[0].resumed_at))
    # (the failure, its stamp, the new failure)
    assert_equal(len(store.log("t")), 3)

    # ...which can be resumed in turn. Once that succeeds, the failure it recovered from is
    # spent.
    assert_true(
        graph.resume(
            "t", HumanSignal().with_override("fail_charge", False), store
        ).is_completed()
    )
    assert_equal(
        message_of(graph.resume("t", HumanSignal(), store)),
        "checkpoint for thread 't' was already resumed",
    )


def test_a_cancelled_checkpoint_resumes_at_the_node_that_was_stopped() raises:
    var graph = payments()
    var store = InMemoryCheckpointStore()
    _ = graph.run("t", payment(), store)
    var cancelled = store.load("t").value().copy()
    cancelled.levels[0].status = STATUS_CANCELLED
    cancelled.levels[0].metadata = None
    cancelled.levels[0].schema_version = CANCELLED_CHECKPOINT_SCHEMA_VERSION
    var other = InMemoryCheckpointStore()
    other.save(cancelled^)

    var result = graph.resume(
        "t", HumanSignal().with_override("fail_charge", False), other
    )

    assert_true(result.is_completed())
    assert_equal(" ".join(result.state.value().trail), "prepare charge")


# Hops, counted on across resumes, as tests/hop_limit.rs counts them.


@fieldwise_init
struct Job(Copyable, Defaultable):
    var n: Int
    var trail: List[String]

    def __init__(out self):
        self = Self(0, List[String]())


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


def forever(job: Job) -> Bool:
    return True


def endless_loop(boundary_at_b: Bool) raises -> CompiledGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_node("A", bump)
    graph.add_node("B", step_b)
    graph.add_node("Done", done)
    graph.add_edge("A", "B")
    graph.add_conditional_edge("B", "A", forever)
    graph.add_edge("B", "Done")
    if boundary_at_b:
        graph.add_interrupt_boundary("B")
    return graph.compile_with(CompileOptions().with_max_node_hops(5))


def hops_of(store: InMemoryCheckpointStore) raises -> String:
    return store.load("t").value().levels[0].metadata.value()[HOPS_KEY]


def test_the_count_survives_an_interrupt_boundary_inside_the_loop() raises:
    var graph = endless_loop(True)
    var store = InMemoryCheckpointStore()

    assert_true(graph.run("t", Job(), store).is_interrupted())
    assert_equal(hops_of(store), "2")

    assert_true(graph.resume("t", HumanSignal(), store).is_interrupted())
    assert_equal(hops_of(store), "4")

    # The same hop a run without interrupts trips at.
    var result = graph.resume("t", HumanSignal(), store)
    ref error = result.error.value()
    assert_equal(error.kind, HOP_LIMIT_EXCEEDED)
    assert_equal(error.node, "B")
    assert_equal(error.hops, 5)
    assert_equal(error.limit, 5)
    assert_equal(
        store.load("t").value().levels[0].frozen_state,
        '{"n":3,"trail":["A","B","A","B","A"]}',
    )


def test_resuming_a_hop_limit_checkpoint_trips_again() raises:
    var graph = endless_loop(False)
    var store = InMemoryCheckpointStore()
    _ = graph.run("t", Job(), store)

    var result = graph.resume("t", HumanSignal(), store)

    ref error = result.error.value()
    assert_equal(error.kind, HOP_LIMIT_EXCEEDED)
    assert_equal((error.node, error.hops, error.limit), ("B", 5, 5))
    var latest = store.load("t").value().copy()
    assert_equal(latest.levels[0].metadata.value()["error_kind"], "hop_limit")
    assert_false(Bool(latest.levels[0].resumed_at))
    # No node ran: the state is the one the limit stopped.
    assert_equal(
        latest.levels[0].frozen_state, '{"n":3,"trail":["A","B","A","B","A"]}'
    )


# Decisions, and the shared `decision-failed.json` fixture.


struct MaybePlan(Copyable, Defaultable, JsonField):
    """Rust's `Option<Plan>`, where `Plan` is `{ steps: Vec<String> }`. Mojo's state writer
    takes an `Optional` of a plain type only, so this writes and reads itself.
    """

    var steps: Optional[List[String]]

    def __init__(out self):
        self.steps = None

    def __init__(out self, var steps: List[String]):
        self.steps = steps^

    def write_json(self, mut out: String) raises:
        if not self.steps:
            out += "null"
            return
        out += '{"steps":['
        ref steps = self.steps.value()
        for i in range(len(steps)):
            if i > 0:
                out += ","
            out += json_string(steps[i])
        out += "]}"

    def read_json(mut self, doc: JsonDocument, node: Int) raises:
        if doc.is_null(node):
            self.steps = None
            return
        var steps = List[String]()
        var array = doc.get(node, "steps")
        for i in range(doc.len(array)):
            steps.append(doc.string(doc.item(array, i)))
        self.steps = steps^


@fieldwise_init
struct Remediation(Copyable, Defaultable):
    """The fixture's `frozen_state` has exactly these fields."""

    var plan: MaybePlan
    var replicas: Int
    var outcome: Optional[String]

    def __init__(out self):
        self = Self(MaybePlan(), 0, None)


def plan(var s: Remediation) -> Remediation:
    s.plan = MaybePlan(["drain", "restart"])
    s.replicas = 2
    return s^


def approve_step(var s: Remediation) -> Remediation:
    return s^


def apply_fails(var s: Remediation) raises -> Remediation:
    raise Error("cluster unreachable")


def apply(var s: Remediation, ctx: NodeContext) -> Remediation:
    var decision = ctx.decision()
    s.outcome = "applied, approved by " + (
        decision.value().reviewer if decision else String()
    )
    return s^


def remediate(
    apply_step: StateGraph[Remediation].Handler,
) raises -> CompiledGraph[Remediation]:
    """`Plan` -> `Approve` (a boundary) -> `Apply`."""
    var graph = remediate_without_apply()
    graph.add_node("Apply", apply_step)
    return graph.compile()


def remediate(
    apply_step: StateGraph[Remediation].ContextHandler,
) raises -> CompiledGraph[Remediation]:
    """`remediate`, with an `Apply` that reads its context."""
    var graph = remediate_without_apply()
    graph.add_node("Apply", apply_step)
    return graph.compile()


def remediate_without_apply() -> StateGraph[Remediation]:
    var graph = StateGraph[Remediation]()
    graph.add_node("Plan", plan)
    graph.add_node("Approve", approve_step)
    graph.add_edge("Plan", "Approve")
    graph.add_edge("Approve", "Apply")
    graph.add_interrupt_boundary("Approve")
    return graph^


def approve_with_edits() -> HumanSignal:
    return (
        HumanSignal.approve("alice@acme.io")
        .with_override("replicas", 3)
        .with_json_override("plan", '{ "steps": ["drain", "rollback"] }')
    )


comptime DECISION_FAILED = (
    "schema/fixtures/checkpoint-lifecycle/decision-failed.json"
)


def without_timestamps(var checkpoint: Checkpoint) -> String:
    """The checkpoint as JSON, with its `created_at` and `decided_at` blanked: a live run sets
    them to now."""
    for ref level in checkpoint.levels:
        level.created_at = String()
        if level.decision:
            level.decision.value().decided_at = String()
    return checkpoint_to_json(checkpoint)


def test_failing_after_an_approval_matches_the_shared_decision_failed_fixture() raises:
    var graph = remediate(apply_fails)
    var store = InMemoryCheckpointStore()
    assert_true(
        graph.run("thread_decision_demo", Remediation(), store).is_interrupted()
    )

    var result = graph.resume(
        "thread_decision_demo", approve_with_edits(), store
    )

    assert_equal(result.error.value().kind, NODE_FAILED)
    var latest = store.load("thread_decision_demo").value().copy()
    assert_equal(
        without_timestamps(latest.copy()),
        without_timestamps(read_checkpoint(DECISION_FAILED)),
    )
    # The decision was made when the resume stamped the checkpoint it answered.
    var log = store.log("thread_decision_demo")
    assert_equal(
        latest.levels[0].decision.value().decided_at,
        log[1].levels[0].resumed_at.value(),
    )


def test_resuming_the_shared_decision_failed_fixture_keeps_the_approver() raises:
    var store = InMemoryCheckpointStore()
    store.save(read_checkpoint(DECISION_FAILED))

    # Fails again: the new failed checkpoint still carries alice's decision, not bob's.
    var result = remediate(apply_fails).resume(
        "thread_decision_demo", HumanSignal.approve("bob@ops"), store
    )

    assert_equal(result.error.value().kind, NODE_FAILED)
    var latest = store.load("thread_decision_demo").value().copy()
    ref decision = latest.levels[0].decision.value()
    assert_equal(decision.reviewer, "alice@acme.io")
    assert_equal(decision.decided_at, "2026-10-04T00:00:00Z")
    assert_equal(
        latest.levels[0].schema_version, DECISION_CHECKPOINT_SCHEMA_VERSION
    )

    # And with Apply working, the state the fixture froze completes.
    var other = InMemoryCheckpointStore()
    other.save(read_checkpoint(DECISION_FAILED))
    var completed = remediate(apply).resume(
        "thread_decision_demo", HumanSignal.approve("bob@ops"), other
    )
    ref state = completed.state.value()
    assert_equal(state.replicas, 3)
    assert_equal(" ".join(state.plan.steps.value()), "drain rollback")
    # Apply read the approver from its context: alice, from the fixture, not bob.
    assert_equal(state.outcome.value(), "applied, approved by alice@acme.io")


@fieldwise_init
struct Review(Copyable, Defaultable):
    var trail: List[String]
    var fail_at_end: Bool

    def __init__(out self):
        self = Self(List[String](), False)


def first(var s: Review) -> Review:
    s.trail.append("first")
    return s^


def second(var s: Review) -> Review:
    s.trail.append("second")
    return s^


def end(var s: Review) raises -> Review:
    if s.fail_at_end:
        raise Error("end failed")
    s.trail.append("end")
    return s^


def test_answering_a_second_boundary_replaces_the_decision() raises:
    var graph = StateGraph[Review]()
    graph.add_node("First", first)
    graph.add_node("Second", second)
    graph.add_node("End", end)
    graph.add_edge("First", "Second")
    graph.add_edge("Second", "End")
    graph.add_interrupt_boundary("First")
    graph.add_interrupt_boundary("Second")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()

    _ = compiled.run("t", Review(), store)
    assert_false(Bool(store.load("t").value().levels[0].decision))

    _ = compiled.resume("t", HumanSignal.approve("alice"), store)
    var at_second = store.load("t").value().copy()
    assert_equal(at_second.levels[0].suspended_node.value(), "Second")
    assert_equal(
        at_second.levels[0].schema_version, DECISION_CHECKPOINT_SCHEMA_VERSION
    )
    ref answered = at_second.levels[0].decision.value()
    assert_equal(answered.boundary, "First")
    assert_true(answered.is_approved)
    assert_equal(answered.reviewer, "alice")
    assert_equal(answered.overrides, "{}")

    var result = compiled.resume(
        "t", HumanSignal.reject("bob").with_override("fail_at_end", True), store
    )

    assert_equal(result.error.value().kind, NODE_FAILED)
    ref replaced = store.load("t").value().levels[0].decision.value()
    assert_equal(replaced.boundary, "Second")
    assert_false(replaced.is_approved)
    assert_equal(replaced.reviewer, "bob")
    assert_equal(replaced.overrides, '{"fail_at_end":true}')


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
