"""Ending a thread where it stands (`design/28-Ending-A-Thread.md`, SG-34), as Rust's engine does.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/end_thread.rs`, with the
shared fixtures `checkpoint-lifecycle/ended.json` and `nested-ended.json`; the identity checks in
`tests/graph_identity.rs`; and the running thread in `tests/durable_execution.rs`, here without a
lease.

What this engine can't do yet isn't ported: an observer, so an end isn't watched; subgraphs, so a
nested thread is the shared `nested.json` checkpoint, saved by hand; cancellation, so a cancelled
thread is the shared `cancelled.json`; durable runs, so a running thread is `running.json`; and
streaming resumes. A caller key is put in the stored checkpoint by hand here; an end with run
options of its own is in `tests/test_run_options.mojo`. Rust's tests count handler calls through
captured counters; a Mojo handler can't capture, so these check that nothing was written after the
end instead.
"""

from std.collections import Dict
from std.ffi import external_call
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_true,
)

from strata import (
    CANCEL_ENDED,
    ENDED_CHECKPOINT_SCHEMA_VERSION,
    EXECUTION_ABORTED,
    GRAPH_CHECKPOINT_SCHEMA_VERSION,
    STATUS_ENDED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    STORE,
    THREAD_ENDED,
    THREAD_INTERRUPTED,
    Checkpoint,
    CheckpointStore,
    CompileOptions,
    CompiledGraph,
    GraphExecutionResult,
    GraphIdentity,
    HumanSignal,
    InMemoryCheckpointStore,
    LatestCheckpoint,
    NodeError,
    SqliteCheckpointStore,
    StateGraph,
    ThreadEnd,
    ThreadQuery,
    checkpoint_to_json,
    read_checkpoint,
)

comptime LIFECYCLE = "schema/fixtures/checkpoint-lifecycle/"


# --- Stores ---


struct Interloper(CheckpointStore):
    """An in-memory store that lets another writer in just before the first conditional save:
    what a resume or an end racing this one looks like."""

    var inner: InMemoryCheckpointStore
    var sneak_in: Optional[Checkpoint]

    def __init__(
        out self, var inner: InMemoryCheckpointStore, var sneak_in: Checkpoint
    ):
        self.inner = inner^
        self.sneak_in = sneak_in^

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
        if self.sneak_in:
            var other = self.sneak_in.take()
            self.inner.save(other^)
        return self.inner.save_if_latest(checkpoint^, expected_sequence)


struct Restless(CheckpointStore):
    """An in-memory store whose thread changes just before each conditional save, up to
    `interruptions` times: another writer gets there first each time. It counts the
    conditional saves tried."""

    var inner: InMemoryCheckpointStore
    var interruptions: Int
    var tries: Int

    def __init__(
        out self, var inner: InMemoryCheckpointStore, interruptions: Int
    ):
        self.inner = inner^
        self.interruptions = interruptions
        self.tries = 0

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
        self.tries += 1
        if self.interruptions > 0:
            self.interruptions -= 1
            # The other writer saves the thread again, as it stands.
            var thread_id = checkpoint.levels[0].thread_id
            self.inner.save(self.inner.load(thread_id).value().copy())
        return self.inner.save_if_latest(checkpoint^, expected_sequence)


struct PlainStore(CheckpointStore):
    """Only `save` and `load`, keeping each thread's latest checkpoint: the trait's defaults
    supply the rest."""

    var latest: Dict[String, Checkpoint]

    def __init__(out self):
        self.latest = Dict[String, Checkpoint]()

    def save(mut self, var checkpoint: Checkpoint) raises:
        var thread_id = checkpoint.levels[0].thread_id
        self.latest[thread_id] = checkpoint^

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        if thread_id not in self.latest:
            return None
        return self.latest[thread_id].copy()


struct UnreadableStore(CheckpointStore):
    def __init__(out self):
        pass

    def save(mut self, var checkpoint: Checkpoint) raises:
        pass

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        raise Error("the database is down")


# --- Graphs ---


@fieldwise_init
struct WireTransfer(Copyable, Defaultable):
    var invoice_generated: Bool
    var amount: Float64
    var currency: String
    var approved_by: Optional[String]
    var is_completed: Bool

    def __init__(out self):
        self = Self(False, 0.0, String(), None, False)


def wire_transfer() -> WireTransfer:
    return WireTransfer(False, 4200.5, "USD", None, False)


def prepare(var s: WireTransfer) -> WireTransfer:
    s.invoice_generated = True
    return s^


def execute(var s: WireTransfer) -> WireTransfer:
    s.is_completed = True
    return s^


def unchanged(var s: WireTransfer) -> WireTransfer:
    return s^


def gateway_refused(var s: WireTransfer) raises NodeError -> WireTransfer:
    raise NodeError.fatal("gateway refused")


def wire_transfer_graph(
    options: CompileOptions = CompileOptions(),
) raises -> CompiledGraph[WireTransfer]:
    """`frozen.json`'s graph: `PrepareWireTransfer` (a boundary) -> `ExecuteWireTransfer`.
    """
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_interrupt_boundary("PrepareWireTransfer")
    graph.add_node("ExecuteWireTransfer", execute)
    graph.add_edge("PrepareWireTransfer", "ExecuteWireTransfer")
    return graph.compile_with(options)


def failing_apply_graph() raises -> CompiledGraph[WireTransfer]:
    """`Approve` (a boundary) -> `Apply`, which fails fatally."""
    var graph = StateGraph[WireTransfer]()
    graph.add_node("Approve", unchanged)
    graph.add_interrupt_boundary("Approve")
    graph.add_fallible_node("Apply", gateway_refused)
    graph.add_edge("Approve", "Apply")
    return graph.compile()


@fieldwise_init
struct Order(Copyable, Defaultable):
    """`nested.json`'s outer state."""

    var amount: Int
    var log: List[String]
    var approved_by: Optional[String]

    def __init__(out self):
        self = Self(0, List[String](), None)


def same_order(var order: Order) -> Order:
    return order^


def order_graph() raises -> CompiledGraph[Order]:
    """`nested.json`'s outer graph, `Prepare` -> `Work` -> `Finish`. `Work` is a subgraph in
    Rust's; this engine has none to run, and an end never runs it."""
    var graph = StateGraph[Order]()
    graph.add_node("Prepare", same_order)
    graph.add_node("Work", same_order)
    graph.add_node("Finish", same_order)
    graph.add_edge("Prepare", "Work")
    graph.add_edge("Work", "Finish")
    return graph.compile()


@fieldwise_init
struct Payment(Copyable, Defaultable):
    """`cancelled.json`'s state."""

    var prepared: Bool
    var charged: Bool
    var notes: List[String]

    def __init__(out self):
        self = Self(False, False, List[String]())


def same_payment(var s: Payment) -> Payment:
    return s^


def payment_graph() raises -> CompiledGraph[Payment]:
    """`cancelled.json`'s graph: `Prepare` -> `Charge`."""
    var graph = StateGraph[Payment]()
    graph.add_node("Prepare", same_payment)
    graph.add_node("Charge", same_payment)
    graph.add_edge("Prepare", "Charge")
    return graph.compile()


@fieldwise_init
struct Line(Copyable, Defaultable):
    """`running.json`'s state."""

    var trail: String
    var approved: Bool
    var limit: Int

    def __init__(out self):
        self = Self(String(), False, 0)


def same_line(var s: Line) -> Line:
    return s^


def line_graph() raises -> CompiledGraph[Line]:
    """`running.json`'s graph: `A` -> `B` -> `C`."""
    var graph = StateGraph[Line]()
    graph.add_node("A", same_line)
    graph.add_node("B", same_line)
    graph.add_node("C", same_line)
    graph.add_edge("A", "B")
    graph.add_edge("B", "C")
    return graph.compile()


# --- Helpers ---


def fixture(name: String, thread_id: String) raises -> Checkpoint:
    """A shared lifecycle fixture, as thread `thread_id`."""
    var checkpoint = read_checkpoint(LIFECYCLE + name)
    checkpoint.levels[0].thread_id = thread_id
    return checkpoint^


def without_created_at(var checkpoint: Checkpoint) -> String:
    """The checkpoint as JSON, with every level's `created_at` blanked: a fixture's is fixed, a
    live end's the real time."""
    for ref level in checkpoint.levels:
        level.created_at = String()
    return checkpoint_to_json(checkpoint)


def latest(
    store: InMemoryCheckpointStore, thread_id: String
) raises -> Checkpoint:
    return store.load(thread_id).value().copy()


def log_json(
    store: InMemoryCheckpointStore, thread_id: String
) raises -> String:
    """The thread's whole log as JSON, to check that nothing was written."""
    var out = String()
    for checkpoint in store.log(thread_id):
        out += checkpoint_to_json(checkpoint) + "\n"
    return out^


def metadata_json(checkpoint: Checkpoint) -> String:
    """The outermost level's metadata as sorted JSON, or `null`."""
    ref metadata = checkpoint.levels[0].metadata
    if not metadata:
        return "null"
    var keys = List[String]()
    for key in metadata.value().keys():
        keys.append(key)
    sort(keys)
    var out = String("{")
    for i in range(len(keys)):
        if i > 0:
            out += ","
        out += keys[i] + "=" + metadata.value().get(keys[i], String())
    return out + "}"


def ended[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> String:
    """An ended result as `node [stopped/at]`; fails on anything else."""
    if result.is_failed():
        raise Error(
            "expected an ended thread, got: " + String(result.error.value())
        )
    assert_true(result.is_cancelled(), "expected an ended thread")
    assert_false(result.is_completed())
    assert_false(result.is_interrupted())
    assert_true(Bool(result.state))
    ref cancellation = result.cancellation.value()
    assert_equal(cancellation.reason, CANCEL_ENDED)
    var path = String()
    for i in range(len(cancellation.stopped_at)):
        if i > 0:
            path += "/"
        path += cancellation.stopped_at[i]
    return cancellation.node + " [" + path + "]"


def refused[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> String:
    assert_true(result.is_failed(), "expected a refusal")
    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    return result.error.value().message


def frozen_wire_transfer(
    thread_id: String, mut store: InMemoryCheckpointStore
) raises -> CompiledGraph[WireTransfer]:
    var graph = wire_transfer_graph()
    assert_true(graph.run(thread_id, wire_transfer(), store).is_interrupted())
    return graph^


def with_tenant(var checkpoint: Checkpoint) -> Checkpoint:
    """`checkpoint` with the caller key `tenant` at its outermost level, as a run with that
    metadata writes it."""
    var metadata = (
        checkpoint.levels[0].metadata.copy().or_else(Dict[String, String]())
    )
    metadata["tenant"] = "acme"
    checkpoint.levels[0].metadata = metadata^
    return checkpoint^


# --- Ending ---


def test_ending_an_interrupted_thread_writes_an_ended_checkpoint_where_it_stood() raises:
    var store = InMemoryCheckpointStore()
    var graph = wire_transfer_graph()
    _ = graph.run("t", wire_transfer(), store)
    # A caller key on the frozen checkpoint, as Rust's run with metadata leaves it.
    var frozen = with_tenant(latest(store, "t"))
    store = InMemoryCheckpointStore()
    store.save(frozen^)

    var result = graph.end_with("t", ThreadEnd.by("oncall"), store)

    assert_equal(ended(result), "PrepareWireTransfer [PrepareWireTransfer]")
    assert_equal(result.cancellation.value().thread_id, "t")
    assert_true(result.state.value().invoice_generated)
    var checkpoint = latest(store, "t")
    ref level = checkpoint.levels[0]
    assert_equal(level.status, STATUS_ENDED)
    assert_equal(level.schema_version, ENDED_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(level.suspended_node.value(), "PrepareWireTransfer")
    assert_false(Bool(level.next_node))
    assert_false(Bool(level.resumed_at))
    # The stored caller keys, and the end's own.
    assert_equal(
        metadata_json(checkpoint),
        "{strata.end_reason=requested,strata.ended_by=oncall,tenant=acme}",
    )
    assert_equal(len(store.log("t")), 2)


def test_ending_matches_the_shared_ended_fixture() raises:
    var store = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("thread_ended_demo", store)

    _ = ended(
        graph.end_with("thread_ended_demo", ThreadEnd.by("oncall"), store)
    )

    assert_equal(
        without_created_at(latest(store, "thread_ended_demo")),
        without_created_at(read_checkpoint(LIFECYCLE + "ended.json")),
    )


def test_ending_a_nested_wait_ends_every_level_and_matches_the_shared_fixture() raises:
    var store = InMemoryCheckpointStore()
    store.save(with_tenant(fixture("nested.json", "thread_nested_ended_demo")))

    var result = order_graph().end("thread_nested_ended_demo", store)

    assert_equal(ended(result), "Work [Work/Approve]")
    assert_equal(len(result.state.value().log), 1)
    assert_equal(result.state.value().log[0], "prepared")
    var checkpoint = latest(store, "thread_nested_ended_demo")
    ref child = checkpoint.levels[1]
    assert_equal(child.status, STATUS_ENDED)
    assert_false(Bool(child.next_node))
    assert_equal(
        without_created_at(checkpoint^),
        without_created_at(read_checkpoint(LIFECYCLE + "nested-ended.json")),
    )


def test_ending_a_failed_thread_keeps_the_decision_and_drops_the_failure_keys() raises:
    var store = InMemoryCheckpointStore()
    var graph = failing_apply_graph()
    _ = graph.run("t", wire_transfer(), store)
    assert_true(
        graph.resume("t", HumanSignal.approve("alice"), store).is_failed()
    )
    var failed = latest(store, "t")
    assert_equal(failed.levels[0].status, STATUS_FAILED)

    assert_equal(ended(graph.end("t", store)), "Apply [Apply]")

    var checkpoint = latest(store, "t")
    ref level = checkpoint.levels[0]
    assert_equal(level.status, STATUS_ENDED)
    assert_true(Bool(level.decision), "the decision was dropped")
    assert_equal(level.decision.value().reviewer, "alice")
    assert_equal(
        level.decision.value().decided_at,
        failed.levels[0].decision.value().decided_at,
    )
    assert_equal(metadata_json(checkpoint), "{strata.end_reason=requested}")


def test_ending_a_cancelled_thread_drops_the_cancel_reason() raises:
    var store = InMemoryCheckpointStore()
    store.save(fixture("cancelled.json", "t"))

    assert_equal(ended(payment_graph().end("t", store)), "Charge [Charge]")

    var checkpoint = latest(store, "t")
    assert_equal(checkpoint.levels[0].status, STATUS_ENDED)
    assert_equal(metadata_json(checkpoint), "{strata.end_reason=requested}")


def test_ending_an_ended_thread_returns_the_same_result_and_writes_nothing() raises:
    var store = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", store)
    var first = ended(graph.end_with("t", ThreadEnd.by("oncall"), store))
    var log = log_json(store, "t")

    var second = graph.end_with("t", ThreadEnd.by("someone-else"), store)

    assert_equal(ended(second), first)
    assert_true(second.state.value().invoice_generated)
    assert_equal(log_json(store, "t"), log)
    # The first end's name stands.
    assert_equal(
        latest(store, "t").levels[0].metadata.value()[ThreadEnd.ENDED_BY_KEY],
        "oncall",
    )


def test_a_running_thread_is_ended_at_the_node_that_was_to_run() raises:
    var store = InMemoryCheckpointStore()
    store.save(fixture("running.json", "t"))

    var result = line_graph().end("t", store)

    # It stood at the node that was to run.
    assert_equal(ended(result), "B [B]")
    assert_equal(result.state.value().trail, "A")
    var checkpoint = latest(store, "t")
    ref level = checkpoint.levels[0]
    assert_equal(level.status, STATUS_ENDED)
    assert_equal(level.suspended_node.value(), "B")
    assert_false(Bool(level.next_node))
    assert_equal(level.schema_version, ENDED_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(metadata_json(checkpoint), "{strata.end_reason=requested}")

    # Nested, every level stands at its own next node.
    store.save(fixture("nested-running.json", "n"))
    assert_equal(ended(line_graph().end("n", store)), "Work [Work/Y]")
    assert_equal(latest(store, "n").levels[1].status, STATUS_ENDED)


@fieldwise_init
struct Deploy(Copyable, Defaultable):
    """`waiting-event.json`'s state."""

    var release: String
    var started: Bool
    var finished: Bool
    var outcome: Optional[String]
    var rolled_back: Bool
    var verified: Bool

    def __init__(out self):
        self = Self(String(), False, False, None, False, False)


def same_deploy(var s: Deploy) -> Deploy:
    return s^


def test_a_thread_waiting_for_an_event_is_ended_and_never_wakes() raises:
    var store = InMemoryCheckpointStore()
    store.save(fixture("waiting-event.json", "t"))
    var graph = StateGraph[Deploy]()
    graph.add_node("Deploying", same_deploy)
    graph.add_node("Verify", same_deploy)
    graph.add_edge("Deploying", "Verify")

    # A human's answer can't resume it, but it can be ended.
    assert_equal(
        ended(graph.compile().end("t", store)), "Deploying [Deploying]"
    )

    ref level = latest(store, "t").levels[0]
    assert_equal(level.status, STATUS_ENDED)
    assert_false(Bool(level.wait))
    assert_equal(level.schema_version, ENDED_CHECKPOINT_SCHEMA_VERSION)


# --- Resuming an ended thread ---


def test_a_resume_of_an_ended_thread_is_refused_and_writes_nothing() raises:
    var store = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", store)
    _ = ended(graph.end("t", store))
    var log = log_json(store, "t")

    var message = refused(
        graph.resume("t", HumanSignal.approve("alice"), store)
    )

    assert_equal(
        message, "thread 't' was ended: an ended thread can't be resumed"
    )
    assert_equal(log_json(store, "t"), log)


def test_a_resume_of_an_ended_nested_thread_is_refused() raises:
    var store = InMemoryCheckpointStore()
    store.save(fixture("nested.json", "t"))
    var graph = order_graph()
    _ = ended(graph.end("t", store))

    assert_equal(
        refused(graph.resume("t", HumanSignal.approve("alice"), store)),
        "thread 't' was ended: an ended thread can't be resumed",
    )


# --- Refusals ---


def test_an_unknown_thread_is_refused() raises:
    var store = InMemoryCheckpointStore()
    assert_equal(
        refused(order_graph().end("nobody", store)),
        "no checkpoint found for thread 'nobody'",
    )


def test_a_resumed_thread_is_refused_and_nothing_is_written() raises:
    var store = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", store)
    var stamp = latest(store, "t")
    stamp.levels[0].resumed_at = String("2026-10-06T01:00:00Z")
    store.save(stamp^)
    var log = log_json(store, "t")

    assert_equal(
        refused(graph.end("t", store)),
        (
            "thread 't' was resumed at 2026-10-06T01:00:00Z and may still be"
            " running: only a waiting, failed or cancelled thread can be ended"
        ),
    )
    assert_equal(log_json(store, "t"), log)


def test_a_completed_thread_is_refused_and_nothing_is_written() raises:
    var store = InMemoryCheckpointStore()
    store.save(fixture("completed.json", "t"))

    assert_equal(
        refused(wire_transfer_graph().end("t", store)),
        (
            "thread 't' has completed: only a waiting, failed or cancelled"
            " thread can be ended"
        ),
    )
    assert_equal(len(store.log("t")), 1)


def test_a_version_this_build_does_not_read_is_refused() raises:
    var store = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", store)
    var newer = latest(store, "t")
    newer.levels[0].schema_version = "2.0.0"
    store.save(newer^)

    assert_equal(
        refused(graph.end("t", store)),
        "checkpoint for thread 't' has unsupported schema_version '2.0.0'",
    )
    assert_equal(len(store.log("t")), 2)


def test_a_state_that_does_not_read_back_is_refused() raises:
    var store = InMemoryCheckpointStore()
    _ = frozen_wire_transfer("t", store)

    var message = refused(payment_graph().end("t", store))

    assert_true(
        message.startswith("failed to rehydrate state for thread 't': "),
        message,
    )
    assert_equal(len(store.log("t")), 1)


def test_a_store_that_fails_to_load_fails_the_end_with_its_message() raises:
    var store = UnreadableStore()

    var result = wire_transfer_graph().end("t", store)

    assert_equal(result.error.value().kind, STORE)
    assert_equal(String(result.error.value()), "the database is down")


# --- Graph identity ---


def named(id: String, version: Optional[String]) -> CompileOptions:
    var options = CompileOptions().with_graph_id(id)
    if version:
        options = options^.with_graph_version(version.value())
    return options^


def test_an_ended_thread_keeps_the_identity_of_the_graph_that_wrote_it() raises:
    var store = InMemoryCheckpointStore()
    var graph = wire_transfer_graph(named("wire-transfer", String("2")))
    _ = graph.run("t", wire_transfer(), store)

    _ = ended(graph.end("t", store))

    ref level = latest(store, "t").levels[0]
    assert_equal(level.status, STATUS_ENDED)
    assert_equal(level.schema_version, GRAPH_CHECKPOINT_SCHEMA_VERSION)
    assert_equal(
        level.graph.value(), GraphIdentity("wire-transfer", String("2"))
    )


def test_another_graphs_thread_is_refused_and_its_own_graph_ends_it() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("2"))).run(
        "t", wire_transfer(), store
    )

    assert_equal(
        refused(
            wire_transfer_graph(named("payroll", String("2"))).end("t", store)
        ),
        (
            "thread 't' was written by graph 'wire-transfer' version 2, not"
            " 'payroll' version 2"
        ),
    )
    assert_equal(len(store.log("t")), 1)
    _ = ended(
        wire_transfer_graph(named("wire-transfer", String("2"))).end("t", store)
    )


def take_all(var checkpoint: Checkpoint) -> Optional[Checkpoint]:
    return checkpoint^


def test_another_versions_thread_is_ended_through_the_migration() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("1"))).run(
        "t", wire_transfer(), store
    )
    var v2 = wire_transfer_graph(named("wire-transfer", String("2")))
    assert_equal(
        refused(v2.end("t", store)),
        (
            "thread 't' was written by graph 'wire-transfer' version 1, not"
            " version 2, and this graph has no migration"
        ),
    )

    var migrating = wire_transfer_graph(
        named("wire-transfer", String("2")).with_migration(take_all)
    )
    _ = ended(migrating.end("t", store))

    # Ended as the new version takes it.
    ref level = latest(store, "t").levels[0]
    assert_equal(
        level.graph.value(), GraphIdentity("wire-transfer", String("2"))
    )


# --- Races ---


def test_an_end_that_loses_to_a_resume_is_refused() raises:
    var log = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", log)
    var stamp = latest(log, "t")
    stamp.levels[0].resumed_at = String("2026-10-06T01:00:00Z")
    var expected = checkpoint_to_json(stamp)
    var store = Interloper(log^, stamp^)

    var message = refused(graph.end("t", store))

    assert_true("may still be running" in message, message)
    assert_equal(checkpoint_to_json(latest(store.inner, "t")), expected)


def test_an_end_that_loses_to_another_end_returns_its_result() raises:
    var log = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", log)
    # What the other end wrote.
    var other = InMemoryCheckpointStore()
    other.save(latest(log, "t"))
    _ = ended(graph.end_with("t", ThreadEnd.by("first"), other))
    var theirs = latest(other, "t")
    var expected = checkpoint_to_json(theirs)
    var store = Interloper(log^, theirs^)

    _ = ended(graph.end_with("t", ThreadEnd.by("second"), store))

    assert_equal(checkpoint_to_json(latest(store.inner, "t")), expected)
    assert_equal(len(store.inner.log("t")), 2)


def test_a_resume_that_loses_to_an_end_runs_nothing() raises:
    var log = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", log)
    var other = InMemoryCheckpointStore()
    other.save(latest(log, "t"))
    _ = ended(graph.end("t", other))
    var store = Interloper(log^, latest(other, "t"))

    var message = refused(
        graph.resume("t", HumanSignal.approve("alice"), store)
    )

    assert_true("changed before it could be resumed" in message, message)
    # The freeze and the other end's checkpoint: no stamp, and no node ran.
    assert_equal(len(store.inner.log("t")), 2)
    assert_equal(latest(store.inner, "t").levels[0].status, STATUS_ENDED)


def test_an_end_that_loses_three_races_in_a_row_gives_up_and_writes_nothing() raises:
    # STRATA-SPEC-006, section 11, rule 4: on a race the end loads again and tries again, up to
    # three times in all.
    var log = InMemoryCheckpointStore()
    var graph = frozen_wire_transfer("t", log)
    var store = Restless(log^, 3)

    assert_equal(
        refused(graph.end("t", store)),
        "thread 't' kept changing while it was being ended",
    )
    assert_equal(store.tries, 3)
    # The freeze and the other writer's three saves: nothing was ended.
    var written = store.inner.log("t")
    assert_equal(len(written), 4)
    for checkpoint in written:
        assert_equal(checkpoint.levels[0].status, STATUS_INTERRUPTED)

    # Two races lost, and the third try ends it.
    var again = InMemoryCheckpointStore()
    graph = frozen_wire_transfer("t", again)
    var calmer = Restless(again^, 2)

    _ = ended(graph.end("t", calmer))

    assert_equal(calmer.tries, 3)
    assert_equal(len(calmer.inner.log("t")), 4)
    assert_equal(latest(calmer.inner, "t").levels[0].status, STATUS_ENDED)


def test_a_store_without_the_conditional_save_still_ends_a_thread() raises:
    var store = PlainStore()
    var graph = wire_transfer_graph()
    _ = graph.run("t", wire_transfer(), store)

    _ = ended(graph.end("t", store))

    assert_equal(store.load("t").value().levels[0].status, STATUS_ENDED)


# --- Stores ---


def temp_db(name: String) raises -> String:
    """A fresh path for a test's file, with nothing left from an earlier run."""
    var path = String(
        "/tmp/strata-mojo-end-",
        external_call["getpid", Int32](),
        "-",
        name,
        ".sqlite",
    )
    _ = external_call["unlink", Int32](path.as_c_string_span().ptr())
    return path^


def test_the_sqlite_store_ends_a_thread_once_and_lists_it_as_ended() raises:
    var path = temp_db("ended")
    var store = SqliteCheckpointStore.open(path)
    var graph = wire_transfer_graph()
    _ = graph.run("t", wire_transfer(), store)
    _ = graph.run("u", wire_transfer(), store)

    _ = ended(graph.end_with("t", ThreadEnd.by("oncall"), store))
    _ = ended(graph.end("t", store))

    var log = store.get_log("t", None, 10)
    assert_equal(len(log.entries), 2)
    assert_equal(log.entries[1].checkpoint.levels[0].status, STATUS_ENDED)
    assert_equal(
        without_created_at(log.entries[1].checkpoint.copy()),
        without_created_at(fixture("ended.json", "t")),
    )
    var ended_threads = store.list_threads(
        ThreadQuery().with_states([THREAD_ENDED])
    )
    assert_equal(len(ended_threads.threads), 1)
    assert_equal(ended_threads.threads[0].thread_id, "t")
    var waiting = store.list_threads(
        ThreadQuery().with_states([THREAD_INTERRUPTED])
    )
    assert_equal(len(waiting.threads), 1)
    assert_equal(waiting.threads[0].thread_id, "u")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
