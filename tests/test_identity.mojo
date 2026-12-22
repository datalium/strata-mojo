"""Which graph wrote a thread (`design/31-Graph-Identity.md`, SG-13), as Rust's engine does it.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/graph_identity.rs`, with
its shared fixtures `checkpoint-lifecycle/identified.json` and `graph-export/identity.json`.

What this engine can't do yet isn't ported: subgraphs (the nested fixture, a nested level checked
and migrated by its child's graph), cancellation, event signals and the wake driver, run events,
and Rust's `check_shape`. Ending a thread checks its graph too: those tests are in
`tests/test_end.mojo`. Rust's migration records what it saw through a captured list; a Mojo 1.2
function can't capture, so the migrations here leave what they saw in the checkpoint they return.
"""

from std.collections import Dict
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from strata import (
    BOUNDARY_GRAPH_SCHEMA_VERSION,
    EXECUTION_ABORTED,
    GRAPH_CHECKPOINT_SCHEMA_VERSION,
    GRAPH_SCHEMA_VERSION,
    HOP_LIMIT_EXCEEDED,
    IDENTITY_GRAPH_SCHEMA_VERSION,
    NODE_FAILED,
    SCHEMA_VERSION,
    STATUS_FAILED,
    Checkpoint,
    CheckpointLevel,
    CheckpointStore,
    CompileOptions,
    CompiledGraph,
    GraphExecutionResult,
    GraphIdentity,
    HumanSignal,
    InMemoryCheckpointStore,
    NodeError,
    StateGraph,
    ThreadQuery,
    checkpoint_to_json,
    definition_to_json,
    json_equal,
    parse_json,
    read_checkpoint,
    read_graph_definition,
    read_json_file,
)
from strata.signal import _apply_overrides

comptime LIFECYCLE = "schema/fixtures/checkpoint-lifecycle/"
comptime IDENTITY_EXPORT = "schema/fixtures/graph-export/identity.json"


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


# --- Graphs ---


def named(id: String, version: Optional[String]) -> CompileOptions:
    var options = CompileOptions().with_graph_id(id)
    if version:
        options = options^.with_graph_version(version.value())
    return options^


def prepare(var s: WireTransfer) -> WireTransfer:
    s.invoice_generated = True
    return s^


def execute(var s: WireTransfer) -> WireTransfer:
    s.is_completed = True
    return s^


def send(var s: WireTransfer) -> WireTransfer:
    s.is_completed = True
    s.approved_by = s.approved_by.or_else(String()) + " via Send"
    return s^


def unchanged(var s: WireTransfer) -> WireTransfer:
    return s^


def gateway_refused(var s: WireTransfer) raises NodeError -> WireTransfer:
    raise NodeError.fatal("gateway refused")


def wire_transfer_graph(
    options: CompileOptions,
) raises -> CompiledGraph[WireTransfer]:
    """`frozen.json`'s graph: `PrepareWireTransfer` (a boundary) -> `ExecuteWireTransfer`.
    """
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_interrupt_boundary("PrepareWireTransfer")
    graph.add_node("ExecuteWireTransfer", execute)
    graph.add_edge("PrepareWireTransfer", "ExecuteWireTransfer")
    return graph.compile_with(options)


def renamed_wire_transfer_graph(
    options: CompileOptions,
) raises -> CompiledGraph[WireTransfer]:
    """Version 2 of the wire transfer, whose last node is called `Send`."""
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_interrupt_boundary("PrepareWireTransfer")
    graph.add_node("Send", send)
    graph.add_edge("PrepareWireTransfer", "Send")
    return graph.compile_with(options)


def failing_apply_graph(
    options: CompileOptions,
) raises -> CompiledGraph[WireTransfer]:
    """`Approve` (a boundary) -> `Apply`, which fails fatally."""
    var graph = StateGraph[WireTransfer]()
    graph.add_node("Approve", unchanged)
    graph.add_interrupt_boundary("Approve")
    graph.add_fallible_node("Apply", gateway_refused)
    graph.add_edge("Approve", "Apply")
    return graph.compile_with(options)


# --- Migrations: each leaves what it saw in the checkpoint's metadata ---


def saw(var checkpoint: Checkpoint) raises -> Checkpoint:
    """`checkpoint`, noting the graph it was given under `saw` and adding one to `calls`.
    """
    ref level = checkpoint.levels[0]
    var metadata = level.metadata.copy().or_else(Dict[String, String]())
    metadata["saw"] = String(level.graph.value()) if level.graph else "none"
    metadata["calls"] = String(Int(metadata.get("calls", "0")) + 1)
    level.metadata = metadata^
    return checkpoint^


def to_version_2(var checkpoint: Checkpoint) raises -> Optional[Checkpoint]:
    """Takes version 1's thread: `ExecuteWireTransfer` is `Send` now, and the currency EUR.
    """
    checkpoint = saw(checkpoint^)
    ref level = checkpoint.levels[0]
    if not level.graph or not level.graph.value().version:
        return None
    if level.graph.value().version.value() != "1":
        return None
    if level.next_node and level.next_node.value() == "ExecuteWireTransfer":
        level.next_node = String("Send")
    var currency = List[Tuple[String, String]]()
    currency.append((String("currency"), String('"EUR"')))
    level.frozen_state = _apply_overrides(level.frozen_state, currency)
    level.thread_id = "ignored: the engine keeps the stored thread id"
    level.schema_version = (
        "ignored: the engine sets the version its content needs"
    )
    return checkpoint^


def refuse_all(var checkpoint: Checkpoint) -> Optional[Checkpoint]:
    return None


def take_all(var checkpoint: Checkpoint) -> Optional[Checkpoint]:
    return checkpoint^


def raise_on_it(var checkpoint: Checkpoint) raises -> Optional[Checkpoint]:
    raise Error("no route for Rollback")


# --- Helpers ---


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


def assert_graph(
    level: CheckpointLevel, id: String, version: Optional[String]
) raises:
    assert_true(Bool(level.graph), "the level has no graph")
    assert_equal(level.graph.value(), GraphIdentity(id, version))


def refused[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> String:
    assert_true(result.is_failed())
    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    return result.error.value().message


def approve() -> HumanSignal:
    return HumanSignal.approve("alice")


def without_created_at(var checkpoint: Checkpoint) -> String:
    for ref level in checkpoint.levels:
        level.created_at = String()
    return checkpoint_to_json(checkpoint)


# --- What is written ---


def test_a_named_graph_writes_its_identity_and_matches_the_shared_fixture() raises:
    var store = InMemoryCheckpointStore()
    var graph = wire_transfer_graph(named("wire-transfer", String("2")))

    _ = graph.run("thread_hitl_demo", wire_transfer(), store)

    var checkpoint = latest(store, "thread_hitl_demo")
    assert_graph(checkpoint.levels[0], "wire-transfer", String("2"))
    assert_equal(
        checkpoint.levels[0].schema_version, GRAPH_CHECKPOINT_SCHEMA_VERSION
    )
    assert_equal(
        without_created_at(checkpoint^),
        without_created_at(read_checkpoint(LIFECYCLE + "identified.json")),
    )
    assert_equal(
        graph.identity().value(), GraphIdentity("wire-transfer", String("2"))
    )


def test_failed_and_hop_limited_checkpoints_carry_it() raises:
    var store = InMemoryCheckpointStore()

    var failing = failing_apply_graph(named("payments", String("7")))
    _ = failing.run("failed", wire_transfer(), store)
    var failed = failing.resume("failed", approve(), store)
    assert_equal(failed.error.value().kind, NODE_FAILED)
    assert_equal(latest(store, "failed").levels[0].status, STATUS_FAILED)
    assert_graph(latest(store, "failed").levels[0], "payments", String("7"))

    var graph = StateGraph[WireTransfer]()
    graph.add_node("A", unchanged)
    graph.add_node("B", unchanged)
    graph.add_edge("A", "B")
    var limited = graph.compile_with(
        named("payments", String("7")).with_max_node_hops(1)
    )
    var result = limited.run("limited", wire_transfer(), store)
    assert_equal(result.error.value().kind, HOP_LIMIT_EXCEEDED)
    assert_graph(latest(store, "limited").levels[0], "payments", String("7"))


def test_an_unversioned_graph_writes_a_null_version() raises:
    var store = InMemoryCheckpointStore()

    _ = wire_transfer_graph(named("wire-transfer", None)).run(
        "t", wire_transfer(), store
    )

    var checkpoint = latest(store, "t")
    assert_graph(checkpoint.levels[0], "wire-transfer", None)
    assert_equal(
        checkpoint.levels[0].schema_version, GRAPH_CHECKPOINT_SCHEMA_VERSION
    )
    var wire = parse_json(checkpoint_to_json(checkpoint))
    var identity = wire.get(wire.root, "graph")
    assert_true(wire.is_null(wire.get(identity, "version")))


def test_an_unnamed_graph_writes_no_graph_and_keeps_its_version() raises:
    var store = InMemoryCheckpointStore()
    var graph = wire_transfer_graph(CompileOptions())

    _ = graph.run("thread_hitl_demo", wire_transfer(), store)

    var checkpoint = latest(store, "thread_hitl_demo")
    assert_false(Bool(graph.identity()))
    assert_false(Bool(checkpoint.levels[0].graph))
    assert_equal(checkpoint.levels[0].schema_version, SCHEMA_VERSION)
    var wire = parse_json(checkpoint_to_json(checkpoint))
    assert_true(wire.find(wire.root, "graph") < 0)


# --- Refusals ---


def test_a_resume_under_another_id_is_refused_and_writes_nothing() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("2"))).run(
        "t", wire_transfer(), store
    )
    var log = log_json(store, "t")

    var message = refused(
        wire_transfer_graph(named("payroll", String("2"))).resume(
            "t", approve(), store
        )
    )

    assert_equal(
        message,
        (
            "thread 't' was written by graph 'wire-transfer' version 2, not"
            " 'payroll' version 2"
        ),
    )
    assert_equal(log_json(store, "t"), log)

    # The right graph still resumes it.
    var resumed = wire_transfer_graph(
        named("wire-transfer", String("2"))
    ).resume("t", approve(), store)
    assert_true(resumed.is_completed())
    assert_true(resumed.state.value().is_completed)


def test_a_resume_under_another_version_without_a_migration_is_refused() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("2"))).run(
        "t", wire_transfer(), store
    )
    var log = log_json(store, "t")

    var message = refused(
        wire_transfer_graph(named("wire-transfer", String("3"))).resume(
            "t", approve(), store
        )
    )

    assert_equal(
        message,
        (
            "thread 't' was written by graph 'wire-transfer' version 2, not"
            " version 3, and this graph has no migration"
        ),
    )
    assert_equal(log_json(store, "t"), log)

    message = refused(
        wire_transfer_graph(named("wire-transfer", None)).resume(
            "t", approve(), store
        )
    )
    assert_equal(
        message,
        (
            "thread 't' was written by graph 'wire-transfer' version 2, not"
            " unversioned, and this graph has no migration"
        ),
    )
    assert_equal(log_json(store, "t"), log)


def test_an_unversioned_thread_is_refused_by_a_versioned_graph() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", None)).run(
        "t", wire_transfer(), store
    )

    assert_equal(
        refused(
            wire_transfer_graph(named("wire-transfer", String("1"))).resume(
                "t", approve(), store
            )
        ),
        (
            "thread 't' was written by graph 'wire-transfer' unversioned, not"
            " version 1, and this graph has no migration"
        ),
    )
    # An unversioned graph of that id takes it.
    assert_true(
        wire_transfer_graph(named("wire-transfer", None))
        .resume("t", approve(), store)
        .is_completed()
    )


def test_a_graph_without_an_identity_can_not_resume_a_named_thread() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("2"))).run(
        "t", wire_transfer(), store
    )
    var log = log_json(store, "t")

    var message = refused(
        wire_transfer_graph(CompileOptions()).resume("t", approve(), store)
    )

    assert_equal(
        message,
        (
            "thread 't' was written by graph 'wire-transfer' version 2, and"
            " this graph has no identity"
        ),
    )
    assert_equal(log_json(store, "t"), log)


def test_the_checks_before_identity_come_first() raises:
    """A resume refuses an already-resumed thread before it looks at the graph that wrote it,
    so that message is the same for any graph."""
    var store = InMemoryCheckpointStore()
    var graph = wire_transfer_graph(named("wire-transfer", String("2")))
    _ = graph.run("t", wire_transfer(), store)
    var stamped = latest(store, "t")
    stamped.levels[0].resumed_at = String("2026-09-16T00:00:01Z")
    store.save(stamped^)

    assert_equal(
        refused(
            wire_transfer_graph(named("payroll", String("2"))).resume(
                "t", approve(), store
            )
        ),
        "checkpoint for thread 't' was already resumed",
    )


# --- Migration ---


def test_a_migration_takes_another_versions_thread_and_the_stamp_records_the_new_identity() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("1"))).run(
        "t", wire_transfer(), store
    )
    var v2 = renamed_wire_transfer_graph(
        named("wire-transfer", String("2")).with_migration(to_version_2)
    )

    var result = v2.resume(
        "t", approve().with_override("approved_by", "alice"), store
    )

    assert_true(result.is_completed())
    ref state = result.state.value()
    assert_equal(state.currency, "EUR")
    assert_equal(state.approved_by.value(), "alice via Send")
    var log = store.log("t")
    assert_equal(len(log), 2)
    ref stamp = log[1].levels[0]
    # The migration saw the stored identity, once.
    assert_equal(stamp.metadata.value()["saw"], "'wire-transfer' version 1")
    assert_equal(stamp.metadata.value()["calls"], "1")
    assert_equal(stamp.thread_id, "t")
    assert_true(Bool(stamp.resumed_at))
    assert_equal(stamp.next_node.value(), "Send")
    assert_graph(stamp, "wire-transfer", String("2"))
    assert_equal(stamp.schema_version, GRAPH_CHECKPOINT_SCHEMA_VERSION)
    assert_graph(log[0].levels[0], "wire-transfer", String("1"))


def test_a_migration_that_refuses_leaves_the_thread_resumable() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("1"))).run(
        "t", wire_transfer(), store
    )
    var log = log_json(store, "t")

    var message = refused(
        wire_transfer_graph(
            named("wire-transfer", String("2")).with_migration(refuse_all)
        ).resume("t", approve(), store)
    )

    assert_equal(
        message,
        (
            "thread 't' was written by graph 'wire-transfer' version 1, not"
            " version 2, and this graph's migration refused it"
        ),
    )
    assert_equal(log_json(store, "t"), log)
    assert_true(
        wire_transfer_graph(named("wire-transfer", String("1")))
        .resume("t", approve(), store)
        .is_completed()
    )


def test_a_migration_that_raises_refuses_with_its_message() raises:
    """Mojo only: a migration may raise, which refuses the thread as returning None does, and
    says why."""
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("1"))).run(
        "t", wire_transfer(), store
    )
    var log = log_json(store, "t")

    assert_equal(
        refused(
            wire_transfer_graph(
                named("wire-transfer", String("2")).with_migration(raise_on_it)
            ).resume("t", approve(), store)
        ),
        (
            "thread 't' was written by graph 'wire-transfer' version 1, not"
            " version 2, and this graph's migration refused it: no route for"
            " Rollback"
        ),
    )
    assert_equal(log_json(store, "t"), log)


def test_a_migration_is_not_asked_about_its_own_version_or_an_unknown_thread() raises:
    var store = InMemoryCheckpointStore()
    var options = named("wire-transfer", String("2")).with_migration(refuse_all)
    _ = wire_transfer_graph(options).run("own", wire_transfer(), store)

    # A migration that refuses everything doesn't stop its own version's thread.
    assert_true(
        wire_transfer_graph(options)
        .resume("own", approve(), store)
        .is_completed()
    )
    var unknown = read_checkpoint(LIFECYCLE + "frozen.json")
    unknown.levels[0].thread_id = "unknown"
    store.save(unknown^)
    assert_true(
        wire_transfer_graph(options)
        .resume("unknown", approve(), store)
        .is_completed()
    )


def test_an_unknown_thread_resumes_under_a_named_graph_which_then_writes_its_identity() raises:
    var store = InMemoryCheckpointStore()

    # frozen.json predates identities: 1.0.0, no graph.
    var unknown = read_checkpoint(LIFECYCLE + "frozen.json")
    assert_false(Bool(unknown.levels[0].graph))
    var thread_id = unknown.levels[0].thread_id
    store.save(unknown.copy())
    var resumed = wire_transfer_graph(
        named("wire-transfer", String("2"))
    ).resume(thread_id, approve(), store)
    assert_true(resumed.is_completed())
    assert_true(resumed.state.value().is_completed)

    # A failure after an unknown checkpoint is written with the resuming graph's identity.
    var failing = failing_apply_graph(named("payments", String("7")))
    var parked = unknown^
    parked.levels[0].thread_id = "f"
    parked.levels[0].suspended_node = String("Approve")
    parked.levels[0].next_node = String("Apply")
    store.save(parked^)
    assert_true(failing.resume("f", approve(), store).is_failed())
    var log = store.log("f")
    assert_false(Bool(log[1].levels[0].graph))
    assert_graph(log[2].levels[0], "payments", String("7"))


# --- Owns ---


def test_owns_says_which_threads_a_graph_takes() raises:
    var unknown = read_checkpoint(LIFECYCLE + "frozen.json")
    var v2 = unknown.copy()
    v2.levels[0].graph = GraphIdentity("wire-transfer", String("2"))

    assert_true(wire_transfer_graph(CompileOptions()).owns(unknown))
    assert_false(wire_transfer_graph(CompileOptions()).owns(v2))
    assert_true(
        wire_transfer_graph(named("wire-transfer", String("2"))).owns(unknown)
    )
    assert_true(
        wire_transfer_graph(named("wire-transfer", String("2"))).owns(v2)
    )
    assert_false(wire_transfer_graph(named("payroll", String("2"))).owns(v2))
    assert_false(
        wire_transfer_graph(named("wire-transfer", String("3"))).owns(v2)
    )
    assert_true(
        wire_transfer_graph(
            named("wire-transfer", String("3")).with_migration(take_all)
        ).owns(v2)
    )
    assert_false(wire_transfer_graph(named("wire-transfer", None)).owns(v2))


# --- Compiling ---


def refusal(options: CompileOptions) raises -> String:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("A", unchanged)
    try:
        _ = graph.compile_with(options)
    except e:
        return String(e)
    raise Error("expected a compile refusal")


def test_compile_refuses_a_blank_identity_or_parts_without_an_id() raises:
    assert_equal(
        refusal(CompileOptions().with_graph_id(" ")),
        "graph_id must not be blank",
    )
    assert_equal(
        refusal(CompileOptions().with_graph_id("")),
        "graph_id must not be blank",
    )
    assert_equal(
        refusal(CompileOptions().with_graph_id("a").with_graph_version("")),
        "graph_version must not be blank",
    )
    assert_equal(
        refusal(CompileOptions().with_graph_id("a").with_graph_version("\t")),
        "graph_version must not be blank",
    )
    assert_equal(
        refusal(CompileOptions().with_graph_version("1")),
        "graph_version needs a graph_id",
    )
    assert_equal(
        refusal(CompileOptions().with_migration(take_all)),
        "a migration needs a graph_id",
    )
    # As in Rust, the hop limit is checked first.
    assert_equal(
        refusal(CompileOptions().with_max_node_hops(0).with_graph_id(" ")),
        "max_node_hops must be at least 1",
    )


# --- The query port ---


def test_a_summary_says_which_graph_wrote_the_thread() raises:
    var store = InMemoryCheckpointStore()
    _ = wire_transfer_graph(named("wire-transfer", String("2"))).run(
        "t", wire_transfer(), store
    )
    _ = wire_transfer_graph(CompileOptions()).run("u", wire_transfer(), store)

    var page = store.list_threads(ThreadQuery().with_graph("wire-transfer"))

    assert_equal(len(page.threads), 1)
    assert_equal(page.threads[0].thread_id, "t")
    assert_equal(
        page.threads[0].graph.value(),
        GraphIdentity("wire-transfer", String("2")),
    )
    assert_equal(
        len(
            store.list_threads(
                ThreadQuery()
                .with_graph("wire-transfer")
                .with_graph_version("3")
            ).threads
        ),
        0,
    )
    assert_equal(
        len(store.list_threads(ThreadQuery().with_graph("payroll")).threads), 0
    )


# --- Definitions ---


def test_a_compiled_graph_exports_its_identity() raises:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("Plan", unchanged)
    graph.add_node("Report", unchanged)
    graph.add_edge("Plan", "Report")

    # The builder has none: identity is given at compile time.
    assert_false(Bool(graph.to_definition().levels[0].identity))
    var plain = graph.compile()
    assert_false(Bool(plain.to_definition().levels[0].identity))
    assert_equal(
        plain.to_definition().levels[0].schema_version, GRAPH_SCHEMA_VERSION
    )

    var exported = parse_json(
        definition_to_json(
            graph.compile_with(named("incident", String("1"))).to_definition()
        )
    )
    var expected = parse_json(
        '{"schema_version":"1.5.0","identity":{"id":"incident","version":"1"},'
        + '"entry_point":"Plan","nodes":[{"name":"Plan","metadata":null},'
        + '{"name":"Report","metadata":null}],"edges":[{"from":"Plan",'
        + '"to":"Report","guarded":false,"condition":null}]}'
    )
    assert_true(json_equal(exported, exported.root, expected, expected.root))

    # An unversioned identity is written with a null version.
    var unversioned = graph.compile_with(
        named("incident", None)
    ).to_definition()
    var wire = parse_json(definition_to_json(unversioned))
    var identity = wire.get(wire.root, "identity")
    assert_true(wire.is_null(wire.get(identity, "version")))


def test_a_boundary_keeps_its_level_at_1_6_0_with_an_identity() raises:
    var definition = wire_transfer_graph(
        named("wire-transfer", String("2"))
    ).to_definition()

    assert_equal(
        definition.levels[0].schema_version, BOUNDARY_GRAPH_SCHEMA_VERSION
    )
    assert_true(Bool(definition.levels[0].identity), "no identity exported")
    assert_equal(
        definition.levels[0].identity.value(),
        GraphIdentity("wire-transfer", String("2")),
    )


def test_the_identity_fixture_round_trips() raises:
    var definition = read_graph_definition(IDENTITY_EXPORT)

    assert_true(Bool(definition.levels[0].identity), "no identity read")
    assert_equal(
        definition.levels[0].identity.value(),
        GraphIdentity("incident", String("1")),
    )
    assert_equal(
        definition.levels[0].schema_version, IDENTITY_GRAPH_SCHEMA_VERSION
    )
    ref remediate = definition.levels[0].nodes[1]
    assert_equal(remediate.name, "Remediate")
    ref child = definition.levels[remediate.child]
    assert_true(Bool(child.identity), "no identity read for Remediate")
    assert_equal(child.identity.value(), GraphIdentity("remediation", None))
    ref check = definition.levels[child.nodes[1].child]
    assert_false(Bool(check.identity))

    var written = parse_json(definition_to_json(definition))
    var fixture = read_json_file(IDENTITY_EXPORT)
    assert_true(json_equal(written, written.root, fixture, fixture.root))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
