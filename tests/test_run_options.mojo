"""Run options: caller metadata, a run id and a per-run hop limit, as Rust's `RunOptions` gives them.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/run_metadata.rs`
(metadata on every checkpoint kind, reserved keys, a resume carrying the stored keys forward,
every node seeing them), `tests/end_thread.rs` (an end laying its metadata over the stored keys)
and `tests/hop_limit.rs` (a per-run limit). Rust's handlers record what they were handed through
captured lists; a Mojo handler can't capture, so these write it into the state.

Not ported: the shared `metadata-nested.json` and `metadata-failed.json` fixtures, which nest a
subgraph's level (this engine has no subgraphs); streaming runs; and Rust's spans. A cancelled
checkpoint's metadata is tested in `test_cancellation.mojo`.
"""

from std.collections import Dict
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_true,
)

from strata import (
    EXECUTION_ABORTED,
    HOPS_KEY,
    HOP_LIMIT_EXCEEDED,
    STATUS_ENDED,
    Checkpoint,
    CompileOptions,
    CompiledGraph,
    GraphExecutionResult,
    HumanSignal,
    InMemoryCheckpointStore,
    NodeContext,
    NodeError,
    RunOptions,
    StateGraph,
    ThreadEnd,
    now_milliseconds,
)
from strata._ids import uuid_v7


# --- A graph whose nodes write down what their context said ---


@fieldwise_init
struct Job(Copyable, Defaultable):
    var trail: List[String]
    var seen: List[String]
    """What `Send` was handed: its metadata as sorted `key=value`s."""
    var run_ids: List[String]
    """Every run id a node saw, in order."""
    var send_fails: Bool

    def __init__(out self):
        self = Self(List[String](), List[String](), List[String](), False)


def sorted_entries(metadata: Dict[String, String]) -> List[String]:
    var entries = List[String]()
    for entry in metadata.items():
        entries.append(entry.key + "=" + entry.value)
    sort(entries)
    return entries^


def approve(var job: Job, ctx: NodeContext) -> Job:
    job.trail.append("approve")
    job.run_ids.append(ctx.run_id())
    return job^


def send(var job: Job, ctx: NodeContext) raises NodeError -> Job:
    """Writes down what it was handed, then fails fatally when `send_fails`."""
    job.seen = sorted_entries(ctx.metadata())
    job.run_ids.append(ctx.run_id())
    if job.send_fails:
        raise NodeError.fatal("mailbox closed")
    job.trail.append("send")
    return job^


def review() raises -> CompiledGraph[Job]:
    """`Approve` (a boundary) -> `Send` (fallible, with a context)."""
    var graph = StateGraph[Job]()
    graph.add_node("Approve", approve)
    graph.add_interrupt_boundary("Approve")
    graph.add_fallible_node("Send", send)
    graph.add_edge("Approve", "Send")
    return graph.compile()


def gateway_timeout(var job: Job) raises NodeError -> Job:
    raise NodeError.transient("gateway timeout")


def failing() raises -> CompiledGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Send", gateway_timeout)
    return graph.compile()


def step_a(var job: Job) -> Job:
    job.trail.append("A")
    return job^


def step_b(var job: Job) -> Job:
    job.trail.append("B")
    return job^


def forever(job: Job) -> Bool:
    return True


def looping(
    options: CompileOptions = CompileOptions(),
) raises -> CompiledGraph[Job]:
    """`A` -> `B` -> `A` ..., which never ends on its own: `B`'s edge to `Done` is never taken.
    """
    var graph = StateGraph[Job]()
    graph.add_node("A", step_a)
    graph.add_node("B", step_b)
    graph.add_edge("A", "B")
    graph.add_conditional_edge("B", "A", forever)
    # Never taken, but the validator wants a way out.
    graph.add_node("Done", step_a)
    graph.add_edge("B", "Done")
    return graph.compile_with(options)


# --- Helpers ---


def with_metadata(var entries: List[Tuple[String, String]]) -> RunOptions:
    var options = RunOptions()
    for entry in entries:
        options = options^.with_metadata(entry[0], entry[1])
    return options^


def acme() -> RunOptions:
    return RunOptions().with_metadata("tenant", "acme")


def latest(
    store: InMemoryCheckpointStore, thread_id: String
) raises -> Checkpoint:
    return store.load(thread_id).value().copy()


def metadata_of(checkpoint: Checkpoint) -> String:
    """The outermost level's metadata as sorted `key=value`s, or `null`."""
    ref metadata = checkpoint.levels[0].metadata
    if not metadata:
        return "null"
    return ", ".join(sorted_entries(metadata.value()))


def refused[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> String:
    assert_true(result.is_failed(), "expected a refusal")
    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    return result.error.value().message


def tripped[
    S: Copyable & Deinitable
](result: GraphExecutionResult[S]) raises -> String:
    """A hop-limit failure as `node hops/limit`."""
    assert_true(result.is_failed(), "expected the hop limit")
    ref error = result.error.value()
    assert_equal(error.kind, HOP_LIMIT_EXCEEDED)
    return error.node + " " + String(error.hops) + "/" + String(error.limit)


def is_uuid_v7(text: String) -> Bool:
    """Whether `text` is a hyphenated, lower-case UUID version 7 of RFC 9562's variant.
    """
    if text.byte_length() != 36:
        return False
    var bytes = text.as_bytes()
    for i in range(36):
        var b = Int(bytes[i])
        if i == 8 or i == 13 or i == 18 or i == 23:
            if b != ord("-"):
                return False
        elif not (
            (b >= ord("0") and b <= ord("9"))
            or (b >= ord("a") and b <= ord("f"))
        ):
            return False
    var variant = String(text[byte=19:20])
    return String(text[byte=14:15]) == "7" and variant in "89ab"


def hex_value(text: String) -> Int:
    var value = 0
    for b in text.as_bytes():
        var digit = Int(b) - ord("0")
        if Int(b) >= ord("a"):
            digit = Int(b) - ord("a") + 10
        value = value * 16 + digit
    return value


# --- Every checkpoint kind ---


def test_an_interrupted_checkpoint_carries_the_run_metadata() raises:
    var store = InMemoryCheckpointStore()

    assert_true(review().run_with("t", Job(), store, acme()).is_interrupted())

    assert_equal(metadata_of(latest(store, "t")), "tenant=acme")


def test_a_failed_checkpoint_merges_the_run_metadata_with_the_engine_keys() raises:
    var store = InMemoryCheckpointStore()

    assert_true(failing().run_with("t", Job(), store, acme()).is_failed())

    assert_equal(
        metadata_of(latest(store, "t")),
        "attempts=1, error=gateway timeout, error_kind=transient, tenant=acme",
    )


def test_a_hop_limited_checkpoint_merges_the_run_metadata_with_the_hops() raises:
    var store = InMemoryCheckpointStore()

    _ = tripped(
        looping(CompileOptions().with_max_node_hops(2)).run_with(
            "t", Job(), store, acme()
        )
    )

    assert_equal(
        metadata_of(latest(store, "t")),
        (
            "error=hop limit of 2 reached: node 'A' would be hop 3,"
            " error_kind=hop_limit, strata.hops=2, tenant=acme"
        ),
    )


def test_without_metadata_an_interrupted_checkpoint_still_has_none() raises:
    var store = InMemoryCheckpointStore()

    _ = review().run("t", Job(), store)

    assert_false(Bool(latest(store, "t").levels[0].metadata))


# --- What is refused ---


def test_a_reserved_key_is_refused_before_anything_is_written() raises:
    for key in [
        "error",
        "error_kind",
        "attempts",
        "cancel_reason",
        "strata.run_id",
        "strata.",
    ]:
        var store = InMemoryCheckpointStore()

        var message = refused(
            review().run_with(
                "t", Job(), store, RunOptions().with_metadata(key, "x")
            )
        )

        assert_equal(message, "run metadata key '" + key + "' is reserved")
        assert_equal(store.thread_count(), 0)


def test_an_empty_key_or_run_id_is_refused() raises:
    var store = InMemoryCheckpointStore()
    assert_equal(
        refused(
            review().run_with(
                "t", Job(), store, RunOptions().with_metadata("", "x")
            )
        ),
        "run metadata keys can't be empty",
    )
    assert_equal(
        refused(
            review().run_with("t", Job(), store, RunOptions().with_run_id(""))
        ),
        "a run id can't be empty",
    )
    assert_equal(store.thread_count(), 0)


def test_the_first_bad_key_in_sorted_order_is_the_one_named() raises:
    var store = InMemoryCheckpointStore()
    var options = with_metadata(
        [
            (String("tenant"), String("acme")),
            (String("strata.x"), String("1")),
            (String("error"), String("2")),
        ]
    )

    assert_equal(
        refused(review().run_with("t", Job(), store, options)),
        "run metadata key 'error' is reserved",
    )


def test_a_resume_with_a_reserved_key_is_refused_before_the_checkpoint_is_stamped() raises:
    var store = InMemoryCheckpointStore()
    var graph = review()
    _ = graph.run("t", Job(), store)

    _ = refused(
        graph.resume_with(
            "t",
            HumanSignal.approve("x"),
            store,
            RunOptions().with_metadata("error", "x"),
        )
    )

    assert_false(Bool(latest(store, "t").levels[0].resumed_at))
    assert_equal(len(store.log("t")), 1)


# --- Through a resume ---


def test_a_resume_carries_the_stored_metadata_and_overrides_it_key_by_key() raises:
    var store = InMemoryCheckpointStore()
    var graph = review()
    var first = with_metadata(
        [
            (String("tenant"), String("acme")),
            (String("incident"), String("INC-1")),
        ]
    )
    _ = graph.run_with("t", Job(), store, first)

    var result = graph.resume_with(
        "t",
        HumanSignal.approve("x"),
        store,
        RunOptions().with_metadata("incident", "INC-2"),
    )

    assert_true(result.is_completed())
    assert_equal(
        ", ".join(result.state.value().seen), "incident=INC-2, tenant=acme"
    )


def test_a_checkpoint_written_after_a_resume_carries_the_merged_metadata() raises:
    var store = InMemoryCheckpointStore()
    var graph = review()
    var failing_send = Job()
    failing_send.send_fails = True
    var first = with_metadata(
        [
            (String("tenant"), String("acme")),
            (String("incident"), String("INC-1")),
        ]
    )
    _ = graph.run_with("t", failing_send^, store, first)

    assert_true(
        graph.resume_with(
            "t",
            HumanSignal.approve("x"),
            store,
            RunOptions().with_metadata("incident", "INC-2"),
        ).is_failed()
    )

    assert_equal(
        metadata_of(latest(store, "t")),
        (
            "attempts=1, error=mailbox closed, error_kind=fatal,"
            " incident=INC-2, tenant=acme"
        ),
    )

    # Resumed again, its engine keys stay behind: only the caller's are carried forward.
    var result = graph.resume_with(
        "t",
        HumanSignal().with_override("send_fails", False),
        store,
        RunOptions(),
    )
    assert_true(result.is_completed())
    assert_equal(
        ", ".join(result.state.value().seen), "incident=INC-2, tenant=acme"
    )


def test_the_resume_stamp_leaves_the_old_checkpoint_metadata_alone() raises:
    var store = InMemoryCheckpointStore()
    var graph = review()
    _ = graph.run_with(
        "t", Job(), store, RunOptions().with_metadata("incident", "INC-1")
    )

    _ = graph.resume_with(
        "t",
        HumanSignal.approve("x"),
        store,
        RunOptions().with_metadata("incident", "INC-2"),
    )

    # The run completed, so the latest checkpoint is the stamped one.
    var stamped = latest(store, "t")
    assert_true(Bool(stamped.levels[0].resumed_at))
    assert_equal(metadata_of(stamped), "incident=INC-1")


# --- An end ---


def test_an_end_lays_its_metadata_over_the_stored_caller_keys() raises:
    var store = InMemoryCheckpointStore()
    var graph = review()
    _ = graph.run_with("t", Job(), store, acme())

    var result = graph.end_with(
        "t",
        ThreadEnd.by("oncall"),
        store,
        RunOptions().with_metadata("incident", "INC-7"),
    )

    assert_true(result.is_cancelled())
    var checkpoint = latest(store, "t")
    assert_equal(checkpoint.levels[0].status, STATUS_ENDED)
    assert_equal(
        metadata_of(checkpoint),
        (
            "incident=INC-7, strata.end_reason=requested,"
            " strata.ended_by=oncall, tenant=acme"
        ),
    )
    assert_equal(len(store.log("t")), 2)


def test_an_end_with_a_reserved_key_is_refused_and_writes_nothing() raises:
    var store = InMemoryCheckpointStore()
    var graph = review()
    _ = graph.run("t", Job(), store)

    assert_equal(
        refused(
            graph.end_with(
                "t",
                ThreadEnd(),
                store,
                RunOptions().with_metadata("strata.end_reason", "mine"),
            )
        ),
        "run metadata key 'strata.end_reason' is reserved",
    )
    assert_equal(len(store.log("t")), 1)


# --- A node's context ---


def test_every_node_sees_the_run_id_and_a_resume_is_a_new_run() raises:
    var store = InMemoryCheckpointStore()
    var graph = review()

    var frozen = graph.run_with(
        "t", Job(), store, RunOptions().with_run_id("run-7")
    )
    assert_equal(frozen.state.value().run_ids[0], "run-7")

    var result = graph.resume("t", HumanSignal.approve("x"), store)

    ref run_ids = result.state.value().run_ids
    assert_equal(len(run_ids), 2)
    assert_true(is_uuid_v7(run_ids[1]), run_ids[1])


def test_a_run_with_no_thread_gets_a_run_id_and_no_metadata() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Send", send)

    var result = graph.compile().run(Job())

    assert_true(result.is_completed())
    assert_true(is_uuid_v7(result.state.value().run_ids[0]))
    assert_equal(len(result.state.value().seen), 0)


def test_a_hand_built_context_has_no_metadata_and_no_run_id() raises:
    var context = NodeContext("t", "n")

    assert_equal(len(context.metadata()), 0)
    assert_equal(context.run_id(), "")

    var built = context^.with_run_id("r").with_metadata("tenant", "acme")
    assert_equal(built.run_id(), "r")
    assert_equal(built.metadata()["tenant"], "acme")


# --- A per-run hop limit ---


def test_a_per_run_limit_replaces_the_compiled_one() raises:
    var store = InMemoryCheckpointStore()
    var lower = looping(CompileOptions().with_max_node_hops(10)).run_with(
        "t", Job(), store, RunOptions().with_max_node_hops(3)
    )
    assert_equal(tripped(lower), "B 3/3")

    var set = looping().run_with(
        "u", Job(), store, RunOptions().with_max_node_hops(2)
    )
    assert_equal(tripped(set), "A 2/2")
    # A limit in effect records the hops, as a compiled one does.
    assert_equal(latest(store, "u").levels[0].metadata.value()[HOPS_KEY], "2")


def test_a_freeze_under_a_per_run_limit_records_its_hops() raises:
    var store = InMemoryCheckpointStore()

    assert_true(
        review()
        .run_with("t", Job(), store, RunOptions().with_max_node_hops(5))
        .is_interrupted()
    )

    assert_equal(metadata_of(latest(store, "t")), "strata.hops=1")


def test_a_failure_under_a_per_run_limit_records_the_hops_before_it() raises:
    var store = InMemoryCheckpointStore()

    assert_true(
        failing()
        .run_with("t", Job(), store, RunOptions().with_max_node_hops(5))
        .is_failed()
    )

    assert_equal(
        metadata_of(latest(store, "t")),
        (
            "attempts=1, error=gateway timeout, error_kind=transient,"
            " strata.hops=0"
        ),
    )


def test_a_per_run_limit_on_a_resume_counts_on_from_the_stored_hops_and_is_not_kept() raises:
    var store = InMemoryCheckpointStore()
    var graph = looping(CompileOptions().with_max_node_hops(5))
    assert_equal(tripped(graph.run("t", Job(), store)), "B 5/5")

    # Two more hops (B, A), counted on from the stored five.
    assert_equal(
        tripped(
            graph.resume_with(
                "t", HumanSignal(), store, RunOptions().with_max_node_hops(7)
            )
        ),
        "B 7/7",
    )

    # The next resume has the compiled limit again, already passed.
    assert_equal(tripped(graph.resume("t", HumanSignal(), store)), "B 7/5")


def test_a_per_run_limit_below_one_is_refused() raises:
    for limit in [0, -1]:
        var store = InMemoryCheckpointStore()
        assert_equal(
            refused(
                looping().run_with(
                    "t", Job(), store, RunOptions().with_max_node_hops(limit)
                )
            ),
            "a run's max_node_hops must be at least 1",
        )
        assert_equal(store.thread_count(), 0)


# --- Run ids ---


def test_a_run_id_is_a_uuid_v7_of_the_time_now() raises:
    var before = now_milliseconds()
    var first = uuid_v7()
    var second = uuid_v7()
    var after = now_milliseconds()

    assert_true(is_uuid_v7(first), first)
    assert_true(is_uuid_v7(second), second)
    assert_true(first != second)
    # The first 48 bits are the time in milliseconds.
    var stamp = hex_value(String(first[byte=0:8]) + String(first[byte=9:13]))
    assert_true(before <= stamp and stamp <= after, String(stamp))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
