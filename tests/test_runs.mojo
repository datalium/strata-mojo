"""A run of a thread saves a `failed` checkpoint where it stops, as Rust's runs do.

The expected results are Rust's own, from strata-core at v1.0.0:
`tests/async_execution.rs` (`an_async_fallible_node_that_gives_up_persists_a_failed_checkpoint`),
`tests/hop_limit.rs` (`a_loop_that_never_exits_is_stopped_before_hop_n_plus_one`,
`without_a_limit_a_long_loop_completes_and_checkpoints_carry_no_hop_count`), and the executor's
failure paths in `src/checkpoint.rs` (`after_failure` and `hop_limit_at_node`).
"""

from std.testing import TestSuite, assert_equal, assert_false, assert_true

from strata import (
    EXECUTION_ABORTED,
    HOPS_KEY,
    HOP_LIMIT_EXCEEDED,
    NODE_FAILED,
    NO_MATCHING_EDGE,
    SCHEMA_VERSION,
    STATUS_FAILED,
    STORE,
    Checkpoint,
    CheckpointStore,
    CompileOptions,
    InMemoryCheckpointStore,
    StateGraph,
    checkpoint_to_json,
    now_utc,
    parse_checkpoint,
)
from std.collections import Dict


@fieldwise_init
struct Doc(Copyable):
    var trail: List[String]


def doc() -> Doc:
    return Doc(List[String]())


def load(var doc: Doc) -> Doc:
    doc.trail.append("load")
    return doc^


def charge(var doc: Doc) raises -> Doc:
    raise Error("card declined")


def charging() -> StateGraph[Doc]:
    var graph = StateGraph[Doc]()
    graph.add_node("Load", load)
    graph.add_node("Charge", charge)
    graph.add_edge("Load", "Charge")
    return graph^


def metadata_of(checkpoint: Checkpoint, key: String) raises -> String:
    """The value at `key`, or `<none>` when there is none."""
    ref metadata = checkpoint.levels[0].metadata
    if not metadata or key not in metadata.value():
        return "<none>"
    return metadata.value()[key]


def test_a_node_that_fails_persists_a_failed_checkpoint() raises:
    var store = InMemoryCheckpointStore()
    var before = now_utc()

    var result = charging().compile().run("t", doc(), store)

    assert_true(result.is_failed())
    ref error = result.error.value()
    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Charge")
    assert_equal(error.attempts, 1)
    assert_equal(String(error), "card declined")

    var checkpoint = store.load("t").value().copy()
    ref level = checkpoint.levels[0]
    assert_equal(len(checkpoint.levels), 1)
    assert_equal(level.schema_version, SCHEMA_VERSION)
    assert_equal(level.thread_id, "t")
    assert_equal(level.status, STATUS_FAILED)
    assert_equal(level.suspended_node.value(), "Charge")
    # The node a replay would re-run.
    assert_equal(level.next_node.value(), "Charge")
    # The last state a node committed: Load's.
    assert_equal(level.frozen_state, '{"trail":["load"]}')
    assert_equal(metadata_of(checkpoint, "error"), "card declined")
    assert_equal(metadata_of(checkpoint, "error_kind"), "fatal")
    assert_equal(metadata_of(checkpoint, "attempts"), "1")
    assert_equal(metadata_of(checkpoint, HOPS_KEY), "<none>")
    assert_equal(len(level.metadata.value()), 3)
    assert_true(before <= level.created_at and level.created_at <= now_utc())
    assert_false(Bool(level.resumed_at))
    assert_false(Bool(level.decision))
    assert_false(Bool(level.wait))
    assert_false(Bool(level.graph))


def test_the_failed_checkpoint_is_strata_s_wire_format() raises:
    var store = InMemoryCheckpointStore()

    _ = charging().compile().run("t", doc(), store)

    var checkpoint = store.load("t").value().copy()
    var written = checkpoint_to_json(checkpoint)
    assert_equal(
        written,
        '{"schema_version":"1.0.0","thread_id":"t","status":"failed",'
        + '"suspended_node":"Charge","next_node":"Charge",'
        + '"frozen_state":{"trail":["load"]},'
        + '"metadata":{"attempts":"1","error":"card'
        ' declined","error_kind":"fatal"},'
        + '"created_at":"'
        + checkpoint.levels[0].created_at
        + '","resumed_at":null}',
    )
    assert_equal(checkpoint_to_json(parse_checkpoint(written)), written)


def test_a_failure_at_the_first_node_holds_the_state_the_run_started_with() raises:
    var graph = StateGraph[Doc]()
    graph.add_node("Charge", charge)
    var store = InMemoryCheckpointStore()

    _ = graph.compile().run("t", Doc(["given"]), store)

    assert_equal(
        store.load("t").value().levels[0].frozen_state, '{"trail":["given"]}'
    )


# Loops and the hop limit, as tests/hop_limit.rs builds them (and tests/test_graph.mojo).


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


def step_b(var job: Job) raises -> Job:
    if job.n == -1:
        raise Error("never")
    job.trail.append("B")
    return job^


def step_b_fails_at_3(var job: Job) raises -> Job:
    if job.n == 3:
        raise Error("B gave up at 3")
    job.trail.append("B")
    return job^


def done(var job: Job) -> Job:
    job.trail.append("done")
    return job^


def again(job: Job) -> Bool:
    return job.n < job.stop_at


def looping(b: StateGraph[Job].Handler) -> StateGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_node("A", bump)
    graph.add_node("B", b)
    graph.add_node("Done", done)
    graph.add_edge("A", "B")
    graph.add_conditional_edge("B", "A", again)
    graph.add_edge("B", "Done")
    return graph^


def test_a_loop_that_never_exits_is_stopped_and_its_checkpoint_says_why() raises:
    var compiled = looping(step_b).compile_with(
        CompileOptions().with_max_node_hops(5)
    )
    var store = InMemoryCheckpointStore()

    var result = compiled.run("t", job(Int.max), store)

    assert_true(result.is_failed())
    assert_equal(result.error.value().kind, HOP_LIMIT_EXCEEDED)
    var checkpoint = store.load("t").value().copy()
    ref level = checkpoint.levels[0]
    assert_equal(level.status, STATUS_FAILED)
    assert_equal(level.suspended_node.value(), "B")
    assert_equal(level.next_node.value(), "B")
    assert_equal(metadata_of(checkpoint, "error_kind"), "hop_limit")
    assert_equal(
        metadata_of(checkpoint, "error"),
        "hop limit of 5 reached: node 'B' would be hop 6",
    )
    assert_equal(metadata_of(checkpoint, HOPS_KEY), "5")
    assert_equal(metadata_of(checkpoint, "attempts"), "<none>")
    # Five nodes ran (A B A B A), so n is 3.
    assert_equal(
        level.frozen_state,
        '{"n":3,"stop_at":9223372036854775807,"trail":["A","B","A","B","A"]}',
    )


def test_a_node_that_fails_under_a_hop_limit_records_the_hops_before_it() raises:
    var compiled = looping(step_b_fails_at_3).compile_with(
        CompileOptions().with_max_node_hops(100)
    )
    var store = InMemoryCheckpointStore()

    var result = compiled.run("t", job(Int.max), store)

    assert_equal(result.error.value().kind, NODE_FAILED)
    var checkpoint = store.load("t").value().copy()
    # A B A B A, then B fails: five hops before it.
    assert_equal(checkpoint.levels[0].suspended_node.value(), "B")
    assert_equal(metadata_of(checkpoint, HOPS_KEY), "5")
    assert_equal(metadata_of(checkpoint, "error"), "B gave up at 3")
    assert_equal(metadata_of(checkpoint, "attempts"), "1")


def test_a_run_that_completes_saves_nothing() raises:
    var store = InMemoryCheckpointStore()

    var result = looping(step_b).compile().run("t", job(25), store)

    assert_true(result.is_completed())
    assert_equal(len(result.state.value().trail), 51)
    assert_equal(store.thread_count(), 0)


def same(var n: Int) -> Int:
    return n


def no(n: Int) -> Bool:
    return False


def test_a_run_no_edge_matched_saves_nothing() raises:
    var graph = StateGraph[Int]()
    graph.add_node("Start", same)
    graph.add_node("Next", same)
    graph.add_conditional_edge("Start", "Next", no)
    var store = InMemoryCheckpointStore()

    var result = graph.compile().run("t", 1, store)

    assert_equal(result.error.value().kind, NO_MATCHING_EDGE)
    assert_equal(store.thread_count(), 0)


def test_every_failed_run_of_a_thread_is_in_its_log() raises:
    var compiled = charging().compile()
    var store = InMemoryCheckpointStore()

    _ = compiled.run("t", doc(), store)
    _ = compiled.run("t", Doc(["again"]), store)
    _ = compiled.run("u", doc(), store)

    var log = store.log("t")
    assert_equal(len(log), 2)
    assert_equal(log[1].levels[0].frozen_state, '{"trail":["again","load"]}')
    assert_equal(len(store.log("u")), 1)


struct BrokenStore(CheckpointStore):
    """A store whose saves always fail."""

    def __init__(out self):
        pass

    def save(mut self, var checkpoint: Checkpoint) raises:
        raise Error("the database is down")

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        return None


def test_a_store_that_fails_fails_the_run_with_its_message() raises:
    var store = BrokenStore()

    var result = charging().compile().run("t", doc(), store)

    ref error = result.error.value()
    assert_equal(error.kind, STORE)
    assert_equal(error.node, "Charge")
    assert_equal(String(error), "the database is down")


@fieldwise_init
struct Reading(Copyable):
    var value: Float64


def unreadable(var reading: Reading) raises -> Reading:
    raise Error("no reading")


def test_a_state_that_can_t_be_written_aborts_the_run() raises:
    var graph = StateGraph[Reading]()
    graph.add_node("Read", unreadable)
    var store = InMemoryCheckpointStore()

    var result = graph.compile().run("t", Reading(Float64.max * 2), store)

    ref error = result.error.value()
    assert_equal(error.kind, EXECUTION_ABORTED)
    assert_equal(
        String(error),
        (
            "failed to persist state after 'Read' failed: a Float64 of inf"
            " can't be written as JSON"
        ),
    )
    assert_equal(store.thread_count(), 0)


@fieldwise_init
struct Tally(Copyable):
    var counts: Dict[String, Int]
    """A field `state_to_json` can't write: writing this state would not compile."""


def count(var tally: Tally) -> Tally:
    tally.counts["runs"] = tally.counts.get("runs", 0) + 1
    return tally^


def test_a_run_with_no_thread_needs_no_state_that_can_be_written() raises:
    # Rust's every run has a thread. Mojo's `run(state)` has none and saves nothing, so its
    # state type needn't be one `state_to_json` can write. This file compiling is the test.
    var graph = StateGraph[Tally]()
    graph.add_node("Count", count)

    var result = graph.compile().run(Tally(Dict[String, Int]()))

    assert_equal(result.state.value().counts["runs"], 1)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
