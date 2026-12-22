"""Token streaming (STRATA-SPEC-001), as Rust's: a streaming run, resume, group, subgraph and map
item, their chunks, their order and their names, and the runs that refuse to go without a stream.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/streaming_run.rs`,
`tests/parallel_streaming.rs`, `tests/subgraph_streaming.rs`, `tests/resume_streaming.rs`, and the
streaming tests in `src/checkpoint.rs`, `tests/cancellation.rs`, `tests/hop_limit.rs`,
`tests/node_context.rs`, `tests/run_metadata.rs` and `tests/map.rs`. A Mojo handler captures
nothing, so these keep a `Probe` of atomic counters on the heap and carry its address in the
state, and each labelled handler Rust makes with a closure is a function of its own here. Every
handler that waits gives up after `PATIENCE_MS`, so a broken engine fails a test instead of
hanging it.

Not ported: Rust's `into_parts` (here `recv()` and `result()` are the parts), `recover_streaming`
(this engine has no durable runs), a panic resumed where the result is awaited (Mojo has no
panics), and the async variants of each test (this engine's handlers are sync).
"""

from std.atomic import Atomic
from std.ffi import external_call
from std.memory import Pointer
from std.sys import size_of
from std.testing import TestSuite, assert_equal, assert_false, assert_true
from std.time import sleep

from strata import (
    DEFAULT_CHANNEL_CAPACITY,
    EXECUTION_ABORTED,
    NODE_FAILED,
    STATUS_CANCELLED,
    CancellationToken,
    Checkpoint,
    CheckpointStore,
    CompileOptions,
    CompiledGraph,
    GraphExecutionResult,
    HumanSignal,
    InMemoryCheckpointStore,
    MapOptions,
    NodeContext,
    NodeError,
    ParallelBranches,
    RecoveryPolicy,
    RunOptions,
    StateGraph,
    StreamChunk,
    StreamChunkType,
    StreamContext,
    StreamingRun,
    now_milliseconds,
)

comptime PATIENCE_MS = 5000
comptime NOT_STREAMING = (
    " is a streaming node but this run has no StreamContext — use"
    " run_streaming instead of run"
)
comptime CHILD_STREAMS = (
    " is a parallel group with a streaming branch, or a subgraph that streams,"
    " but this run has no StreamContext — use run_streaming instead of run"
)


struct Probe(Movable):
    """What a test watches its handlers through, on the heap."""

    var attempts: Atomic[Int]
    var ran: Atomic[Int]
    var with_stream: Atomic[Int]
    var without_stream: Atomic[Int]
    var started: Atomic[Int]
    var returned: Atomic[Int]
    var saved: Atomic[Int]

    def __init__(out self):
        self.attempts = Atomic[Int](0)
        self.ran = Atomic[Int](0)
        self.with_stream = Atomic[Int](0)
        self.without_stream = Atomic[Int](0)
        self.started = Atomic[Int](0)
        self.returned = Atomic[Int](0)
        self.saved = Atomic[Int](0)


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
    var log: List[String]
    var who: String
    var items: List[String]
    var probe: Int

    def __init__(out self):
        self = Self(List[String](), String(), List[String](), 0)


def job() -> Job:
    return Job(List[String](), String(), List[String](), new_probe())


def logged(var j: Job, label: String) -> Job:
    j.log.append(label)
    return j^


def wait_until(p: Pointer[Probe, MutAnyOrigin], flag: Int) -> Bool:
    """Waits until the probe's `flag` (0: started, 1: returned, 2: saved) is set, or
    `PATIENCE_MS` passes."""
    var until = now_milliseconds() + PATIENCE_MS
    while now_milliseconds() < until:
        var value: Int
        if flag == 0:
            value = p[].started.load()
        elif flag == 1:
            value = p[].returned.load()
        else:
            value = p[].saved.load()
        if value != 0:
            return True
        sleep(0.002)
    return False


# Plain nodes.


def note_before(var j: Job) -> Job:
    return logged(j^, "before")


def note_finish(var j: Job) -> Job:
    return logged(j^, "finish")


def note_review(var j: Job) -> Job:
    return logged(j^, "review")


def note_start(var j: Job) -> Job:
    return logged(j^, "start")


def note_publish(var j: Job) -> Job:
    return logged(j^, "publish")


def note_plain(var j: Job) -> Job:
    return logged(j^, "plain")


def note_prepare(var j: Job) -> Job:
    return logged(j^, "prepare")


def counted_setup(var j: Job) -> Job:
    _ = probe(j.probe)[].ran.fetch_add(1)
    return logged(j^, "setup")


def counted_finish(var j: Job) -> Job:
    _ = probe(j.probe)[].ran.fetch_add(1)
    return logged(j^, "finish")


def counted_review(var j: Job) -> Job:
    _ = probe(j.probe)[].ran.fetch_add(1)
    return logged(j^, "review")


def same(var j: Job) -> Job:
    return j^


def back(j: Job) -> Bool:
    return True


# Streaming nodes.


def talk_hello(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token("Hel")
    stream.emit_token("lo")
    return logged(j^, "talk")


def talk_x(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token("x")
    return logged(j^, "talk")


def talk_deep(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token("deep")
    return logged(j^, "talk")


def talk_hi(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token("hi")
    return logged(j^, "talk")


def talk_who(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token(j.who)
    return j^


def draft_v1(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token("v1")
    return logged(j^, "draft")


def publish_final(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token("final")
    return logged(j^, "publish")


def talk_3000(var j: Job, stream: StreamContext) raises -> Job:
    for i in range(3000):
        stream.emit_token(String(i))
    return j^


def greet(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token("hello")
    j.who = "hello"
    return j^


def speak(var j: Job, stream: StreamContext) raises -> Job:
    stream.emit_token(j.who)
    return j^


# Branches.


def talker(
    var j: Job, stream: StreamContext, label: String, count: Int
) raises -> Job:
    for i in range(count):
        stream.emit_token(label + String(i))
    return logged(j^, label)


def talker_a(var j: Job, stream: StreamContext) raises NodeError -> Job:
    try:
        return talker(j^, stream, "a", 3)
    except e:
        raise NodeError.fatal(String(e))


def talker_b(var j: Job, stream: StreamContext) raises NodeError -> Job:
    try:
        return talker(j^, stream, "b", 3)
    except e:
        raise NodeError.fatal(String(e))


def talker_talk(var j: Job, stream: StreamContext) raises NodeError -> Job:
    try:
        return talker(j^, stream, "talk", 2)
    except e:
        raise NodeError.fatal(String(e))


def talker_many_a(var j: Job, stream: StreamContext) raises NodeError -> Job:
    try:
        return talker(j^, stream, "a", 2000)
    except e:
        raise NodeError.fatal(String(e))


def talker_many_b(var j: Job, stream: StreamContext) raises NodeError -> Job:
    try:
        return talker(j^, stream, "b", 2000)
    except e:
        raise NodeError.fatal(String(e))


def talker_many_c(var j: Job, stream: StreamContext) raises NodeError -> Job:
    try:
        return talker(j^, stream, "c", 2000)
    except e:
        raise NodeError.fatal(String(e))


def quiet(var j: Job) raises NodeError -> Job:
    return logged(j^, "quiet")


def counted_plain(var j: Job) raises NodeError -> Job:
    _ = probe(j.probe)[].ran.fetch_add(1)
    return j^


def fresh(var j: Job) raises NodeError -> Job:
    return Job(List[String](), String(), List[String](), j.probe)


def flaky(
    var j: Job, stream: StreamContext, failures: Int
) raises NodeError -> Job:
    """Emits `try<n>`, and fails transiently on its first `failures` attempts.
    """
    var attempt = probe(j.probe)[].attempts.fetch_add(1) + 1
    try:
        stream.emit_token("try" + String(attempt))
    except e:
        raise NodeError.fatal(String(e))
    if attempt <= failures:
        raise NodeError.transient("timeout")
    return j^


def flaky_once(var j: Job, stream: StreamContext) raises NodeError -> Job:
    return flaky(j^, stream, 1)


def flaky_always(var j: Job, stream: StreamContext) raises NodeError -> Job:
    return flaky(j^, stream, 1000)


def down(var j: Job, stream: StreamContext) raises NodeError -> Job:
    try:
        stream.emit_token("dialling")
    except e:
        raise NodeError.fatal(String(e))
    raise NodeError.transient("outage")


def concat(base: Job, var outputs: List[Job]) -> Job:
    """The group's entry state, with what each branch added to its log, in declaration order.
    """
    var merged = base.copy()
    for output in outputs:
        for i in range(len(base.log), len(output.log)):
            merged.log.append(output.log[i])
    return merged^


# Composition.


def into_child(j: Job) -> Job:
    return j.copy()


def from_child(j: Job, var child: Job) -> Job:
    return child^


def parent_around(
    child: CompiledGraph[Job], policy: Optional[RecoveryPolicy] = None
) raises -> CompiledGraph[Job]:
    """`Before` -> `Work` (a subgraph running `child`) -> `Finish`."""
    var graph = StateGraph[Job]()
    graph.add_node("Before", note_before)
    graph.add_subgraph("Work", child, into_child, from_child)
    graph.add_node("Finish", note_finish)
    graph.add_edge("Before", "Work")
    graph.add_edge("Work", "Finish")
    if policy:
        graph.set_recovery_policy("Work", policy.value().copy())
    return graph.compile()


def gather_around(
    var branches: ParallelBranches[Job],
    policy: Optional[RecoveryPolicy] = None,
) raises -> CompiledGraph[Job]:
    """`Gather` (the parallel group) -> `Finish`."""
    var graph = StateGraph[Job]()
    graph.add_parallel_group("Gather", branches^, concat)
    graph.add_node("Finish", note_finish)
    graph.add_edge("Gather", "Finish")
    if policy:
        graph.set_recovery_policy("Gather", policy.value().copy())
    return graph.compile()


def flaky_child(
    always: Bool, policy: Optional[RecoveryPolicy] = None
) raises -> CompiledGraph[Job]:
    """A child whose group's one streaming branch emits `try<n>` and fails transiently on its
    first attempt, or on every one."""
    var branches = ParallelBranches[Job]()
    if always:
        branches = branches^.streaming_branch("flaky", flaky_always)
    else:
        branches = branches^.streaming_branch("flaky", flaky_once)
    var child = StateGraph[Job]()
    child.add_parallel_group("Fan", branches^, concat)
    if policy:
        child.set_recovery_policy("Fan", policy.value().copy())
    return child.compile()


# Reading a stream.


struct Streamed(Movable):
    var chunks: List[StreamChunk]
    var result: GraphExecutionResult[Job]

    def __init__(
        out self,
        var chunks: List[StreamChunk],
        var result: GraphExecutionResult[Job],
    ):
        self.chunks = chunks^
        self.result = result^


def drain[
    Store: CheckpointStore, origin: MutOrigin
](mut run: StreamingRun[Job, Store, origin]) -> List[StreamChunk]:
    var chunks = List[StreamChunk]()
    while True:
        var chunk = run.recv()
        if not chunk:
            return chunks^
        chunks.append(chunk.value().copy())


def stream(graph: CompiledGraph[Job], var start: Job) -> Streamed:
    """Runs `graph` under `run_streaming` and collects every chunk it sends."""
    var store = InMemoryCheckpointStore()
    var run = graph.run_streaming("t", start^, store)
    var chunks = drain(run)
    return Streamed(chunks^, run^.result())


def stream_into(
    graph: CompiledGraph[Job],
    var start: Job,
    mut store: InMemoryCheckpointStore,
) -> Streamed:
    var run = graph.run_streaming("t", start^, store)
    var chunks = drain(run)
    return Streamed(chunks^, run^.result())


def resume(
    graph: CompiledGraph[Job],
    mut store: InMemoryCheckpointStore,
    signal: HumanSignal,
) -> Streamed:
    """Resumes `t` under `resume_streaming` and collects every chunk."""
    var run = graph.resume_streaming("t", signal, store)
    var chunks = drain(run)
    return Streamed(chunks^, run^.result())


def freeze(
    graph: CompiledGraph[Job], mut store: InMemoryCheckpointStore
) raises:
    """Runs `graph` under `run_streaming` up to its first interrupt."""
    var streamed = stream_into(graph, job(), store)
    assert_true(streamed.result.is_interrupted(), "expected interrupted")


def item(kind: String, node: String, content: String) -> String:
    return kind + " " + node + ": " + content


def shape(chunks: List[StreamChunk]) -> List[String]:
    """The `type node: content` of every chunk, for asserting on a sequence."""
    var out = List[String]()
    for chunk in chunks:
        out.append(String(chunk))
    return out^


def shape_under(chunks: List[StreamChunk], node: String) -> List[String]:
    """`shape` of the chunks named `node` or anything under it."""
    var out = List[String]()
    for chunk in chunks:
        if chunk.node_name == node or chunk.node_name.startswith(node + "/"):
            out.append(String(chunk))
    return out^


def tokens_from(chunks: List[StreamChunk], node: String) -> List[String]:
    var out = List[String]()
    for chunk in chunks:
        if (
            chunk.chunk_type == StreamChunkType.TOKEN
            and chunk.node_name == node
        ):
            out.append(chunk.content)
    return out^


def count(chunks: List[StreamChunk], kind: String, node: String) -> Int:
    var found = 0
    for chunk in chunks:
        if chunk.chunk_type == kind and chunk.node_name == node:
            found += 1
    return found


def of_type(chunks: List[StreamChunk], kind: String) -> List[String]:
    var out = List[String]()
    for chunk in chunks:
        if chunk.chunk_type == kind:
            out.append(String(chunk))
    return out^


def completed(result: GraphExecutionResult[Job]) raises -> Job:
    if result.error:
        assert_true(
            False, "expected completed, got " + String(result.error.value())
        )
    assert_true(result.is_completed(), "expected completed")
    return result.state.value().copy()


def approve() -> HumanSignal:
    return HumanSignal.approve("alice")


# A streaming run (streaming_run.rs).


def greeting() raises -> CompiledGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_streaming_node("Greet", greet)
    return graph.compile()


def test_a_streaming_run_gives_its_chunks_then_its_result() raises:
    var streamed = stream(greeting(), job())

    assert_equal(tokens_from(streamed.chunks, "Greet"), ["hello"])
    assert_equal(completed(streamed.result).who, "hello")


def test_a_streaming_runs_chunks_come_first_then_its_result() raises:
    var streamed = stream(greeting(), job())

    var types = List[String]()
    for chunk in streamed.chunks:
        types.append(chunk.chunk_type)
    assert_equal(
        types,
        [
            StreamChunkType.NODE_START,
            StreamChunkType.TOKEN,
            StreamChunkType.NODE_END,
        ],
    )
    assert_true(streamed.result.is_completed())


def test_the_result_reads_past_the_chunks_nobody_received() raises:
    var graph = greeting()
    var store = InMemoryCheckpointStore()
    var run = graph.run_streaming("t", job(), store)

    assert_true(run^.result().is_completed())


def test_the_result_reads_past_a_full_channel_nobody_reads() raises:
    # 3000 tokens is past the channel's bound: the run would wait for a reader, so the result
    # reads and drops them.
    var graph = StateGraph[Job]()
    graph.add_streaming_node("Talk", talk_3000)
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    var run = compiled.run_streaming("t", job(), store)

    assert_true(run^.result().is_completed())


def test_a_streaming_resume_returns_the_same_shape() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Ask", same)
    graph.add_streaming_node("Greet", greet)
    graph.add_edge("Ask", "Greet")
    graph.add_interrupt_boundary("Ask")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    assert_true(compiled.run("t", job(), store).is_interrupted())

    var resumed = resume(compiled, store, approve())

    assert_equal(tokens_from(resumed.chunks, "Greet"), ["hello"])
    assert_true(resumed.result.is_completed())


def test_dropping_a_streaming_run_closes_its_stream_and_waits_for_the_run() raises:
    # Mojo's own: no reader, and no result taken, so the node's next chunk is refused and the run
    # fails there, as a Rust node's emit fails once the receiver is dropped.
    var graph = StateGraph[Job]()
    graph.add_streaming_node("Talk", talk_3000)
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    var run = compiled.run_streaming("t", job(), store)
    _ = run^

    var saved = store.load("t")
    assert_true(Bool(saved), "dropping the run waits for it to save")
    var checkpoint = saved.value().copy()
    assert_equal(checkpoint.levels[0].next_node.value(), "Talk")
    assert_true(
        "ChannelClosed" in checkpoint.levels[0].metadata.value()["error"]
    )


# Engine chunks (checkpoint.rs, hop_limit.rs, node_context.rs, run_metadata.rs).


def test_every_node_streams_its_start_and_end_and_a_plain_one_nothing_else() raises:
    var graph = StateGraph[Job]()
    graph.add_streaming_node("Greet", greet)
    graph.add_node("Done", note_finish)
    graph.add_edge("Greet", "Done")

    var streamed = stream(graph.compile(), job())

    _ = completed(streamed.result)
    assert_equal(
        shape(streamed.chunks),
        [
            item(StreamChunkType.NODE_START, "Greet", "Greet"),
            item(StreamChunkType.TOKEN, "Greet", "hello"),
            item(StreamChunkType.NODE_END, "Greet", "Greet"),
            item(StreamChunkType.NODE_START, "Done", "Done"),
            item(StreamChunkType.NODE_END, "Done", "Done"),
        ],
    )


def test_a_plain_run_of_a_graph_with_a_streaming_node_fails_at_that_node() raises:
    var graph = greeting()
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", job(), store)

    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    assert_equal(result.error.value().message, "node 'Greet'" + NOT_STREAMING)
    assert_false(Bool(store.load("t")), "a refused node saves nothing")
    # A run with no thread refuses it too.
    assert_equal(
        graph.run(job()).error.value().message, "node 'Greet'" + NOT_STREAMING
    )


def gateway(var j: Job) raises NodeError -> Job:
    raise NodeError.transient("gateway timeout")


def test_a_fallible_node_that_gives_up_streams_an_error_and_no_end() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Charge", gateway)
    graph.add_node("Fallback", note_finish)
    graph.set_recovery_policy(
        "Charge", RecoveryPolicy.retry(1).with_fallback("Fallback")
    )

    var streamed = stream(graph.compile(), job())

    _ = completed(streamed.result)
    assert_equal(
        of_type(streamed.chunks, StreamChunkType.ERROR),
        [item(StreamChunkType.ERROR, "Charge", "gateway timeout")],
    )
    assert_equal(
        of_type(streamed.chunks, StreamChunkType.RETRY),
        [item(StreamChunkType.RETRY, "Charge", "gateway timeout")],
    )
    assert_equal(count(streamed.chunks, StreamChunkType.NODE_END, "Charge"), 0)
    assert_equal(
        count(streamed.chunks, StreamChunkType.NODE_END, "Fallback"), 1
    )


def test_a_streaming_run_sends_nothing_for_a_node_the_hop_limit_refuses() raises:
    var graph = StateGraph[Job]()
    graph.add_node("A", same)
    graph.add_node("B", same)
    graph.add_edge("A", "B")
    graph.add_node("Done", note_finish)
    graph.add_conditional_edge("B", "A", back)
    graph.add_edge("B", "Done")
    var compiled = graph.compile_with(CompileOptions().with_max_node_hops(2))

    var streamed = stream(compiled, job())

    assert_equal(
        streamed.result.error.value().message,
        "hop limit of 2 reached: node 'A' would be hop 3",
    )
    var started = List[String]()
    for chunk in streamed.chunks:
        if chunk.chunk_type == StreamChunkType.NODE_START:
            started.append(chunk.node_name)
    assert_equal(started, ["A", "B"])


def record_stream(var j: Job, context: NodeContext) -> Job:
    if context.stream():
        _ = probe(j.probe)[].with_stream.fetch_add(1)
    else:
        _ = probe(j.probe)[].without_stream.fetch_add(1)
    return j^


def test_the_stream_is_in_a_nodes_context_exactly_when_the_run_streams() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Load", record_stream)
    var compiled = graph.compile()
    var start = job()
    var address = start.probe
    var store = InMemoryCheckpointStore()

    _ = completed(compiled.run("t", start.copy(), store))
    var streamed = stream(compiled, start^)

    _ = completed(streamed.result)
    assert_equal(probe(address)[].without_stream.load(), 1)
    assert_equal(probe(address)[].with_stream.load(), 1)


def write_through_context(var j: Job, context: NodeContext) raises -> Job:
    if not context.stream():
        raise Error("no stream")
    context.stream().value().emit_token("from " + context.node_path())
    return j^


def test_a_node_that_takes_a_context_streams_through_it() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Load", write_through_context)

    var streamed = stream(graph.compile(), job())

    _ = completed(streamed.result)
    assert_equal(tokens_from(streamed.chunks, "Load"), ["from Load"])


def test_a_streaming_run_with_a_reserved_key_is_refused() raises:
    var graph = greeting()
    var store = InMemoryCheckpointStore()

    var run = graph.run_streaming_with(
        "t", job(), store, RunOptions().with_metadata("attempts", "x")
    )
    var chunks = drain(run)
    var result = run^.result()

    assert_equal(len(chunks), 0)
    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    assert_false(Bool(store.load("t")))


# Cancellation (cancellation.rs).


def slow(var j: Job, context: NodeContext) -> Job:
    """Says it started, then waits until its token is cancelled."""
    var p = probe(j.probe)
    _ = p[].started.fetch_add(1)
    var token = context.cancellation()
    var until = now_milliseconds() + PATIENCE_MS
    while not token.is_cancelled() and now_milliseconds() < until:
        sleep(0.002)
    return logged(j^, "slow")


def test_a_cancelled_stream_ends_with_no_node_end_for_the_stopped_node() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Prepare", note_prepare)
    graph.add_node("Slow", slow)
    graph.add_node("Finish", note_finish)
    graph.add_edge("Prepare", "Slow")
    graph.add_edge("Slow", "Finish")
    var compiled = graph.compile()
    var token = CancellationToken()
    var start = job()
    var address = start.probe
    var store = InMemoryCheckpointStore()

    var run = compiled.run_streaming_with(
        "t", start^, store, RunOptions().with_cancellation(token)
    )
    assert_true(wait_until(probe(address), 0))
    token.cancel()
    var chunks = drain(run)
    var result = run^.result()

    assert_equal(result.cancellation.value().node, "Slow")
    var seen = List[String]()
    for chunk in chunks:
        seen.append(chunk.chunk_type + " " + chunk.node_name)
    assert_equal(
        seen,
        [
            StreamChunkType.NODE_START + " Prepare",
            StreamChunkType.NODE_END + " Prepare",
            StreamChunkType.NODE_START + " Slow",
        ],
    )


struct SavedStore(CheckpointStore):
    """An in-memory store that tells its probe when it saved."""

    var inner: InMemoryCheckpointStore
    var probe: Int

    def __init__(out self, probe: Int):
        self.inner = InMemoryCheckpointStore()
        self.probe = probe

    def save(mut self, var checkpoint: Checkpoint) raises:
        self.inner.save(checkpoint^)
        _ = probe(self.probe)[].saved.fetch_add(1)

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        return self.inner.load(thread_id)


def fill_leaving(var j: Job, context: NodeContext, room: Int) raises -> Job:
    """Fills the channel but `room` chunks: `Prepare`'s start and end and this node's start are
    in already."""
    if not context.stream():
        raise Error("no stream")
    var stream = context.stream().value().copy()
    for _ in range(DEFAULT_CHANNEL_CAPACITY - 3 - room):
        stream.emit_token("token")
    _ = probe(j.probe)[].returned.fetch_add(1)
    return logged(j^, "slow")


def fill(var j: Job, context: NodeContext) raises -> Job:
    return fill_leaving(j^, context, 0)


def fill_but_one(var j: Job, context: NodeContext) raises -> Job:
    """Leaves room for this node's NODE_END, and none for the next node's NODE_START.
    """
    return fill_leaving(j^, context, 1)


def test_a_cancelled_run_doesnt_wait_on_a_full_stream_to_send_its_own_chunks() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Prepare", note_prepare)
    graph.add_node("Slow", fill)
    graph.add_node("Finish", note_finish)
    graph.add_edge("Prepare", "Slow")
    graph.add_edge("Slow", "Finish")
    var compiled = graph.compile()
    var token = CancellationToken()
    var start = job()
    var address = start.probe
    var store = SavedStore(address)

    # The reader stopped reading, then cancelled: the node's NODE_END has no room.
    var run = compiled.run_streaming_with(
        "t", start^, store, RunOptions().with_cancellation(token)
    )
    assert_true(wait_until(probe(address), 1))
    sleep(0.05)
    token.cancel()
    assert_true(
        wait_until(probe(address), 2), "the run waited for a reader to save"
    )
    var result = run^.result()

    assert_equal(result.cancellation.value().node, "Finish")
    assert_equal(result.state.value().log, ["prepare", "slow"])


def test_a_run_stopped_while_a_node_start_waits_for_room_never_starts_that_node() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Prepare", note_prepare)
    graph.add_node("Slow", fill_but_one)
    graph.add_node("Finish", counted_finish)
    graph.add_edge("Prepare", "Slow")
    graph.add_edge("Slow", "Finish")
    var compiled = graph.compile()
    var token = CancellationToken()
    var start = job()
    var address = start.probe
    var store = SavedStore(address)

    # `Slow`'s NODE_END fills the channel, so `Finish`'s NODE_START waits, until the cancel.
    var run = compiled.run_streaming_with(
        "t",
        start^,
        store,
        RunOptions().with_cancellation(token).with_max_node_hops(10),
    )
    assert_true(wait_until(probe(address), 1))
    sleep(0.05)
    token.cancel()
    assert_true(
        wait_until(probe(address), 2), "the run waited for a reader to save"
    )
    var chunks = drain(run)
    var result = run^.result()

    assert_equal(result.cancellation.value().node, "Finish")
    assert_equal(result.state.value().log, ["prepare", "slow"])
    assert_equal(len(chunks), DEFAULT_CHANNEL_CAPACITY)
    assert_equal(
        String(chunks[len(chunks) - 1]),
        item(StreamChunkType.NODE_END, "Slow", "Slow"),
    )
    # Cancelled before it started: two nodes started before it, as at the top of the loop.
    var saved = store.load("t").value().copy()
    assert_equal(saved.levels[0].metadata.value()["strata.hops"], "2")
    assert_equal(probe(address)[].ran.load(), 0, "Finish never ran")


# Parallel groups (parallel_streaming.rs).


def test_every_streaming_branch_reaches_the_reader_named_group_slash_branch() raises:
    var branches = (
        ParallelBranches[Job]()
        .streaming_branch("a", talker_a)
        .streaming_branch("b", talker_b)
    )

    var streamed = stream(gather_around(branches^), job())

    # Each branch's own tokens arrive whole and in order, however the two interleave.
    assert_equal(tokens_from(streamed.chunks, "Gather/a"), ["a0", "a1", "a2"])
    assert_equal(tokens_from(streamed.chunks, "Gather/b"), ["b0", "b1", "b2"])
    # The reducer still sees declaration order.
    assert_equal(completed(streamed.result).log, ["a", "b", "finish"])


def test_branch_tokens_arrive_between_the_groups_own_start_and_end() raises:
    var branches = (
        ParallelBranches[Job]()
        .streaming_branch("a", talker_a)
        .streaming_branch("b", talker_b)
    )

    var streamed = stream(gather_around(branches^), job())

    ref chunks = streamed.chunks
    var start = -1
    var end = -1
    var tokens = List[Int]()
    var started = List[String]()
    for i in range(len(chunks)):
        if chunks[i].chunk_type == StreamChunkType.NODE_START:
            started.append(chunks[i].node_name)
            if chunks[i].node_name == "Gather":
                start = i
        if (
            chunks[i].chunk_type == StreamChunkType.NODE_END
            and chunks[i].node_name == "Gather"
        ):
            end = i
        if chunks[i].chunk_type == StreamChunkType.TOKEN:
            tokens.append(i)
    assert_equal(len(tokens), 6)
    for i in tokens:
        assert_true(start < i and i < end)
    # Branches are not nodes: the group is still the only lifecycle pair.
    assert_equal(started, ["Gather", "Finish"])


def test_a_plain_branch_can_sit_beside_a_streaming_one_and_says_nothing() raises:
    var branches = (
        ParallelBranches[Job]()
        .streaming_branch("talk", talker_talk)
        .fallible_branch("quiet", quiet)
    )

    var streamed = stream(gather_around(branches^), job())

    assert_equal(
        tokens_from(streamed.chunks, "Gather/talk"), ["talk0", "talk1"]
    )
    assert_equal(len(tokens_from(streamed.chunks, "Gather/quiet")), 0)
    assert_equal(completed(streamed.result).log, ["talk", "quiet", "finish"])


def test_concurrent_producers_overrun_the_bounded_channel_and_nothing_is_dropped() raises:
    # 3 producers x 2000 tokens is well past the 1024-chunk channel, and the reader holds off
    # reading, so every branch ends up blocked in a send. Backpressure must pause them, not drop
    # tokens.
    var branches = (
        ParallelBranches[Job]()
        .streaming_branch("a", talker_many_a)
        .streaming_branch("b", talker_many_b)
        .streaming_branch("c", talker_many_c)
    )
    var graph = gather_around(branches^)
    var store = InMemoryCheckpointStore()

    var run = graph.run_streaming("t", job(), store)
    sleep(0.2)
    var chunks = drain(run)

    assert_equal(completed(run^.result()).log, ["a", "b", "c", "finish"])
    for label in ["a", "b", "c"]:
        var expected = List[String]()
        for i in range(2000):
            expected.append(String(label) + String(i))
        assert_equal(tokens_from(chunks, "Gather/" + String(label)), expected)


def test_a_plain_run_refuses_a_group_with_a_streaming_branch_before_running_any_of_it() raises:
    var branches = (
        ParallelBranches[Job]()
        .fallible_branch("plain", counted_plain)
        .streaming_branch("talk", talker_talk)
    )
    var graph = gather_around(branches^)
    var start = job()
    var address = start.probe
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", start^, store)

    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    assert_equal(result.error.value().message, "node 'Gather'" + CHILD_STREAMS)
    assert_equal(probe(address)[].ran.load(), 0)


def test_a_retry_is_announced_before_the_streaming_branches_run_again() raises:
    var branches = ParallelBranches[Job]().streaming_branch("flaky", flaky_once)

    var streamed = stream(
        gather_around(branches^, RecoveryPolicy.retry(2)), job()
    )

    _ = completed(streamed.result)
    assert_equal(
        shape_under(streamed.chunks, "Gather"),
        [
            item(StreamChunkType.NODE_START, "Gather", "Gather"),
            item(StreamChunkType.TOKEN, "Gather/flaky", "try1"),
            # The group's own name, and the failed attempt's message.
            item(StreamChunkType.RETRY, "Gather", "branch 'flaky': timeout"),
            item(StreamChunkType.TOKEN, "Gather/flaky", "try2"),
            item(StreamChunkType.NODE_END, "Gather", "Gather"),
        ],
    )


def test_a_group_that_gives_up_streams_an_error_not_another_retry() raises:
    var branches = ParallelBranches[Job]().streaming_branch("down", down)

    var streamed = stream(
        gather_around(branches^, RecoveryPolicy.retry(1)), job()
    )

    ref error = streamed.result.error.value()
    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.attempts, 2)
    # Two attempts: one retry between them, and one error once the second gave up.
    assert_equal(len(of_type(streamed.chunks, StreamChunkType.RETRY)), 1)
    assert_equal(len(of_type(streamed.chunks, StreamChunkType.ERROR)), 1)
    assert_equal(
        tokens_from(streamed.chunks, "Gather/down"), ["dialling", "dialling"]
    )


def rate_limited(var j: Job) raises NodeError -> Job:
    if probe(j.probe)[].attempts.fetch_add(1) < 2:
        raise NodeError.transient("rate limited")
    return j^


def test_any_retried_fallible_node_streams_a_retry_not_only_groups() raises:
    var graph = StateGraph[Job]()
    graph.add_fallible_node("Call", rate_limited)
    graph.set_recovery_policy("Call", RecoveryPolicy.retry(2))

    var streamed = stream(graph.compile(), job())

    _ = completed(streamed.result)
    assert_equal(
        of_type(streamed.chunks, StreamChunkType.RETRY),
        [
            item(StreamChunkType.RETRY, "Call", "rate limited"),
            item(StreamChunkType.RETRY, "Call", "rate limited"),
        ],
    )


def test_a_retry_that_is_never_needed_streams_no_retry() raises:
    var branches = ParallelBranches[Job]().streaming_branch("a", talker_a)

    var streamed = stream(
        gather_around(branches^, RecoveryPolicy.retry(3)), job()
    )

    assert_equal(len(of_type(streamed.chunks, StreamChunkType.RETRY)), 0)


def test_a_child_whose_group_has_only_plain_branches_needs_no_stream() raises:
    var child = StateGraph[Job]()
    child.add_parallel_group(
        "Fan", ParallelBranches[Job]().fallible_branch("a", quiet), concat
    )
    var compiled = child.compile()

    assert_false(compiled.needs_stream())
    var graph = StateGraph[Job]()
    graph.add_subgraph("Work", compiled, into_child, from_child)
    assert_false(graph.compile().needs_stream())


def test_re_adding_a_name_replaces_a_streaming_node_and_its_stream_requirement() raises:
    # Mojo's own, beside Rust's for a group and a subgraph.
    var graph = StateGraph[Job]()
    graph.add_streaming_node("Talk", talk_x)
    graph.add_node("Talk", note_plain)
    var store = InMemoryCheckpointStore()

    var state = completed(graph.compile().run("t", job(), store))

    assert_equal(state.log, ["plain"])


def test_re_adding_a_name_replaces_a_streaming_group_and_its_stream_requirement() raises:
    var graph = StateGraph[Job]()
    graph.add_parallel_group(
        "Gather",
        ParallelBranches[Job]().streaming_branch("talk", talker_talk),
        concat,
    )
    graph.add_node("Gather", note_plain)
    var store = InMemoryCheckpointStore()

    # A plain run is fine now: nothing in the graph needs a stream.
    var state = completed(graph.compile().run("t", job(), store))

    assert_equal(state.log, ["plain"])


# Subgraphs (subgraph_streaming.rs).


def talking_child() raises -> CompiledGraph[Job]:
    var child = StateGraph[Job]()
    child.add_streaming_node("Talk", talk_hello)
    return child.compile()


def test_a_child_streaming_node_reaches_the_reader_named_subgraph_slash_node() raises:
    var streamed = stream(parent_around(talking_child()), job())

    assert_equal(completed(streamed.result).log, ["before", "talk", "finish"])
    assert_equal(
        shape(streamed.chunks),
        [
            item(StreamChunkType.NODE_START, "Before", "Before"),
            item(StreamChunkType.NODE_END, "Before", "Before"),
            item(StreamChunkType.NODE_START, "Work", "Work"),
            item(StreamChunkType.NODE_START, "Work/Talk", "Talk"),
            item(StreamChunkType.TOKEN, "Work/Talk", "Hel"),
            item(StreamChunkType.TOKEN, "Work/Talk", "lo"),
            item(StreamChunkType.NODE_END, "Work/Talk", "Talk"),
            item(StreamChunkType.NODE_END, "Work", "Work"),
            item(StreamChunkType.NODE_START, "Finish", "Finish"),
            item(StreamChunkType.NODE_END, "Finish", "Finish"),
        ],
    )


def test_a_child_groups_streaming_branches_are_named_under_the_subgraph() raises:
    var child = StateGraph[Job]()
    child.add_parallel_group(
        "Fan",
        ParallelBranches[Job]()
        .streaming_branch("a", talker_a)
        .streaming_branch("b", talker_b),
        concat,
    )

    var streamed = stream(parent_around(child.compile()), job())

    _ = completed(streamed.result)
    assert_equal(tokens_from(streamed.chunks, "Work/Fan/a"), ["a0", "a1", "a2"])
    assert_equal(tokens_from(streamed.chunks, "Work/Fan/b"), ["b0", "b1", "b2"])
    # The group is a node of the child, so it has its own lifecycle pair.
    assert_equal(
        count(streamed.chunks, StreamChunkType.NODE_START, "Work/Fan"), 1
    )
    assert_equal(
        count(streamed.chunks, StreamChunkType.NODE_END, "Work/Fan"), 1
    )


def test_names_nest_through_a_grandchild() raises:
    var grandchild = StateGraph[Job]()
    grandchild.add_streaming_node("Talk", talk_deep)
    var child = StateGraph[Job]()
    child.add_subgraph("Inner", grandchild.compile(), into_child, from_child)

    var streamed = stream(parent_around(child.compile()), job())

    _ = completed(streamed.result)
    assert_equal(tokens_from(streamed.chunks, "Work/Inner/Talk"), ["deep"])
    assert_equal(
        shape_under(streamed.chunks, "Work"),
        [
            item(StreamChunkType.NODE_START, "Work", "Work"),
            item(StreamChunkType.NODE_START, "Work/Inner", "Inner"),
            item(StreamChunkType.NODE_START, "Work/Inner/Talk", "Talk"),
            item(StreamChunkType.TOKEN, "Work/Inner/Talk", "deep"),
            item(StreamChunkType.NODE_END, "Work/Inner/Talk", "Talk"),
            item(StreamChunkType.NODE_END, "Work/Inner", "Inner"),
            item(StreamChunkType.NODE_END, "Work", "Work"),
        ],
    )


def test_one_child_graph_reused_by_two_nodes_names_each_run_by_its_own_node() raises:
    var child = StateGraph[Job]()
    child.add_streaming_node("Talk", talk_hi)
    var compiled = child.compile()
    var graph = StateGraph[Job]()
    graph.add_subgraph("First", compiled, into_child, from_child)
    graph.add_subgraph("Second", compiled, into_child, from_child)
    graph.add_edge("First", "Second")

    var streamed = stream(graph.compile(), job())

    _ = completed(streamed.result)
    assert_equal(tokens_from(streamed.chunks, "First/Talk"), ["hi"])
    assert_equal(tokens_from(streamed.chunks, "Second/Talk"), ["hi"])


def test_a_plain_run_refuses_a_subgraph_whose_child_streams_before_running_any_of_it() raises:
    var child = StateGraph[Job]()
    child.add_node("Setup", counted_setup)
    child.add_streaming_node("Talk", talk_x)
    child.add_edge("Setup", "Talk")
    var graph = parent_around(child.compile())
    var start = job()
    var address = start.probe
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", start^, store)

    assert_equal(result.error.value().kind, EXECUTION_ABORTED)
    assert_equal(result.error.value().message, "node 'Work'" + CHILD_STREAMS)
    assert_equal(probe(address)[].ran.load(), 0, "no part of the child ran")


def test_a_plain_run_refuses_a_streaming_grandchild_at_the_outermost_subgraph_node() raises:
    var grandchild = StateGraph[Job]()
    grandchild.add_streaming_node("Talk", talk_x)
    var child = StateGraph[Job]()
    child.add_node("Setup", counted_setup)
    child.add_subgraph("Inner", grandchild.compile(), into_child, from_child)
    child.add_edge("Setup", "Inner")
    var graph = parent_around(child.compile())
    var start = job()
    var address = start.probe
    var store = InMemoryCheckpointStore()

    var result = graph.run("t", start^, store)

    assert_equal(result.error.value().message, "node 'Work'" + CHILD_STREAMS)
    assert_equal(probe(address)[].ran.load(), 0)


def test_a_child_group_with_only_plain_branches_still_runs_under_a_plain_run() raises:
    var child = StateGraph[Job]()
    child.add_parallel_group(
        "Fan", ParallelBranches[Job]().fallible_branch("a", fresh), concat
    )
    var store = InMemoryCheckpointStore()

    var state = completed(parent_around(child.compile()).run("t", job(), store))

    assert_equal(state.log, ["before", "finish"])


def test_re_adding_the_name_replaces_a_streaming_subgraph_and_its_stream_requirement() raises:
    var graph = StateGraph[Job]()
    graph.add_subgraph("Work", talking_child(), into_child, from_child)
    graph.add_node("Work", note_plain)
    var store = InMemoryCheckpointStore()

    var state = completed(graph.compile().run("t", job(), store))

    assert_equal(state.log, ["plain"])


comptime CHILD_FAILURE = (
    "subgraph 'Work' failed at 'Fan' after 1 attempt(s): branch 'flaky':"
    " timeout"
)


def test_a_retry_of_the_subgraph_is_announced_before_the_child_streams_again() raises:
    var graph = parent_around(flaky_child(False), RecoveryPolicy.retry(2))

    var streamed = stream(graph, job())

    _ = completed(streamed.result)
    assert_equal(
        shape_under(streamed.chunks, "Work"),
        [
            item(StreamChunkType.NODE_START, "Work", "Work"),
            item(StreamChunkType.NODE_START, "Work/Fan", "Fan"),
            item(StreamChunkType.TOKEN, "Work/Fan/flaky", "try1"),
            # The child's group gave up (it has no policy of its own)...
            item(StreamChunkType.ERROR, "Work/Fan", "branch 'flaky': timeout"),
            # ...and the parent's policy runs the whole child again. The retry is the parent's
            # own node, with the child's failure.
            item(StreamChunkType.RETRY, "Work", CHILD_FAILURE),
            item(StreamChunkType.NODE_START, "Work/Fan", "Fan"),
            item(StreamChunkType.TOKEN, "Work/Fan/flaky", "try2"),
            item(StreamChunkType.NODE_END, "Work/Fan", "Fan"),
            item(StreamChunkType.NODE_END, "Work", "Work"),
        ],
    )


def test_a_childs_own_retry_is_announced_under_the_childs_node_not_the_subgraphs() raises:
    var graph = parent_around(flaky_child(False, RecoveryPolicy.retry(1)))

    var streamed = stream(graph, job())

    _ = completed(streamed.result)
    assert_equal(count(streamed.chunks, StreamChunkType.RETRY, "Work/Fan"), 1)
    assert_equal(count(streamed.chunks, StreamChunkType.RETRY, "Work"), 0)
    assert_equal(
        tokens_from(streamed.chunks, "Work/Fan/flaky"), ["try1", "try2"]
    )


def test_a_child_that_gives_up_streams_an_error_for_its_node_then_one_for_the_subgraph() raises:
    var streamed = stream(parent_around(flaky_child(True)), job())

    assert_equal(streamed.result.error.value().kind, NODE_FAILED)
    assert_equal(streamed.result.error.value().node, "Work")
    assert_equal(
        of_type(streamed.chunks, StreamChunkType.ERROR),
        [
            item(StreamChunkType.ERROR, "Work/Fan", "branch 'flaky': timeout"),
            item(StreamChunkType.ERROR, "Work", CHILD_FAILURE),
        ],
    )
    # Neither node completed.
    assert_equal(
        count(streamed.chunks, StreamChunkType.NODE_END, "Work/Fan"), 0
    )
    assert_equal(count(streamed.chunks, StreamChunkType.NODE_END, "Work"), 0)


def test_a_child_streaming_past_the_channel_bound_loses_no_tokens() raises:
    var child = StateGraph[Job]()
    child.add_streaming_node("Talk", talk_3000)
    var graph = parent_around(child.compile())
    var store = InMemoryCheckpointStore()

    var run = graph.run_streaming("t", job(), store)
    sleep(0.2)
    var chunks = drain(run)

    _ = completed(run^.result())
    var expected = List[String]()
    for i in range(3000):
        expected.append(String(i))
    assert_equal(tokens_from(chunks, "Work/Talk"), expected)


def reviewed_draft() raises -> CompiledGraph[Job]:
    """`Draft` (streams, and is a boundary) -> `Publish`."""
    var child = StateGraph[Job]()
    child.add_streaming_node("Draft", draft_v1)
    child.add_node("Publish", note_publish)
    child.add_edge("Draft", "Publish")
    child.add_interrupt_boundary("Draft")
    return child.compile()


def test_a_child_that_freezes_has_streamed_up_to_the_boundary_and_its_node_never_ends() raises:
    var streamed = stream(parent_around(reviewed_draft()), job())

    assert_equal(streamed.result.interruption.value().suspended_node, "Work")
    assert_equal(
        shape_under(streamed.chunks, "Work"),
        [
            item(StreamChunkType.NODE_START, "Work", "Work"),
            item(StreamChunkType.NODE_START, "Work/Draft", "Draft"),
            item(StreamChunkType.TOKEN, "Work/Draft", "v1"),
            item(StreamChunkType.NODE_END, "Work/Draft", "Draft"),
        ],
    )


def test_a_streamed_child_that_froze_after_its_streaming_can_be_resumed() raises:
    var graph = parent_around(reviewed_draft())
    var store = InMemoryCheckpointStore()
    freeze(graph, store)

    # A plain resume isn't streamed, but the child's streaming node already ran.
    var state = completed(graph.resume("t", HumanSignal(), store))

    assert_equal(state.log, ["before", "draft", "publish", "finish"])


def test_a_resume_that_reaches_a_streaming_child_node_fails_there_like_a_flat_graph() raises:
    # The boundary comes first, so the streaming node is still ahead when the plain resume
    # (which has no stream) enters the child again.
    var child = StateGraph[Job]()
    child.add_node("Review", note_review)
    child.add_streaming_node("Talk", talk_x)
    child.add_edge("Review", "Talk")
    child.add_interrupt_boundary("Review")
    var graph = parent_around(child.compile())
    var store = InMemoryCheckpointStore()
    freeze(graph, store)

    var result = graph.resume("t", HumanSignal(), store)

    # A child failure that isn't a node failure is its message, after the subgraph's name, and
    # the parent's failed checkpoint keeps it.
    var message = String("subgraph 'Work': node 'Talk'") + NOT_STREAMING
    assert_equal(result.error.value().kind, NODE_FAILED)
    assert_equal(result.error.value().node, "Work")
    assert_equal(result.error.value().message, message)
    var failed = store.load("t").value().copy()
    assert_equal(failed.levels[0].metadata.value()["error"], message)


# Resuming (resume_streaming.rs).


def flat_graph() raises -> CompiledGraph[Job]:
    """`Start` -> `Review` (boundary) -> `Talk` (streams) -> `Finish`."""
    var graph = StateGraph[Job]()
    graph.add_node("Start", note_start)
    graph.add_node("Review", note_review)
    graph.add_streaming_node("Talk", talk_hello)
    graph.add_node("Finish", note_finish)
    graph.add_edge("Start", "Review")
    graph.add_edge("Review", "Talk")
    graph.add_edge("Talk", "Finish")
    graph.add_interrupt_boundary("Review")
    return graph.compile()


def test_a_streaming_node_after_the_boundary_streams_on_resume() raises:
    var graph = flat_graph()
    var store = InMemoryCheckpointStore()
    freeze(graph, store)

    var resumed = resume(graph, store, approve())

    assert_equal(
        completed(resumed.result).log, ["start", "review", "talk", "finish"]
    )
    # The stream starts at the node resumed into; `Start` and `Review` ran before the freeze
    # and aren't repeated.
    assert_equal(
        shape(resumed.chunks),
        [
            item(StreamChunkType.NODE_START, "Talk", "Talk"),
            item(StreamChunkType.TOKEN, "Talk", "Hel"),
            item(StreamChunkType.TOKEN, "Talk", "lo"),
            item(StreamChunkType.NODE_END, "Talk", "Talk"),
            item(StreamChunkType.NODE_START, "Finish", "Finish"),
            item(StreamChunkType.NODE_END, "Finish", "Finish"),
        ],
    )


def test_the_humans_overrides_are_applied_before_the_streaming_node_runs() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Review", note_review)
    graph.add_streaming_node("Talk", talk_who)
    graph.add_edge("Review", "Talk")
    graph.add_interrupt_boundary("Review")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    freeze(compiled, store)

    var resumed = resume(
        compiled, store, approve().with_override("who", "alice")
    )

    assert_equal(completed(resumed.result).who, "alice")
    assert_equal(tokens_from(resumed.chunks, "Talk"), ["alice"])


def test_resuming_a_thread_with_no_checkpoint_fails_and_the_stream_ends_empty() raises:
    var store = InMemoryCheckpointStore()

    var resumed = resume(flat_graph(), store, approve())

    assert_equal(len(resumed.chunks), 0)
    assert_equal(resumed.result.error.value().kind, EXECUTION_ABORTED)
    assert_equal(
        resumed.result.error.value().message,
        "no checkpoint found for thread 't'",
    )


def test_a_checkpoint_can_only_be_resumed_once() raises:
    var graph = flat_graph()
    var store = InMemoryCheckpointStore()
    freeze(graph, store)
    _ = completed(resume(graph, store, approve()).result)

    var again = resume(graph, store, approve())

    assert_equal(len(again.chunks), 0)
    assert_equal(
        again.result.error.value().message,
        "checkpoint for thread 't' was already resumed",
    )


def test_a_streamed_resume_that_reaches_a_second_boundary_freezes_and_resumes_again() raises:
    # `Review` -> `Draft` (streams, boundary) -> `Publish` (streams).
    var graph = StateGraph[Job]()
    graph.add_node("Review", note_review)
    graph.add_streaming_node("Draft", draft_v1)
    graph.add_streaming_node("Publish", publish_final)
    graph.add_edge("Review", "Draft")
    graph.add_edge("Draft", "Publish")
    graph.add_interrupt_boundary("Review")
    graph.add_interrupt_boundary("Draft")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    freeze(compiled, store)

    var first = resume(compiled, store, approve())
    assert_equal(first.result.interruption.value().suspended_node, "Draft")
    assert_equal(
        shape(first.chunks),
        [
            item(StreamChunkType.NODE_START, "Draft", "Draft"),
            item(StreamChunkType.TOKEN, "Draft", "v1"),
            item(StreamChunkType.NODE_END, "Draft", "Draft"),
        ],
    )

    var second = resume(compiled, store, approve())
    assert_equal(completed(second.result).log, ["review", "draft", "publish"])
    assert_equal(tokens_from(second.chunks, "Publish"), ["final"])


def test_a_resumed_streaming_node_past_the_channel_bound_loses_no_tokens() raises:
    var graph = StateGraph[Job]()
    graph.add_node("Review", note_review)
    graph.add_streaming_node("Talk", talk_3000)
    graph.add_edge("Review", "Talk")
    graph.add_interrupt_boundary("Review")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    freeze(compiled, store)

    var run = compiled.resume_streaming("t", approve(), store)
    sleep(0.2)
    var chunks = drain(run)

    _ = completed(run^.result())
    var expected = List[String]()
    for i in range(3000):
        expected.append(String(i))
    assert_equal(tokens_from(chunks, "Talk"), expected)


def reviewed_child() raises -> CompiledGraph[Job]:
    """`Review` (boundary) -> `Talk` (streams)."""
    var child = StateGraph[Job]()
    child.add_node("Review", note_review)
    child.add_streaming_node("Talk", talk_hello)
    child.add_edge("Review", "Talk")
    child.add_interrupt_boundary("Review")
    return child.compile()


def test_a_child_streaming_node_after_its_boundary_streams_on_resume_under_the_subgraph() raises:
    var graph = parent_around(reviewed_child())
    var store = InMemoryCheckpointStore()
    freeze(graph, store)

    var resumed = resume(graph, store, approve())

    assert_equal(
        completed(resumed.result).log, ["before", "review", "talk", "finish"]
    )
    assert_equal(
        shape(resumed.chunks),
        [
            # The subgraph node starts again: its first NODE_START, from the run that froze,
            # never got a NODE_END.
            item(StreamChunkType.NODE_START, "Work", "Work"),
            # The child resumes at `Talk`; `Review` isn't repeated.
            item(StreamChunkType.NODE_START, "Work/Talk", "Talk"),
            item(StreamChunkType.TOKEN, "Work/Talk", "Hel"),
            item(StreamChunkType.TOKEN, "Work/Talk", "lo"),
            item(StreamChunkType.NODE_END, "Work/Talk", "Talk"),
            item(StreamChunkType.NODE_END, "Work", "Work"),
            item(StreamChunkType.NODE_START, "Finish", "Finish"),
            item(StreamChunkType.NODE_END, "Finish", "Finish"),
        ],
    )


def test_names_nest_through_a_grandchild_on_resume() raises:
    var child = StateGraph[Job]()
    child.add_subgraph("Inner", reviewed_child(), into_child, from_child)
    var graph = parent_around(child.compile())
    var store = InMemoryCheckpointStore()
    freeze(graph, store)

    var resumed = resume(graph, store, approve())

    _ = completed(resumed.result)
    assert_equal(tokens_from(resumed.chunks, "Work/Inner/Talk"), ["Hel", "lo"])
    var kinds = List[String]()
    for chunk in resumed.chunks:
        if chunk.node_name == "Work" or chunk.node_name.startswith("Work/"):
            kinds.append(chunk.chunk_type + " " + chunk.node_name)
    assert_equal(
        kinds,
        [
            StreamChunkType.NODE_START + " Work",
            StreamChunkType.NODE_START + " Work/Inner",
            StreamChunkType.NODE_START + " Work/Inner/Talk",
            StreamChunkType.TOKEN + " Work/Inner/Talk",
            StreamChunkType.TOKEN + " Work/Inner/Talk",
            StreamChunkType.NODE_END + " Work/Inner/Talk",
            StreamChunkType.NODE_END + " Work/Inner",
            StreamChunkType.NODE_END + " Work",
        ],
    )


def test_the_humans_overrides_reach_the_childs_state_before_it_streams() raises:
    var child = StateGraph[Job]()
    child.add_node("Review", note_review)
    child.add_streaming_node("Talk", talk_who)
    child.add_edge("Review", "Talk")
    child.add_interrupt_boundary("Review")
    var graph = parent_around(child.compile())
    var store = InMemoryCheckpointStore()
    freeze(graph, store)

    var resumed = resume(graph, store, approve().with_override("who", "alice"))

    _ = completed(resumed.result)
    assert_equal(tokens_from(resumed.chunks, "Work/Talk"), ["alice"])


def test_a_retry_after_a_streamed_resume_reruns_the_child_from_the_boundary_not_the_start() raises:
    # `Review` (boundary, counted) -> `Fan` (a streaming branch that fails once).
    var child = StateGraph[Job]()
    child.add_node("Review", counted_review)
    child.add_parallel_group(
        "Fan",
        ParallelBranches[Job]().streaming_branch("flaky", flaky_once),
        concat,
    )
    child.add_edge("Review", "Fan")
    child.add_interrupt_boundary("Review")
    var graph = parent_around(child.compile(), RecoveryPolicy.retry(2))
    var start = job()
    var address = start.probe
    var store = InMemoryCheckpointStore()
    var frozen = stream_into(graph, start^, store)
    assert_true(frozen.result.is_interrupted())

    var resumed = resume(graph, store, approve())

    _ = completed(resumed.result)
    assert_equal(probe(address)[].ran.load(), 1, "the human isn't asked twice")
    assert_equal(
        shape_under(resumed.chunks, "Work"),
        [
            item(StreamChunkType.NODE_START, "Work", "Work"),
            item(StreamChunkType.NODE_START, "Work/Fan", "Fan"),
            item(StreamChunkType.TOKEN, "Work/Fan/flaky", "try1"),
            item(StreamChunkType.ERROR, "Work/Fan", "branch 'flaky': timeout"),
            item(StreamChunkType.RETRY, "Work", CHILD_FAILURE),
            item(StreamChunkType.NODE_START, "Work/Fan", "Fan"),
            item(StreamChunkType.TOKEN, "Work/Fan/flaky", "try2"),
            item(StreamChunkType.NODE_END, "Work/Fan", "Fan"),
            item(StreamChunkType.NODE_END, "Work", "Work"),
        ],
    )


def test_a_child_that_freezes_again_after_a_streamed_resume_resumes_streaming_again() raises:
    # `Review` (boundary) -> `Draft` (streams, boundary) -> `Publish` (streams).
    var child = StateGraph[Job]()
    child.add_node("Review", note_review)
    child.add_streaming_node("Draft", draft_v1)
    child.add_streaming_node("Publish", publish_final)
    child.add_edge("Review", "Draft")
    child.add_edge("Draft", "Publish")
    child.add_interrupt_boundary("Review")
    child.add_interrupt_boundary("Draft")
    var graph = parent_around(child.compile())
    var store = InMemoryCheckpointStore()
    freeze(graph, store)

    var first = resume(graph, store, approve())
    assert_equal(first.result.interruption.value().suspended_node, "Work")
    assert_equal(tokens_from(first.chunks, "Work/Draft"), ["v1"])
    assert_equal(count(first.chunks, StreamChunkType.NODE_END, "Work"), 0)

    var second = resume(graph, store, approve())
    assert_equal(
        completed(second.result).log,
        ["before", "review", "draft", "publish", "finish"],
    )
    assert_equal(tokens_from(second.chunks, "Work/Publish"), ["final"])


# Maps (map.rs).


def items_of(j: Job) -> List[String]:
    return j.items.copy()


def itself(item: String) -> String:
    return item


def start_item(j: Job, var item: String) -> Job:
    return Job(List[String](), item, List[String](), j.probe)


def keep(j: Job, var children: List[Job]) -> Job:
    return j.copy()


def speaker() raises -> CompiledGraph[Job]:
    var child = StateGraph[Job]()
    child.add_streaming_node("speak", speak)
    return child.compile()


def investigation() raises -> CompiledGraph[Job]:
    var graph = StateGraph[Job]()
    graph.add_map_with(
        "Investigate",
        items_of,
        itself,
        speaker(),
        start_item,
        keep,
        MapOptions[Job]().with_max_concurrency(1),
    )
    return graph.compile()


def test_item_chunks_stream_under_the_item_path() raises:
    var start = job()
    start.items = ["a", "b"]

    var streamed = stream(investigation(), start^)

    _ = completed(streamed.result)
    var tokens = List[String]()
    for chunk in streamed.chunks:
        if chunk.chunk_type == StreamChunkType.TOKEN:
            tokens.append(chunk.node_name + "=" + chunk.content)
    assert_equal(tokens, ["Investigate/a/speak=a", "Investigate/b/speak=b"])
    assert_equal(
        shape_under(streamed.chunks, "Investigate/a"),
        [
            item(StreamChunkType.NODE_START, "Investigate/a/speak", "speak"),
            item(StreamChunkType.TOKEN, "Investigate/a/speak", "a"),
            item(StreamChunkType.NODE_END, "Investigate/a/speak", "speak"),
        ],
    )


def test_a_plain_run_refuses_a_map_whose_child_streams() raises:
    var start = job()
    start.items = ["a"]
    var store = InMemoryCheckpointStore()

    var result = investigation().run("t", start^, store)

    assert_equal(
        result.error.value().message, "node 'Investigate'" + CHILD_STREAMS
    )


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
