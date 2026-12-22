"""Token streaming (STRATA-SPEC-001), a port of Rust's `strata-core/src/streaming.rs` at Strata
v1.0.0.

A streaming run (`CompiledGraph.run_streaming`, `resume_streaming`) hands its caller chunks as the
graph runs, through one bounded channel per run: what a node writes (`StreamContext.emit_token`)
and what the engine says about each node (`NODE_START`, `NODE_END`, `RETRY`, `ERROR`). A node
writes through a `StreamContext` named after it, which a streaming node's handler is given and a
node that takes a `NodeContext` finds in `stream()`. Chunks are named by path: `<group>/<branch>`
for a group's streaming branch, `<subgraph>/<node>` inside a subgraph, `<map>/<key>/<node>`
inside a map's item, to any depth.

The channel holds `DEFAULT_CHANNEL_CAPACITY` (1024) unread chunks. A send into a full one waits
for the reader, so a node that writes faster than its reader reads is paused, never dropped, as
Rust's bounded `mpsc` channel does. Rust's handlers are async or sync; this engine's are sync, so
`emit_token` is Rust's `emit_token_blocking`. Once the run ends the channel is closed, and an emit
raises `ChannelClosed`, as it does once the reader is gone.

`StreamingRun` is what a streaming run returns: the run goes on a thread of its own
(`_streaming_main`), and the caller reads its chunks (`recv`) and then its result (`result`), the
store borrowed until then.
"""

from std.memory import Pointer
from std.sys import size_of

from strata._attempt import Stops
from strata._channel import (
    CLOSED,
    FULL,
    Channel,
    RawChunk,
    join_thread,
    start_thread,
)
from strata._threads import _free, _malloc
from strata.context import RunOptions
from strata.graph import CompiledGraph
from strata.result import GraphExecutionResult
from strata.signal import HumanSignal
from strata.store import CheckpointStore


comptime DEFAULT_CHANNEL_CAPACITY = 1024
"""How many unread chunks a streaming run's channel holds before a send waits."""


struct StreamChunkType:
    """What a chunk is, as Rust's `StreamChunkType`."""

    comptime TOKEN = "token"
    """What a node wrote."""
    comptime NODE_START = "node_start"
    """A node is starting; the content is its name. Every node of a streaming run gets one."""
    comptime NODE_END = "node_end"
    """A node committed; the content is its name. A node that failed, froze inside its child,
    or was cancelled gets none."""
    comptime ERROR = "error"
    """A node gave up: it goes on at its fallback, or the run fails. The content is its last
    attempt's message."""
    comptime RETRY = "retry"
    """A fallible node's attempt failed transiently and is about to run again; the content is the
    failed attempt's message. Whatever the node streamed in that attempt (its branches' or its
    child's included) will be streamed again, so a reader that showed it should drop it."""


@fieldwise_init
struct StreamChunk(Copyable, Movable, Writable):
    """One chunk of a streaming run: its type (`StreamChunkType`), the path of the node it is
    about or from, and its content."""

    var chunk_type: String
    var node_name: String
    var content: String

    def write_to(self, mut writer: Some[Writer]):
        writer.write(self.chunk_type, " ", self.node_name, ": ", self.content)


struct StreamContext(Copyable):
    """What a node writes its chunks through: the run's channel, and the node's path, which names
    every chunk it sends. Copies share the channel."""

    var _channel: Channel
    var _node: String

    def __init__(out self, channel: Channel, node: String):
        self._channel = channel.copy()
        self._node = node

    def node_name(self) -> String:
        """The path every chunk this context sends is named with."""
        return self._node

    def for_node(self, node: String) -> Self:
        """A context on the same channel, named `node`."""
        return Self(self._channel, node)

    def emit_token(self, token: String) raises:
        """Sends `token` as a `TOKEN` chunk, waiting while the channel is full, as Rust's
        `emit_token_blocking`. Raises `ChannelClosed` once the run has ended or its reader is
        gone."""
        self.emit_diagnostic(StreamChunkType.TOKEN, token)

    def emit_diagnostic(self, chunk_type: String, message: String) raises:
        """Sends `message` as a chunk of `chunk_type`, as Rust's `emit_diagnostic_blocking`.
        """
        if (
            self._channel.send(
                RawChunk(chunk_type, self._node, message), wait=True
            )
            == CLOSED
        ):
            raise Error("ChannelClosed")

    def _send(self, chunk_type: String, content: String, wait: Bool) -> Int:
        """The engine's own send: `wait` False gives up after a few milliseconds when the channel
        stays full (`strata._channel.FULL`), so the engine can watch the run's token meanwhile.
        """
        return self._channel.send(
            RawChunk(chunk_type, self._node, content), wait=wait
        )


def _tell(
    stream: StreamContext,
    chunk_type: String,
    content: String,
    stops: Stops,
    waits: Bool,
) -> Bool:
    """Sends one of the engine's own chunks, as Rust's `emit`: at once when there is room, else
    waited for until the level is stopped, when it is dropped and this says False. With `waits`
    (a node resumed into, which isn't stopped before it starts) it is waited for whatever
    happens. A closed channel drops it."""
    while True:
        if stream._send(chunk_type, content, waits) != FULL:
            return True
        if stops.stopped():
            return False


struct _StreamingTask[S: Copyable & Deinitable, Store: CheckpointStore](
    Movable
):
    """What a streaming run's thread runs, on the heap: a copy of the graph, the run or resume
    it makes, the store it borrows (by address), and where it leaves its result.
    """

    var graph: CompiledGraph[Self.S]
    var thread_id: String
    var options: RunOptions
    var state: Optional[Self.S]
    """The first state, for a run."""
    var signal: HumanSignal
    """The signal, for a resume."""
    var store: Int
    var channel: Optional[Channel]
    var result: Optional[GraphExecutionResult[Self.S]]

    def __init__(
        out self,
        var graph: CompiledGraph[Self.S],
        thread_id: String,
        var options: RunOptions,
    ):
        self.graph = graph^
        self.thread_id = thread_id
        self.options = options^
        self.state = None
        self.signal = HumanSignal()
        self.store = 0
        self.channel = None
        self.result = None


def _streaming_main[
    S: Copyable & Deinitable, Store: CheckpointStore, resumes: Bool
](address: Int) -> Int:
    """A streaming run's thread: runs or resumes the graph, streaming to the task's channel,
    keeps the result, and closes the channel, however the run ended."""
    var task = Pointer[_StreamingTask[S, Store], MutAnyOrigin](
        unsafe_from_address=address
    )
    ref store = Pointer[Store, MutAnyOrigin](unsafe_from_address=task[].store)[]
    var stream = StreamContext(task[].channel.value(), String())
    comptime if resumes:
        task[].result = task[].graph._resume_with(
            task[].thread_id, task[].signal, store, task[].options, stream^
        )
    else:
        task[].result = task[].graph._run_with(
            task[].thread_id,
            task[].state.take(),
            store,
            task[].options,
            stream^,
        )
    task[].channel.value().close()
    return 0


struct StreamingRun[
    S: Copyable & Deinitable, Store: CheckpointStore, origin: MutOrigin
](Movable):
    """A run going on a thread of its own, streaming its chunks: what `run_streaming` and
    `resume_streaming` return, as Rust's `StreamingRun`. Read its chunks with `recv()` until it
    returns None, which it does however the run ends, then take `result()`. It borrows the store
    the run writes to until then.

    `result()` reads past the chunks nobody received, so the run never waits for a reader.
    Dropped without its result, it stops reading, so a node's next chunk raises
    `ChannelClosed`, as Rust's does, and waits for the run to end: a run is cancelled through
    `RunOptions.with_cancellation`, not by dropping it. A run whose thread can't be started runs
    on the caller's thread instead, before `run_streaming` returns, with no bound on its channel.
    """

    var _store: Pointer[Self.Store, Self.origin]
    var _channel: Channel
    var _task: Int
    var _thread: Int
    var _ended: Bool

    def __init__(
        out self,
        ref[Self.origin] store: Self.Store,
        var task: _StreamingTask[Self.S, Self.Store],
        entry: def(Int) thin -> Int,
    ):
        self._store = Pointer(to=store)
        self._channel = Channel(DEFAULT_CHANNEL_CAPACITY)
        task.store = Int(self._store)
        task.channel = self._channel.copy()
        self._task = _malloc(size_of[_StreamingTask[Self.S, Self.Store]]())
        Pointer[_StreamingTask[Self.S, Self.Store], MutAnyOrigin](
            unsafe_from_address=self._task
        ).unsafe_write(task^)
        self._thread = start_thread(entry, self._task)
        self._ended = False
        if self._thread == 0:
            self._channel.unbounded()
            _ = entry(self._task)
            self._ended = True

    def recv(mut self) -> Optional[StreamChunk]:
        """The run's next chunk, in the order the run sent them, waiting for it; None once the
        run has ended and every chunk has been received."""
        var raw = self._channel.recv()
        if not raw:
            return None
        ref chunk = raw.value()
        return StreamChunk(chunk.kind, chunk.node, chunk.content)

    def result(var self) -> GraphExecutionResult[Self.S]:
        """The run's result, once it ends: what `run_with` or `resume_with` would have returned.
        The chunks not yet received are dropped, so the run never waits for a reader.
        """
        if not self._ended:
            self._channel.discard()
            join_thread(self._thread)
            self._ended = True
        var task = Pointer[_StreamingTask[Self.S, Self.Store], MutAnyOrigin](
            unsafe_from_address=self._task
        )
        return task[].result.take()

    def __deinit__(deinit self):
        if not self._ended:
            self._channel.close()
            join_thread(self._thread)
        _ = Pointer[_StreamingTask[Self.S, Self.Store], MutAnyOrigin](
            unsafe_from_address=self._task
        ).unsafe_take_pointee()
        _free(self._task)
