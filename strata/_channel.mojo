"""Where a streaming run keeps its chunks, and the thread it runs on: a bounded channel that many
threads send into and one reads from, as Rust's `tokio::sync::mpsc` channel does for
`strata-core/src/streaming.rs` (STRATA-SPEC-001).

Mojo 1.3 has no stable `async` and no channel in its standard library, so this is a queue under a
POSIX mutex with two condition variables (`external_call`), as `strata._threads` runs a group's
branches. Nothing outside this module sees a thread or a lock: `Channel` is a counted handle on the
queue, which the last copy frees, and `start_thread` / `join_thread` run one function on a thread
of its own.

The queue holds at most `capacity` chunks. A send into a full one waits for room (`send(...,
wait=True)`), so a producer that outruns its reader is paused, never dropped, or waits only a few
milliseconds and says so (`wait=False`), for a sender that also watches a token. `close()` ends
it: later sends are refused, and `recv()` returns what was sent before, then nothing.
`discard()` is a reader that stopped reading but doesn't refuse: what is queued is dropped, and
later sends are accepted and dropped, so nothing waits for a reader any more. `unbounded()` lifts
the bound, for a run that has to go on the reader's own thread, which can't read while it runs.
"""

from std.atomic import Atomic
from std.ffi import c_int, external_call
from std.memory import OpaquePointer, Pointer
from std.os import abort
from std.sys import size_of

# The standard library's own `free`: a second declaration of the C function with another
# signature (`free(Int)`) fails to compile in a program that also uses `std.subprocess`.
from std.sys._libc import free

from strata.clock import now_milliseconds

comptime SENT = 0
comptime CLOSED = 1
comptime FULL = 2
"""What `Channel.send` did: queued it (or dropped it, discarding), refused it as closed, or found
no room in the time it waited."""

comptime _POLL_MS = 5
"""How long a send that doesn't wait for room waits for it."""

comptime _SYNC_BYTES = 128
"""Room for a `pthread_mutex_t` or a `pthread_cond_t`: 40 and 48 bytes on Linux, 64 and 48 on
macOS."""


@fieldwise_init
struct RawChunk(Copyable, Movable):
    """One chunk as the channel carries it."""

    var kind: String
    var node: String
    var content: String


@fieldwise_init
struct _Timespec(Copyable):
    var seconds: Int
    var nanoseconds: Int


struct _Queue(Movable):
    """What every handle on one channel shares."""

    var copies: Atomic[Int]
    var mutex: Int
    var not_empty: Int
    var not_full: Int
    var chunks: List[RawChunk]
    var head: Int
    """The index in `chunks` of the next chunk to read: those before it were read."""
    var capacity: Int
    """At most this many unread chunks; 0 for no bound."""
    var closed: Bool
    var discarding: Bool

    def __init__(out self, capacity: Int):
        self.copies = Atomic[Int](1)
        self.mutex = _sync("pthread_mutex_init")
        self.not_empty = _sync("pthread_cond_init")
        self.not_full = _sync("pthread_cond_init")
        self.chunks = List[RawChunk]()
        self.head = 0
        self.capacity = capacity
        self.closed = False
        self.discarding = False

    def unread(self) -> Int:
        return len(self.chunks) - self.head


struct Channel(Copyable):
    """A counted handle on one bounded queue of chunks, which any thread may send into.
    """

    var _address: Int

    def __init__(out self, capacity: Int):
        """An open channel that holds at most `capacity` unread chunks."""
        self._address = _malloc(size_of[_Queue]())
        self._queue().unsafe_write(_Queue(capacity))

    def __init__(out self, *, copy: Self):
        """Another handle on the same queue."""
        self._address = copy._address
        _ = self._queue()[].copies.fetch_add(1)

    def __deinit__(deinit self):
        if self._queue()[].copies.fetch_sub(1) == 1:
            var queue = self._queue().unsafe_take_pointee()
            _ = external_call["pthread_cond_destroy", c_int](queue.not_full)
            _ = external_call["pthread_cond_destroy", c_int](queue.not_empty)
            _ = external_call["pthread_mutex_destroy", c_int](queue.mutex)
            _free(queue.not_full)
            _free(queue.not_empty)
            _free(queue.mutex)
            _free(self._address)

    def _queue(self) -> Pointer[_Queue, MutAnyOrigin]:
        return Pointer[_Queue, MutAnyOrigin](unsafe_from_address=self._address)

    def send(self, var chunk: RawChunk, wait: Bool) -> Int:
        """Queues `chunk` behind every chunk sent before it: `SENT`, or `CLOSED` once the channel
        was closed. A full channel is waited on until it has room, or with `wait` False for a few
        milliseconds at most, then `FULL`."""
        ref queue = self._queue()[]
        self._lock()
        var until = now_milliseconds() + _POLL_MS
        while True:
            if queue.closed:
                self._unlock()
                return CLOSED
            if queue.discarding:
                self._unlock()
                return SENT
            if queue.capacity == 0 or queue.unread() < queue.capacity:
                queue.chunks.append(chunk^)
                _ = external_call["pthread_cond_signal", c_int](queue.not_empty)
                self._unlock()
                return SENT
            if wait:
                _ = external_call["pthread_cond_wait", c_int](
                    queue.not_full, queue.mutex
                )
            else:
                if now_milliseconds() >= until:
                    self._unlock()
                    return FULL
                var at = _Timespec(until // 1000, (until % 1000) * 1_000_000)
                _ = external_call["pthread_cond_timedwait", c_int](
                    queue.not_full, queue.mutex, Pointer(to=at)
                )

    def recv(self) -> Optional[RawChunk]:
        """The next chunk, waiting for one; None once the channel is closed and every chunk sent
        before has been read."""
        ref queue = self._queue()[]
        self._lock()
        while queue.unread() == 0 and not queue.closed:
            _ = external_call["pthread_cond_wait", c_int](
                queue.not_empty, queue.mutex
            )
        if queue.unread() == 0:
            self._unlock()
            return None
        var chunk = queue.chunks[queue.head].copy()
        queue.head += 1
        if queue.head == len(queue.chunks):
            queue.chunks.clear()
            queue.head = 0
        elif queue.head >= 1024 and queue.head * 2 >= len(queue.chunks):
            var left = List[RawChunk]()
            for i in range(queue.head, len(queue.chunks)):
                left.append(queue.chunks[i].copy())
            queue.chunks = left^
            queue.head = 0
        _ = external_call["pthread_cond_signal", c_int](queue.not_full)
        self._unlock()
        return chunk^

    def close(self):
        """Refuses every later send, and lets `recv` end once what was sent is read.
        """
        ref queue = self._queue()[]
        self._lock()
        queue.closed = True
        _ = external_call["pthread_cond_broadcast", c_int](queue.not_empty)
        _ = external_call["pthread_cond_broadcast", c_int](queue.not_full)
        self._unlock()

    def discard(self):
        """Drops what is queued, and every chunk sent from now on, so no sender waits for room.
        """
        ref queue = self._queue()[]
        self._lock()
        queue.discarding = True
        queue.chunks.clear()
        queue.head = 0
        _ = external_call["pthread_cond_broadcast", c_int](queue.not_full)
        self._unlock()

    def unbounded(self):
        """Lifts the bound: no send waits for room from now on."""
        ref queue = self._queue()[]
        self._lock()
        queue.capacity = 0
        _ = external_call["pthread_cond_broadcast", c_int](queue.not_full)
        self._unlock()

    def _lock(self):
        _ = external_call["pthread_mutex_lock", c_int](self._queue()[].mutex)

    def _unlock(self):
        _ = external_call["pthread_mutex_unlock", c_int](self._queue()[].mutex)


def start_thread(entry: def(Int) thin -> Int, argument: Int) -> Int:
    """Starts `entry(argument)` on a thread of its own, and returns the thread to join; 0 when it
    couldn't be started."""
    var thread = 0
    if (
        external_call["pthread_create", c_int](
            Pointer(to=thread), 0, entry, argument
        )
        != 0
    ):
        return 0
    return thread


def join_thread(thread: Int):
    """Waits for `thread`, which `start_thread` started, to end."""
    var ignored = 0
    _ = external_call["pthread_join", c_int](thread, Pointer(to=ignored))


def _sync(initializer: StaticString) -> Int:
    var address = _malloc(_SYNC_BYTES)
    if initializer == "pthread_mutex_init":
        _ = external_call["pthread_mutex_init", c_int](address, 0)
    else:
        _ = external_call["pthread_cond_init", c_int](address, 0)
    return address


def _malloc(size: Int) -> Int:
    var address = external_call["malloc", Int](size)
    if address == 0:
        abort("out of memory")
    return address


def _free(address: Int):
    free(OpaquePointer[MutAnyOrigin](unsafe_from_address=address))
