"""One attempt of a node, and the engine giving up on it: node timeouts and cancellation
(`design/17-Async-Execution.md`), as Rust's `attempt` runs one.

`NodeWork` is everything an attempt runs, held by value so a thread can run it: the node's handler
(whichever of the four kinds it is) and its context, or its parallel group. `attempt` runs it on
the caller's thread when nothing can stop it. When something can (the node has a timeout, or the
run a cancellation token or a deadline), it runs it on a thread of its own and waits for it, until
it finishes, the timeout elapses, the deadline passes or the token is cancelled, whichever comes
first. A finished attempt wins a tie, as Rust's biased `select!` makes it.

The engine never waits for an attempt it gave up on. A thread can't be stopped, so the handler
runs on until it returns, and its result is dropped. Before letting go, `attempt` cancels the
attempt's own token (`NodeContext.cancellation()`), so a handler that checks it can stop early. The
memory the two threads share is freed by whichever lets go of it last, as `strata._threads` does
for a group's branches. An attempt whose thread can't be started runs on the caller's thread, and
then nothing can stop it.

A token can't wake a waiting thread, so while a run has a token the wait wakes every
`POLL_MS` to look at it. A timeout and a deadline wake it exactly. Both, like the deadline, are
read against the wall clock (`strata.clock.now_milliseconds`).

`wait_out` is a recovery policy's backoff, cut short when the run is cancelled.
"""

from std.ffi import c_int, external_call
from std.memory import Pointer
from std.sys import size_of
from std.time import sleep

from strata._threads import _free, _malloc
from strata.cancel import CancellationToken
from strata.clock import now_milliseconds
from strata.context import NodeContext
from strata.parallel import _ParallelGroup
from strata.recovery import NodeError
from strata.streaming import StreamContext

comptime POLL_MS = 5
"""How often a wait looks at a run's cancellation token."""

comptime _SYNC_BYTES = 128
"""Room for a `pthread_mutex_t` or a `pthread_cond_t`, as in `strata._threads`."""


struct NodeWork[S: Copyable & Deinitable](Copyable, Movable):
    """What one attempt of a node runs: exactly one of its handlers, with the context a handler
    that takes one is given, or its parallel group."""

    comptime Handler = def(var Self.S) thin raises -> Self.S
    comptime ContextHandler = def(var Self.S, NodeContext) thin raises -> Self.S
    comptime FallibleHandler = def(var Self.S) thin raises NodeError -> Self.S
    comptime FallibleContextHandler = def(
        var Self.S, NodeContext
    ) thin raises NodeError -> Self.S
    comptime StreamingHandler = def(
        var Self.S, StreamContext
    ) thin raises -> Self.S
    var handler: Optional[Self.Handler]
    var streaming_handler: Optional[Self.StreamingHandler]
    var context_handler: Optional[Self.ContextHandler]
    var fallible: Optional[Self.FallibleHandler]
    var fallible_context_handler: Optional[Self.FallibleContextHandler]
    var group: Optional[_ParallelGroup[Self.S]]
    var context: NodeContext

    def __init__(out self, var context: NodeContext):
        """Work that does nothing yet: one of its handlers, or a group, is set next.
        """
        self.handler = None
        self.streaming_handler = None
        self.context_handler = None
        self.fallible = None
        self.fallible_context_handler = None
        self.group = None
        self.context = context^

    def __call__(self, var state: Self.S) raises NodeError -> Self.S:
        """Runs it on `state`. A handler that raises anything but a `NodeError` fails fatally,
        with its own message."""
        if self.group:
            return self.group.value().run(state, self.context._stream)
        if self.fallible:
            return self.fallible.value()(state^)
        if self.fallible_context_handler:
            return self.fallible_context_handler.value()(state^, self.context)
        try:
            if self.context_handler:
                return self.context_handler.value()(state^, self.context)
            if self.streaming_handler:
                if not self.context._stream:
                    raise Error(
                        "streaming node has no StreamContext — use"
                        " run_streaming instead of run"
                    )
                return self.streaming_handler.value()(
                    state^, self.context._stream.value()
                )
            return self.handler.value()(state^)
        except e:
            raise NodeError.fatal(String(e))


struct AttemptOutcome[S: Copyable & Deinitable](Movable):
    """How an attempt ended: with a `state`, with an `error`, or stopped (neither), because the
    engine gave up waiting for it."""

    var state: Optional[Self.S]
    var error: Optional[NodeError]

    def __init__(out self):
        self.state = None
        self.error = None

    def is_stopped(self) -> Bool:
        return not self.state and not self.error


struct Stops(Copyable):
    """What can stop a level of a run: the caller's token and the run's deadline, and inside a
    subgraph or a map's item the timeouts of the nodes and items it runs in and the tokens of the
    items, any of them optional.
    """

    var token: Optional[CancellationToken]
    var deadline_ms: Optional[Int]
    """Milliseconds since 1970, as `strata.clock.now_milliseconds` reads them."""
    var timeout_at_ms: Optional[Int]
    """When the earliest timeout of the subgraph nodes and map items this level runs inside
    elapses, in the same milliseconds; None at the outermost level. It stops this level and not
    the run."""
    var items: List[CancellationToken]
    """The tokens of the map items this level runs inside, cancelled when their map gives up on
    them: they stop this level and not the run."""

    def __init__(
        out self,
        token: Optional[CancellationToken],
        deadline_ms: Optional[Int],
    ):
        self.token = token.copy()
        self.deadline_ms = deadline_ms
        self.timeout_at_ms = None
        self.items = List[CancellationToken]()

    def within(self, timeout_ms: Optional[Int]) -> Self:
        """These stops, for the child of a subgraph node whose attempt starts now with
        `timeout_ms`: the child also stops when that elapses."""
        var inner = self.copy()
        if timeout_ms:
            var at = now_milliseconds() + timeout_ms.value()
            if not inner.timeout_at_ms or at < inner.timeout_at_ms.value():
                inner.timeout_at_ms = at
        return inner^

    def for_item(
        self,
        token: CancellationToken,
        started_at_ms: Int,
        timeout_ms: Optional[Int],
    ) -> Self:
        """These stops, for the child of a map item that started at `started_at_ms` with
        `timeout_ms`, told to stop by `token`: the child also stops when either fires.
        """
        var inner = self.copy()
        inner.items.append(token.copy())
        if timeout_ms:
            var at = started_at_ms + timeout_ms.value()
            if not inner.timeout_at_ms or at < inner.timeout_at_ms.value():
                inner.timeout_at_ms = at
        return inner^

    def tokens(self) -> List[CancellationToken]:
        """Every token among these stops: the caller's, then the items'."""
        var all = List[CancellationToken]()
        if self.token:
            all.append(self.token.value().copy())
        for item in self.items:
            all.append(item.copy())
        return all^

    def can_stop(self) -> Bool:
        return (
            Bool(self.token)
            or Bool(self.deadline_ms)
            or Bool(self.timeout_at_ms)
            or len(self.items) > 0
        )

    def polls(self) -> Bool:
        """Whether a wait must wake now and then to look at a token: a token can't wake it.
        """
        return Bool(self.token) or len(self.items) > 0

    def told(self) -> Bool:
        """Whether a token among these stops was cancelled: the caller's, or an item's.
        """
        if self.requested():
            return True
        for item in self.items:
            if item.is_cancelled():
                return True
        return False

    def requested(self) -> Bool:
        """Whether the caller cancelled the token."""
        return Bool(self.token) and self.token.value().is_cancelled()

    def expires(self) -> Optional[Int]:
        """When the level must stop by the clock: the earlier of the deadline and the
        enclosing timeouts, or None."""
        if not self.timeout_at_ms:
            return self.deadline_ms
        if not self.deadline_ms:
            return self.timeout_at_ms
        return min(self.deadline_ms.value(), self.timeout_at_ms.value())

    def past_deadline(self) -> Bool:
        """Whether the run's own deadline has passed."""
        return (
            Bool(self.deadline_ms)
            and now_milliseconds() >= self.deadline_ms.value()
        )

    def run_stopped(self) -> Bool:
        """Whether the run must stop: its token was cancelled, or its deadline has passed. An
        enclosing timeout doesn't stop the run."""
        return self.requested() or self.past_deadline()

    def stopped(self) -> Bool:
        """Whether the level must stop: the run must, an enclosing timeout has elapsed, or an
        enclosing map item was told to stop.
        """
        if self.told():
            return True
        var expires = self.expires()
        return Bool(expires) and now_milliseconds() >= expires.value()


struct _Shared[S: Copyable & Deinitable](Movable):
    """What `attempt` and its thread share, on the heap. `finished` and `holders` are read and
    written under `mutex`; the thread writes `output` and `error` before it sets `finished`, and
    `attempt` reads them only once it is set."""

    var mutex: Int
    var settled: Int
    var holders: Int
    """How many still hold this: `attempt`, and the thread until it finishes."""
    var finished: Bool
    var work: NodeWork[Self.S]
    var input: Optional[Self.S]
    var output: Optional[Self.S]
    var error: Optional[NodeError]

    def __init__(out self, var work: NodeWork[Self.S], var input: Self.S):
        self.mutex = 0
        self.settled = 0
        self.holders = 2
        self.finished = False
        self.work = work^
        self.input = Optional[Self.S](input^)
        self.output = None
        self.error = None


@fieldwise_init
struct _Timespec(Copyable):
    var seconds: Int
    var nanoseconds: Int


def attempt[
    S: Copyable & Deinitable
](
    var work: NodeWork[S],
    var state: S,
    timeout_ms: Optional[Int],
    stops: Stops,
) -> AttemptOutcome[S]:
    """Runs `work` on `state`: on this thread when neither `timeout_ms` nor `stops` can stop it,
    otherwise on a thread of its own, given up on the moment the timeout elapses, the deadline
    (or an enclosing subgraph node's timeout) passes or the token is cancelled. The work's context is given a token of the attempt's own
    (`NodeContext.cancellation()`), cancelled when it is given up on."""
    var outcome = AttemptOutcome[S]()
    if not timeout_ms and not stops.can_stop():
        try:
            outcome.state = work(state^)
        except e:
            outcome.error = e.copy()
        return outcome^

    # The attempt's own token, which only giving up on it cancels.
    var token = CancellationToken()
    work.context = work.context^.with_cancellation(token)
    var address = _malloc(size_of[_Shared[S]]())
    var shared = Pointer[_Shared[S], MutAnyOrigin](unsafe_from_address=address)
    shared.unsafe_write(_Shared[S](work^, state^))
    shared[].mutex = _malloc(_SYNC_BYTES)
    shared[].settled = _malloc(_SYNC_BYTES)
    _ = external_call["pthread_mutex_init", c_int](shared[].mutex, 0)
    _ = external_call["pthread_cond_init", c_int](shared[].settled, 0)

    var thread = 0
    var started = now_milliseconds()
    if (
        external_call["pthread_create", c_int](
            Pointer(to=thread), 0, _attempt_main[S], address
        )
        == 0
    ):
        _ = external_call["pthread_detach", c_int](thread)
    else:
        _ = _attempt_main[S](address)

    var expires = Optional[Int]()
    if timeout_ms:
        expires = started + timeout_ms.value()
    var stops_at = stops.expires()
    if stops_at and (not expires or stops_at.value() < expires.value()):
        expires = stops_at
    var stopped = False
    _ = external_call["pthread_mutex_lock", c_int](shared[].mutex)
    while not shared[].finished:
        var now = now_milliseconds()
        if stops.told() or (expires and now >= expires.value()):
            stopped = True
            break
        var wake = expires
        if stops.polls() and (not wake or now + POLL_MS < wake.value()):
            wake = now + POLL_MS
        if wake:
            var at = _Timespec(
                wake.value() // 1000, (wake.value() % 1000) * 1_000_000
            )
            _ = external_call["pthread_cond_timedwait", c_int](
                shared[].settled, shared[].mutex, Pointer(to=at)
            )
        else:
            _ = external_call["pthread_cond_wait", c_int](
                shared[].settled, shared[].mutex
            )
    if stopped:
        token.cancel()
    else:
        swap(outcome.state, shared[].output)
        swap(outcome.error, shared[].error)
    shared[].holders -= 1
    var last = shared[].holders == 0
    _ = external_call["pthread_mutex_unlock", c_int](shared[].mutex)
    if last:
        _release[S](address)
    return outcome^


def _attempt_main[S: Copyable & Deinitable](address: Int) -> Int:
    """The attempt's thread: runs the work, records how it ended, and lets go of the shared
    state, freeing it when it is the last to."""
    var shared = Pointer[_Shared[S], MutAnyOrigin](unsafe_from_address=address)
    var input = shared[].input.take()
    var output = Optional[S]()
    var error = Optional[NodeError]()
    try:
        output = shared[].work(input^)
    except e:
        error = e.copy()
    _ = external_call["pthread_mutex_lock", c_int](shared[].mutex)
    shared[].output = output^
    shared[].error = error^
    shared[].finished = True
    shared[].holders -= 1
    var last = shared[].holders == 0
    _ = external_call["pthread_cond_signal", c_int](shared[].settled)
    _ = external_call["pthread_mutex_unlock", c_int](shared[].mutex)
    if last:
        _release[S](address)
    return 0


def _release[S: Copyable & Deinitable](address: Int):
    """Frees the shared state at `address`, once nothing holds it."""
    var shared = Pointer[_Shared[S], MutAnyOrigin](unsafe_from_address=address)
    var mutex = shared[].mutex
    var settled = shared[].settled
    _ = shared.unsafe_take_pointee()
    _free(address)
    _ = external_call["pthread_cond_destroy", c_int](settled)
    _ = external_call["pthread_mutex_destroy", c_int](mutex)
    _free(settled)
    _free(mutex)


def wait_out(delay_ms: Int, stops: Stops):
    """Waits `delay_ms` (a recovery policy's backoff), or less when the run is cancelled or its
    deadline passes first."""
    if delay_ms <= 0:
        return
    if not stops.can_stop():
        sleep(Float64(delay_ms) / 1000.0)
        return
    var until = now_milliseconds() + delay_ms
    while not stops.stopped():
        var left = until - now_milliseconds()
        if left <= 0:
            return
        var stops_at = stops.expires()
        if stops_at:
            left = min(left, stops_at.value() - now_milliseconds())
        if stops.polls():
            left = min(left, POLL_MS)
        if left > 0:
            sleep(Float64(left) / 1000.0)
