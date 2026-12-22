"""Where the engine runs a parallel group's branches and a map's items, each on a thread of its own.
The engine's other concurrent work, one attempt it may give up on (a node timeout, a cancelled
run), is `strata._attempt`'s, which uses the memory helpers here.

Mojo 1.3 has no stable `async` and no thread API in its standard library, so this calls POSIX
threads (`pthread_create`, a mutex and a condition variable) through `external_call`, as
Strata's Rust engine runs a group's sync branches on tokio's blocking pool. Nothing outside this
module sees a thread: `run_fan_out` takes the branches' functions, the state each starts from and
how to run them (`FanOut`), and returns how each ended and how the join went.

It is Rust's `run_fan_out` (`design/26-Parallel-Group-Controls-And-Joins.md`). Branches start in
declaration order, at most `max_concurrency` at once, each when a running one settles. The join is
met once `needed` branches succeeded (and passed the `predicate`, when there is one): the
branches still running then lost the race, and the rest never start. A failure, or a branch that
ran over its timeout, matters only once the join can no longer be met: then a `FailGroup` fan-out
gives up at once, unless `cancel_siblings_on_failure` is off, and a `KeepSucceeded` one waits for
every branch. When it gives up, the branches that had settled by then are recorded as what they
were, in declaration order, and the ones still running as cancelled. A success after the join is
decided counts for nothing, and the predicate isn't asked about it.

A thread can't be stopped, so a branch given up on (a loser, a sibling of a failure, one that timed
out) goes on until its function returns, and its result is dropped. It frees its slot at once,
so the next branch can start beside it, as in Rust. A branch's timeout runs from when it starts,
on the wall clock (`strata.clock.now_milliseconds`), so one the limit held back isn't charged for
its wait. The memory the threads share is freed by whoever lets go of it last: `run_fan_out`, or
the last branch to finish.

A map's item is a graph, not a function (`design/27-Map-Fan-Out.md`), and it winds down instead
(`FanOut.winds_down`): it is given a token (`BranchStart`) and its start time, its child stops at
its own node when the token is cancelled or its timeout runs out, and the fan-out waits for every
item it gave up on before it returns. A wound-down item that succeeded anyway counts as succeeded;
one that didn't is cancelled if it was told to stop, timed out if its own timeout stopped it, and
otherwise failed. What stops the map (`FanOut.stop_tokens`, `stop_at_ms`: its run's token and
deadline, its own timeout) is watched while it waits, waking every few milliseconds for a token:
when it fires, every item winds down and the result is `stopped`.

A streaming branch (`Work.streaming`) is given the `StreamContext` its fan-out has for it
(`FanOut.streams`), named `<group>/<branch>`, and writes its tokens through it from its own thread.

A branch whose thread can't be started runs on the caller's thread instead, before the next
branch starts: slower, with the same result, though then its timeout can't stop it.
"""

from std.ffi import c_int, external_call
from std.memory import OpaquePointer, Pointer
from std.os import abort
from std.sys import size_of

# The standard library's own `free`: a second declaration of the C function with another
# signature (`free(Int)`) fails to compile in a program that also uses `std.subprocess`.
from std.sys._libc import free

from strata.cancel import CancellationToken
from strata.clock import now_milliseconds
from strata.recovery import NodeError
from strata.streaming import StreamContext

comptime _POLL_MS = 5
"""How often a fan-out that winds down looks at the tokens that stop it."""

comptime _SYNC_BYTES = 128
"""Room for a `pthread_mutex_t` or a `pthread_cond_t`: 40 and 48 bytes on Linux, 64 and 48 on
macOS."""

comptime SETTLED_SUCCEEDED = 1
comptime SETTLED_FAILED = 2
comptime SETTLED_TIMED_OUT = 3
comptime SETTLED_CANCELLED = 4
"""How a branch ended, in `FanOutResult.settled`: cancelled also when it never started."""


@fieldwise_init
struct Timespec(Copyable):
    """A `struct timespec`, as `pthread_cond_timedwait` takes it."""

    var seconds: Int
    var nanoseconds: Int

    @staticmethod
    def at(milliseconds: Int) -> Self:
        """`milliseconds` since 1970, as a `timespec`."""
        return Self(milliseconds // 1000, (milliseconds % 1000) * 1_000_000)


@fieldwise_init
struct BranchStart(Copyable):
    """What a branch that is a graph (a map's item) is started with: its index, the token that
    tells it to stop (its siblings', cancelled when the fan-out gives up), and when it started,
    which its timeout runs from."""

    var index: Int
    var token: CancellationToken
    var started_at_ms: Int


struct Work[S: Copyable & Deinitable](Copyable, ImplicitlyCopyable):
    """A branch's function: one that raises any error, which is a fatal failure, one that
    raises a `NodeError`, one that also streams (given its `StreamContext`), or a graph (a map's
    item), run through a function given `address` and how the branch started, which returns None
    when the graph was stopped."""

    comptime Plain = def(var Self.S) thin raises -> Self.S
    comptime Fallible = def(var Self.S) thin raises NodeError -> Self.S
    comptime Streaming = def(
        var Self.S, StreamContext
    ) thin raises NodeError -> Self.S
    comptime Graph = def(
        Int, BranchStart, var Self.S
    ) thin raises NodeError -> Optional[Self.S]

    var plain: Optional[Self.Plain]
    var fallible: Optional[Self.Fallible]
    var streaming: Optional[Self.Streaming]
    var graph: Optional[Self.Graph]
    var address: Int

    def __init__(out self, plain: Self.Plain):
        self.plain = plain
        self.fallible = None
        self.streaming = None
        self.graph = None
        self.address = 0

    def __init__(out self, fallible: Self.Fallible):
        self.plain = None
        self.fallible = fallible
        self.streaming = None
        self.graph = None
        self.address = 0

    def __init__(out self, *, streaming: Self.Streaming):
        self.plain = None
        self.fallible = None
        self.streaming = streaming
        self.graph = None
        self.address = 0

    def __init__(out self, graph: Self.Graph, address: Int):
        self.plain = None
        self.fallible = None
        self.streaming = None
        self.graph = graph
        self.address = address

    def __call__(self, var state: Self.S) raises NodeError -> Self.S:
        if self.fallible:
            return self.fallible.value()(state^)
        try:
            return self.plain.value()(state^)
        except e:
            raise NodeError.fatal(String(e))


struct FanOut[S: Copyable & Deinitable](Copyable):
    """How `run_fan_out` runs its branches and decides it is done."""

    comptime Predicate = def(Self.S) thin -> Bool

    var names: List[String]
    """The branches' names, in declaration order: for a timeout's message."""
    var noun: String
    """What a branch is called in a timeout's message: `branch`, or `item`."""
    var winds_down: Bool
    """Whether a branch given up on is told to stop and waited for (a map's item, which is a
    graph) instead of abandoned (a group's branch). A branch that winds down times out by itself:
    it is given its start time, and its timeout only decides how it is reported."""
    var stop_tokens: List[CancellationToken]
    var stop_at_ms: Optional[Int]
    """What stops a fan-out that winds down (a map whose run was cancelled, passed its deadline,
    or timed out): every branch then winds down, and the result is `stopped`."""
    var max_concurrency: Optional[Int]
    var timeout_ms: Optional[Int]
    """Each branch's own timeout, from when it starts."""
    var cancel_siblings_on_failure: Bool
    var keep_succeeded: Bool
    var needed: Int
    """How many successes meet the join."""
    var predicate: Optional[Self.Predicate]
    """When set, only a success that passes it counts towards the join."""
    var streams: List[Optional[StreamContext]]
    """Each branch's `StreamContext`, in declaration order, for a streaming branch of a run that
    streams; empty when none has one."""

    def __init__(out self, var names: List[String], needed: Int):
        self.names = names^
        self.noun = "branch"
        self.winds_down = False
        self.stop_tokens = List[CancellationToken]()
        self.stop_at_ms = None
        self.max_concurrency = None
        self.timeout_ms = None
        self.cancel_siblings_on_failure = True
        self.keep_succeeded = False
        self.needed = needed
        self.predicate = None
        self.streams = List[Optional[StreamContext]]()

    def stops_fired(self) -> Bool:
        """Whether one of the tokens that stop the fan-out was cancelled, or its time is up.
        """
        for token in self.stop_tokens:
            if token.is_cancelled():
                return True
        return (
            Bool(self.stop_at_ms)
            and now_milliseconds() >= self.stop_at_ms.value()
        )


struct FanOutResult[S: Copyable & Deinitable](Movable):
    """How each branch ended, in declaration order (`SETTLED_*`), with its state when it
    succeeded and its error when it failed or timed out, and how the join went: whether it was
    met, and the branches that met it, in the order they did (empty when it wasn't). `stopped`
    when what stops a fan-out that winds down fired, which then says nothing more.
    """

    var settled: List[Int]
    var states: List[Optional[Self.S]]
    var errors: List[Optional[NodeError]]
    var met: Bool
    var deciding: List[Int]
    var stopped: Bool

    def __init__(out self, count: Int):
        self.settled = List[Int]()
        self.states = List[Optional[Self.S]]()
        self.errors = List[Optional[NodeError]]()
        for _ in range(count):
            self.settled.append(SETTLED_CANCELLED)
            self.states.append(None)
            self.errors.append(None)
        self.met = False
        self.deciding = List[Int]()
        self.stopped = False


struct _Slot[S: Copyable & Deinitable](Movable):
    """One branch: its function, the state it starts from (taken by its thread), when it started
    (set before its thread starts), and how and when it ended: a graph that was stopped ended
    `stopped`, with neither an output nor an error."""

    var work: Work[Self.S]
    var input: Optional[Self.S]
    var stream: Optional[StreamContext]
    var started_at: Int
    var output: Optional[Self.S]
    var error: Optional[NodeError]
    var stopped: Bool
    var finished_at: Int

    def __init__(
        out self,
        work: Work[Self.S],
        var input: Optional[Self.S],
        var stream: Optional[StreamContext],
    ):
        self.work = work
        self.input = input^
        self.stream = stream^
        self.started_at = 0
        self.output = Optional[Self.S]()
        self.error = Optional[NodeError]()
        self.stopped = False
        self.finished_at = 0


struct _Shared[S: Copyable & Deinitable](Movable):
    """What `run_fan_out` and its threads share, on the heap. `finished` and `holders` are read
    and written under `mutex`; a slot is written by its own thread, and read by `run_fan_out`
    only once its index is in `finished`."""

    var mutex: Int
    var settled: Int
    """The condition variable a thread signals when it finishes."""
    var holders: Int
    """How many still hold this: `run_fan_out` and every branch started and not yet finished."""
    var finished: List[Int]
    """Branch indices, in the order they finished."""
    var slots: List[_Slot[Self.S]]
    var siblings: CancellationToken
    """The token every branch that is a graph is given: cancelled when the fan-out gives up."""

    def __init__(out self):
        self.mutex = 0
        self.settled = 0
        self.holders = 0
        self.finished = List[Int]()
        self.slots = List[_Slot[Self.S]]()
        self.siblings = CancellationToken()


@fieldwise_init
struct _Start(Movable):
    """A thread's argument: where the shared state is, and which branch it runs.
    """

    var shared: Int
    var index: Int


struct _Run[S: Copyable & Deinitable](Movable):
    """One run of a fan-out, as Rust's `GroupRun`: what is running, what has settled, and how far
    the join is. Its methods are called with the shared mutex held."""

    var address: Int
    var count: Int
    var running: List[Bool]
    var started_at: List[Int]
    var in_flight: Int
    var next: Int
    var seen: Int
    """How many of `finished` have been looked at."""
    var counted: Int
    var decided: Bool
    var start_more: Bool
    var result: FanOutResult[Self.S]

    def __init__(out self, address: Int, count: Int):
        self.address = address
        self.count = count
        self.running = List[Bool]()
        self.started_at = List[Int]()
        for _ in range(count):
            self.running.append(False)
            self.started_at.append(0)
        self.in_flight = 0
        self.next = 0
        self.seen = 0
        self.counted = 0
        self.decided = False
        self.start_more = True
        self.result = FanOutResult[Self.S](count)

    def shared(self) -> Pointer[_Shared[Self.S], MutAnyOrigin]:
        return Pointer[_Shared[Self.S], MutAnyOrigin](
            unsafe_from_address=self.address
        )

    def start_more_branches(mut self, settings: FanOut[Self.S]):
        """Starts branches in declaration order while the limit allows. The mutex is let go
        while a thread starts, so a branch that runs on this thread can take it.
        """
        var limit = settings.max_concurrency.or_else(self.count)
        var shared = self.shared()
        while (
            self.start_more
            and self.next < self.count
            and self.in_flight < limit
        ):
            var index = self.next
            self.next += 1
            shared[].holders += 1
            self.running[index] = True
            self.in_flight += 1
            self.started_at[index] = now_milliseconds()
            shared[].slots[index].started_at = self.started_at[index]
            _ = external_call["pthread_mutex_unlock", c_int](shared[].mutex)
            var start = _malloc(size_of[_Start]())
            Pointer[_Start, MutAnyOrigin](
                unsafe_from_address=start
            ).unsafe_write(_Start(self.address, index))
            var thread = 0
            if (
                external_call["pthread_create", c_int](
                    Pointer(to=thread), 0, _branch_main[Self.S], start
                )
                == 0
            ):
                _ = external_call["pthread_detach", c_int](thread)
            else:
                _ = _branch_main[Self.S](start)
            _ = external_call["pthread_mutex_lock", c_int](shared[].mutex)

    def record(mut self, index: Int, timed_out: Bool, settings: FanOut[Self.S]):
        """Counts a branch that settled towards the join: one that finished, or, when
        `timed_out`, one that ran over its timeout and is given up on."""
        self.running[index] = False
        self.in_flight -= 1
        var shared = self.shared()
        ref slot = shared[].slots[index]
        if timed_out:
            self.result.settled[index] = SETTLED_TIMED_OUT
            self.result.errors[index] = self.timed_out(index, settings)
        elif not slot.output and settings.winds_down:
            # A branch that winds down and didn't succeed: cancelled if it was told to stop,
            # timed out if it was stopped by its own timeout or ended once that had run out,
            # otherwise failed. One that succeeded counts as succeeded, however late.
            var ran_over = Bool(settings.timeout_ms) and (
                slot.stopped
                or slot.finished_at
                >= self.started_at[index] + settings.timeout_ms.value()
            )
            if shared[].siblings.is_cancelled():
                self.result.settled[index] = SETTLED_CANCELLED
            elif ran_over:
                self.result.settled[index] = SETTLED_TIMED_OUT
                self.result.errors[index] = self.timed_out(index, settings)
            elif slot.error:
                self.result.settled[index] = SETTLED_FAILED
                self.result.errors[index] = slot.error.value().copy()
            else:
                self.result.settled[index] = SETTLED_CANCELLED
        elif slot.error:
            self.result.settled[index] = SETTLED_FAILED
            self.result.errors[index] = slot.error.value().copy()
        else:
            var state = slot.output.take()
            if not self.decided and (
                not settings.predicate or settings.predicate.value()(state)
            ):
                self.counted += 1
                self.result.deciding.append(index)
            self.result.settled[index] = SETTLED_SUCCEEDED
            self.result.states[index] = state^

    def timed_out(self, index: Int, settings: FanOut[Self.S]) -> NodeError:
        """The transient failure of branch `index`, which ran over its timeout.
        """
        return NodeError.transient(
            settings.noun
            + " '"
            + settings.names[index]
            + "' timed out after "
            + String(settings.timeout_ms.value())
            + " ms"
        )

    def give_up(mut self, settings: FanOut[Self.S]):
        """Stops waiting for the branches still running: the ones that had finished count as what
        they were, in declaration order; the rest are cancelled. A branch that winds down is told
        to stop and waited for until it has, whatever it then ends as; any other is never waited
        for.
        """
        self.start_more = False
        var shared = self.shared()
        var finished = List[Int]()
        while self.seen < len(shared[].finished):
            var index = shared[].finished[self.seen]
            self.seen += 1
            if self.running[index]:
                finished.append(index)
        sort(finished)
        for index in finished:
            self.record(index, False, settings)
        if settings.winds_down and self.in_flight > 0:
            shared[].siblings.cancel()
            while self.in_flight > 0:
                while self.seen < len(shared[].finished):
                    var index = shared[].finished[self.seen]
                    self.seen += 1
                    if self.running[index]:
                        self.running[index] = False
                        self.in_flight -= 1
                        self.result.settled[index] = SETTLED_CANCELLED
                if self.in_flight > 0:
                    _ = external_call["pthread_cond_wait", c_int](
                        shared[].settled, shared[].mutex
                    )
        for index in range(self.count):
            if self.running[index]:
                self.running[index] = False
                self.result.settled[index] = SETTLED_CANCELLED
        self.in_flight = 0

    def next_settled(mut self, settings: FanOut[Self.S]) -> Tuple[Int, Bool]:
        """Waits for the next branch to settle: one that finished, first, or else the one whose
        timeout ran out first (the earliest started, then the first declared). Returns its index
        and whether it timed out, or -1 when what stops the fan-out fired first. A branch that
        winds down times out by itself, so only finishes are waited for then."""
        var shared = self.shared()
        while True:
            if settings.stops_fired():
                return (-1, False)
            while self.seen < len(shared[].finished):
                var index = shared[].finished[self.seen]
                self.seen += 1
                if self.running[index]:
                    return (index, False)
            var wake = Optional[Int]()
            var now = now_milliseconds()
            if settings.timeout_ms and not settings.winds_down:
                var earliest = -1
                for index in range(self.count):
                    if self.running[index] and (
                        earliest < 0
                        or self.started_at[index] < self.started_at[earliest]
                    ):
                        earliest = index
                var expires = (
                    self.started_at[earliest] + settings.timeout_ms.value()
                )
                if now >= expires:
                    return (earliest, True)
                wake = expires
            if settings.stop_at_ms and (
                not wake or settings.stop_at_ms.value() < wake.value()
            ):
                wake = settings.stop_at_ms
            if len(settings.stop_tokens) > 0 and (
                not wake or now + _POLL_MS < wake.value()
            ):
                wake = now + _POLL_MS
            if wake:
                var at = Timespec.at(wake.value())
                _ = external_call["pthread_cond_timedwait", c_int](
                    shared[].settled, shared[].mutex, Pointer(to=at)
                )
            else:
                _ = external_call["pthread_cond_wait", c_int](
                    shared[].settled, shared[].mutex
                )


def run_fan_out[
    S: Copyable & Deinitable
](
    works: List[Work[S]], var inputs: List[Optional[S]], settings: FanOut[S]
) -> FanOutResult[S]:
    """Runs `works` as `settings` says, each on its own input from `inputs`, until the join is
    decided and nothing more is waited for, and returns how each ended and how the join went.
    """
    var count = len(works)
    var address = _malloc(size_of[_Shared[S]]())
    var shared = Pointer[_Shared[S], MutAnyOrigin](unsafe_from_address=address)
    shared.unsafe_write(_Shared[S]())
    shared[].mutex = _malloc(_SYNC_BYTES)
    shared[].settled = _malloc(_SYNC_BYTES)
    _ = external_call["pthread_mutex_init", c_int](shared[].mutex, 0)
    _ = external_call["pthread_cond_init", c_int](shared[].settled, 0)
    shared[].holders = 1
    for index in range(count):
        var input = Optional[S]()
        swap(input, inputs[index])
        var stream = Optional[StreamContext]()
        if index < len(settings.streams):
            stream = settings.streams[index].copy()
        shared[].slots.append(_Slot[S](works[index], input^, stream^))

    var run = _Run[S](address, count)
    var needed = settings.needed
    if needed == 0:
        run.decided = True
        run.result.met = True
    elif count < needed:
        # A join that needs more branches than there are can't be met: decided before anything
        # starts, and only partial results start them.
        run.decided = True
        run.start_more = settings.keep_succeeded

    _ = external_call["pthread_mutex_lock", c_int](shared[].mutex)
    run.start_more_branches(settings)
    while run.in_flight > 0:
        var next = run.next_settled(settings)
        if next[0] < 0:
            # Stopped from outside: every branch winds down, and is reported cancelled.
            shared[].siblings.cancel()
            run.give_up(settings)
            run.result.stopped = True
            break
        run.record(next[0], next[1], settings)
        if not run.decided and run.counted >= needed:
            run.decided = True
            run.result.met = True
            run.give_up(settings)
            break
        if (
            not run.decided
            and run.counted + run.in_flight + (count - run.next) < needed
        ):
            run.decided = True
            if not settings.keep_succeeded:
                run.start_more = False
                if settings.cancel_siblings_on_failure:
                    run.give_up(settings)
                    break
        run.start_more_branches(settings)
    shared[].holders -= 1
    var last = shared[].holders == 0
    _ = external_call["pthread_mutex_unlock", c_int](shared[].mutex)
    if last:
        _release[S](address)
    var result = FanOutResult[S](0)
    swap(result, run.result)
    if not result.met:
        result.deciding.clear()
    return result^


def _branch_main[S: Copyable & Deinitable](start_address: Int) -> Int:
    """A branch's thread: runs its function, records how it ended, and lets go of the shared
    state, freeing it when it is the last to."""
    var start = Pointer[_Start, MutAnyOrigin](
        unsafe_from_address=start_address
    ).unsafe_take_pointee()
    _free(start_address)
    var shared = Pointer[_Shared[S], MutAnyOrigin](
        unsafe_from_address=start.shared
    )
    ref slot = shared[].slots[start.index]
    var input = slot.input.take()
    try:
        if slot.work.graph:
            var begun = BranchStart(
                start.index, shared[].siblings.copy(), slot.started_at
            )
            slot.output = slot.work.graph.value()(
                slot.work.address, begun, input^
            )
            slot.stopped = not slot.output
        elif slot.work.streaming:
            if not slot.stream:
                raise NodeError.fatal(
                    "streaming node has no StreamContext — use"
                    " run_streaming instead of run"
                )
            slot.output = slot.work.streaming.value()(
                input^, slot.stream.value()
            )
        else:
            slot.output = slot.work(input^)
    except e:
        slot.error = e.copy()
    slot.finished_at = now_milliseconds()
    _ = external_call["pthread_mutex_lock", c_int](shared[].mutex)
    shared[].finished.append(start.index)
    shared[].holders -= 1
    var last = shared[].holders == 0
    _ = external_call["pthread_cond_signal", c_int](shared[].settled)
    _ = external_call["pthread_mutex_unlock", c_int](shared[].mutex)
    if last:
        _release[S](start.shared)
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


def _malloc(size: Int) -> Int:
    var address = external_call["malloc", Int](size)
    if address == 0:
        abort("out of memory")
    return address


def _free(address: Int):
    free(OpaquePointer[MutAnyOrigin](unsafe_from_address=address))
