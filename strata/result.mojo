"""How a run ended: `GraphExecutionResult`, and where an interrupted or cancelled run stands.

A port of Rust's `GraphExecutionResult`, `CancelReason` and `ThreadEnd`
(`strata-core/src/checkpoint.rs`), at Strata v1.0.0. `strata.graph` says when a run ends each way.
"""

from strata.errors import StrataError


@fieldwise_init
struct Interruption(Copyable):
    """Where an interrupted run froze, as Rust's `GraphExecutionResult::Interrupted` says.
    """

    var thread_id: String
    var suspended_node: String
    """The boundary the run froze after, or the subgraph node whose child froze."""
    var next_node: String
    """The node a resume continues at: empty when the boundary has no edges, and a resume then
    has nowhere to go. A subgraph node whose child froze is its own next node."""
    var waiting_at: List[String]
    """Where the thread waits at every level, from the outermost in, as Rust's `waiting_at`:
    `["Approve"]` for a boundary of this graph, `["Work", "Approve"]` for one inside the subgraph
    node `Work`."""


comptime CANCEL_REQUESTED = "requested"
"""Why a result is cancelled: the run's token (`RunOptions.with_cancellation`) was cancelled.
Rust's `CancelReason::Requested`, and the `cancel_reason` its checkpoint records."""


comptime CANCEL_DEADLINE = "deadline"
"""Why a result is cancelled: the run's deadline (`RunOptions.with_deadline`) passed. Rust's
`CancelReason::Deadline`, and the `cancel_reason` its checkpoint records."""


comptime CANCEL_ENDED = "ended"
"""Why a result is cancelled: the thread was ended (`CompiledGraph.end`). Its latest checkpoint
is `ended`, and it can't be resumed. Rust's `CancelReason::Ended`."""


comptime CANCEL_REASON_KEY = "cancel_reason"
"""The checkpoint metadata key a `cancelled` checkpoint records its reason under."""


comptime CANCEL_TIMEOUT = "timeout"
"""The `cancel_reason` a subgraph's child records when the subgraph node's timeout stopped it
while the run went on (`design/17-Async-Execution.md`). Only a nested checkpoint has it: the
parent's node fails, transiently, and no result is cancelled for it."""


@fieldwise_init
struct Cancellation(Copyable):
    """Where a cancelled result stopped, as Rust's `GraphExecutionResult::Cancelled` says.
    """

    var thread_id: String
    var node: String
    """The outermost node the thread stood at."""
    var reason: String
    """Why: `CANCEL_REQUESTED`, `CANCEL_DEADLINE` or `CANCEL_ENDED`."""
    var stopped_at: List[String]
    """Where it stood at every level, from the outermost in: `["Work", "Approve"]` for a wait
    inside a subgraph."""


struct GraphExecutionResult[S: Copyable & Deinitable](Copyable):
    """How a run ended: completed with its final `state`, interrupted at a boundary with the
    state it froze (`interruption` says where), cancelled with the last committed state
    (`cancellation` says where and why), or failed with an `error`."""

    var state: Optional[Self.S]
    var error: Optional[StrataError]
    var interruption: Optional[Interruption]
    var cancellation: Optional[Cancellation]

    def __init__(out self, *, var state: Self.S):
        self.state = Optional[Self.S](state^)
        self.error = Optional[StrataError]()
        self.interruption = Optional[Interruption]()
        self.cancellation = Optional[Cancellation]()

    def __init__(
        out self, *, var state: Self.S, var interruption: Interruption
    ):
        self.state = Optional[Self.S](state^)
        self.error = Optional[StrataError]()
        self.interruption = Optional[Interruption](interruption^)
        self.cancellation = Optional[Cancellation]()

    def __init__(
        out self, *, var state: Self.S, var cancellation: Cancellation
    ):
        self.state = Optional[Self.S](state^)
        self.error = Optional[StrataError]()
        self.interruption = Optional[Interruption]()
        self.cancellation = Optional[Cancellation](cancellation^)

    def __init__(out self, *, var error: StrataError):
        self.state = Optional[Self.S]()
        self.error = Optional[StrataError](error^)
        self.interruption = Optional[Interruption]()
        self.cancellation = Optional[Cancellation]()

    def is_completed(self) -> Bool:
        return (
            Bool(self.state) and not self.interruption and not self.cancellation
        )

    def is_interrupted(self) -> Bool:
        return Bool(self.interruption)

    def is_cancelled(self) -> Bool:
        return Bool(self.cancellation)

    def is_failed(self) -> Bool:
        return Bool(self.error)


struct ThreadEnd(Copyable):
    """Who ends a thread with `CompiledGraph.end_with` (`design/28-Ending-A-Thread.md`), as
    Rust's `ThreadEnd`."""

    comptime REASON_KEY = "strata.end_reason"
    """The checkpoint `metadata` key an end's reason is recorded under."""
    comptime ENDED_BY_KEY = "strata.ended_by"
    """The checkpoint `metadata` key `ended_by` is recorded under."""
    comptime REQUESTED = "requested"
    """The reason a caller's end records: it was asked for."""
    comptime TIMED_OUT = "timed_out"
    """The reason Rust's engine records when a wait times out with no timeout route. This
    engine has no waits that time out yet, so it never writes it."""

    var ended_by: Optional[String]
    """Who ended it, when known: an operator, a service, a reviewer."""
    var reason: String
    """Why: `REQUESTED` for every caller's end."""

    def __init__(out self):
        """An end by nobody in particular."""
        self.ended_by = None
        self.reason = Self.REQUESTED

    @staticmethod
    def by(ended_by: String) -> Self:
        """An end by `ended_by`."""
        var end = Self()
        end.ended_by = ended_by
        return end^
