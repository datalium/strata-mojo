"""Parallel groups: one node whose branches all start from the state it was given, and run at once.

A port of Rust's `strata-core/src/parallel.rs` (`design/14-Parallel-Execution.md` and
`design/26-Parallel-Group-Controls-And-Joins.md`) at Strata v1.0.0. `ParallelBranches[S]` lists a
group's branches, each a name and a handler like a node's; `StateGraph.add_parallel_group(name,
branches, reducer)` makes them a node. The reducer gets the state the group started with and every
branch's state, in declaration order, whichever finished first, and returns the state the group
commits.

`add_parallel_group_with(name, branches, reducer, options)` takes `ParallelGroupOptions`, and
`add_parallel_group_with_outcomes` a reducer that gets every branch's `BranchOutcome` instead (its
status, its state or its error) and how the join went (`BranchOutcomes`). The options, as Rust's:

- `with_max_concurrency(n)`: at most `n` branches run at once; the rest start in declaration order
  as running ones settle.
- `with_branch_timeout(ms)`: each branch's own timeout, from when it starts. A branch that runs
  over is a transient failure, `branch '<name>' timed out after <ms> ms`, status `TIMED_OUT`.
- `with_join(JoinPolicy...)`: when the group is done. `all()` (the default) when every branch
  succeeded, `first_success()` when one did, `first_matching(predicate)` when one did with a
  result the predicate passes, `quorum(n)` when `n` did. Then the branches still running lost
  the race: they are cancelled, and the ones the limit held back never start. "First" is the
  order the group saw them settle.
- `with_partial(PartialResults.KEEP_SUCCEEDED)` (`keep_succeeded()`): what a join that can no
  longer be met does. A failure only matters then: under `FAIL_GROUP` (the default) the group
  fails, at once, unless `with_cancel_siblings_on_failure(False)` lets the running branches
  finish first; under `KEEP_SUCCEEDED` it waits for every branch and reduces over all of them,
  flagged unmet, failing only if none succeeded.

The plain reducer gets the deciding branches' states when the join was met (every branch's, for
`all()`), else every succeeded branch's, in declaration order. A group without options is
`all()` and `FAIL_GROUP`: it fails at the first branch seen to fail, without waiting for the
others.

The group's failure is a `NodeError`, as Rust's `failure` makes it: each failed branch named in
declaration order (`branch 'b': bad input`, joined with `; `), after `no branch matched the join
(<n> succeeded)` for `first_matching` or `quorum of <n> not reached: <k> of <m> branches
succeeded` for a quorum. It is transient if a retry could meet the join, counting each transient
failure as a branch that might succeed next time, with the longest hint among them; otherwise
fatal. So a group's `RecoveryPolicy` can retry it (every branch runs again) or fall back.

A branch added with `branch` that raises fails fatally; one added with `fallible_branch` raises a
`NodeError` (`strata.recovery`). Branches run on threads (`strata._threads`), so a branch handler
must be safe to run beside the others. It gets its own copy of the state, so it can't see another
branch's work. A thread can't be stopped: a branch the group gives up on (a loser, a sibling of a
failure, one that timed out) runs on until it returns, and its result is dropped.

Not here yet: run events (Rust's `BranchCompleted` reasons and `JoinDecided`), branch metadata,
streaming branches, and a branch's `NodeContext` (so a branch can't see that it was given up on).
"""

from strata._threads import (
    FanOut,
    FanOutResult,
    SETTLED_CANCELLED,
    SETTLED_FAILED,
    SETTLED_SUCCEEDED,
    SETTLED_TIMED_OUT,
    Work,
    run_fan_out,
)
from strata.recovery import NodeError
from strata.streaming import StreamContext


struct JoinKind:
    """Which join a `JoinPolicy` is, as the definition writes it."""

    comptime ALL = "all"
    comptime FIRST_SUCCESS = "first_success"
    comptime FIRST_MATCHING = "first_matching"
    comptime QUORUM = "quorum"


struct PartialResults:
    """What a group does when its join can no longer be met, as the definition writes it.
    """

    comptime FAIL_GROUP = "fail_group"
    """The group fails. The default, and how groups always behaved."""
    comptime KEEP_SUCCEEDED = "keep_succeeded"
    """The group waits for every branch, then reduces over all of them, flagged unmet. It fails
    only if no branch succeeded."""


struct BranchStatus:
    """How one branch of a group ended, as an outcomes reducer sees it."""

    comptime SUCCEEDED = "succeeded"
    comptime FAILED = "failed"
    """It failed with a `NodeError`."""
    comptime TIMED_OUT = "timed_out"
    """It ran over the group's branch timeout."""
    comptime CANCELLED = "cancelled"
    """The group was done without it: it lost the race, a sibling failed, or it never started."""


struct JoinPolicy[S: Copyable & Deinitable](Copyable, Movable):
    """When a parallel group is done, as Rust's `JoinPolicy`. Branches still running when it is
    met are cancelled: they lost the race."""

    comptime Predicate = def(Self.S) thin -> Bool

    var kind: String
    """One of `JoinKind`'s."""
    var count: Optional[Int]
    """A quorum's count."""
    var predicate: Optional[Self.Predicate]
    var description: Optional[String]
    """A `first_matching` predicate's description, exported as the join's `condition`."""

    def __init__(out self, kind: String):
        self.kind = kind
        self.count = None
        self.predicate = None
        self.description = None

    @staticmethod
    def all() -> Self:
        """Done when every branch succeeded. The default."""
        return Self(JoinKind.ALL)

    @staticmethod
    def first_success() -> Self:
        """Done when one branch succeeded: the first to."""
        return Self(JoinKind.FIRST_SUCCESS)

    @staticmethod
    def first_matching(predicate: Self.Predicate) -> Self:
        """Done when a branch succeeded with a result that passes `predicate`: the first to. The
        predicate runs on the group's thread, once per succeeded branch until the join is
        decided, so it must be cheap."""
        var join = Self(JoinKind.FIRST_MATCHING)
        join.predicate = predicate
        return join^

    @staticmethod
    def quorum(count: Int) -> Self:
        """Done when `count` branches succeeded: the first `count` to. `compile()` refuses a
        count below 1 or above the group's branch count (`STRATA_ERR_INVALID_QUORUM`).
        """
        var join = Self(JoinKind.QUORUM)
        join.count = count
        return join^

    def described(var self, description: String) -> Self:
        """Describes a `first_matching` predicate; exported as the join's `condition`. Ignored
        for the other policies."""
        if self.kind == JoinKind.FIRST_MATCHING:
            self.description = description
        return self^


struct ParallelGroupOptions[S: Copyable & Deinitable](Copyable, Movable):
    """How a parallel group runs its branches and decides it is done, as Rust's. The defaults are
    how groups always behaved."""

    var max_concurrency: Optional[Int]
    var branch_timeout_ms: Optional[Int]
    var cancel_siblings_on_failure: Bool
    var partial: String
    """One of `PartialResults`'."""
    var join: JoinPolicy[Self.S]

    def __init__(out self):
        self.max_concurrency = None
        self.branch_timeout_ms = None
        self.cancel_siblings_on_failure = True
        self.partial = PartialResults.FAIL_GROUP
        self.join = JoinPolicy[Self.S].all()

    def with_max_concurrency(var self, limit: Int) -> Self:
        """At most `limit` branches run at once; the rest start in declaration order as running
        ones settle. `compile()` refuses a limit below 1. A branch the group gives up on settles
        at once and frees its slot, though its handler may still be running."""
        self.max_concurrency = limit
        return self^

    def with_branch_timeout(var self, milliseconds: Int) -> Self:
        """Each branch's own timeout, from when it starts: a transient failure of that branch
        only, reported as `BranchStatus.TIMED_OUT`. `compile()` refuses one below 1 ms.
        """
        self.branch_timeout_ms = milliseconds
        return self^

    def with_cancel_siblings_on_failure(var self, cancel: Bool) -> Self:
        """Under `PartialResults.FAIL_GROUP`, when the join can no longer be met: give up on the
        branches still running and fail at once (True, the default), or let them finish and fail
        then."""
        self.cancel_siblings_on_failure = cancel
        return self^

    def with_partial(var self, partial: String) -> Self:
        """`PartialResults.FAIL_GROUP` or `PartialResults.KEEP_SUCCEEDED`."""
        self.partial = partial
        return self^

    def keep_succeeded(var self) -> Self:
        """`with_partial(PartialResults.KEEP_SUCCEEDED)`."""
        return self^.with_partial(PartialResults.KEEP_SUCCEEDED)

    def with_join(var self, var join: JoinPolicy[Self.S]) -> Self:
        self.join = join^
        return self^

    def exports_join(self) -> Bool:
        """Whether the definition has a `join` for this group: not for the default (`all()`,
        failing the group)."""
        return (
            self.join.kind != JoinKind.ALL
            or self.partial != PartialResults.FAIL_GROUP
        )


@fieldwise_init
struct BranchOutcome[S: Copyable & Deinitable](Copyable, Movable):
    """One branch's result, as an outcomes reducer sees it."""

    var name: String
    var status: String
    """One of `BranchStatus`'."""
    var state: Optional[Self.S]
    """Its result state: set exactly when it succeeded."""
    var error: Optional[NodeError]
    """Why it failed: set when it failed or timed out."""


struct BranchOutcomes[S: Copyable & Deinitable](Copyable, Movable):
    """Every branch's `BranchOutcome`, in declaration order, and how the join went: what
    `add_parallel_group_with_outcomes`' reducer receives."""

    var outcomes: List[BranchOutcome[Self.S]]
    var join_met: Bool
    """Whether the join was met. False only under `PartialResults.KEEP_SUCCEEDED`, when the group
    reduces over what it has after the join could no longer be met."""
    var deciding: List[String]
    """The branches that met the join, in the order they did: a race's winner, a quorum's first
    `count`, every branch for `all()`. Empty when the join wasn't met."""
    var _deciding_at: List[Int]

    def __init__(
        out self,
        var outcomes: List[BranchOutcome[Self.S]],
        join_met: Bool,
        var deciding_at: List[Int],
    ):
        self.deciding = List[String]()
        for index in deciding_at:
            self.deciding.append(outcomes[index].name)
        self.outcomes = outcomes^
        self.join_met = join_met
        self._deciding_at = deciding_at^

    def __len__(self) -> Int:
        return len(self.outcomes)

    def succeeded(self) -> List[Self.S]:
        """The succeeded branches' states, in declaration order."""
        var states = List[Self.S]()
        for outcome in self.outcomes:
            if outcome.state:
                states.append(outcome.state.value().copy())
        return states^

    def get(self, branch: String) -> Optional[BranchOutcome[Self.S]]:
        """The outcome of the branch named `branch`, if the group has one."""
        for outcome in self.outcomes:
            if outcome.name == branch:
                return outcome.copy()
        return None

    def counted_states(var self) -> List[Self.S]:
        """What the plain reducer gets: the deciding branches' states when the join was met, else
        every succeeded branch's, in declaration order."""
        var states = List[Self.S]()
        for index in range(len(self.outcomes)):
            var counts = not self.join_met
            for deciding in self._deciding_at:
                counts = counts or deciding == index
            if counts and self.outcomes[index].state:
                states.append(self.outcomes[index].state.take())
        return states^


struct ParallelBranches[S: Copyable & Deinitable](Copyable, Movable):
    """A parallel group's branches, in declaration order. Built with `branch`; `compile()`
    refuses a group with none, or two of one name."""

    comptime Handler = def(var Self.S) thin raises -> Self.S
    comptime FallibleHandler = def(var Self.S) thin raises NodeError -> Self.S
    comptime StreamingHandler = def(
        var Self.S, StreamContext
    ) thin raises NodeError -> Self.S

    var names: List[String]
    var handlers: List[Work[Self.S]]
    var metadata: Dict[String, Dict[String, String]]
    """Each branch's metadata, by the name it was set for (`set_metadata`)."""

    def __init__(out self):
        self.names = List[String]()
        self.handlers = List[Work[Self.S]]()
        self.metadata = Dict[String, Dict[String, String]]()

    def set_metadata(
        var self, branch: String, var metadata: Dict[String, String]
    ) -> Self:
        """Describes `branch` in the exported definition, as Rust's `set_metadata`
        (`design/22-Graph-Structure-In-Definitions.md`): string keys and values, such as the
        agent it runs, which the engine never reads. Setting it again replaces it, and it may be
        set before the branch is added. `compile()` refuses metadata for a name that isn't a
        branch of the group, an empty key, and a key starting `strata.`, with Rust's messages.
        """
        self.metadata[branch] = metadata^
        return self^

    def metadata_list(self) -> List[Optional[Dict[String, String]]]:
        """Each branch's metadata, or none, in declaration order: what the export writes.
        """
        var found = List[Optional[Dict[String, String]]]()
        for name in self.names:
            found.append(self.metadata.get(name))
        return found^

    def branch(var self, name: String, handler: Self.Handler) -> Self:
        """Adds a branch: `handler` gets its own copy of the group's entry state and returns its
        result. A handler that raises fails the group, fatally."""
        self.names.append(name)
        self.handlers.append(Work[Self.S](handler))
        return self^

    def fallible_branch(
        var self, name: String, handler: Self.FallibleHandler
    ) -> Self:
        """`branch`, with a handler that raises a `NodeError`: a transient one leaves the group's
        failure transient, so the group's recovery policy can retry it."""
        self.names.append(name)
        self.handlers.append(Work[Self.S](handler))
        return self^

    def streaming_branch(
        var self, name: String, handler: Self.StreamingHandler
    ) -> Self:
        """`fallible_branch`, with a handler that also gets a `StreamContext` named
        `<group>/<branch>` (`strata.streaming`), as Rust's `streaming_branch`: it writes tokens
        while it runs, between the group's own `NODE_START` and `NODE_END`. A group with one runs
        only under `run_streaming` or `resume_streaming`: a plain run fails at the group before
        any branch starts."""
        self.names.append(name)
        self.handlers.append(Work[Self.S](streaming=handler))
        return self^

    def has_streaming_branch(self) -> Bool:
        """Whether a branch streams, so the group needs a run that streams."""
        for work in self.handlers:
            if work.streaming:
                return True
        return False

    def __len__(self) -> Int:
        return len(self.names)


def _branch_failure(
    name: String, message: String, noun: String = "branch"
) -> String:
    """How a group's failure names a branch that failed (a map's, an item: `noun` `item`), as
    Rust's `failure` does."""
    return noun + " '" + name + "': " + message


def _join_failure[
    S: Copyable & Deinitable
](
    kind: String,
    needed: Int,
    results: BranchOutcomes[S],
    noun: String = "branch",
    nouns: String = "branches",
) -> NodeError:
    """A group's failure once its join, `kind` needing `needed` successes, wasn't met, as Rust's
    `failure` makes it: why the join wasn't met when that isn't "a branch failed", then every
    failure's `_branch_failure` in declaration order, joined with `; `. Transient if a retry could
    meet the join, counting each transient failure as a branch that might succeed next time,
    with the longest hint among the failures; otherwise fatal. A map's failure calls its
    branches items (`noun`, `nouns`)."""
    var succeeded = 0
    var parts = List[String]()
    for outcome in results.outcomes:
        if outcome.state:
            succeeded += 1
    if kind == JoinKind.FIRST_MATCHING:
        parts.append(
            "no "
            + noun
            + " matched the join ("
            + String(succeeded)
            + " succeeded)"
        )
    elif kind == JoinKind.QUORUM:
        parts.append(
            "quorum of "
            + String(needed)
            + " not reached: "
            + String(succeeded)
            + " of "
            + String(len(results.outcomes))
            + " "
            + nouns
            + " succeeded"
        )
    var fatal = 0
    var hint = Optional[Int]()
    for outcome in results.outcomes:
        if not outcome.error:
            continue
        ref error = outcome.error.value()
        parts.append(_branch_failure(outcome.name, error.message(), noun))
        if not error.is_transient():
            fatal += 1
        var after = error.retry_after_ms()
        if after and (not hint or after.value() > hint.value()):
            hint = after
    if len(parts) == 0:
        parts.append("no " + nouns + " to run")
    var message = String()
    for index in range(len(parts)):
        if index > 0:
            message += "; "
        message += parts[index]
    if len(results.outcomes) - fatal < needed:
        return NodeError.fatal(message)
    if hint:
        return NodeError.transient_after(message, hint.value())
    return NodeError.transient(message)


def _outcomes_of[
    S: Copyable & Deinitable
](names: List[String], mut ran: FanOutResult[S]) -> BranchOutcomes[S]:
    """What `run_fan_out` says about branches named `names`, as their outcomes. Their states are
    moved out of `ran`."""
    var outcomes = List[BranchOutcome[S]]()
    for index in range(len(names)):
        var status: String
        var settled = ran.settled[index]
        if settled == SETTLED_SUCCEEDED:
            status = BranchStatus.SUCCEEDED
        elif settled == SETTLED_FAILED:
            status = BranchStatus.FAILED
        elif settled == SETTLED_TIMED_OUT:
            status = BranchStatus.TIMED_OUT
        else:
            status = BranchStatus.CANCELLED
        var state = Optional[S]()
        swap(state, ran.states[index])
        outcomes.append(
            BranchOutcome[S](
                names[index], status, state^, ran.errors[index].copy()
            )
        )
    return BranchOutcomes[S](outcomes^, ran.met, ran.deciding.copy())


def _any_succeeded[
    S: Copyable & Deinitable
](results: BranchOutcomes[S]) -> Bool:
    """Whether any branch succeeded."""
    for outcome in results.outcomes:
        if outcome.state:
            return True
    return False


def _group_failure(names: List[String], errors: List[NodeError]) -> NodeError:
    """`_join_failure` for an `all()` group whose only branches are `names`, which failed with
    `errors`: fatal when any of them is, otherwise transient, with the longest hint among them.
    """
    var outcomes = List[BranchOutcome[Int]]()
    for index in range(len(names)):
        outcomes.append(
            BranchOutcome[Int](
                names[index],
                BranchStatus.FAILED,
                None,
                errors[index].copy(),
            )
        )
    var needed = len(names)
    return _join_failure(
        JoinKind.ALL,
        needed,
        BranchOutcomes[Int](outcomes^, False, List[Int]()),
    )


struct _ParallelGroup[S: Copyable & Deinitable](Copyable, Movable):
    """A parallel group as a graph keeps it: its branches, its options, and one of its two
    reducers."""

    comptime Reducer = def(Self.S, var List[Self.S]) thin -> Self.S
    comptime OutcomesReducer = def(
        Self.S, var BranchOutcomes[Self.S]
    ) thin -> Self.S

    var branches: ParallelBranches[Self.S]
    var options: ParallelGroupOptions[Self.S]
    var reducer: Optional[Self.Reducer]
    var outcomes_reducer: Optional[Self.OutcomesReducer]

    def __init__(
        out self,
        var branches: ParallelBranches[Self.S],
        var options: ParallelGroupOptions[Self.S],
        reducer: Self.Reducer,
    ):
        self.branches = branches^
        self.options = options^
        self.reducer = reducer
        self.outcomes_reducer = None

    def __init__(
        out self,
        var branches: ParallelBranches[Self.S],
        var options: ParallelGroupOptions[Self.S],
        outcomes_reducer: Self.OutcomesReducer,
    ):
        self.branches = branches^
        self.options = options^
        self.reducer = None
        self.outcomes_reducer = outcomes_reducer

    def needed(self) -> Int:
        """How many successes meet the join."""
        var count = len(self.branches.names)
        ref join = self.options.join
        if join.kind == JoinKind.ALL:
            return count
        if join.kind == JoinKind.QUORUM:
            return join.count.or_else(count)
        return 1

    def run(
        self, entry: Self.S, stream: Optional[StreamContext] = None
    ) raises NodeError -> Self.S:
        """Runs the group from `entry` until its join is decided, then reduces, or raises
        `_join_failure` when the join wasn't met and there is nothing to keep. In a run that
        streams, `stream` is the group's own context, and each streaming branch writes through
        one named under it."""
        var settings = FanOut[Self.S](self.branches.names.copy(), self.needed())
        if stream:
            for index in range(len(self.branches.names)):
                if self.branches.handlers[index].streaming:
                    settings.streams.append(
                        stream.value().for_node(
                            stream.value().node_name()
                            + "/"
                            + self.branches.names[index]
                        )
                    )
                else:
                    settings.streams.append(None)
        settings.max_concurrency = self.options.max_concurrency
        settings.timeout_ms = self.options.branch_timeout_ms
        settings.cancel_siblings_on_failure = (
            self.options.cancel_siblings_on_failure
        )
        settings.keep_succeeded = (
            self.options.partial == PartialResults.KEEP_SUCCEEDED
        )
        settings.predicate = self.options.join.predicate
        var inputs = List[Optional[Self.S]]()
        for _ in range(len(self.branches.names)):
            inputs.append(entry.copy())
        var ran = run_fan_out(self.branches.handlers, inputs^, settings)
        var results = _outcomes_of(self.branches.names, ran)
        if not ran.met and not (
            settings.keep_succeeded and _any_succeeded(results)
        ):
            raise _join_failure(
                self.options.join.kind, settings.needed, results
            )
        if self.outcomes_reducer:
            return self.outcomes_reducer.value()(entry, results^)
        return self.reducer.value()(entry, results^.counted_states())
