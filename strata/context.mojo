"""What a node is told about the run it is part of, and what a caller passes for one run: a port
of the parts of Rust's `NodeContext` and `RunOptions` (`strata-core/src/context.rs`, Strata
v1.0.0) that a Mojo graph can hold so far.

A node added with a handler that takes a `NodeContext` as well as the state
(`StateGraph.add_node(name, def(var S, NodeContext) raises -> S)`) gets one each time it runs:

- `thread_id()`: the thread the caller passed to `run` or `resume`, at every depth; empty in
  `run(state)`, a run with no thread.
- `node()`: the node's own name, and `node_path()` its qualified name: the same at the top level,
  and `<subgraph>/<node>` inside a subgraph, to any depth (`Work/Inner/Send`).
- `attempt()`: 1-based: which attempt of a fallible node this is, retries included
  (`strata.recovery`). Always 1 for a node that isn't fallible, which is never retried.
- `decision()`: the answer to the most recent interrupt boundary of the node's level
  (`design/21-Typed-Human-Signals.md`): set from the resume that answered it on, for every node
  after it, until another boundary is answered. Kept across a failed or cancelled thread's resume,
  which doesn't replace it. None when no boundary has been answered.
- `last_failure()`: set only in a fallback node's context, on every attempt of it: why the node
  whose recovery policy went on there failed (`strata.recovery.NodeFailure`). None everywhere
  else, including the node after the fallback, and in a fallback a resume starts at.
- `run_id()`: the run's id, from `RunOptions.with_run_id` or a fresh UUID v7 per run. A resume is
  a new run with a new id. Empty in a hand-built context.
- `metadata()`: the run's metadata (`RunOptions.with_metadata`), merged with a resumed
  checkpoint's caller keys. Empty when there is none.
- `cancellation()`: the attempt's own token (`strata.cancel`), cancelled when the engine stops
  waiting for it: the run was cancelled, its deadline passed, or the node timed out. A handler
  that checks it can stop work nobody will use. Cancelling it doesn't cancel the run. Nothing
  cancels it in an attempt nothing can stop (no node timeout, and no token or deadline for the
  run), which runs on the engine's own thread.
- `stream()`: where the node writes its chunks (`strata.streaming`), present exactly when the run
  streams, as Rust gives an async node one.

`RunOptions` is what `run_with`, `resume_with` and `end_with` take besides the thread
(`design/17-Async-Execution.md`, `design/18-Run-Observability.md`,
`design/24-Loop-Circuit-Breaker.md`): metadata stamped on every checkpoint the run writes, a run
id, a hop limit for this run only, a cancellation token and a deadline. Not here yet: history,
services, an observer, a lease, a scheduler and a priority.

Not in a context yet: history, services, a span and an idempotency key. A parallel group's
branches don't get a context yet (a streaming branch gets its `StreamContext`).
"""

from std.collections import Dict

from strata.cancel import CancellationToken
from strata.checkpoint import HumanDecision
from strata.recovery import NodeFailure
from strata.streaming import StreamContext

comptime _ENGINE_KEYS = ["error", "error_kind", "attempts", "cancel_reason"]
"""The metadata keys the engine writes outside the `strata.` prefix, as Rust's `ENGINE_KEYS`."""


def _is_reserved_metadata_key(key: String) -> Bool:
    """Whether a checkpoint's `metadata` key is the engine's, which a caller can't set, as Rust's
    `run_metadata::is_reserved`: `error`, `error_kind`, `attempts`, `cancel_reason`, or any key
    starting `strata.`."""
    if key.startswith("strata."):
        return True
    for engine in materialize[_ENGINE_KEYS]():
        if key == engine:
            return True
    return False


def _caller_metadata(
    stored: Optional[Dict[String, String]], given: Dict[String, String]
) -> Dict[String, String]:
    """A resume's or an end's metadata, as Rust's `run_metadata::resumed`: the caller keys of the
    checkpoint it loaded (none of the engine's), with `given` laid over them key by key.
    """
    var merged = Dict[String, String]()
    if stored:
        for entry in stored.value().items():
            if not _is_reserved_metadata_key(entry.key):
                merged[entry.key] = entry.value
    for entry in given.items():
        merged[entry.key] = entry.value
    return merged^


struct RunOptions(Copyable):
    """What one run, resume or end takes besides its thread, as Rust's `RunOptions`.
    """

    var metadata: Dict[String, String]
    """Caller metadata (`tenant`, `incident`, ...), stamped on every checkpoint the run writes and
    handed to every node as `NodeContext.metadata()`."""
    var run_id: Optional[String]
    """The id `NodeContext.run_id()` gives; a fresh UUID v7 per run when None."""
    var max_node_hops: Optional[Int]
    """Replaces the graph's compiled hop limit for this run only; None keeps it."""
    var cancellation: Optional[CancellationToken]
    """Cancelling it stops the run (`with_cancellation`)."""
    var deadline_ms: Optional[Int]
    """When the run must stop, in milliseconds since 1970 (`with_deadline`)."""

    def __init__(out self):
        self.metadata = Dict[String, String]()
        self.run_id = None
        self.max_node_hops = None
        self.cancellation = None
        self.deadline_ms = None

    def with_metadata(var self, key: String, value: String) -> Self:
        """Caller metadata, stamped on every checkpoint the run writes, beside the engine's own
        keys, and handed to every node as `NodeContext.metadata()`. Setting a key again replaces
        its value. A resume carries forward the caller keys of the checkpoint it resumes, with
        these laid over them key by key; an end does the same for its `ended` checkpoint.

        The engine's keys share the map, so `error`, `error_kind`, `attempts`, `cancel_reason`,
        every key starting `strata.`, and an empty key are refused: the run fails with
        `ExecutionAborted` ("run metadata key '<key>' is reserved") before anything is loaded or
        written."""
        self.metadata[key] = value
        return self^

    def with_run_id(var self, run_id: String) -> Self:
        """The id `NodeContext.run_id()` gives every node of the run; a fresh UUID v7 per call when
        not set. The engine doesn't check that it is unique. An empty id is refused like a
        reserved metadata key."""
        self.run_id = run_id
        return self^

    def with_max_node_hops(var self, limit: Int) -> Self:
        """Replaces the graph's compiled `CompileOptions.with_max_node_hops` for this run or
        resume, higher or lower, or sets one on a graph compiled without. It isn't saved, so the
        next resume uses the compiled limit unless it passes this again. Below 1 is refused like a
        reserved metadata key."""
        self.max_node_hops = limit
        return self^

    def with_cancellation(var self, token: CancellationToken) -> Self:
        """Cancelling `token` (from another thread: the run blocks this one) stops the run, as
        Rust's `with_cancellation`: before the next node starts, or while a node runs, which the
        engine stops waiting for. The run then saves a `cancelled` checkpoint at that node,
        holding the state it started with, with `cancel_reason` `requested`, and returns
        cancelled (`CANCEL_REQUESTED`). A resume re-enters the node. Nothing is retried and no
        fallback runs: a cancellation isn't a failure. A run started with a cancelled token runs
        nothing and saves its `cancelled` checkpoint at the node it would have started.
        """
        self.cancellation = token.copy()
        return self^

    def with_deadline(var self, deadline_ms: Int) -> Self:
        """When the run must stop, in milliseconds since 1970 (`strata.clock.now_milliseconds()`
        plus how long it may take), as Rust's `with_deadline`: once it passes, the run stops as
        if its token had been cancelled, with `cancel_reason` `deadline` (`CANCEL_DEADLINE`).
        It is absolute, so one deadline can cover a run, its freeze and its resume. A token
        cancelled as well makes the reason `requested`."""
        self.deadline_ms = deadline_ms
        return self^

    def validate(self) -> Optional[String]:
        """Why the run can't start with these options, as Rust's `RunOptions::validate`: an empty
        or reserved metadata key (the first in sorted order), an empty run id, or a hop limit
        below 1. None when nothing refuses it."""
        var keys = List[String]()
        for key in self.metadata.keys():
            keys.append(key)
        sort(keys)
        for key in keys:
            if key.byte_length() == 0:
                return String("run metadata keys can't be empty")
            if _is_reserved_metadata_key(key):
                return "run metadata key '" + key + "' is reserved"
        if self.run_id and self.run_id.value().byte_length() == 0:
            return String("a run id can't be empty")
        if self.max_node_hops and self.max_node_hops.value() < 1:
            return String("a run's max_node_hops must be at least 1")
        return None


struct NodeContext(Copyable):
    var _thread_id: String
    var _node: String
    var _node_path: String
    var _attempt: Int
    var _decision: Optional[HumanDecision]
    var _last_failure: Optional[NodeFailure]
    var _run_id: String
    var _metadata: Dict[String, String]
    var _cancellation: Optional[CancellationToken]
    var _stream: Optional[StreamContext]

    def __init__(out self, thread_id: String, node: String):
        """A context for testing a handler on its own, as Rust's `NodeContext::new`: `node` at the
        top level of thread `thread_id`, attempt 1, no decision, no metadata, no run id, and a
        token nothing cancels.
        """
        self._thread_id = thread_id
        self._node = node
        self._node_path = node
        self._attempt = 1
        self._decision = None
        self._last_failure = None
        self._run_id = String()
        self._metadata = Dict[String, String]()
        self._cancellation = None
        self._stream = None

    def with_run_id(var self, run_id: String) -> Self:
        """This context, as part of run `run_id`."""
        self._run_id = run_id
        return self^

    def with_metadata(var self, key: String, value: String) -> Self:
        """This context, with `key` set to `value` in the run's metadata."""
        self._metadata[key] = value
        return self^

    def with_cancellation(var self, token: CancellationToken) -> Self:
        """This context, with `token` as the attempt's: for testing a handler that checks it.
        """
        self._cancellation = token.copy()
        return self^

    def with_decision(var self, var decision: HumanDecision) -> Self:
        """This context, with `decision` in effect: for testing a handler that reads one.
        """
        self._decision = decision^
        return self^

    def with_attempt(var self, attempt: Int) -> Self:
        """This context, as attempt `attempt` (1-based)."""
        self._attempt = attempt
        return self^

    def with_last_failure(var self, var failure: NodeFailure) -> Self:
        """This context, as a fallback's: `failure` is why the node before it failed.
        """
        self._last_failure = failure^
        return self^

    def thread_id(self) -> String:
        """The thread id the caller passed to `run` or `resume`; empty in a run with no thread.
        """
        return self._thread_id

    def node(self) -> String:
        """The node's own name."""
        return self._node

    def node_path(self) -> String:
        """The node's qualified name: its name at the top level, and inside a subgraph its name
        under the subgraph node's path (`Work/Send`)."""
        return self._node_path

    def attempt(self) -> Int:
        """1-based: which attempt of the node this is, retries included. Always 1 for a node
        that isn't fallible."""
        return self._attempt

    def decision(self) -> Optional[HumanDecision]:
        """The answer to the most recent interrupt boundary of the node's level, or None when no
        boundary of it has been answered."""
        return self._decision.copy()

    def run_id(self) -> String:
        """The id of the run this node is part of: what `RunOptions.with_run_id` supplied, or the
        one the engine made. A resume is a new run with a new id. Empty in a hand-built context.
        """
        return self._run_id

    def metadata(self) -> Dict[String, String]:
        """The run's metadata (`RunOptions.with_metadata`, merged with a resumed checkpoint's
        caller keys). Empty when there is none."""
        return self._metadata.copy()

    def stream(self) -> Optional[StreamContext]:
        """Where the node writes its chunks, named after its path, as Rust's `NodeContext::stream`:
        present exactly when the run streams (`run_streaming`, `resume_streaming`).
        """
        return self._stream.copy()

    def cancellation(self) -> CancellationToken:
        """The attempt's own token, as Rust's `NodeContext::cancellation`: cancelled when the
        engine stops waiting for this attempt, because the run was cancelled, its deadline passed
        or the node timed out. Cancelling it doesn't cancel the run. Without one (an attempt
        nothing can stop, or a hand-built context), a fresh token nothing cancels.
        """
        if self._cancellation:
            return self._cancellation.value().copy()
        return CancellationToken()

    def last_failure(self) -> Optional[NodeFailure]:
        """Why the node whose recovery policy went on at this one failed: set only in a fallback
        node's context, on every attempt of it, and None everywhere else."""
        return self._last_failure.copy()
