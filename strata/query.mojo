"""Listing threads and reading a thread's log: a port of Rust's query port, `CheckpointQuery`
(`strata-core/src/store.rs`, and `page_from_latest` in `strata-memory/src/support.rs`), at Strata
v1.0.0 (`design/19-Async-Queryable-Store.md`).

- `list_threads(query)` gives one page of the threads `query` matches, most recently updated
  first, then by thread id descending, both compared byte-wise. Each is a `ThreadSummary` of its
  latest checkpoint: enough to act on without loading it. A page that has more after it carries a
  `next_cursor`; pass it back with `with_cursor` for the next one. Only a page with none is the
  last.
- `get_log(thread_id, after_sequence, limit)` gives up to `limit` of a thread's checkpoints with
  a sequence above `after_sequence`, oldest first. An unknown thread gives an empty page.
- A thread's state comes from its latest checkpoint: `THREAD_RESUMED` once that was resumed, else
  its status.
- `ThreadQuery` filters by states, metadata pairs (every pair must match, engine keys too), a
  time window on `updated_at` (exclusive at both ends), `due_by` (waiting, not resumed, with an
  innermost `wake_at` at or before it), and the graph that wrote the outermost level. A page
  holds 1 to `MAX_PAGE_SIZE` threads.
- The cursor is base64url without padding of the JSON array `[updated_at, thread_id]`, the same
  in every engine and the CLI (`schema/README.md`, "Thread listing cursor"), so a cursor from one
  decodes in another.

Every store answers `schema/fixtures/checkpoint-query/cases.json` as Rust's and .NET's do.

Where it differs from Rust: Mojo has no date-time type, so times are the text the engines store,
`YYYY-MM-DDTHH:MM:SSZ` (`updated_at` and the query's bounds), and a query refuses any other shape.
A thread's state and a checkpoint's status are their stored names, as strings.
"""

from std.collections import Dict

from strata.checkpoint import (
    STATUS_CANCELLED,
    STATUS_COMPLETED,
    STATUS_ENDED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    STATUS_RUNNING,
    Checkpoint,
    CheckpointWait,
    GraphIdentity,
)
from strata.json import JSON_ARRAY, JSON_STRING, json_string, parse_json

comptime THREAD_INTERRUPTED = "interrupted"
"""Waiting: the latest checkpoint is `interrupted` and was not resumed."""
comptime THREAD_FAILED = "failed"
"""Stopped by a node failure, not resumed."""
comptime THREAD_CANCELLED = "cancelled"
"""Stopped by cancellation or a deadline, not resumed."""
comptime THREAD_RESUMED = "resumed"
"""A resume began from the latest checkpoint. The resumed run may still be running, may have
completed (which writes nothing), or may have died: the store can't tell which."""
comptime THREAD_COMPLETED = "completed"
"""The latest checkpoint is `completed`."""
comptime THREAD_ENDED = "ended"
"""The thread was ended where it stood."""
comptime THREAD_RUNNING = "running"
"""The latest checkpoint is `running`: a run is going on, or its process died."""

comptime THREAD_STATES = [
    THREAD_INTERRUPTED,
    THREAD_FAILED,
    THREAD_CANCELLED,
    THREAD_RESUMED,
    THREAD_COMPLETED,
    THREAD_ENDED,
    THREAD_RUNNING,
]
"""Every state, in Rust's `ThreadState::ALL` order."""

comptime MAX_PAGE_SIZE = 1000
"""The most threads or log entries one page may ask for."""
comptime DEFAULT_PAGE_SIZE = 100
"""The page size a `ThreadQuery` starts with."""


def _thread_state_of(checkpoint: Checkpoint) -> String:
    """The state of a thread whose latest checkpoint is `checkpoint`."""
    ref top = checkpoint.levels[0]
    if top.resumed_at:
        return THREAD_RESUMED
    return top.status


def _updated_at_text(checkpoint: Checkpoint) -> String:
    """When a thread whose latest checkpoint is `checkpoint` was last written, as stored:
    `resumed_at` if set (the resume stamp keeps the original `created_at`), else `created_at`.
    """
    ref top = checkpoint.levels[0]
    return top.resumed_at.or_else(top.created_at)


def _check_limit(limit: Int) raises:
    """Refuses a page size outside 1 to `MAX_PAGE_SIZE`, with Rust's message."""
    if limit < 1 or limit > MAX_PAGE_SIZE:
        raise Error(
            String(
                "a page size must be between 1 and ",
                MAX_PAGE_SIZE,
                ", not ",
                limit,
            )
        )


def _is_due(checkpoint: Checkpoint, due: String) -> Bool:
    """Whether a thread whose latest checkpoint is `checkpoint` is due at `due`: waiting, not
    resumed, with an innermost `wake_at` at or before it."""
    if _thread_state_of(checkpoint) != THREAD_INTERRUPTED:
        return False
    var wait = checkpoint.innermost_wait()
    if not wait or not wait.value().wake_at:
        return False
    return wait.value().wake_at.value() <= due


def _check_timestamp(text: String, what: String) raises:
    """Refuses a time that isn't the engines' stored shape, `YYYY-MM-DDTHH:MM:SSZ`: compared as
    text, any other shape would match the wrong threads."""
    var bytes = text.as_bytes()
    var ok = len(bytes) == 20
    if ok:
        for i in range(20):
            var c = Int(bytes[i])
            if i == 4 or i == 7:
                ok = ok and c == ord("-")
            elif i == 10:
                ok = ok and c == ord("T")
            elif i == 13 or i == 16:
                ok = ok and c == ord(":")
            elif i == 19:
                ok = ok and c == ord("Z")
            else:
                ok = ok and c >= ord("0") and c <= ord("9")
    if not ok:
        raise Error(
            "a thread query's "
            + what
            + " must be a time as stored, YYYY-MM-DDTHH:MM:SSZ, not '"
            + text
            + "'"
        )


@fieldwise_init
struct ThreadCursor(Copyable):
    """The position a listing continues from: the last returned thread's stored `updated_at` and
    id."""

    var updated_at: String
    var thread_id: String

    def encode(self) -> String:
        """Base64url without padding of `[updated_at, thread_id]` as compact JSON.
        """
        return _base64url(
            "["
            + json_string(self.updated_at)
            + ","
            + json_string(self.thread_id)
            + "]"
        )

    @staticmethod
    def decode(cursor: String) raises -> Self:
        """Reads a cursor `encode` (or another engine) wrote. Raises with Rust's message for
        anything else."""
        try:
            var doc = parse_json(_from_base64url(cursor))
            if doc.kind(doc.root) != JSON_ARRAY or doc.len(doc.root) != 2:
                raise Error()
            var first = doc.item(doc.root, 0)
            var second = doc.item(doc.root, 1)
            if (
                doc.kind(first) != JSON_STRING
                or doc.kind(second) != JSON_STRING
            ):
                raise Error()
            return Self(doc.string(first), doc.string(second))
        except:
            raise Error("'" + cursor + "' is not a thread listing cursor")

    def admits(self, updated_at: String, thread_id: String) -> Bool:
        """Whether a thread at `(updated_at, thread_id)` comes after this cursor in listing order
        (newest first, then thread id descending), so belongs on a page that continues from it.
        """
        if updated_at != self.updated_at:
            return updated_at < self.updated_at
        return thread_id < self.thread_id


struct ThreadQuery(Copyable):
    """Which threads `list_threads` returns. Built with the `with_*` methods, as Rust's.
    """

    var states: List[String]
    """Only threads in one of these states (`THREAD_*`); empty means any state."""
    var metadata: Dict[String, String]
    """Only threads whose latest checkpoint's `metadata` has every pair."""
    var updated_after: Optional[String]
    """Only threads updated strictly after this."""
    var updated_before: Optional[String]
    """Only threads updated strictly before this."""
    var due_by: Optional[String]
    """Only threads due at this time: waiting, not resumed, with an innermost `wait.wake_at` at or
    before it."""
    var graph_id: Optional[String]
    """Only threads whose latest checkpoint's outermost level was written by a graph with this
    id. A thread with no identity never matches."""
    var graph_version: Optional[String]
    """Only threads written by this version of `graph_id`, which it needs."""
    var limit: Int
    """How many threads a page holds at most: 1 to `MAX_PAGE_SIZE`."""
    var cursor: Optional[String]
    """Where to continue: the previous page's `next_cursor`."""

    def __init__(out self):
        self.states = List[String]()
        self.metadata = Dict[String, String]()
        self.updated_after = None
        self.updated_before = None
        self.due_by = None
        self.graph_id = None
        self.graph_version = None
        self.limit = DEFAULT_PAGE_SIZE
        self.cursor = None

    def with_states(var self, states: List[String]) -> Self:
        for state in states:
            self.states.append(state)
        return self^

    def with_metadata(var self, key: String, value: String) -> Self:
        self.metadata[key] = value
        return self^

    def with_updated_after(var self, time: String) -> Self:
        self.updated_after = time
        return self^

    def with_updated_before(var self, time: String) -> Self:
        self.updated_before = time
        return self^

    def with_due_by(var self, time: String) -> Self:
        self.due_by = time
        return self^

    def with_graph(var self, id: String) -> Self:
        self.graph_id = id
        return self^

    def with_graph_version(var self, version: String) -> Self:
        self.graph_version = version
        return self^

    def with_limit(var self, limit: Int) -> Self:
        self.limit = limit
        return self^

    def with_cursor(var self, cursor: String) -> Self:
        self.cursor = cursor
        return self^

    def validate(self) raises -> Optional[ThreadCursor]:
        """Refuses a limit outside 1 to `MAX_PAGE_SIZE`, a `graph_version` without a `graph_id`
        and a cursor that isn't one, as Rust does; then, since here they are text, a state that
        isn't one and a time that isn't stored text. Returns the decoded cursor.
        """
        _check_limit(self.limit)
        if self.graph_version and not self.graph_id:
            raise Error("a thread query's graph_version needs a graph_id")
        var cursor = Optional[ThreadCursor]()
        if self.cursor:
            cursor = ThreadCursor.decode(self.cursor.value())
        for state in self.states:
            var known = False
            for name in materialize[THREAD_STATES]():
                known = known or state == name
            if not known:
                raise Error("unknown thread state '" + state + "'")
        if self.updated_after:
            _check_timestamp(self.updated_after.value(), "updated_after")
        if self.updated_before:
            _check_timestamp(self.updated_before.value(), "updated_before")
        if self.due_by:
            _check_timestamp(self.due_by.value(), "due_by")
        return cursor^

    def matches(self, checkpoint: Checkpoint) -> Bool:
        """Whether a thread whose latest checkpoint is `checkpoint` matches every filter (not the
        cursor). For stores that filter in code."""
        ref top = checkpoint.levels[0]
        if len(self.states) > 0:
            var state = _thread_state_of(checkpoint)
            var listed = False
            for wanted in self.states:
                listed = listed or wanted == state
            if not listed:
                return False
        if len(self.metadata) > 0:
            if not top.metadata:
                return False
            ref stored = top.metadata.value()
            for entry in self.metadata.items():
                if (
                    entry.key not in stored
                    or stored.get(entry.key, String()) != entry.value
                ):
                    return False
        if self.due_by and not _is_due(checkpoint, self.due_by.value()):
            return False
        if self.graph_id:
            if not top.graph or top.graph.value().id != self.graph_id.value():
                return False
            if self.graph_version:
                var version = top.graph.value().version
                if not version or version.value() != self.graph_version.value():
                    return False
        var updated = _updated_at_text(checkpoint)
        if self.updated_after and updated <= self.updated_after.value():
            return False
        if self.updated_before and updated >= self.updated_before.value():
            return False
        return True


@fieldwise_init
struct ThreadSummary(Copyable):
    """A listed thread: enough to act on without loading its checkpoint."""

    var thread_id: String
    var sequence: Int
    """The latest checkpoint's sequence in the thread's log."""
    var state: String
    """One of the `THREAD_*` constants."""
    var status: String
    """The latest checkpoint's own status."""
    var suspended_node: Optional[String]
    var next_node: Optional[String]
    var waiting_at: List[String]
    """Every level's `suspended_node`, from the outermost in."""
    var metadata: Dict[String, String]
    """The latest checkpoint's whole `metadata`, engine keys included."""
    var updated_at: String
    var schema_version: String
    var wait: Optional[CheckpointWait]
    """What the innermost level waits for, and until when."""
    var graph: Optional[GraphIdentity]
    """Which graph wrote the outermost level, or None when it has no identity."""

    @staticmethod
    def of(sequence: Int, checkpoint: Checkpoint) -> Self:
        """The summary of a thread whose latest checkpoint, at `sequence`, is `checkpoint`.
        """
        ref top = checkpoint.levels[0]
        var waiting_at = List[String]()
        for level in checkpoint.levels:
            if level.suspended_node:
                waiting_at.append(level.suspended_node.value())
        return Self(
            top.thread_id,
            sequence,
            _thread_state_of(checkpoint),
            top.status,
            top.suspended_node,
            top.next_node,
            waiting_at^,
            top.metadata.value().copy() if top.metadata else Dict[
                String, String
            ](),
            _updated_at_text(checkpoint),
            top.schema_version,
            checkpoint.innermost_wait(),
            top.graph.copy(),
        )


@fieldwise_init
struct ThreadPage(Copyable):
    """One page of `list_threads`."""

    var threads: List[ThreadSummary]
    var next_cursor: Optional[String]
    """Pass it to `with_cursor` for the next page; None at the end."""


@fieldwise_init
struct CheckpointLogEntry(Copyable):
    """One checkpoint of a thread's log, with its sequence."""

    var sequence: Int
    var checkpoint: Checkpoint


struct CheckpointLogPage(Copyable):
    """One page of `get_log`."""

    var entries: List[CheckpointLogEntry]
    var next_after_sequence: Optional[Int]
    """The last entry's sequence when the page was full (more may follow); None otherwise."""

    def __init__(out self, var entries: List[CheckpointLogEntry], limit: Int):
        """The page for `entries` read with `limit`."""
        self.next_after_sequence = None
        if len(entries) == limit and len(entries) > 0:
            self.next_after_sequence = entries[len(entries) - 1].sequence
        self.entries = entries^


trait CheckpointQuery:
    """Lists threads and reads a thread's checkpoint log. Separate from `CheckpointStore`, so a
    store that can only save and load stays complete; both stores here implement it.
    """

    def list_threads(self, query: ThreadQuery) raises -> ThreadPage:
        """One page of the threads matching `query`, most recently updated first.
        """
        ...

    def get_log(
        self, thread_id: String, after_sequence: Optional[Int], limit: Int
    ) raises -> CheckpointLogPage:
        """Up to `limit` (1 to `MAX_PAGE_SIZE`) of `thread_id`'s checkpoints with a sequence above
        `after_sequence`, oldest first."""
        ...


def _page_from_latest(
    var latest: List[CheckpointLogEntry], query: ThreadQuery
) raises -> ThreadPage:
    """A page of `query` from every thread's latest checkpoint, for a store that filters in code.
    """
    var cursor = query.validate()
    var matching = List[CheckpointLogEntry]()
    for entry in latest:
        if not query.matches(entry.checkpoint):
            continue
        if cursor and not cursor.value().admits(
            _updated_at_text(entry.checkpoint),
            entry.checkpoint.levels[0].thread_id,
        ):
            continue
        # Insert in listing order: updated_at descending, then thread id descending.
        var at = len(matching)
        while at > 0 and _before(entry, matching[at - 1]):
            at -= 1
        matching.insert(at, entry.copy())
    var more = len(matching) > query.limit
    var threads = List[ThreadSummary]()
    for i in range(min(len(matching), query.limit)):
        threads.append(
            ThreadSummary.of(matching[i].sequence, matching[i].checkpoint)
        )
    var next_cursor = Optional[String]()
    if more:
        ref last = matching[query.limit - 1].checkpoint
        next_cursor = ThreadCursor(
            _updated_at_text(last), last.levels[0].thread_id
        ).encode()
    return ThreadPage(threads^, next_cursor^)


def _before(a: CheckpointLogEntry, b: CheckpointLogEntry) -> Bool:
    """Whether `a` lists before `b`."""
    var a_at = _updated_at_text(a.checkpoint)
    var b_at = _updated_at_text(b.checkpoint)
    if a_at != b_at:
        return a_at > b_at
    return a.checkpoint.levels[0].thread_id > b.checkpoint.levels[0].thread_id


comptime _ALPHABET = (
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
)


def _base64url(text: String) -> String:
    """`text`'s bytes as base64url, without padding."""
    var bytes = text.as_bytes()
    var alphabet = String(_ALPHABET)
    var out = String()
    var i = 0
    while i < len(bytes):
        var n = len(bytes) - i
        var chunk = Int(bytes[i]) << 16
        if n > 1:
            chunk |= Int(bytes[i + 1]) << 8
        if n > 2:
            chunk |= Int(bytes[i + 2])
        var emit = 4 if n > 2 else n + 1
        for k in range(emit):
            var index = (chunk >> (18 - 6 * k)) & 63
            out += String(alphabet[byte = index : index + 1])
        i += 3
    return out^


def _from_base64url(text: String) raises -> String:
    """Reads base64url without padding, strictly, as Rust's `URL_SAFE_NO_PAD`: no padding, no
    other characters, no length that leaves a lone character, and no stray bits at the end.
    """
    var bytes = text.as_bytes()
    if len(bytes) % 4 == 1:
        raise Error("bad length")
    var out = List[UInt8]()
    var chunk = 0
    var bits = 0
    for b in bytes:
        var c = Int(b)
        var value: Int
        if c >= ord("A") and c <= ord("Z"):
            value = c - ord("A")
        elif c >= ord("a") and c <= ord("z"):
            value = c - ord("a") + 26
        elif c >= ord("0") and c <= ord("9"):
            value = c - ord("0") + 52
        elif c == ord("-"):
            value = 62
        elif c == ord("_"):
            value = 63
        else:
            raise Error("bad character")
        chunk = (chunk << 6) | value
        bits += 6
        if bits >= 8:
            bits -= 8
            out.append(UInt8((chunk >> bits) & 0xFF))
            chunk &= (1 << bits) - 1
    if chunk != 0:
        raise Error("stray bits")
    return String(from_utf8=Span(out))
