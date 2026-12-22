"""Checkpoints as Strata's wire format has them: `schema/checkpoint.schema.json`.

A port of the `Checkpoint` types in Rust's `strata-core/src/schema.rs` at Strata v1.0.0, read and
written as serde reads and writes them:

- Members are written in Rust's order. `nested`, `decision`, `wait` and `graph` are left out when
  empty; the other optional members are written as `null`. Metadata keys are written sorted (Rust
  writes them in a hash map's order, which is no order).
- Reading needs `schema_version`, `thread_id`, `status`, `frozen_state` and `created_at`, takes a
  missing `suspended_node`, `next_node`, `metadata` or `resumed_at` as null, and ignores members it
  doesn't know, as serde does. A status, a wait's kind or a metadata value of the wrong kind is
  refused.
- `checkpoint_version_of` is Rust's: the lowest `schema_version` that can carry what the
  checkpoint holds.

A checkpoint that nests a child's (a subgraph's) is a chain, and a Mojo type can't hold itself, so
a `Checkpoint` keeps one `CheckpointLevel` per depth: `levels[0]` is the outermost, and each next
one is the `nested` of the one before.

`frozen_state` and a decision's `overrides` are kept as compact JSON text, as they were read or
as `strata.state.state_to_json` wrote them. Not here: the encoded forms only a store writes and
reads ('1.8.0' deltas and '1.9.0' offloads), and refusing a version this build can't resume,
which is the resume's check.
"""

from std.collections import Dict

from strata.json import (
    JSON_OBJECT,
    JsonDocument,
    json_string,
    json_text,
    _kind_name,
    parse_json,
    read_json_file,
)

comptime STATUS_INTERRUPTED = "interrupted"
comptime STATUS_COMPLETED = "completed"
comptime STATUS_FAILED = "failed"
comptime STATUS_CANCELLED = "cancelled"
comptime STATUS_ENDED = "ended"
comptime STATUS_RUNNING = "running"

comptime WAIT_HUMAN = "human"
comptime WAIT_EVENT = "event"
comptime WAIT_TIMER = "timer"

comptime SCHEMA_VERSION = "1.0.0"
comptime NESTED_CHECKPOINT_SCHEMA_VERSION = "1.1.0"
comptime CANCELLED_CHECKPOINT_SCHEMA_VERSION = "1.2.0"
comptime DECISION_CHECKPOINT_SCHEMA_VERSION = "1.3.0"
comptime ENDED_CHECKPOINT_SCHEMA_VERSION = "1.4.0"
comptime WAIT_CHECKPOINT_SCHEMA_VERSION = "1.5.0"
comptime GRAPH_CHECKPOINT_SCHEMA_VERSION = "1.6.0"
comptime RUNNING_CHECKPOINT_SCHEMA_VERSION = "1.7.0"


def _is_supported_checkpoint_version(version: String) -> Bool:
    """Whether this build reads a checkpoint written with `version`, as Rust's
    `_is_supported_checkpoint_version`: every version from '1.0.0' to '1.7.0'.
    """
    return (
        version == SCHEMA_VERSION
        or version == NESTED_CHECKPOINT_SCHEMA_VERSION
        or version == CANCELLED_CHECKPOINT_SCHEMA_VERSION
        or version == DECISION_CHECKPOINT_SCHEMA_VERSION
        or version == ENDED_CHECKPOINT_SCHEMA_VERSION
        or version == WAIT_CHECKPOINT_SCHEMA_VERSION
        or version == GRAPH_CHECKPOINT_SCHEMA_VERSION
        or version == RUNNING_CHECKPOINT_SCHEMA_VERSION
    )


@fieldwise_init
struct HumanDecision(Copyable):
    """The human's answer to a level's latest interrupt boundary."""

    var boundary: String
    var is_approved: Bool
    var reviewer: String
    var overrides: String
    """A JSON object, as compact text: every override applied, by top-level field."""
    var decided_at: String


@fieldwise_init
struct CheckpointWait(Copyable):
    """What a waiting level waits for, beyond a human with no timeout."""

    var kind: String
    """`WAIT_HUMAN`, `WAIT_EVENT` or `WAIT_TIMER`."""
    var event_type: Optional[String]
    var wake_at: Optional[String]


@fieldwise_init
struct GraphIdentity(Copyable, Equatable, Writable):
    """The identity of the graph that wrote a level (`design/31-Graph-Identity.md`): an id and
    an optional version, both free text compared exactly. Versions have no order.
    """

    var id: String
    var version: Optional[String]

    def __eq__(self, other: Self) -> Bool:
        """The same id, and the same version or both unversioned."""
        if self.id != other.id or Bool(self.version) != Bool(other.version):
            return False
        return not self.version or self.version.value() == other.version.value()

    def write_to[W: Writer](self, mut writer: W):
        """For messages, as Rust's `Display`: `'incident' version 2`, or `'incident' unversioned`.
        """
        writer.write("'", self.id, "' ", _version_text(self.version))


def _version_text(version: Optional[String]) -> String:
    """A graph version for messages, as Rust's `GraphIdentity::version_text`: `version 2`, or
    `unversioned`."""
    if version:
        return "version " + version.value()
    return "unversioned"


@fieldwise_init
struct CheckpointLevel(Copyable):
    """One level of a checkpoint: the outermost graph's, or a subgraph's nested in it.
    """

    var schema_version: String
    var thread_id: String
    """The thread's id at the outermost level; the subgraph node's name in a nested one."""
    var status: String
    """One of the `STATUS_*` constants."""
    var suspended_node: Optional[String]
    var next_node: Optional[String]
    var frozen_state: String
    """The state, as compact JSON text."""
    var metadata: Optional[Dict[String, String]]
    var created_at: String
    var resumed_at: Optional[String]
    var decision: Optional[HumanDecision]
    var wait: Optional[CheckpointWait]
    var graph: Optional[GraphIdentity]


struct Checkpoint(Copyable):
    """A checkpoint, one level per depth: `levels[0]` is the outermost."""

    var levels: List[CheckpointLevel]

    def __init__(out self, var outermost: CheckpointLevel):
        self.levels = List[CheckpointLevel]()
        self.levels.append(outermost^)

    def __init__(out self, *, var levels: List[CheckpointLevel]):
        self.levels = levels^

    def innermost_wait(self) -> Optional[CheckpointWait]:
        """The innermost level's wait: the only level that can have one."""
        return self.levels[len(self.levels) - 1].wait.copy()


def checkpoint_version_of(checkpoint: Checkpoint) -> String:
    """The `schema_version` a checkpoint's content needs, as Rust's `checkpoint_version_of`:
    '1.7.0' if it is running, else '1.6.0' if a level has a graph identity, else '1.4.0' if it is
    ended, else '1.5.0' if it waits, else '1.3.0' if a level has a decision, else '1.2.0' if a
    level is cancelled, else '1.1.0' if it nests a child, else '1.0.0'."""
    ref levels = checkpoint.levels
    # Every level of a running checkpoint is running, so the outermost says it.
    if levels[0].status == STATUS_RUNNING:
        return RUNNING_CHECKPOINT_SCHEMA_VERSION
    for level in levels:
        if level.graph:
            return GRAPH_CHECKPOINT_SCHEMA_VERSION
    if levels[0].status == STATUS_ENDED:
        return ENDED_CHECKPOINT_SCHEMA_VERSION
    if checkpoint.innermost_wait():
        return WAIT_CHECKPOINT_SCHEMA_VERSION
    var cancelled = False
    for level in levels:
        if level.decision:
            return DECISION_CHECKPOINT_SCHEMA_VERSION
        cancelled = cancelled or level.status == STATUS_CANCELLED
    if cancelled:
        return CANCELLED_CHECKPOINT_SCHEMA_VERSION
    if len(levels) > 1:
        return NESTED_CHECKPOINT_SCHEMA_VERSION
    return SCHEMA_VERSION


# Reading.


def checkpoint_from_json(doc: JsonDocument, node: Int) raises -> Checkpoint:
    """The checkpoint at `node`. Errors in a nested level name it (`nested.nested: ...`).
    """
    var levels = List[CheckpointLevel]()
    var current = node
    var path = String()
    while current >= 0:
        try:
            levels.append(_read_level(doc, current))
        except e:
            if path.byte_length() == 0:
                raise e^
            raise Error(path + ": " + String(e))
        current = doc.find(current, "nested")
        if current >= 0 and doc.is_null(current):
            current = -1
        path = "nested" if path.byte_length() == 0 else path + ".nested"
    return Checkpoint(levels=levels^)


def parse_checkpoint(text: String) raises -> Checkpoint:
    var doc = parse_json(text)
    return checkpoint_from_json(doc, doc.root)


def read_checkpoint(path: String) raises -> Checkpoint:
    """Reads a checkpoint file. Errors name the file."""
    var doc = read_json_file(path)
    try:
        return checkpoint_from_json(doc, doc.root)
    except e:
        raise Error(path + ": " + String(e))


def _expect_object(doc: JsonDocument, node: Int) raises:
    if doc.kind(node) != JSON_OBJECT:
        raise Error("expected an object, found " + _kind_name(doc.kind(node)))


def _field(doc: JsonDocument, node: Int, key: String) raises -> Int:
    try:
        return doc.get(node, key)
    except e:
        raise Error(String(e))


def _string(doc: JsonDocument, node: Int, key: String) raises -> String:
    try:
        return doc.string(doc.get(node, key))
    except e:
        if doc.find(node, key) < 0:
            raise e^
        raise Error(key + ": " + String(e))


def _optional_string(
    doc: JsonDocument, node: Int, key: String
) raises -> Optional[String]:
    """A member that may be missing or null."""
    var found = doc.find(node, key)
    if found < 0 or doc.is_null(found):
        return None
    try:
        return doc.string(found)
    except e:
        raise Error(key + ": " + String(e))


def _one_of(value: String, allowed: List[String], what: String) raises:
    for option in allowed:
        if value == option:
            return
    raise Error("unknown " + what + " '" + value + "'")


def _read_level(doc: JsonDocument, node: Int) raises -> CheckpointLevel:
    _expect_object(doc, node)
    var status = _string(doc, node, "status")
    _one_of(
        status,
        [
            STATUS_INTERRUPTED,
            STATUS_COMPLETED,
            STATUS_FAILED,
            STATUS_CANCELLED,
            STATUS_ENDED,
            STATUS_RUNNING,
        ],
        "checkpoint status",
    )

    var metadata = Optional[Dict[String, String]]()
    var found = doc.find(node, "metadata")
    if found >= 0 and not doc.is_null(found):
        metadata = _read_metadata(doc, found)

    var decision = Optional[HumanDecision]()
    found = doc.find(node, "decision")
    if found >= 0 and not doc.is_null(found):
        try:
            decision = _read_decision(doc, found)
        except e:
            raise Error("decision: " + String(e))

    var wait = Optional[CheckpointWait]()
    found = doc.find(node, "wait")
    if found >= 0 and not doc.is_null(found):
        try:
            wait = _read_wait(doc, found)
        except e:
            raise Error("wait: " + String(e))

    var graph = Optional[GraphIdentity]()
    found = doc.find(node, "graph")
    if found >= 0 and not doc.is_null(found):
        try:
            _expect_object(doc, found)
            graph = GraphIdentity(
                _string(doc, found, "id"),
                _optional_string(doc, found, "version"),
            )
        except e:
            raise Error("graph: " + String(e))

    return CheckpointLevel(
        _string(doc, node, "schema_version"),
        _string(doc, node, "thread_id"),
        status,
        _optional_string(doc, node, "suspended_node"),
        _optional_string(doc, node, "next_node"),
        json_text(doc, _field(doc, node, "frozen_state")),
        metadata^,
        _string(doc, node, "created_at"),
        _optional_string(doc, node, "resumed_at"),
        decision^,
        wait^,
        graph^,
    )


def _read_metadata(doc: JsonDocument, node: Int) raises -> Dict[String, String]:
    if doc.kind(node) != JSON_OBJECT:
        raise Error(
            "metadata: expected an object, found " + _kind_name(doc.kind(node))
        )
    var entries = Dict[String, String]()
    for i in range(doc.len(node)):
        var key = doc.key(node, i)
        try:
            entries[key] = doc.string(doc.item(node, i))
        except e:
            raise Error("metadata." + key + ": " + String(e))
    return entries^


def _read_wait(doc: JsonDocument, node: Int) raises -> CheckpointWait:
    _expect_object(doc, node)
    var kind = _string(doc, node, "kind")
    _one_of(kind, [WAIT_HUMAN, WAIT_EVENT, WAIT_TIMER], "wait kind")
    return CheckpointWait(
        kind,
        _optional_string(doc, node, "event_type"),
        _optional_string(doc, node, "wake_at"),
    )


def _metadata_from_json(text: String) raises -> Dict[String, String]:
    """A level's metadata from its JSON text, as a store keeps it in a column of its own.
    """
    var doc = parse_json(text)
    return _read_metadata(doc, doc.root)


def decision_from_json(text: String) raises -> HumanDecision:
    """A level's decision from its JSON text, as a store keeps it in a column of its own.
    """
    var doc = parse_json(text)
    try:
        return _read_decision(doc, doc.root)
    except e:
        raise Error("decision: " + String(e))


def _wait_from_json(text: String) raises -> CheckpointWait:
    """A level's wait from its JSON text, as a store keeps it in a column of its own.
    """
    var doc = parse_json(text)
    try:
        return _read_wait(doc, doc.root)
    except e:
        raise Error("wait: " + String(e))


def _read_decision(doc: JsonDocument, node: Int) raises -> HumanDecision:
    _expect_object(doc, node)
    var approved = _field(doc, node, "is_approved")
    var overrides = _field(doc, node, "overrides")
    if doc.kind(overrides) != JSON_OBJECT:
        raise Error(
            "overrides: expected an object, found "
            + _kind_name(doc.kind(overrides))
        )
    try:
        _ = doc.boolean(approved)
    except e:
        raise Error("is_approved: " + String(e))
    return HumanDecision(
        _string(doc, node, "boundary"),
        doc.boolean(approved),
        _string(doc, node, "reviewer"),
        json_text(doc, overrides),
        _string(doc, node, "decided_at"),
    )


# Writing.


def checkpoint_to_json(checkpoint: Checkpoint) -> String:
    """The checkpoint as compact JSON, its levels nested."""
    var out = String()
    _write_level(checkpoint.levels, 0, out)
    return out^


def _write_optional(value: Optional[String], mut out: String):
    if value:
        out += json_string(value.value())
    else:
        out += "null"


def _write_level(levels: List[CheckpointLevel], index: Int, mut out: String):
    ref level = levels[index]
    out += '{"schema_version":' + json_string(level.schema_version)
    out += ',"thread_id":' + json_string(level.thread_id)
    out += ',"status":' + json_string(level.status)
    out += ',"suspended_node":'
    _write_optional(level.suspended_node, out)
    out += ',"next_node":'
    _write_optional(level.next_node, out)
    out += ',"frozen_state":' + level.frozen_state
    out += ',"metadata":'
    if level.metadata:
        out += _metadata_to_json(level.metadata.value())
    else:
        out += "null"
    out += ',"created_at":' + json_string(level.created_at)
    out += ',"resumed_at":'
    _write_optional(level.resumed_at, out)
    if index + 1 < len(levels):
        out += ',"nested":'
        _write_level(levels, index + 1, out)
    if level.decision:
        out += ',"decision":' + decision_to_json(level.decision.value())
    if level.wait:
        out += ',"wait":' + _wait_to_json(level.wait.value())
    if level.graph:
        ref graph = level.graph.value()
        out += ',"graph":{"id":' + json_string(graph.id)
        out += ',"version":'
        _write_optional(graph.version, out)
        out += "}"
    out += "}"


def _metadata_to_json(entries: Dict[String, String]) -> String:
    """Metadata as a compact JSON object, its keys sorted."""
    var keys = List[String]()
    for key in entries.keys():
        keys.append(key)
    sort(keys)
    var out = String("{")
    for i in range(len(keys)):
        if i > 0:
            out += ","
        out += json_string(keys[i]) + ":"
        out += json_string(entries.get(keys[i], String()))
    out += "}"
    return out^


def decision_to_json(decision: HumanDecision) -> String:
    """A decision as compact JSON, its members in Rust's order."""
    var out = String('{"boundary":') + json_string(decision.boundary)
    out += ',"is_approved":' + ("true" if decision.is_approved else "false")
    out += ',"reviewer":' + json_string(decision.reviewer)
    out += ',"overrides":' + decision.overrides
    out += ',"decided_at":' + json_string(decision.decided_at) + "}"
    return out^


def _wait_to_json(wait: CheckpointWait) -> String:
    """A wait as compact JSON, its members in Rust's order."""
    var out = String('{"kind":') + json_string(wait.kind)
    out += ',"event_type":'
    _write_optional(wait.event_type, out)
    out += ',"wake_at":'
    _write_optional(wait.wake_at, out)
    out += "}"
    return out^
