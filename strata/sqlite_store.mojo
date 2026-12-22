"""A checkpoint store in a SQLite file that Rust, .NET and the `strata` CLI read and write too.

A port of Rust's `SqliteCheckpointStore` (`strata-memory/src/checkpoint.rs`) at Strata v1.0.0,
on the layout `schema/README.md` ("SQLite checkpoint log") pins:

- The `checkpoints` table is an append-only log: each save inserts a row at the thread's next
  `sequence` (from 0), each checkpoint field in its own column, JSON ones as compact JSON text.
  `load` returns the highest-sequence row. `nested` holds the child's whole checkpoint, `wait` the
  outermost level's wait, `wake_at` the innermost level's `wait.wake_at`, and `graph_id` and
  `graph_version` the outermost level's identity.
- `save_if_latest` inserts at `expected + 1` only while the thread's latest sequence is still
  `expected` (-1 for a thread with none), in one statement; a primary-key collision counts as
  losing. `load_latest` returns the latest row with its sequence.
- Opening a file brings it up to date in one immediate transaction, as Rust's `migrate` does:
  the `strata_schema_version` table, the log, its `checkpoint_threads` head table and the trigger
  that keeps it current, `checkpoint_leases`, and (version 2) `checkpoint_blobs`; the columns an
  older log lacks are added, a head table is backfilled the first time it is made, and a file a
  newer build has moved on is refused. Every table matches its `schema/fixtures/checkpoint-log/`
  column fixture.

- `list_threads` and `get_log` (`strata.query`) read the head table and the log, as Rust's
  `list_rows` and `log_rows` do: the filters and the cursor are SQL, and a listing reads no state.

Not here yet: leases, purging, group commit, deltas and value offload, and read-only opens. A row
a Rust store wrote as a delta or with offloaded values (`schema_version` '1.8.0' or '1.9.0', only
with those options on) is refused by `load` and `get_log` rather than misread; a listing, which
reads no state, lists it with the version its envelope says it restores to, as Rust's does.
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
    CheckpointLevel,
    GraphIdentity,
    HumanDecision,
    CheckpointWait,
    checkpoint_to_json,
    decision_from_json,
    decision_to_json,
    _metadata_from_json,
    _metadata_to_json,
    parse_checkpoint,
    _wait_from_json,
    _wait_to_json,
)
from strata.json import json_text, parse_json
from strata._sqlite import (
    SQLITE_CONSTRAINT,
    SQLITE_OK,
    SqlRow,
    SqlValue,
    SqliteConnection,
)
from strata.query import (
    CheckpointLogEntry,
    CheckpointLogPage,
    CheckpointQuery,
    ThreadCursor,
    ThreadPage,
    ThreadQuery,
    ThreadSummary,
    _check_limit,
)
from strata.store import CheckpointStore, LatestCheckpoint

comptime _SCHEMA_VERSION_TABLE = "strata_schema_version"
comptime _CHECKPOINTS_COMPONENT = "checkpoints"
comptime _CHECKPOINTS_SCHEMA_VERSION = 2
"""The checkpoint component's version in a file this build has prepared: 2 since value offload's
`checkpoint_blobs` table, as in Rust."""

comptime _SCHEMA_VERSION_DDL = """CREATE TABLE IF NOT EXISTS strata_schema_version (
    component TEXT NOT NULL PRIMARY KEY,
    version   INTEGER NOT NULL
)"""

comptime _CHECKPOINT_LOG_DDL = """CREATE TABLE IF NOT EXISTS checkpoints (
    thread_id      TEXT NOT NULL,
    sequence       INTEGER NOT NULL,
    schema_version TEXT NOT NULL,
    status         TEXT NOT NULL,
    suspended_node TEXT,
    next_node      TEXT,
    frozen_state   TEXT NOT NULL,
    metadata       TEXT,
    created_at     TEXT NOT NULL,
    resumed_at     TEXT,
    nested         TEXT,
    decision       TEXT,
    wait           TEXT,
    wake_at        TEXT,
    graph_id       TEXT,
    graph_version  TEXT,
    PRIMARY KEY (thread_id, sequence)
)"""

comptime _CHECKPOINT_THREADS_DDL = """CREATE TABLE IF NOT EXISTS checkpoint_threads (
    thread_id  TEXT NOT NULL PRIMARY KEY,
    sequence   INTEGER NOT NULL,
    state      TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    metadata      TEXT,
    wake_at       TEXT,
    graph_id      TEXT,
    graph_version TEXT
);
CREATE INDEX IF NOT EXISTS checkpoint_threads_by_state
    ON checkpoint_threads (state, updated_at, thread_id);
CREATE INDEX IF NOT EXISTS checkpoint_threads_by_updated
    ON checkpoint_threads (updated_at, thread_id);
CREATE INDEX IF NOT EXISTS checkpoint_threads_by_wake
    ON checkpoint_threads (wake_at);
CREATE INDEX IF NOT EXISTS checkpoint_threads_by_graph
    ON checkpoint_threads (graph_id, updated_at, thread_id);
CREATE TRIGGER IF NOT EXISTS checkpoints_head AFTER INSERT ON checkpoints
BEGIN
    INSERT INTO checkpoint_threads (thread_id, sequence, state, updated_at, metadata, wake_at, graph_id, graph_version)
    VALUES (NEW.thread_id, NEW.sequence,
            CASE WHEN NEW.resumed_at IS NOT NULL THEN 'resumed' ELSE NEW.status END,
            COALESCE(NEW.resumed_at, NEW.created_at), NEW.metadata, NEW.wake_at, NEW.graph_id, NEW.graph_version)
    ON CONFLICT (thread_id) DO UPDATE SET
        sequence = excluded.sequence,
        state = excluded.state,
        updated_at = excluded.updated_at,
        metadata = excluded.metadata,
        wake_at = excluded.wake_at,
        graph_id = excluded.graph_id,
        graph_version = excluded.graph_version
    WHERE excluded.sequence > checkpoint_threads.sequence;
END;"""

comptime _CHECKPOINT_THREADS_BACKFILL = """INSERT INTO checkpoint_threads (thread_id, sequence, state, updated_at, metadata, wake_at, graph_id, graph_version)
SELECT c.thread_id, c.sequence,
       CASE WHEN c.resumed_at IS NOT NULL THEN 'resumed' ELSE c.status END,
       COALESCE(c.resumed_at, c.created_at), c.metadata, c.wake_at, c.graph_id, c.graph_version
FROM checkpoints c
JOIN (SELECT thread_id, MAX(sequence) AS latest FROM checkpoints GROUP BY thread_id) l
  ON c.thread_id = l.thread_id AND c.sequence = l.latest"""

comptime _CHECKPOINT_LEASES_DDL = """CREATE TABLE IF NOT EXISTS checkpoint_leases (
    thread_id  TEXT NOT NULL PRIMARY KEY,
    owner      TEXT,
    token      INTEGER NOT NULL,
    expires_at INTEGER
)"""

comptime _CHECKPOINT_BLOBS_DDL = """CREATE TABLE IF NOT EXISTS checkpoint_blobs (
    thread_id TEXT NOT NULL,
    hash      TEXT NOT NULL,
    content   BLOB NOT NULL,
    PRIMARY KEY (thread_id, hash)
)"""

comptime _COLUMNS = (
    "thread_id, sequence, schema_version, status, suspended_node, next_node,"
    " frozen_state, metadata, created_at, resumed_at, nested, decision, wait,"
    " graph_id, graph_version"
)

comptime _HEAD_COLUMNS = (
    "c.thread_id, c.sequence, c.schema_version, c.status, c.suspended_node,"
    " c.next_node, c.frozen_state, c.metadata, c.created_at, c.resumed_at,"
    " c.nested, c.decision, c.wait, c.graph_id, c.graph_version"
)
"""`_COLUMNS`, of the log joined to the head table."""

comptime _ENCODED_VERSIONS_SQL = "'1.8.0', '1.9.0'"
"""The `schema_version`s of a row stored as a delta or with offloaded values."""

comptime _INSERT = """INSERT INTO checkpoints
    (thread_id, sequence, schema_version, status, suspended_node, next_node,
     frozen_state, metadata, created_at, resumed_at, nested, decision, wait, wake_at,
     graph_id, graph_version)
 SELECT ?1, latest.sequence + 1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15
 FROM (SELECT COALESCE(MAX(sequence), -1) AS sequence FROM checkpoints WHERE thread_id = ?1) latest
 WHERE (?16 IS NULL OR latest.sequence = ?16)
 RETURNING sequence"""


def _newer_schema_message(component: String, found: Int, known: Int) -> String:
    """Why a file at `found` can't be used by a build that knows `known`, as Rust words it.
    """
    return String(
        "database is at ",
        component,
        " schema version ",
        found,
        ", and this build knows ",
        known,
        ": upgrade the runtime",
    )


struct SqliteCheckpointStore(CheckpointQuery, CheckpointStore, Movable):
    """Checkpoints in a SQLite file, as an append-only log per thread.

    Assumes one writer at a time, as Rust's does: a save computes the next sequence in the
    statement that inserts it, so two writers racing on one thread collide on the primary key
    rather than corrupting anything, and nothing is retried."""

    var _conn: SqliteConnection

    def __init__(out self, path: String) raises:
        """Opens (creating it if missing) and prepares the file at `path`."""
        self._conn = SqliteConnection(path)
        _migrate(self._conn)

    @staticmethod
    def open(path: String) raises -> Self:
        """Opens (creating it if missing) and prepares the file at `path`."""
        return Self(path)

    @staticmethod
    def open_in_memory() raises -> Self:
        """A store in a database of its own, gone when the store is."""
        return Self(":memory:")

    def connection(ref self) -> ref[self._conn] SqliteConnection:
        """The store's connection, to look inside the file."""
        return self._conn

    def save(mut self, var checkpoint: Checkpoint) raises:
        _ = self._insert(checkpoint, None)

    def save_if_latest(
        mut self, var checkpoint: Checkpoint, expected_sequence: Optional[Int]
    ) raises -> Bool:
        return self._insert(checkpoint, expected_sequence)

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        var latest = self.load_latest(thread_id)
        if not latest:
            return None
        return latest.value().checkpoint.copy()

    def load_latest(
        self, thread_id: String
    ) raises -> Optional[LatestCheckpoint]:
        var rows = self._conn.query(
            "SELECT "
            + _COLUMNS
            + " FROM checkpoints WHERE thread_id = ?1"
            + " ORDER BY sequence DESC LIMIT 1",
            [SqlValue.of(thread_id)],
        )
        if len(rows) == 0:
            return None
        return LatestCheckpoint(_read_row(rows[0]), Int(rows[0][1].value()))

    def list_threads(self, query: ThreadQuery) raises -> ThreadPage:
        """One page of `query`, from the head table joined to each thread's latest row, as
        Rust's `list_rows`."""
        var cursor = query.validate()
        var filters = List[String]()
        var params = List[SqlValue]()
        if len(query.states) > 0:
            var marks = List[String]()
            for state in query.states:
                marks.append("?")
                params.append(SqlValue.of(state))
            filters.append("h.state IN (" + ", ".join(marks) + ")")
        for entry in query.metadata.items():
            filters.append(
                "EXISTS (SELECT 1 FROM json_each(h.metadata) j WHERE j.key = ?"
                " AND j.value = ?)"
            )
            params.append(SqlValue.of(entry.key))
            params.append(SqlValue.of(entry.value))
        if query.updated_after:
            filters.append("h.updated_at > ?")
            params.append(SqlValue.of(query.updated_after.value()))
        if query.updated_before:
            filters.append("h.updated_at < ?")
            params.append(SqlValue.of(query.updated_before.value()))
        if query.due_by:
            filters.append("h.state = 'interrupted' AND h.wake_at <= ?")
            params.append(SqlValue.of(query.due_by.value()))
        if query.graph_id:
            filters.append("h.graph_id = ?")
            params.append(SqlValue.of(query.graph_id.value()))
        if query.graph_version:
            filters.append("h.graph_version = ?")
            params.append(SqlValue.of(query.graph_version.value()))
        if cursor:
            filters.append("(h.updated_at, h.thread_id) < (?, ?)")
            params.append(SqlValue.of(cursor.value().updated_at))
            params.append(SqlValue.of(cursor.value().thread_id))
        var filter = String()
        if len(filters) > 0:
            filter = "WHERE " + " AND ".join(filters)
        # One more than a page, to know whether another follows.
        params.append(SqlValue.of(query.limit + 1))
        # A summary reads no state: of an encoded row it needs only the version it restores to.
        var rows = self._conn.query(
            "SELECT "
            + _HEAD_COLUMNS
            + ", h.updated_at, CASE WHEN c.schema_version IN ("
            + _ENCODED_VERSIONS_SQL
            + ") THEN json_extract(c.frozen_state, '$.checkpoint_version') END"
            + " FROM checkpoint_threads h JOIN checkpoints c"
            + " ON c.thread_id = h.thread_id AND c.sequence = h.sequence "
            + filter
            + " ORDER BY h.updated_at DESC, h.thread_id DESC LIMIT ?",
            params,
        )

        var more = len(rows) > query.limit
        var threads = List[ThreadSummary]()
        var next_cursor = Optional[String]()
        for i in range(min(len(rows), query.limit)):
            var row = rows[i].copy()
            var updated_at = row[15].value()
            if row[16]:
                row[2] = row[16]
            row[6] = String("null")
            var checkpoint = _read_row(row)
            if more:
                next_cursor = ThreadCursor(
                    updated_at, checkpoint.levels[0].thread_id
                ).encode()
            threads.append(ThreadSummary.of(Int(row[1].value()), checkpoint))
        return ThreadPage(threads^, next_cursor^)

    def get_log(
        self, thread_id: String, after_sequence: Optional[Int], limit: Int
    ) raises -> CheckpointLogPage:
        """A page of `thread_id`'s log, oldest first, as Rust's `log_rows`."""
        _check_limit(limit)
        var rows = self._conn.query(
            "SELECT "
            + _COLUMNS
            + " FROM checkpoints WHERE thread_id = ?1 AND sequence > ?2"
            + " ORDER BY sequence LIMIT ?3",
            [
                SqlValue.of(thread_id),
                SqlValue.of(after_sequence.or_else(-1)),
                SqlValue.of(limit),
            ],
        )
        var entries = List[CheckpointLogEntry]()
        for row in rows:
            entries.append(
                CheckpointLogEntry(Int(row[1].value()), _read_row(row))
            )
        return CheckpointLogPage(entries^, limit)

    def _insert(
        mut self, checkpoint: Checkpoint, expected: Optional[Int]
    ) raises -> Bool:
        """Appends `checkpoint` at its thread's next sequence, only while that thread's latest is
        still `expected` when one is given. Says whether it did."""
        ref level = checkpoint.levels[0]
        var metadata = Optional[String]()
        if level.metadata:
            metadata = _metadata_to_json(level.metadata.value())
        var nested = Optional[String]()
        if len(checkpoint.levels) > 1:
            var child = List[CheckpointLevel]()
            for i in range(1, len(checkpoint.levels)):
                child.append(checkpoint.levels[i].copy())
            nested = checkpoint_to_json(Checkpoint(levels=child^))
        var decision = Optional[String]()
        if level.decision:
            decision = decision_to_json(level.decision.value())
        var wait = Optional[String]()
        if level.wait:
            wait = _wait_to_json(level.wait.value())
        var wake_at = Optional[String]()
        var innermost = checkpoint.innermost_wait()
        if innermost:
            wake_at = innermost.value().wake_at
        var graph_id = Optional[String]()
        var graph_version = Optional[String]()
        if level.graph:
            graph_id = level.graph.value().id
            graph_version = level.graph.value().version
        var params: List[SqlValue] = [
            SqlValue.of(level.thread_id),
            SqlValue.of(level.schema_version),
            SqlValue.of(level.status),
            SqlValue.of(level.suspended_node),
            SqlValue.of(level.next_node),
            SqlValue.of(level.frozen_state),
            SqlValue.of(metadata),
            SqlValue.of(level.created_at),
            SqlValue.of(level.resumed_at),
            SqlValue.of(nested),
            SqlValue.of(decision),
            SqlValue.of(wait),
            SqlValue.of(wake_at),
            SqlValue.of(graph_id),
            SqlValue.of(graph_version),
            SqlValue.of(expected),
        ]
        var rows = List[SqlRow]()
        var rc = self._conn.try_query(_INSERT, params, rows)
        if rc == SQLITE_OK:
            return len(rows) > 0
        if expected and rc & 0xFF == SQLITE_CONSTRAINT:
            return False
        raise Error(self._conn.last_error())


def _migrate(conn: SqliteConnection) raises:
    """Brings the checkpoint component up to date in one immediate transaction, so concurrent
    first opens can't interleave: reads its version (no row: 0), refuses a file newer than this
    build, at 0 prepares the log, then adds `checkpoint_blobs` (version 2), and records the
    version reached."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(_SCHEMA_VERSION_DDL)
        var stored = conn.scalar(
            "SELECT version FROM strata_schema_version WHERE component = ?1",
            [SqlValue.of(_CHECKPOINTS_COMPONENT)],
        )
        var found = Int(stored.value()) if stored else 0
        if found > _CHECKPOINTS_SCHEMA_VERSION:
            raise Error(
                _newer_schema_message(
                    _CHECKPOINTS_COMPONENT, found, _CHECKPOINTS_SCHEMA_VERSION
                )
            )
        if found < _CHECKPOINTS_SCHEMA_VERSION:
            if found == 0:
                _prepare_log(conn)
            conn.execute(_CHECKPOINT_BLOBS_DDL)
            _ = conn.query(
                "INSERT INTO strata_schema_version (component, version)"
                + " VALUES (?1, ?2) ON CONFLICT (component) DO UPDATE SET"
                + " version = excluded.version",
                [
                    SqlValue.of(_CHECKPOINTS_COMPONENT),
                    SqlValue.of(_CHECKPOINTS_SCHEMA_VERSION),
                ],
            )
        conn.execute("COMMIT")
    except e:
        try:
            conn.execute("ROLLBACK")
        except:
            pass
        raise e^


def _prepare_log(conn: SqliteConnection) raises:
    """Version 1 of the checkpoint component, as Rust's `prepare_log`: creates the log and its
    head table, or brings an older file up to date. Adds the columns a log from before nested
    checkpoints, decisions, waits or graph identities lacks; creates and backfills
    `checkpoint_threads` on a log that predates it, or adds the columns it lacks and replaces its
    trigger; and creates `checkpoint_leases`."""
    conn.execute(_CHECKPOINT_LOG_DDL)
    for column in [
        "nested",
        "decision",
        "wait",
        "wake_at",
        "graph_id",
        "graph_version",
    ]:
        _ = _add_missing_column(conn, "checkpoints", column)
    var has_head = conn.scalar(
        "SELECT COUNT(*) > 0 FROM sqlite_master WHERE type = 'table'"
        + " AND name = 'checkpoint_threads'"
    )
    if has_head.value() == "0":
        conn.execute(_CHECKPOINT_THREADS_DDL)
        conn.execute(_CHECKPOINT_THREADS_BACKFILL)
    else:
        var added = False
        for column in ["wake_at", "graph_id", "graph_version"]:
            if _add_missing_column(conn, "checkpoint_threads", column):
                added = True
        if added:
            # A head table from before waits or identities: its trigger doesn't copy the new
            # columns. Nothing in it waits with a time or has an identity, so every row's NULL
            # is right.
            conn.execute("DROP TRIGGER IF EXISTS checkpoints_head")
            conn.execute(_CHECKPOINT_THREADS_DDL)
    conn.execute(_CHECKPOINT_LEASES_DDL)


def _add_missing_column(
    conn: SqliteConnection, table: String, column: String
) raises -> Bool:
    """Adds `column` to `table` as TEXT if it lacks it; says whether it did."""
    var present = conn.scalar(
        "SELECT COUNT(*) FROM pragma_table_info(?1) WHERE name = ?2",
        [SqlValue.of(table), SqlValue.of(column)],
    )
    if present.value() != "0":
        return False
    conn.execute("ALTER TABLE " + table + " ADD COLUMN " + column + " TEXT")
    return True


def _parse_status(status: String) raises -> String:
    if (
        status == STATUS_INTERRUPTED
        or status == STATUS_COMPLETED
        or status == STATUS_FAILED
        or status == STATUS_CANCELLED
        or status == STATUS_ENDED
        or status == STATUS_RUNNING
    ):
        return status
    raise Error(
        "unknown checkpoint status '" + status + "' in the checkpoint log"
    )


def _read_row(row: SqlRow) raises -> Checkpoint:
    """A row of `_COLUMNS` as its checkpoint, the stored `schema_version` kept as it is.
    """
    var thread_id = row[0].value()
    var schema_version = row[2].value()
    if schema_version == "1.8.0" or schema_version == "1.9.0":
        raise Error(
            String(
                "checkpoint ",
                row[1].value(),
                " of thread '",
                thread_id,
                (
                    "' is stored as a delta or with offloaded values"
                    " (schema_version "
                ),
                schema_version,
                "), which this store doesn't read",
            )
        )
    var status = _parse_status(row[3].value())
    var frozen = parse_json(row[6].value())
    var metadata = Optional[Dict[String, String]]()
    if row[7]:
        metadata = _metadata_from_json(row[7].value())
    var decision = Optional[HumanDecision]()
    if row[11]:
        decision = decision_from_json(row[11].value())
    var wait = Optional[CheckpointWait]()
    if row[12]:
        wait = _wait_from_json(row[12].value())
    var graph = Optional[GraphIdentity]()
    if row[13]:
        graph = GraphIdentity(row[13].value(), row[14])
    var levels = List[CheckpointLevel]()
    levels.append(
        CheckpointLevel(
            schema_version,
            thread_id,
            status,
            row[4],
            row[5],
            json_text(frozen, frozen.root),
            metadata^,
            row[8].value(),
            row[9],
            decision^,
            wait^,
            graph^,
        )
    )
    if row[10]:
        var child = parse_checkpoint(row[10].value())
        for level in child.levels:
            levels.append(level.copy())
    return Checkpoint(levels=levels^)
