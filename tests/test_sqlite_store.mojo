"""The SQLite checkpoint store writes and reads the file Rust's, .NET's and the CLI's do.

The expected results are Rust's own, from strata-memory at v1.0.0: the `sqlite_*` tests and the
pre-nested and pre-wait migration tests in `src/checkpoint.rs`, and the version checks of
`tests/storage_hardening.rs`. Like them, these compare each table with its
`schema/fixtures/checkpoint-log/` column fixture and each saved row with its row fixture, and
insert rows as raw SQL to read what another writer left.
"""

from std.ffi import external_call
from std.os import remove
from std.os.path import exists
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from strata import (
    JSON_NULL,
    Checkpoint,
    CompiledGraph,
    HumanSignal,
    JsonDocument,
    SqliteCheckpointStore,
    StateGraph,
    checkpoint_to_json,
    json_equal,
    json_string,
    json_text,
    parse_json,
    read_checkpoint,
    read_json_file,
)
from strata._sqlite import SqlRow, SqlValue, SqliteConnection
from strata.sqlite_store import _CHECKPOINT_LOG_DDL, _newer_schema_message

comptime LOG = "schema/fixtures/checkpoint-log/"
comptime LIFECYCLE = "schema/fixtures/checkpoint-lifecycle/"


# Helpers.


def temp_db(name: String) raises -> String:
    """A fresh path for a test's file, with nothing left from an earlier run."""
    var path = String(
        "/tmp/strata-mojo-sqlite-",
        external_call["getpid", Int32](),
        "-",
        name,
        ".sqlite",
    )
    for suffix in ["", "-journal", "-wal", "-shm"]:
        if exists(path + suffix):
            remove(path + suffix)
    return path


def lifecycle(name: String) raises -> Checkpoint:
    return read_checkpoint(LIFECYCLE + name)


def same(a: Checkpoint, b: Checkpoint) raises -> Bool:
    var x = parse_json(checkpoint_to_json(a))
    var y = parse_json(checkpoint_to_json(b))
    return json_equal(x, x.root, y, y.root)


def assert_json(actual: String, expected: JsonDocument, node: Int) raises:
    var doc = parse_json(actual)
    if not json_equal(doc, doc.root, expected, node):
        raise Error(
            "expected " + json_text(expected, node) + ", found " + actual
        )


def text_or_null(value: Optional[String]) -> String:
    return json_string(value.value()) if value else "null"


def json_or_null(value: Optional[String]) -> String:
    return value.value() if value else "null"


def raw_row(
    conn: SqliteConnection, thread_id: String, sequence: Int
) raises -> String:
    """A row as Rust's tests' `raw_row` gives it: every column, JSON ones parsed.
    """
    var rows = conn.query(
        "SELECT thread_id, sequence, schema_version, status, suspended_node,"
        + " next_node, frozen_state, metadata, created_at, resumed_at, nested,"
        + " decision, wait, wake_at, graph_id, graph_version FROM checkpoints"
        + " WHERE thread_id = ?1 AND sequence = ?2",
        [SqlValue.of(thread_id), SqlValue.of(sequence)],
    )
    assert_equal(len(rows), 1)
    ref r = rows[0]
    var out = String('{"thread_id":') + text_or_null(r[0])
    out += ',"sequence":' + r[1].value()
    out += ',"schema_version":' + text_or_null(r[2])
    out += ',"status":' + text_or_null(r[3])
    out += ',"suspended_node":' + text_or_null(r[4])
    out += ',"next_node":' + text_or_null(r[5])
    out += ',"frozen_state":' + json_or_null(r[6])
    out += ',"metadata":' + json_or_null(r[7])
    out += ',"created_at":' + text_or_null(r[8])
    out += ',"resumed_at":' + text_or_null(r[9])
    out += ',"nested":' + json_or_null(r[10])
    out += ',"decision":' + json_or_null(r[11])
    out += ',"wait":' + json_or_null(r[12])
    out += ',"wake_at":' + text_or_null(r[13])
    out += ',"graph_id":' + text_or_null(r[14])
    out += ',"graph_version":' + text_or_null(r[15]) + "}"
    return out^


def table_info(conn: SqliteConnection, table: String) raises -> String:
    """`PRAGMA table_info` as the column fixtures have it."""
    var rows = conn.query(
        'SELECT name, type, "notnull", pk FROM pragma_table_info(?1)',
        [SqlValue.of(table)],
    )
    var out = String("[")
    for i in range(len(rows)):
        if i > 0:
            out += ","
        out += '{"name":' + json_string(rows[i][0].value())
        out += ',"type":' + json_string(rows[i][1].value())
        out += ',"notnull":' + (
            "false" if rows[i][2].value() == "0" else "true"
        )
        out += ',"pk":' + rows[i][3].value() + "}"
    return out + "]"


def column_names(conn: SqliteConnection, table: String) raises -> List[String]:
    var names = List[String]()
    for row in conn.query(
        "SELECT name FROM pragma_table_info(?1)", [SqlValue.of(table)]
    ):
        names.append(row[0].value())
    return names^


def fixture_names(name: String) raises -> List[String]:
    var doc = read_json_file(LOG + name)
    var names = List[String]()
    for i in range(doc.len(doc.root)):
        names.append(doc.string(doc.get(doc.item(doc.root, i), "name")))
    return names^


def member_text(doc: JsonDocument, node: Int, key: String) raises -> SqlValue:
    """A fixture row's member as Rust's tests bind it: a string or NULL."""
    var found = doc.find(node, key)
    if found < 0 or doc.is_null(found):
        return SqlValue.null()
    return SqlValue.of(doc.string(found))


def member_json(doc: JsonDocument, node: Int, key: String) raises -> SqlValue:
    """A fixture row's JSON member as its text, or NULL."""
    var found = doc.find(node, key)
    if found < 0 or doc.is_null(found):
        return SqlValue.null()
    return SqlValue.of(json_text(doc, found))


def insert_raw_row(conn: SqliteConnection, doc: JsonDocument, row: Int) raises:
    """Rust's tests' `insert_raw_row`: a fixture row inserted as raw SQL, as any writer could.
    """
    _ = conn.query(
        "INSERT INTO checkpoints (thread_id, sequence, schema_version, status,"
        + " suspended_node, next_node, frozen_state, metadata, created_at,"
        + " resumed_at, nested, decision, wait, wake_at, graph_id,"
        " graph_version)"
        + " VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13,"
        + " ?14, ?15, ?16)",
        [
            member_text(doc, row, "thread_id"),
            SqlValue.of(doc.int(doc.get(row, "sequence"))),
            member_text(doc, row, "schema_version"),
            member_text(doc, row, "status"),
            member_text(doc, row, "suspended_node"),
            member_text(doc, row, "next_node"),
            member_json(doc, row, "frozen_state"),
            member_json(doc, row, "metadata"),
            member_text(doc, row, "created_at"),
            member_text(doc, row, "resumed_at"),
            member_json(doc, row, "nested"),
            member_json(doc, row, "decision"),
            member_json(doc, row, "wait"),
            member_text(doc, row, "wake_at"),
            member_text(doc, row, "graph_id"),
            member_text(doc, row, "graph_version"),
        ],
    )


def head_rows(conn: SqliteConnection) raises -> String:
    """The `checkpoint_threads` rows by thread id, as `threads.rows.json` has them.
    """
    var rows = conn.query(
        "SELECT thread_id, sequence, state, updated_at, metadata, wake_at,"
        + " graph_id, graph_version FROM checkpoint_threads ORDER BY thread_id"
    )
    var out = String("[")
    for i in range(len(rows)):
        ref r = rows[i]
        if i > 0:
            out += ","
        out += '{"thread_id":' + text_or_null(r[0])
        out += ',"sequence":' + r[1].value()
        out += ',"state":' + text_or_null(r[2])
        out += ',"updated_at":' + text_or_null(r[3])
        out += ',"metadata":' + json_or_null(r[4])
        out += ',"wake_at":' + text_or_null(r[5])
        out += ',"graph_id":' + text_or_null(r[6])
        out += ',"graph_version":' + text_or_null(r[7]) + "}"
    return out + "]"


def count_rows(conn: SqliteConnection, thread_id: String) raises -> Int:
    return Int(
        conn.scalar(
            "SELECT COUNT(*) FROM checkpoints WHERE thread_id = ?1",
            [SqlValue.of(thread_id)],
        ).value()
    )


def assert_saved_row(fixture: String, row_fixture: String) raises:
    """Saving the lifecycle fixture writes exactly the row fixture, and loads back whole.
    """
    var store = SqliteCheckpointStore.open_in_memory()
    var checkpoint = lifecycle(fixture)
    store.save(checkpoint.copy())
    var expected = read_json_file(LOG + row_fixture)
    assert_json(
        raw_row(store.connection(), checkpoint.levels[0].thread_id, 0),
        expected,
        expected.root,
    )
    assert_true(
        same(store.load(checkpoint.levels[0].thread_id).value(), checkpoint)
    )


# The layout.


def test_every_table_matches_its_shared_column_fixture() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    for pair in [
        ("checkpoints", "columns.json"),
        ("checkpoint_threads", "threads-columns.json"),
        ("checkpoint_leases", "leases-columns.json"),
        ("checkpoint_blobs", "blobs-columns.json"),
        ("strata_schema_version", "schema-versions-columns.json"),
    ]:
        var expected = read_json_file(LOG + pair[1])
        assert_json(
            table_info(store.connection(), pair[0]), expected, expected.root
        )


def test_the_file_records_the_checkpoint_components_version() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    var expected = read_json_file(LOG + "schema-versions.json")
    var version = store.connection().scalar(
        "SELECT version FROM strata_schema_version WHERE component = ?1",
        [SqlValue.of("checkpoints")],
    )
    assert_equal(
        Int(version.value()),
        expected.int(
            expected.get(
                expected.get(expected.root, "components"), "checkpoints"
            )
        ),
    )


# Rows: what a save writes, column by column.


def test_a_frozen_checkpoint_writes_the_shared_row() raises:
    assert_saved_row("frozen.json", "frozen.row.json")


def test_a_cancelled_checkpoint_writes_the_shared_row() raises:
    assert_saved_row("cancelled.json", "cancelled.row.json")


def test_a_running_checkpoint_writes_the_shared_row() raises:
    assert_saved_row("running.json", "running.row.json")


def test_an_ended_checkpoint_writes_the_shared_row() raises:
    assert_saved_row("ended.json", "ended.row.json")


def test_a_decision_is_held_as_json_in_its_own_column() raises:
    assert_saved_row("decision-failed.json", "decision.row.json")


def test_a_child_is_held_as_json_in_the_nested_column() raises:
    assert_saved_row("nested.json", "nested.row.json")


def test_a_waiting_checkpoint_holds_its_wait_and_wake_at() raises:
    assert_saved_row("waiting-event.json", "waiting.row.json")


def test_a_nested_wait_derives_the_innermost_wake_at() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    var checkpoint = lifecycle("nested-timer.json")
    store.save(checkpoint.copy())
    var row = parse_json(raw_row(store.connection(), "thread_verify_demo", 0))
    # The outermost level doesn't wait; the derived column is the child's.
    assert_equal(row.kind(row.get(row.root, "wait")), JSON_NULL)
    assert_equal(
        row.string(row.get(row.root, "wake_at")), "2026-10-06T12:05:00Z"
    )
    assert_true(same(store.load("thread_verify_demo").value(), checkpoint))


def test_the_columns_hold_the_outermost_identity() raises:
    assert_saved_row("identified.json", "identified.row.json")
    var store = SqliteCheckpointStore.open_in_memory()
    var nested = lifecycle("nested-identified.json")
    store.save(nested.copy())
    var row = parse_json(
        raw_row(store.connection(), nested.levels[0].thread_id, 0)
    )
    assert_equal(row.string(row.get(row.root, "graph_id")), "incident")
    var child = row.get(row.root, "nested")
    assert_equal(row.string(row.get(row.get(child, "graph"), "id")), "approval")
    assert_true(same(store.load(nested.levels[0].thread_id).value(), nested))


def test_a_row_inserted_as_raw_sql_loads_as_the_shared_fixture() raises:
    # The reader side: a row laid out as the fixture says, which is what .NET and the CLI write.
    var store = SqliteCheckpointStore.open_in_memory()
    var row = read_json_file(LOG + "frozen.row.json")
    insert_raw_row(store.connection(), row, row.root)
    assert_true(
        same(store.load("thread_hitl_demo").value(), lifecycle("frozen.json"))
    )
    # Every fixture row reads back as its lifecycle fixture.
    for pair in [
        ("decision.row.json", "decision-failed.json"),
        ("nested.row.json", "nested.json"),
        ("waiting.row.json", "waiting-event.json"),
        ("identified.row.json", "identified.json"),
    ]:
        var other = SqliteCheckpointStore.open_in_memory()
        var doc = read_json_file(LOG + pair[0])
        insert_raw_row(other.connection(), doc, doc.root)
        var expected = lifecycle(pair[1])
        assert_true(
            same(other.load(expected.levels[0].thread_id).value(), expected),
            pair[0],
        )


# The log.


def test_save_appends_to_the_log_and_load_returns_the_latest() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    var first = lifecycle("frozen.json")
    var resumed = first.copy()
    resumed.levels[0].resumed_at = String("2026-09-16T01:00:00Z")
    var metadata = Dict[String, String]()
    metadata["approved_by"] = "x"
    resumed.levels[0].metadata = metadata^
    store.save(first.copy())
    store.save(resumed.copy())

    assert_true(same(store.load("thread_hitl_demo").value(), resumed))
    assert_equal(count_rows(store.connection(), "thread_hitl_demo"), 2)
    var row0 = parse_json(raw_row(store.connection(), "thread_hitl_demo", 0))
    assert_equal(row0.kind(row0.get(row0.root, "resumed_at")), JSON_NULL)
    var row1 = parse_json(raw_row(store.connection(), "thread_hitl_demo", 1))
    assert_equal(
        json_text(row1, row1.get(row1.root, "metadata")),
        '{"approved_by":"x"}',
    )


def test_a_thread_with_no_checkpoint_loads_none() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    assert_false(Bool(store.load("missing")))
    assert_false(Bool(store.load_latest("missing")))


def test_load_latest_gives_the_sequence_and_save_if_latest_checks_it() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    var checkpoint = lifecycle("frozen.json")
    # A thread with no log is at -1.
    assert_false(store.save_if_latest(checkpoint.copy(), 0))
    assert_true(store.save_if_latest(checkpoint.copy(), -1))
    assert_equal(
        store.load_latest("thread_hitl_demo").value().sequence.value(), 0
    )

    store.save(checkpoint.copy())
    assert_equal(
        store.load_latest("thread_hitl_demo").value().sequence.value(), 1
    )
    # A stale sequence writes nothing.
    assert_false(store.save_if_latest(checkpoint.copy(), 0))
    assert_equal(count_rows(store.connection(), "thread_hitl_demo"), 2)
    assert_true(store.save_if_latest(checkpoint.copy(), 1))
    # No sequence saves whatever is there.
    assert_true(store.save_if_latest(checkpoint.copy(), None))
    assert_equal(
        store.load_latest("thread_hitl_demo").value().sequence.value(), 3
    )


def test_a_primary_key_collision_loses_a_conditional_save_and_fails_a_plain_one() raises:
    # Another writer took the next sequence in a way the compare can't see: a row inserted
    # "ahead", so MAX(sequence) is still the expected one only if the insert collides.
    var store = SqliteCheckpointStore.open_in_memory()
    var checkpoint = lifecycle("frozen.json")
    store.save(checkpoint.copy())
    _ = store.connection().query(
        "CREATE TRIGGER steal BEFORE INSERT ON checkpoints WHEN"
        " NEW.sequence = 1"
        + " BEGIN INSERT OR IGNORE INTO checkpoints (thread_id, sequence,"
        + " schema_version, status, frozen_state, created_at) VALUES"
        + " (NEW.thread_id, 1, '1.0.0', 'interrupted', '{}', 'x'); END"
    )
    assert_false(store.save_if_latest(checkpoint.copy(), 0))
    _ = store.connection().query("DELETE FROM checkpoints WHERE sequence = 1")
    with assert_raises(contains="UNIQUE constraint failed"):
        store.save(checkpoint.copy())


def test_a_checkpoint_persists_across_stores_at_the_same_path() raises:
    var path = temp_db("persist")
    var checkpoint = lifecycle("decision-failed.json")
    var first = SqliteCheckpointStore.open(path)
    first.save(checkpoint.copy())
    _ = first^
    var reopened = SqliteCheckpointStore.open(path)
    assert_true(
        same(reopened.load(checkpoint.levels[0].thread_id).value(), checkpoint)
    )
    _ = reopened^
    remove(path)


# The head table.


def test_the_trigger_keeps_the_head_table_current_whoever_writes_the_log() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    var rows = read_json_file(LOG + "threads.rows.json")
    var inserts = rows.get(rows.root, "inserts")
    for i in range(rows.len(inserts)):
        insert_raw_row(store.connection(), rows, rows.item(inserts, i))
    assert_json(
        head_rows(store.connection()), rows, rows.get(rows.root, "threads")
    )


def test_a_log_from_before_the_head_table_is_backfilled_once_when_opened() raises:
    var path = temp_db("backfill")
    var rows = read_json_file(LOG + "threads.rows.json")
    var inserts = rows.get(rows.root, "inserts")
    var conn = SqliteConnection(path)
    # A log as an older version left it: no head table, no trigger.
    conn.execute(_CHECKPOINT_LOG_DDL)
    for i in range(rows.len(inserts)):
        insert_raw_row(conn, rows, rows.item(inserts, i))

    var store = SqliteCheckpointStore.open(path)
    assert_json(head_rows(conn), rows, rows.get(rows.root, "threads"))

    # Opening again doesn't backfill twice, and the trigger has taken over.
    _ = SqliteCheckpointStore.open(path)
    var next = lifecycle("frozen.json")
    next.levels[0].thread_id = "t-late"
    next.levels[0].created_at = "2026-09-17T00:00:00Z"
    store.save(next^)
    var late = conn.query(
        "SELECT sequence, state FROM checkpoint_threads WHERE thread_id ="
        " 't-late'"
    )
    assert_equal(late[0][0].value(), "2")
    assert_equal(late[0][1].value(), "interrupted")
    _ = store^
    _ = conn^
    remove(path)


# Migrations.


comptime PRE_NESTED_DDL = """CREATE TABLE checkpoints (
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
    PRIMARY KEY (thread_id, sequence)
);
INSERT INTO checkpoints VALUES
    ('old', 0, '1.0.0', 'interrupted', 'A', 'B', '{"n":1}', NULL,
     '2026-09-16T00:00:00Z', NULL);"""


def test_a_log_from_before_nested_checkpoints_gains_its_columns_and_keeps_its_rows() raises:
    var path = temp_db("pre-nested")
    SqliteConnection(path).execute(PRE_NESTED_DDL)

    var store = SqliteCheckpointStore.open(path)
    var old = store.load("old").value().copy()
    assert_equal(old.levels[0].frozen_state, '{"n":1}')
    assert_equal(old.levels[0].next_node.value(), "B")
    assert_equal(len(old.levels), 1)

    # A child and a decision save and load on the upgraded file.
    for name in ["nested.json", "decision-failed.json"]:
        var checkpoint = lifecycle(name)
        store.save(checkpoint.copy())
        assert_true(
            same(store.load(checkpoint.levels[0].thread_id).value(), checkpoint)
        )
    _ = store^

    # The upgrade left exactly the shared layout, and opening again changes nothing.
    _ = SqliteCheckpointStore.open(path)
    var conn = SqliteConnection(path)
    var names = column_names(conn, "checkpoints")
    var expected = fixture_names("columns.json")
    assert_equal(len(names), len(expected))
    for i in range(len(names)):
        assert_equal(names[i], expected[i])
    _ = conn^
    remove(path)


comptime PRE_WAIT_DDL = """CREATE TABLE checkpoints (
    thread_id TEXT NOT NULL, sequence INTEGER NOT NULL, schema_version TEXT NOT NULL,
    status TEXT NOT NULL, suspended_node TEXT, next_node TEXT, frozen_state TEXT NOT NULL,
    metadata TEXT, created_at TEXT NOT NULL, resumed_at TEXT, nested TEXT, decision TEXT,
    PRIMARY KEY (thread_id, sequence)
);
CREATE TABLE checkpoint_threads (
    thread_id TEXT NOT NULL PRIMARY KEY, sequence INTEGER NOT NULL, state TEXT NOT NULL,
    updated_at TEXT NOT NULL, metadata TEXT
);
CREATE TRIGGER checkpoints_head AFTER INSERT ON checkpoints
BEGIN
    INSERT INTO checkpoint_threads (thread_id, sequence, state, updated_at, metadata)
    VALUES (NEW.thread_id, NEW.sequence,
            CASE WHEN NEW.resumed_at IS NOT NULL THEN 'resumed' ELSE NEW.status END,
            COALESCE(NEW.resumed_at, NEW.created_at), NEW.metadata)
    ON CONFLICT (thread_id) DO UPDATE SET
        sequence = excluded.sequence, state = excluded.state,
        updated_at = excluded.updated_at, metadata = excluded.metadata
    WHERE excluded.sequence > checkpoint_threads.sequence;
END;
INSERT INTO checkpoints (thread_id, sequence, schema_version, status, suspended_node, next_node,
    frozen_state, metadata, created_at, resumed_at)
VALUES ('old', 0, '1.0.0', 'interrupted', 'Approve', 'Execute', '{}', NULL, '2026-09-16T00:00:00Z', NULL);"""


def test_a_log_from_before_waits_gains_its_columns_and_a_new_trigger() raises:
    var path = temp_db("pre-wait")
    SqliteConnection(path).execute(PRE_WAIT_DDL)

    var store = SqliteCheckpointStore.open(path)
    _ = SqliteCheckpointStore.open(path)
    var conn = SqliteConnection(path)
    for pair in [
        ("checkpoints", "columns.json"),
        ("checkpoint_threads", "threads-columns.json"),
    ]:
        var names = column_names(conn, pair[0])
        var expected = fixture_names(pair[1])
        assert_equal(len(names), len(expected), pair[0])
        for i in range(len(names)):
            assert_equal(names[i], expected[i])

    # The new trigger copies wake_at; the old thread is still listed.
    store.save(lifecycle("nested-timer.json"))
    var head = conn.query(
        "SELECT thread_id, wake_at FROM checkpoint_threads ORDER BY thread_id"
    )
    assert_equal(len(head), 2)
    assert_equal(head[0][0].value(), "old")
    assert_false(Bool(head[0][1]))
    assert_true(Bool(head[1][1]), "the trigger copied no wake_at")
    assert_equal(head[1][1].value(), "2026-10-06T12:05:00Z")
    _ = store^
    _ = conn^
    remove(path)


def test_a_version_1_file_is_brought_to_version_2() raises:
    var path = temp_db("version-1")
    var conn = SqliteConnection(path)
    conn.execute(_CHECKPOINT_LOG_DDL)
    conn.execute(
        "CREATE TABLE strata_schema_version (component TEXT NOT NULL PRIMARY"
        + " KEY, version INTEGER NOT NULL); INSERT INTO strata_schema_version"
        + " VALUES ('checkpoints', 1)"
    )
    _ = SqliteCheckpointStore.open(path)
    assert_equal(
        conn.scalar(
            "SELECT version FROM strata_schema_version WHERE component ="
            + " 'checkpoints'"
        ).value(),
        "2",
    )
    assert_equal(len(column_names(conn, "checkpoint_blobs")), 3)
    # At version 1 the baseline had run, so it isn't run again: no head table appears.
    assert_equal(len(column_names(conn, "checkpoint_threads")), 0)
    _ = conn^
    remove(path)


def test_a_file_a_newer_build_moved_on_is_refused_and_left_as_it_is() raises:
    var path = temp_db("newer")
    _ = SqliteCheckpointStore.open(path)
    var conn = SqliteConnection(path)
    conn.execute(
        "UPDATE strata_schema_version SET version = 3 WHERE component ="
        + " 'checkpoints'"
    )
    assert_equal(
        _newer_schema_message("checkpoints", 3, 2),
        "database is at checkpoints schema version 3, and this build knows 2:"
        + " upgrade the runtime",
    )
    with assert_raises(contains=_newer_schema_message("checkpoints", 3, 2)):
        _ = SqliteCheckpointStore.open(path)
    assert_equal(
        conn.scalar(
            "SELECT version FROM strata_schema_version WHERE component ="
            + " 'checkpoints'"
        ).value(),
        "3",
    )
    _ = conn^
    remove(path)


# Refusals.


def test_a_file_that_cant_be_opened_is_refused_with_its_path() raises:
    with assert_raises(
        contains="unable to open database file: /no/such/dir/strata.sqlite"
    ):
        _ = SqliteCheckpointStore.open("/no/such/dir/strata.sqlite")


def test_a_row_with_an_unknown_status_is_refused() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    _ = store.connection().query(
        "INSERT INTO checkpoints (thread_id, sequence, schema_version, status,"
        + " frozen_state, created_at) VALUES ('t', 0, '1.0.0', 'paused', '{}',"
        + " '2026-09-16T00:00:00Z')"
    )
    with assert_raises(
        contains="unknown checkpoint status 'paused' in the checkpoint log"
    ):
        _ = store.load("t")


def test_a_delta_or_offloaded_row_is_refused_rather_than_misread() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    for version in ["1.8.0", "1.9.0"]:
        _ = store.connection().query(
            "INSERT INTO checkpoints (thread_id, sequence, schema_version,"
            + " status, frozen_state, created_at) VALUES ('t-' || ?1, 0, ?1,"
            + ' \'interrupted\', \'{"base":0,"depth":1,"ops":[]}\','
            + " '2026-09-16T00:00:00Z')",
            [SqlValue.of(version)],
        )
        with assert_raises(
            contains=String(
                "checkpoint 0 of thread 't-",
                version,
                "' is stored as a delta or with offloaded values",
            )
        ):
            _ = store.load("t-" + version)


# A run, a restart, and a resume.


@fieldwise_init
struct WireTransfer(Copyable, Defaultable):
    var invoice_generated: Bool
    var amount: Float64
    var currency: String
    var approved_by: Optional[String]
    var is_completed: Bool

    def __init__(out self):
        self = Self(False, 0.0, String(), None, False)


def prepare(var s: WireTransfer) -> WireTransfer:
    s.invoice_generated = True
    return s^


def execute(var s: WireTransfer) -> WireTransfer:
    s.is_completed = True
    return s^


def wire_transfer() raises -> CompiledGraph[WireTransfer]:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_interrupt_boundary("PrepareWireTransfer")
    graph.add_node("ExecuteWireTransfer", execute)
    graph.add_edge("PrepareWireTransfer", "ExecuteWireTransfer")
    return graph.compile()


def test_a_thread_frozen_in_one_process_resumes_in_the_next() raises:
    var path = temp_db("wire-transfer")
    var store = SqliteCheckpointStore.open(path)
    var frozen = wire_transfer().run(
        "thread_hitl_demo",
        WireTransfer(False, 4200.5, "USD", None, False),
        store,
    )
    assert_true(frozen.is_interrupted())
    _ = store^

    # What a freeze leaves on disk is the shared row, timestamp aside.
    var conn = SqliteConnection(path)
    _ = conn.query("UPDATE checkpoints SET created_at = '2026-09-16T00:00:00Z'")
    var expected = read_json_file(LOG + "frozen.row.json")
    assert_json(raw_row(conn, "thread_hitl_demo", 0), expected, expected.root)

    var reopened = SqliteCheckpointStore.open(path)
    var result = wire_transfer().resume(
        "thread_hitl_demo",
        HumanSignal.approve("cfo@acme.io").with_override(
            "approved_by", "cfo@acme.io"
        ),
        reopened,
    )
    assert_true(result.is_completed())
    assert_true(result.state.value().is_completed)
    assert_equal(result.state.value().approved_by.value(), "cfo@acme.io")
    # The stamp is the log's second row, the head table says resumed, and a second resume of
    # the same checkpoint is refused.
    assert_equal(count_rows(conn, "thread_hitl_demo"), 2)
    assert_equal(
        conn.scalar(
            "SELECT state FROM checkpoint_threads WHERE thread_id ="
            + " 'thread_hitl_demo'"
        ).value(),
        "resumed",
    )
    var again = wire_transfer().resume(
        "thread_hitl_demo", HumanSignal.approve("cfo@acme.io"), reopened
    )
    assert_true(again.is_failed())
    _ = reopened^
    _ = conn^
    remove(path)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
