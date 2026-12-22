"""The SQLite store opens, migrates, reads and resumes a file Rust or .NET wrote.

Strata's cross-engine scenario (`schema/fixtures/cross-engine/scenario.json`, run by Rust's
`strata-memory/tests/cross_engine.rs` and .NET's `CrossEngineTests` at v1.0.0) has each engine
write SQLite files for the other to read. These tests read them when `STRATA_INTEROP_DIR` names
the directory they were written to, and do nothing otherwise:

```bash
# In ../strata/rust: Rust writes rust-older.sqlite and rust-current.sqlite. The step needs a
# Postgres URL, and stops once it can't reach it, after the SQLite files are written.
STRATA_INTEROP_DIR=/tmp/interop STRATA_INTEROP_STEP=write \\
  STRATA_TEST_POSTGRES_URL=postgres://nobody@127.0.0.1:1/none \\
  cargo test -p datalium-strata-memory --test cross_engine
# Here:
STRATA_INTEROP_DIR=/tmp/interop pixi run test tests/test_sqlite_interop.mojo
```

`STRATA_INTEROP_ENGINE` names the writer (`rust`, the default, or `dotnet`). Each test works on a
copy, so the written files stay as they were.

What this build can't do yet is checked as a refusal: the 'current' file's delta and offloaded
rows.
"""

from std.ffi import external_call
from std.os import getenv, listdir, remove
from std.os.path import exists
from std.testing import TestSuite, assert_equal, assert_raises, assert_true

from strata import (
    CompileOptions,
    CompiledGraph,
    HumanSignal,
    SqliteCheckpointStore,
    StateGraph,
    checkpoint_to_json,
    json_equal,
    json_string,
    parse_json,
    read_json_file,
)
from strata._sqlite import SqlValue, SqliteConnection

comptime SCENARIO = "schema/fixtures/cross-engine/scenario.json"


def written(name: String) raises -> Optional[String]:
    """A copy of the writer's `<engine>-<name>.sqlite`, or None when there is none to read.
    """
    var dir = getenv("STRATA_INTEROP_DIR")
    if dir.byte_length() == 0:
        print("    (STRATA_INTEROP_DIR is not set: nothing to read)")
        return None
    var engine = getenv("STRATA_INTEROP_ENGINE", "rust")
    var source = String(dir, "/", engine, "-", name, ".sqlite")
    if not exists(source):
        raise Error("STRATA_INTEROP_DIR has no " + source)
    var copy = String(
        "/tmp/strata-mojo-interop-",
        external_call["getpid", Int32](),
        "-",
        name,
        ".sqlite",
    )
    if exists(copy):
        remove(copy)
    # VACUUM INTO copies the database through SQLite, leaving the source as it was.
    SqliteConnection(source).execute(
        "VACUUM INTO " + json_string(copy).replace('"', "'")
    )
    return copy


def layout(conn: SqliteConnection) raises -> Tuple[String, Bool]:
    """The checkpoints component's version, and whether the file has `checkpoint_blobs`.
    """
    var version = conn.scalar(
        "SELECT version FROM strata_schema_version WHERE component ="
        " 'checkpoints'"
    )
    var blobs = conn.scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name ="
        + " 'checkpoint_blobs'"
    )
    return (version.value(), blobs.value() == "1")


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


def wire_transfer(
    options: CompileOptions = CompileOptions(),
) raises -> CompiledGraph[WireTransfer]:
    var graph = StateGraph[WireTransfer]()
    graph.add_node("PrepareWireTransfer", prepare)
    graph.add_interrupt_boundary("PrepareWireTransfer")
    graph.add_node("ExecuteWireTransfer", execute)
    graph.add_edge("PrepareWireTransfer", "ExecuteWireTransfer")
    return graph.compile_with(options)


def test_the_older_file_is_migrated_and_every_checkpoint_reads_as_its_fixture() raises:
    var path = written("older")
    if not path:
        return
    var conn = SqliteConnection(path.value())
    var before = layout(conn)
    assert_equal(before[0], "1")
    assert_true(not before[1])

    var store = SqliteCheckpointStore.open(path.value())
    var after = layout(conn)
    assert_equal(after[0], "2")
    assert_true(after[1])

    var scenario = read_json_file(SCENARIO)
    var older = scenario.get(scenario.root, "older")
    var dir = String("schema/fixtures/") + scenario.string(
        scenario.get(older, "fixtures")
    )
    var prefix = scenario.string(scenario.get(older, "thread_prefix"))
    var names = listdir(dir)
    var count = 0
    for name in names:
        if not name.endswith(".json"):
            continue
        var thread_id = prefix + String(name.removesuffix(".json"))
        var loaded = store.load(thread_id)
        assert_true(Bool(loaded), thread_id + " is missing")
        # The fixture, with the thread id the writer gave it (a nested level's is a node name).
        var expected = read_json_file(dir + "/" + name)
        var actual = parse_json(checkpoint_to_json(loaded.value()))
        assert_equal(
            actual.string(actual.get(actual.root, "thread_id")), thread_id
        )
        var fixture = parse_json(
            checkpoint_to_json(loaded.value()).replace(
                '"thread_id":' + json_string(thread_id),
                '"thread_id":'
                + json_string(
                    expected.string(expected.get(expected.root, "thread_id"))
                ),
            )
        )
        assert_true(
            json_equal(fixture, fixture.root, expected, expected.root),
            thread_id,
        )
        count += 1
    assert_equal(
        Int(conn.scalar("SELECT COUNT(*) FROM checkpoint_threads").value()),
        count,
    )
    _ = store^
    _ = conn^
    remove(path.value())


def test_the_older_files_wire_transfer_resumes_to_the_scenarios_state() raises:
    var path = written("older")
    if not path:
        return
    var store = SqliteCheckpointStore.open(path.value())
    var result = wire_transfer().resume(
        "lifecycle-frozen",
        HumanSignal.approve("alice").with_override("approved_by", "alice"),
        store,
    )
    assert_true(result.is_completed())
    ref state = result.state.value()
    assert_true(state.invoice_generated)
    assert_equal(state.amount, 4200.5)
    assert_equal(state.currency, "USD")
    assert_equal(state.approved_by.value(), "alice")
    assert_true(state.is_completed)

    # The identified thread is refused by a graph with no identity, and resumed by its own.
    var refused = wire_transfer().resume(
        "lifecycle-identified", HumanSignal.approve("alice"), store
    )
    assert_true(refused.is_failed())
    assert_equal(
        String(refused.error.value()),
        "thread 'lifecycle-identified' was written by graph"
        + " 'wire-transfer' version 2, and this graph has no identity",
    )
    var identified = wire_transfer(
        CompileOptions().with_graph_id("wire-transfer").with_graph_version("2")
    ).resume("lifecycle-identified", HumanSignal.approve("alice"), store)
    assert_true(identified.is_completed())
    assert_true(identified.state.value().is_completed)
    _ = store^
    remove(path.value())


def test_the_current_files_delta_and_offloaded_rows_are_refused() raises:
    var path = written("current")
    if not path:
        return
    var store = SqliteCheckpointStore.open(path.value())
    var scenario = read_json_file(SCENARIO)
    var current = scenario.get(scenario.root, "current")
    var thread_id = scenario.string(scenario.get(current, "thread_id"))
    var rows = store.connection().query(
        "SELECT schema_version FROM checkpoints WHERE thread_id = ?1 ORDER BY"
        + " sequence",
        [SqlValue.of(thread_id)],
    )
    var expected = scenario.get(current, "written")
    assert_equal(len(rows), scenario.len(expected))
    for i in range(len(rows)):
        assert_equal(
            rows[i][0].value(),
            scenario.string(
                scenario.get(scenario.item(expected, i), "schema_version")
            ),
        )
    with assert_raises(
        contains="is stored as a delta or with offloaded values"
    ):
        _ = store.load(thread_id)
    _ = store^
    remove(path.value())


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
