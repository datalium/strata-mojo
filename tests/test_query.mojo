"""Listing threads and reading a log, as Rust's and .NET's stores do.

Both stores answer the query port's shared cases, `schema/fixtures/checkpoint-query/cases.json`, as
Rust's `run_query_cases` (`strata-memory/tests/common/mod.rs`) runs them at Strata v1.0.0: the
seed saved in order, every listing followed by cursor to its end and compared page by page and
summary by summary, every log case, and the refused page sizes and cursor. Then the cursor's
encoding, the checks a Mojo query adds (its times and states are text), the delta rows of
`checkpoint-log/delta.rows.json`, which a listing lists as Rust's does, and a listing after a
restart, from a file.
"""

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
    THREAD_INTERRUPTED,
    Checkpoint,
    CheckpointQuery,
    CheckpointStore,
    InMemoryCheckpointStore,
    JsonDocument,
    SqliteCheckpointStore,
    ThreadCursor,
    ThreadQuery,
    ThreadSummary,
    checkpoint_from_json,
    checkpoint_to_json,
    json_equal,
    json_string,
    json_text,
    parse_json,
    read_json_file,
)
from strata.checkpoint import _metadata_to_json, _wait_to_json

comptime CASES = "schema/fixtures/checkpoint-query/cases.json"
comptime DELTA = "schema/fixtures/checkpoint-log/delta.rows.json"


def seed() raises -> List[Checkpoint]:
    """The cases' seed, as checkpoints in save order."""
    var doc = read_json_file(CASES)
    var items = doc.get(doc.root, "seed")
    var out = List[Checkpoint]()
    for i in range(doc.len(items)):
        out.append(checkpoint_from_json(doc, doc.item(items, i)))
    return out^


def save_seed[Store: CheckpointStore](mut store: Store) raises:
    for checkpoint in seed():
        store.save(checkpoint.copy())


def thread_query(doc: JsonDocument, node: Int) raises -> ThreadQuery:
    """A case's `query`, as Rust's `thread_query` builds it."""
    var query = ThreadQuery()
    var found = doc.find(node, "states")
    if found >= 0:
        var states = List[String]()
        for i in range(doc.len(found)):
            states.append(doc.string(doc.item(found, i)))
        query = query^.with_states(states)
    found = doc.find(node, "metadata")
    if found >= 0:
        for i in range(doc.len(found)):
            query = query^.with_metadata(
                doc.key(found, i), doc.string(doc.item(found, i))
            )
    found = doc.find(node, "updated_after")
    if found >= 0:
        query = query^.with_updated_after(doc.string(found))
    found = doc.find(node, "updated_before")
    if found >= 0:
        query = query^.with_updated_before(doc.string(found))
    found = doc.find(node, "due_by")
    if found >= 0:
        query = query^.with_due_by(doc.string(found))
    found = doc.find(node, "graph_id")
    if found >= 0:
        query = query^.with_graph(doc.string(found))
    found = doc.find(node, "graph_version")
    if found >= 0:
        query = query^.with_graph_version(doc.string(found))
    found = doc.find(node, "limit")
    if found >= 0:
        query = query^.with_limit(doc.int(found))
    return query^


def optional_json(value: Optional[String]) -> String:
    return json_string(value.value()) if value else "null"


def summary_json(summary: ThreadSummary) -> String:
    """A summary in the shape of the cases' `summaries`, as Rust's `summary_json` writes it.
    """
    var waiting = List[String]()
    for node in summary.waiting_at:
        waiting.append(json_string(node))
    var graph = String("null")
    if summary.graph:
        graph = (
            '{"id":'
            + json_string(summary.graph.value().id)
            + ',"version":'
            + optional_json(summary.graph.value().version)
            + "}"
        )
    return (
        '{"sequence":'
        + String(summary.sequence)
        + ',"state":'
        + json_string(summary.state)
        + ',"status":'
        + json_string(summary.status)
        + ',"suspended_node":'
        + optional_json(summary.suspended_node)
        + ',"next_node":'
        + optional_json(summary.next_node)
        + ',"waiting_at":['
        + ",".join(waiting)
        + '],"metadata":'
        + _metadata_to_json(summary.metadata)
        + ',"updated_at":'
        + json_string(summary.updated_at)
        + ',"schema_version":'
        + json_string(summary.schema_version)
        + ',"wait":'
        + (_wait_to_json(summary.wait.value()) if summary.wait else "null")
        + ',"graph":'
        + graph
        + "}"
    )


def run_query_cases[Store: CheckpointQuery](store: Store) raises:
    """Every case of the shared fixture against `store`, which holds the seed. Pages must match
    exactly: neither store here returns short pages."""
    var cases = read_json_file(CASES)
    var summaries = cases.get(cases.root, "summaries")

    var lists = cases.get(cases.root, "list")
    for c in range(cases.len(lists)):
        var one = cases.item(lists, c)
        var name = cases.string(cases.get(one, "name"))
        var query = thread_query(cases, cases.get(one, "query"))
        var pages = List[String]()
        while True:
            var page = store.list_threads(query)
            assert_true(len(page.threads) <= query.limit, name + ": too long")
            var ids = List[String]()
            for summary in page.threads:
                var got = parse_json(summary_json(summary))
                assert_true(
                    json_equal(
                        got,
                        got.root,
                        cases,
                        cases.get(summaries, summary.thread_id),
                    ),
                    name
                    + ": summary of "
                    + summary.thread_id
                    + ": "
                    + summary_json(summary),
                )
                ids.append(json_string(summary.thread_id))
            pages.append("[" + ",".join(ids) + "]")
            if not page.next_cursor:
                break
            query = query^.with_cursor(page.next_cursor.value())
            assert_true(len(pages) < 50, name + ": the cursor never ended")
        var got = parse_json("[" + ",".join(pages) + "]")
        assert_true(
            json_equal(got, got.root, cases, cases.get(one, "pages")),
            name + ": pages " + json_text(got, got.root),
        )

    var logged = seed()
    var logs = cases.get(cases.root, "log")
    for c in range(cases.len(logs)):
        var one = cases.item(logs, c)
        var name = cases.string(cases.get(one, "name"))
        var thread_id = cases.string(cases.get(one, "thread_id"))
        var after = cases.get(one, "after_sequence")
        var page = store.get_log(
            thread_id,
            None if cases.is_null(after) else Optional[Int](cases.int(after)),
            cases.int(cases.get(one, "limit")),
        )
        var sequences = List[String]()
        for entry in page.entries:
            sequences.append(String(entry.sequence))
        assert_equal(
            "[" + ",".join(sequences) + "]",
            json_text(cases, cases.get(one, "sequences")),
            name,
        )
        var next = cases.get(one, "next_after_sequence")
        assert_equal(
            String(
                page.next_after_sequence.value()
            ) if page.next_after_sequence else "null",
            json_text(cases, next),
            name,
        )
        var thread_log = List[Checkpoint]()
        for checkpoint in logged:
            if checkpoint.levels[0].thread_id == thread_id:
                thread_log.append(checkpoint.copy())
        for entry in page.entries:
            assert_equal(
                checkpoint_to_json(entry.checkpoint),
                checkpoint_to_json(thread_log[entry.sequence]),
                name + ": entry " + String(entry.sequence),
            )

    # Out-of-range page sizes and a malformed cursor are refused.
    for limit in [0, 1001]:
        with assert_raises(
            contains=String(
                "a page size must be between 1 and 1000, not ", limit
            )
        ):
            _ = store.list_threads(ThreadQuery().with_limit(limit))
        with assert_raises(contains="a page size must be between 1 and 1000"):
            _ = store.get_log("failed-acme", None, limit)
    with assert_raises(
        contains="'not a cursor' is not a thread listing cursor"
    ):
        _ = store.list_threads(ThreadQuery().with_cursor("not a cursor"))


def test_the_in_memory_store_answers_the_shared_query_cases() raises:
    var store = InMemoryCheckpointStore()
    save_seed(store)
    run_query_cases(store)


def test_the_sqlite_store_answers_the_shared_query_cases() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    save_seed(store)
    run_query_cases(store)


# The cursor.


def test_a_cursor_is_base64url_of_its_json_array() raises:
    # Expected texts from Python: base64.urlsafe_b64encode of the compact JSON, unpadded.
    var plain = ThreadCursor("2026-10-01T09:00:00Z", "approve-acme-2")
    assert_equal(
        plain.encode(),
        "WyIyMDI2LTEwLTAxVDA5OjAwOjAwWiIsImFwcHJvdmUtYWNtZS0yIl0",
    )
    var escaped = ThreadCursor("2026-10-01T09:30:00Z", 'résumé "x"')
    assert_equal(
        escaped.encode(),
        "WyIyMDI2LTEwLTAxVDA5OjMwOjAwWiIsInLDqXN1bcOpIFwieFwiIl0",
    )
    var back = ThreadCursor.decode(escaped.encode())
    assert_equal(back.updated_at, "2026-10-01T09:30:00Z")
    assert_equal(back.thread_id, 'résumé "x"')


def test_anything_else_is_not_a_cursor() raises:
    for bad in [
        String(""),
        # Padded.
        String("WyJhIiwiYiJd="),
        # A character outside base64url.
        String("WyJhIiwiYiJd+"),
        # A lone last character.
        String("WyJhIiwiYiJdA"),
        # Stray bits at the end: the cursor of ["a","bc"] ends in Q, whose low four bits are
        # padding; R sets one.
        String("WyJhIiwiYmMiXR"),
        # One string, three strings, and not strings.
        String("WyJhIl0"),
        String("WyJhIiwiYiIsImMiXQ"),
        String("WzEsMl0"),
    ]:
        with assert_raises(contains="is not a thread listing cursor"):
            _ = ThreadCursor.decode(bad)
    # Every length of last block: none, two and three characters.
    assert_equal(ThreadCursor("a", "b").encode(), "WyJhIiwiYiJd")
    assert_equal(ThreadCursor("a", "bc").encode(), "WyJhIiwiYmMiXQ")
    assert_equal(ThreadCursor.decode("WyJhIiwiYmMiXQ").thread_id, "bc")
    assert_equal(ThreadCursor.decode("WyJhIiwiYiJd").thread_id, "b")


# What a Mojo query checks besides Rust's.


def test_a_query_refuses_a_version_without_a_graph() raises:
    var store = InMemoryCheckpointStore()
    with assert_raises(
        contains="a thread query's graph_version needs a graph_id"
    ):
        _ = store.list_threads(ThreadQuery().with_graph_version("2"))


def test_a_query_refuses_a_state_or_a_time_it_cant_compare() raises:
    var store = SqliteCheckpointStore.open_in_memory()
    with assert_raises(contains="unknown thread state 'waiting'"):
        _ = store.list_threads(ThreadQuery().with_states(["waiting"]))
    with assert_raises(
        contains=(
            "a thread query's due_by must be a time as stored,"
            " YYYY-MM-DDTHH:MM:SSZ, not '2026-10-01 13:00:00'"
        )
    ):
        _ = store.list_threads(ThreadQuery().with_due_by("2026-10-01 13:00:00"))
    with assert_raises(contains="updated_after must be a time as stored"):
        _ = store.list_threads(
            ThreadQuery().with_updated_after("2026-10-01T13:00:00.000Z")
        )


# Delta rows, which a Rust store writes with deltas on.


def test_a_delta_row_lists_with_the_version_it_restores_to() raises:
    var doc = read_json_file(DELTA)
    var rows = doc.get(doc.root, "rows")
    var store = SqliteCheckpointStore.open_in_memory()
    for i in range(doc.len(rows)):
        store.save(
            checkpoint_from_json(doc, doc.get(doc.item(rows, i), "stored"))
        )
    var last = doc.item(rows, doc.len(rows) - 1)
    var decoded = checkpoint_from_json(doc, doc.get(last, "decoded"))

    var page = store.list_threads(ThreadQuery())

    assert_equal(len(page.threads), 1)
    ref summary = page.threads[0]
    assert_equal(summary.thread_id, "t-delta")
    assert_equal(summary.sequence, doc.len(rows) - 1)
    assert_equal(summary.schema_version, decoded.levels[0].schema_version)
    assert_equal(
        summary_json(summary),
        summary_json(ThreadSummary.of(doc.len(rows) - 1, decoded)),
    )
    # Its log has state to decode, which this store doesn't do yet.
    with assert_raises(
        contains="is stored as a delta or with offloaded values"
    ):
        _ = store.get_log("t-delta", None, 10)


# A listing after a restart, from a file: what demo 05's restart does.


def test_a_new_store_on_the_file_lists_what_another_left_waiting() raises:
    var path = String("/tmp/strata-test-query-restart.sqlite")
    if exists(path):
        remove(path)
    var cases = seed()
    var first = SqliteCheckpointStore.open(path)
    for checkpoint in cases:
        first.save(checkpoint.copy())
    _ = first^  # closed before the second store opens the file
    var second = SqliteCheckpointStore.open(path)
    var memory = InMemoryCheckpointStore()
    save_seed(memory)

    var query = ThreadQuery().with_states([THREAD_INTERRUPTED]).with_limit(1000)
    var from_file = second.list_threads(query)
    var from_memory = memory.list_threads(query)

    assert_equal(len(from_file.threads), 8)
    for i in range(len(from_file.threads)):
        assert_equal(
            summary_json(from_file.threads[i]),
            summary_json(from_memory.threads[i]),
        )
    remove(path)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
