"""The shared fixtures copied from Strata (schema/SOURCE.md) are all readable by this engine, and
written back unchanged."""

from std.os import listdir
from std.os.path import isdir, join
from std.testing import TestSuite, assert_equal, assert_true, assert_false

from strata import (
    JSON_OBJECT,
    json_equal,
    json_text,
    parse_json,
    read_json_file,
)


def json_files(dir: String) raises -> List[String]:
    """Every .json file under `dir`, sorted, so a failure always names the same file first.
    """
    var found = List[String]()
    var pending = List[String]()
    pending.append(dir)
    while len(pending) > 0:
        var current = pending.pop()
        for name in listdir(current):
            var path = join(current, name)
            if isdir(path):
                pending.append(path)
            elif path.endswith(".json"):
                found.append(path)
    sort(found)
    return found^


def test_every_fixture_and_schema_parses() raises:
    var files = json_files("schema")
    assert_true(
        len(files) > 100, "schema/ looks empty: run scripts/sync-schema.sh"
    )
    for path in files:
        # Raises, naming the file, if it isn't valid JSON.
        var doc = read_json_file(path)
        assert_true(doc.root >= 0, path)
    print("  parsed", len(files), "JSON files under schema/")


def test_sample_checkpoint() raises:
    var doc = read_json_file("schema/fixtures/checkpoint.sample.json")
    var root = doc.root
    assert_equal(doc.kind(root), JSON_OBJECT)
    assert_equal(doc.string(doc.get(root, "schema_version")), "1.0.0")
    assert_equal(doc.string(doc.get(root, "status")), "interrupted")
    assert_equal(doc.string(doc.get(root, "next_node")), "ExecuteWireTransfer")
    var state = doc.get(root, "frozen_state")
    assert_true(doc.boolean(doc.get(state, "invoice_generated")))
    assert_equal(doc.number_text(doc.get(state, "amount")), "4200.5")
    assert_true(doc.is_null(doc.get(root, "resumed_at")))


def test_graph_validation_fixtures() raises:
    var valid = read_json_file("schema/fixtures/graph-validation/valid.json")
    var root = valid.root
    assert_equal(valid.string(valid.get(root, "entry_point")), "A")
    assert_equal(valid.len(valid.get(root, "nodes")), 2)
    var edges = valid.get(root, "edges")
    assert_equal(valid.len(edges), 1)
    var edge = valid.item(edges, 0)
    assert_equal(valid.string(valid.get(edge, "from")), "A")
    assert_equal(valid.string(valid.get(edge, "to")), "B")
    assert_false(valid.boolean(valid.get(edge, "guarded")))

    var orphan = read_json_file(
        "schema/fixtures/graph-validation/orphan-node.json"
    )
    assert_equal(orphan.len(orphan.get(orphan.root, "edges")), 0)


def test_every_fixture_and_schema_writes_back_unchanged() raises:
    for path in json_files("schema"):
        var doc = read_json_file(path)
        var written = json_text(doc, doc.root)
        var again = parse_json(written)
        assert_true(json_equal(doc, doc.root, again, again.root), path)
        # Compact JSON written again is the same text.
        assert_equal(json_text(again, again.root), written, path)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
