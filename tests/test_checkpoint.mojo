"""Checkpoints read and write Strata's wire format, as the Rust engine does.

Rust's `tests/human_signals.rs` reads the decision fixtures into its `Checkpoint` type and writes
them back to the same JSON value; this does that for every checkpoint fixture. The expected
`schema_version` of each is the one Rust wrote it with, which `checkpoint_version_of` (a port of
Rust's) must give again.
"""

from std.collections import Dict
from std.os import listdir
from std.testing import (
    TestSuite,
    assert_equal,
    assert_true,
    assert_false,
    assert_raises,
)

from strata import (
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    WAIT_EVENT,
    Checkpoint,
    CheckpointLevel,
    checkpoint_to_json,
    checkpoint_version_of,
    json_equal,
    parse_checkpoint,
    parse_json,
    parse_state,
    read_checkpoint,
    read_json_file,
    state_to_json,
)

comptime LIFECYCLE = "schema/fixtures/checkpoint-lifecycle/"


def fixtures() raises -> List[String]:
    var found = List[String]()
    for name in listdir(LIFECYCLE):
        if name.endswith(".json"):
            found.append(LIFECYCLE + name)
    sort(found)
    found.append("schema/fixtures/checkpoint.sample.json")
    return found^


def test_every_checkpoint_fixture_writes_back_to_the_same_json() raises:
    var paths = fixtures()
    assert_equal(len(paths), 22)
    for path in paths:
        var original = read_json_file(path)
        var written = parse_json(checkpoint_to_json(read_checkpoint(path)))
        assert_true(
            json_equal(original, original.root, written, written.root), path
        )


def test_every_fixture_has_the_version_its_content_needs() raises:
    for path in fixtures():
        var checkpoint = read_checkpoint(path)
        assert_equal(
            checkpoint_version_of(checkpoint),
            checkpoint.levels[0].schema_version,
            path,
        )


def test_a_nested_failed_checkpoint_with_a_decision_reads_every_field() raises:
    var checkpoint = read_checkpoint(LIFECYCLE + "nested-decision.json")

    assert_equal(len(checkpoint.levels), 2)
    ref outer = checkpoint.levels[0]
    assert_equal(outer.thread_id, "thread_nested_decision_demo")
    assert_equal(outer.status, STATUS_FAILED)
    assert_equal(outer.suspended_node.value(), "Work")
    assert_equal(outer.next_node.value(), "Work")
    assert_equal(
        outer.frozen_state, '{"replicas":2,"log":["prepared"],"outcome":null}'
    )
    assert_equal(outer.metadata.value()["error_kind"], "fatal")
    assert_equal(outer.created_at, "2026-10-04T00:00:00Z")
    assert_false(Bool(outer.resumed_at))
    assert_false(Bool(outer.decision))

    ref inner = checkpoint.levels[1]
    assert_equal(inner.thread_id, "Work")
    assert_equal(inner.suspended_node.value(), "Revoke")
    assert_equal(inner.metadata.value()["error"], "revocation queue full")
    ref decision = inner.decision.value()
    assert_equal(decision.boundary, "Approve")
    assert_false(decision.is_approved)
    assert_equal(decision.reviewer, "bob@acme.io")
    assert_equal(decision.overrides, '{"reason":"wrong replica count"}')


def test_a_wait_and_a_graph_identity_are_read() raises:
    var waiting = read_checkpoint(LIFECYCLE + "waiting-event.json")
    ref wait = waiting.levels[0].wait.value()
    assert_equal(waiting.levels[0].status, STATUS_INTERRUPTED)
    assert_equal(wait.kind, WAIT_EVENT)
    assert_true(Bool(wait.event_type))

    var identified = read_checkpoint(LIFECYCLE + "identified.json")
    assert_true(Bool(identified.levels[0].graph))


def level(status: String, var frozen_state: String) -> CheckpointLevel:
    return CheckpointLevel(
        "1.0.0",
        "t-1",
        status,
        Optional[String]("Charge"),
        Optional[String]("Charge"),
        frozen_state^,
        Optional[Dict[String, String]](),
        "2026-12-14T00:00:00Z",
        None,
        None,
        None,
        None,
    )


def test_members_are_written_in_rusts_order_with_metadata_sorted() raises:
    var top = level(STATUS_FAILED, '{"n":1}')
    var metadata = Dict[String, String]()
    metadata["error_kind"] = "fatal"
    metadata["attempts"] = "1"
    metadata["error"] = 'card "declined"'
    top.metadata = metadata^

    assert_equal(
        checkpoint_to_json(Checkpoint(top^)),
        '{"schema_version":"1.0.0","thread_id":"t-1","status":"failed",'
        + '"suspended_node":"Charge","next_node":"Charge","frozen_state":{"n":1},'
        + '"metadata":{"attempts":"1","error":"card \\"declined\\"",'
        + '"error_kind":"fatal"},"created_at":"2026-12-14T00:00:00Z",'
        + '"resumed_at":null}',
    )


@fieldwise_init
struct Order(Copyable, Defaultable):
    var id: String
    var amount: Float64
    var items: List[String]

    def __init__(out self):
        self.id = ""
        self.amount = 0
        self.items = List[String]()


def test_a_state_goes_into_a_checkpoint_and_comes_back() raises:
    var order = Order("o-7", 42.5, ["disk", "fan"])
    var text = checkpoint_to_json(
        Checkpoint(level(STATUS_FAILED, state_to_json(order)))
    )

    var read = parse_checkpoint(text)
    var back = parse_state[Order](read.levels[0].frozen_state)

    assert_equal(back.id, "o-7")
    assert_equal(back.amount, 42.5)
    assert_equal(back.items[1], "fan")


def checkpoint_json(status: String, extra: String = "") -> String:
    return (
        '{"schema_version":"1.0.0","thread_id":"t","status":"'
        + status
        + '","frozen_state":{},"created_at":"x"'
        + extra
        + "}"
    )


def test_missing_optional_members_read_as_null() raises:
    var checkpoint = parse_checkpoint(checkpoint_json("completed"))
    ref top = checkpoint.levels[0]
    assert_false(Bool(top.suspended_node))
    assert_false(Bool(top.next_node))
    assert_false(Bool(top.metadata))
    assert_false(Bool(top.resumed_at))
    assert_equal(top.frozen_state, "{}")
    # Members it doesn't know are ignored.
    _ = parse_checkpoint(checkpoint_json("completed", ',"later":[1]'))


def test_a_malformed_checkpoint_is_refused_with_what_is_wrong() raises:
    with assert_raises(contains="unknown checkpoint status 'paused'"):
        _ = parse_checkpoint(checkpoint_json("paused"))
    with assert_raises(contains="missing field 'thread_id'"):
        _ = parse_checkpoint('{"schema_version":"1.0.0","status":"failed"}')
    with assert_raises(contains="missing field 'frozen_state'"):
        _ = parse_checkpoint(
            '{"schema_version":"1.0.0","thread_id":"t","status":"failed",'
            '"created_at":"x"}'
        )
    with assert_raises(
        contains="metadata.attempts: expected a string, found a number"
    ):
        _ = parse_checkpoint(
            checkpoint_json("failed", ',"metadata":{"attempts":2}')
        )
    with assert_raises(contains="wait: unknown wait kind 'alarm'"):
        _ = parse_checkpoint(
            checkpoint_json(
                "interrupted",
                ',"wait":{"kind":"alarm","event_type":null,"wake_at":null}',
            )
        )
    with assert_raises(contains="nested: unknown checkpoint status 'paused'"):
        _ = parse_checkpoint(
            checkpoint_json("failed", ',"nested":' + checkpoint_json("paused"))
        )
    with assert_raises(contains="expected an object, found an array"):
        _ = parse_checkpoint("[]")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
