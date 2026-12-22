"""Graph validation gives the Rust engine's verdict on every shared fixture.

The expected errors are Rust's own, from strata-core's tests at v1.0.0: `src/validate.rs`
(`fixture_tests`), and `tests/group_joins.rs`, `tests/map.rs`, `tests/event_waits.rs` and
`tests/boundary_definitions.rs` for the quorum, map, wait and boundary fixtures. Where Rust checks
the whole list of errors, so does this; where it checks that one error is there, so does this.
"""

from std.os import listdir
from std.testing import (
    TestSuite,
    assert_equal,
    assert_true,
    assert_false,
    assert_raises,
)

from strata import (
    ERR_DANGLING_EDGE,
    ERR_MISSING_ENTRY,
    ERR_ORPHAN,
    ERR_UNGUARDED_CYCLE,
    GraphDefinition,
    ValidationError,
    compile_message,
    read_graph_definition,
    validate,
)
from strata.validate import _check

comptime FIXTURES = "schema/fixtures/graph-validation/"

# Every file in FIXTURES has a test here. A sync that brings a new one fails
# test_every_fixture_has_a_test until it gets one.
comptime TESTED = [
    "blank-name.json",
    "boundary-in-map.json",
    "child-orphan.json",
    "dangling-edge-bridge.json",
    "dangling-edge-source.json",
    "dangling-edge-target.json",
    "duplicate-branch.json",
    "empty-group.json",
    "errors-at-every-level.json",
    "grandchild-unguarded-cycle.json",
    "guarded-first-edge-loop.json",
    "guarded-loop-rejoin.json",
    "invalid-name.json",
    "invalid-quorum.json",
    "map-template-errors.json",
    "missing-entry-point.json",
    "no-terminal-at-every-level.json",
    "no-terminal.json",
    "orphan-node.json",
    "routes-reach-an-end.json",
    "unguarded-cycle-in-guarded-loop.json",
    "unguarded-cycle.json",
    "valid-hierarchy.json",
    "valid.json",
    "wait-in-map.json",
]


def errors_of(name: String) raises -> List[ValidationError]:
    return validate(read_graph_definition(FIXTURES + name))


def line(error: ValidationError) -> String:
    """`CODE 'node'`, with ` -> 'related'` when the error has a related node."""
    var text = error.code + " '" + error.node + "'"
    if error.related_node:
        text += " -> '" + error.related_node.value() + "'"
    return text^


def summary(errors: List[ValidationError]) -> String:
    """Every error as a `line`, one per line, in order."""
    var text = String()
    for error in errors:
        text += line(error) + "\n"
    return text^


def codes_and_nodes(errors: List[ValidationError]) -> String:
    """Every error as `CODE 'node'`, one per line, in order."""
    var text = String()
    for error in errors:
        text += error.code + " '" + error.node + "'\n"
    return text^


def messages(errors: List[ValidationError]) -> String:
    var text = String()
    for error in errors:
        text += error.message + "\n"
    return text^


def has(errors: List[ValidationError], expected: String) -> Bool:
    for error in errors:
        if line(error) == expected:
            return True
    return False


def assert_valid(name: String) raises:
    assert_equal(summary(errors_of(name)), "", name + " should be valid")


def test_every_fixture_has_a_test() raises:
    var tested = materialize[TESTED]()
    for name in listdir(FIXTURES):
        var found = False
        for t in tested:
            if String(t) == name:
                found = True
        assert_true(found, "no test for " + FIXTURES + name)


def test_valid_graphs() raises:
    var sample = validate(
        read_graph_definition("schema/fixtures/graph-definition.sample.json")
    )
    assert_equal(summary(sample), "", "graph-definition.sample.json")
    assert_valid("valid.json")
    assert_valid("guarded-loop-rejoin.json")
    assert_valid("guarded-first-edge-loop.json")
    assert_valid("valid-hierarchy.json")
    assert_valid("routes-reach-an-end.json")


def test_missing_entry_point() raises:
    var errors = errors_of("missing-entry-point.json")
    assert_equal(len(errors), 1)
    assert_equal(errors[0].code, ERR_MISSING_ENTRY)


def test_orphan_node() raises:
    assert_true(has(errors_of("orphan-node.json"), "STRATA_ERR_ORPHAN 'B'"))


def test_unguarded_cycles() raises:
    var errors = errors_of("unguarded-cycle.json")
    var found = False
    for error in errors:
        if error.code == ERR_UNGUARDED_CYCLE:
            found = True
    assert_true(found, summary(errors))
    assert_true(
        has(
            errors_of("unguarded-cycle-in-guarded-loop.json"),
            "STRATA_ERR_UNGUARDED_CYCLE 'C' -> 'B'",
        )
    )


def test_dangling_edges() raises:
    var target = errors_of("dangling-edge-target.json")
    assert_equal(summary(target), "STRATA_ERR_DANGLING_EDGE 'B' -> 'Missing'\n")
    assert_equal(target[0].code, ERR_DANGLING_EDGE)
    assert_equal(
        summary(errors_of("dangling-edge-source.json")),
        "STRATA_ERR_DANGLING_EDGE 'Ghost' -> 'B'\n",
    )
    # A name that isn't a node doesn't bridge two nodes: B stays an orphan.
    var bridge = errors_of("dangling-edge-bridge.json")
    var dangling = String()
    for error in bridge:
        if error.code == ERR_DANGLING_EDGE:
            dangling += line(error) + "\n"
    assert_equal(
        dangling,
        (
            "STRATA_ERR_DANGLING_EDGE 'A' -> 'Ghost'\n"
            "STRATA_ERR_DANGLING_EDGE 'Ghost' -> 'B'\n"
        ),
    )
    assert_true(has(bridge, "STRATA_ERR_ORPHAN 'B'"), summary(bridge))


def test_child_orphan_is_named_by_its_path() raises:
    var errors = errors_of("child-orphan.json")
    assert_equal(summary(errors), "STRATA_ERR_ORPHAN 'Remediate/Abort'\n")
    assert_equal(
        errors[0].message,
        (
            "Node 'Remediate/Abort' is isolated and unreachable from the entry"
            " point 'Remediate/Plan'."
        ),
    )


def test_grandchild_cycle_is_named_at_both_levels() raises:
    assert_equal(
        summary(errors_of("grandchild-unguarded-cycle.json")),
        (
            "STRATA_ERR_UNGUARDED_CYCLE 'Remediate/Fix/Verify' ->"
            " 'Remediate/Fix/Apply'\n"
        ),
    )


def test_groups() raises:
    assert_equal(
        summary(errors_of("empty-group.json")),
        "STRATA_ERR_EMPTY_GROUP 'Investigate'\n",
    )
    assert_equal(
        summary(errors_of("duplicate-branch.json")),
        "STRATA_ERR_DUPLICATE_BRANCH 'Investigate' -> 'Kubernetes'\n",
    )


def test_names_with_a_slash() raises:
    var errors = errors_of("invalid-name.json")
    assert_equal(
        summary(errors),
        (
            "STRATA_ERR_INVALID_NAME 'Notify/Slack'\n"
            "STRATA_ERR_INVALID_NAME 'Investigate' -> 'logs/app'\n"
            "STRATA_ERR_DUPLICATE_BRANCH 'Investigate' -> 'logs/app'\n"
            "STRATA_ERR_INVALID_NAME 'Remediate/Apply/Fix'\n"
            "STRATA_ERR_INVALID_NAME 'Fan/*/Read/Item'\n"
        ),
    )
    assert_equal(
        messages(errors),
        (
            "Node name 'Notify/Slack' contains '/'; '/' separates the names in"
            " a node's path.\nParallel group 'Investigate' has a branch named"
            " 'logs/app', which contains '/'; '/' separates the names in a"
            " node's path.\nParallel group 'Investigate' has more than one"
            " branch named 'logs/app'.\nNode name 'Apply/Fix' in 'Remediate'"
            " contains '/'; '/' separates the names in a node's path.\nNode"
            " name 'Read/Item' in 'Fan/*' contains '/'; '/' separates the names"
            " in a node's path.\n"
        ),
    )


def test_blank_names() raises:
    var errors = errors_of("blank-name.json")
    assert_equal(
        summary(errors),
        (
            "STRATA_ERR_INVALID_NAME ''\n"
            "STRATA_ERR_INVALID_NAME 'Investigate' -> ''\n"
            "STRATA_ERR_INVALID_NAME 'Investigate' -> '  '\n"
            "STRATA_ERR_DUPLICATE_BRANCH 'Investigate' -> ''\n"
            "STRATA_ERR_INVALID_NAME 'Remediate/ '\n"
            "STRATA_ERR_INVALID_NAME 'Fan/*/\t'\n"
        ),
    )
    assert_equal(
        messages(errors),
        (
            "Node name '' is blank; a name in a node's path needs a character"
            " other than whitespace.\nParallel group 'Investigate' has a branch"
            " named '', which is blank; a name in a node's path needs a"
            " character other than whitespace.\nParallel group 'Investigate'"
            " has a branch named '  ', which is blank; a name in a node's path"
            " needs a character other than whitespace.\nParallel group"
            " 'Investigate' has more than one branch named ''.\nNode name ' '"
            " in 'Remediate' is blank; a name in a node's path needs a"
            " character other than whitespace.\nNode name '\t' in 'Fan/*' is"
            " blank; a name in a node's path needs a character other than"
            " whitespace.\n"
        ),
    )


def test_no_path_to_an_end() raises:
    var errors = errors_of("no-terminal.json")
    assert_equal(
        summary(errors),
        (
            "STRATA_ERR_NO_TERMINAL 'Plan'\n"
            "STRATA_ERR_NO_TERMINAL 'Act'\n"
            "STRATA_ERR_NO_TERMINAL 'Review'\n"
        ),
    )
    assert_equal(
        errors[0].message,
        (
            "Node 'Plan' has no path to an end: every path from it loops back"
            " without reaching a node with no outgoing edge."
        ),
    )
    assert_equal(
        summary(errors_of("no-terminal-at-every-level.json")),
        (
            "STRATA_ERR_ORPHAN 'Island'\n"
            "STRATA_ERR_NO_TERMINAL 'Remediate/Plan'\n"
            "STRATA_ERR_NO_TERMINAL 'Remediate/Fix'\n"
            "STRATA_ERR_UNGUARDED_CYCLE 'Fan/*/Loop' -> 'Fan/*/Read'\n"
            "STRATA_ERR_NO_TERMINAL 'Fan/*/Read'\n"
            "STRATA_ERR_NO_TERMINAL 'Fan/*/Loop'\n"
        ),
    )


def test_errors_come_level_first_then_groups_then_children() raises:
    assert_equal(
        summary(errors_of("errors-at-every-level.json")),
        (
            "STRATA_ERR_ORPHAN 'Island'\n"
            "STRATA_ERR_DUPLICATE_BRANCH 'G' -> 'X'\n"
            "STRATA_ERR_ORPHAN 'S/Q'\n"
            "STRATA_ERR_EMPTY_GROUP 'S/H'\n"
        ),
    )


def test_quorums() raises:
    assert_equal(
        codes_and_nodes(errors_of("invalid-quorum.json")),
        (
            "STRATA_ERR_INVALID_QUORUM 'Vote'\n"
            "STRATA_ERR_INVALID_QUORUM 'Review/Ask'\n"
        ),
    )


def test_map_templates() raises:
    assert_equal(
        summary(errors_of("map-template-errors.json")),
        (
            "STRATA_ERR_INVALID_QUORUM 'Vote'\n"
            "STRATA_ERR_ORPHAN 'Investigate/*/Stray'\n"
            "STRATA_ERR_UNGUARDED_CYCLE 'Review/Fan/*/Loop' ->"
            " 'Review/Fan/*/Read'\n"
        ),
    )


def test_waits_and_boundaries_in_a_map() raises:
    assert_equal(
        codes_and_nodes(errors_of("wait-in-map.json")),
        (
            "STRATA_ERR_WAIT_IN_MAP 'Fan/*/Window'\n"
            "STRATA_ERR_WAIT_IN_MAP 'Review/Batch/*/Inner/Hold'\n"
        ),
    )
    var errors = errors_of("boundary-in-map.json")
    assert_equal(
        codes_and_nodes(errors),
        (
            "STRATA_ERR_WAIT_IN_MAP 'Fan/*/Window'\n"
            "STRATA_ERR_BOUNDARY_IN_MAP 'Fan/*/Read'\n"
            "STRATA_ERR_BOUNDARY_IN_MAP 'Fan/*/Inner/Sign'\n"
        ),
    )
    assert_equal(
        errors[1].message,
        (
            "Interrupt boundary 'Fan/*/Read' is inside a map's template; a map"
            " item can't freeze."
        ),
    )


def test_built_graph_from_the_readme() raises:
    # Strata's README: two nodes joined by one edge. The first node added is the entry point.
    var graph = GraphDefinition()
    graph.add_node("Compose")
    graph.add_node("Punctuate")
    graph.add_edge("Compose", "Punctuate")
    _check(graph)

    # Without the edge, compiling fails as in both other engines.
    var broken = GraphDefinition()
    broken.add_node("Compose")
    broken.add_node("Punctuate")
    var errors = validate(broken)
    assert_equal(
        String(errors[0]),
        (
            "[STRATA_ERR_ORPHAN] Node 'Punctuate' is isolated and unreachable"
            " from the entry point 'Compose'."
        ),
    )
    assert_equal(
        compile_message(errors),
        (
            "Graph compilation failed:\n[STRATA_ERR_ORPHAN] Node 'Punctuate' is"
            " isolated and unreachable from the entry point 'Compose'."
        ),
    )
    with assert_raises(contains="[STRATA_ERR_ORPHAN] Node 'Punctuate'"):
        _check(broken)


def test_built_graph_entry_point_and_guarded_loop() raises:
    var graph = GraphDefinition()
    graph.add_node("Plan")
    graph.add_node("Act")
    graph.add_node("Plan")  # a name added twice stays one node
    graph.add_node("Done")
    graph.add_edge("Plan", "Act")
    graph.add_guarded_edge("Act", "Plan")
    graph.add_edge("Act", "Done")
    assert_equal(len(graph.levels[0].nodes), 3)
    assert_equal(graph.levels[0].entry_point, "Plan")
    _check(graph)

    # The same loop, unguarded, is refused.
    var loop = GraphDefinition()
    loop.add_node("Plan")
    loop.add_node("Act")
    loop.add_node("Done")
    loop.add_edge("Plan", "Act")
    loop.add_edge("Act", "Plan")
    loop.add_edge("Act", "Done")
    assert_true(
        has(validate(loop), "STRATA_ERR_UNGUARDED_CYCLE 'Act' -> 'Plan'"),
        summary(validate(loop)),
    )

    # An entry point that isn't a node.
    var lost = GraphDefinition()
    lost.add_node("A")
    lost.set_entry_point("Start")
    assert_equal(summary(validate(lost)), "STRATA_ERR_MISSING_ENTRY 'Start'\n")
    assert_false(len(validate(graph)) > 0)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
