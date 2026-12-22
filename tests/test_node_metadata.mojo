"""Node and branch metadata (`design/22-Graph-Structure-In-Definitions.md`), a port of the metadata
and export tests in Rust's `tests/graph_structure.rs` at Strata v1.0.0.

`StateGraph.set_node_metadata` describes a node of any kind, and `ParallelBranches.set_metadata` a
branch; the export writes both with their keys sorted, and `compile()` refuses a name that isn't
a node or a branch, an empty key and a `strata.` key, with Rust's messages. The reference graph
is the design doc's incident graph, whose export is the shared `graph-export/hierarchy.json`.
Rust's async and streaming nodes aren't here: "every kind of node" is every kind this engine
has (plain, with a context, fallible, fallible with a context, group, subgraph and map).
"""

from std.testing import TestSuite, assert_equal, assert_false, assert_true

from strata import (
    CompiledGraph,
    GraphDefinition,
    NodeContext,
    NodeError,
    ParallelBranches,
    StateGraph,
    definition_to_json,
    graph_definition_from_json,
    json_equal,
    parse_json,
    read_graph_definition,
    read_json_file,
    validate,
)

comptime HIERARCHY_EXPORT = "schema/fixtures/graph-export/hierarchy.json"
comptime MAP_EXPORT = "schema/fixtures/graph-export/map.json"


@fieldwise_init
struct Count(Copyable, Defaultable):
    var n: Int

    def __init__(out self):
        self.n = 0


def noop(var c: Count) -> Count:
    return c^


def noop_with_context(var c: Count, context: NodeContext) -> Count:
    return c^


def ok(var c: Count) raises NodeError -> Count:
    return c^


def ok_with_context(
    var c: Count, context: NodeContext
) raises NodeError -> Count:
    return c^


def first(c: Count, var states: List[Count]) -> Count:
    return c.copy()


def into_child(c: Count) -> Count:
    return c.copy()


def from_child(c: Count, var child: Count) -> Count:
    return child^


def no_items(c: Count) -> List[String]:
    return List[String]()


def key_of(item: String) -> String:
    return item


def item_input(c: Count, var item: String) -> Count:
    return Count(0)


def gather(c: Count, var children: List[Count]) -> Count:
    return c.copy()


def fix() raises -> CompiledGraph[Count]:
    """`Apply` -> `Verify`, two levels down."""
    var graph = StateGraph[Count]()
    graph.add_node("Apply", noop)
    graph.add_node("Verify", noop)
    graph.add_edge("Apply", "Verify")
    graph.set_node_metadata("Apply", {"tool": "kubectl"})
    return graph.compile()


def remediation() raises -> CompiledGraph[Count]:
    """`Plan` -> `Approve` (a boundary, rejecting to `Abort`) -> `Fix` (a subgraph).
    """
    var graph = StateGraph[Count]()
    graph.add_node("Plan", noop)
    graph.add_node("Approve", noop)
    graph.add_subgraph("Fix", fix(), into_child, from_child)
    graph.add_node("Abort", noop)
    graph.add_edge("Plan", "Approve")
    graph.add_edge("Approve", "Fix")
    graph.add_interrupt_boundary_with_reject("Approve", "Abort")
    graph.set_node_metadata("Fix", {"agent": "fixer"})
    return graph.compile()


def incident() raises -> StateGraph[Count]:
    """The design doc's incident graph: `Triage` -> `Investigate` (a group of three branches) ->
    `Remediate` (the remediation subgraph) -> `Report`."""
    var investigate = (
        ParallelBranches[Count]()
        .fallible_branch("Kubernetes", ok)
        .fallible_branch("Prometheus", ok)
        .fallible_branch("GitHub", ok)
        .set_metadata("Kubernetes", {"agent": "kubernetes-investigator"})
        .set_metadata("Prometheus", {"agent": "metrics-investigator"})
    )
    var graph = StateGraph[Count]()
    graph.add_node("Triage", noop)
    graph.add_parallel_group("Investigate", investigate^, first)
    graph.add_subgraph("Remediate", remediation(), into_child, from_child)
    graph.add_node("Report", noop)
    graph.add_edge("Triage", "Investigate")
    graph.add_edge("Investigate", "Remediate")
    graph.add_edge("Remediate", "Report")
    # Set out of order: the export sorts keys.
    graph.set_node_metadata(
        "Triage", {"model_policy": "ops-reasoning-standard", "agent": "triage"}
    )
    graph.set_node_metadata("Remediate", {"agent": "remediator"})
    return graph^


def refused(graph: StateGraph[Count]) -> String:
    """Why `compile()` refuses `graph`, or `compiled`."""
    try:
        _ = graph.compile()
    except e:
        return String(e)
    return "compiled"


def exported(definition: GraphDefinition) raises -> String:
    return definition_to_json(definition)


def metadata_text(definition: GraphDefinition, node: Int) raises -> String:
    """The top-level node's `metadata` as the export writes it."""
    ref found = definition.levels[0].nodes[node].metadata
    if not found:
        return "null"
    var keys = List[String]()
    for key in found.value().keys():
        keys.append(key)
    sort(keys)
    var out = String()
    for key in keys:
        out += key + "=" + found.value().get(key, String()) + ";"
    return out^


def same_json(actual: String, expected_path: String) raises -> Bool:
    var written = parse_json(actual)
    var fixture = read_json_file(expected_path)
    return json_equal(written, written.root, fixture, fixture.root)


# Metadata.


def test_metadata_reaches_the_export_on_every_kind_of_node() raises:
    var only = StateGraph[Count]()
    only.add_node("Only", noop)
    var child = only.compile()
    var names: List[String] = [
        "Plain",
        "PlainWithContext",
        "Fallible",
        "FallibleWithContext",
        "Group",
        "Sub",
        "Map",
    ]
    var graph = StateGraph[Count]()
    graph.add_node("Plain", noop)
    graph.add_node("PlainWithContext", noop_with_context)
    graph.add_fallible_node("Fallible", ok)
    graph.add_fallible_node("FallibleWithContext", ok_with_context)
    graph.add_parallel_group(
        "Group", ParallelBranches[Count]().fallible_branch("Only", ok), first
    )
    graph.add_subgraph("Sub", child, into_child, from_child)
    graph.add_map("Map", no_items, key_of, child, item_input, gather)
    for i in range(len(names) - 1):
        graph.add_edge(names[i], names[i + 1])
    for name in names:
        graph.set_node_metadata(name, {"role": name})

    var definition = graph.to_definition()
    for i in range(len(names)):
        assert_equal(definition.levels[0].nodes[i].name, names[i])
        assert_equal(metadata_text(definition, i), "role=" + names[i] + ";")
    _ = graph.compile()


def test_metadata_set_again_is_replaced_not_merged() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", noop)
    graph.set_node_metadata("A", {"agent": "first", "team": "ops"})
    graph.set_node_metadata("A", {"agent": "second"})

    assert_equal(metadata_text(graph.to_definition(), 0), "agent=second;")

    var branches = (
        ParallelBranches[Count]()
        .fallible_branch("B", ok)
        .set_metadata("B", {"agent": "first", "team": "ops"})
        .set_metadata("B", {"agent": "second"})
    )
    var group = StateGraph[Count]()
    group.add_parallel_group("G", branches^, first)
    assert_true(
        '"branches":[{"name":"B","metadata":{"agent":"second"}}]'
        in exported(group.to_definition())
    )


def test_re_adding_a_node_keeps_its_metadata() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", noop)
    graph.set_node_metadata("A", {"agent": "triage"})
    graph.add_fallible_node("A", ok)

    assert_equal(metadata_text(graph.to_definition(), 0), "agent=triage;")


def test_metadata_keys_are_exported_sorted() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", noop)
    graph.set_node_metadata("A", {"zeta": "1", "alpha": "2", "mid": "3"})

    var text = exported(graph.to_definition())
    assert_true('"metadata":{"alpha":"2","mid":"3","zeta":"1"}' in text, text)


def test_compile_refuses_metadata_for_a_name_that_is_not_a_node() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", noop)
    graph.set_node_metadata("Ghost", {"agent": "x"})

    assert_equal(
        refused(graph), "metadata set for 'Ghost', which does not exist"
    )


def test_compile_refuses_metadata_for_a_branch_the_group_does_not_have() raises:
    var branches = (
        ParallelBranches[Count]()
        .fallible_branch("Real", ok)
        .set_metadata("Ghost", {"agent": "x"})
    )
    var graph = StateGraph[Count]()
    graph.add_parallel_group("G", branches^, first)

    assert_equal(
        refused(graph),
        (
            "metadata set for branch 'Ghost' of parallel group 'G', which does"
            " not exist"
        ),
    )


def test_compile_refuses_an_empty_metadata_key() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", noop)
    graph.set_node_metadata("A", {"": "x"})

    assert_equal(refused(graph), "metadata on node 'A' has an empty key")


def test_compile_refuses_a_reserved_metadata_key_on_a_node_or_a_branch() raises:
    var graph = StateGraph[Count]()
    graph.add_node("Triage", noop)
    graph.set_node_metadata("Triage", {"strata.x": "y"})
    assert_equal(
        refused(graph), "metadata key 'strata.x' on node 'Triage' is reserved"
    )

    var branches = (
        ParallelBranches[Count]()
        .fallible_branch("B", ok)
        .set_metadata("B", {"strata.agent": "y"})
    )
    var group = StateGraph[Count]()
    group.add_parallel_group("G", branches^, first)
    assert_equal(
        refused(group),
        (
            "metadata key 'strata.agent' on branch 'B' of parallel group 'G' is"
            " reserved"
        ),
    )


def test_the_export_leaves_out_metadata_for_names_that_are_not_nodes_or_branches() raises:
    var branches = (
        ParallelBranches[Count]()
        .fallible_branch("B", ok)
        .set_metadata("Ghost", {"agent": "x"})
    )
    var graph = StateGraph[Count]()
    graph.add_parallel_group("G", branches^, first)
    graph.set_node_metadata("Ghost", {"agent": "x"})

    var definition = graph.to_definition()
    assert_equal(len(definition.levels[0].nodes), 1)
    ref group = definition.levels[0].nodes[0]
    assert_equal(len(group.branches), 1)
    assert_equal(len(group.branch_metadata), 1)
    assert_false(Bool(group.branch_metadata[0]))
    assert_false("Ghost" in exported(definition))


# Mojo's own: the order of the checks.


def test_metadata_is_checked_after_the_timeouts() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", noop)
    graph.set_node_metadata("Ghost", {"agent": "x"})
    graph.set_timeout("Phantom", 10)

    assert_equal(
        refused(graph), "timeout set for 'Phantom', which does not exist"
    )


def test_names_that_are_not_nodes_are_named_in_byte_order_and_nodes_before_branches() raises:
    var branches = (
        ParallelBranches[Count]()
        .fallible_branch("B", ok)
        .set_metadata("Ghost", {"agent": "x"})
    )
    var graph = StateGraph[Count]()
    graph.add_parallel_group("G", branches^, first)
    graph.set_node_metadata("Zed", {"agent": "x"})
    graph.set_node_metadata("Abe", {"agent": "x"})

    assert_equal(refused(graph), "metadata set for 'Abe', which does not exist")


def test_an_empty_key_is_named_before_a_reserved_one() raises:
    var graph = StateGraph[Count]()
    graph.add_node("A", noop)
    graph.set_node_metadata("A", {"strata.x": "y", "": "x"})

    assert_equal(refused(graph), "metadata on node 'A' has an empty key")


def test_a_branch_named_twice_is_refused_before_its_metadata() raises:
    var branches = (
        ParallelBranches[Count]()
        .fallible_branch("B", ok)
        .fallible_branch("B", ok)
        .set_metadata("Ghost", {"agent": "x"})
    )
    var graph = StateGraph[Count]()
    graph.add_parallel_group("G", branches^, first)

    assert_equal(
        refused(graph), "parallel group 'G' has more than one branch named 'B'"
    )


# Export.


def test_the_hierarchy_export_matches_the_shared_fixture() raises:
    assert_true(
        same_json(exported(incident().to_definition()), HIERARCHY_EXPORT)
    )


def test_a_plain_graph_is_still_1_0_0_with_no_hierarchy_fields() raises:
    var graph = StateGraph[Count]()
    graph.add_fallible_node("Charge", ok)
    graph.add_node("Ship", noop)
    graph.add_node("Review", noop)
    graph.add_edge("Charge", "Ship")
    graph.set_node_metadata("Ship", {"agent": "shipper"})

    var definition = graph.to_definition()
    assert_equal(definition.levels[0].schema_version, "1.0.0")
    var text = exported(definition)
    for field in ['"kind"', '"branches"', '"graph"']:
        assert_false(String(field) in text, text)


def test_a_group_exports_its_branches_in_declaration_order_with_their_metadata() raises:
    var definition = incident().to_definition()
    ref group = definition.levels[0].nodes[1]

    assert_equal(group.branches, ["Kubernetes", "Prometheus", "GitHub"])
    assert_equal(len(group.branch_metadata), 3)
    assert_true(
        Bool(group.branch_metadata[0]) and Bool(group.branch_metadata[1])
    )
    assert_equal(
        group.branch_metadata[0].value()["agent"], "kubernetes-investigator"
    )
    assert_equal(
        group.branch_metadata[1].value()["agent"], "metrics-investigator"
    )
    assert_false(Bool(group.branch_metadata[2]))


def test_a_subgraph_exports_its_child_whole_recursively_with_each_levels_own_version() raises:
    var definition = incident().to_definition()
    assert_equal(definition.levels[0].schema_version, "1.1.0")

    var text = exported(definition)
    var child = exported(remediation().to_definition())
    assert_true('"kind":"subgraph","graph":' + child in text)
    # The child's boundary puts its own level at 1.6.0, not its parent's.
    assert_true(child.startswith('{"schema_version":"1.6.0"'), child)
    var grandchild = exported(fix().to_definition())
    assert_true(grandchild.startswith('{"schema_version":"1.0.0"'), grandchild)
    assert_true('"kind":"subgraph","graph":' + grandchild in child)


def test_a_compiled_graph_exports_what_its_builder_did() raises:
    var from_builder = exported(incident().to_definition())
    var compiled = incident().compile()

    assert_equal(exported(compiled.to_definition()), from_builder)


def test_re_adding_a_composite_node_as_a_plain_one_drops_its_structure() raises:
    var graph = incident()
    graph.add_node("Remediate", noop)
    graph.add_node("Investigate", noop)
    var definition = graph.to_definition()

    assert_equal(definition.levels[0].schema_version, "1.0.0")
    for node in definition.levels[0].nodes:
        assert_equal(node.kind, "")
    # ...but keeps its metadata.
    assert_equal(metadata_text(definition, 2), "agent=remediator;")


def test_the_hierarchy_fixture_round_trips_through_the_definition_types() raises:
    var definition = read_graph_definition(HIERARCHY_EXPORT)

    assert_true(same_json(definition_to_json(definition), HIERARCHY_EXPORT))
    assert_equal(len(validate(definition)), 0)


def test_metadata_read_out_of_order_is_written_sorted() raises:
    var definition = graph_definition_from_json(
        parse_json(
            '{"schema_version":"1.1.0","entry_point":"G","nodes":[{"name":"G",'
            '"metadata":{"z":"1","a":"2"},"kind":"parallel_group","branches":['
            '{"name":"B","metadata":{"y":"3","b":"4"}},{"name":"C"}]}],'
            '"edges":[]}'
        )
    )

    var text = definition_to_json(definition)
    assert_true('"name":"G","metadata":{"a":"2","z":"1"}' in text, text)
    assert_true('{"name":"B","metadata":{"b":"4","y":"3"}}' in text, text)
    assert_true('{"name":"C","metadata":null}' in text, text)


def test_the_map_fixture_keeps_its_metadata() raises:
    var definition = read_graph_definition(MAP_EXPORT)
    ref investigate = definition.levels[0].nodes[1]

    assert_equal(investigate.name, "Investigate")
    assert_true(Bool(investigate.metadata), "the metadata wasn't kept")
    assert_equal(investigate.metadata.value()["key"], "hypothesis id")
    assert_equal(investigate.metadata.value()["items"], "hypotheses")


def test_metadata_that_is_not_an_object_of_strings_is_refused() raises:
    var not_object = String(
        '{"schema_version":"1.0.0","entry_point":"A","nodes":[{"name":"A",'
        '"metadata":["x"]}],"edges":[]}'
    )
    var not_string = String(
        '{"schema_version":"1.0.0","entry_point":"A","nodes":[{"name":"A",'
        '"metadata":{"n":1}}],"edges":[]}'
    )
    for text in [not_object, not_string]:
        var message = String("read")
        try:
            _ = graph_definition_from_json(parse_json(text))
        except e:
            message = String(e)
        assert_true("metadata of node 'A'" in message, message)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
