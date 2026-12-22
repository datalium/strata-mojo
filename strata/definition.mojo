"""A graph's definition: its nodes and edges, as Strata's wire format writes it.

This is `schema/graph-definition.schema.json`, the shape the Rust and .NET engines export and the
`strata` CLI validates. A subgraph or a map holds a whole child definition, and a Mojo type can't
hold a list of itself, so a `GraphDefinition` keeps every level in one flat list and a node points
at its child by index. Level 0 is the top.

Read from JSON, or built with `add_node` / `add_edge` / `set_entry_point`, which pick the entry
point as Strata's builders do: the first node added, unless one is set. `definition_to_json`
writes one as Rust's `to_definition` exports it, for plain nodes, parallel groups, subgraphs,
maps, interrupt boundaries, edges and each level's `identity` (`design/31-Graph-Identity.md`). A
subgraph node added with `add_subgraph`, or a map added with `add_map`, gets its child's levels
from `attach_child`.

A group's or a map's `join` is kept and written (`GraphJoinDefinition`, `design/26`): its policy, a quorum's
count, a `first_matching` predicate's description (`condition`) and what an unmet join does
(`partial`). So is each node's and each branch's `metadata` (`design/22`), written with its keys
sorted. Not kept yet, because validation doesn't read them: a wait's settings and an interrupt's
timeout. `schema_version` isn't
checked against what each level uses (Rust's `check_shape`).
"""

from strata.checkpoint import GraphIdentity, _metadata_to_json
from strata.json import (
    JSON_NULL,
    JSON_OBJECT,
    JsonDocument,
    json_string,
    read_json_file,
)

comptime KIND_PLAIN = ""
comptime KIND_PARALLEL_GROUP = "parallel_group"
comptime KIND_SUBGRAPH = "subgraph"
comptime KIND_MAP = "map"
comptime KIND_WAIT = "wait"

comptime JOIN_ALL = "all"
comptime JOIN_FIRST_SUCCESS = "first_success"
comptime JOIN_FIRST_MATCHING = "first_matching"
comptime JOIN_QUORUM = "quorum"

comptime GRAPH_SCHEMA_VERSION = "1.0.0"
"""What a plain graph built here writes: one level, no composite nodes."""
comptime COMPOSITE_GRAPH_SCHEMA_VERSION = "1.1.0"
"""What a level with a parallel group writes, when nothing in it needs a later version."""
comptime JOIN_GRAPH_SCHEMA_VERSION = "1.2.0"
"""What a level with a group's `join` writes, when nothing in it needs a later version
(`design/26-Parallel-Group-Controls-And-Joins.md`)."""
comptime MAP_GRAPH_SCHEMA_VERSION = "1.3.0"
"""What a level with a map writes, when nothing in it needs a later version
(`design/27-Map-Fan-Out.md`)."""
comptime IDENTITY_GRAPH_SCHEMA_VERSION = "1.5.0"
"""What a level with an identity writes, when it has no boundary (`design/31-Graph-Identity.md`)."""
comptime BOUNDARY_GRAPH_SCHEMA_VERSION = "1.6.0"
"""What a level with an interrupt boundary writes (`design/48-Boundaries-In-Definitions.md`)."""

comptime REJECT_CONDITION = "on_reject"
"""The `condition` of the guarded edge a boundary's reject route is exported as."""
comptime FAILURE_CONDITION = "on_failure"
"""The `condition` of the guarded edge a recovery policy's fallback is exported as."""


@fieldwise_init
struct GraphJoinDefinition(Copyable, Movable):
    """A group's or a map's `join`: every member is always written."""

    var policy: String
    """One of the `JOIN_*` constants."""
    var count: Optional[Int]
    """A quorum's count; none when the definition has `null` or no count."""
    var condition: Optional[String]
    """A `first_matching` predicate's description."""
    var partial: String
    """`fail_group` or `keep_succeeded`."""


@fieldwise_init
struct GraphNodeDefinition(Copyable, Movable):
    var name: String
    var kind: String
    """One of the `KIND_*` constants; `KIND_PLAIN` for a plain node."""
    var branches: List[String]
    """A parallel group's branch names, in declaration order."""
    var child: Int
    """A subgraph's or a map's child definition: its level index, or -1."""
    var join: Optional[GraphJoinDefinition]
    var is_boundary: Bool
    """The node is an interrupt boundary: it has an `interrupt`."""
    var metadata: Optional[Dict[String, String]]
    """What describes the node (`design/22`), for a console or a diff; the engine never reads it."""
    var branch_metadata: List[Optional[Dict[String, String]]]
    """A parallel group's branches' metadata, one per branch in `branches`."""

    @staticmethod
    def plain(name: String) -> Self:
        return Self(
            name,
            KIND_PLAIN,
            List[String](),
            -1,
            None,
            False,
            None,
            List[Optional[Dict[String, String]]](),
        )


@fieldwise_init
struct GraphEdgeDefinition(Copyable, Movable):
    var from_: String
    """The edge's `from` (a keyword in Mojo)."""
    var to: String
    var guarded: Bool
    var condition: Optional[String]


@fieldwise_init
struct GraphLevel(Copyable, Movable):
    """One level of a definition: the top, or a subgraph's or a map's child."""

    var schema_version: String
    var entry_point: String
    var nodes: List[GraphNodeDefinition]
    var edges: List[GraphEdgeDefinition]
    var identity: Optional[GraphIdentity]
    """The identity the level's graph was compiled with; none for a builder's definition."""


struct GraphDefinition(Copyable, Movable):
    var levels: List[GraphLevel]
    """Level 0 is the top; a node's `child` indexes the rest."""

    def __init__(out self):
        """An empty, buildable definition: one level, no nodes yet."""
        self.levels = List[GraphLevel]()
        self.levels.append(
            GraphLevel(
                GRAPH_SCHEMA_VERSION,
                String(),
                List[GraphNodeDefinition](),
                List[GraphEdgeDefinition](),
                None,
            )
        )

    def add_node(mut self, name: String):
        """Adds a plain node to the top level. The first node added is the entry point, unless
        `set_entry_point` names another. Adding a name twice keeps one node, in its first place,
        as the kind it was added as last.
        """
        self._put(GraphNodeDefinition.plain(name))

    def add_parallel_group(mut self, name: String, branches: List[String]):
        """Adds a parallel group with `branches`, in declaration order, as `add_node` adds a
        plain node. No branch has metadata."""
        var none = List[Optional[Dict[String, String]]]()
        for _ in range(len(branches)):
            none.append(None)
        self.add_parallel_group(name, branches, none^)

    def add_parallel_group(
        mut self,
        name: String,
        branches: List[String],
        var branch_metadata: List[Optional[Dict[String, String]]],
    ):
        """`add_parallel_group`, with each branch's metadata, one per branch."""
        var node = GraphNodeDefinition.plain(name)
        node.kind = KIND_PARALLEL_GROUP
        node.branches = branches.copy()
        node.branch_metadata = branch_metadata^
        self._put(node^)

    def set_node_metadata(
        mut self, name: String, metadata: Optional[Dict[String, String]]
    ):
        """Gives the top-level node `name` its metadata, or none."""
        for ref node in self.levels[0].nodes:
            if node.name == name:
                node.metadata = metadata.copy()

    def set_join(
        mut self,
        name: String,
        policy: String,
        count: Optional[Int],
        condition: Optional[String],
        partial: String,
    ):
        """Gives the top-level node `name` a `join`."""
        for ref node in self.levels[0].nodes:
            if node.name == name:
                node.join = GraphJoinDefinition(
                    policy, count, condition, partial
                )

    def add_subgraph(mut self, name: String):
        """Adds a subgraph node, as `add_node` adds a plain node. Its child definition is
        attached by `attach_child`."""
        var node = GraphNodeDefinition.plain(name)
        node.kind = KIND_SUBGRAPH
        self._put(node^)

    def add_map(mut self, name: String):
        """Adds a map, as `add_node` adds a plain node. Its child definition (the template) is
        attached by `attach_child`."""
        var node = GraphNodeDefinition.plain(name)
        node.kind = KIND_MAP
        self._put(node^)

    def attach_child(mut self, name: String, child: GraphDefinition):
        """Makes `child`, every level of it, the child definition of the top-level node `name`.
        """
        var offset = len(self.levels)
        for level in child.levels:
            var added = level.copy()
            for ref node in added.nodes:
                if node.child >= 0:
                    node.child += offset
            self.levels.append(added^)
        for ref node in self.levels[0].nodes:
            if node.name == name:
                node.child = offset

    def _put(mut self, var added: GraphNodeDefinition):
        ref top = self.levels[0]
        if top.entry_point.byte_length() == 0 and len(top.nodes) == 0:
            top.entry_point = added.name
        for ref node in top.nodes:
            if node.name == added.name:
                node = added^
                return
        top.nodes.append(added^)

    def add_edge(mut self, from_: String, to: String):
        """An edge always taken."""
        self.levels[0].edges.append(
            GraphEdgeDefinition(from_, to, False, Optional[String]())
        )

    def add_guarded_edge(mut self, from_: String, to: String):
        """An edge taken only when its condition holds, so a loop through it is allowed.
        """
        self.levels[0].edges.append(
            GraphEdgeDefinition(from_, to, True, Optional[String]())
        )

    def set_entry_point(mut self, name: String):
        self.levels[0].entry_point = name


def graph_definition_from_json(doc: JsonDocument) raises -> GraphDefinition:
    """Reads a definition from a parsed graph-definition document."""
    var definition = GraphDefinition()
    definition.levels.clear()
    _ = _read_level(doc, doc.root, definition)
    return definition^


def read_graph_definition(path: String) raises -> GraphDefinition:
    """Reads a graph-definition file. Errors name the file."""
    var doc = read_json_file(path)
    try:
        return graph_definition_from_json(doc)
    except e:
        raise Error(path + ": " + String(e))


def _read_level(
    doc: JsonDocument, obj: Int, mut definition: GraphDefinition
) raises -> Int:
    """Reads one level and, depth first, its children. Returns its level index.
    """
    var index = len(definition.levels)
    var identity = Optional[GraphIdentity]()
    var found_identity = _optional(doc, obj, "identity")
    if found_identity >= 0:
        var version = Optional[String]()
        var found_version = _optional(doc, found_identity, "version")
        if found_version >= 0:
            version = doc.string(found_version)
        identity = GraphIdentity(
            doc.string(doc.get(found_identity, "id")), version^
        )
    definition.levels.append(
        GraphLevel(
            doc.string(doc.get(obj, "schema_version")),
            doc.string(doc.get(obj, "entry_point")),
            List[GraphNodeDefinition](),
            List[GraphEdgeDefinition](),
            identity^,
        )
    )

    var nodes = doc.get(obj, "nodes")
    for i in range(doc.len(nodes)):
        var node = _read_node(doc, doc.item(nodes, i), definition)
        definition.levels[index].nodes.append(node^)

    var edges = doc.get(obj, "edges")
    for i in range(doc.len(edges)):
        var edge = doc.item(edges, i)
        var condition = Optional[String]()
        var found = doc.find(edge, "condition")
        if found >= 0 and not doc.is_null(found):
            condition = Optional[String](doc.string(found))
        definition.levels[index].edges.append(
            GraphEdgeDefinition(
                doc.string(doc.get(edge, "from")),
                doc.string(doc.get(edge, "to")),
                doc.boolean(doc.get(edge, "guarded")),
                condition^,
            )
        )
    return index


def _read_node(
    doc: JsonDocument, obj: Int, mut definition: GraphDefinition
) raises -> GraphNodeDefinition:
    var node = GraphNodeDefinition.plain(doc.string(doc.get(obj, "name")))
    node.metadata = _read_metadata(doc, obj, "node '" + node.name + "'")

    var kind = _optional(doc, obj, "kind")
    if kind >= 0:
        node.kind = doc.string(kind)
        if (
            node.kind != KIND_PARALLEL_GROUP
            and node.kind != KIND_SUBGRAPH
            and node.kind != KIND_MAP
            and node.kind != KIND_WAIT
        ):
            raise Error(
                "node '"
                + node.name
                + "' has an unknown kind '"
                + node.kind
                + "'"
            )

    var branches = _optional(doc, obj, "branches")
    if branches >= 0:
        for i in range(doc.len(branches)):
            var branch = doc.item(branches, i)
            var branch_name = doc.string(doc.get(branch, "name"))
            node.branch_metadata.append(
                _read_metadata(
                    doc,
                    branch,
                    "branch '" + branch_name + "' of node '" + node.name + "'",
                )
            )
            node.branches.append(branch_name)

    var child = _optional(doc, obj, "graph")
    if child >= 0:
        node.child = _read_level(doc, child, definition)

    var join = _optional(doc, obj, "join")
    if join >= 0:
        var count = Optional[Int]()
        var found_count = _optional(doc, join, "count")
        if found_count >= 0:
            var value = doc.int(found_count)
            if value < 0:
                raise Error(
                    "node '" + node.name + "' has a negative join count"
                )
            count = value
        var condition = Optional[String]()
        var found_condition = _optional(doc, join, "condition")
        if found_condition >= 0:
            condition = doc.string(found_condition)
        node.join = GraphJoinDefinition(
            doc.string(doc.get(join, "policy")),
            count,
            condition^,
            doc.string(doc.get(join, "partial")),
        )

    node.is_boundary = _optional(doc, obj, "interrupt") >= 0
    return node^


def _read_metadata(
    doc: JsonDocument, obj: Int, owner: String
) raises -> Optional[Dict[String, String]]:
    """A node's or a branch's `metadata`: an object of strings, or none when it is null or
    absent."""
    var found = _optional(doc, obj, "metadata")
    if found < 0:
        return None
    if doc.kind(found) != JSON_OBJECT:
        raise Error("the metadata of " + owner + " isn't an object")
    var entries = Dict[String, String]()
    for i in range(doc.len(found)):
        var key = doc.key(found, i)
        try:
            entries[key] = doc.string(doc.item(found, i))
        except:
            raise Error(
                "the metadata of " + owner + " has '" + key + "' not a string"
            )
    return entries^


def _write_metadata(metadata: Optional[Dict[String, String]], mut out: String):
    out += ',"metadata":'
    out += _metadata_to_json(metadata.value()) if metadata else "null"


def _optional(doc: JsonDocument, obj: Int, key: String) raises -> Int:
    """A member that may be absent or null: its node, or -1."""
    var found = doc.find(obj, key)
    if found < 0 or doc.kind(found) == JSON_NULL:
        return -1
    return found


def definition_to_json(definition: GraphDefinition) raises -> String:
    """The definition as compact JSON, as Rust's `to_definition` serializes it: at each level its
    `identity` when it has one, nodes, then edges, each member written even when null, and a
    node's `kind`, then its `branches` or child `graph`, then a group's `join`, before an
    `interrupt`. A node's and a branch's `metadata` has its keys sorted, as Rust's `BTreeMap`
    writes it. An interrupt's `timeout_ms` is null, since a definition here doesn't keep it. A
    level with a wait is refused: writing one isn't supported yet.
    """
    var out = String()
    _write_level(definition, 0, out)
    return out^


def _write_level(
    definition: GraphDefinition, index: Int, mut out: String
) raises:
    ref level = definition.levels[index]
    out += '{"schema_version":' + json_string(level.schema_version)
    if level.identity:
        ref identity = level.identity.value()
        out += ',"identity":{"id":' + json_string(identity.id) + ',"version":'
        out += json_string(
            identity.version.value()
        ) if identity.version else "null"
        out += "}"
    out += ',"entry_point":' + json_string(level.entry_point)
    out += ',"nodes":['
    for i in range(len(level.nodes)):
        ref node = level.nodes[i]
        if (
            node.kind != KIND_PLAIN
            and node.kind != KIND_PARALLEL_GROUP
            and node.kind != KIND_SUBGRAPH
            and node.kind != KIND_MAP
        ):
            raise Error(
                "node '"
                + node.name
                + "' is a "
                + node.kind
                + ", which can't be written yet"
            )
        if i > 0:
            out += ","
        out += '{"name":' + json_string(node.name)
        _write_metadata(node.metadata, out)
        if node.kind == KIND_PARALLEL_GROUP:
            out += ',"kind":"parallel_group","branches":['
            for b in range(len(node.branches)):
                if b > 0:
                    out += ","
                out += '{"name":' + json_string(node.branches[b])
                if b < len(node.branch_metadata):
                    _write_metadata(node.branch_metadata[b], out)
                else:
                    out += ',"metadata":null'
                out += "}"
            out += "]"
        if node.kind == KIND_SUBGRAPH:
            out += ',"kind":"subgraph","graph":'
            _write_level(definition, node.child, out)
        if node.kind == KIND_MAP:
            out += ',"kind":"map","graph":'
            _write_level(definition, node.child, out)
        if node.join:
            ref join = node.join.value()
            out += ',"join":{"policy":' + json_string(join.policy)
            out += ',"count":'
            out += String(join.count.value()) if join.count else "null"
            out += ',"condition":'
            out += json_string(
                join.condition.value()
            ) if join.condition else "null"
            out += ',"partial":' + json_string(join.partial) + "}"
        if node.is_boundary:
            out += ',"interrupt":{"timeout_ms":null}'
        out += "}"
    out += '],"edges":['
    for i in range(len(level.edges)):
        ref edge = level.edges[i]
        if i > 0:
            out += ","
        out += '{"from":' + json_string(edge.from_)
        out += ',"to":' + json_string(edge.to)
        out += ',"guarded":' + ("true" if edge.guarded else "false")
        out += ',"condition":'
        out += json_string(edge.condition.value()) if edge.condition else "null"
        out += "}"
    out += "]}"
