"""Compile-time graph validation (STRATA-SPEC-004), as the Rust and .NET engines do it.

A port of Rust's `strata-core/src/validate.rs` at Strata v1.0.0: the same checks, in the same
order, with the same codes, nodes and messages, so all three engines and the `strata` CLI give one
verdict on one definition. The shared fixtures in `schema/fixtures/graph-validation/` pin it.

Every level is checked in this order: its entry point (a level whose entry point is missing
reports only that), its names, its dangling edges, its orphans, its unguarded cycles, its nodes
with no path to an end, then its groups and maps, then (inside a map's template) its waits and
boundaries, then each child, in node order. A child's nodes are named by their path
(`Remediate/Abort`), and a map's template's with a `*` for the item (`Fan/*/Read`).
"""

from strata.definition import (
    GraphDefinition,
    GraphLevel,
    JOIN_QUORUM,
    GraphJoinDefinition,
    KIND_MAP,
    KIND_PARALLEL_GROUP,
    KIND_WAIT,
)

comptime ERR_MISSING_ENTRY = "STRATA_ERR_MISSING_ENTRY"
comptime ERR_ORPHAN = "STRATA_ERR_ORPHAN"
comptime ERR_UNGUARDED_CYCLE = "STRATA_ERR_UNGUARDED_CYCLE"
comptime ERR_DANGLING_EDGE = "STRATA_ERR_DANGLING_EDGE"
comptime ERR_EMPTY_GROUP = "STRATA_ERR_EMPTY_GROUP"
comptime ERR_DUPLICATE_BRANCH = "STRATA_ERR_DUPLICATE_BRANCH"
comptime ERR_INVALID_QUORUM = "STRATA_ERR_INVALID_QUORUM"
comptime ERR_WAIT_IN_MAP = "STRATA_ERR_WAIT_IN_MAP"
comptime ERR_BOUNDARY_IN_MAP = "STRATA_ERR_BOUNDARY_IN_MAP"
comptime ERR_NO_TERMINAL = "STRATA_ERR_NO_TERMINAL"
comptime ERR_INVALID_NAME = "STRATA_ERR_INVALID_NAME"

# What a name with `/` in it is told: `/` separates the names in a node's path, so `G/b` could be
# a node or branch `b` of group `G`.
comptime _SLASH = "'/' separates the names in a node's path"

# What a blank name is told: each name in a node's path is a segment of STRATA-SPEC-005's key
# grammar, which can't be empty, and a name of only whitespace names nothing anyone can read.
comptime _BLANK = (
    "a name in a node's path needs a character other than whitespace"
)


@fieldwise_init
struct ValidationError(Copyable, Movable, Writable):
    var code: String
    """One of the `ERR_*` codes."""
    var node: String
    """The node the error is about, by its path."""
    var related_node: Optional[String]
    """The other end of an edge or a cycle, or a group's branch."""
    var message: String

    def write_to[W: Writer](self, mut writer: W):
        writer.write("[", self.code, "] ", self.message)


def validate(definition: GraphDefinition) -> List[ValidationError]:
    """Every error in `definition`, at every level, in the order the module docs give. Empty when
    the graph is valid."""
    var errors = List[ValidationError]()
    _validate_level(definition, 0, String(), False, errors)
    return errors^


def compile_message(errors: List[ValidationError]) -> String:
    """What a refused compile says, as .NET's `GraphCompilationException` does: a first line, then
    one `[CODE] message` line per error."""
    var text = String("Graph compilation failed:")
    for error in errors:
        text += "\n" + String(error)
    return text^


def _check(definition: GraphDefinition) raises:
    """Raises with `compile_message` if `definition` has any error."""
    var errors = validate(definition)
    if len(errors) > 0:
        raise Error(compile_message(errors))


@fieldwise_init
struct _Edge(Copyable, Movable):
    """An edge between two real nodes, by node id."""

    var to: Int
    var guarded: Bool
    var route: Bool
    """One of the routes a node takes only on a reject, a timeout or a failure, not when it
    finishes."""


def _is_route(condition: Optional[String]) -> Bool:
    """The `condition` of the synthetic edges the engines export for a reject route, a timeout
    route and a recovery-policy fallback. A node finishes by its other edges, so one whose only
    edges are these ends the run when it finishes."""
    if not condition:
        return False
    var c = condition.value()
    return c == "on_reject" or c == "on_timeout" or c == "on_failure"


def _validate_level(
    definition: GraphDefinition,
    level_index: Int,
    prefix: String,
    in_map: Bool,
    mut errors: List[ValidationError],
):
    ref level = definition.levels[level_index]

    # Node ids by name. A name used twice is one node, as Rust's name-keyed maps make it.
    var ids = Dict[String, Int]()
    var count = 0
    for node in level.nodes:
        if node.name not in ids:
            ids[node.name] = count
            count += 1

    if level.entry_point not in ids:
        var entry = prefix + level.entry_point
        errors.append(
            ValidationError(
                ERR_MISSING_ENTRY,
                entry,
                Optional[String](),
                "Entry point node '"
                + entry
                + "' does not exist in the graph definition.",
            )
        )
        return

    _add_name_errors(level, prefix, errors)
    _add_dangling_edge_errors(level, ids, prefix, errors)

    # Only edges between two real nodes are followed below, so an edge that dangles is reported
    # once, above, and can't make a name that isn't a node look reachable or part of a cycle.
    var adjacency = List[List[_Edge]]()
    for _ in range(count):
        adjacency.append(List[_Edge]())
    for edge in level.edges:
        if edge.from_ not in ids or edge.to not in ids:
            continue
        adjacency[_id(ids, edge.from_)].append(
            _Edge(_id(ids, edge.to), edge.guarded, _is_route(edge.condition))
        )

    var entry_id = _id(ids, level.entry_point)
    var reachable = _add_orphan_errors(
        level, ids, adjacency, entry_id, prefix, errors
    )
    _add_unguarded_cycle_errors(level, ids, adjacency, prefix, errors)
    _add_no_terminal_errors(level, ids, adjacency, reachable, prefix, errors)
    _add_group_errors(level, prefix, errors)
    if in_map:
        _add_wait_in_map_errors(level, prefix, errors)
        _add_boundary_in_map_errors(level, prefix, errors)

    for node in level.nodes:
        if node.child >= 0:
            var is_map = node.kind == KIND_MAP
            var item = "/*" if is_map else ""
            _validate_level(
                definition,
                node.child,
                prefix + node.name + item + "/",
                in_map or is_map,
                errors,
            )


def _id(ids: Dict[String, Int], name: String) -> Int:
    try:
        return ids[name]
    except:
        return -1


def _is_unicode_whitespace(c: Int) -> Bool:
    """Unicode's `White_Space`, which Rust's `str::trim` and .NET's `IsNullOrWhiteSpace` use.
    """
    return (
        (c >= 0x09 and c <= 0x0D)
        or c == 0x20
        or c == 0x85
        or c == 0xA0
        or c == 0x1680
        or (c >= 0x2000 and c <= 0x200A)
        or c == 0x2028
        or c == 0x2029
        or c == 0x202F
        or c == 0x205F
        or c == 0x3000
    )


def _invalid_name_reason(name: String) -> Optional[String]:
    """Why `name` can't be a node's or a branch's name: blank (empty or only whitespace), or
    holding `/`. None when it can."""
    var blank = True
    for cp in name.codepoints():
        if not _is_unicode_whitespace(Int(cp.to_u32())):
            blank = False
            break
    if blank:
        return Optional[String]("is blank; " + _BLANK)
    if "/" in name:
        return Optional[String]("contains '/'; " + _SLASH)
    return Optional[String]()


def _add_name_errors(
    level: GraphLevel, prefix: String, mut errors: List[ValidationError]
):
    """Every node of a level whose name is blank or contains `/`, in node order.
    """
    for node in level.nodes:
        var why = _invalid_name_reason(node.name)
        if not why:
            continue
        var at = String()
        if prefix.endswith("/"):
            at = (
                " in '"
                + String(prefix[byte = 0 : prefix.byte_length() - 1])
                + "'"
            )
        errors.append(
            ValidationError(
                ERR_INVALID_NAME,
                prefix + node.name,
                Optional[String](),
                "Node name '" + node.name + "'" + at + " " + why.value() + ".",
            )
        )


def _add_dangling_edge_errors(
    level: GraphLevel,
    ids: Dict[String, Int],
    prefix: String,
    mut errors: List[ValidationError],
):
    """One error per edge with an end that isn't a node, in edge order. `node` is the edge's
    `from` and `related_node` its `to`, as for a cycle."""
    for edge in level.edges:
        var from_exists = edge.from_ in ids
        var to_exists = edge.to in ids
        if from_exists and to_exists:
            continue
        var from_ = prefix + edge.from_
        var to = prefix + edge.to
        var head = "Edge '" + from_ + "' -> '" + to + "' "
        var message: String
        if from_exists:
            message = (
                head
                + "points at '"
                + to
                + "', which is not a node in the graph."
            )
        elif to_exists:
            message = (
                head
                + "starts at '"
                + from_
                + "', which is not a node in the graph."
            )
        else:
            message = (
                head
                + "connects '"
                + from_
                + "' and '"
                + to
                + "', neither of which is a node in the graph."
            )
        errors.append(
            ValidationError(
                ERR_DANGLING_EDGE, from_, Optional[String](to), message^
            )
        )


def _add_orphan_errors(
    level: GraphLevel,
    ids: Dict[String, Int],
    adjacency: List[List[_Edge]],
    entry_id: Int,
    prefix: String,
    mut errors: List[ValidationError],
) -> List[Bool]:
    """One error per node the entry point can't reach, in node order. Returns, per node id,
    whether it can reach it."""
    var visited = List[Bool]()
    for _ in range(len(adjacency)):
        visited.append(False)
    var stack = List[Int]()
    stack.append(entry_id)
    while len(stack) > 0:
        var node = stack.pop()
        if visited[node]:
            continue
        visited[node] = True
        for edge in adjacency[node]:
            if not visited[edge.to]:
                stack.append(edge.to)

    for node in level.nodes:
        if not visited[_id(ids, node.name)]:
            var name = prefix + node.name
            errors.append(
                ValidationError(
                    ERR_ORPHAN,
                    name,
                    Optional[String](),
                    "Node '"
                    + name
                    + "' is isolated and unreachable from the entry point '"
                    + prefix
                    + level.entry_point
                    + "'.",
                )
            )
    return visited^


def _add_no_terminal_errors(
    level: GraphLevel,
    ids: Dict[String, Int],
    adjacency: List[List[_Edge]],
    reachable: List[Bool],
    prefix: String,
    mut errors: List[ValidationError],
):
    """One error per node reachable from the entry point that has no path to an end, in node
    order. A run ends at a node with no outgoing edge but routes, so those are the ends; a walk
    back from them along every edge finds every node that can reach one. An orphan is already
    reported as one, so not again here."""
    var count = len(adjacency)
    var reverse = List[List[Int]]()
    for _ in range(count):
        reverse.append(List[Int]())
    for source in range(count):
        for edge in adjacency[source]:
            reverse[edge.to].append(source)

    var ends = List[Bool]()
    var stack = List[Int]()
    for id in range(count):
        ends.append(False)
        var only_routes = True
        for edge in adjacency[id]:
            if not edge.route:
                only_routes = False
                break
        if only_routes:
            stack.append(id)
    while len(stack) > 0:
        var node = stack.pop()
        if ends[node]:
            continue
        ends[node] = True
        for source in reverse[node]:
            if not ends[source]:
                stack.append(source)

    for node in level.nodes:
        var id = _id(ids, node.name)
        if reachable[id] and not ends[id]:
            var name = prefix + node.name
            errors.append(
                ValidationError(
                    ERR_NO_TERMINAL,
                    name,
                    Optional[String](),
                    "Node '"
                    + name
                    + "' has no path to an end: every path from it loops back"
                    " without reaching a node with no outgoing edge.",
                )
            )


struct _Tarjan(Movable):
    """Tarjan's strongly-connected-components bookkeeping, per node id."""

    var counter: Int
    var index: List[Int]
    """-1 until a node is visited."""
    var low_link: List[Int]
    var on_stack: List[Bool]
    var stack: List[Int]

    def __init__(out self, count: Int):
        self.counter = 0
        self.index = List[Int]()
        self.low_link = List[Int]()
        self.on_stack = List[Bool]()
        self.stack = List[Int]()
        for _ in range(count):
            self.index.append(-1)
            self.low_link.append(0)
            self.on_stack.append(False)


def _strong_connect(
    node: Int,
    adjacency: List[List[_Edge]],
    names: List[String],
    prefix: String,
    mut t: _Tarjan,
    mut errors: List[ValidationError],
):
    """Tarjan's algorithm over the unguarded edges only: a cycle is unguarded exactly when the
    graph of unguarded edges has one. An edge to a node still on the stack lies on such a cycle,
    and every such cycle has one, so the error is raised when that edge is found.
    """
    t.index[node] = t.counter
    t.low_link[node] = t.counter
    t.counter += 1
    t.stack.append(node)
    t.on_stack[node] = True

    for edge in adjacency[node]:
        if edge.guarded:
            continue
        var neighbor = edge.to
        if t.index[neighbor] < 0:
            _strong_connect(neighbor, adjacency, names, prefix, t, errors)
            t.low_link[node] = min(t.low_link[node], t.low_link[neighbor])
        elif t.on_stack[neighbor]:
            t.low_link[node] = min(t.low_link[node], t.index[neighbor])
            var from_ = prefix + names[node]
            var to = prefix + names[neighbor]
            errors.append(
                ValidationError(
                    ERR_UNGUARDED_CYCLE,
                    from_,
                    Optional[String](to),
                    "Unguarded cycle detected between '"
                    + from_
                    + "' and '"
                    + to
                    + "'. Add a guarded/conditional edge to protect this loop.",
                )
            )

    if t.low_link[node] == t.index[node]:
        while True:
            var member = t.stack.pop()
            t.on_stack[member] = False
            if member == node:
                break


def _add_unguarded_cycle_errors(
    level: GraphLevel,
    ids: Dict[String, Int],
    adjacency: List[List[_Edge]],
    prefix: String,
    mut errors: List[ValidationError],
):
    var names = List[String]()
    for _ in range(len(adjacency)):
        names.append(String())
    for node in level.nodes:
        names[_id(ids, node.name)] = node.name

    var t = _Tarjan(len(adjacency))
    for node in level.nodes:
        var id = _id(ids, node.name)
        if t.index[id] < 0:
            _strong_connect(id, adjacency, names, prefix, t, errors)


def _add_group_errors(
    level: GraphLevel, prefix: String, mut errors: List[ValidationError]
):
    """For each parallel group, in node order: no branches at all, or the branches' bad names
    and repeats (each repeat once, in the order each first repeats), then a quorum it can't meet.
    For each map, a quorum below 1."""
    for node in level.nodes:
        if node.kind == KIND_MAP:
            _add_map_errors(node.name, node.join, prefix, errors)
            continue
        if node.kind != KIND_PARALLEL_GROUP:
            continue
        var group = prefix + node.name
        if len(node.branches) == 0:
            errors.append(
                ValidationError(
                    ERR_EMPTY_GROUP,
                    group,
                    Optional[String](),
                    "Parallel group '" + group + "' has no branches.",
                )
            )
            continue

        var seen = Dict[String, Bool]()
        var reported = Dict[String, Bool]()
        for name in node.branches:
            var first = name not in seen
            seen[name] = True
            if first:
                var why = _invalid_name_reason(name)
                if why:
                    errors.append(
                        ValidationError(
                            ERR_INVALID_NAME,
                            group,
                            Optional[String](name),
                            "Parallel group '"
                            + group
                            + "' has a branch named '"
                            + name
                            + "', which "
                            + why.value()
                            + ".",
                        )
                    )
            elif name not in reported:
                reported[name] = True
                errors.append(
                    ValidationError(
                        ERR_DUPLICATE_BRANCH,
                        group,
                        Optional[String](name),
                        "Parallel group '"
                        + group
                        + "' has more than one branch named '"
                        + name
                        + "'.",
                    )
                )

        # A quorum must be reachable: between 1 and the branch count.
        var branch_count = len(node.branches)
        if node.join and node.join.value().policy == JOIN_QUORUM:
            var ok = False
            var stated = String("none")
            var count = node.join.value().count
            if count:
                var n = count.value()
                ok = n >= 1 and n <= branch_count
                stated = String(n)
            if not ok:
                errors.append(
                    ValidationError(
                        ERR_INVALID_QUORUM,
                        group,
                        Optional[String](),
                        "Parallel group '"
                        + group
                        + "' has a quorum of "
                        + stated
                        + ", which isn't between 1 and its "
                        + String(branch_count)
                        + " branches.",
                    )
                )


def _add_map_errors(
    name: String,
    join: Optional[GraphJoinDefinition],
    prefix: String,
    mut errors: List[ValidationError],
):
    """A map's quorum must be at least 1. Its items are counted when it runs, so there is no upper
    bound here: a quorum above them is a join that can't be met."""
    if not join or join.value().policy != JOIN_QUORUM:
        return
    var stated = String("none")
    var count = join.value().count
    if count:
        var n = count.value()
        if n >= 1:
            return
        stated = String(n)
    var map = prefix + name
    errors.append(
        ValidationError(
            ERR_INVALID_QUORUM,
            map,
            Optional[String](),
            "Map '"
            + map
            + "' has a quorum of "
            + stated
            + ", which isn't at least 1.",
        )
    )


def _add_wait_in_map_errors(
    level: GraphLevel, prefix: String, mut errors: List[ValidationError]
):
    """Every wait node of a level inside a map's template, in node order: a map item can't
    freeze."""
    for node in level.nodes:
        if node.kind == KIND_WAIT:
            var wait = prefix + node.name
            errors.append(
                ValidationError(
                    ERR_WAIT_IN_MAP,
                    wait,
                    Optional[String](),
                    "Wait node '"
                    + wait
                    + "' is inside a map's template; a map item can't wait.",
                )
            )


def _add_boundary_in_map_errors(
    level: GraphLevel, prefix: String, mut errors: List[ValidationError]
):
    """Every interrupt boundary of a level inside a map's template, in node order: a map item
    can't freeze."""
    for node in level.nodes:
        if node.is_boundary:
            var boundary = prefix + node.name
            errors.append(
                ValidationError(
                    ERR_BOUNDARY_IN_MAP,
                    boundary,
                    Optional[String](),
                    "Interrupt boundary '"
                    + boundary
                    + "' is inside a map's template; a map item can't freeze.",
                )
            )
