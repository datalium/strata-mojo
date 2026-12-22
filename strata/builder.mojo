"""Building a graph: `StateGraph[S]`, its nodes, edges, boundaries, groups, subgraphs and maps.

A port of Rust's `StateGraph` (`strata-core/src/graph.rs`), at Strata v1.0.0. `compile()` and
`compile_with(options)` check what was built (`strata.validate`, then the checks Rust's `compile`
makes after it) and return a `CompiledGraph` (`strata.graph`), whose doc says, feature by feature,
what each method here does to a run.
"""

from std.collections import Dict
from std.memory import Pointer
from std.sys import size_of

from strata._map import _MapBox, _describe_map, _release_map, _run_map
from strata._subgraph import (
    Subgraph,
    _SubgraphBox,
    _adopt_subgraph,
    _check_subgraph,
    _describe_subgraph,
    _release_subgraph,
    _run_subgraph,
)
from strata._threads import _malloc
from strata.context import NodeContext
from strata.definition import (
    BOUNDARY_GRAPH_SCHEMA_VERSION,
    COMPOSITE_GRAPH_SCHEMA_VERSION,
    FAILURE_CONDITION,
    JOIN_GRAPH_SCHEMA_VERSION,
    KIND_MAP,
    KIND_PLAIN,
    KIND_SUBGRAPH,
    MAP_GRAPH_SCHEMA_VERSION,
    REJECT_CONDITION,
    GraphDefinition,
    GraphEdgeDefinition,
)
from strata.graph import CompiledGraph
from strata.map import _MapNode, MapOptions
from strata.options import CompileOptions
from strata.parallel import (
    BranchOutcomes,
    ParallelBranches,
    _ParallelGroup,
    ParallelGroupOptions,
)
from strata.recovery import NodeError, RecoveryPolicy
from strata.streaming import StreamContext
from strata.validate import _check


struct StateGraph[S: Copyable & Deinitable](Movable):
    """A graph being built. `S` is the state every node takes and returns."""

    comptime Handler = def(var Self.S) thin raises -> Self.S
    comptime ContextHandler = def(var Self.S, NodeContext) thin raises -> Self.S
    comptime FallibleHandler = def(var Self.S) thin raises NodeError -> Self.S
    comptime FallibleContextHandler = def(
        var Self.S, NodeContext
    ) thin raises NodeError -> Self.S
    comptime Condition = def(Self.S) thin -> Bool
    comptime Reducer = def(Self.S, var List[Self.S]) thin -> Self.S
    comptime StreamingHandler = def(
        var Self.S, StreamContext
    ) thin raises -> Self.S

    var _definition: GraphDefinition
    var _handlers: Dict[String, Self.Handler]
    var _context_handlers: Dict[String, Self.ContextHandler]
    var _fallible_handlers: Dict[String, Self.FallibleHandler]
    var _fallible_context_handlers: Dict[String, Self.FallibleContextHandler]
    var _groups: Dict[String, _ParallelGroup[Self.S]]
    var _conditions: List[Optional[Self.Condition]]
    """One per edge, in the definition's edge order: None for a plain edge."""
    var _boundaries: List[String]
    var _reject_routes: Dict[String, String]
    """Each boundary's reject route, by boundary name."""
    var _policies: Dict[String, RecoveryPolicy]
    """Each recovery policy, by the name it was set for."""
    var _timeouts: Dict[String, Int]
    """Each node timeout in milliseconds, by the name it was set for."""
    var _subgraphs: Dict[String, Subgraph[Self.S]]
    """Each subgraph node's child graph and mappers, by node name."""
    var _maps: Dict[String, _MapNode[Self.S]]
    """Each map's child graph, item functions, reducer and options, by node name."""
    var _node_metadata: Dict[String, Dict[String, String]]
    """Each node's metadata, by the name it was set for."""
    var _streaming_handlers: Dict[String, Self.StreamingHandler]
    var _streaming_children: Dict[String, Bool]
    """The subgraph nodes and maps whose child graph needs a run that streams, by node name."""

    def __init__(out self):
        self._definition = GraphDefinition()
        self._handlers = Dict[String, Self.Handler]()
        self._context_handlers = Dict[String, Self.ContextHandler]()
        self._fallible_handlers = Dict[String, Self.FallibleHandler]()
        self._fallible_context_handlers = Dict[
            String, Self.FallibleContextHandler
        ]()
        self._groups = Dict[String, _ParallelGroup[Self.S]]()
        self._conditions = List[Optional[Self.Condition]]()
        self._boundaries = List[String]()
        self._reject_routes = Dict[String, String]()
        self._policies = Dict[String, RecoveryPolicy]()
        self._timeouts = Dict[String, Int]()
        self._subgraphs = Dict[String, Subgraph[Self.S]]()
        self._maps = Dict[String, _MapNode[Self.S]]()
        self._node_metadata = Dict[String, Dict[String, String]]()
        self._streaming_handlers = Dict[String, Self.StreamingHandler]()
        self._streaming_children = Dict[String, Bool]()

    def add_node(mut self, name: String, handler: Self.Handler):
        """Adds a node. The first node added is the entry point, unless `set_entry_point` names
        another. Adding a name again replaces its handler, or the group it was, and keeps its
        place.
        """
        self._definition.add_node(name)
        self._forget(name)
        self._handlers[name] = handler

    def add_node(mut self, name: String, handler: Self.ContextHandler):
        """`add_node`, with a handler that also takes the node's `NodeContext` (`strata.context`):
        the thread, the node's name, and the decision of the boundary last answered. Placed and
        replaced as `add_node` places and replaces a node.
        """
        self._definition.add_node(name)
        self._forget(name)
        self._context_handlers[name] = handler

    def add_streaming_node(
        mut self, name: String, handler: Self.StreamingHandler
    ):
        """Adds a streaming node, as Rust's `add_streaming_node`: like `add_node`, but its handler
        also gets the node's `StreamContext` (`strata.streaming`) to write tokens through while it
        runs. It runs only under `run_streaming` or `resume_streaming`: a plain run fails at it
        before it starts (`node '<name>' is a streaming node but this run has no StreamContext —
        use run_streaming instead of run`). Placed and replaced as `add_node` places and replaces a
        node.
        """
        self._definition.add_node(name)
        self._forget(name)
        self._streaming_handlers[name] = handler

    def add_fallible_node(
        mut self, name: String, handler: Self.FallibleHandler
    ):
        """Adds a fallible node: its handler raises a `NodeError` (`strata.recovery`), transient
        or fatal, and the node's `RecoveryPolicy` (`set_recovery_policy`) says what happens then.
        With no policy, the first failure fails the run, as a plain node's does. Each attempt
        gets its own copy of the state the node started with. Placed and replaced as `add_node`
        places and replaces a node.
        """
        self._definition.add_node(name)
        self._forget(name)
        self._fallible_handlers[name] = handler

    def add_fallible_node(
        mut self, name: String, handler: Self.FallibleContextHandler
    ):
        """`add_fallible_node`, with a handler that also takes the node's `NodeContext`: its
        `attempt()` counts the retries, and in a fallback `last_failure()` says why the node
        before it failed."""
        self._definition.add_node(name)
        self._forget(name)
        self._fallible_context_handlers[name] = handler

    def set_recovery_policy(mut self, node: String, var policy: RecoveryPolicy):
        """Sets what happens when `node` fails (`strata.recovery.RecoveryPolicy`): retries, a
        backoff between them, and a fallback. Setting it again replaces it. `compile()` refuses a
        policy on a name that isn't a fallible node (one added with `add_fallible_node`, or a
        parallel group), a fallback that names a node that doesn't exist, and a backoff whose
        max is below its initial delay. The fallback route is a guarded `on_failure` edge in
        `to_definition()`, so a node reached only through it isn't an orphan."""
        self._policies[node] = policy^

    def set_timeout(mut self, node: String, timeout_ms: Int):
        """Limits each attempt of `node` to `timeout_ms` milliseconds, as Rust's `set_timeout`
        (`design/17-Async-Execution.md`). An attempt that runs over is a transient failure,
        `node '<name>' timed out after <n> ms`: a fallible node's recovery policy retries it (each
        retry gets the whole timeout again) or falls back, and any other node fails the run, with
        a `failed` checkpoint. The engine stops waiting for it: a thread can't be stopped, so the
        handler runs on, its result dropped, and its `NodeContext.cancellation()` is cancelled
        so it can stop. On a parallel group the timeout covers the whole group. Setting it again
        replaces it, and adding the node again keeps it. `compile()` refuses a timeout on a name
        that isn't a node, and one below 1 ms. A node with a timeout runs each attempt on a thread
        of its own, so its handler must be safe to run off the caller's thread.
        """
        self._timeouts[node] = timeout_ms

    def set_node_metadata(
        mut self, node: String, var metadata: Dict[String, String]
    ):
        """Describes `node` in the exported definition, as Rust's `set_node_metadata`
        (`design/22-Graph-Structure-In-Definitions.md`): string keys and values, such as the
        agent a node runs or its model policy, for a console or a CI diff to read. The engine
        never reads it. Works for every kind of node, a parallel group, a subgraph and a map
        included (a group's branches take theirs from `ParallelBranches.set_metadata`).

        Setting it again replaces it, and adding the node again keeps it. `compile()` refuses
        metadata for a name that isn't a node, an empty key, and a key starting `strata.` (kept
        for the engine, as for run metadata). Keys are exported sorted, so the same graph exports
        the same bytes every time.
        """
        self._node_metadata[node] = metadata^

    def _forget(mut self, name: String):
        """Drops whatever `name` was, a node or a group, before it is added again. Its timeout,
        policy and metadata stay.
        """
        try:
            _ = self._handlers.pop(name)
        except:
            pass
        try:
            _ = self._context_handlers.pop(name)
        except:
            pass
        try:
            _ = self._fallible_handlers.pop(name)
        except:
            pass
        try:
            _ = self._fallible_context_handlers.pop(name)
        except:
            pass
        try:
            _ = self._groups.pop(name)
        except:
            pass
        try:
            _ = self._subgraphs.pop(name)
        except:
            pass
        try:
            _ = self._maps.pop(name)
        except:
            pass
        try:
            _ = self._streaming_handlers.pop(name)
        except:
            pass
        try:
            _ = self._streaming_children.pop(name)
        except:
            pass

    def add_parallel_group(
        mut self,
        name: String,
        var branches: ParallelBranches[Self.S],
        reducer: Self.Reducer,
    ):
        """Adds a parallel group: a node that runs every branch at once, each on its own copy of
        the state it was given, then returns what `reducer` makes of that state and the branches'
        states, in declaration order. A branch that raises fails the group. Placed and replaced
        as `add_node` places and replaces a node.
        """
        self.add_parallel_group_with(
            name, branches^, reducer, ParallelGroupOptions[Self.S]()
        )

    def add_parallel_group_with(
        mut self,
        name: String,
        var branches: ParallelBranches[Self.S],
        reducer: Self.Reducer,
        var options: ParallelGroupOptions[Self.S],
    ):
        """`add_parallel_group`, run as `options` say (`strata.parallel`,
        `design/26-Parallel-Group-Controls-And-Joins.md`): a concurrency limit, a timeout per
        branch, a join, and what a join that can't be met does. `reducer` gets the deciding
        branches' states when the join was met, else every succeeded branch's, in declaration
        order."""
        var names = branches.names.copy()
        self._add_group(
            name, names, _ParallelGroup[Self.S](branches^, options^, reducer)
        )

    def add_parallel_group_with_outcomes(
        mut self,
        name: String,
        var branches: ParallelBranches[Self.S],
        reducer: _ParallelGroup[Self.S].OutcomesReducer,
        var options: ParallelGroupOptions[Self.S],
    ):
        """`add_parallel_group_with`, with a reducer that gets every branch's outcome (its
        status, its state or its error) in declaration order, and how the join went
        (`BranchOutcomes`)."""
        var names = branches.names.copy()
        self._add_group(
            name, names, _ParallelGroup[Self.S](branches^, options^, reducer)
        )

    def _add_group(
        mut self,
        name: String,
        names: List[String],
        var group: _ParallelGroup[Self.S],
    ):
        self._definition.add_parallel_group(
            name, names, group.branches.metadata_list()
        )
        ref options = group.options
        if options.exports_join():
            self._definition.set_join(
                name,
                options.join.kind,
                options.join.count,
                options.join.description,
                options.partial,
            )
        self._forget(name)
        self._groups[name] = group^

    def add_subgraph[
        T: Copyable & Deinitable & Defaultable
    ](
        mut self,
        name: String,
        child: CompiledGraph[T],
        input: def(Self.S) thin -> T,
        output: def(Self.S, var T) thin -> Self.S,
    ):
        """Adds a subgraph node (`design/15-Subgraph-Composition.md`), as Rust's `add_subgraph`:
        a node that runs `child`, a compiled graph whose state `T` is a type of its own, inside
        this graph's run. `input` makes the child's first state from the state the node is given,
        and `output` folds the child's final state back into that state. To the rest of the graph
        it is one fallible node: its edges, boundary, timeout and recovery policy are a node's.

        A child failure fails the node, `subgraph '<name>' failed at '<child node>' after <n>
        attempt(s): <message>`, transient when the child's own recovery ran out on a transient
        failure and fatal otherwise (`subgraph '<name>': <message>` for a failure that isn't a
        node's, such as a routing gap). A child that freezes at a boundary of its own freezes the
        whole run at this node, nesting its checkpoint (`design/16-Nested-Interrupts.md`).

        `child` is copied, so one compiled graph can back several nodes. Its state is written to
        and read from JSON, as a thread's is, so `T` must be one `strata.state` can write and
        read. Placed and replaced as `add_node` places and replaces a node.
        """
        self._definition.add_subgraph(name)
        self._forget(name)
        if child.needs_stream():
            self._streaming_children[name] = True
        var address = _malloc(size_of[_SubgraphBox[Self.S, T]]())
        Pointer[_SubgraphBox[Self.S, T], MutAnyOrigin](
            unsafe_from_address=address
        ).unsafe_write(_SubgraphBox[Self.S, T](child.copy(), input, output))
        self._subgraphs[name] = Subgraph[Self.S](
            address,
            _run_subgraph[Self.S, T],
            _check_subgraph[Self.S, T],
            _adopt_subgraph[Self.S, T],
            _describe_subgraph[Self.S, T],
            _release_subgraph[Self.S, T],
        )

    def add_map[
        I: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
    ](
        mut self,
        name: String,
        items: def(Self.S) thin -> List[I],
        key: def(I) thin -> String,
        child: CompiledGraph[T],
        input: def(Self.S, var I) thin -> T,
        reducer: def(Self.S, var List[T]) thin -> Self.S,
    ):
        """Adds a map (`strata.map`, `design/27-Map-Fan-Out.md`), as Rust's `add_map`: a node
        that runs `child` once per item `items` reads from the state it is given, each item named
        by `key` and started from what `input` makes of that state and the item, at most
        `MapOptions.DEFAULT_MAX_CONCURRENCY` at once. `reducer` gets that state and the children's
        final states, in list order. To the rest of the graph it is one fallible node: its edges,
        boundary, timeout and recovery policy are a node's, and it is one hop.

        `child` is copied, so one compiled graph can back several nodes. Its state is written to
        JSON when an item fails or stops, as a thread's is, so `T` must be one `strata.state` can
        write and read. Its handlers run on threads, beside the other items'. Placed and replaced
        as `add_node` places and replaces a node."""
        self.add_map_with(
            name, items, key, child, input, reducer, MapOptions[T]()
        )

    def add_map_with[
        I: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
    ](
        mut self,
        name: String,
        items: def(Self.S) thin -> List[I],
        key: def(I) thin -> String,
        child: CompiledGraph[T],
        input: def(Self.S, var I) thin -> T,
        reducer: def(Self.S, var List[T]) thin -> Self.S,
        var options: MapOptions[T],
    ):
        """`add_map`, run as `options` say: a concurrency limit, a timeout per item, a join, what
        a join that can't be met does, and the most items it takes. `reducer` gets the deciding
        items' states when the join was met, else every succeeded item's, in list order.
        """
        var box = _MapBox[Self.S, I, T](
            child.copy(), items, key, input, options^
        )
        box.reducer = reducer
        self._add_map(name, box^)

    def add_map_with_outcomes[
        I: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
    ](
        mut self,
        name: String,
        items: def(Self.S) thin -> List[I],
        key: def(I) thin -> String,
        child: CompiledGraph[T],
        input: def(Self.S, var I) thin -> T,
        reducer: def(Self.S, var BranchOutcomes[T]) thin -> Self.S,
        var options: MapOptions[T],
    ):
        """`add_map_with`, with a reducer that gets every item's outcome (its key as its name,
        its status, its state or its error) in list order, and how the join went
        (`strata.parallel.BranchOutcomes`)."""
        var box = _MapBox[Self.S, I, T](
            child.copy(), items, key, input, options^
        )
        box.outcomes_reducer = reducer
        self._add_map(name, box^)

    def _add_map[
        I: Copyable & Deinitable, T: Copyable & Deinitable & Defaultable
    ](mut self, name: String, var box: _MapBox[Self.S, I, T]):
        self._definition.add_map(name)
        ref options = box.options
        if options.exports_join():
            self._definition.set_join(
                name,
                options.join.kind,
                options.join.count,
                options.join.description,
                options.partial,
            )
        var template = box.child.to_definition()
        var limit = options.max_concurrency
        var timeout = options.item_timeout_ms
        var most = options.max_items
        var streams = box.child.needs_stream()
        self._forget(name)
        if streams:
            self._streaming_children[name] = True
        var address = _malloc(size_of[_MapBox[Self.S, I, T]]())
        Pointer[_MapBox[Self.S, I, T], MutAnyOrigin](
            unsafe_from_address=address
        ).unsafe_write(box^)
        self._maps[name] = _MapNode[Self.S](
            address,
            _run_map[Self.S, I, T],
            _describe_map[Self.S, I, T],
            _release_map[Self.S, I, T],
            limit,
            timeout,
            most,
            _boundary_in(template, 0, String()),
        )

    def add_edge(mut self, from_: String, to: String):
        """An edge always taken once `from_` finishes. Only conditional edges may close a loop.
        """
        self._definition.add_edge(from_, to)
        self._conditions.append(Optional[Self.Condition]())

    def add_conditional_edge(
        mut self, from_: String, to: String, condition: Self.Condition
    ):
        """An edge taken only when `condition` holds for the state `from_` just returned. A loop
        through it is allowed, since the condition is what ends it."""
        self._definition.add_guarded_edge(from_, to)
        self._conditions.append(Optional[Self.Condition](condition))

    def set_entry_point(mut self, name: String):
        self._definition.set_entry_point(name)

    def add_interrupt_boundary(mut self, name: String):
        """Makes `name` an interrupt boundary: once it finishes, a run freezes, saves an
        `interrupted` checkpoint and returns, until `resume` continues it. A name that isn't (yet)
        a node is accepted, and never triggers. Marking a boundary with a reject route again with
        this removes the route."""
        _ = self._reject_routes.pop(name, String())
        self._mark_boundary(name)

    def add_interrupt_boundary_with_reject(
        mut self, name: String, on_reject: String
    ):
        """`add_interrupt_boundary`, with a reject route: a resume that answers this boundary
        with `is_approved` false continues at `on_reject` instead of the next node fixed when it
        froze. Only a resume of the boundary's own interrupted checkpoint takes the route, never a
        failed or cancelled one's. `compile()` refuses a route to a node that doesn't exist, and
        one on a name that isn't a node, as a dangling edge. Marking the name again replaces its
        route."""
        self._reject_routes[name] = on_reject
        self._mark_boundary(name)

    def _mark_boundary(mut self, name: String):
        for boundary in self._boundaries:
            if boundary == name:
                return
        self._boundaries.append(name)

    def _routing_definition(self) -> GraphDefinition:
        """The nodes, boundaries marked, and the ordinary edges: what a run routes over. A level
        with a boundary is `schema_version` '1.6.0', one with a map and no boundary '1.3.0', one
        with a group's join and neither '1.2.0', and one with a group or a subgraph and none of
        those '1.1.0', as Rust's `graph_version_of` says.
        """
        var definition = self._definition.copy()
        ref top = definition.levels[0]
        for ref node in top.nodes:
            node.metadata = self._node_metadata.get(node.name)
        for node in top.nodes:
            if node.kind != KIND_PLAIN:
                top.schema_version = COMPOSITE_GRAPH_SCHEMA_VERSION
        for node in top.nodes:
            if node.join:
                top.schema_version = JOIN_GRAPH_SCHEMA_VERSION
        for node in top.nodes:
            if node.kind == KIND_MAP:
                top.schema_version = MAP_GRAPH_SCHEMA_VERSION
        for ref node in top.nodes:
            for boundary in self._boundaries:
                if node.name == boundary:
                    node.is_boundary = True
                    top.schema_version = BOUNDARY_GRAPH_SCHEMA_VERSION
        var composites = List[String]()
        for node in definition.levels[0].nodes:
            if node.name in self._subgraphs or node.name in self._maps:
                composites.append(node.name)
        for name in composites:
            var subgraph = self._subgraphs.get(name)
            if subgraph:
                definition.attach_child(name, subgraph.value().definition())
            else:
                var fan = self._maps.get(name)
                definition.attach_child(name, fan.value().definition())
        return definition^

    def to_definition(self) -> GraphDefinition:
        """The graph as Strata's wire format describes it, as Rust's `to_definition` exports it:
        its boundaries marked, then after the ordinary edges one guarded `on_failure` edge per
        recovery policy with a fallback, in node declaration order, then one guarded `on_reject`
        edge per reject route, in node declaration order, then, for a route on a name that isn't
        a node, in byte order. It isn't checked: `compile()` does that."""
        var definition = self._routing_definition()
        ref top = definition.levels[0]
        for node in top.nodes:
            if node.name not in self._policies:
                continue
            var fallback = self._policies.get(
                node.name, RecoveryPolicy()
            ).fallback
            if fallback:
                top.edges.append(
                    GraphEdgeDefinition(
                        node.name,
                        fallback.value(),
                        True,
                        String(FAILURE_CONDITION),
                    )
                )
        var sources = List[String]()
        var strays = List[String]()
        for node in top.nodes:
            if node.name in self._reject_routes:
                sources.append(node.name)
        for entry in self._reject_routes.items():
            var found = False
            for node in top.nodes:
                if node.name == entry.key:
                    found = True
            if not found:
                strays.append(entry.key)
        sort(strays)
        for stray in strays:
            sources.append(stray)
        for source in sources:
            top.edges.append(
                GraphEdgeDefinition(
                    source,
                    self._reject_routes.get(source, String()),
                    True,
                    String(REJECT_CONDITION),
                )
            )
        return definition^

    def compile(self) raises -> CompiledGraph[Self.S]:
        """Checks the graph and returns it ready to run. Raises with every structural error
        found, as `strata.validate.check` does."""
        return self.compile_with(CompileOptions())

    def compile_with(
        self, options: CompileOptions
    ) raises -> CompiledGraph[Self.S]:
        """`compile` with `options`. A hop limit below 1 is refused, then an identity that doesn't
        fit (`CompileOptions.identity`), then a parallel group with no branches or two of one
        name, then a recovery policy that doesn't fit, then a timeout that doesn't, each in node
        order (a policy or timeout on a name that isn't a node after them, in byte order), as
        Rust checks them.
        """
        if options.max_node_hops and options.max_node_hops.value() < 1:
            raise Error("max_node_hops must be at least 1")
        _ = options.identity()
        for node in self._definition.levels[0].nodes:
            if node.name not in self._groups:
                continue
            ref branches = node.branches
            if len(branches) == 0:
                raise Error(
                    "parallel group '" + node.name + "' has no branches"
                )
            for index in range(len(branches)):
                for earlier in range(index):
                    if branches[earlier] == branches[index]:
                        raise Error(
                            "parallel group '"
                            + node.name
                            + "' has more than one branch named '"
                            + branches[index]
                            + "'"
                        )
            ref options = self._groups[node.name].options
            if options.max_concurrency and options.max_concurrency.value() < 1:
                raise Error(
                    "parallel group '"
                    + node.name
                    + "' has a max_concurrency of "
                    + String(options.max_concurrency.value())
                    + "; it must be at least 1"
                )
            if (
                options.branch_timeout_ms
                and options.branch_timeout_ms.value() < 1
            ):
                var timeout = options.branch_timeout_ms.value()
                raise Error(
                    "parallel group '"
                    + node.name
                    + "' has a branch timeout of "
                    + ("zero" if timeout == 0 else String(timeout) + " ms")
                    + "; it must be greater than zero"
                )
        for node in self._definition.levels[0].nodes:
            if node.name not in self._maps:
                continue
            ref fan = self._maps[node.name]
            if fan.max_concurrency < 1:
                raise Error(
                    "map '"
                    + node.name
                    + "' has a max_concurrency of "
                    + String(fan.max_concurrency)
                    + "; it must be at least 1"
                )
            if fan.item_timeout_ms and fan.item_timeout_ms.value() < 1:
                var timeout = fan.item_timeout_ms.value()
                raise Error(
                    "map '"
                    + node.name
                    + "' has an item timeout of "
                    + ("zero" if timeout == 0 else String(timeout) + " ms")
                    + "; it must be greater than zero"
                )
            if fan.max_items and fan.max_items.value() < 1:
                raise Error(
                    "map '"
                    + node.name
                    + "' has a max_items of "
                    + String(fan.max_items.value())
                    + "; it must be at least 1"
                )
            if fan.boundary:
                raise Error(
                    "map '"
                    + node.name
                    + "' runs a graph with an interrupt boundary at '"
                    + fan.boundary.value()
                    + "'; a map item can't freeze"
                )
        self._check_policies()
        self._check_timeouts()
        self._check_metadata()
        _check(self.to_definition())
        return CompiledGraph[Self.S](self, options)

    def _check_policies(self) raises:
        """Refuses a recovery policy on a name that isn't a fallible node, a fallback that names
        no node, and a backoff whose max is below its initial delay, with Rust's messages.
        """
        var names = List[String]()
        var strays = List[String]()
        for node in self._definition.levels[0].nodes:
            if node.name in self._policies:
                names.append(node.name)
        for entry in self._policies.items():
            if not self._is_node(entry.key):
                strays.append(entry.key)
        sort(strays)
        for stray in strays:
            names.append(stray)
        for name in names:
            var policy = self._policies.get(name, RecoveryPolicy())
            if not self._is_fallible(name):
                raise Error(
                    "recovery policy set for '"
                    + name
                    + "', which is not a fallible node"
                )
            if policy.fallback and not self._is_node(policy.fallback.value()):
                raise Error(
                    "recovery policy for '"
                    + name
                    + "' falls back to '"
                    + policy.fallback.value()
                    + "', which does not exist"
                )
            if policy.backoff:
                ref backoff = policy.backoff.value()
                if backoff.max_ms < backoff.initial_ms:
                    raise Error(
                        "recovery policy for '"
                        + name
                        + "' has a backoff whose max ("
                        + String(backoff.max_ms)
                        + " ms) is below its initial delay ("
                        + String(backoff.initial_ms)
                        + " ms)"
                    )

    def _check_timeouts(self) raises:
        """Refuses a timeout on a name that isn't a node, and one below 1 ms, with Rust's
        messages: in node order, then the names that aren't nodes, in byte order.
        """
        var names = List[String]()
        var strays = List[String]()
        for node in self._definition.levels[0].nodes:
            if node.name in self._timeouts:
                names.append(node.name)
        for entry in self._timeouts.items():
            if not self._is_node(entry.key):
                strays.append(entry.key)
        sort(strays)
        for stray in strays:
            names.append(stray)
        for name in names:
            if not self._is_node(name):
                raise Error(
                    "timeout set for '" + name + "', which does not exist"
                )
            if self._timeouts.get(name, 0) < 1:
                raise Error(
                    "timeout for '" + name + "' must be greater than zero"
                )

    def _check_metadata(self) raises:
        """`compile()`'s metadata rules, as Rust's `check_metadata`: every node metadata entry
        names a node, every branch metadata entry a branch of its group, and no key is empty or
        starts `strata.`. Nodes are checked in name order, then groups in node order, each
        group's branches in name order, and each entry's keys in byte order.
        """
        var nodes = List[String]()
        for entry in self._node_metadata.items():
            nodes.append(entry.key)
        sort(nodes)
        for name in nodes:
            if not self._is_node(name):
                raise Error(
                    "metadata set for '" + name + "', which does not exist"
                )
            _check_metadata_keys(
                self._node_metadata.get(name, Dict[String, String]()),
                "node '" + name + "'",
            )
        for node in self._definition.levels[0].nodes:
            var group = self._groups.get(node.name)
            if not group:
                continue
            ref branches = group.value().branches
            var named = List[String]()
            for entry in branches.metadata.items():
                named.append(entry.key)
            sort(named)
            for branch in named:
                var owner = (
                    "branch '"
                    + branch
                    + "' of parallel group '"
                    + node.name
                    + "'"
                )
                if branch not in branches.names:
                    raise Error(
                        "metadata set for " + owner + ", which does not exist"
                    )
                _check_metadata_keys(
                    branches.metadata.get(branch, Dict[String, String]()),
                    owner,
                )

    def _is_node(self, name: String) -> Bool:
        for node in self._definition.levels[0].nodes:
            if node.name == name:
                return True
        return False

    def _is_fallible(self, name: String) -> Bool:
        """A node added with `add_fallible_node`, a parallel group or a subgraph node.
        """
        return (
            name in self._fallible_handlers
            or name in self._fallible_context_handlers
            or name in self._groups
            or name in self._subgraphs
            or name in self._maps
        )


def _check_metadata_keys(metadata: Dict[String, String], owner: String) raises:
    """Refuses an empty key and a key starting `strata.` in `owner`'s metadata, in byte order,
    as Rust's `check_metadata_keys`."""
    var keys = List[String]()
    for key in metadata.keys():
        keys.append(key)
    sort(keys)
    for key in keys:
        if key.byte_length() == 0:
            raise Error("metadata on " + owner + " has an empty key")
        if key.startswith("strata."):
            raise Error(
                "metadata key '" + key + "' on " + owner + " is reserved"
            )


def _boundary_in(
    definition: GraphDefinition, level: Int, prefix: String
) -> Optional[String]:
    """The first interrupt boundary a run of `level` could freeze at, as Rust's
    `interrupt_boundary` finds it: in node order, a node that is one, or the first in a subgraph
    node's child, by its path under `prefix`. None if there is none."""
    for node in definition.levels[level].nodes:
        if node.is_boundary:
            return prefix + node.name
        if node.kind == KIND_SUBGRAPH and node.child >= 0:
            var inner = _boundary_in(
                definition, node.child, prefix + node.name + "/"
            )
            if inner:
                return inner
    return None
