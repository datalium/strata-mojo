"""Maps: a compiled child graph run once per item of a list read from the state when the node starts
(`design/27-Map-Fan-Out.md`, SG-06).

A port of Rust's `strata-core/src/map.rs` at Strata v1.0.0. `StateGraph.add_map(name, items, key,
child, input, reducer)` adds one: `items` reads the list from the state the node is given, `key`
names each item, `input` makes each item's child state, and the child graph runs once per item,
each at a level of its own whose nodes' paths are `<map>/<key>/<node>`. `reducer` gets the
children's final states in list order. `add_map_with(..., options)` takes `MapOptions`, and
`add_map_with_outcomes` a reducer that gets every item's `BranchOutcome` (`strata.parallel`).

To the rest of the graph a map is one fallible node: its edges, boundary, timeout and recovery
policy are a node's, and it is one hop. Its items are a parallel group's branches, run by the same
runner (`strata._threads`), so every option means what it means on `ParallelGroupOptions`, under
item names, and the map's failure is a group's with `item` for `branch` (`item 'b': failed at
'assess' after 1 attempt(s): boom`). Unlike a group's, the concurrency limit is always bounded:
`DEFAULT_MAX_CONCURRENCY` unless the options say otherwise.

More items than `with_max_items`, an empty key, a key containing `/` and two items with one key
fail the map fatally before any item starts: they come from the state, so a retry would see them
again. Each item's child state is made then too, before any item starts.

Unlike a group's branch, an item is a graph, so an item the map gives up on (a loser, a sibling of
a failure, one that ran over its timeout) winds down: its child stops at its own node, as a
stopped subgraph's does, and the map waits for it before reporting it cancelled or timed out. An
item that succeeded anyway counts as succeeded. When the map itself is stopped (its run was
cancelled or passed its deadline, or the map timed out), every item winds down and the map is
reported stopped, as any node is. A child's failure is an item's as Rust's `child_failure` makes
it: `failed at '<node>' after <n> attempt(s): <message>`, transient when the child's own recovery
ran out on a transient failure, `hit its hop limit: ...`, or the child's message for any other
failure. Nothing an item's child writes is kept: a failed map nests no checkpoint, and a retry or
a resume runs every item again.

`compile()` refuses, after the parallel groups' checks and in node order, a max_concurrency or
max_items below 1, an item timeout below 1 ms, and a child graph with an interrupt boundary at
any depth (`map 'M' runs a graph with an interrupt boundary at 'Review/assess'; a map item can't
freeze`), with Rust's messages; the structural check refuses a quorum below 1. The definition has
the map as `kind: map` with the child's definition as its `graph`, its join when it isn't the
default, at `schema_version` '1.3.0'.

Not here yet: run events (`MapExpanded`, an item's `BranchStarted` and `BranchCompleted`) and
streaming.
"""

from std.atomic import Atomic
from std.memory import Pointer
from std.sys import size_of

from strata._subgraph import SubgraphCall, SubgraphOutcome
from strata._threads import _free, _malloc
from strata.definition import GraphDefinition
from strata.parallel import JoinKind, JoinPolicy, PartialResults


struct MapOptions[T: Copyable & Deinitable](Copyable, Movable):
    """How a map runs its items and decides it is done, as Rust's `MapOptions`: a parallel group's
    options, under item names, with the concurrency limit always bounded, and `max_items`.
    """

    comptime DEFAULT_MAX_CONCURRENCY = 8
    """The concurrency limit a map has unless it says otherwise."""

    var max_concurrency: Int
    var item_timeout_ms: Optional[Int]
    var cancel_siblings_on_failure: Bool
    var partial: String
    """One of `PartialResults`'."""
    var join: JoinPolicy[Self.T]
    var max_items: Optional[Int]

    def __init__(out self):
        self.max_concurrency = Self.DEFAULT_MAX_CONCURRENCY
        self.item_timeout_ms = None
        self.cancel_siblings_on_failure = True
        self.partial = PartialResults.FAIL_GROUP
        self.join = JoinPolicy[Self.T].all()
        self.max_items = None

    def with_max_concurrency(var self, limit: Int) -> Self:
        """At most `limit` items run at once; the rest start in list order as running ones settle.
        `DEFAULT_MAX_CONCURRENCY` by default. `compile()` refuses a limit below 1.
        """
        self.max_concurrency = limit
        return self^

    def with_item_timeout(var self, milliseconds: Int) -> Self:
        """Each item's own timeout, from when it starts: a transient failure of that item only,
        reported as `BranchStatus.TIMED_OUT`, its child wound down. A child that completes as its
        timeout runs out has done its work, and its item counts as succeeded. `compile()` refuses
        one below 1 ms."""
        self.item_timeout_ms = milliseconds
        return self^

    def with_cancel_siblings_on_failure(var self, cancel: Bool) -> Self:
        """Under `PartialResults.FAIL_GROUP`, when the join can no longer be met: wind down the
        items still running and fail at once (True, the default), or let them finish and fail
        then."""
        self.cancel_siblings_on_failure = cancel
        return self^

    def with_partial(var self, partial: String) -> Self:
        """`PartialResults.FAIL_GROUP` or `PartialResults.KEEP_SUCCEEDED`."""
        self.partial = partial
        return self^

    def keep_succeeded(var self) -> Self:
        """`with_partial(PartialResults.KEEP_SUCCEEDED)`."""
        return self^.with_partial(PartialResults.KEEP_SUCCEEDED)

    def with_join(var self, var join: JoinPolicy[Self.T]) -> Self:
        self.join = join^
        return self^

    def with_max_items(var self, limit: Int) -> Self:
        """More items than `limit` fail the map fatally, before any starts. `compile()` refuses a
        limit below 1."""
        self.max_items = limit
        return self^

    def exports_join(self) -> Bool:
        """Whether the definition has a `join` for this map: not for the default (`all()`,
        failing the map)."""
        return (
            self.join.kind != JoinKind.ALL
            or self.partial != PartialResults.FAIL_GROUP
        )

    def needed(self, count: Int) -> Int:
        """How many successes meet the join, for `count` items."""
        if self.join.kind == JoinKind.ALL:
            return count
        if self.join.kind == JoinKind.QUORUM:
            return self.join.count.or_else(count)
        return 1


struct _MapNode[S: Copyable & Deinitable](Copyable):
    """A map node as a graph keeps it, as `strata._subgraph.Subgraph` keeps a subgraph node: the
    child graph and the functions that read, name and reduce its items, on the heap and shared by
    every copy (the last frees them), with the functions, made for the items' and the child's
    types, that run and describe it. What `compile()` checks is kept beside them.
    """

    comptime Runner = def(Int, SubgraphCall, Self.S) thin -> SubgraphOutcome[
        Self.S
    ]
    comptime Describer = def(Int) thin -> GraphDefinition
    comptime Releaser = def(Int) thin

    var _address: Int
    var _copies: Int
    """The address of an `Atomic[Int]`: how many handles share the map."""
    var _runner: Self.Runner
    var _describer: Self.Describer
    var _releaser: Self.Releaser
    var max_concurrency: Int
    var item_timeout_ms: Optional[Int]
    var max_items: Optional[Int]
    var boundary: Optional[String]
    """The first interrupt boundary the child graph could freeze at, at any depth, by path."""

    def __init__(
        out self,
        address: Int,
        runner: Self.Runner,
        describer: Self.Describer,
        releaser: Self.Releaser,
        max_concurrency: Int,
        item_timeout_ms: Optional[Int],
        max_items: Optional[Int],
        var boundary: Optional[String],
    ):
        """Takes the map at `address`, which `releaser` frees when the last handle goes.
        """
        self._address = address
        self._copies = _malloc(size_of[Atomic[Int]]())
        Pointer[Atomic[Int], MutAnyOrigin](
            unsafe_from_address=self._copies
        ).unsafe_write(Atomic[Int](1))
        self._runner = runner
        self._describer = describer
        self._releaser = releaser
        self.max_concurrency = max_concurrency
        self.item_timeout_ms = item_timeout_ms
        self.max_items = max_items
        self.boundary = boundary^

    def __init__(out self, *, copy: Self):
        self._address = copy._address
        self._copies = copy._copies
        self._runner = copy._runner
        self._describer = copy._describer
        self._releaser = copy._releaser
        self.max_concurrency = copy.max_concurrency
        self.item_timeout_ms = copy.item_timeout_ms
        self.max_items = copy.max_items
        self.boundary = copy.boundary.copy()
        _ = Pointer[Atomic[Int], MutAnyOrigin](
            unsafe_from_address=self._copies
        )[].fetch_add(1)

    def __deinit__(deinit self):
        if (
            Pointer[Atomic[Int], MutAnyOrigin](
                unsafe_from_address=self._copies
            )[].fetch_sub(1)
            == 1
        ):
            self._releaser(self._address)
            _free(self._copies)

    def run(self, call: SubgraphCall, state: Self.S) -> SubgraphOutcome[Self.S]:
        """Runs one attempt of the map node that started with `state`: its new state, its
        failure, or `cancelled` when what stops it (`call.stops`) fired."""
        return self._runner(self._address, call, state)

    def definition(self) -> GraphDefinition:
        """The child graph's definition: the map's template."""
        return self._describer(self._address)
