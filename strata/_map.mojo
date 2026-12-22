"""Running a map's items: the private half of `strata.map`.

`StateGraph.add_map` keeps each map's child graph on the heap (`_MapBox`), typed only by the
parent's state (`MapNode`), and these `thin` functions, made for its types, run it once per item
on the parallel group's runner (`strata._threads`), as Rust's `map.rs` does.
"""

from std.memory import Pointer
from std.sys import size_of

from strata._subgraph import (
    SubgraphCall,
    SubgraphOutcome,
    _CaptureStore,
    _child_failure,
)
from strata._threads import (
    BranchStart,
    FanOut,
    Work,
    _free,
    _malloc,
    run_fan_out,
)
from strata.checkpoint import Checkpoint
from strata.definition import GraphDefinition
from strata.graph import CompiledGraph, _RunScope
from strata.map import MapOptions
from strata.parallel import (
    BranchOutcomes,
    PartialResults,
    _any_succeeded,
    _join_failure,
    _outcomes_of,
)
from strata.recovery import NodeError


struct _MapBox[
    S: Copyable & Deinitable,
    I: Copyable & Deinitable,
    T: Copyable & Deinitable,
](Movable):
    """What a map's handle points at: the child graph, the functions that read, name and start
    its items, one of its two reducers, and its options."""

    var child: CompiledGraph[Self.T]
    var items: def(Self.S) thin -> List[Self.I]
    var key: def(Self.I) thin -> String
    var input: def(Self.S, var Self.I) thin -> Self.T
    var reducer: Optional[def(Self.S, var List[Self.T]) thin -> Self.S]
    var outcomes_reducer: Optional[
        def(Self.S, var BranchOutcomes[Self.T]) thin -> Self.S
    ]
    var options: MapOptions[Self.T]

    def __init__(
        out self,
        var child: CompiledGraph[Self.T],
        items: def(Self.S) thin -> List[Self.I],
        key: def(Self.I) thin -> String,
        input: def(Self.S, var Self.I) thin -> Self.T,
        var options: MapOptions[Self.T],
    ):
        self.child = child^
        self.items = items
        self.key = key
        self.input = input
        self.reducer = None
        self.outcomes_reducer = None
        self.options = options^


def _map_box[
    S: Copyable & Deinitable,
    I: Copyable & Deinitable,
    T: Copyable & Deinitable & Defaultable,
](address: Int) -> Pointer[_MapBox[S, I, T], MutAnyOrigin]:
    return Pointer[_MapBox[S, I, T], MutAnyOrigin](unsafe_from_address=address)


struct _Items(Movable):
    """What every item of one attempt of a map shares, on the heap while they run: where the
    map is, the attempt's call, the items' keys and their timeout."""

    var box: Int
    var call: SubgraphCall
    var keys: List[String]
    var timeout_ms: Optional[Int]

    def __init__(
        out self,
        box: Int,
        var call: SubgraphCall,
        var keys: List[String],
        timeout_ms: Optional[Int],
    ):
        self.box = box
        self.call = call^
        self.keys = keys^
        self.timeout_ms = timeout_ms


def _run_map[
    S: Copyable & Deinitable,
    I: Copyable & Deinitable,
    T: Copyable & Deinitable & Defaultable,
](address: Int, call: SubgraphCall, state: S) -> SubgraphOutcome[S]:
    """One attempt of the map at `address`, which started with `state`, as Rust's `run_map`: its
    items from `state`, each named by its key, checked before anything starts; then each item's
    child state, and the items, each running the child at a level of its own; then the reducer
    over their outcomes. Stopped from outside (`call.stops`), every item winds down and the
    attempt is `cancelled`."""
    ref box = _map_box[S, I, T](address)[]
    var outcome = SubgraphOutcome[S]()
    var name = call.node
    var list = box.items(state)
    if box.options.max_items and len(list) > box.options.max_items.value():
        outcome.error = NodeError.fatal(
            "map '"
            + name
            + "' has "
            + String(len(list))
            + " items, more than its limit of "
            + String(box.options.max_items.value())
        )
        return outcome^
    var keys = List[String]()
    for index in range(len(list)):
        var key = box.key(list[index])
        if key.byte_length() == 0:
            outcome.error = NodeError.fatal(
                "map '"
                + name
                + "': item "
                + String(index)
                + " has an empty key"
            )
            return outcome^
        if "/" in key:
            outcome.error = NodeError.fatal(
                "map '"
                + name
                + "': item "
                + String(index)
                + " has the key '"
                + key
                + "', which contains '/'"
            )
            return outcome^
        for first in range(len(keys)):
            if keys[first] == key:
                outcome.error = NodeError.fatal(
                    "map '"
                    + name
                    + "': items "
                    + String(first)
                    + " and "
                    + String(index)
                    + " have the same key '"
                    + key
                    + "'"
                )
                return outcome^
        keys.append(key^)

    var inputs = List[Optional[T]]()
    for index in range(len(list)):
        inputs.append(box.input(state, list[index].copy()))
    ref options = box.options
    var settings = FanOut[T](keys.copy(), options.needed(len(keys)))
    settings.noun = "item"
    settings.winds_down = True
    settings.stop_tokens = call.stops.tokens()
    settings.stop_at_ms = call.stops.expires()
    settings.max_concurrency = options.max_concurrency
    settings.timeout_ms = options.item_timeout_ms
    settings.cancel_siblings_on_failure = options.cancel_siblings_on_failure
    settings.keep_succeeded = options.partial == PartialResults.KEEP_SUCCEEDED
    settings.predicate = options.join.predicate
    var shared = _malloc(size_of[_Items]())
    Pointer[_Items, MutAnyOrigin](unsafe_from_address=shared).unsafe_write(
        _Items(address, call.copy(), keys.copy(), options.item_timeout_ms)
    )
    var works = List[Work[T]]()
    for _ in range(len(keys)):
        works.append(Work[T](_run_item[S, I, T], shared))
    # Every item that started has stopped by the time this returns.
    var ran = run_fan_out(works, inputs^, settings)
    _ = Pointer[_Items, MutAnyOrigin](
        unsafe_from_address=shared
    ).unsafe_take_pointee()
    _free(shared)
    if ran.stopped:
        outcome.cancelled = True
        return outcome^
    var results = _outcomes_of(keys, ran)
    if not ran.met and not (
        settings.keep_succeeded and _any_succeeded(results)
    ):
        if call.stops.stopped():
            # A failure once what stops the map fired is the stop's doing.
            outcome.cancelled = True
            return outcome^
        outcome.error = _join_failure(
            options.join.kind, settings.needed, results, "item", "items"
        )
        return outcome^
    if box.outcomes_reducer:
        outcome.state = box.outcomes_reducer.value()(state, results^)
    else:
        outcome.state = box.reducer.value()(state, results^.counted_states())
    return outcome^


def _run_item[
    S: Copyable & Deinitable,
    I: Copyable & Deinitable,
    T: Copyable & Deinitable & Defaultable,
](address: Int, start: BranchStart, var input: T) raises NodeError -> Optional[
    T
]:
    """One item of a map, on its own thread: the child, from `input`, at a level of its own
    named after its key, against a store that keeps only its last checkpoint, stopped by the
    map's stops, its item's token and its timeout. Its final state; None when it was stopped; or
    its failure, as Rust's `child_failure` makes it for an item."""
    var items = Pointer[_Items, MutAnyOrigin](unsafe_from_address=address)
    ref box = _map_box[S, I, T](items[].box)[]
    ref call = items[].call
    var key = items[].keys[start.index]
    var store = _CaptureStore()
    var scope = _RunScope(
        call.thread_id,
        key,
        call.path + "/" + key + "/",
        call.run_id,
        call.metadata.copy(),
        box.child._max_node_hops,
        call.stops.for_item(
            start.token, start.started_at_ms, items[].timeout_ms
        ),
        call.stream.copy(),
    )
    var result = box.child._execute[saves=True](
        scope, input^, store, box.child._entry, 0, None, None
    )
    var captured = Optional[Checkpoint]()
    swap(captured, store.last)
    if result.interruption:
        # `compile()` refuses a child with an interrupt boundary, so this is only a guard.
        raise NodeError.fatal(
            "froze at '"
            + result.interruption.value().suspended_node
            + "', which a map item can't do"
        )
    if result.cancellation:
        return None
    if result.error:
        var failed = SubgraphOutcome[T]()
        _child_failure(None, result.error.value(), captured^, failed)
        raise failed.error.take()
    return result.state.take()


def _describe_map[
    S: Copyable & Deinitable,
    I: Copyable & Deinitable,
    T: Copyable & Deinitable & Defaultable,
](address: Int) -> GraphDefinition:
    return _map_box[S, I, T](address)[].child.to_definition()


def _release_map[
    S: Copyable & Deinitable,
    I: Copyable & Deinitable,
    T: Copyable & Deinitable & Defaultable,
](address: Int):
    _ = _map_box[S, I, T](address).unsafe_take_pointee()
    _free(address)
