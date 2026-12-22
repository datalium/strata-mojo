"""Maps (`design/27-Map-Fan-Out.md`, SG-06), as Rust's: a compiled child graph run once per item of
a list read from the state, with keys checked before anything starts, items named `<map>/<key>`,
the group runner's limits, timeouts, joins and partial results, items that wind down, and
`kind: map` in the exported definition.

The expected results are Rust's own, from strata-core at v1.0.0: `tests/map.rs`, with the shared
`graph-export/map.json` fixture. Rust's tests run on tokio's paused clock and keep what they see
in captured variables; a Mojo handler captures nothing and this engine's clock is the wall clock,
so these keep a `Probe` of atomic counters on the heap, carry its address in the state (the
`input` mapper hands it to each item), and scale Rust's seconds down to milliseconds. An outcomes
reducer writes what it was handed into the state's `notes`. Every handler that waits gives up
after `PATIENCE_MS`, so a broken engine fails a test instead of hanging it.

Rust's tests also read the run's events (`MapExpanded`, each item's `BranchCompleted` after its
child's `NodeCompleted`); this engine has no run events yet, so those checks become what can be
seen here: what the reducer got, the paths an item's nodes are told, and which of a child's nodes
ran. Not ported: streaming (item chunks, and a plain run refusing a streaming child), an item
whose child completes as its timeout fires (here a node is given up on the moment its stops
fire, so it can't finish "as" they do), `check_shape` (this engine doesn't check a definition's
`schema_version` against what each level uses). The template-error fixture is `test_validate.mojo`'s.
"""

from std.atomic import Atomic
from std.ffi import external_call
from std.memory import Pointer
from std.sys import size_of
from std.testing import TestSuite, assert_equal, assert_false, assert_true
from std.time import sleep

from strata import (
    MAP_GRAPH_SCHEMA_VERSION,
    NODE_FAILED,
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    BranchOutcomes,
    CancellationToken,
    CompileOptions,
    CompiledGraph,
    GraphExecutionResult,
    HumanSignal,
    InMemoryCheckpointStore,
    JoinPolicy,
    MapOptions,
    NodeContext,
    NodeError,
    ParallelBranches,
    ParallelGroupOptions,
    RecoveryPolicy,
    RunOptions,
    StateGraph,
    StrataError,
    definition_to_json,
    json_equal,
    now_milliseconds,
    parse_json,
    read_graph_definition,
    read_json_file,
    validate,
)

comptime PATIENCE_MS = 5000
"""How long a waiting handler waits before it gives up by itself."""

comptime MAP_EXPORT = "schema/fixtures/graph-export/map.json"

comptime SLOTS = 32
"""How many items a probe keeps a start ticket for, and how long its run log is."""


struct Probe(Movable):
    """What the items of one test share. Never freed: an item's node the engine gave up on may
    still be running when its test returns."""

    var in_flight: Atomic[Int]
    var peak: Atomic[Int]
    var tickets: Atomic[Int]
    """Tickets handed out as `assess` starts, from 1."""
    var assessed: Atomic[Int]
    var summarized: Atomic[Int]
    var failed_once: Atomic[Int]
    var gate: Atomic[Int]
    """Opened (set to 1) by the test, to let a hanging node finish."""
    var logged: Atomic[Int]
    var token: CancellationToken
    """The run's token, for a handler to cancel."""
    var slots: Int
    """`2 * SLOTS` atomic counters: each item's start ticket, then the run log."""

    def __init__(out self):
        self.in_flight = Atomic[Int](0)
        self.peak = Atomic[Int](0)
        self.tickets = Atomic[Int](0)
        self.assessed = Atomic[Int](0)
        self.summarized = Atomic[Int](0)
        self.failed_once = Atomic[Int](0)
        self.gate = Atomic[Int](0)
        self.logged = Atomic[Int](0)
        self.token = CancellationToken()
        self.slots = external_call["malloc", Int](
            2 * SLOTS * size_of[Atomic[Int]]()
        )
        for index in range(2 * SLOTS):
            Pointer[Atomic[Int], MutAnyOrigin](
                unsafe_from_address=self.slots + index * size_of[Atomic[Int]]()
            ).unsafe_write(Atomic[Int](0))

    def slot(self, index: Int) -> Pointer[Atomic[Int], MutAnyOrigin]:
        return Pointer[Atomic[Int], MutAnyOrigin](
            unsafe_from_address=self.slots + index * size_of[Atomic[Int]]()
        )

    def ticket_of(self, item: String) -> Int:
        """The start ticket of `item`; 0 if its `assess` never started."""
        return self.slot(index_of(item))[].load()

    def log(mut self, item: String):
        """Writes `item` at the end of the run log."""
        var at = self.logged.fetch_add(1)
        self.slot(SLOTS + at)[].store(index_of(item) + 1)

    def logged_items(self) -> String:
        """The run log, each item's index as a letter: `abab`."""
        var out = String()
        for at in range(self.logged.load()):
            out += chr(ord("a") + self.slot(SLOTS + at)[].load() - 1)
        return out^


def index_of(item: String) -> Int:
    """`a` to `z` are 0 to 25, and `h1` to `h12` 1 to 12; anything else is the last slot.
    """
    if item.byte_length() == 1:
        return Int(item.as_bytes()[0]) - ord("a")
    if item.startswith("h"):
        try:
            return Int(String(item[byte=1:]))
        except:
            pass
    return SLOTS - 1


def new_probe() -> Int:
    var address = external_call["malloc", Int](size_of[Probe]())
    Pointer[Probe, MutAnyOrigin](unsafe_from_address=address).unsafe_write(
        Probe()
    )
    return address


def probe(address: Int) -> Pointer[Probe, MutAnyOrigin]:
    return Pointer[Probe, MutAnyOrigin](unsafe_from_address=address)


@fieldwise_init
struct Case(Copyable, Defaultable):
    """The parent's state: the items to fan out over, what the reducer found, and what an
    outcomes reducer was handed."""

    var items: List[String]
    var found: List[String]
    var notes: List[String]
    var probe: Int

    def __init__(out self):
        self = Self(List[String](), List[String](), List[String](), 0)


@fieldwise_init
struct Item(Copyable, Defaultable):
    """An item's child state: the item, and the child nodes it passed through.
    """

    var item: String
    var trail: List[String]
    var probe: Int

    def __init__(out self):
        self = Self(String(), List[String](), 0)


def cases_of(*names: String) -> Case:
    var items = List[String]()
    for name in names:
        items.append(name)
    return Case(items^, List[String](), List[String](), new_probe())


def strings(*values: String) -> List[String]:
    var out = List[String]()
    for value in values:
        out.append(value)
    return out^


def assert_strings(actual: List[String], expected: List[String]) raises:
    var shown = String()
    for value in actual:
        shown += "[" + value + "]"
    assert_equal(len(actual), len(expected), shown)
    for index in range(len(expected)):
        assert_equal(actual[index], expected[index], shown)


def passed(var i: Item, node: String) -> Item:
    i.trail.append(node)
    return i^


def hang(i: Item):
    """Waits until the test opens the probe's gate, or `PATIENCE_MS` passes."""
    var until = now_milliseconds() + PATIENCE_MS
    while probe(i.probe)[].gate.load() == 0 and now_milliseconds() < until:
        sleep(0.002)


def open_gate(address: Int):
    """Lets every hanging node finish, then gives the ones a stopped child left time to.
    """
    _ = probe(address)[].gate.fetch_add(1)
    sleep(0.05)


# The map's functions.


def items_of(c: Case) -> List[String]:
    return c.items.copy()


def itself(item: String) -> String:
    return item


def start_item(c: Case, var item: String) -> Item:
    return Item(item^, List[String](), c.probe)


def trail_of(i: Item) -> String:
    var out = i.item + ":"
    for index in range(len(i.trail)):
        if index > 0:
            out += "+"
        out += i.trail[index]
    return out^


def record(c: Case, var results: BranchOutcomes[Item]) -> Case:
    """The outcomes reducer: each succeeded item's trail in `found`; in `notes`, whether the join
    was met, the deciding items, then each item's name and status, with its error's kind and
    message when it has one."""
    var out = c.copy()
    for state in results.succeeded():
        out.found.append(trail_of(state))
    out.notes.append("met" if results.join_met else "unmet")
    var deciding = String("deciding:")
    for name in results.deciding:
        deciding += " " + name
    out.notes.append(deciding)
    for outcome in results.outcomes:
        var line = outcome.name + " " + outcome.status
        if outcome.error:
            ref error = outcome.error.value()
            line += (
                " "
                + ("transient " if error.is_transient() else "fatal ")
                + error.message()
            )
        out.notes.append(line)
    return out^


def collect(c: Case, var states: List[Item]) -> Case:
    """The plain reducer: each child's item, in the order it was handed them."""
    var out = c.copy()
    for state in states:
        out.found.append(state.item)
    return out^


def summarize(var i: Item) -> Item:
    _ = probe(i.probe)[].summarized.fetch_add(1)
    return passed(i^, "summarize")


def child(
    assess: StateGraph[Item].FallibleHandler,
) raises -> CompiledGraph[Item]:
    """A child graph: `assess` (fallible), then `summarize`."""
    return child_with(assess, CompileOptions())


def child_with(
    assess: StateGraph[Item].FallibleHandler, options: CompileOptions
) raises -> CompiledGraph[Item]:
    var graph = StateGraph[Item]()
    graph.add_fallible_node("assess", assess)
    graph.add_node("summarize", summarize)
    graph.add_edge("assess", "summarize")
    return graph.compile_with(options)


def mapping(
    child: CompiledGraph[Item], var options: MapOptions[Item]
) -> StateGraph[Case]:
    """A graph whose one node is the map `Investigate` over the case's items, keyed by
    themselves, with the outcomes reducer."""
    var graph = StateGraph[Case]()
    graph.add_map_with_outcomes(
        "Investigate", items_of, itself, child, start_item, record, options^
    )
    return graph^


def completed(result: GraphExecutionResult[Case]) raises -> Case:
    if result.error:
        raise Error(
            "expected a completed run, got " + result.error.value().message
        )
    assert_true(Bool(result.state), "expected a completed run")
    assert_false(Bool(result.interruption), "expected a completed run")
    assert_false(Bool(result.cancellation), "expected a completed run")
    return result.state.value().copy()


def failed(result: GraphExecutionResult[Case]) raises -> StrataError:
    assert_true(Bool(result.error), "expected a failed run")
    return result.error.value().copy()


def refused(graph: StateGraph[Case]) -> String:
    """Why `compile()` refuses `graph`, or `compiled`."""
    try:
        _ = graph.compile()
    except e:
        return String(e)
    return "compiled"


# Assess steps.


def assessed(var i: Item) raises NodeError -> Item:
    _ = probe(i.probe)[].assessed.fetch_add(1)
    return passed(i^, "assess")


def tracked(var i: Item) raises NodeError -> Item:
    """Tracks the peak in flight and the order items start in. Later items finish first: `a`
    takes 50 ms, `b` 150, `c` 50, `d` 100, `e` 50 and any other 100, so with a limit of 2 the
    starts come 50 ms apart."""
    var p = probe(i.probe)
    var ticket = p[].tickets.fetch_add(1) + 1
    p[].slot(index_of(i.item))[].store(ticket)
    var now = p[].in_flight.fetch_add(1) + 1
    _ = p[].peak.max(now)
    var ms = 100
    if i.item == "a" or i.item == "c" or i.item == "e":
        ms = 50
    elif i.item == "b":
        ms = 150
    sleep(Float64(ms) / 1000.0)
    _ = p[].in_flight.fetch_sub(1)
    return passed(i^, "assess")


def no_evidence_for_h2(var i: Item) raises NodeError -> Item:
    if i.item == "h2":
        raise NodeError.fatal("no evidence")
    return passed(i^, "assess")


def b_is_rate_limited(var i: Item) raises NodeError -> Item:
    if i.item == "b":
        raise NodeError.transient_after("rate limited", 5000)
    return passed(i^, "assess")


def bad_fails_the_rest_hang(var i: Item) raises NodeError -> Item:
    if i.item == "bad":
        sleep(0.02)
        raise NodeError.fatal("boom")
    hang(i)
    return passed(i^, "assess")


def hung_hangs(var i: Item) raises NodeError -> Item:
    if i.item == "hung":
        hang(i)
    else:
        sleep(0.05)
    return passed(i^, "assess")


def slow_hangs(var i: Item) raises NodeError -> Item:
    if i.item == "slow":
        hang(i)
    return passed(i^, "assess")


def hangs(var i: Item) raises NodeError -> Item:
    hang(i)
    return passed(i^, "assess")


def b_fails_once(var i: Item) raises NodeError -> Item:
    var p = probe(i.probe)
    p[].log(i.item)
    if i.item == "b" and p[].failed_once.fetch_add(1) == 0:
        raise NodeError.transient("flaky")
    return passed(i^, "assess")


def second_start_cancels(var i: Item) raises NodeError -> Item:
    var p = probe(i.probe)
    if p[].tickets.fetch_add(1) + 1 == 2:
        p[].token.cancel()
    hang(i)
    return passed(i^, "assess")


def slow_stops_the_run_once_fast_is_done(var i: Item) raises NodeError -> Item:
    """`fast` passes; `slow` waits until `fast`'s child has finished, cancels the run's token,
    then hangs."""
    var p = probe(i.probe)
    if i.item == "slow":
        var until = now_milliseconds() + PATIENCE_MS
        while p[].summarized.load() == 0 and now_milliseconds() < until:
            sleep(0.002)
        sleep(0.02)
        p[].token.cancel()
        hang(i)
    return passed(i^, "assess")


def slow_hangs_once_fast_is_done(var i: Item) raises NodeError -> Item:
    if i.item == "slow":
        hang(i)
    return passed(i^, "assess")


def strong_is_slower(var i: Item) raises NodeError -> Item:
    if i.item == "strong":
        sleep(0.1)
    elif i.item == "slow":
        hang(i)
    return passed(i^, "assess")


def is_strong(i: Item) -> Bool:
    return i.item == "strong"


def bad_fails_good_is_slower(var i: Item) raises NodeError -> Item:
    if i.item == "bad":
        sleep(0.02)
        raise NodeError.fatal("boom")
    sleep(0.15)
    return passed(i^, "assess")


def where_it_runs(var i: Item, ctx: NodeContext) raises NodeError -> Item:
    """Records the path the node is told."""
    return passed(i^, ctx.node_path())


# --- Items --------------------------------------------------------------------------------


def test_an_empty_list_reduces_with_no_results() raises:
    var graph = mapping(child(assessed), MapOptions[Item]()).compile()

    var done = completed(graph.run(cases_of()))

    assert_equal(len(done.found), 0)
    assert_strings(done.notes, strings("met", "deciding:"))
    assert_equal(probe(done.probe)[].assessed.load(), 0)


def test_one_item_runs_its_child() raises:
    var graph = mapping(child(assessed), MapOptions[Item]()).compile()

    var done = completed(graph.run(cases_of("h1")))

    assert_strings(done.found, strings("h1:assess+summarize"))
    assert_strings(done.notes, strings("met", "deciding: h1", "h1 succeeded"))


def test_an_items_nodes_are_named_under_the_map_and_its_key() raises:
    # Rust's events name them `Investigate/h1/assess`; here a node is told its path.
    var inner = StateGraph[Item]()
    inner.add_fallible_node("assess", where_it_runs)
    var graph = mapping(inner.compile(), MapOptions[Item]()).compile()

    var done = completed(graph.run(cases_of("h1", "h2")))

    assert_strings(
        done.found,
        strings("h1:Investigate/h1/assess", "h2:Investigate/h2/assess"),
    )


def test_many_items_respect_the_limit_start_in_list_order_and_reduce_in_list_order() raises:
    var graph = mapping(
        child(tracked), MapOptions[Item]().with_max_concurrency(2)
    ).compile()

    var done = completed(graph.run(cases_of("a", "b", "c", "d", "e")))

    assert_strings(
        done.found,
        strings(
            "a:assess+summarize",
            "b:assess+summarize",
            "c:assess+summarize",
            "d:assess+summarize",
            "e:assess+summarize",
        ),
    )
    var p = probe(done.probe)
    assert_equal(p[].peak.load(), 2)
    # `a` and `b` start together, in either order; then one at a time, 50 ms apart.
    assert_equal(p[].ticket_of("a") + p[].ticket_of("b"), 3)
    assert_equal(p[].ticket_of("c"), 3)
    assert_equal(p[].ticket_of("d"), 4)
    assert_equal(p[].ticket_of("e"), 5)


def test_the_default_concurrency_limit_is_eight() raises:
    var graph = mapping(child(tracked), MapOptions[Item]()).compile()
    var start = cases_of()
    for index in range(1, 13):
        start.items.append("h" + String(index))

    var done = completed(graph.run(start^))

    assert_equal(len(done.found), 12)
    assert_equal(MapOptions[Item].DEFAULT_MAX_CONCURRENCY, 8)
    assert_equal(probe(done.probe)[].peak.load(), 8)


def test_the_plain_reducer_gets_the_childrens_states_in_list_order() raises:
    var graph = StateGraph[Case]()
    graph.add_map(
        "Investigate", items_of, itself, child(assessed), start_item, collect
    )

    var done = completed(graph.compile().run(cases_of("x", "y")))

    assert_strings(done.found, strings("x", "y"))


# --- Keys ---------------------------------------------------------------------------------


def bad_keys_case(var start: Case, message: String) raises:
    var graph = mapping(child(assessed), MapOptions[Item]())
    graph.set_recovery_policy("Investigate", RecoveryPolicy.retry(3))
    var address = start.probe
    var store = InMemoryCheckpointStore()

    var error = failed(graph.compile().run("t", start^, store))

    assert_equal(error.kind, NODE_FAILED)
    assert_equal(error.node, "Investigate")
    assert_equal(error.attempts, 1)
    assert_equal(error.message, message)
    assert_equal(probe(address)[].assessed.load(), 0)


def test_bad_keys_fail_the_map_fatally_before_anything_starts() raises:
    bad_keys_case(
        cases_of("h1", "h2", "h1"),
        "map 'Investigate': items 0 and 2 have the same key 'h1'",
    )
    bad_keys_case(
        cases_of("h1", ""), "map 'Investigate': item 1 has an empty key"
    )
    bad_keys_case(
        cases_of("a/b"),
        "map 'Investigate': item 0 has the key 'a/b', which contains '/'",
    )


def test_more_items_than_max_items_fail_the_map_fatally() raises:
    var graph = mapping(child(assessed), MapOptions[Item]().with_max_items(2))
    graph.set_recovery_policy("Investigate", RecoveryPolicy.retry(3))
    var start = cases_of("a", "b", "c")
    var address = start.probe

    var error = failed(graph.compile().run(start^))

    assert_equal(error.attempts, 1)
    assert_equal(
        error.message,
        "map 'Investigate' has 3 items, more than its limit of 2",
    )
    assert_equal(probe(address)[].assessed.load(), 0)


def test_options_refuse_values_out_of_range() raises:
    assert_equal(
        refused(
            mapping(child(assessed), MapOptions[Item]().with_max_concurrency(0))
        ),
        "map 'Investigate' has a max_concurrency of 0; it must be at least 1",
    )
    assert_equal(
        refused(
            mapping(child(assessed), MapOptions[Item]().with_item_timeout(0))
        ),
        (
            "map 'Investigate' has an item timeout of zero; it must be greater"
            " than zero"
        ),
    )
    assert_equal(
        refused(mapping(child(assessed), MapOptions[Item]().with_max_items(0))),
        "map 'Investigate' has a max_items of 0; it must be at least 1",
    )


def test_values_below_zero_are_refused_too() raises:
    # Rust's limits are unsigned; here they are `Int`s, refused below 1 with the same words.
    assert_equal(
        refused(
            mapping(
                child(assessed), MapOptions[Item]().with_max_concurrency(-2)
            )
        ),
        "map 'Investigate' has a max_concurrency of -2; it must be at least 1",
    )
    assert_equal(
        refused(
            mapping(child(assessed), MapOptions[Item]().with_item_timeout(-5))
        ),
        (
            "map 'Investigate' has an item timeout of -5 ms; it must be"
            " greater than zero"
        ),
    )
    assert_equal(
        refused(
            mapping(child(assessed), MapOptions[Item]().with_max_items(-1))
        ),
        "map 'Investigate' has a max_items of -1; it must be at least 1",
    )


def test_options_are_checked_after_the_groups_and_before_the_policies() raises:
    # Rust checks every group, then every map, then the recovery policies.
    var graph = mapping(
        child(assessed), MapOptions[Item]().with_max_concurrency(0)
    )
    graph.add_parallel_group("Later", ParallelBranches[Case](), keep_cases)
    graph.set_recovery_policy("Nowhere", RecoveryPolicy.retry(1))
    assert_equal(refused(graph), "parallel group 'Later' has no branches")

    var second = mapping(
        child(assessed), MapOptions[Item]().with_max_concurrency(0)
    )
    second.set_recovery_policy("Nowhere", RecoveryPolicy.retry(1))
    assert_equal(
        refused(second),
        "map 'Investigate' has a max_concurrency of 0; it must be at least 1",
    )


# --- Failures, partial results, timeouts, joins -------------------------------------------


def test_keep_succeeded_hands_every_outcome_to_the_reducer() raises:
    var graph = mapping(
        child(no_evidence_for_h2), MapOptions[Item]().keep_succeeded()
    ).compile()

    var done = completed(graph.run(cases_of("h1", "h2", "h3")))

    assert_strings(
        done.found, strings("h1:assess+summarize", "h3:assess+summarize")
    )
    assert_strings(
        done.notes,
        strings(
            "unmet",
            "deciding:",
            "h1 succeeded",
            (
                "h2 failed fatal failed at 'assess' after 1 attempt(s): no"
                " evidence"
            ),
            "h3 succeeded",
        ),
    )


def test_a_transient_child_failure_fails_the_map_transiently_with_its_hint() raises:
    var graph = mapping(child(b_is_rate_limited), MapOptions[Item]()).compile()
    var store = InMemoryCheckpointStore()

    var error = failed(graph.run("t", cases_of("a", "b"), store))

    assert_equal(error.node, "Investigate")
    assert_equal(error.attempts, 1)
    assert_equal(
        error.message,
        "item 'b': failed at 'assess' after 1 attempt(s): rate limited",
    )
    var checkpoint = store.load("t").value().copy()
    assert_equal(checkpoint.levels[0].status, STATUS_FAILED)
    assert_equal(len(checkpoint.levels), 1)
    ref metadata = checkpoint.levels[0].metadata.value()
    assert_equal(metadata["error_kind"], "transient")
    assert_equal(metadata["strata.retry_after_ms"], "5000")


def test_a_failing_item_winds_its_siblings_down() raises:
    var graph = mapping(
        child(bad_fails_the_rest_hang), MapOptions[Item]()
    ).compile()
    var start = cases_of("slow", "bad")
    var address = start.probe

    var started = now_milliseconds()
    var error = failed(graph.run(start^))

    assert_equal(
        error.message,
        "item 'bad': failed at 'assess' after 1 attempt(s): boom",
    )
    assert_true(now_milliseconds() - started < PATIENCE_MS)
    # `slow`'s child stopped at its own node: let go now, its `assess` returns to nothing, and
    # its `summarize` never runs.
    open_gate(address)
    assert_equal(probe(address)[].summarized.load(), 0)


def test_an_item_timeout_times_out_only_that_item() raises:
    var graph = mapping(
        child(hung_hangs),
        MapOptions[Item]().with_item_timeout(300).keep_succeeded(),
    ).compile()
    var start = cases_of("ok", "hung")
    var address = start.probe

    var done = completed(graph.run(start^))

    assert_strings(done.found, strings("ok:assess+summarize"))
    assert_strings(
        done.notes,
        strings(
            "unmet",
            "deciding:",
            "ok succeeded",
            "hung timed_out transient item 'hung' timed out after 300 ms",
        ),
    )
    open_gate(address)
    assert_equal(probe(address)[].summarized.load(), 1)


def test_first_success_winds_the_losers_down() raises:
    var graph = mapping(
        child(slow_hangs),
        MapOptions[Item]().with_join(JoinPolicy[Item].first_success()),
    ).compile()
    var start = cases_of("slow", "fast")
    var address = start.probe

    var done = completed(graph.run(start^))

    assert_strings(done.found, strings("fast:assess+summarize"))
    assert_strings(
        done.notes,
        strings("met", "deciding: fast", "slow cancelled", "fast succeeded"),
    )
    open_gate(address)
    assert_equal(probe(address)[].summarized.load(), 1)


def test_an_empty_race_fails_fatally() raises:
    var graph = mapping(
        child(assessed),
        MapOptions[Item]().with_join(JoinPolicy[Item].first_success()),
    )
    graph.set_recovery_policy("Investigate", RecoveryPolicy.retry(3))

    var error = failed(graph.compile().run(cases_of()))

    assert_equal(error.attempts, 1)
    assert_equal(error.message, "no items to run")


def test_an_item_whose_child_winds_down_cancelled_after_its_timeout_times_out() raises:
    # The child has a node after the one that runs over, which it doesn't start once its
    # timeout has run out: it stops cancelled, and the item timed out.
    var graph = mapping(
        child(hangs), MapOptions[Item]().with_item_timeout(200)
    ).compile()
    var start = cases_of("a")
    var address = start.probe

    var error = failed(graph.run(start^))

    assert_equal(error.message, "item 'a': item 'a' timed out after 200 ms")
    open_gate(address)
    assert_equal(probe(address)[].summarized.load(), 0)


# --- Composition, retries, cancellation, hops ---------------------------------------------


def same_case(c: Case) -> Case:
    return c.copy()


def inner_result(c: Case, var inner: Case) -> Case:
    return inner^


def test_a_map_inside_a_subgraph_names_paths_through_both() raises:
    var inner_child = StateGraph[Item]()
    inner_child.add_fallible_node("assess", where_it_runs)
    var inner = mapping(inner_child.compile(), MapOptions[Item]()).compile()
    var graph = StateGraph[Case]()
    graph.add_subgraph("Outer", inner, same_case, inner_result)

    var done = completed(graph.compile().run(cases_of("h1")))

    assert_strings(done.found, strings("h1:Outer/Investigate/h1/assess"))


def test_a_retried_map_reruns_every_item() raises:
    var graph = mapping(
        child(b_fails_once), MapOptions[Item]().with_max_concurrency(1)
    )
    graph.set_recovery_policy("Investigate", RecoveryPolicy.retry(1))
    var start = cases_of("a", "b")
    var address = start.probe

    var done = completed(graph.compile().run(start^))

    assert_strings(
        done.found, strings("a:assess+summarize", "b:assess+summarize")
    )
    assert_equal(probe(address)[].logged_items(), "abab")


def test_a_cancelled_run_winds_items_down_and_checkpoints_the_map() raises:
    var graph = mapping(
        child(second_start_cancels), MapOptions[Item]()
    ).compile()
    var store = InMemoryCheckpointStore()
    var start = cases_of("a", "b")
    var address = start.probe
    var options = RunOptions().with_cancellation(probe(address)[].token)

    var result = graph.run_with("t", start^, store, options)

    assert_true(Bool(result.cancellation), "expected a cancelled run")
    assert_equal(result.cancellation.value().node, "Investigate")
    var checkpoint = store.load("t").value().copy()
    assert_equal(len(checkpoint.levels), 1)
    assert_equal(checkpoint.levels[0].status, STATUS_CANCELLED)
    assert_equal(checkpoint.levels[0].next_node.value(), "Investigate")
    open_gate(address)
    assert_equal(probe(address)[].summarized.load(), 0)


def test_a_cancelled_run_stops_at_the_map_even_with_an_item_to_keep() raises:
    # Under keep_succeeded, `fast` has succeeded when the run is cancelled: the map is still
    # stopped, not reduced over `fast` with the run stopping at the next node.
    var graph = mapping(
        child(slow_stops_the_run_once_fast_is_done),
        MapOptions[Item]().keep_succeeded(),
    )
    graph.add_node("Report", reported)
    graph.add_edge("Investigate", "Report")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    var start = cases_of("fast", "slow")
    var address = start.probe
    var options = RunOptions().with_cancellation(probe(address)[].token)

    var result = compiled.run_with("t", start^, store, options)

    assert_true(Bool(result.cancellation), "expected a cancelled run")
    assert_equal(result.cancellation.value().node, "Investigate")
    var checkpoint = store.load("t").value().copy()
    assert_equal(checkpoint.levels[0].status, STATUS_CANCELLED)
    assert_equal(checkpoint.levels[0].next_node.value(), "Investigate")
    open_gate(address)


def test_a_maps_own_timeout_stops_it_even_with_an_item_to_keep() raises:
    var graph = mapping(
        child(slow_hangs_once_fast_is_done),
        MapOptions[Item]().keep_succeeded(),
    )
    graph.add_node("Report", reported)
    graph.add_edge("Investigate", "Report")
    graph.set_timeout("Investigate", 200)
    var start = cases_of("fast", "slow")
    var address = start.probe

    var error = failed(graph.compile().run(start^))

    assert_equal(error.node, "Investigate")
    assert_equal(error.message, "node 'Investigate' timed out after 200 ms")
    open_gate(address)


def test_a_map_is_one_hop_and_each_item_counts_its_own() raises:
    var one_hop = CompileOptions().with_max_node_hops(1)
    var graph = mapping(child(assessed), MapOptions[Item]()).compile_with(
        one_hop
    )
    assert_equal(len(completed(graph.run(cases_of("a", "b", "c"))).found), 3)

    var tripped = mapping(
        child_with(assessed, one_hop), MapOptions[Item]()
    ).compile_with(one_hop)
    var error = failed(tripped.run(cases_of("a")))
    assert_equal(
        error.message,
        (
            "item 'a': hit its hop limit: hop limit of 1 reached: node"
            " 'summarize' would be hop 2"
        ),
    )


def never(i: Item) -> Bool:
    return False


def plain_assess(var i: Item) -> Item:
    return passed(i^, "assess")


def test_an_item_whose_child_fails_other_than_at_a_node_is_named_with_the_childs_message() raises:
    var gap = StateGraph[Item]()
    gap.add_node("assess", plain_assess)
    gap.add_node("summarize", summarize)
    gap.add_conditional_edge("assess", "summarize", never)
    var graph = mapping(gap.compile(), MapOptions[Item]()).compile()

    var error = failed(graph.run(cases_of("a")))

    assert_equal(error.node, "Investigate")
    assert_equal(error.attempts, 1)
    assert_equal(
        error.message,
        "item 'a': no outgoing edge condition matched for node 'assess'",
    )


# --- A map as a node ------------------------------------------------------------------------


def test_a_maps_own_timeout_winds_its_items_down_and_fails_it_transiently() raises:
    var graph = mapping(child(hangs), MapOptions[Item]())
    graph.set_timeout("Investigate", 300)
    var store = InMemoryCheckpointStore()
    var start = cases_of("a", "b")
    var address = start.probe

    var error = failed(graph.compile().run("t", start^, store))

    assert_equal(error.node, "Investigate")
    assert_equal(error.attempts, 1)
    assert_equal(error.message, "node 'Investigate' timed out after 300 ms")
    var checkpoint = store.load("t").value().copy()
    assert_equal(checkpoint.levels[0].status, STATUS_FAILED)
    assert_equal(len(checkpoint.levels), 1)
    assert_equal(
        checkpoint.levels[0].metadata.value()["error_kind"], "transient"
    )
    open_gate(address)
    assert_equal(probe(address)[].summarized.load(), 0)


def reported(var c: Case) -> Case:
    c.found.append("reported")
    return c^


def test_a_map_that_is_an_interrupt_boundary_freezes_after_its_items_and_resumes_past_them() raises:
    var graph = mapping(child(assessed), MapOptions[Item]())
    graph.add_node("Report", reported)
    graph.add_edge("Investigate", "Report")
    graph.add_interrupt_boundary("Investigate")
    var compiled = graph.compile()
    var store = InMemoryCheckpointStore()
    var start = cases_of("a", "b")
    var address = start.probe

    var result = compiled.run("t", start^, store)

    assert_true(Bool(result.interruption), "expected the run to freeze")
    assert_equal(result.interruption.value().suspended_node, "Investigate")
    assert_equal(result.interruption.value().next_node, "Report")
    assert_strings(
        result.state.value().found,
        strings("a:assess+summarize", "b:assess+summarize"),
    )
    var frozen = store.load("t").value().copy()
    assert_equal(frozen.levels[0].status, STATUS_INTERRUPTED)
    assert_equal(frozen.levels[0].suspended_node.value(), "Investigate")

    var resumed = completed(
        compiled.resume("t", HumanSignal.approve("alice"), store)
    )

    assert_strings(
        resumed.found,
        strings("a:assess+summarize", "b:assess+summarize", "reported"),
    )
    assert_equal(probe(address)[].assessed.load(), 2)


def fall_back(var c: Case, ctx: NodeContext) -> Case:
    var failure = ctx.last_failure().value().copy()
    c.notes.append(failure.node)
    c.notes.append(String(failure.attempts))
    c.notes.append(failure.error.message())
    c.notes.append(String(len(c.found)))
    c.found.append("fallback")
    return c^


def b_is_boom(var i: Item) raises NodeError -> Item:
    if i.item == "b":
        raise NodeError.fatal("boom")
    return passed(i^, "assess")


def test_a_map_that_fails_goes_to_its_fallback_with_the_state_from_before_it() raises:
    var graph = mapping(child(b_is_boom), MapOptions[Item]())
    graph.add_node("Fallback", fall_back)
    graph.set_recovery_policy(
        "Investigate", RecoveryPolicy.retry(2).with_fallback("Fallback")
    )

    var done = completed(graph.compile().run(cases_of("a", "b")))

    assert_strings(done.found, strings("fallback"))
    assert_strings(
        done.notes,
        strings(
            "Investigate",
            "1",
            "item 'b': failed at 'assess' after 1 attempt(s): boom",
            "0",
        ),
    )


def test_a_quorum_above_the_item_count_is_decided_before_any_item_starts() raises:
    # Fail the map: nothing starts, and the failure is fatal, so the policy doesn't retry it.
    var graph = mapping(
        child(assessed),
        MapOptions[Item]().with_join(JoinPolicy[Item].quorum(3)),
    )
    graph.set_recovery_policy("Investigate", RecoveryPolicy.retry(3))
    var start = cases_of("a", "b")
    var address = start.probe

    var error = failed(graph.compile().run(start^))

    assert_equal(error.attempts, 1)
    assert_equal(
        error.message, "quorum of 3 not reached: 0 of 2 items succeeded"
    )
    assert_equal(probe(address)[].assessed.load(), 0)

    # Keep what succeeded: every item runs, and the map reduces, unmet.
    var keeping = mapping(
        child(assessed),
        MapOptions[Item]()
        .with_join(JoinPolicy[Item].quorum(3))
        .keep_succeeded(),
    ).compile()

    var done = completed(keeping.run(cases_of("a", "b")))

    assert_strings(
        done.found, strings("a:assess+summarize", "b:assess+summarize")
    )
    assert_equal(done.notes[0], "unmet")


def test_first_matching_on_a_map_is_decided_by_the_first_item_that_matches_and_winds_the_rest_down() raises:
    var graph = mapping(
        child(strong_is_slower),
        MapOptions[Item]().with_join(
            JoinPolicy[Item].first_matching(is_strong)
        ),
    ).compile()
    var start = cases_of("weak", "strong", "slow")
    var address = start.probe

    var done = completed(graph.run(start^))

    assert_strings(
        done.found,
        strings("weak:assess+summarize", "strong:assess+summarize"),
    )
    assert_strings(
        done.notes,
        strings(
            "met",
            "deciding: strong",
            "weak succeeded",
            "strong succeeded",
            "slow cancelled",
        ),
    )
    open_gate(address)


def test_without_cancelling_siblings_a_failed_map_lets_its_running_items_finish_and_starts_no_more() raises:
    var graph = mapping(
        child(bad_fails_good_is_slower),
        MapOptions[Item]()
        .with_max_concurrency(2)
        .with_cancel_siblings_on_failure(False),
    ).compile()
    var start = cases_of("bad", "good", "later")
    var address = start.probe

    var error = failed(graph.run(start^))

    assert_equal(
        error.message,
        "item 'bad': failed at 'assess' after 1 attempt(s): boom",
    )
    # `good` ran to its end before the map failed; `later` never started.
    assert_equal(probe(address)[].summarized.load(), 1)


# --- Compile-time checks -------------------------------------------------------------------


def same_item(var i: Item) -> Item:
    return i^


def item_input(i: Item) -> Item:
    return i.copy()


def item_output(i: Item, var inner: Item) -> Item:
    return inner^


def test_a_child_with_an_interrupt_boundary_is_refused_at_compile_time() raises:
    var direct = StateGraph[Item]()
    direct.add_node("assess", same_item)
    direct.add_interrupt_boundary("assess")
    var direct_graph = direct.compile()
    assert_equal(
        refused(mapping(direct_graph, MapOptions[Item]())),
        (
            "map 'Investigate' runs a graph with an interrupt boundary at"
            " 'assess'; a map item can't freeze"
        ),
    )

    var nested = StateGraph[Item]()
    nested.add_node("assess", same_item)
    nested.add_subgraph("Review", direct_graph, item_input, item_output)
    nested.add_edge("assess", "Review")
    assert_equal(
        refused(mapping(nested.compile(), MapOptions[Item]())),
        (
            "map 'Investigate' runs a graph with an interrupt boundary at"
            " 'Review/assess'; a map item can't freeze"
        ),
    )

    # A boundary name that isn't a node never triggers.
    var stray = StateGraph[Item]()
    stray.add_node("assess", same_item)
    stray.add_interrupt_boundary("elsewhere")
    assert_equal(
        refused(mapping(stray.compile(), MapOptions[Item]())), "compiled"
    )


def test_an_invalid_map_quorum_is_refused_at_compile_time() raises:
    var message = refused(
        mapping(
            child(assessed),
            MapOptions[Item]().with_join(JoinPolicy[Item].quorum(0)),
        )
    )
    assert_true(
        "[STRATA_ERR_INVALID_QUORUM] Map 'Investigate' has a quorum of 0,"
        " which isn't at least 1."
        in message,
        message,
    )

    # Above the item count is decided at run time, not refused.
    assert_equal(
        refused(
            mapping(
                child(assessed),
                MapOptions[Item]().with_join(JoinPolicy[Item].quorum(50)),
            )
        ),
        "compiled",
    )


# --- The definition ------------------------------------------------------------------------


def first_item(i: Item, var all: List[Item]) -> Item:
    return i.copy()


def same_case_state(var c: Case) -> Case:
    return c^


def keep_case(c: Case, var states: List[Item]) -> Case:
    return c.copy()


def keep_case_outcomes(c: Case, var results: BranchOutcomes[Item]) -> Case:
    return c.copy()


def keep_cases(c: Case, var all: List[Case]) -> Case:
    return c.copy()


def any_item(i: Item) -> Bool:
    return True


def map_fixture() raises -> StateGraph[Case]:
    """The graph `map.json` describes."""
    var dig = StateGraph[Item]()
    dig.add_node("Dig", same_item)
    var template = StateGraph[Item]()
    template.add_node("Assess", same_item)
    template.add_parallel_group(
        "Probe",
        ParallelBranches[Item]()
        .branch("logs", same_item)
        .branch("metrics", same_item),
        first_item,
    )
    template.add_subgraph("Deep", dig.compile(), item_input, item_output)
    template.add_edge("Assess", "Probe")
    template.add_edge("Probe", "Deep")
    var check = StateGraph[Item]()
    check.add_node("Check", same_item)

    var graph = StateGraph[Case]()
    graph.add_node("Generate", same_case_state)
    graph.add_map(
        "Investigate",
        items_of,
        itself,
        template.compile(),
        start_item,
        keep_case,
    )
    graph.add_map_with_outcomes(
        "Confirm",
        items_of,
        itself,
        check.compile(),
        start_item,
        keep_case_outcomes,
        MapOptions[Item]()
        .with_join(
            JoinPolicy[Item]
            .first_matching(any_item)
            .described("confidence >= 0.9")
        )
        .keep_succeeded()
        .with_max_concurrency(3)
        .with_item_timeout(30000)
        .with_max_items(5),
    )
    graph.add_parallel_group_with(
        "Notify",
        ParallelBranches[Case]()
        .branch("email", same_case_state)
        .branch("chat", same_case_state),
        keep_cases,
        ParallelGroupOptions[Case]().with_join(
            JoinPolicy[Case].first_success()
        ),
    )
    graph.add_edge("Generate", "Investigate")
    graph.add_edge("Investigate", "Confirm")
    graph.add_edge("Confirm", "Notify")
    graph.set_node_metadata(
        "Investigate", {"key": "hypothesis id", "items": "hypotheses"}
    )
    return graph^


def test_the_map_is_exported_as_the_shared_fixture_has_it() raises:
    var exported = parse_json(
        definition_to_json(map_fixture().compile().to_definition())
    )
    var expected = read_json_file(MAP_EXPORT)

    assert_true(json_equal(exported, exported.root, expected, expected.root))


def test_the_map_fixture_round_trips_and_validates() raises:
    var definition = read_graph_definition(MAP_EXPORT)

    var written = parse_json(definition_to_json(definition))
    var fixture = read_json_file(MAP_EXPORT)
    assert_true(json_equal(written, written.root, fixture, fixture.root))
    assert_equal(len(validate(definition)), 0)


def test_a_map_puts_its_level_at_1_3_0_and_its_template_keeps_its_own() raises:
    var graph = mapping(child(assessed), MapOptions[Item]()).compile()

    var definition = graph.to_definition()

    assert_equal(definition.levels[0].schema_version, MAP_GRAPH_SCHEMA_VERSION)
    assert_equal(definition.levels[0].nodes[0].kind, "map")
    assert_false(Bool(definition.levels[0].nodes[0].join))
    ref template = definition.levels[definition.levels[0].nodes[0].child]
    assert_equal(template.schema_version, "1.0.0")
    assert_equal(template.entry_point, "assess")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
