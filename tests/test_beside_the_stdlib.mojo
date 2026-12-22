"""The engine compiled into one program with the standard library modules that call C.

A C function declared twice with different signatures or attributes (the engine's `free(Int)`
beside `std.subprocess`'s own `free`) doesn't fail where it is declared: it fails the whole
program at LLVM lowering, and only once both declarations are compiled into it. So this file
calls every engine path that makes a C call (`malloc` and `free`, POSIX threads, the clock,
`getentropy`, SQLite's text) and the standard library's own wrappers of C (`subprocess`, `os`,
`time`, `random`), all in one program. It passes by compiling.
"""

from std.os import getenv, listdir, makedirs, remove
from std.random import random_ui64, seed
from std.subprocess import run
from std.testing import TestSuite, assert_equal, assert_true
from std.time import perf_counter_ns, sleep

from strata import (
    CancellationToken,
    InMemoryCheckpointStore,
    NodeError,
    ParallelBranches,
    RunOptions,
    SqliteCheckpointStore,
    StateGraph,
    StreamContext,
    now_milliseconds,
    now_seconds,
    utc_timestamp,
)
from strata._ids import uuid_v7


@fieldwise_init
struct Note(Copyable, Defaultable):
    var text: String

    def __init__(out self):
        self.text = String()


def left(var n: Note) raises NodeError -> Note:
    n.text += "l"
    return n^


def right(var n: Note) raises NodeError -> Note:
    n.text += "r"
    return n^


def joined(base: Note, var outputs: List[Note]) -> Note:
    var text = base.text
    for output in outputs:
        text += output.text
    return Note(text)


def speak(var n: Note, stream: StreamContext) raises -> Note:
    stream.emit_token("hi")
    return n^


def test_the_engine_runs_beside_the_stdlibs_own_c_calls() raises:
    # The standard library's side.
    assert_equal(run("echo beside").strip(), "beside")
    _ = getenv("HOME")
    var directory = "/tmp/strata-beside-the-stdlib"
    makedirs(directory, exist_ok=True)
    _ = listdir(directory)
    seed()
    _ = random_ui64(0, 9)
    var started = perf_counter_ns()
    sleep(0.001)
    assert_true(perf_counter_ns() > started)

    # The engine's: the clock, ids, a token, a group's threads, a streaming run's thread and
    # channel, and SQLite.
    assert_true(now_milliseconds() // 1000 >= now_seconds() - 1)
    assert_equal(utc_timestamp(0), "1970-01-01T00:00:00Z")
    assert_equal(uuid_v7().byte_length(), 36)
    var token = CancellationToken()
    var graph = StateGraph[Note]()
    graph.add_parallel_group(
        "Both",
        ParallelBranches[Note]()
        .fallible_branch("left", left)
        .fallible_branch("right", right),
        joined,
    )
    graph.add_streaming_node("Speak", speak)
    graph.add_edge("Both", "Speak")
    var compiled = graph.compile()
    var memory = InMemoryCheckpointStore()
    var streaming = compiled.run_streaming_with(
        "t", Note(), memory, RunOptions().with_cancellation(token)
    )
    var chunks = 0
    while streaming.recv():
        chunks += 1
    assert_equal(streaming^.result().state.value().text, "lr")
    assert_equal(chunks, 5)

    var path = directory + "/beside.db"
    try:
        remove(path)
    except:
        pass
    var store = SqliteCheckpointStore.open(path)
    _ = store.load("t")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
