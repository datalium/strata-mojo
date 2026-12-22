"""The in-memory checkpoint store keeps each thread's log as Rust's does, and the clock writes UTC
times as Rust's checkpoints do.

The expected times were worked out with GNU `date -u -d @<seconds> +%FT%TZ`.
"""

from std.testing import TestSuite, assert_equal, assert_false, assert_true

from strata import (
    SCHEMA_VERSION,
    STATUS_COMPLETED,
    STATUS_FAILED,
    Checkpoint,
    CheckpointLevel,
    CheckpointStore,
    InMemoryCheckpointStore,
    now_seconds,
    now_utc,
    utc_timestamp,
)


def checkpoint(thread_id: String, status: String, state: String) -> Checkpoint:
    return Checkpoint(
        CheckpointLevel(
            SCHEMA_VERSION,
            thread_id,
            status,
            None,
            None,
            state,
            None,
            "2026-12-15T13:40:43Z",
            None,
            None,
            None,
            None,
        )
    )


def test_a_thread_with_no_checkpoint_loads_none() raises:
    var store = InMemoryCheckpointStore()

    assert_false(Bool(store.load("t")))
    assert_equal(len(store.log("t")), 0)
    assert_equal(store.thread_count(), 0)


def test_load_gives_the_thread_s_latest_and_the_log_keeps_every_one() raises:
    var store = InMemoryCheckpointStore()
    store.save(checkpoint("t", STATUS_FAILED, '{"n":1}'))
    store.save(checkpoint("t", STATUS_COMPLETED, '{"n":2}'))

    var latest = store.load("t").value().copy()
    assert_equal(latest.levels[0].status, STATUS_COMPLETED)
    assert_equal(latest.levels[0].frozen_state, '{"n":2}')

    var log = store.log("t")
    assert_equal(len(log), 2)
    assert_equal(log[0].levels[0].frozen_state, '{"n":1}')
    assert_equal(log[1].levels[0].frozen_state, '{"n":2}')


def test_each_thread_has_its_own_log() raises:
    var store = InMemoryCheckpointStore()
    store.save(checkpoint("a", STATUS_FAILED, '{"n":1}'))
    store.save(checkpoint("b", STATUS_FAILED, '{"n":2}'))
    store.save(checkpoint("a", STATUS_FAILED, '{"n":3}'))

    assert_equal(store.thread_count(), 2)
    assert_equal(len(store.log("a")), 2)
    assert_equal(len(store.log("b")), 1)
    assert_equal(store.load("b").value().levels[0].frozen_state, '{"n":2}')
    assert_equal(store.load("a").value().levels[0].frozen_state, '{"n":3}')


def test_a_loaded_checkpoint_is_a_copy() raises:
    var store = InMemoryCheckpointStore()
    store.save(checkpoint("t", STATUS_FAILED, '{"n":1}'))

    var loaded = store.load("t").value().copy()
    loaded.levels[0].frozen_state = '{"n":99}'

    assert_equal(store.load("t").value().levels[0].frozen_state, '{"n":1}')


def save_through_the_trait[
    Store: CheckpointStore
](mut store: Store, var checkpoint: Checkpoint) raises:
    store.save(checkpoint^)


def test_the_store_is_used_through_its_trait() raises:
    var store = InMemoryCheckpointStore()

    save_through_the_trait(store, checkpoint("t", STATUS_FAILED, "{}"))

    assert_equal(len(store.log("t")), 1)


def test_load_latest_gives_the_checkpoint_s_place_in_the_log() raises:
    var store = InMemoryCheckpointStore()
    assert_false(Bool(store.load_latest("t")))

    store.save(checkpoint("t", STATUS_FAILED, '{"n":1}'))
    store.save(checkpoint("t", STATUS_FAILED, '{"n":2}'))

    var latest = store.load_latest("t").value().copy()
    assert_equal(latest.sequence.value(), 1)
    assert_equal(latest.checkpoint.levels[0].frozen_state, '{"n":2}')


def test_save_if_latest_saves_only_over_the_checkpoint_expected() raises:
    var store = InMemoryCheckpointStore()
    store.save(checkpoint("t", STATUS_FAILED, '{"n":1}'))

    assert_false(store.save_if_latest(checkpoint("t", STATUS_FAILED, "{}"), 5))
    assert_equal(len(store.log("t")), 1)

    assert_true(store.save_if_latest(checkpoint("t", STATUS_FAILED, "{}"), 0))
    assert_equal(len(store.log("t")), 2)
    # 0 is no longer the latest.
    assert_false(store.save_if_latest(checkpoint("t", STATUS_FAILED, "{}"), 0))

    # With no sequence, a save always happens.
    assert_true(
        store.save_if_latest(checkpoint("t", STATUS_FAILED, "{}"), None)
    )
    assert_equal(len(store.log("t")), 3)


def test_a_thread_with_no_log_is_at_no_sequence() raises:
    var store = InMemoryCheckpointStore()

    assert_false(store.save_if_latest(checkpoint("t", STATUS_FAILED, "{}"), 0))
    assert_equal(store.thread_count(), 0)


struct LatestOnly(CheckpointStore):
    """A store with only `save` and `load`: the trait's defaults do the rest."""

    var latest: Optional[Checkpoint]
    var saves: Int

    def __init__(out self):
        self.latest = None
        self.saves = 0

    def save(mut self, var checkpoint: Checkpoint) raises:
        self.latest = checkpoint^
        self.saves += 1

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        return self.latest.copy()


def test_a_store_without_sequences_loads_with_none_and_always_saves() raises:
    var store = LatestOnly()
    assert_false(Bool(store.load_latest("t")))
    store.save(checkpoint("t", STATUS_FAILED, '{"n":1}'))

    var latest = store.load_latest("t").value().copy()
    assert_false(Bool(latest.sequence))
    assert_equal(latest.checkpoint.levels[0].frozen_state, '{"n":1}')

    assert_true(store.save_if_latest(checkpoint("t", STATUS_FAILED, "{}"), 7))
    assert_equal(store.saves, 2)


def test_utc_timestamp_writes_seconds_since_1970_as_rust_does() raises:
    assert_equal(utc_timestamp(0), "1970-01-01T00:00:00Z")
    assert_equal(utc_timestamp(-1), "1969-12-31T23:59:59Z")
    assert_equal(utc_timestamp(951782400), "2000-02-29T00:00:00Z")
    assert_equal(utc_timestamp(1709251199), "2024-02-29T23:59:59Z")
    assert_equal(utc_timestamp(1709251200), "2024-03-01T00:00:00Z")
    assert_equal(utc_timestamp(1797345265), "2026-12-15T14:34:25Z")
    assert_equal(utc_timestamp(4107542400), "2100-03-01T00:00:00Z")
    assert_equal(utc_timestamp(253402300799), "9999-12-31T23:59:59Z")


def test_now_is_the_wall_clock() raises:
    var before = utc_timestamp(now_seconds())
    var now = now_utc()
    var after = utc_timestamp(now_seconds())

    assert_equal(now.byte_length(), 20)
    assert_true(before <= now and now <= after)
    # Later than when this test was written.
    assert_true(now >= "2026-12-15T00:00:00Z")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
