"""Where a run keeps its checkpoints.

A port of the two methods every run needs from Rust's `CheckpointStore` (`strata-core/src/store.rs`)
and of its in-memory store (`strata-memory/src/checkpoint.rs`), at Strata v1.0.0. Rust's store is
async and shared (`Arc<dyn CheckpointStore>`); Mojo's `async` is unstable in 1.2, so here a store
is a value the run borrows (`mut`), and its calls return when they are done.

A store that fails raises; the run then fails with `StrataError` kind `Store` and the store's
message, as Rust's `StrataError::Store` does.

A resume stamps the checkpoint it resumes, and an end saves its `ended` checkpoint, through
`load_latest` and `save_if_latest`, a compare-and-set on the thread's log, so two resumes of one
checkpoint, or a resume and an end, can't both win. Their defaults are Rust's: `load` with no
sequence, and a save that always happens, race included.

`InMemoryCheckpointStore` also lists threads and reads a thread's log (`strata.query`).

Not here yet: leases and retention. The SQLite store is `strata.sqlite_store`.
"""

from std.collections import Dict

from strata.checkpoint import Checkpoint
from strata.query import (
    CheckpointLogEntry,
    CheckpointLogPage,
    CheckpointQuery,
    ThreadPage,
    ThreadQuery,
    _check_limit,
    _page_from_latest,
)


@fieldwise_init
struct LatestCheckpoint(Copyable):
    """A thread's latest checkpoint, with its sequence in the thread's log: 0 for the first
    checkpoint saved, and None from a store that can't tell."""

    var checkpoint: Checkpoint
    var sequence: Optional[Int]


trait CheckpointStore:
    """The store a run saves checkpoints to and a resume loads them from."""

    def save(mut self, var checkpoint: Checkpoint) raises:
        """Keeps `checkpoint` as its thread's latest."""
        ...

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        """The thread's latest checkpoint, or None if it has none."""
        ...

    def load_latest(
        self, thread_id: String
    ) raises -> Optional[LatestCheckpoint]:
        """The thread's latest checkpoint with its sequence, or None if it has none. The default
        is `load`, with no sequence."""
        var loaded = self.load(thread_id)
        if not loaded:
            return None
        return LatestCheckpoint(loaded.take(), None)

    def save_if_latest(
        mut self, var checkpoint: Checkpoint, expected_sequence: Optional[Int]
    ) raises -> Bool:
        """Saves `checkpoint` only if its thread's latest is still the one at
        `expected_sequence`, and says whether it did: False means something was saved since, and
        nothing was written. A None sequence saves whatever is there. The default is `save`, then
        True."""
        self.save(checkpoint^)
        return True


struct InMemoryCheckpointStore(CheckpointQuery, CheckpointStore, Movable):
    """Keeps every thread's whole checkpoint log in memory, as Rust's does. It grows with every
    save; it is for tests and development."""

    var _logs: Dict[String, List[Checkpoint]]

    def __init__(out self):
        self._logs = Dict[String, List[Checkpoint]]()

    def save(mut self, var checkpoint: Checkpoint) raises:
        var thread_id = checkpoint.levels[0].thread_id
        if thread_id in self._logs:
            self._logs[thread_id].append(checkpoint^)
        else:
            var log = List[Checkpoint]()
            log.append(checkpoint^)
            self._logs[thread_id] = log^

    def load(self, thread_id: String) raises -> Optional[Checkpoint]:
        if thread_id not in self._logs:
            return None
        ref log = self._logs[thread_id]
        return log[len(log) - 1].copy()

    def load_latest(
        self, thread_id: String
    ) raises -> Optional[LatestCheckpoint]:
        if thread_id not in self._logs:
            return None
        ref log = self._logs[thread_id]
        return LatestCheckpoint(log[len(log) - 1].copy(), len(log) - 1)

    def save_if_latest(
        mut self, var checkpoint: Checkpoint, expected_sequence: Optional[Int]
    ) raises -> Bool:
        var latest = -1
        var thread_id = checkpoint.levels[0].thread_id
        if thread_id in self._logs:
            latest = len(self._logs[thread_id]) - 1
        if expected_sequence and expected_sequence.value() != latest:
            return False
        self.save(checkpoint^)
        return True

    def log(self, thread_id: String) raises -> List[Checkpoint]:
        """Every checkpoint saved for the thread, oldest first; empty if it has none.
        """
        if thread_id not in self._logs:
            return List[Checkpoint]()
        return self._logs[thread_id].copy()

    def thread_count(self) -> Int:
        """How many threads have a checkpoint."""
        return len(self._logs)

    def list_threads(self, query: ThreadQuery) raises -> ThreadPage:
        var latest = List[CheckpointLogEntry]()
        for entry in self._logs.items():
            ref log = entry.value
            latest.append(
                CheckpointLogEntry(len(log) - 1, log[len(log) - 1].copy())
            )
        return _page_from_latest(latest^, query)

    def get_log(
        self, thread_id: String, after_sequence: Optional[Int], limit: Int
    ) raises -> CheckpointLogPage:
        _check_limit(limit)
        var entries = List[CheckpointLogEntry]()
        if thread_id in self._logs:
            ref log = self._logs[thread_id]
            var start = 0
            if after_sequence:
                start = max(after_sequence.value() + 1, 0)
            for sequence in range(start, min(len(log), start + limit)):
                entries.append(
                    CheckpointLogEntry(sequence, log[sequence].copy())
                )
        return CheckpointLogPage(entries^, limit)
