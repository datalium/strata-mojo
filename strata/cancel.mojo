"""Cancelling a run: a token a caller cancels, and a node is told about, as Rust's
`CancellationToken` (tokio_util's, which Strata re-exports) and `design/17-Async-Execution.md`.

A `CancellationToken` is one flag that every copy of it shares. `cancel()` sets it, from any
thread, and every copy then `is_cancelled()`. It can't be set back. A run, resume or end blocks
the thread that calls it (this engine has no `async`), so the caller cancels it from another
thread: a server's request handler, a watchdog, a signal handler's thread.

Passed in `RunOptions.with_cancellation(token)`, it stops the run: the engine checks it before
each node starts and while each node runs, and a run it stops saves a `cancelled` checkpoint at
the node that was running (or about to start), which a resume re-enters. A node is given a token
of its own in `NodeContext.cancellation()`: cancelled when the engine stops waiting for that
attempt (the run was cancelled, its deadline passed, or the node timed out), so a handler that
checks it can stop its work. Cancelling a node's own token doesn't cancel the run.

The flag lives on the heap, counted: the last copy to go frees it.
"""

from std.atomic import Atomic
from std.ffi import external_call
from std.memory import OpaquePointer, Pointer
from std.os import abort
from std.sys import size_of

# The standard library's own `free`: a second declaration of the C function with another
# signature (`free(Int)`) fails to compile in a program that also uses `std.subprocess`.
from std.sys._libc import free


struct _Flag(Movable):
    """What every copy of a token shares: how many copies there are, and whether it was cancelled.
    """

    var copies: Atomic[Int]
    var cancelled: Atomic[Int]

    def __init__(out self):
        self.copies = Atomic[Int](1)
        self.cancelled = Atomic[Int](0)


struct CancellationToken(Copyable):
    """A flag shared by every copy, set once by `cancel()` and read by `is_cancelled()`, from any
    thread."""

    var _address: Int

    def __init__(out self):
        """A token not yet cancelled."""
        self._address = external_call["malloc", Int](size_of[_Flag]())
        if self._address == 0:
            abort("out of memory")
        self._flag().unsafe_write(_Flag())

    def __init__(out self, *, copy: Self):
        """Another handle on the same flag."""
        self._address = copy._address
        _ = self._flag()[].copies.fetch_add(1)

    def __deinit__(deinit self):
        if self._flag()[].copies.fetch_sub(1) == 1:
            _ = self._flag().unsafe_take_pointee()
            free(OpaquePointer[MutAnyOrigin](unsafe_from_address=self._address))

    def _flag(self) -> Pointer[_Flag, MutAnyOrigin]:
        return Pointer[_Flag, MutAnyOrigin](unsafe_from_address=self._address)

    def cancel(self):
        """Cancels it, and every copy of it. Cancelling it again does nothing.
        """
        self._flag()[].cancelled.store(1)

    def is_cancelled(self) -> Bool:
        """Whether it, or any copy of it, has been cancelled."""
        return self._flag()[].cancelled.load() != 0
