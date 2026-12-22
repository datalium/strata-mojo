"""What a fallible node's failure is, and what the engine does about it: a port of `NodeError`,
`RecoveryPolicy`, `RetryBackoff`, `BackoffJitter` and `NodeFailure` from Rust's
`strata-core/src/graph.rs` at Strata v1.0.0 (`design/04-Error-Recovery.md`,
`design/25-Retry-Backoff.md`).

- A fallible node (`StateGraph.add_fallible_node`) raises a `NodeError`: `transient` (worth
  retrying), `fatal` (not), or `transient_after` (worth retrying, after a hinted wait).
- `RecoveryPolicy` says what the engine does then: `retry(n)` retries a transient failure up to
  `n` more times, each attempt from the state the node started with; `with_backoff` waits before
  each retry; `with_fallback(node)` goes on at `node` once retrying can't help, with the state
  as it was before the failed node started. The default retries nothing and has no fallback.
- `NodeFailure` is why a node failed, as the fallback node sees it in
  `NodeContext.last_failure()`.

Durations are whole milliseconds, where Rust has a `Duration`: Mojo 1.2 has no duration type.
"""

from std.time import perf_counter_ns

comptime TRANSIENT = "transient"
"""A `NodeError`'s kind when retrying may help, and a failed checkpoint's `error_kind` then."""
comptime FATAL = "fatal"
"""A `NodeError`'s kind when retrying can't help, and a failed checkpoint's `error_kind` then."""
comptime RETRY_AFTER_KEY = "strata.retry_after_ms"
"""The failed checkpoint's `metadata` key holding a hinted final failure's hint, in whole
milliseconds, as Rust's `RETRY_AFTER_KEY`."""


@fieldwise_init
struct NodeError(Copyable, Equatable, Writable):
    """Why a fallible node failed: `transient`, `fatal`, or `transient_after` a hinted wait, as
    Rust's `NodeError::Transient`, `Fatal` and `TransientAfter`. Writes itself as its message.
    """

    var _kind: String
    var _message: String
    var _retry_after_ms: Optional[Int]

    @staticmethod
    def transient(message: String) -> Self:
        """A failure worth retrying."""
        return Self(TRANSIENT, message, None)

    @staticmethod
    def fatal(message: String) -> Self:
        """A failure no retry can help: the policy goes straight to its fallback, or fails.
        """
        return Self(FATAL, message, None)

    @staticmethod
    def transient_after(message: String, retry_after_ms: Int) -> Self:
        """A transient failure whose cause asked to be retried after `retry_after_ms`
        milliseconds: a policy with a backoff waits that long instead of its own delay, up to
        its `max`."""
        return Self(TRANSIENT, message, retry_after_ms)

    def message(self) -> String:
        return self._message

    def is_transient(self) -> Bool:
        """`transient` or `transient_after`: worth retrying."""
        return self._kind == TRANSIENT

    def kind(self) -> String:
        """`TRANSIENT` or `FATAL`, as a failed checkpoint's `error_kind` says it.
        """
        return self._kind

    def retry_after_ms(self) -> Optional[Int]:
        """The hint a `transient_after` carries, in milliseconds; None for any other.
        """
        return self._retry_after_ms

    def __eq__(self, other: Self) -> Bool:
        return (
            self._kind == other._kind
            and self._message == other._message
            and self._retry_after_ms == other._retry_after_ms
        )

    def write_to[W: Writer](self, mut writer: W):
        writer.write(self._message)


@fieldwise_init
struct BackoffJitter(Copyable, Equatable, ImplicitlyCopyable, Writable):
    """How a `RetryBackoff` delay is jittered: `full()` (the default) draws it uniformly from
    `[0, d]`, `equal()` from `[d/2, d]`, and `none()` takes exactly `d`."""

    var _name: String

    @staticmethod
    def full() -> Self:
        return Self("full")

    @staticmethod
    def equal() -> Self:
        return Self("equal")

    @staticmethod
    def none() -> Self:
        return Self("none")

    def __eq__(self, other: Self) -> Bool:
        return self._name == other._name

    def write_to[W: Writer](self, mut writer: W):
        writer.write(self._name)


@fieldwise_init
struct RetryBackoff(Copyable):
    """Exponential backoff between retries: the n-th retry waits `d = initial_ms × 2^(n−1)`,
    capped at `max_ms`, jittered by `jitter`. A failure with a hint (`NodeError.transient_after`)
    waits the hint instead, capped at `max_ms` and not jittered. Constant backoff is
    `initial_ms == max_ms`. `compile()` refuses a `max_ms` below `initial_ms`.
    """

    var initial_ms: Int
    var max_ms: Int
    var jitter: BackoffJitter

    def delay_before(
        self, retry: Int, hint_ms: Optional[Int], sample: Float64
    ) -> Int:
        """The wait in milliseconds before the `retry`-th retry (1-based) after a failure that
        carried `hint_ms`, with `sample` (uniform in `[0, 1)`) as the jitter, as Rust's
        `delay_before`."""
        if hint_ms:
            return min(hint_ms.value(), self.max_ms)
        var ceiling = self._ceiling(retry)
        if self.jitter == BackoffJitter.full():
            return Int(Float64(ceiling) * sample)
        if self.jitter == BackoffJitter.equal():
            var half = ceiling // 2
            return half + Int(Float64(half) * sample)
        return ceiling

    def _ceiling(self, retry: Int) -> Int:
        """`initial_ms × 2^(retry−1)`, saturating at `max_ms`."""
        var delay = self.initial_ms
        var doubled = 1
        while doubled < retry and delay != 0 and delay < self.max_ms:
            delay *= 2
            doubled += 1
        return min(delay, self.max_ms)


struct RecoveryPolicy(Copyable):
    """What the engine does when a fallible node fails, as Rust's `RecoveryPolicy`:

    - A transient failure is retried up to `max_retries` more times, each attempt from the same
      committed state, after the `backoff` delay if there is one.
    - Once retries are exhausted, or at once for a fatal failure, the run goes on at `fallback`
      if there is one, with the state as it was before the failed node started, and the
      fallback's `NodeContext.last_failure()` says why.
    - With no fallback the run fails (`NodeFailed`), and a run of a thread saves a `failed`
      checkpoint.

    The default retries nothing, waits for nothing and has no fallback."""

    var max_retries: Int
    var fallback: Optional[String]
    var backoff: Optional[RetryBackoff]
    """How long to wait before each retry. None (the default): retries start at once, and a
    failure's hint is ignored."""

    def __init__(out self):
        self.max_retries = 0
        self.fallback = None
        self.backoff = None

    @staticmethod
    def retry(max_retries: Int) -> Self:
        """Retry a transient failure up to `max_retries` more times."""
        var policy = Self()
        policy.max_retries = max_retries
        return policy^

    def with_fallback(var self, node: String) -> Self:
        """Go on at `node` once the node can't be recovered by retrying."""
        self.fallback = node
        return self^

    def with_backoff(
        var self, initial_ms: Int, max_ms: Int, jitter: BackoffJitter
    ) -> Self:
        """Wait before each retry: the n-th waits `initial_ms × 2^(n−1)`, capped at `max_ms` and
        jittered, or the failure's hint capped at `max_ms` when it has one. `compile()` refuses
        a `max_ms` below `initial_ms`."""
        self.backoff = RetryBackoff(initial_ms, max_ms, jitter)
        return self^


@fieldwise_init
struct NodeFailure(Copyable):
    """Why a node failed, as the fallback its `RecoveryPolicy` went on at sees it
    (`NodeContext.last_failure()`): the final failure, the one that made the policy give up.
    """

    var node: String
    """The node that failed, by its own name."""
    var node_path: String
    """Its qualified name: its name, under the subgraph node's path inside a subgraph."""
    var error: NodeError
    """The final failure. For a parallel group, the combined failure of its branches."""
    var attempts: Int
    """Attempts made, retries included."""
    var timed_out: Bool
    """Whether the final attempt ran over the node's timeout."""

    def __init__(out self, node: String, error: NodeError):
        """A failure of `node` (also its path) after one attempt, for a context built by hand.
        """
        self.node = node
        self.node_path = node
        self.error = error.copy()
        self.attempts = 1
        self.timed_out = False

    def with_node_path(var self, path: String) -> Self:
        self.node_path = path
        return self^

    def with_attempts(var self, attempts: Int) -> Self:
        self.attempts = attempts
        return self^


def _jitter_sample() -> Float64:
    """A sample uniform in `[0, 1)` for backoff jitter, different on each call: the monotonic
    clock's nanoseconds, mixed by SplitMix64."""
    var z = UInt64(perf_counter_ns()) + 0x9E3779B97F4A7C15
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
    z = (z ^ (z >> 27)) * 0x94D049BB133111EB
    z = z ^ (z >> 31)
    return Float64(z >> 11) / Float64(UInt64(1) << 53)
