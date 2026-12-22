"""Why a run failed: `StrataError`, and its kinds, named after Rust's `StrataError` variants.

A port of the variants of Rust's `StrataError` (`strata-core/src/lib.rs`) that a run of this
engine can end with, at Strata v1.0.0. `strata.graph` says when each happens.
"""


comptime NODE_FAILED = "NodeFailed"


comptime NO_MATCHING_EDGE = "NoMatchingEdge"


comptime HOP_LIMIT_EXCEEDED = "HopLimitExceeded"


comptime STORE = "Store"


comptime EXECUTION_ABORTED = "ExecutionAborted"


comptime NODE_NOT_FOUND = "NodeNotFound"


@fieldwise_init
struct StrataError(Copyable, Writable):
    """Why a run failed. `kind` is one of `NODE_FAILED`, `NO_MATCHING_EDGE`,
    `HOP_LIMIT_EXCEEDED`, `STORE`, `EXECUTION_ABORTED` or `NODE_NOT_FOUND`, named after Rust's `StrataError`
    variants; `node` is the node it happened at. `attempts` is set for `NODE_FAILED`, `hops` and `limit` for `HOP_LIMIT_EXCEEDED`, and each
    is 0 otherwise. Writes itself as Rust's `Display` does."""

    var kind: String
    var node: String
    var message: String
    var attempts: Int
    var hops: Int
    var limit: Int

    @staticmethod
    def node_failed(node: String, attempts: Int, message: String) -> Self:
        return Self(NODE_FAILED, node, message, attempts, 0, 0)

    @staticmethod
    def no_matching_edge(node: String) -> Self:
        return Self(
            NO_MATCHING_EDGE,
            node,
            "no outgoing edge condition matched for node '" + node + "'",
            0,
            0,
            0,
        )

    @staticmethod
    def hop_limit_exceeded(node: String, hops: Int, limit: Int) -> Self:
        return Self(
            HOP_LIMIT_EXCEEDED,
            node,
            "hop limit of "
            + String(limit)
            + " reached: node '"
            + node
            + "' would be hop "
            + String(hops + 1),
            0,
            hops,
            limit,
        )

    @staticmethod
    def store(node: String, message: String) -> Self:
        """The store raised `message` while saving the run's checkpoint at `node`.
        """
        return Self(STORE, node, message, 0, 0, 0)

    @staticmethod
    def execution_aborted(node: String, message: String) -> Self:
        """The run couldn't go on, for a reason no node gave: a resume refused, a state that
        can't be written. `node` is empty when no node was reached."""
        return Self(EXECUTION_ABORTED, node, message, 0, 0, 0)

    @staticmethod
    def node_not_found(node: String) -> Self:
        return Self(
            NODE_NOT_FOUND, node, "node '" + node + "' not found", 0, 0, 0
        )

    def write_to[W: Writer](self, mut writer: W):
        writer.write(self.message)
