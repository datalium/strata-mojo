"""What `StateGraph.compile_with` takes besides the graph: `CompileOptions`.

A port of the parts of Rust's `CompileOptions` (`strata-core/src/graph.rs`) this engine has, at
Strata v1.0.0: the hop limit, the graph's identity and a migration. `strata.graph` says what each
does to a run.
"""

from strata.checkpoint import Checkpoint, GraphIdentity


comptime HOPS_KEY = "strata.hops"
"""The checkpoint metadata key holding the nodes a level started before its checkpoint's node.
"""


comptime Migration = def(var Checkpoint) thin raises -> Optional[Checkpoint]
"""Takes a checkpoint another version of a graph wrote (`CompileOptions.with_migration`): the
checkpoint as this version resumes it, or None to refuse it."""


struct CompileOptions(Copyable):
    """What `compile_with` takes besides the graph."""

    var max_node_hops: Optional[Int]
    """The loop circuit breaker: the most nodes one run may start. None for no limit."""
    var graph_id: Optional[String]
    """The graph's id (`design/31-Graph-Identity.md`), written on every checkpoint it writes."""
    var graph_version: Optional[String]
    """The version of `graph_id`, free text compared exactly."""
    var migration: Optional[Migration]
    """Takes another version's thread; with none, another version's thread is refused."""

    def __init__(out self):
        self.max_node_hops = Optional[Int]()
        self.graph_id = None
        self.graph_version = None
        self.migration = None

    def with_max_node_hops(var self, limit: Int) -> Self:
        self.max_node_hops = limit
        return self^

    def with_graph_id(var self, id: String) -> Self:
        """The graph's identity, as Rust's `with_graph_id`: written on every checkpoint the graph
        writes, and checked when it resumes a thread. Must not be blank."""
        self.graph_id = id
        return self^

    def with_graph_version(var self, version: String) -> Self:
        """The version of `with_graph_id`, free text compared exactly: a thread another version
        wrote is refused unless the migration takes it. Needs an id; must not be blank.
        """
        self.graph_version = version
        return self^

    def with_migration(var self, migrate: Migration) -> Self:
        """Takes a thread another version of this graph wrote, as Rust's `with_migration`: it is
        given the stored checkpoint, and returns it as this version resumes it (it may rename
        the node it resumes at, or reshape its state), or None to refuse it. The engine keeps
        the stored thread id and gives it this graph's identity. It runs before anything is
        written, so it must not do anything else. One that raises refuses the thread too, with
        its message. Needs an id."""
        self.migration = migrate
        return self^

    def identity(self) raises -> Optional[GraphIdentity]:
        """The identity these options give a graph, as Rust's `CompileOptions::identity`:
        raises, with Rust's messages, for a blank id or version, or a version or a migration
        without an id."""
        if not self.graph_id:
            if self.graph_version:
                raise Error("graph_version needs a graph_id")
            if self.migration:
                raise Error("a migration needs a graph_id")
            return None
        if _is_blank(self.graph_id.value()):
            raise Error("graph_id must not be blank")
        if self.graph_version and _is_blank(self.graph_version.value()):
            raise Error("graph_version must not be blank")
        return GraphIdentity(self.graph_id.value(), self.graph_version)


def _is_blank(text: String) -> Bool:
    """Empty, or only whitespace, as Rust's `trim().is_empty()` sees it for ASCII.
    """
    for byte in text.as_bytes():
        var b = Int(byte)
        if (
            b != ord(" ")
            and b != ord("\t")
            and b != ord("\n")
            and b != ord("\r")
        ):
            if b != 0x0B and b != 0x0C:
                return False
    return True
