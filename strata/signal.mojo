"""A human's answer to a thread that waits: what `CompiledGraph.resume` takes.

A port of Rust's `HumanSignal` (`strata-core/src/checkpoint.rs`, at Strata v1.0.0), for the
innermost level only: Rust's `LevelSignals`, which address outer levels of a nested checkpoint, and
its event and timer wakes, aren't here yet.

- `is_approved` and `reviewer` are recorded as the checkpoint's `decision` when the resume answers
  an interrupt boundary. A resume of a failed or cancelled checkpoint records nothing.
- Each override replaces a top-level field of the state before it is read back, with its JSON
  type. `with_override` takes a `String` (written as a JSON string, as Rust's `with_override(key,
  "text")`), an `Int`, a `Float64` or a `Bool`; `with_json_override` takes any JSON text (an
  object, a list, `null`). A `Float64` that isn't finite is written as `null`, as serde_json's
  `Value::from` does. Setting a key again replaces it.
- The decision keeps the overrides as a JSON object, its keys sorted, as Rust writes them.
"""

from std.collections import Dict
from std.math import isfinite

from strata.json import (
    JSON_OBJECT,
    json_string,
    json_text,
    parse_json,
)


struct HumanSignal(Copyable):
    """The human's answer. `HumanSignal()` approves nothing, names no reviewer and overrides
    nothing, as Rust's `HumanSignal::default()`."""

    var is_approved: Bool
    """At a boundary, whether the human approved. Rust takes a reject route on `false`; Mojo has
    no reject routes yet, so here it is only recorded."""
    var reviewer: String
    """Who answered: an identity such as a user id or an email address, never a credential. It is
    kept in checkpoints."""
    var overrides: Dict[String, String]
    """Each override's JSON text, by the top-level field it replaces."""

    def __init__(out self):
        self.is_approved = False
        self.reviewer = String()
        self.overrides = Dict[String, String]()

    def __init__(out self, is_approved: Bool, reviewer: String):
        self.is_approved = is_approved
        self.reviewer = reviewer
        self.overrides = Dict[String, String]()

    @staticmethod
    def approve(reviewer: String) -> Self:
        """An approval by `reviewer`, with no overrides."""
        return Self(True, reviewer)

    @staticmethod
    def reject(reviewer: String) -> Self:
        """A rejection by `reviewer`, with no overrides."""
        return Self(False, reviewer)

    def with_override(var self, key: String, value: String) -> Self:
        """This signal, with `key` set to `value` as a JSON string."""
        self.overrides[key] = json_string(value)
        return self^

    def with_override(var self, key: String, value: Int) -> Self:
        self.overrides[key] = String(value)
        return self^

    def with_override(var self, key: String, value: Float64) -> Self:
        """A value that isn't finite is written as `null`, as serde_json writes it.
        """
        self.overrides[key] = String(value) if isfinite(value) else "null"
        return self^

    def with_override(var self, key: String, value: Bool) -> Self:
        self.overrides[key] = "true" if value else "false"
        return self^

    def with_json_override(var self, key: String, json: String) -> Self:
        """This signal, with `key` set to the JSON value `json`. Text that isn't JSON refuses the
        resume, before anything is changed."""
        self.overrides[key] = json
        return self^

    def effective_overrides(self) raises -> List[Tuple[String, String]]:
        """Every override as compact JSON, sorted by key. Raises, naming the key, for text that
        isn't JSON."""
        var keys = List[String]()
        for key in self.overrides.keys():
            keys.append(key)
        sort(keys)
        var effective = List[Tuple[String, String]]()
        for key in keys:
            var text = self.overrides.get(key, String())
            try:
                var doc = parse_json(text)
                effective.append((key, json_text(doc, doc.root)))
            except e:
                raise Error("override '" + key + "' is not JSON: " + String(e))
        return effective^

    def overrides_json(self) raises -> String:
        """The overrides as a compact JSON object, sorted by key: a decision's `overrides`.
        """
        var out = String("{")
        var effective = self.effective_overrides()
        for i in range(len(effective)):
            if i > 0:
                out += ","
            out += json_string(effective[i][0]) + ":" + effective[i][1]
        out += "}"
        return out^


def _apply_overrides(
    frozen_state: String, overrides: List[Tuple[String, String]]
) raises -> String:
    """`frozen_state` with each override in place of its top-level member, or after the others
    when the state has none by that name, as Rust's `apply_overrides` merges them. A state that
    isn't an object is left as it is."""
    if len(overrides) == 0:
        return frozen_state
    var doc = parse_json(frozen_state)
    if doc.kind(doc.root) != JSON_OBJECT:
        return frozen_state
    var applied = List[Bool]()
    for _ in range(len(overrides)):
        applied.append(False)
    var out = String("{")
    for i in range(doc.len(doc.root)):
        if i > 0:
            out += ","
        var key = doc.key(doc.root, i)
        out += json_string(key) + ":"
        var replaced = False
        for j in range(len(overrides)):
            if overrides[j][0] == key:
                out += overrides[j][1]
                applied[j] = True
                replaced = True
                break
        if not replaced:
            out += json_text(doc, doc.item(doc.root, i))
    for j in range(len(overrides)):
        if not applied[j]:
            if out.byte_length() > 1:
                out += ","
            out += json_string(overrides[j][0]) + ":" + overrides[j][1]
    out += "}"
    return out^
