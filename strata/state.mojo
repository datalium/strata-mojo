"""A graph's state as JSON: what a checkpoint's `frozen_state` holds.

Rust writes a state with serde and .NET with System.Text.Json. Mojo has neither, so this walks a
state struct's fields with Mojo's reflection, at compile time: each field becomes a JSON member
named after it, in the order the struct declares them, as serde writes a struct.

A field may be a `String`, `Int`, `Float64` or `Bool`; a `List` or an `Optional` of one of those;
another struct whose fields follow the same rules; or a type that conforms to `JsonField` and
writes and reads itself (a list of structs, say). Any other field type is a compile error that
names it. An empty `Optional` is written as `null`, and read from `null` or a missing member, as
serde does. A `Float64` that is not finite can't be written, since JSON has no number for it.

Reading fills a default state (`S()`) field by field, so the state type is `Defaultable`. Members
the state has no field for are ignored, as serde ignores them.

Reflection is marked incomplete in Mojo 1.2, and it names `Int` and `Float64` as SIMD types, so
the supported types are matched by name. A Mojo release that changes those names breaks this
module's tests, not a run.
"""

from std.math import isfinite

from strata.json import (
    JSON_ARRAY,
    JSON_OBJECT,
    JsonDocument,
    json_string,
    _kind_name,
    parse_json,
)


trait JsonField:
    """A field type that writes and reads its own JSON."""

    def write_json(self, mut out: String) raises:
        """Appends this value to `out` as JSON."""
        ...

    def read_json(mut self, doc: JsonDocument, node: Int) raises:
        """Sets this value from the JSON value at `node`."""
        ...


def state_to_json[S: AnyType](state: S) raises -> String:
    """`state` as compact JSON."""
    var out = String()
    _write_value(state, out)
    return out^


def state_from_json[
    S: Defaultable & Movable & Deinitable
](doc: JsonDocument, node: Int) raises -> S:
    """A state read from the JSON object at `node`. Errors name the field (`inner.score: ...`).
    """
    var state = S()
    _read_value(state, doc, node, String())
    return state^


def parse_state[
    S: Defaultable & Movable & Deinitable
](text: String) raises -> S:
    """A state read from a JSON text."""
    var doc = parse_json(text)
    return state_from_json[S](doc, doc.root)


# The names reflection gives the supported types.
comptime _STRING = "String"
comptime _INT = "SIMD[DType.int, 1]"
comptime _FLOAT = "SIMD[DType.float64, 1]"
comptime _BOOL = "Bool"
comptime _OPTIONAL = "std.collections.optional.Optional["


def _write_value[T: AnyType](ref value: T, mut out: String) raises:
    comptime name = reflect[T].name()
    comptime if conforms_to(T, JsonField):
        value.write_json(out)
    elif name == _STRING:
        out += json_string(rebind[String](value))
    elif name == _INT:
        out += String(rebind[Int](value))
    elif name == _FLOAT:
        var number = rebind[Float64](value)
        if not isfinite(number):
            raise Error(
                "a Float64 of " + String(number) + " can't be written as JSON"
            )
        out += String(number)
    elif name == _BOOL:
        out += "true" if rebind[Bool](value) else "false"
    elif name == "List[" + _STRING + "]":
        _write_list(rebind[List[String]](value), out)
    elif name == "List[" + _INT + "]":
        _write_list(rebind[List[Int]](value), out)
    elif name == "List[" + _FLOAT + "]":
        _write_list(rebind[List[Float64]](value), out)
    elif name == "List[" + _BOOL + "]":
        _write_list(rebind[List[Bool]](value), out)
    elif name == _OPTIONAL + _STRING + "]":
        _write_optional(rebind[Optional[String]](value), out)
    elif name == _OPTIONAL + _INT + "]":
        _write_optional(rebind[Optional[Int]](value), out)
    elif name == _OPTIONAL + _FLOAT + "]":
        _write_optional(rebind[Optional[Float64]](value), out)
    elif name == _OPTIONAL + _BOOL + "]":
        _write_optional(rebind[Optional[Bool]](value), out)
    elif name.startswith("List[") or name.startswith(_OPTIONAL):
        comptime assert False, (
            "a state field of type "
            + name
            + " needs a JsonField type to write itself"
        )
    elif reflect[T].is_struct():
        comptime names = reflect[T].field_names()
        out += "{"
        comptime for i in range(reflect[T].field_count()):
            comptime if i > 0:
                out += ","
            out += json_string(String(comptime (names[i])))
            out += ":"
            _write_value(reflect[T].field_ref[i](value), out)
        out += "}"
    else:
        comptime assert False, (
            "a state field of type " + name + " can't be written as JSON"
        )


def _write_list[E: Copyable](items: List[E], mut out: String) raises:
    out += "["
    for i in range(len(items)):
        if i > 0:
            out += ","
        _write_value(items[i], out)
    out += "]"


def _write_optional[E: Copyable](item: Optional[E], mut out: String) raises:
    if item:
        _write_value(item.value(), out)
    else:
        out += "null"


def _at(path: String, message: String) -> Error:
    if path.byte_length() == 0:
        return Error(message)
    return Error(path + ": " + message)


def _read_value[
    T: AnyType
](mut value: T, doc: JsonDocument, node: Int, path: String) raises:
    comptime name = reflect[T].name()
    comptime if conforms_to(T, JsonField):
        try:
            value.read_json(doc, node)
        except e:
            raise _at(path, String(e))
    elif name == _STRING:
        Pointer(to=value).unsafe_bitcast[String]()[] = _read_string(
            doc, node, path
        )
    elif name == _INT:
        Pointer(to=value).unsafe_bitcast[Int]()[] = _read_int(doc, node, path)
    elif name == _FLOAT:
        Pointer(to=value).unsafe_bitcast[Float64]()[] = _read_float(
            doc, node, path
        )
    elif name == _BOOL:
        Pointer(to=value).unsafe_bitcast[Bool]()[] = _read_bool(doc, node, path)
    elif name == "List[" + _STRING + "]":
        var items = List[String]()
        for i in range(_array_len(doc, node, path)):
            items.append(_read_string(doc, doc.item(node, i), _index(path, i)))
        Pointer(to=value).unsafe_bitcast[List[String]]()[] = items^
    elif name == "List[" + _INT + "]":
        var items = List[Int]()
        for i in range(_array_len(doc, node, path)):
            items.append(_read_int(doc, doc.item(node, i), _index(path, i)))
        Pointer(to=value).unsafe_bitcast[List[Int]]()[] = items^
    elif name == "List[" + _FLOAT + "]":
        var items = List[Float64]()
        for i in range(_array_len(doc, node, path)):
            items.append(_read_float(doc, doc.item(node, i), _index(path, i)))
        Pointer(to=value).unsafe_bitcast[List[Float64]]()[] = items^
    elif name == "List[" + _BOOL + "]":
        var items = List[Bool]()
        for i in range(_array_len(doc, node, path)):
            items.append(_read_bool(doc, doc.item(node, i), _index(path, i)))
        Pointer(to=value).unsafe_bitcast[List[Bool]]()[] = items^
    elif name == _OPTIONAL + _STRING + "]":
        var item = Optional[String]()
        if node >= 0 and not doc.is_null(node):
            item = _read_string(doc, node, path)
        Pointer(to=value).unsafe_bitcast[Optional[String]]()[] = item^
    elif name == _OPTIONAL + _INT + "]":
        var item = Optional[Int]()
        if node >= 0 and not doc.is_null(node):
            item = _read_int(doc, node, path)
        Pointer(to=value).unsafe_bitcast[Optional[Int]]()[] = item
    elif name == _OPTIONAL + _FLOAT + "]":
        var item = Optional[Float64]()
        if node >= 0 and not doc.is_null(node):
            item = _read_float(doc, node, path)
        Pointer(to=value).unsafe_bitcast[Optional[Float64]]()[] = item
    elif name == _OPTIONAL + _BOOL + "]":
        var item = Optional[Bool]()
        if node >= 0 and not doc.is_null(node):
            item = _read_bool(doc, node, path)
        Pointer(to=value).unsafe_bitcast[Optional[Bool]]()[] = item
    elif name.startswith("List[") or name.startswith(_OPTIONAL):
        comptime assert False, (
            "a state field of type "
            + name
            + " needs a JsonField type to read itself"
        )
    elif reflect[T].is_struct():
        comptime names = reflect[T].field_names()
        if doc.kind(node) != JSON_OBJECT:
            raise _at(
                path, "expected an object, found " + _kind_name(doc.kind(node))
            )
        comptime for i in range(reflect[T].field_count()):
            var field = String(comptime (names[i]))
            comptime field_type = reflect[T].FieldAt[i].T
            var member = doc.find(node, field)
            var field_path = (
                field if path.byte_length() == 0 else path + "." + field
            )
            comptime if reflect[field_type].name().startswith(_OPTIONAL):
                _read_value(
                    reflect[T].field_ref[i](value), doc, member, field_path
                )
            else:
                if member < 0:
                    raise _at(path, "missing field '" + field + "'")
                _read_value(
                    reflect[T].field_ref[i](value), doc, member, field_path
                )
    else:
        comptime assert False, (
            "a state field of type " + name + " can't be read from JSON"
        )


def _index(path: String, i: Int) -> String:
    return path + "[" + String(i) + "]"


def _array_len(doc: JsonDocument, node: Int, path: String) raises -> Int:
    if doc.kind(node) != JSON_ARRAY:
        raise _at(
            path, "expected an array, found " + _kind_name(doc.kind(node))
        )
    return doc.len(node)


def _read_string(doc: JsonDocument, node: Int, path: String) raises -> String:
    try:
        return doc.string(node)
    except e:
        raise _at(path, String(e))


def _read_int(doc: JsonDocument, node: Int, path: String) raises -> Int:
    try:
        return doc.int(node)
    except e:
        raise _at(path, String(e))


def _read_float(doc: JsonDocument, node: Int, path: String) raises -> Float64:
    try:
        return doc.float(node)
    except e:
        raise _at(path, String(e))


def _read_bool(doc: JsonDocument, node: Int, path: String) raises -> Bool:
    try:
        return doc.boolean(node)
    except e:
        raise _at(path, String(e))
