from std.testing import (
    TestSuite,
    assert_equal,
    assert_true,
    assert_false,
    assert_raises,
)

from strata import (
    JSON_ARRAY,
    JSON_NULL,
    JSON_OBJECT,
    json_equal,
    json_string,
    json_text,
    parse_json,
)


def test_scalars() raises:
    assert_equal(parse_json("null").kind(0), JSON_NULL)
    var t = parse_json(" true ")
    assert_true(t.boolean(t.root))
    var f = parse_json("false")
    assert_false(f.boolean(f.root))
    var s = parse_json('"hello"')
    assert_equal(s.string(s.root), "hello")


def test_numbers_keep_their_text() raises:
    var doc = parse_json("[0, -12, 1.50, 2e10, -3.25E-2]")
    assert_equal(doc.len(doc.root), 5)
    assert_equal(doc.int(doc.item(doc.root, 0)), 0)
    assert_equal(doc.int(doc.item(doc.root, 1)), -12)
    assert_equal(doc.number_text(doc.item(doc.root, 2)), "1.50")
    assert_equal(doc.float(doc.item(doc.root, 2)), 1.5)
    assert_equal(doc.number_text(doc.item(doc.root, 4)), "-3.25E-2")
    with assert_raises(contains="expected an integer"):
        _ = doc.int(doc.item(doc.root, 2))


def test_nested_objects_and_arrays() raises:
    var doc = parse_json(
        '{"entry_point": "A", "nodes": [{"name": "A"}, {"name": "B"}],'
        ' "metadata": null, "empty": {}, "none": []}'
    )
    var root = doc.root
    assert_equal(doc.kind(root), JSON_OBJECT)
    assert_equal(doc.len(root), 5)
    assert_equal(doc.key(root, 0), "entry_point")
    assert_equal(doc.string(doc.get(root, "entry_point")), "A")
    var nodes = doc.get(root, "nodes")
    assert_equal(doc.kind(nodes), JSON_ARRAY)
    assert_equal(doc.string(doc.get(doc.item(nodes, 1), "name")), "B")
    assert_true(doc.is_null(doc.get(root, "metadata")))
    assert_equal(doc.len(doc.get(root, "empty")), 0)
    assert_equal(doc.len(doc.get(root, "none")), 0)
    assert_equal(doc.find(root, "missing"), -1)
    with assert_raises(contains="missing field 'missing'"):
        _ = doc.get(root, "missing")
    with assert_raises(contains="expected a string, found an array"):
        _ = doc.string(nodes)


def test_string_escapes() raises:
    var doc = parse_json(
        '"q\\"b\\\\s\\/n\\nt\\tu\\u00e9 pair\\ud83d\\ude00 raw é"'
    )
    assert_equal(doc.string(doc.root), 'q"b\\s/n\nt\tué pair😀 raw é')


def test_rejects_invalid_json() raises:
    with assert_raises(contains="unexpected end of input"):
        _ = parse_json("")
    with assert_raises(contains="expected a value"):
        _ = parse_json("[1, 2,]")
    with assert_raises(contains="expected a key"):
        _ = parse_json('{"a": 1,}')
    with assert_raises(contains="leading zero"):
        _ = parse_json("01")
    with assert_raises(contains="after a decimal point"):
        _ = parse_json("1.")
    with assert_raises(contains="unescaped control character"):
        _ = parse_json('"a\tb"')
    with assert_raises(contains="unterminated string"):
        _ = parse_json('"abc')
    with assert_raises(contains="low surrogate"):
        _ = parse_json('"\\ud83d"')
    with assert_raises(contains="invalid escape"):
        _ = parse_json('"\\x"')
    with assert_raises(contains="after the value"):
        _ = parse_json("{} {}")
    with assert_raises(contains="expected true"):
        _ = parse_json("tru")


def test_errors_say_where() raises:
    with assert_raises(contains="line 3, column 8"):
        _ = parse_json('{\n  "a": 1,\n  "b": ?\n}')


def test_limits_nesting() raises:
    var ok = String()
    var too_deep = String()
    for _ in range(128):
        ok += "["
    for _ in range(128):
        ok += "]"
    _ = parse_json(ok)
    for _ in range(129):
        too_deep += "["
    with assert_raises(contains="nested more than 128 levels"):
        _ = parse_json(too_deep)


def test_strings_are_escaped_as_serde_json_escapes_them() raises:
    assert_equal(json_string("plain"), '"plain"')
    assert_equal(json_string('say "hi"'), '"say \\"hi\\""')
    assert_equal(json_string("a\\b"), '"a\\\\b"')
    assert_equal(
        json_string("\n\r\t" + chr(0x08) + chr(0x0C)), '"\\n\\r\\t\\b\\f"'
    )
    assert_equal(json_string(chr(0x01) + chr(0x1F)), '"\\u0001\\u001f"')
    # Slashes and everything past ASCII are written as they are.
    assert_equal(json_string("a/b é 🦀"), '"a/b é 🦀"')
    assert_equal(json_string(""), '""')


def test_a_written_string_reads_back_as_it_was() raises:
    var text = 'q"b\\s/n\nc' + chr(0x01) + "é🦀"
    var doc = parse_json(json_string(text))
    assert_equal(doc.string(doc.root), text)


def test_values_are_written_compact_with_numbers_as_they_were() raises:
    var doc = parse_json(
        '{ "a" : [1.50, -0, 2e10, true, null], "b": {"c": "d"}, "e": [] }'
    )
    assert_equal(
        json_text(doc, doc.root),
        '{"a":[1.50,-0,2e10,true,null],"b":{"c":"d"},"e":[]}',
    )


def test_equality_ignores_member_order_but_not_number_text() raises:
    var a = parse_json('{"x": 1, "y": [1, {"z": null}]}')
    var b = parse_json('{"y": [1, {"z": null}], "x": 1}')
    var c = parse_json('{"x": 1.0, "y": [1, {"z": null}]}')
    var d = parse_json('{"x": 1, "y": [{"z": null}, 1]}')
    var e = parse_json('{"x": 1}')
    assert_true(json_equal(a, a.root, b, b.root))
    assert_false(json_equal(a, a.root, c, c.root))
    assert_false(json_equal(a, a.root, d, d.root))
    assert_false(json_equal(a, a.root, e, e.root))
    assert_false(json_equal(e, e.root, a, a.root))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
