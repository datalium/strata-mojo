"""A small, strict JSON reader (RFC 8259) for Strata's wire formats, and a compact writer.

Mojo's standard library has no JSON, and the engine must read exactly what the Rust and .NET engines
write. A parsed document is a flat list of nodes linked by index: a Mojo type can't hold a list of
itself, and a flat list is cheap to copy and walk.

Numbers keep the text they were written with (`1.50` stays `1.50`), so a value can be written back
unchanged. Duplicate keys are kept in order, and `find` returns the first.

`write_json` / `json_text` write a value back as compact JSON, escaping strings as serde_json
does, and `json_equal` compares two values as serde_json does.
"""

comptime JSON_NULL = 0
comptime JSON_BOOL = 1
comptime JSON_NUMBER = 2
comptime JSON_STRING = 3
comptime JSON_ARRAY = 4
comptime JSON_OBJECT = 5

# The deepest nesting accepted, as serde_json's default recursion limit.
comptime MAX_DEPTH = 128


@fieldwise_init
struct JsonNode(Copyable, Movable):
    """One value. Which fields mean something depends on `kind`."""

    var kind: Int
    """One of the `JSON_*` constants."""
    var text: String
    """A string's value, or a number's literal text as written."""
    var flag: Bool
    """A bool's value."""
    var items: List[Int]
    """An array's items, or an object's values, in order: indices into the document's nodes."""
    var keys: List[String]
    """An object's keys, in order, one per item."""


def _kind_name(kind: Int) -> String:
    if kind == JSON_NULL:
        return "null"
    if kind == JSON_BOOL:
        return "a bool"
    if kind == JSON_NUMBER:
        return "a number"
    if kind == JSON_STRING:
        return "a string"
    if kind == JSON_ARRAY:
        return "an array"
    return "an object"


struct JsonDocument(Movable):
    """A parsed JSON text. Values are addressed by node index, starting from `root`.
    """

    var nodes: List[JsonNode]
    var root: Int

    def __init__(out self):
        self.nodes = List[JsonNode]()
        self.root = -1

    def kind(self, node: Int) -> Int:
        return self.nodes[node].kind

    def is_null(self, node: Int) -> Bool:
        return self.nodes[node].kind == JSON_NULL

    def _expect(self, node: Int, kind: Int) raises:
        if self.nodes[node].kind != kind:
            raise Error(
                "expected "
                + _kind_name(kind)
                + ", found "
                + _kind_name(self.nodes[node].kind)
            )

    def len(self, node: Int) raises -> Int:
        """The number of items in an array, or of members in an object."""
        if self.nodes[node].kind != JSON_ARRAY:
            self._expect(node, JSON_OBJECT)
        return len(self.nodes[node].items)

    def item(self, node: Int, index: Int) raises -> Int:
        """An array's item, or an object's value, by position."""
        var count = self.len(node)
        if index < 0 or index >= count:
            raise Error(
                "index "
                + String(index)
                + " is out of range for "
                + String(count)
                + " items"
            )
        return self.nodes[node].items[index]

    def key(self, node: Int, index: Int) raises -> String:
        """An object's key, by position."""
        self._expect(node, JSON_OBJECT)
        return self.nodes[node].keys[index]

    def find(self, node: Int, key: String) raises -> Int:
        """An object's value for `key`, or -1 if it has none."""
        self._expect(node, JSON_OBJECT)
        ref keys = self.nodes[node].keys
        for i in range(len(keys)):
            if keys[i] == key:
                return self.nodes[node].items[i]
        return -1

    def get(self, node: Int, key: String) raises -> Int:
        """An object's value for `key`. Raises if it has none."""
        var found = self.find(node, key)
        if found < 0:
            raise Error("missing field '" + key + "'")
        return found

    def string(self, node: Int) raises -> String:
        self._expect(node, JSON_STRING)
        return self.nodes[node].text

    def boolean(self, node: Int) raises -> Bool:
        self._expect(node, JSON_BOOL)
        return self.nodes[node].flag

    def number_text(self, node: Int) raises -> String:
        """A number exactly as it was written."""
        self._expect(node, JSON_NUMBER)
        return self.nodes[node].text

    def int(self, node: Int) raises -> Int:
        """A number with no fraction or exponent, as an `Int`."""
        var text = self.number_text(node)
        for b in text.as_bytes():
            var c = Int(b)
            if c == ord(".") or c == ord("e") or c == ord("E"):
                raise Error("expected an integer, found " + text)
        return Int(text)

    def float(self, node: Int) raises -> Float64:
        return Float64(self.number_text(node))


def parse_json(text: String) raises -> JsonDocument:
    """Parses one JSON text. Raises with the line and column of the first error.
    """
    var parser = _Parser(text)
    parser.skip_whitespace()
    var root = parser.parse_value()
    parser.skip_whitespace()
    if parser.pos < parser.size:
        parser.fail("unexpected content after the value")
    var doc = parser^.take()
    doc.root = root
    return doc^


def read_json_file(path: String) raises -> JsonDocument:
    """Reads and parses a JSON file. Errors name the file."""
    var text: String
    with open(path, "r") as f:
        text = f.read()
    try:
        return parse_json(text)
    except e:
        raise Error(path + ": " + String(e))


# Writing.


def json_string(value: String) -> String:
    """`value` as a JSON string, quoted and escaped as serde_json escapes it: `"` and `\\`, the
    short escapes for backspace, form feed, newline, carriage return and tab, `\\u00xx` for the
    other control characters, and everything else as it is."""
    var out = String('"')
    var run_start = 0
    var bytes = value.as_bytes()
    for i in range(len(bytes)):
        var c = Int(bytes[i])
        if c >= 0x20 and c != ord('"') and c != ord("\\"):
            continue
        out += String(value[byte=run_start:i])
        run_start = i + 1
        if c == ord('"'):
            out += '\\"'
        elif c == ord("\\"):
            out += "\\\\"
        elif c == 0x08:
            out += "\\b"
        elif c == 0x0C:
            out += "\\f"
        elif c == ord("\n"):
            out += "\\n"
        elif c == ord("\r"):
            out += "\\r"
        elif c == ord("\t"):
            out += "\\t"
        else:
            comptime hex = "0123456789abcdef"
            out += "\\u00"
            out += String(hex[byte = c >> 4 : (c >> 4) + 1])
            out += String(hex[byte = c & 15 : (c & 15) + 1])
    out += String(value[byte = run_start : len(bytes)])
    out += '"'
    return out^


def write_json(doc: JsonDocument, node: Int, mut out: String):
    """Appends the value at `node` to `out` as compact JSON: no whitespace, keys in their order,
    numbers as they were written."""
    ref n = doc.nodes[node]
    if n.kind == JSON_NULL:
        out += "null"
    elif n.kind == JSON_BOOL:
        out += "true" if n.flag else "false"
    elif n.kind == JSON_NUMBER:
        out += n.text
    elif n.kind == JSON_STRING:
        out += json_string(n.text)
    elif n.kind == JSON_ARRAY:
        out += "["
        for i in range(len(n.items)):
            if i > 0:
                out += ","
            write_json(doc, n.items[i], out)
        out += "]"
    else:
        out += "{"
        for i in range(len(n.items)):
            if i > 0:
                out += ","
            out += json_string(n.keys[i])
            out += ":"
            write_json(doc, n.items[i], out)
        out += "}"


def json_text(doc: JsonDocument, node: Int) -> String:
    """The value at `node` as compact JSON."""
    var out = String()
    write_json(doc, node, out)
    return out^


def json_equal(
    a: JsonDocument, a_node: Int, b: JsonDocument, b_node: Int
) raises -> Bool:
    """Whether two values are equal as serde_json compares them: objects by their members, in
    any order, arrays item by item, and numbers by the text they were written with (so `1` and
    `1.0` differ, as an integer and a float do)."""
    ref x = a.nodes[a_node]
    ref y = b.nodes[b_node]
    if x.kind != y.kind:
        return False
    if x.kind == JSON_NULL:
        return True
    if x.kind == JSON_BOOL:
        return x.flag == y.flag
    if x.kind == JSON_NUMBER or x.kind == JSON_STRING:
        return x.text == y.text
    if len(x.items) != len(y.items):
        return False
    if x.kind == JSON_ARRAY:
        for i in range(len(x.items)):
            if not json_equal(a, x.items[i], b, y.items[i]):
                return False
        return True
    for i in range(len(x.items)):
        var other = b.find(b_node, x.keys[i])
        if other < 0 or not json_equal(a, x.items[i], b, other):
            return False
    return True


struct _Parser(Movable):
    var text: String
    var size: Int
    var pos: Int
    var depth: Int
    var doc: JsonDocument

    def __init__(out self, text: String):
        self.text = text
        self.size = text.byte_length()
        self.pos = 0
        self.depth = 0
        self.doc = JsonDocument()

    def take(deinit self) -> JsonDocument:
        return self.doc^

    def peek(self) -> Int:
        """The byte at the current position, or -1 at the end."""
        if self.pos >= self.size:
            return -1
        return Int(self.text.as_bytes()[self.pos])

    def fail(self, message: String) raises:
        var line = 1
        var column = 1
        var bytes = self.text.as_bytes()
        for i in range(min(self.pos, self.size)):
            if Int(bytes[i]) == ord("\n"):
                line += 1
                column = 1
            else:
                column += 1
        raise Error(
            "invalid JSON at line "
            + String(line)
            + ", column "
            + String(column)
            + ": "
            + message
        )

    def skip_whitespace(mut self):
        while True:
            var b = self.peek()
            if (
                b == ord(" ")
                or b == ord("\n")
                or b == ord("\r")
                or b == ord("\t")
            ):
                self.pos += 1
            else:
                return

    def add(mut self, var node: JsonNode) -> Int:
        self.doc.nodes.append(node^)
        return len(self.doc.nodes) - 1

    def parse_value(mut self) raises -> Int:
        var b = self.peek()
        if b == ord("{"):
            return self.parse_object()
        if b == ord("["):
            return self.parse_array()
        if b == ord('"'):
            var s = self.parse_string()
            return self.add(
                JsonNode(JSON_STRING, s^, False, List[Int](), List[String]())
            )
        if b == ord("-") or (b >= ord("0") and b <= ord("9")):
            return self.parse_number()
        if b == ord("t"):
            self.expect_word("true")
            return self.add(
                JsonNode(JSON_BOOL, String(), True, List[Int](), List[String]())
            )
        if b == ord("f"):
            self.expect_word("false")
            return self.add(
                JsonNode(
                    JSON_BOOL, String(), False, List[Int](), List[String]()
                )
            )
        if b == ord("n"):
            self.expect_word("null")
            return self.add(
                JsonNode(
                    JSON_NULL, String(), False, List[Int](), List[String]()
                )
            )
        if b < 0:
            self.fail("unexpected end of input, expected a value")
        self.fail("expected a value")
        return -1

    def expect_word(mut self, word: String) raises:
        var n = word.byte_length()
        if (
            self.pos + n > self.size
            or String(self.text[byte = self.pos : self.pos + n]) != word
        ):
            self.fail("expected " + word)
        self.pos += n

    def enter(mut self) raises:
        self.depth += 1
        if self.depth > MAX_DEPTH:
            self.fail("nested more than " + String(MAX_DEPTH) + " levels deep")

    def parse_array(mut self) raises -> Int:
        self.enter()
        self.pos += 1  # [
        var items = List[Int]()
        self.skip_whitespace()
        if self.peek() == ord("]"):
            self.pos += 1
        else:
            while True:
                self.skip_whitespace()
                items.append(self.parse_value())
                self.skip_whitespace()
                var b = self.peek()
                if b == ord(","):
                    self.pos += 1
                elif b == ord("]"):
                    self.pos += 1
                    break
                else:
                    self.fail("expected ',' or ']' in an array")
        self.depth -= 1
        return self.add(
            JsonNode(JSON_ARRAY, String(), False, items^, List[String]())
        )

    def parse_object(mut self) raises -> Int:
        self.enter()
        self.pos += 1  # {
        var items = List[Int]()
        var keys = List[String]()
        self.skip_whitespace()
        if self.peek() == ord("}"):
            self.pos += 1
        else:
            while True:
                self.skip_whitespace()
                if self.peek() != ord('"'):
                    self.fail("expected a key in an object")
                keys.append(self.parse_string())
                self.skip_whitespace()
                if self.peek() != ord(":"):
                    self.fail("expected ':' after a key")
                self.pos += 1
                self.skip_whitespace()
                items.append(self.parse_value())
                self.skip_whitespace()
                var b = self.peek()
                if b == ord(","):
                    self.pos += 1
                elif b == ord("}"):
                    self.pos += 1
                    break
                else:
                    self.fail("expected ',' or '}' in an object")
        self.depth -= 1
        return self.add(JsonNode(JSON_OBJECT, String(), False, items^, keys^))

    def parse_string(mut self) raises -> String:
        """Reads a string starting at its opening quote, and returns its value.
        """
        self.pos += 1  # "
        var out = String()
        var run_start = self.pos
        while True:
            var b = self.peek()
            if b < 0:
                self.fail("unterminated string")
            if b == ord('"'):
                out += String(self.text[byte = run_start : self.pos])
                self.pos += 1
                return out^
            if b == ord("\\"):
                out += String(self.text[byte = run_start : self.pos])
                self.pos += 1
                out += self.parse_escape()
                run_start = self.pos
            elif b < 0x20:
                self.fail("unescaped control character in a string")
            else:
                self.pos += 1

    def parse_escape(mut self) raises -> String:
        """Reads the escape after a backslash."""
        var b = self.peek()
        self.pos += 1
        if b == ord('"'):
            return '"'
        if b == ord("\\"):
            return "\\"
        if b == ord("/"):
            return "/"
        if b == ord("b"):
            return chr(0x08)
        if b == ord("f"):
            return chr(0x0C)
        if b == ord("n"):
            return "\n"
        if b == ord("r"):
            return "\r"
        if b == ord("t"):
            return "\t"
        if b == ord("u"):
            var code = self.parse_hex4()
            if code >= 0xDC00 and code <= 0xDFFF:
                self.fail("a low surrogate without a high surrogate before it")
            if code >= 0xD800 and code <= 0xDBFF:
                if self.peek() != ord("\\"):
                    self.fail(
                        "a high surrogate without a low surrogate after it"
                    )
                self.pos += 1
                if self.peek() != ord("u"):
                    self.fail(
                        "a high surrogate without a low surrogate after it"
                    )
                self.pos += 1
                var low = self.parse_hex4()
                if low < 0xDC00 or low > 0xDFFF:
                    self.fail(
                        "a high surrogate without a low surrogate after it"
                    )
                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00)
            return chr(code)
        self.pos -= 1
        self.fail("invalid escape in a string")
        return String()

    def parse_hex4(mut self) raises -> Int:
        var value = 0
        for _ in range(4):
            var b = self.peek()
            var digit: Int
            if b >= ord("0") and b <= ord("9"):
                digit = b - ord("0")
            elif b >= ord("a") and b <= ord("f"):
                digit = b - ord("a") + 10
            elif b >= ord("A") and b <= ord("F"):
                digit = b - ord("A") + 10
            else:
                self.fail("expected four hex digits after \\u")
                digit = 0
            value = value * 16 + digit
            self.pos += 1
        return value

    def parse_number(mut self) raises -> Int:
        var start = self.pos
        if self.peek() == ord("-"):
            self.pos += 1
        var b = self.peek()
        if b == ord("0"):
            self.pos += 1
            var next = self.peek()
            if next >= ord("0") and next <= ord("9"):
                self.fail("a number can't have a leading zero")
        elif b >= ord("1") and b <= ord("9"):
            self.skip_digits()
        else:
            self.fail("expected a digit")
        if self.peek() == ord("."):
            self.pos += 1
            self.require_digits("after a decimal point")
        b = self.peek()
        if b == ord("e") or b == ord("E"):
            self.pos += 1
            b = self.peek()
            if b == ord("+") or b == ord("-"):
                self.pos += 1
            self.require_digits("in an exponent")
        var literal = String(self.text[byte = start : self.pos])
        return self.add(
            JsonNode(JSON_NUMBER, literal^, False, List[Int](), List[String]())
        )

    def skip_digits(mut self):
        while True:
            var b = self.peek()
            if b >= ord("0") and b <= ord("9"):
                self.pos += 1
            else:
                return

    def require_digits(mut self, context: String) raises:
        var b = self.peek()
        if b < ord("0") or b > ord("9"):
            self.fail("expected a digit " + context)
        self.skip_digits()
