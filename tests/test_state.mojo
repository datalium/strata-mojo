"""A state struct is written as JSON and read back, field by field, through reflection."""

from std.testing import (
    TestSuite,
    assert_equal,
    assert_true,
    assert_false,
    assert_raises,
)

from strata import (
    JsonDocument,
    JsonField,
    json_string,
    parse_json,
    parse_state,
    state_to_json,
)


@fieldwise_init
struct Review(Copyable, Defaultable):
    var score: Float64
    var approved: Bool

    def __init__(out self):
        self.score = 0
        self.approved = False


@fieldwise_init
struct Tags(Copyable, Defaultable, JsonField):
    """A field type that writes and reads itself: here, a list written as one string.
    """

    var names: List[String]

    def __init__(out self):
        self.names = List[String]()

    def write_json(self, mut out: String) raises:
        out += json_string(",".join(self.names))

    def read_json(mut self, doc: JsonDocument, node: Int) raises:
        self.names = List[String]()
        for part in doc.string(node).split(","):
            self.names.append(String(part))


@fieldwise_init
struct Ticket(Copyable, Defaultable):
    var title: String
    var priority: Int
    var trail: List[String]
    var counts: List[Int]
    var weights: List[Float64]
    var flags: List[Bool]
    var review: Review
    var owner: Optional[String]
    var due: Optional[Int]
    var cost: Optional[Float64]
    var urgent: Optional[Bool]
    var tags: Tags

    def __init__(out self):
        self.title = ""
        self.priority = 0
        self.trail = List[String]()
        self.counts = List[Int]()
        self.weights = List[Float64]()
        self.flags = List[Bool]()
        self.review = Review()
        self.owner = None
        self.due = None
        self.cost = None
        self.urgent = None
        self.tags = Tags()


def ticket() -> Ticket:
    return Ticket(
        'Disk "full"\non db-1',
        2,
        ["triage", "page"],
        [1, -2],
        [0.5, 2.0],
        [True, False],
        Review(0.75, True),
        Optional[String]("ana"),
        Optional[Int](),
        Optional[Float64](12.5),
        Optional[Bool](False),
        Tags(["ops", "db"]),
    )


comptime TICKET_JSON = (
    '{"title":"Disk \\"full\\"\\non'
    ' db-1","priority":2,"trail":["triage","page"],"counts":[1,-2],'
    '"weights":[0.5,2.0],"flags":[true,false],'
    '"review":{"score":0.75,"approved":true},"owner":"ana","due":null,'
    '"cost":12.5,"urgent":false,"tags":"ops,db"}'
)


def test_a_state_is_written_field_by_field_in_declaration_order() raises:
    assert_equal(state_to_json(ticket()), TICKET_JSON)


def test_a_state_reads_back_as_it_was_written() raises:
    var read = parse_state[Ticket](TICKET_JSON)

    assert_equal(read.title, 'Disk "full"\non db-1')
    assert_equal(read.priority, 2)
    assert_equal(len(read.trail), 2)
    assert_equal(read.trail[1], "page")
    assert_equal(read.counts[1], -2)
    assert_equal(read.weights[1], 2.0)
    assert_false(read.flags[1])
    assert_equal(read.review.score, 0.75)
    assert_true(read.review.approved)
    assert_equal(read.owner.value(), "ana")
    assert_false(Bool(read.due))
    assert_equal(read.cost.value(), 12.5)
    assert_false(read.urgent.value())
    assert_equal(read.tags.names[1], "db")
    assert_equal(state_to_json(read), TICKET_JSON)


def test_an_optional_field_may_be_missing_and_unknown_members_are_ignored() raises:
    var read = parse_state[Ticket](
        '{"title":"t","priority":1,"trail":[],"counts":[],"weights":[],'
        '"flags":[],"review":{"score":1,"approved":false,"extra":1},'
        '"tags":"","added_later":{"x":[1]}}'
    )

    assert_false(Bool(read.owner))
    assert_false(Bool(read.cost))
    assert_equal(read.review.score, 1.0)


def test_a_missing_field_is_refused_and_named() raises:
    with assert_raises(contains="missing field 'priority'"):
        _ = parse_state[Ticket]('{"title":"t"}')
    with assert_raises(contains="missing field 'approved'"):
        _ = parse_state[Review]('{"score":1}')
    with assert_raises(contains="review: missing field 'approved'"):
        _ = parse_state[Ticket](
            '{"title":"t","priority":1,"trail":[],"counts":[],"weights":[],'
            '"flags":[],"review":{"score":1},"tags":""}'
        )


def test_a_value_of_the_wrong_type_is_refused_with_its_path() raises:
    with assert_raises(contains="priority: expected a number, found a string"):
        _ = parse_state[Ticket]('{"title":"t","priority":"high"}')
    with assert_raises(contains="trail[1]: expected a string, found a number"):
        _ = parse_state[Ticket]('{"title":"t","priority":1,"trail":["a",2]}')
    with assert_raises(contains="expected an integer, found 1.5"):
        _ = parse_state[Ticket]('{"title":"t","priority":1.5}')
    with assert_raises(contains="expected an object, found an array"):
        _ = parse_state[Ticket]("[]")


def test_a_number_that_is_not_finite_is_not_written() raises:
    with assert_raises(contains="can't be written as JSON"):
        _ = state_to_json(Review(Float64.max * 2, True))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
