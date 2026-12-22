"""A human signal writes its overrides as Rust's `HumanSignal` does, and they merge into a state as
Rust's `apply_overrides` merges them.

From strata-core at v1.0.0: `tests/human_signals.rs`
(`integer_boolean_string_and_null_overrides_keep_their_type`,
`a_string_override_still_writes_a_json_string`) and `src/checkpoint.rs` (`apply_overrides`).
"""

from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from strata import HumanSignal
from strata.signal import _apply_overrides


def test_a_default_signal_approves_nothing_and_names_no_one() raises:
    var signal = HumanSignal()

    assert_false(signal.is_approved)
    assert_equal(signal.reviewer, "")
    assert_equal(signal.overrides_json(), "{}")


def test_approve_and_reject_name_the_reviewer() raises:
    assert_true(HumanSignal.approve("alice").is_approved)
    assert_equal(HumanSignal.approve("alice").reviewer, "alice")
    assert_false(HumanSignal.reject("bob").is_approved)
    assert_equal(HumanSignal.reject("bob").reviewer, "bob")
    assert_true(HumanSignal(True, "carol").is_approved)


def test_overrides_keep_their_json_type() raises:
    var signal = (
        HumanSignal.approve("op")
        .with_override("count", 3)
        .with_override("ratio", 2.5)
        .with_override("enabled", True)
        .with_override("name", 'say "hi"')
        .with_json_override("note", "null")
        .with_json_override("plan", '{ "steps" : [ "a", "b" ] }')
    )

    # Sorted by key, each as compact JSON.
    assert_equal(
        signal.overrides_json(),
        '{"count":3,"enabled":true,"name":"say \\"hi\\"","note":null,'
        + '"plan":{"steps":["a","b"]},"ratio":2.5}',
    )


def test_a_float_that_is_not_finite_is_written_as_null() raises:
    var signal = HumanSignal().with_override("x", Float64.max * 2)

    assert_equal(signal.overrides_json(), '{"x":null}')


def test_setting_a_key_again_replaces_it() raises:
    var signal = HumanSignal().with_override("n", 1).with_override("n", "one")

    assert_equal(signal.overrides_json(), '{"n":"one"}')


def test_an_override_that_is_not_json_is_refused_naming_its_key() raises:
    var signal = HumanSignal().with_json_override("plan", "{steps")

    with assert_raises(contains="override 'plan' is not JSON: "):
        _ = signal.overrides_json()


def test_overrides_replace_members_in_place_and_add_the_rest_after() raises:
    var signal = (
        HumanSignal()
        .with_override("replicas", 3)
        .with_override("added", True)
        .with_json_override("plan", "[1, 2]")
    )

    var merged = _apply_overrides(
        '{"plan":null,"replicas":2,"outcome":"x"}',
        signal.effective_overrides(),
    )

    assert_equal(
        merged, '{"plan":[1,2],"replicas":3,"outcome":"x","added":true}'
    )


def test_with_no_overrides_or_a_state_that_is_not_an_object_nothing_changes() raises:
    var none = HumanSignal().effective_overrides()
    assert_equal(_apply_overrides('{"a":1}', none), '{"a":1}')

    var some = HumanSignal().with_override("a", 2).effective_overrides()
    assert_equal(_apply_overrides("7", some), "7")
    assert_equal(_apply_overrides("{}", some), '{"a":2}')


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
