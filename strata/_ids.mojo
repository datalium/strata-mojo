"""Run ids: a UUID version 7 per run, as Rust's engine makes them (`uuid::Uuid::now_v7()`,
written hyphenated in lower case).

RFC 9562's layout: 48 bits of Unix time in milliseconds, the version (7), 12 random bits, the
variant (binary 10), and 62 random bits. The time comes from libc's `clock_gettime` and the random
bits from `getentropy`, which glibc and macOS both have. Mojo's standard library has neither a wall
clock nor a source of secure randomness.
"""

from std.ffi import external_call

from strata.clock import now_milliseconds


@fieldwise_init
struct _Entropy(Copyable):
    """Sixteen random bytes, as two words: a buffer `getentropy` can fill."""

    var first: UInt64
    var second: UInt64


def uuid_v7() -> String:
    """A fresh UUID version 7, as `0190d5f2-7c1e-7a4b-9f3d-2b8e6c4a1d07`: its first 48 bits are
    the time now in milliseconds, so ids made later sort later."""
    var entropy = _Entropy(0, 0)
    _ = external_call["getentropy", Int32](Pointer(to=entropy), 16)
    var random = List[Int]()
    for word in [entropy.first, entropy.second]:
        for shift in range(0, 64, 8):
            random.append(Int((word >> UInt64(shift)) & 0xFF))
    var bytes = List[Int]()
    var ms = now_milliseconds()
    for shift in [40, 32, 24, 16, 8, 0]:
        bytes.append((ms >> shift) & 0xFF)
    bytes.append(0x70 | (random[0] & 0x0F))
    bytes.append(random[1])
    bytes.append(0x80 | (random[2] & 0x3F))
    for i in range(3, 10):
        bytes.append(random[i])
    var digits = "0123456789abcdef"
    var out = String()
    for i in range(16):
        if i == 4 or i == 6 or i == 8 or i == 10:
            out += "-"
        out += digits[byte=bytes[i] >> 4]
        out += digits[byte=bytes[i] & 0x0F]
    return out^
