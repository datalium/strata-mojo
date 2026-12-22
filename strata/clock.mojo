"""The wall clock, as checkpoints write it: a UTC time to the second, `2026-12-15T13:40:43Z`.

Rust writes `created_at` with chrono's `to_rfc3339_opts(SecondsFormat::Secs, true)`; this writes
the same text. Mojo 1.2's standard library has monotonic timers but no wall clock, so the time
comes from libc's `time()`, and the date is worked out here from the seconds since 1970 (Howard
Hinnant's `civil_from_days`).
"""

from std.ffi import external_call

comptime _CLOCK_REALTIME = 0


@fieldwise_init
struct _Timespec(Copyable):
    var seconds: Int
    var nanoseconds: Int


def now_seconds() -> Int:
    """Seconds since 1970-01-01T00:00:00Z, from libc's `time()`."""
    return external_call["time", Int](Int(0))


def now_milliseconds() -> Int:
    """Milliseconds since 1970-01-01T00:00:00Z, from libc's `clock_gettime`: the clock a run's
    deadline (`RunOptions.with_deadline`) is read against."""
    var now = _Timespec(0, 0)
    _ = external_call["clock_gettime", Int32](
        Int32(_CLOCK_REALTIME), Pointer(to=now)
    )
    return now.seconds * 1000 + now.nanoseconds // 1_000_000


def utc_timestamp(seconds: Int) -> String:
    """`seconds` since 1970-01-01T00:00:00Z as `YYYY-MM-DDTHH:MM:SSZ`."""
    var days = seconds // 86400
    var of_day = seconds - days * 86400

    var z = days + 719468
    var era = (z if z >= 0 else z - 146096) // 146097
    var of_era = z - era * 146097
    var year_of_era = (
        of_era - of_era // 1460 + of_era // 36524 - of_era // 146096
    ) // 365
    var day_of_year = of_era - (
        365 * year_of_era + year_of_era // 4 - year_of_era // 100
    )
    var shifted_month = (5 * day_of_year + 2) // 153
    var day = day_of_year - (153 * shifted_month + 2) // 5 + 1
    var month = shifted_month + 3 if shifted_month < 10 else shifted_month - 9
    var year = year_of_era + era * 400 + (1 if month <= 2 else 0)

    var out = _padded(year, 4) + "-" + _padded(month, 2) + "-"
    out += _padded(day, 2) + "T" + _padded(of_day // 3600, 2) + ":"
    out += _padded(of_day // 60 % 60, 2) + ":" + _padded(of_day % 60, 2) + "Z"
    return out^


def now_utc() -> String:
    """The time now, as `utc_timestamp` writes it."""
    return utc_timestamp(now_seconds())


def _padded(value: Int, width: Int) -> String:
    var text = String(value)
    while text.byte_length() < width:
        var padded = "0" + text
        text = padded^
    return text^
