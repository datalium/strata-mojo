"""A connection to a SQLite database, through SQLite's C library.

Mojo 1.2 has no SQLite of its own, so this loads the C library at run time: the file
`STRATA_SQLITE_LIBRARY` names, else the one in the active pixi or conda environment
(`$CONDA_PREFIX/lib`, where `pixi.toml`'s `libsqlite` puts it), else the system's. It is opened as
rusqlite opens one (Strata's Rust stores use rusqlite 0.40): read-write, created if missing, URI
names allowed, extended result codes on and a 5-second busy timeout. A file that can't be opened is
refused as rusqlite words it: SQLite's message, then the path.

This is the layer every SQLite store goes through, and what tests use to look inside a file, as
Rust's tests use rusqlite. Values cross it as `SqlValue`s; every column comes back as text or NULL
(SQLite writes an integer column as its digits).
"""

from std.ffi import OwnedDLHandle, c_int, external_call
from std.memory import Pointer
from std.os import getenv
from std.sys import CompilationTarget

comptime SQLITE_OK = 0
comptime SQLITE_CONSTRAINT = 19
comptime SQLITE_CANTOPEN = 14
comptime SQLITE_ROW = 100
comptime SQLITE_DONE = 101
comptime SQLITE_NULL = 5

comptime _OPEN_READWRITE = 0x02
comptime _OPEN_CREATE = 0x04
comptime _OPEN_URI = 0x40
comptime _OPEN_NOMUTEX = 0x8000
comptime _TRANSIENT = -1
"""SQLite's `SQLITE_TRANSIENT`: it copies a bound value before the call returns."""

comptime _NULL = 0
comptime _TEXT = 1
comptime _INTEGER = 2


@fieldwise_init
struct SqlValue(Copyable):
    """A value bound to a statement's `?N`: NULL, text or an integer."""

    var kind: Int
    var text: String
    var integer: Int

    @staticmethod
    def null() -> Self:
        return Self(_NULL, String(), 0)

    @staticmethod
    def of(text: String) -> Self:
        return Self(_TEXT, text, 0)

    @staticmethod
    def of(integer: Int) -> Self:
        return Self(_INTEGER, String(), integer)

    @staticmethod
    def of(value: Optional[String]) -> Self:
        if value:
            return Self.of(value.value())
        return Self.null()

    @staticmethod
    def of(value: Optional[Int]) -> Self:
        if value:
            return Self.of(value.value())
        return Self.null()


comptime SqlRow = List[Optional[String]]
"""A row's columns, in the order the statement selects them: text, or None for NULL."""


def sqlite_library_path() -> String:
    """Where the SQLite C library is loaded from."""
    var named = getenv("STRATA_SQLITE_LIBRARY")
    if named.byte_length() > 0:
        return named
    var name = (
        "libsqlite3.dylib" if CompilationTarget.is_macos() else "libsqlite3.so"
    )
    var prefix = getenv("CONDA_PREFIX")
    if prefix.byte_length() > 0:
        return prefix + "/lib/" + name
    return name if CompilationTarget.is_macos() else "libsqlite3.so.0"


def _text_at(address: Int, length: Int) -> String:
    if address == 0 or length == 0:
        return String()
    var ptr = Pointer[UInt8, ImmAnyOrigin](unsafe_from_address=address)
    return String(
        StringSpan(unsafe_from_utf8=Span(unsafe_ptr=ptr, length=length))
    )


struct SqliteConnection(Movable):
    """One open database. Closed when it goes out of scope."""

    var _lib: OwnedDLHandle
    var _db: Int
    """The `sqlite3*` handle, as an address."""

    def __init__(out self, path: String) raises:
        """Opens the database at `path` (`:memory:` for one of its own), creating it if missing.
        """
        self._lib = OwnedDLHandle(sqlite_library_path())
        self._db = 0
        var c_path = path.copy()
        var rc = self._lib.call["sqlite3_open_v2", c_int](
            c_path.as_c_string_span().ptr(),
            Pointer(to=self._db),
            c_int(_OPEN_READWRITE | _OPEN_CREATE | _OPEN_URI | _OPEN_NOMUTEX),
            0,
        )
        if rc != SQLITE_OK:
            if self._db == 0:
                raise Error(path)
            var message = self._message()
            _ = self._lib.call["sqlite3_close", c_int](self._db)
            self._db = 0
            if Int(rc) & 0xFF == SQLITE_CANTOPEN:
                raise Error(message + ": " + path)
            raise Error(message)
        _ = self._lib.call["sqlite3_extended_result_codes", c_int](
            self._db, c_int(1)
        )
        rc = self._lib.call["sqlite3_busy_timeout", c_int](
            self._db, c_int(5000)
        )
        if rc != SQLITE_OK:
            var message = self._message()
            _ = self._lib.call["sqlite3_close", c_int](self._db)
            self._db = 0
            raise Error(message)

    def __deinit__(deinit self):
        if self._db != 0:
            _ = self._lib.call["sqlite3_close_v2", c_int](self._db)

    def _message(self) -> String:
        var address = self._lib.call["sqlite3_errmsg", Int](self._db)
        return _text_at(address, external_call["strlen", Int](address))

    def execute(self, sql: String) raises:
        """Runs `sql`, which may be several statements, binding nothing."""
        var c_sql = sql.copy()
        var error = 0
        var rc = self._lib.call["sqlite3_exec", c_int](
            self._db,
            c_sql.as_c_string_span().ptr(),
            0,
            0,
            Pointer(to=error),
        )
        if error != 0:
            _ = self._lib.call["sqlite3_free", c_int](error)
        if rc != SQLITE_OK:
            raise Error(self._message())

    def query(
        self, sql: String, params: List[SqlValue] = List[SqlValue]()
    ) raises -> List[SqlRow]:
        """Runs one statement with `params` bound to `?1`, `?2`, ... and returns its rows.
        """
        var rows = List[SqlRow]()
        var rc = self.try_query(sql, params, rows)
        if rc != SQLITE_OK:
            raise Error(self._message())
        return rows^

    def try_query(
        self, sql: String, params: List[SqlValue], mut rows: List[SqlRow]
    ) -> Int:
        """`query`, returning SQLite's result code instead of raising: `SQLITE_OK`, or the
        (extended) code it failed with, its message then being `last_error()`.
        """
        var stmt = 0
        var rc = self._lib.call["sqlite3_prepare_v2", c_int](
            self._db,
            sql.unsafe_ptr(),
            c_int(sql.byte_length()),
            Pointer(to=stmt),
            0,
        )
        if rc != SQLITE_OK:
            return Int(rc)
        for i in range(len(params)):
            ref value = params[i]
            if value.kind == _TEXT:
                rc = self._lib.call["sqlite3_bind_text", c_int](
                    stmt,
                    c_int(i + 1),
                    value.text.unsafe_ptr(),
                    c_int(value.text.byte_length()),
                    _TRANSIENT,
                )
            elif value.kind == _INTEGER:
                rc = self._lib.call["sqlite3_bind_int64", c_int](
                    stmt, c_int(i + 1), Int64(value.integer)
                )
            else:
                rc = self._lib.call["sqlite3_bind_null", c_int](
                    stmt, c_int(i + 1)
                )
            if rc != SQLITE_OK:
                _ = self._lib.call["sqlite3_finalize", c_int](stmt)
                return Int(rc)
        var columns = Int(self._lib.call["sqlite3_column_count", c_int](stmt))
        while True:
            rc = self._lib.call["sqlite3_step", c_int](stmt)
            if rc == SQLITE_DONE:
                break
            if rc != SQLITE_ROW:
                # finalize keeps the step's error as the connection's message.
                _ = self._lib.call["sqlite3_finalize", c_int](stmt)
                return Int(rc)
            var row = SqlRow()
            for column in range(columns):
                if (
                    self._lib.call["sqlite3_column_type", c_int](
                        stmt, c_int(column)
                    )
                    == SQLITE_NULL
                ):
                    row.append(None)
                    continue
                var address = self._lib.call["sqlite3_column_text", Int](
                    stmt, c_int(column)
                )
                var length = self._lib.call["sqlite3_column_bytes", c_int](
                    stmt, c_int(column)
                )
                row.append(_text_at(address, Int(length)))
            rows.append(row^)
        _ = self._lib.call["sqlite3_finalize", c_int](stmt)
        return SQLITE_OK

    def last_error(self) -> String:
        """SQLite's message for the connection's last failure."""
        return self._message()

    def scalar(
        self, sql: String, params: List[SqlValue] = List[SqlValue]()
    ) raises -> Optional[String]:
        """The first column of the first row, or None if there is no row or it is NULL.
        """
        var rows = self.query(sql, params)
        if len(rows) == 0:
            return None
        return rows[0][0]
