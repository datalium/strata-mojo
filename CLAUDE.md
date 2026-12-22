# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What this is

An experimental Mojo engine for Datalium Strata (github.com/datalium/strata, checked out beside this repo as `../strata`). It is an experimental preview: not covered by Strata's 1.x promise, and not under Strata's strict-parity rule. The README says where it stands, in one line per feature, and what comes next; `docs/features.md` says what each feature does and doesn't do yet. A new feature gets a line in both.

## Running things

Mojo runs only on Linux and Apple-silicon macOS; on Windows it runs in WSL. Each machine's own setup (which WSL distribution, where the checkout is, how to call into it) goes in `CLAUDE.local.md`, which git ignores.

- `pixi run test`: every `tests/test_*.mojo`; `pixi run test tests/test_json.mojo` for one file. It builds each file and runs the binary, never `mojo run`: a thread the engine gave up on can outlive `main`, and `mojo run` frees the code under it at exit, which segfaults after every test passed (seen on CI's Linux runners, not on a fast machine).
- `pixi run format`: `mojo format strata tests`. Run it before finishing a change.
- The SQLite store loads SQLite's C library from the pixi environment (`libsqlite` in `pixi.toml`, found through `$CONDA_PREFIX`, which `pixi run` sets), or from the file `STRATA_SQLITE_LIBRARY` names.
- `tests/test_sqlite_interop.mojo` reads the files Strata's cross-engine test writes, when `STRATA_INTEROP_DIR` names their directory; its doc string has the commands.

## Rules

- **The wire format is Strata's.** Anything read or written (checkpoints, graph definitions, history and memory records) follows `schema/*.schema.json` exactly, and is tested against `schema/fixtures/`. Error codes and messages match the Rust and .NET engines'.
- **Never edit `schema/` by hand.** It is a byte-for-byte copy of one Strata tag (`schema/SOURCE.md`). Change it upstream, then `scripts/sync-schema.sh ../strata <tag>`.
- **Mojo is pinned to one minor version** (`pixi.toml`). Its standard library isn't stable between minors: moving to a new one is its own change, with every test passing.
- **Concurrency stays behind one internal layer** (`strata/_threads.mojo` for a group's branches, `strata/_attempt.mojo` for an attempt the engine may give up on, `strata/_channel.mojo` for a streaming run's thread and its bounded channel). Mojo's `async` is still unstable in 1.3. No third-party library's type (fp_mojo or any other) appears in the public API.
- **`from strata import ...` is the API.** `strata/__init__.mojo` re-exports every public name, so a module can move without breaking anyone: a new public name goes there too. A name the engine's modules share but users shouldn't call starts with `_`, and so does a module only the engine uses (`_sqlite`, `_threads`). Tests import from `strata`, and from a module only its `_` names. Each module is one part of the engine: `builder` (`StateGraph`), `graph` (`CompiledGraph` and the executor), `errors`, `result`, `options`, and the rest by subject; a module whose name starts with `_` is internal.
- **Commits are signed off** (`git commit -s`): pull requests need a passing DCO check, and are squash-merged.
- **Every behaviour comes with a test** in `tests/`, and every test file ends with `TestSuite.discover_tests[__functions_in_module()]().run()`.

## Mojo 1.3 notes

Learned while building this on Mojo 1.2, and checked again on 1.3; check them against the compiler before relying on them.

- A struct can't hold a `List` of itself. Store linked values as a flat list with indices (as `JsonDocument` does).
- `len()` on a `String` is a compile error: use `byte_length()`. Slice by byte with `text[byte=a:b]`, and copy with `String(...)`.
- Strings: `chr(codepoint)`, `Int(String)`, `Float64(String)`, `String(value)`.
- `String.find` returns an `Optional[Int]` (since 1.3), not -1: `s.find(x) == -1` still compiles and is always false. Test with `x in s`, or read the Optional. `JsonDocument.find` is the engine's own, and still returns -1.
- `text.as_bytes()[i]` is a `UInt8`: compare with `Int(b) == ord("x")`.
- A literal `[a, b]` is a fixed-size array with no `pop`/`append`: use `List[T]()` for a growable list.
- `mojo format` can't parse a parameter or a variable named `where`, and `case` is a keyword in 1.3: a function can't be named `case`. `from` is a keyword, so an edge's `from` is the field `from_`.
- A `comptime` list is used at run time through `materialize[NAME]()`.
- `Optional[T]` is truthy when it holds a value; read it with `.value()`.
- A struct prints itself (`String(x)`, `print(x)`) by conforming to `Writable` with `write_to`.
- A function type such as `def(S) -> S` is a trait, not a type a `List` or `Dict` can hold. A `thin` one (`def(var S) thin raises -> S`) can be held, but only takes functions that capture nothing. 1.3's capture lists make closures (`def add(x: Int) raises {var offset} -> Int:`), but each closure is a type of its own, which a `thin` slot refuses, so a graph still can't keep one. A function that can't raise still fits a `raises` slot, and the argument's convention (`var`, read) must match.
- Inside a generic struct, its parameter is `Self.S`, not `S`. A type parameter kept in an `Optional` field needs `Deinitable` (`S: Copyable & Deinitable`), and so does a value that a raising function may abandon.
- Reflection is built in (`reflect[T]`, no import): `field_count()`, `field_names()` (read one as `String(comptime (names[i]))`), `FieldAt[i].T` (`field_at` until 1.3), `field_ref[i](value)`, `is_struct()`, `name()`. Loop with `comptime for`, branch with `comptime if`.
- `reflect[T].name()` gives `Int` as `SIMD[DType.int, 1]` and `Float64` as `SIMD[DType.float64, 1]`; `Optional` is qualified (`std.collections.optional.Optional[String]`) and `List` is not (`List[String]`).
- Once a type is known by name, `rebind[String](value)` reads it, and `Pointer(to=value).unsafe_bitcast[String]()[] = ...` writes it. Inside `comptime if conforms_to(T, SomeTrait):` the trait's methods can be called on a `T` directly.
- `comptime assert False, "message"` makes an unsupported type a compile error; the message comes last in Mojo's long trace.
- A generic function is compiled only for the types it is called with, so code under `comptime if flag:` (a `Bool` parameter) asks nothing of a type when the flag is off: `run(state)` never instantiates `state_to_json`, so its state needn't be writable.
- C functions are called with `from std.ffi import external_call`: `external_call["time", Int](Int(0))`. Mojo has no wall clock of its own (`strata/clock.mojo`), still none in 1.3.
- A trait method can have a default body, which a conforming struct may replace (`CheckpointStore.load_latest`). Overloads on `String`, `Int`, `Float64` and `Bool` pick the right one for literals (`HumanSignal.with_override`).
- A struct can hold `comptime` members, read through the type (`ThreadEnd.REASON_KEY`) or as `Self.REASON_KEY` inside it.
- A `try` block's error type is the first raising call's: a `Dict` lookup (`DictKeyError`) followed by a function that raises `Error` doesn't compile. Do the lookup outside the `try`, or use `.get(key, default)`.
- To call a function that needs a trait the type parameter doesn't promise: `comptime assert conforms_to(Self.S, Defaultable)`, then `parse_state[downcast[Self.S, Defaultable & Movable & Deinitable]](text)` (`from std.iter import downcast`), and `rebind_var[Self.S](value^)` to get the type back (`CompiledGraph._rehydrate`).
- A C library is loaded at run time with `OwnedDLHandle(path)` (`from std.ffi`) and called with `lib.call["name", ReturnType](args...)` (`strata/_sqlite.mojo`). A `Pointer` can't be null, so C handles are kept as `Int` addresses, with `Pointer(to=handle)` for an out-parameter and `0` for NULL. Read C text with `Pointer[UInt8, ImmAnyOrigin](unsafe_from_address=a)`, then `StringSpan(unsafe_from_utf8=Span(unsafe_ptr=p, length=n))` (`ImmutAnyOrigin` and `StringSlice` until 1.3). A NUL-terminated copy of a `String` is `s.as_c_string_span().ptr()`. `UnsafePointer` is deprecated.
- A destructor is `def __deinit__(deinit self)` (`__del__` is deprecated). Fields are destroyed after it runs. A copy constructor is `def __init__(out self, *, copy: Self)`, which `.copy()` calls (`CancellationToken` counts its copies so).
- `pthread_cond_timedwait(cond, mutex, Pointer(to=timespec))` takes an absolute `CLOCK_REALTIME` time, a struct of two `Int`s (seconds, nanoseconds), and returns 110 (`ETIMEDOUT`) on Linux when it elapses.
- The standard library has no thread API and no `parallelize` that a package can import. `external_call["pthread_create", c_int](Pointer(to=thread), 0, entry[S], arg)` starts a thread, where `entry` is a Mojo `def(Int) -> Int` (generic is fine) and `arg` an address (`strata/_threads.mojo`). Shared memory comes from `external_call["malloc", Int](size_of[T]())`: `Pointer[T, MutAnyOrigin](unsafe_from_address=a).unsafe_write(value)` puts a value there and `unsafe_take_pointee()` takes it out. Free it with the standard library's own `free` (`from std.sys._libc import free`, given an `OpaquePointer[MutAnyOrigin](unsafe_from_address=a)`), never `external_call["free", ...]`: two declarations of one C function with different signatures or attributes fail the whole program at LLVM lowering (`existing function with conflicting signature`), and only when both are compiled into it, as `std.subprocess` does with `free` (`tests/test_beside_the_stdlib.mojo`). `alloc` without a `Layout` is deprecated. `Atomic[Int]` (`std.atomic`) has `load`, `store`, `fetch_add`, `fetch_sub` and `max` (`Atomic[DType.int64]` doesn't compile: its parameter is a type).
- A field can't be moved out of a struct value (`outcome.states^`): `swap` it with an empty one. `take()` on an empty `Optional` aborts the program, so an `Optional` that may be empty is moved with `swap` too (`strata/_attempt.mojo`).
- A value can't be read by a call whose result is assigned into it (since 1.3): `c.levels[0].schema_version = checkpoint_version_of(c)` and `text = "0" + text` are refused as aliasing. Bind the result to a new variable first, then move it in.
- Numeric limits are lower case since 1.3: `Int.max`, `Float64.max` (`Int.MAX` is deprecated).
- A struct can't list values of a type whose parameter differs per entry (a `CompiledGraph[T]` for any `T`, as a subgraph node needs). Put each on the heap and keep its address with `thin` functions made for that `T` (`_run_subgraph[S, T]`), in a handle typed only by what stays fixed, counted so the last copy frees it (`strata/_subgraph.mojo`). A function type in a field may name the struct's parameter (`def(Int, Self.S) thin -> Self.S`).
- A store is a value a run borrows (`mut store: Store`, `Store: CheckpointStore`), not a shared object: Mojo has no `Arc<dyn Trait>`. A trait's methods are declared with `...` bodies.
- A value that keeps an argument borrowed takes it as `ref [origin] x: T` with `origin: MutOrigin, //` inferred, and returns `Holder[..., origin]`; it holds `Pointer[T, Self.origin]` (`StreamingRun` keeps the store so). `origin_of(x)` of a `mut` argument can't be returned (it might be a register-passable type). A struct field can't be `Pointer[T, MutAnyOrigin]`: keep the address as an `Int` (`Int(pointer)`) and rebuild the pointer where it is used.
- A consuming method is `def result(var self)`, called as `run^.result()`; `__deinit__` still runs afterwards, so it must see what the method already did.
- A `thin` function (`def(Int) thin -> Int`) can be a runtime argument, and `pthread_create` takes it so (`strata/_channel.mojo`'s `start_thread`).
- A dict literal `{"a": "b"}` is a `Dict[String, String]` argument. `List[String]("a", "b")` doesn't compile: write `var names: List[String] = ["a", "b"]`.
- `std.testing`'s `TestSuite` reports each test's time in milliseconds.
- A package's `__init__.mojo` re-exports with `from .module import Name`, generic structs included, and `from package import Name` then works. A module also gives the names it imports (`from strata.graph import StateGraph` worked while `graph.mojo` imported it), and modules may import each other in a cycle (`graph` and `builder`, `streaming`, `_subgraph`, `_map`). A program that imports anything from a package compiles its `__init__.mojo` too, so re-exporting everything costs every program a little (about 0.2 s here).

## Ports from the Rust engine

Where a module ports Rust code, its docs name the Rust file and the Strata version, and its tests take their expected results from Rust's own tests (as `tests/test_validate.mojo` does). Keep the order of checks and the text of messages exactly as Rust has them.
