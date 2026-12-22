# Rust expressions of the batch engine

This note defines the expression engine the batch engine runs in Rust (`qdbr`,
module `kernel::expr`): what Java hands it, how it evaluates a batch, what it
hands back, and the order in which the Java kernels hand over their work. It
follows the kernel contract of `core/rust/qdbr/src/kernel/mod.rs`. Java
schedules, cancels and limits memory. Rust computes over memory that Java
passes by address. Rust never panics and allocates nothing per row.

## Decisions

- **Rust evaluates every expression of the consumers it serves, with no Java
  fallback.** A consumer switches to Rust only once Rust covers every call its
  expressions can hold; until then, it stays on the Java kernels whole. No
  expression is ever split between Rust and the Java kernels.
- **The first consumers** are projection columns, aggregate arguments, the ON
  residuals and NULL-key checks of joins, and the computed keys of partition
  aggregates. Filters stay on the asmjit JIT, and on the Java kernels where the
  JIT declines them.
- **Rust reproduces the Java semantics exactly**: values, NULLs, wrapping, the
  floating-point tolerance, the per-cell errors and their messages. The Java
  kernels are the reference that the differential tests compare against (see
  Testing).
- **The trigonometric, exponential and logarithmic functions compute as
  `StrictMath` does**, in vector code (`ops/vmath.rs`): fdlibm 5.3's
  algorithms, restructured so that every lane runs one main path and rare
  arguments take a cold path, with each lane performing fdlibm's operations
  in fdlibm's order. Every lane returns `StrictMath`'s bits, on every tier and
  platform: the code uses no fused multiply-add. The Java kernels call
  `StrictMath` for SIN, COS, TAN, ASIN, ACOS and ATAN, so these agree
  exactly. They call `Math` for EXP, LN, LOG, ATAN2, POWER and the TAN inside
  COT, which HotSpot may replace with intrinsics one ulp away from
  `StrictMath`; there the engine keeps the portable result, and the
  differential test allows one ulp (two for COT). On AArch64, whose vectors
  hold two doubles, SIN, COS, TAN, LN, LOG and the general POWER stay slower
  than the system libm that DuckDB and DataFusion call per value; making them
  faster takes algorithms designed for vectors with fused multiply-add, which
  give up the bit-for-bit agreement for an error of at most one ulp.
- **Kernels are explicit vector code** over `std::simd`, compiled once per
  instruction set and chosen at run time (see Vector code).

## Layers

```
BoundExpression            griffin/plan/logical, typed, after overload resolution
   |
   |  NativeExpressionLowering (Java, griffin/batch)
   v
program bytes              a flat, typed instruction list, see Program
   |
   |  NativeExpressions.createProgram (JNI), once per plan build
   v
Program (Rust)             validated, with its compiled state: patterns,
   |                       zone rules, formats, constant sets
   |  createState / setBind, per driver and per execution
   v
State (Rust)               the runtime values of one execution: bind
   |                       variables, now(), the random sequence,
   |                       sub-query values, symbol dictionaries
   |  evaluate, per batch
   v
Output columns             Rust-owned buffers, which Java publishes as
                           ColumnViews, and the errors of their cells
```

## Program

Java lowers a bound expression into a flat list of instructions, one tree per
output (a root). `NativeProgramWriter` writes it; `program.rs` documents the
format:

```
header : magic u32 'QXP1', version u16, name count u16,
         instruction count u16, root count u16, pool size u32
names  : the operations the instructions name, as length u8 and ASCII
instrs : name u16      index of the operation in names
         flags u16     the expression's function flags, and NEGATED
         type i32      the type code of the result
         arg count u16, immediate count u16
         args u16[]    indexes of earlier instructions
         imms i64[]    the operation's parameters
roots  : the instructions whose values are the outputs
pool   : the bytes of the constants
```

The operations are those of `ScalarLowering.Operation`, by name, and the
structural COLUMN, CONSTANT and BIND. Java's lowering is a thin serializer: it
writes each call with the types its overload declares for its arguments, as
the first immediates of the call, and leaves every decision about types to
Rust.

`Program::parse` validates the program and resolves it:
- the version, the tree shape (an instruction reads only earlier ones, and
  every instruction but a root has exactly one reader), and the types of the
  leaves;
- each call against the registry (`registry.rs`, `ops/`), which picks the
  operation of its name and types, and inserts a CONVERT instruction before an
  argument whose type differs from the one the operation reads. A conversion
  carries its source type and its mode, CAST, IMPLICIT or COMPARE, as
  `BatchConversions` names them, so it reads its value exactly as the Java
  getter of the declared type does.

A call that Rust does not implement fails the parse with an `unsupported`
error, which tells Java to keep the consumer on the Java kernels.

## Evaluation

Evaluation runs column at a time over the rows of one batch. `eval.rs` walks
each tree with an explicit stack, so a deep expression cannot overflow the
thread's stack. Every instruction evaluates over a selection, the rows whose
value its readers need, as an ascending list of rows or the whole batch:
- CASE, COALESCE, AND, OR and the guarded operations narrow the selection of
  each operand to the rows that read it, as the Java kernels' per-row
  `get(row)` does. A vector holds a value only at the rows of the selection
  it was computed for; no reader looks at the others.
- A kernel computes the rows of its selection, so its cost follows the rows
  that read it. A kernel that cannot fail computes every row of the batch
  when its selection covers a quarter of the batch or more, which costs less
  than picking the rows out, and gathers the rows of a sparser selection.
- A kernel that can fail computes only the rows of its selection, so a row
  whose value no reader needs never raises an error, and records the failure
  of each failing row that has not failed yet.
- A CONSTANT or BIND is a scalar vector of one value; a kernel whose operands
  are all scalar computes one value.

### Operations

The registry resolves a call into one of these operations:
- `Kernel`: a function of one or two operands, see Vector code.
- `Guarded`: a kernel whose second operand Java reads only where the first
  passes a test, such as the divisor of REM or the scale of ROUND where the
  value is finite. The guard narrows the selection of the second operand.
- `Reversed`: a kernel whose operands evaluate last to first, where the Java
  kernel reads them in that order, since the operand read first decides
  which error a row raises.
- `And`, `Or`: the right operand evaluates only where the left does not
  decide the result, when it can fail.
- `Case`: each condition splits the remaining rows into those it selects and
  the rest; each arm evaluates on its rows; the merge writes each arm's
  values at its rows, and the else value or NULL at the rest.
- `Coalesce`: each value evaluates only where no earlier value is present,
  with Java's rules for the last value and for the types without NULL.
- `Forward`: the call's value is its converted first argument, as a CAST is.
- `Fixed`: a constant result that evaluates no operand, such as a comparison
  with the NULL literal or a rounding to a constant scale out of range.

### Vector code

Kernels are explicit vector code over `std::simd`. A formula maps vectors of
`LANES` (8) operands to a vector of results, with masks and selects for NULL,
the floating-point tolerance and the comparisons; `kernel1!` and `kernel2!`
declare a kernel from its formula. The loops around a formula (`map1`,
`map2`, `try_map1` in `ops/kernels.rs`) load, gather, scatter and store whole
vectors, and a batch whose rows are no multiple of the lanes computes its last
rows from a vector padded with zeros. Every formula is therefore total: no
lane panics, whatever value it holds.

A fallible formula returns its values and the mask of the lanes it computed;
only a vector with a failed lane takes the cold path that records failures.

A state picks the instruction set of the CPU once (`kernel::simd::Tier`), and
every loop runs through `kernel::simd::dispatch`, compiled for that set with
the formula inlined: AVX-512 or AVX2 on x86-64, NEON on AArch64. Only formulas
with no vector instructions compute lane by lane inside the vector loop:
integer division and remainder and the roundings to a scale. The `StrictMath`
functions are vector code, apart from the lanes of rare arguments, which the
scalar fdlibm functions (`ops/fdlibm.rs`) compute. The splits of the selections, the merges of CASE and COALESCE, and
AND and OR are vector code too (`rows.rs`): a split writes each row to the
next slot of both outputs and advances only the one its test names, with no
branch per row.

### Vectors

A vector holds the values of one instruction for the rows of a batch:
- **Fixed-width values** sit in their storage width, with the type's NULL
  sentinel. BOOLEAN is one byte, 0 or 1. BYTE, SHORT and BOOLEAN have no
  NULL. INT and LONG use MIN as NULL, FLOAT and DOUBLE use NaN, IPv4 uses 0,
  GEOHASH uses -1, and DECIMAL8 to DECIMAL64 use the MIN of their width.
- **Wide values** sit in 16 or 32 bytes, in Java's word order: DECIMAL128 as
  [hi, lo], DECIMAL256 as [hh, hl, lh, ll], UUID and LONG128 as [lo, hi],
  INTERVAL as [lo, hi], and LONG256 as [l0, l1, l2, l3].
- **Text** is a vector of (pointer, length, flags) views, each pointing into
  an input column or into the vector's own arena. VARCHAR and BINARY views are
  UTF-8 or bytes; STRING views are UTF-16. NULL is a flag, so an empty string
  differs from NULL.
- **Arrays** are (pointer, length, array type) views, in the array encoding of
  `ArrayTypeDriver`.

Arenas and vectors belong to the driver's State and grow through the query's
`QdbAllocator`; a batch reuses them.

### Inputs

`evaluate` reads the batch through a `#[repr(C)]` array of column
descriptors, one per input column the program reads:

```
ColumnDesc: layout i32, type i32, data u64, data size u64, aux u64, aux size u64,
            index u64 (0: identity), identity start i32, identity step i32,
            errors u64 (0, or the physical rows that hold an error, ascending i32),
            error count u64,
            symbols u64 (0, or the dictionary of a SYMBOL column, see Symbols)
```

The layouts are those of `ColumnView`: FIXED, VARCHAR, VARCHAR_SLICE, STRING,
BINARY, ARRAY and ABSENT. Rust decodes them with the formats of qdb-core's
column drivers and of `VarcharTypeDriver`. A row whose physical row holds an
error is an error cell of every value that reads it. Java lists the errors of
a column only when the column has errors.

### Outputs

Each root writes an output column in the layout `ColumnView.layoutOf` gives its
type, into buffers its State owns, valid until the next evaluation. Java
publishes them with `ColumnView.of` and the identity mapping. A constant root
writes one row, which Java maps with `mapConstant`, as `BatchProjection` does.

### Errors

A failing cell does not abort the batch. Rust records the row, the root, an
error kind and the kind's arguments: the value, source type and target type of
a failed cast (`InconvertibleChar`, `InconvertibleLong`), the precision of a
decimal overflow, and so on. The cell then holds the
type's NULL. Java turns each record into the exception the Java kernel throws
for that row, through the same factory, so the messages are identical, and
stores it with `ColumnBuffer.appendError`'s rules:
- A kind that the Java kernels raise as a cell error becomes a cell error.
- Any other kind ends the column's completed prefix at that row, as
  `BatchOperator.deferRowError` does.

## Runtime values

The state takes the values one execution fixes: bind variables through
`setBind`, the others with P8:
- bind variables, in their types;
- `now()` per precision;
- the principal;
- the values and value sets of the sub-queries the expression reads, which Java
  computes from their cursors at open, as `BatchScalarCursor` does;
- the runtime-constant arguments that Java folds at open.

`sysdate()` and `systimestamp()` read the clock per row through a clock that
Java passes as a function pointer of the `MicrosecondClock` / `NanosecondClock`
the context holds.

**Random values.** The `rnd_*` functions draw from `io.questdb.std.Rnd`, which
is xorshift128+. Rust implements the same generator and every draw function
bit for bit. The state, two longs, moves between the Java `Rnd` of the context
and the State at the start and end of each evaluation, so that one sequence
spans the execution, as it does in Java. A projection with a volatile column
evaluates row by row, left to right, as `BatchProjection` does; Rust keeps that
order, rows first, columns second.

**Time zones.** Java exports the transitions of a `TimeZoneRules` (the arrays
`AbstractTimeZoneRules` caches, plus its fixed offset or its last rules) once
per zone and program. Rust evaluates `getOffset` and `getLocalOffset` with them.
A per-row zone name resolves through a zone table that Java exports at open, by
the same parsing as `Dates.parseOffset` and `TimeZoneRuleFactory`.

**Formats.** Rust compiles `DateFormatFactory` patterns with the locale's names,
which Java exports, and `Numbers` formatting and parsing, ported digit for
digit.

**Symbols.** The dictionary of a table's SYMBOL column is the mapped memory of
its `SymbolMapReader`: the offsets and the UTF-16 values. Java passes their
addresses with the column, and the table generation that `DictionaryKeys`
reads. A computed symbol, such as a cast to SYMBOL, has a dictionary that its
State owns.

**Host services.** A few functions exist only for their effect on the server:
`cancel_query`, `dump_memory_usage`, `dump_thread_stacks`, `flush_query_cache`,
`reload_config`, `wait_wal_table`, `touch_table`, and the test factories of
`griffin/engine/functions/test`. Rust calls Java for them through a host-call
table with the JNIEnv of the current call. That is a call into the server's
services, not an evaluation of the expression in Java. Rust evaluates every
argument and every surrounding call itself.

**Exact mathematics.**
- `sin`, `cos`, `tan`, `asin`, `acos` and `atan` follow Java's `StrictMath`,
  which is fdlibm; Rust computes fdlibm 5.3's algorithms in vector code.
- `exp`, `log`, `log10`, `sqrt`, `pow`, `atan2` and the tangent inside `cot`
  use `Math` in Java, whose results may differ from fdlibm in the last place.
  Rust uses the same fdlibm algorithms, and the differential tests (Testing)
  measure the differences; any that remain are reported and decided before
  the switch.
- `java.util.regex`, which LIKE, ILIKE, `~`, `!~`, `regexp_replace` and
  `matches` use, gets a Rust engine with Java's syntax and backtracking
  semantics. It is a sub-project of its own, with a differential fuzz test
  against `java.util.regex`.

## Java side

- `NativeExpressionLowering` lowers a `BoundExpression` with the overloads,
  implicit conversions and constant folding that `BatchExpressionCompiler`
  uses. It reads the same `ScalarLowering.Operation` of each registration and
  writes program bytes.
- `NativeExpression` is the plan-scoped artifact: the Rust `Program`, created
  once per plan build and destroyed with the plan, like JIT code.
- `NativeExpressionState` is the State of one driver. It is opened per
  execution, binds the batch's columns into its descriptors, evaluates, and
  publishes the outputs and the errors.
- The consumers keep their current shape. A projection, an aggregate argument
  or a residual holds a `NativeExpressionState` in place of a `BatchExpression`
  once it switches.

## Testing

- **Differential tests.** Every opcode, over every signature it implements, is
  evaluated by the Java kernel and by Rust on the same batches, and the two
  must agree cell by cell, in values and in errors. Each batch varies:
  - the value classes CLAUDE.md lists: NULL, zero, negative, positive, MIN and
    MAX and one step inside each, special values, and empty versus NULL text;
  - the layout: identity, index mapping, a constant column, and rows with
    errors.

  A seeded generator adds random values, and the test prints the seeds.
- **Registry test.** It goes over every registration of
  `BuiltinFunctionLowerings` and every CAST pair the lowering accepts, and
  lists those that Rust does not implement. A consumer switches when the list
  is empty for everything the consumer can see.
- **Rust unit tests** per family, under `cargo test --lib`, with the four
  checks of CLAUDE.md. They check each vector formula against the scalar port
  of the Java helper it implements, lane by lane, and evaluate programs under
  every instruction set the CPU supports against the scalar oracle tier, bit
  for bit, over batches whose rows are no multiple of the lanes and over
  dense and sparse selections. The scalar fdlibm functions must return the
  bits Java's `StrictMath` returned for fixed vectors and for a seeded random
  sweep, and every vector math function the bits of its scalar function, on
  the same data and on the arguments around each of fdlibm's branch
  thresholds.

## Phases

| Phase | Content |
|---|---|
| P0 | The framework: program format and parsing, vectors, selections, inputs, outputs, errors, State, JNI, Java lowering, the differential harness and the registry test. Its operations are the 118 generated fixed-width kernels, the primitive comparisons, AND, OR, NOT, CASE, SWITCH, COALESCE and NULLIF over fixed-width values, and the casts between fixed-width types. |
| P1 | Text: STRING and VARCHAR reads and comparisons, CONCAT, LENGTH, slices, LOWER and UPPER, trims, pads, REPLACE, POSITION, STRPOS, STARTS_WITH, SPLIT_PART and QUOTE_IDENT, and the casts between text and every type, with `Numbers` formatting and parsing. |
| P2 | Time: timestamp parts in micros and nanos, DATEADD, DATEDIFF, DATE_TRUNC, TIMESTAMP_FLOOR and CEIL, TO_TIMEZONE and TO_UTC, intervals, and the format and parse patterns. |
| P3 | DECIMAL8 to DECIMAL256: arithmetic, comparisons, rounding, casts and the errors of overflow. |
| P4 | Wide types: LONG256, UUID, LONG128, GEOHASH, IPv4 and INTERVAL operations; geo and finance functions. |
| P5 | Arrays: transforms, reductions and subscripts. |
| P6 | Patterns: LIKE, ILIKE, GLOB and the regex engine; REGEXP_REPLACE, JSON_EXTRACT, MD5, SHA1, SHA256, BASE64. |
| P7 | Symbols: dictionaries, symbol casts, symbol IN and equality across generations. |
| P8 | Execution values: `rnd_*`, `now`, `sysdate`, `systimestamp`, bind variables, sub-query values and sets, host services, RECORD_FIELD. |
| P9 | The switch: projections, aggregate arguments, join residuals and NULL-key checks, computed partition keys; then the lazy projection and the `recordFunction` consumers. The Java kernels stay only where filters still use them. |

P1 to P8 are independent once P0 lands, and can proceed in parallel.
