# Rust expressions of the batch engine

This note defines the expression engine the batch engine runs in Rust (`qdbr`,
module `kernel::expr`): what Java hands it, how it evaluates a batch, and what it
hands back. It follows the kernel contract of `core/rust/qdbr/src/kernel/mod.rs`. Java
schedules, cancels and limits memory. Rust computes over memory that Java
passes by address. Rust never panics and allocates nothing per row.

## Decisions

- **Rust evaluates every expression over a batch, with no Java fallback**:
  projection columns, filters, aggregate and window arguments, the ON residuals
  and the keys of joins, and the computed keys of partition aggregates. A
  function that a factory outside of this repository adds without saying how a
  batch evaluates it fails the compilation of the query, see Server functions.
- **Rust never calls Java.** Java hands it what it needs before a call, and acts
  on what the call returns.
- **Three things stay outside.** An expression that calls a function of the server
  runs in Java, see Server functions. An expression that a consumer reads
  row by row, such as a column of a lazy projection or the argument of a window
  function without a batch kernel, is a tree of plain `Function`s, as in the
  LEGACY engine: vectors of one row gain nothing. And so is an expression that
  waits for WAL progress, see Waits.
- **Rust reproduces the semantics of Java's functions**, those the LEGACY engine
  runs row by row: values, NULLs, wrapping, the floating-point tolerance, the
  errors and their messages. They are the reference that the differential tests
  compare against (see Testing). Differences from Java lists the exceptions, all
  of them.
- **The trigonometric, exponential and logarithmic functions compute as
  `StrictMath` does**, in vector code (`ops/vmath.rs`): fdlibm 5.3's
  algorithms, restructured so that every lane runs one main path and rare
  arguments take a cold path, with each lane performing fdlibm's operations
  in fdlibm's order. Every lane returns `StrictMath`'s bits, on every tier and
  platform: the code uses no fused multiply-add. On AArch64, whose vectors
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
   |  NativeExpressions.createProgram, once per plan build
   v
Program (Rust)             validated, with its compiled state: patterns,
   |                       zone rules, formats, constant sets
   |  createState per driver; bind and open per execution, which
   |  renewState ends; a large state goes with its execution
   v
State (Rust)               the runtime values of one execution: bind
   |                       variables, now(), the random sequence,
   |                       sub-query values, symbol dictionaries
   |  evaluate, per batch
   v
Output columns             Rust-owned buffers, which Java publishes as
                           ColumnViews, and the errors of their cells
```

Java binds the `extern "C"` functions of libquestdbr through `java.lang.foreign`
(`NativeCalls`, and `kernel/boundary.rs` on the other side), not through JNI.
- *Arguments* are numbers and addresses. A function that can fail returns a long;
  one value of it says that the call failed, and Java then reads the message from
  the thread and throws a `CairoException`.
- *One way.* No function calls Java. One that lacks something only Java has
  returns, says what it lacks, and Java calls it again, see `NativeExpressions.nameCharacter`.
- *Safepoints.* A function that works on a batch is no `critical` one, which the
  garbage collector would wait for. A getter of a few fields is.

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
         position i32  where the expression starts in the statement
         arg count u16, immediate count u16
         args u16[]    indexes of earlier instructions
         imms i64[]    the operation's parameters
roots  : the instructions whose values are the outputs
pool   : the bytes of the constants
```

The operations are those of `ScalarLowering.Operation`, by name, those a family
adds for a call the enum does not split finely enough, such as the `RND_*`, and
the structural ones below. Java's lowering is a thin serializer: it writes each
call with the types its overload declares for its arguments, as the first
immediates of the call, and leaves every decision about types to Rust.

The leaves:
- COLUMN: the index of an input column.
- CONSTANT: the offset and the length of the value in the pool: a fixed-width
  value, or the bytes of a VARCHAR, STRING or BINARY. A length of -1 is the
  NULL of a type whose values vary in size, so an empty text differs from it.
- BIND: the index of a slot, which holds a value one execution fixes.
- BIND_LIST: the index of a slot that holds a list of values, which only an
  operation that prepares its kernel from the list reads (see Prepared
  kernels).
- CONSTANT_LIST: many constants of one type in the pool, one after another,
  which only such an operation reads too.

The structure:
- LET(value, body) and REF(value): the body reads one value several times, and
  it evaluates once. A REF is no reader of the value, so the program stays a
  tree. The body is the run of instructions between the value and its LET.
- CHOOSE(index, arms...): the arm that the INT index names, the last one when
  the call has an else, or NULL. Only the chosen arm of a row evaluates.

A program counts its instructions in 16 bits, so it holds at most 65,535. The
elements of an IN are one list, so their number does not count.

`Program::parse` validates the program and resolves it:
- the version, the tree shape (an instruction reads only earlier ones, and
  every instruction but a root has exactly one reader), and the types of the
  leaves;
- each call against the families of operations (`ops/`, see Adding a family),
  the first of which that implements the name over the types picks the
  operation (`registry.rs`), and inserts a CONVERT instruction before an
  argument whose type differs from the one the operation reads. A conversion
  carries its source type and its mode (`registry::Mode`), such as CAST, IMPLICIT
  or COMPARE, so it reads its value exactly as the Java getter of the declared
  type does. The decimal arguments of GREATEST and LEAST convert in a mode of
  their own, CANDIDATE, a CAST whose error shows the value without its sign and
  an instant by its own type, as Java's does.

A call that Rust does not implement fails the parse with an `unsupported`
error, which fails the compilation of the query.

## Evaluation

Evaluation runs column at a time over the rows of one batch. `eval.rs` walks
each tree with an explicit stack, so a deep expression cannot overflow the
thread's stack. Every instruction evaluates over a selection, the rows whose
value its readers need, as an ascending list of rows or the whole batch:
- CASE, COALESCE, AND, OR and the guarded operations narrow the selection of
  each operand to the rows that read it, as Java's functions read it row by
  row. A vector holds a value only at the rows of the selection
  it was computed for; no reader looks at the others.
- A kernel computes the rows of its selection, so its cost follows the rows
  that read it. A kernel that cannot fail computes every row of the batch
  when its selection covers a quarter of the batch or more, which costs less
  than picking the rows out, and gathers the rows of a sparser selection.
- A kernel that can fail computes only the rows of its selection, so a row
  whose value no reader needs never raises an error, and records the failure
  of each failing row that has not failed yet.
- A CONSTANT or BIND is a scalar vector of one value; a kernel whose operands
  are all scalar computes one value. The vector of a constant, or of a
  fixed-width value computed from constants that cannot fail, keeps its value
  from batch to batch.
- **Straight trees need no stack.** Where every instruction of a tree evaluates on
  the rows of its root (`Instr::levels`), as in most arithmetic and comparisons,
  the operands evaluate by recursion, up to 16 levels deep, which costs a batch
  less than the steps of the stack. A `Guarded` kernel is part of such a tree
  when its later operands cannot fail; in a batch with a column that holds errors
  every tree takes the stack.
- **Operands that cost less than their selections evaluate whole.** Where no
  operand of a CASE or a COALESCE, or no right side of an AND or an OR, can fail,
  and a few light kernels compute them (`BLENDED_WORK` in `eval.rs`), they evaluate
  on every row of the instruction, and each arm replaces the values at its rows by
  mask (`ops/blend.rs`). To list the rows of each arm and to write its values back
  row by row costs more. A kernel over decimals of 64 bits counts as light, one over
  decimals of 128 bits as four, and a value that holds for the execution as nothing.

### Filters

`filter.rs` evaluates the conjuncts of a BOOLEAN root for the rows that those before
them kept, and appends the rows that pass to a list. It evaluates the instructions
of the program, so a filter reads the values and raises the errors that its root does.

**The order of the conjuncts** (`adaptive.rs`) starts as the query writes it. Each
driver times one conjunct of a batch now and then, works out from the times which two
neighbours would take less in the other order, and has them change places. They change
back when they do no better. A conjunct that can fail or that draws random values keeps
its place among the others and lets none pass it, so no other row fails and every row
draws the same values. Once no change promises a gain the clock rests, longer each
time.

**Conjuncts on Parquet dictionaries** (`parquet_read/dictionary_filter.rs`). Before a
driver decodes a Parquet morsel, it tests the conjuncts that read one column, and whose
column has a dictionary in the row group, once per entry of the dictionary:
- *Rows.* A vector loop looks the encoded indexes of the rows up in the set of the
  entries that pass, without a value of the column. A page whose rows no entry can
  keep does not decompress.
- *What stays for the evaluation by row:* the rows of the pages of the chunk that hold
  values instead of indexes, a conjunct that reads several columns or draws random
  values, and a dictionary with more entries than there are rows to read.
- *NULL* is no entry; the conjunct evaluates for it once.
- *Errors.* An entry that fails is an error only for a row that uses it and that every
  earlier conjunct lets through. The test leaves such a row to the evaluation by row,
  which raises the error.
- *The decode* (`RangeSelection`) then reads the rows that are left: those alone when
  they are at most three quarters of the rows and form few runs of neighbours. When
  the dictionaries decided the whole filter of a morsel, it leaves out the columns
  that only the filter reads.

EXPLAIN lists the conjuncts that a dictionary can decide as `dictionary filter` on the
scan. Whether a row group has the dictionary shows only at run time.

### Memory of a batch

A query under a memory limit gives each writer of batches a share of it,
`QueryBudget.getBatchShare()`, and Java cuts its batches so that what they keep
fits the share. An engine that computes a vector at a time also holds the scratch
of a whole batch: `length(rpad(s, 100_000))` returns 4 bytes a row and computes
100,000. Two rules keep both in bounds:

- **The outputs are Java's to size.** They live in memory of their own
  (`Values` in `output.rs`, `NativeOutputs` in Java), which a `BatchView` owns
  and takes from its `BufferPool` as it takes a `ColumnBuffer`. A batch that a
  reader keeps holds that memory and nothing else, neither the state nor the
  input, so the bytes it reports are the bytes it takes, and `BatchDriver` and
  `EmittedBatches` cut the next batches from them. A consumer that reads the outputs in place, such as a filter or an
  aggregate, passes no such memory and reads that of the state.
- **The scratch is the engine's to bound.** The state evaluates a batch in
  pieces of consecutive rows (`pieces.rs`), as many at a time as keep the scratch
  within 1 MiB, and within 1/32 of the share under a limit, and appends what each
  piece computes to the outputs. The rows of a piece follow from the widths
  of the vectors, and from the bytes a row of text or array took in the pieces
  before; the first piece of a state is one row, and none has more than 8 times
  the rows of the largest before it. Most programs compute fixed-width values
  alone, whose batches are one piece.

The alternative was an evaluation that stops once its outputs pass the share and
reports the rows it completed. It leaves the scratch unbounded, and the driver
would need to hand the rest of a batch back to the operator before it. A piece
needs neither: every row of the batch evaluates in one call.

No row evaluates twice, and the pieces run in the order of the rows. So the
random sequence, the clocks and the sequences see the calls they would
see in one piece, in the same order. A program with such calls whose roots
evaluate row by row does so within each piece. A failed row keeps its error, with a
copy of the text it shows, and the later pieces go on.

An allocation in Rust that would pass the limit fails the call, and the query
with it. Only Java's own allocations have the query give memory back first
(`MemoryTracker.reserve`). An
arena that knows from the batches before what it will hold allocates that and
1/64 more, so a kept batch wastes little.

### Operations

The registry resolves a call into one of these operations:
- `Kernel`: a function of one or two operands, see Vector code.
- `Guarded`: a kernel whose later operands Java reads only where the first
  passes a test, such as the divisor of REM or the scale of ROUND where the
  value is finite, the start and length of SUBSTRING where the text is present,
  or the bounds of a decimal BETWEEN where the value is. The guard narrows the
  selection of the operands after the first.
- `Reversed`: a kernel whose operands evaluate last to first, where Java reads
  them in that order, since the operand read first decides
  which error a row raises.
- `And`, `Or`: the right operand evaluates only where the left does not
  decide the result, when it can fail.
- `Case`: each condition splits the remaining rows into those it selects and
  the rest; each arm evaluates on its rows; the merge writes each arm's
  values at its rows, and the else value or NULL at the rest.
- `Coalesce`: each value evaluates only where no earlier value is present,
  with Java's rules for the last value and for the types without NULL.
- `Choose`, `Let` and `Ref`: CHOOSE, LET and REF of the program. A LET
  evaluates its value over the rows its body is asked for, so a REF finds the
  value of every row it may be read for.
- `Through`: a conversion of two steps, whose first one is a call's own.
- `Forward`: the call's value is its converted first argument, as a CAST is.
- `Fixed`: a constant result that evaluates no operand, such as a comparison
  with the NULL literal or a rounding to a constant scale out of range.
- `Prepared`: a kernel with state compiled from some of its operands, see
  Prepared kernels.
- `Staged`: a kernel whose operands Java reads one stage after the other, each
  only where the operands before it left the result open: the levels of an order
  book until one fills the price, the endpoints of a BETWEEN over instants until
  one is NULL, or the elements of an IN until one matches. Before a stage reads
  an operand that can fail, the `Staging` of the operation narrows the selection;
  the kernel itself computes from whole operands. `Guarded` is the case of one such stage.
- `Ordered`: a prepared kernel whose rows act on something shared, the random
  sequence, see Random values.
- `ConstantList` and `BindList`: a list, which only a setup reads.

The evaluator knows these shapes and nothing else: no operation's name, and no
type outside the inputs and outputs. What an operation means lives in its
family.

### Prepared kernels

Some operations compile something from their operands before they see a row:
the set of an IN, a pattern, a format, the rules of a time zone. Such an
operation resolves to a `Preparer` (`prepared.rs`), which names the operands
the compilation reads, its setup, and the function that compiles them into a
`PreparedKernel`.

The conversion of an operand can be such an operation too. A text that an IPv4
compares with is read once, before any row, and fails the execution if it is no
address, where any other operation reads it row by row.

Three properties decide where the compiled state lives:
- **When it is built follows from the setup operands.** Constants alone:
  `Program::parse` builds the kernel, once per plan, and all drivers share it.
  A bind variable or another value the execution fixes among them:
  `State::open` builds it, once per execution. A setup operand that changes
  from row to row is rejected at parse, so an operation that accepts one
  needs a plain kernel for it.
- **A prepared kernel is immutable.** `PreparedKernel` requires `Send + Sync`,
  and `run` takes `&self`. Whatever a run changes is the kernel's `Scratch`,
  which each state creates on first use and keeps from batch to batch.
- **A setup value that no kernel can be prepared from is a cell error of row
  0**, which `open` leaves in the state's own values, and Java fails the execution
  with it.
  That holds for a constant too: the parse leaves such a kernel unprepared, so
  a plan builds and its execution raises the error, as in Java.

The setup operands are ordinary expressions. The preparation evaluates them
over one row, and no batch evaluates them again.

`ops/sets.rs` holds the sets and maps that kernels prepare, over words, wide
values, doubles and texts. Up to 16 elements compare with every key, integers in
the width of the key; more are an open-addressing table. Both look up a vector of
keys at a time. Doubles equal
within the tolerance of `=`, so a set of them is sorted, and the map of a SWITCH
finds the first WHEN value that equals the key, as Java compares them in order.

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
with no vector instructions compute lane by lane inside the vector loop: the
quotients and remainders of LONGs of more than 51 bits, on AArch64 of all LONGs,
which its scalar registers divide as fast. The `StrictMath` functions and the
roundings to a scale are vector code, apart from the lanes of rare arguments,
which scalar functions compute. A formula of a few instructions with a BOOLEAN
result writes 32 rows at a step, whose masks fill whole registers. The splits of the
selections, the merges of CASE and COALESCE, and AND and OR are vector code too
(`rows.rs`): a split writes each row to the next slot of both outputs and
advances only the one its test names, with no branch per row.

The formulas over texts work on the heads of 8 views (see Vectors), which
decide a comparison, a set test or a length for most rows, and settle the lanes
they leave open one at a time (`ops/text/kernels.rs`). The entries of a native
VARCHAR column become views 8 at a time as well. LOWER, UPPER and the casts
between VARCHAR and STRING hold a text of up to 16 ASCII characters in one register
and store it without a loop over its length (`Short` in `ops/text/units.rs`).

One loop per instruction, and no loop that fuses several: the values between two
loops stay in the first cache, so `a * b + c` over doubles would gain 0.06 ns a row,
and `price * (1 - discount)` over decimals nothing.

### Texts and numbers

A family writes a text in one of three ways:
- a part of an operand, such as TRIM or SPLIT_PART, is a view of the operand's
  bytes, and copies nothing;
- a text of its own, such as that of LPAD or LOWER, reserves its size in the
  arena and writes its units once. REPLACE counts the terms first only where
  the text may grow;
- CONCAT works a column at a time. Its first pass adds up the most room each
  row can need, one reservation takes the room of the batch, each operand
  appends to the end of every row in a loop of its own type, and the last pass
  makes the views. Each row has room for 16 units more, so that a text of up to 16
  ASCII characters writes a vector of them and needs no loop.

The length of a computed text needs no text where Java computes it from the
operands: SUBSTRING_LENGTH, PAD_LENGTH and TO_CHAR_BINARY_LENGTH take the lengths of
the operands, see `NativeExpressionLowering.lowerLength`. They differ from the text as
Java's do: a constant slice that ends before the text starts is NULL and has the
length 0, a slice of a negative length does not fail, and a length checks no limit.
Only the outermost function is spared: the length of a slice of a slice or a pad
computes the inner text, whose error a row may then raise.

`ops/text/find.rs` searches: it compares the first and the last unit of the term
with a vector of positions at once and tests the units between them only
where both match. `ops/text/unicode.rs` holds the case and letter tables of
JDK 25 (Unicode 16), which a kernel reads only where a unit is no ASCII. A later
JDK may know more letters; the sweep of all units in `NativeTextExpressionTest`
then fails.

`ops/digits.rs` converts between numbers and decimal digits for every family: the
shortest digits of a DOUBLE or a FLOAT with the algorithm Java's
`Double.toString` uses, and the closest number to digits, which needs the exact
arithmetic of the standard library only near the middle of two numbers.
`ops/text/format.rs` lays numbers out as `Numbers.append` does, and
`ops/text/parse.rs` reads them with the grammar of `Numbers`: underscores in
integers, the suffixes `L`, `d` and `f`, NaN, Infinity and hexadecimal floats.
`ops/decimal/text.rs` does both for decimals.

A text that spells no value is NULL in a `Mode::Cast`, or 0 for a type without
NULL, and fails in the other modes; an explicit cast to a decimal fails too, as
in Java. POLICY_TEXT (`PolicyTextFunctionFactory.convert`) reads a text as
`Mode::Implicit` does and returns NULL, or 0, where that fails.

### Decimals

**Narrow types.** SQL gives a product of decimals the type DECIMAL(76, s), whose
values take 256 bits. The digits of the operands say how many a value really
has: 18 for a product of two DECIMAL(9, 2). When a program resolves,
`ops/decimal/digits.rs` gives each value the narrowest type that holds its
digits at its scale, from the columns up through sums, products, choices, casts
and roundings, and the kernels compute in that type. An instruction keeps the
type SQL declares beside it. The checks of the binder's types and the errors
read the declared one, and a root converts to it, so no result, no NULL and no
failure differs. A kernel that writes any storage (`Kernel.has_any_storage`)
writes that of its reader, which saves the conversion.

**Classes.** A decimal kernel (`ops/decimal/`) computes in one of four integers,
the narrowest that holds the digits of its operands and its result:
- up to 9 digits, 32 bits, two of which multiply into 64 bits in one instruction;
- up to 18 digits, 64 bits;
- up to 38 digits, 128 bits;
- above, 256 bits (`wide.rs`), which hold their words in place and allocate
  nothing.

Its formula compiles once in each class. It takes its operands in the storage of
the class, where they lie, and writes its result there. An operand of another
storage, a type of BYTE to LONG included, a result of another storage, and the
rows of a selection go through a strip of 4 KB in the first cache
(`strips.rs`), so a pair of storages needs no loop of its own. One value for
every row rescales once.

No instruction set divides integers in vectors or computes with 128 bits. So a
kernel that divides, rounds or computes with wide integers first tries a vector
of its rows as doubles (`vectors.rs`), which are exact up to 2^51 and hold nearly
every decimal of a real column; the rows with a larger number take the integers
above. A strip that starts with large numbers skips the attempt. Where the CPU
multiplies and adds with one rounding, on every tier but SSE2, a second double
holds what the first lacks: a quotient then needs only operands and a result
below the bound, not the scaled dividend, and a cast to a DOUBLE or a FLOAT takes
decimals of any size, all but those next to the middle of two doubles.

The same bound tells whether a row can fail at all. A kernel that cannot fail
carries no check of its results; one that can compares each result with the
limits of its type. A division by a power of ten multiplies by a
precomputed reciprocal, and a division of wide integers runs Knuth's algorithm
D over 64-bit digits.

The casts of DOUBLE and FLOAT read the shortest decimal text of the number
(`ops/digits.rs`), as Java does. A cast takes the text's digits from exact
arithmetic where the number and the scale allow it, and formats the number
otherwise.

Rounding or truncating a decimal by 76 digits raises a `NumericException`
that Java's functions let through, which fails the query and not the cell. Its
record names no operator.

### Wide types

The kernels over LONG256, UUID and LONG128 (`ops/wide/`) compute blocks of 8
values, which `ops/blocks.rs` loads as one vector per 64-bit word, so an
equality, an unsigned order or a carry is the same vector code as over a LONG.
The digits of a UUID and of a LONG256 are text the vectors read and write 16 or
more characters at a time. A GEOHASH is a number in the storage of its
precision, and the text or the coordinates of one become its bits without a
loop over the bits.

NULL differs per type, and each formula tests its own: every word MIN for UUID,
LONG128 and LONG256, so a value that shares a word with NULL is none; 0 for
IPv4, which compares unsigned; -1 in every width of GEOHASH; and an INTERVAL is
NULL when its start is.

A network and the prefixes of a WITHIN that an execution fixes are prepared into
masks. Where they change from row to row, a text that is no network holds no
address, and a prefix of more bits than the geohash is the prefix of none.

### Arrays

An array is a view like a text (`array.rs`), of one of two forms:
- a **data entry**, as a column holds it: the lengths of the dimensions, then
  the elements;
- a **derived array**: a header in the arena of the vector, with the lengths,
  the strides and the address of elements that another view points at. A
  slice, a sub-array, a transpose, a flattened array without gaps and a cast to
  more dimensions write such a header and copy no element, as Java's
  `DerivedArrayView` does. The view has a flag for it.

Every kernel reads both forms through `Array`: the type, the shape, the strides,
and whether the elements are contiguous. A NULL array has the view's NULL flag;
an empty one has a shape with a 0. An operation that computes elements writes a
data entry into its arena, and an output gathers a derived array into one, so a
consumer sees the layout of `ArrayTypeDriver` alone.

The loops (`ops/array/kernels.rs`) run over lanes of 8 elements where the
operands are contiguous, and element by element along the innermost stride
otherwise. Where the result depends on the order of the additions, the order is
Java's:
- ARRAY_SUM and ARRAY_AVG of an array without gaps call `vec_agg.cpp` in Java.
  Its x86-64 build adds up eight columns, its AArch64 build has no such kernel,
  so Java adds in the order of the elements. Rust does the same on each.
- Every other sum, and those of a view with gaps, add in the order of the
  elements.

**The immediates of the calls.** Java's functions show the positions of operands
in their errors and limit the elements of a result
(`cairo.max.array.element.count`). A call carries both after the declared types
of its arguments, see the table in `ops/array/mod.rs`. `NativeArrayLowering`
writes them, with the limit of the configuration. The lowering flattens a literal of numbers into its elements in row-major
order and names a literal of other arrays ARRAY_STACK, an operation of the
program alone.

**Dimensions a type does not tell.** The type of an array bind variable may leave
the dimensions open. The value of such a slot has the type code in its aux entry,
as a column of such arrays does. The checks of Java that need the dimensions fail the
query as it opens, also over a table without rows. They are part of the functions
of the call, so `NativeArrayLowering` adds a slot that opens those functions and
holds no value (`NativeSlot.check`). A call that reads a sub-query has no such slot,
which would read the sub-query once more: Rust makes the checks for each row whose
arrays are not NULL, with the same message and position.

### Time

The operations over time (`ops/time/`) are generic over the precision of their
operand: TIMESTAMP in microseconds, TIMESTAMP_NS in nanoseconds, and DATE in
milliseconds for the formats. The lowering and `timestamp_arg` read any other
operand as Java's getter of a timestamp does: text as nanoseconds, a DATE or a
number as microseconds.

**The calendar** (`calendar.rs`) is branch-free vector code. An instant splits
into its day and the time since midnight with a floor division, which
multiplies by a precomputed reciprocal, and the day into a civil date with the
arithmetic of Neri and Schneider, exact for every day of the 64 bits. The parts,
the sums, the differences and the floors to months and years work on that date;
a floor to a unit of fixed length needs only the reciprocal of its length, as a
DOUBLE where the instants without the zeros they share with it fit one.
Instants wrap where Java's do.

**Zones** come from Java, never from a time-zone database of Rust's own.
`NativeDateLocales` registers the transitions and the last rules of every zone
that `TimeZoneRuleFactory` knows, once per process, before the first program
that needs them. A zone turns each function a query asks of it, such as the
offset of an instant or of a local time, into a table of steps, and the kernels
search the table 8 instants at a time; beyond the table the rules answer. A
constant zone resolves when its kernel is prepared, and a zone that changes
from row to row through a cache of the last names.

**Formats** (`pattern.rs`, `print.rs`, `parse.rs`) compile a pattern into a list
of steps when the kernel is prepared, with the names of a locale that
`NativeDateLocales` registers. The binder accepts constant patterns alone, so
no pattern compiles per row. Printing computes the parts of 8 instants at once
and copies the names and the digits.

**Text that a comparison reads as time** spells an instant to more or fewer
digits than the operand holds. The lowering turns such a side into an INTERVAL
of the operand's type, from the first value not before the instant to the last
one not after it, whose bounds cross when no value equals it. EQ_TEMPORAL and
BETWEEN take these pairs, and one order comparison needs one of the two.

A SYMBOL that equals an instant is such a text too. SYMBOL_RANGE reads it with the
rows even when no row changes it, since a malformed symbol fails the rows that read
it, and any other malformed text of an execution the query.

Instants of two precisions compare in the finer one. A side that no row changes converts once, as the execution opens,
where Java's equality does so, and fails the query when the other precision cannot
hold it (`Mode::CompareOnce`); in every other place such a value fails its rows.

**IN over instants** splits its elements. Those the execution fixes become
ranges in a BIND_LIST of INTERVALs, which `NativeTimeLowering.ranges` computes
with the parser of Java's planner; the kernel sorts and unites them, and
searches them 8 keys at a time. The others are operands: an instant compares,
and a text spells an instant or a tick expression, `[2024-01-[01..05]]T09:30#wd`.
`ticks.rs` parses tick expressions as `IntervalUtils` does, with the exchanges
of the server's `TickCalendarService`, which `NativeTickCalendars` registers.
A text that repeats from one row to the next parses once.

The operations that the lowering writes and `ScalarLowering.Operation` does not
know are listed at the top of `intervals.rs`, `texts.rs` and `ticks.rs`.

### Patterns

A pattern never changes within an execution, so each of these operations is a
prepared kernel, and a NULL pattern has its result without a look at the value.

**LIKE, ILIKE and GLOB** (`ops/pattern/`). The wildcard that matches any text cuts
the pattern into segments of literals and wildcards of one character. The first
segment is anchored at the start of the text and the last at its end; each of
the others matches at the leftmost place after the one before it, so no match
goes back. The search for a literal compares two of its rare units with a block
of the text at once, and the whole literal where both match. A text on which
that goes wrong too often continues with the algorithm of Knuth, Morris and
Pratt. No text and pattern therefore cost more than a small multiple of their
lengths.

**Regular expressions** (`ops/regex/`): MATCH, NOT_MATCH and REGEXP_REPLACE, with
the syntax and the matches of `java.util.regex` of JDK 25.
- `syntax.rs` reads a pattern as `Pattern` does, into a tree: the same
  constructs, flags and Unicode 16 classes, and for a malformed pattern the same
  description at the same index. The names of characters (`\N{..}`) alone come
  from the JVM. A state that opens with a name it does not know fails with
  `RegexName`; Java looks the name up with `Character.codePointOf`, tells the state
  (`qdb_expr_name_character`) and opens it again. The state keeps the names.
- `machine.rs` runs every pattern. It backtracks in Java's order, with Java's
  rules for the captures that stay after a body matched. Its stack is its own, so a
  text of any length matches without a stack overflow. Vectors skip to where a
  match can start and take the runs of a set of characters. A pattern that is one
  such run, `([0-9]+)`, needs no steps at all.
- `automaton.rs` hands the patterns that need no backtracking to the crate
  `regex-automata`, whose time is linear in the text. It declines those where the
  crate would match something else than Java: references, looks, possessive and
  atomic groups, `\X`, `\G`, and groups in a repetition that the result needs. A
  guard sends the texts that differ, such as one that ends in a line terminator
  for a pattern with `$`, to the machine.
- `matcher.rs` picks one of the two for a text. MATCH needs no places, for which the
  automaton is the faster one. REGEXP_REPLACE does, and the machine finds them faster
  unless it backtracks a lot: a text that takes it more than a few steps per
  character goes to the automaton, and the rest of the batch with it.

A text comes with steps in proportion to its length for the machine. Where no
automaton can take over, the texts of a batch that need more share a budget,
`MAX_STEPS`; a row that runs out of it fails with
`regular expression takes too many steps`.

`regex-syntax` is pinned to the version with the Unicode of the JDK. A JDK with a
later Unicode takes a later version of the crate, and new tables in
`regex/tests.rs`, `regex/grapheme.rs` and `regex/blocks.rs`.

### Encodings, digests and JSON

BASE64 and FROM_BASE64 convert 32 characters at a time. A digest is a chain in
which each block depends on the one before, so MD5, SHA1 and SHA256 digest the
values of 8 rows side by side, one per lane, and a lane whose value ends takes
the next row.

JSON_EXTRACT uses the parser of Java's `SimdJsonParser`, simdjson in
`libquestdb`, since two parsers could disagree on a document. `libquestdbr` does
not link that library. `json.cpp` exports a table of its entry points instead,
whose address `SimdJsonParser.getNativeApi()` returns and
`NativeExpressions.linkJson()` passes on once, before the first program with a
JSON operation.

### Vectors

A vector holds the values of one instruction for the rows of a batch:
- **Fixed-width values** sit in their storage width, with the type's NULL
  sentinel. BOOLEAN is one byte, 0 or 1. BYTE, SHORT and BOOLEAN have no
  NULL. INT and LONG use MIN as NULL, FLOAT and DOUBLE use NaN, IPv4 uses 0,
  GEOHASH uses -1, and DECIMAL8 to DECIMAL64 use the MIN of their width.
- **Wide values** sit in 16 or 32 bytes, in Java's word order: DECIMAL128 as
  [hi, lo], DECIMAL256 as [hh, hl, lh, ll], UUID and LONG128 as [lo, hi],
  INTERVAL as [lo, hi], and LONG256 as [l0, l1, l2, l3].
- **Values that vary in size** sit in views of 16 bytes (`view.rs`). To the
  vectors a view is a value like any other, so the selections, CASE, COALESCE
  and the guards carry texts with the code that carries a UUID.

A view is a head and an address, two u64:

```
head     bits 0..29   the length, in units of the encoding
         bit 30       the text is ASCII, for certain; clear: unknown
         bit 31       NULL
         bits 32..63  the first 4 bytes of the text, zero-padded
address  the first unit
```

Two texts whose heads differ outside the ASCII bit differ, and texts whose
prefixes differ order as the prefixes do, so a comparison decides most rows on
the heads of 8 views at once and reads memory only for the rest. A VARCHAR view
counts bytes, a STRING view UTF-16 units. A BINARY view holds a length of 62
bits and no prefix, and the view of an ARRAY the size and the type of its
entry, in the encoding of `ArrayTypeDriver`, or those of the header of a derived
array, see Arrays. NULL is a flag with one form, so
an empty text differs from NULL, and a NULL test is one bit. There is no
variant that holds a short text in place of the address: the prefix already
decides what such a variant would save, and every reader would have to branch
on it.

**What a view points into, and for how long.** A view points into the batch,
into the program's pool, into the memory of a slot, or into the arena of the
vector that holds it or of a vector it was copied from. All of these stay in
place until the next piece of the batch, see Memory of a batch:
- an arena (`arena.rs`) grows by chunks and moves no text it holds;
- only the start of an evaluation or of a piece empties the arenas, all at once,
  and never an instruction, not even its own when it runs again for other rows;
  the chunks stay, so batches of the same size allocate nothing;
- the slots change only between evaluations.

The rule holds however many instructions read a vector, and however late: a
CASE, a LEFT or an output may keep pointers into the arena of an instruction
several levels below it. A kernel must therefore never reuse memory of an
operand, nor clear or free an arena on its own.

**What may be dereferenced.** A vector holds a value only at the rows of its
selection; elsewhere it may hold a view of an earlier batch, whose text is
gone. A text kernel follows the address of a selected row alone, and writes a
view for every selected row, `View::NULL` for one that fails. The loops of
`ops/text/kernels.rs` do both, and unlike the loops over fixed-width values
they never compute a row outside the selection.

Arenas and vectors belong to the driver's State and grow through the query's
`QdbAllocator`; a batch reuses them. A refused allocation fails the evaluation
with an out-of-memory error and leaves the state usable.

### Inputs

`evaluate` reads the batch through a `#[repr(C)]` array of column
descriptors, one per input column the program reads:

```
ColumnDesc: layout i32, type i32, data u64, data size u64, aux u64, aux size u64,
            index u64 (0: identity), identity start i32, identity step i32,
            errors u64 (the records of the cells that hold an error, by physical row,
            see Errors), error count u64,
            symbols u64 (0, or the dictionary of a SYMBOL column, see Symbols)
```

The layouts are those of `ColumnView`: FIXED, VARCHAR, VARCHAR_SLICE, STRING,
BINARY, ARRAY and ABSENT, which is how Java describes a column top: every row
is NULL. `input.rs` reads a column in two steps that know nothing of each
other:
- the **mapping** names the physical row each row reads: one row for all, a run
  in either direction, or an index;
- the **layout** turns a physical row into a value: a fixed-width column holds
  it, and the vector borrows the column's memory where the mapping is the
  identity; any other column holds an entry, which becomes a view that points
  into the column.

Nothing is copied but the views. Rust checks every size and offset before it
uses it: the physical rows against the column, and the offset and length of
every entry it reads against the data. An entry that points outside is an
error of the call that names the column and the row. The exception is
VARCHAR_SLICE, whose entries hold addresses of memory the descriptor does not
name; Rust checks their form alone. A text is not validated: a VARCHAR may
hold bytes that are no UTF-8, and each operation reads them as its Java
counterpart does.

A row whose physical row holds an error fails every value that reads it, with the
record of the column's cell as its own.

### Outputs

Each root becomes an output column (`output.rs`), which copies its values only
where no layout of `ColumnView` can point at them, or where they lie in memory
that does not last as long as the output:

| Type | Layout | Values |
|---|---|---|
| fixed-width | FIXED | computed in place: the memory of the output is that of the root's vector while the state evaluates |
| VARCHAR | VARCHAR_SLICE | computed in place, as the arena of the output is that of the root's vector; the entries point there, at constants of the program, or into the batch; a text from any other arena is copied |
| STRING, BINARY | STRING, BINARY | copied into a buffer of the root |
| ARRAY | ARRAY | copied, with every entry at its offset modulo 8; a derived array becomes a data entry |

An output never points into the state, but for the dictionary of a computed
SYMBOL. Whether it may point into the batch is up to the reader (`Lifetime`):
that of a view that publishes its batches never does, and lasts as long as its
`NativeOutputs`; that of a consumer that reads in place may, and is valid until
the batch changes or the state evaluates again. Java
publishes an output with `ColumnView.of` and the identity mapping. A root of
one value for all rows writes one row, which Java maps with `mapConstant`, as
`BatchProjection` does. A root that depends on constants and bind variables alone
evaluates once per execution into each `Values`, which keep it for the batches that
follow; one that fails evaluates, and fails, in every batch.

### Errors

A failing cell does not abort the batch. It costs a record (`CellError`, 64 bytes)
and the copy of what the error shows, and no Java object: the heap does not see how
many rows of a batch fail. The record holds the row, the root, the position in the
statement, an error kind, up to five numbers of the kind, such as the source and the
target type of a failed cast, and the address of its data: the text of
`InvalidIpv4`, `InvalidNetwork` or `InconvertibleText`, the lengths of the shapes of
an array operation. The cell then holds the type's NULL. A row fails once per root,
with the first error an instruction raises for it.

**The errors belong to the memory of the column.** The records of an output lie in
its `Values` next to the cells, by row (`CellErrors`), and live as long as they do;
`OutputDesc` tells where. A `ColumnView` reads them in place, an input column passes
them on to the next expression as they are, and an operator that copies rows copies
their records. Columns that Java computes hold the same records
(`CellErrors.java`), written through `qdb_expr_add_error`: an error that a Java
function throws becomes a record of kind `Message`, the text of its message.

**Only the reader that raises an error makes an exception of it**
(`NativeExpressions.cellError`): the one Java's function throws for that row, through
the same factory, so the messages are identical. A record whose cell no reader reads
is never more than a record.

**Errors that end the batch.** A division by zero, and a server function that fails
other than with an error of its value (`Server`), belong to the query rather than to
the cell. `ValuesDesc` tells the first of them, and `evaluate` returns the rows
before it, which are those the batch keeps.

**Positions.** Every instruction carries the position of its expression in the
statement, that of the operand for a cast, and an error shows the position of the
instruction it comes from. An error that names an argument takes it from the call,
whose immediates hold the position of each argument after the declared types
(`registry::argument_position`). The lowering writes them in `writeImmediates`.

A value of the execution that fails as the state opens belongs to no row: it fails
the query with a `SqlException` at the position of the value.

## Runtime values

A program declares a **slot** for each value one execution fixes, with the
type of the BIND or BIND_LIST that reads it (`slots.rs`). The values of a slot
are a column: a list its rows, a single value the one row that every row of a
batch reads. Java holds the column of a slot once for each execution, and
`bind` gives a state the address of the descriptors of all slots of its program:
the states of all drivers read the same values, and none copies them. Then Java calls `open`, which
prepares the kernels that depend on slots, and evaluates. `bind` discards those
kernels, so an evaluation without a new `open` is an error, not a stale result.

Every other value an execution fixes is a slot to Rust, whatever computed it. In
Java a `NativeSlot` names the value, by the bound expressions it reads and a
reader that turns them into a column of the slot's type; `NativeBindings`
collects the slots of a program while the lowering writes it, and
`NativeExecutionValues` gives them to each state as an execution opens.
The slots hold:
- bind variables, in their types;
- `now()` per precision, the principal;
- the values of the sub-queries the expression reads, and the texts of an
  `IN (sub-query)`;
- the elements of an IN that are not all constants, as one list;
- the runtime-constant arguments that Java folds at open, and the guard of a
  guarded filter.

**One value for all programs.** Programs of any stages whose slots are equal, by
the same reading of the same expressions, share one `SlotValue`, which
`ExpressionShares` holds for the execution, so a sub-query that a filter, an
aggregate and a join condition compare with runs once, and a large bind value lies
in memory once. The first program that opens a value computes it. When it waits,
`SharedWork` suspends it, and any other program that needs the value waits for it
too; when it ends without the value, another one takes the work over. The values
live until the execution ends. The bounds of the intervals of a scan and of the grid
of a SAMPLE BY, which Java evaluates, read the same values through a
`SlotTimestampFunction`. The stages of a live view have no common end, so each of
their programs keeps values of its own.

A statement often states one sub-query several times, by a DECLARE variable or a
WITH clause. The optimiser pass `SubqueryMerge` has their expressions read one of
them, unless the sub-query may return other rows each time it runs or waits for WAL
progress. A slot has one type, so a sub-query that is compared as a LONG and as a
DOUBLE is still read once for each.

**Waits.** `wait_wal_table` waits until the server applied what was committed to a
table, and only a row that reads it waits: a query whose LIMIT ends before such a
row does not. A program evaluates the rows of a batch together and cannot stop at
one, so an expression that waits, itself or through a sub-query, is a tree of
plain `Function`s: `RowPredicate` for a predicate, `BatchLazyProjection` for a
projection. A wait suspends the execution, which goes on with the row that
waited, and memoized arguments keep the values that row computed before.
- A scalar sub-query that waits opens with the execution, which fixes what it
  waits for, and is read with the first row that needs it. The drivers of a stage
  share that read (`DeferredScalarPredicate`).
- Any other sub-query of such an expression is read at the open. A step of an open
  that a wait suspended runs again from its start, so the sub-query keeps the rows
  it returned, for that run and for the other drivers (`ResumableSubquery`).

**Clocks.** `sysdate()` and `systimestamp()` read the clock at evaluation, once
per batch: `SYSTEM_CLOCK` asks the operating system. Its operand is a slot that
is NULL for the clock of the system, and holds the time to return where the
configuration of the server, or a test, replaces that clock.

**Random values.** The `rnd_*` functions draw from `io.questdb.std.Rnd`, which
is xorshift128+. `random.rs` implements the same generator and every draw bit
for bit, and `ops/random.rs` the functions, by the shape of what they draw. The
factory of a call checks its arguments and the lowering converts them, so Rust
receives a range, a rate or a list of texts. `rnd_double_array` draws the number
of dimensions too, up to that of its type, so an entry of an array output holds
the type of its value. The state of the sequence, two
longs, moves between the Java `Rnd` of the context and the State at the start
and end of each evaluation, so that one sequence spans the execution, as it does
in Java.

**The order of effects.** A projection with random calls evaluates row
by row, left to right, in Java. Rust keeps that order (`order.rs`) and still
evaluates by column where it can: a single such call needs nothing, since a
kernel computes its rows in order; calls that every row evaluates run in a
prologue, row by row, before everything else; and only where a condition
decides which of several calls a row makes do the roots that hold them evaluate
one row after another. One state evaluates all rows of such an execution.

**Time.** The clock of the execution is a slot, the statement's now as a timestamp
of the type of the slot. TODAY, TOMORROW and YESTERDAY read it, and an IN whose
only element is a text of each row, which may name `$now` or `$today`. The ranges
of the elements of an IN that the execution fixes are a list of a slot, and the
bounds of a BETWEEN that a sub-query computes an INTERVAL.

The zones, the locales and the tick calendars are registered once per process
and named by number in a program, since the server has one set of each. They are
the only state in statics; a registration never changes, so a program may use
it from any thread.

**Symbols.** A SYMBOL is an INT key, and `symbols.rs` reads its dictionary: an
offset per key, and at the offset the text in the layout of STRING. This is the
layout of the files of a table's symbol map, so the keys of a table read the
mapped files.
- *Who owns it.* A table owns the dictionary of its column, and
  `NativeDictionary` describes the mapped files with every batch. A value the
  program casts to SYMBOL gets its key from a dictionary of the execution
  (`SharedDictionaries`, `kernel/dictionary.rs`), which has one key for a text
  whichever driver casts it, so the drivers of a step group, join and partition
  its rows as they do those of a table's SYMBOL. The branches of a UNION cast
  their SYMBOL columns to one dictionary that they share. The next step reads it
  in place, through its address. Java still copies the texts that its own
  dictionaries hold, those of live views and of cursors.
- *Keys.* A computed key says nothing but which text it is: keys come in the
  order the drivers ask for them, in blocks, so that some between 0 and the
  count stay without a text, and another execution gives other keys. Whatever
  has a slot per key takes such a slot as empty. Results show texts, and an
  order comes from the ranks of the texts (`Symbols::ranks`).
- *Threads.* No operation waits for a lock: a lookup reads, an insert ends with
  one compare-and-swap, and the table grows while the drivers go on. The module
  shows why no text gets two keys. Whatever a state derives from a dictionary it
  keeps to itself. The writer of a table only appends past the count of keys the
  description states.
- *Two dictionaries.* `t.s = r.sym` compares keys when both sides share a
  dictionary. A state translates those of two dictionaries into a third one,
  each key once, as soon as enough rows came by to make up for it, and then
  compares keys; until then, or when a dictionary is too large for a state, it
  compares texts.
- *Changes.* A description carries an identity and a generation, that of
  `StaticSymbolTable.getSymbolTableGeneration`. New keys extend what a state
  derived; another identity or generation discards it; and a dictionary that
  promises no generation gets a new identity with every batch.
- *Once per key.* No operation over one SYMBOL has a kernel of its own for this.
  The program finds the largest trees that read one SYMBOL column and nothing
  else that varies (`keyed.rs`), and the state evaluates such a tree over the
  dictionary as if its keys were rows, once it met as many rows as the
  dictionary has keys. A row then reads the value of its key;
  a BOOLEAN is a bitmap over the keys, or a comparison with a few of them. A
  dictionary with a key whose value fails has no table, nor has one whose values
  pass the share of the scratch. `length(sym)` and `upper(sym) LIKE 'A%'` are the
  same case. Below that number the tree computes per row, over texts it reads
  without a copy.
- *Keys of values.* `sym = 'a'`, `sym <> $1` and `sym IN (...)` compare keys from
  the first row on. The lowering names the values (`SymbolLookup`), and Java asks
  the dictionary for their keys once per driver and dictionary, and again once it
  grew (`SymbolLookups`). The description of the dictionary carries the keys. The
  comparison of texts stays in the program as its definition, and runs where the
  description has no such keys: over a dictionary that is not Java's, or for a list
  too long to look up.
- *Outputs.* An output of type SYMBOL carries the description of its
  dictionary, which `NativeSymbolTable` reads. The random functions keep the
  dictionary of their list in the state, as they run on one driver.

**Server functions.** A few functions act on objects of the server:
`cancel_query`, `dump_memory_usage`, `dump_thread_stacks`, `flush_query_cache`,
`reload_config`, `txid_current`, the functions that read no record (`touch_table`, and
most of `griffin/engine/functions/test`), and those of a `HostFunctionFactory`, such as
an extension's. They have nothing for Rust to compute, so Java computes them.
- *Whole expressions.* An expression that calls one anywhere is a plain `Function`,
  as in the LEGACY engine. `ServerColumns` evaluates it row by row over a batch before
  the program runs, and the program reads the result as one more column of its input,
  after those of the input. The other expressions of the projection stay in Rust.
- *Runtime constants.* A call whose value the execution fixes
  (`Constness.RUNTIME_CONSTANT`, over arguments that no row changes) is a slot instead: Java
  computes it once as the execution opens, for all drivers of a filter, and the
  expression around it stays in Rust.
- *Order.* The rows run in order, and the expressions of a row from left to right,
  so a row that a CASE or an AND does not select makes no call. Beside a server call,
  the expressions that draw random values run in Java too (`NativeBindings.findServerExpressions`),
  since the draws of a row and its calls keep their order.
- *Failures.* A value that fails is an error of its cell. Any other failure ends the
  batch at its row, and the reader of the rows before it raises it.
- *Records.* A call that reads a field of the record a function returns for each row is a
  server function. A column of records, or of a regclass, that no consumer reads is an INT.
- A factory that is no `HostFunctionFactory` and registers no lowering fails the
  compilation with "function declares no batch route", at the position of the call.

## Differences from Java

Rust returns what the functions of the LEGACY engine return, except here:
- **EXP, LN, LOG, ATAN2, POWER and COT** may differ in the last place. Java
  calls `Math` for them, and for the tangent inside COT, which HotSpot
  may replace with intrinsics one ulp away from `StrictMath`. Rust keeps the
  result of `StrictMath`, which is the same on every platform, and the
  differential test allows one ulp, two for COT. SIN, COS, TAN, ASIN, ACOS and
  ATAN call `StrictMath` in Java too and agree exactly.
- **SPLIT_PART of a VARCHAR** returns the whole last field. Java ends it
  at the count of characters of the text, not at its size in bytes, so a text
  that is not ASCII loses its end: field 2 of `\u00e9,ab` is `a` in Java, and `ab`
  when the text is a STRING.
- **A LONG out of range** is no number. `Numbers.parseLong` misses an overflow
  that wraps past the sign: it reads `20500000000000000000` as
  2053255926290448384. It also skips the unit 0x7F as if it were an underscore,
  which Rust rejects.
- **The exponent of a hexadecimal float** does not wrap. Java reads
  `0x1p4294967296` as 1.0, and Rust as Infinity, which is NULL.
- **`geo_distance_meters`** may differ by an ulp, since Java takes the
  cosine of `Math` and Rust that of `StrictMath`, as above.
  `geo_within_radius_latlon` uses the same cosine, so a point within an ulp of
  the circle may fall on its other side.
- **A constant that a comparison cannot read as an IPv4 address, or `<<` and
  its kin as a network,** fails the query when it opens, where Java fails its
  compilation, with the same message.
- **A constant WITHIN prefix with more bits than the geohash** is the prefix of
  none. Java shifts by a negative count, which an assertion rejects and which
  otherwise lets such a prefix match when its bits are 0.
- **Arrays with gaps between their elements**, such as a column of a matrix.
  Java compares such arrays number by number exactly, and arrays
  without gaps as `Numbers.equals` does, within 1e-10 and with NULL equal to
  NULL. Rust compares all of them in the second way. ARRAY_BUILD copies the
  first elements of a filler with gaps that is shorter or longer than the
  result, whatever its stride; Rust reads the filler's own elements.
- **A text that is no array** casts to NULL, also where the Java parser fails an
  assertion or leaves a shape of more elements than the text has: an unmatched
  closing bracket, a number outside of the brackets, and sub-arrays that are
  empty beside others that are not. An empty array of three dimensions or more
  has no elements in any of them, where the Java parser may keep a length of the
  text it read before.
- **A literal of numbers** computes all its elements. Java computes those that
  the reader of the literal asks for, so `ARRAY[a, b][1]` does not fail
  in Java where only `b` does.
- **A subscript of a text array outside of the list** is NULL. The Java function
  reads past its list there.
- **A check of array dimensions that only a bind value tells** fails rows where the
  call reads a sub-query, and Java fails the query as it opens; see Arrays.
- **`sysdate()` and `systimestamp()`** read the clock once per batch, Java once per
  row, and a clock that replaces the one of the system once per execution.
- **A bound of a BETWEEN** is read only where the value and the other bound leave
  the result open. Java reads both, so it fails a row whose second bound does, also
  where the first one decides.
- **A row that failed in one column** may still draw random values and call the
  server in the other columns. Java stops at the row.
- **DATEADD of months** whose count and month of the year add up to 2^31, such as
  `dateadd('M', 2147483647, ts)` for a `ts` in February, returns the instant
  that wraps, as every other count does. Java raises an
  `ArrayIndexOutOfBoundsException`.
- **Formats of a DATE** print and read `E`, `EE`, `u`, `D`, `W` and `w` side by
  side. `DateFormatCompiler` keeps several of them in one local variable, so a
  pattern with two of them prints a wrong part or raises an
  `ArrayIndexOutOfBoundsException`. A pattern with many zone letters, such as
  `x xx xxx zz zzz Z`, prints too, where Java's compiled format fails to verify.
- **Date variables in the text of a row**, `ts IN text_column`, take the
  statement's now. Java reads the clock for each row, so two rows may
  see different days.
- **A tick expression in the text of a row** that goes through more than 2^24
  ranges and days, fewer when their texts are long, is malformed. Java has no
  such limit.
- **Business days beyond the 64 bits** make a text malformed. Java wraps.
- **Regular expressions that take exponential time.** Rust fails a row when its
  batch has used up the budget of steps (see Patterns), which lasts for 50 to 200
  million characters read, depending on the pattern. Java goes on: it may finish
  seconds later, with a result, or run for years without a check for cancellation.
- **Regular expressions over long texts.** Java recurses for each iteration of a
  group, so a long text ends in a `StackOverflowError`. Rust matches it.
- **`\b{g}` after a look ahead** that read up to the end of the text throws a
  `StringIndexOutOfBoundsException` in Java, and is no boundary in Rust.
- **REGEXP_REPLACE of a VARCHAR that is no UTF-8** is NULL. Java returns the text up
  to the wrong byte where the pattern is `^...$` and the replacement one group.
- **The flag `(?c)`**, canonical equivalence, which the documentation of `Pattern`
  does not name. Rust rejects a pattern that has it and a character class or
  `\p`, since the crate has no tables for the composed forms of characters.
- **Text of JSON with an escape.** Java takes a string for ASCII when its
  document is, escapes included, so a cast to STRING of the string `\u00e9`
  in such a document reads the bytes of the character as characters. Rust
  returns the character.
- **JSON without its last brace**, but with an inner one at its end. Java takes
  such a document or rejects it depending on a byte that an earlier document left
  in its buffer. Rust always takes it, and returns the values it can reach.

A family that finds another case takes Java's result, unless that result
contradicts another one of Java's; then the case joins this list with its reason.

## Java side

- `NativeExpressionLowering` lowers a `BoundExpression` by the
  `ScalarLowering.Operation` of each registration, with the overloads and the
  constants the binder chose, and writes program bytes. The
  limit on the size of a text (`cairo.sql.string.function.buffer.max.size`) is
  an immediate of the functions that check it, as the positions of the fields and
  widths they name are.
- `NativeArrayLowering` lowers the array operations that carry more than their
  arguments, and raises what fails as the query compiles, such as a constant that the decimal type of a CASE or a COALESCE cannot hold.
- The lowering of the sets, the random functions and the values of an execution
  are classes of their own, `NativeSetLowering`, `NativeRandomLowering` and
  `NativeExecutionLowering`, which share `NativeLoweringScope`.
- `NativeBindings`, `NativeExecutionValues`, `NativeSlotValues`, `NativeDictionary` and
  `NativeSymbolTable` carry slots and dictionaries, `ExpressionShares` what the programs of an
  execution share of them, and `ServerColumns` the values Java computes, see Runtime values.
- `NativeExpression` is the plan-scoped artifact: the Rust `Program`, created
  once per plan build by `ExecutionScope.planProgram` and kept in the
  `ExpressionPlanData` of the node. The node and each state hold it, and the last
  of them destroys it: the stages of a live view outlive the
  node they were built from. Equal expressions of a node share one program where
  no row of it can fail: an error names the position of the expression it comes
  from.
- `NativeExpressionState` is the State of one driver. It is opened per
  execution, binds the batch's columns into its descriptors, evaluates, and
  publishes the outputs and the errors. `NativeOutputs` is the memory of the
  outputs of a view, see Memory of a batch. A live view opens its pipeline for
  every block of WAL rows, so its states and outputs keep their memory from one
  opening to the next (`ScratchRetaining`), unless a SYMBOL or a value of varying
  size takes part, whose memory grows with the data.
- A projection, an argument and a residual hold a state. A filter is a
  `NativePredicate`, which has the state list the rows that pass, see Filters.

## Testing

- **Differential tests.** Every operation, over every signature it implements,
  runs in the LEGACY engine, whose functions are the reference, and in Rust over
  the same rows (`NativeExpressionComparison`), and the two must agree cell by
  cell, in values and in errors. A test names each difference it accepts, such as
  the ulps of a function. The rows vary:
  - the value classes CLAUDE.md lists: NULL, zero, negative, positive, MIN and
    MAX and one step inside each, special values, and empty versus NULL text;
  - the layout: identity, index mapping, a constant column, and rows with
    errors.

  A seeded generator adds random values, and the test prints the seeds.
- **Text and other values that vary in size** (`NativeTextExpressionTest`):
  each case is a projection of one table. The LEGACY engine runs it, and the test
  lowers the expressions the binder made and evaluates them over the columns the
  batch engine scans, native and decoded from Parquet, with a column top, in every
  mapping. The table holds every pair of a
  set of texts that includes bytes that are no UTF-8 and lone surrogates. More
  tables hold the numbers of every type at their limits, 20,000 random
  numbers and spellings, texts that spell a value or come close, the
  decimals of every width, and all 65,536 characters.
- **Shapes of operands** (`tests/text_functions.rs`): a function has one result
  for its arguments, whether it reads them from columns, constants or bind
  variables, for all rows or a selection, on every tier.
- **Patterns, encodings and JSON** (`NativePatternExpressionTest`,
  `NativeRegexExpressionTest`, `NativeEncodingExpressionTest`,
  `NativeJsonExpressionTest`): the same comparison, with random patterns over
  texts made of the same few pieces. `-Dquestdb.fuzz.regex=N` sets the number of
  random queries with regular expressions.
- **Decimals** (`NativeDecimalExpressionTest`): the same comparison over
  projections, with decimals of every width and scale, the limits of each
  precision, and every failing cell with its exception.
- **Wide types** (`NativeWideExpressionTest`): the same comparison over
  projections of a table with every wide type, texts that spell their values or
  nearly do, coordinates and prices. Each projection also runs under a CASE,
  which selects a third of the rows, and every failing cell or `open` must have
  Java's message and position.
- **Symbols** (`NativeSymbolExpressionTest`) and **execution values, sets,
  choices and random functions** (`NativeExecutionValueExpressionTest`): the
  same comparison, through `NativeExpressionComparison`, over dictionaries that
  tables hold and queries compute, over two executions, and with one random
  sequence for both engines, whose state must agree at the end.
- **Time** (`NativeTimeExpressionTest`): the same comparison over projections,
  with the ends of the 64 bits, of every unit and of the nanoseconds, every zone
  around each change of its offset, the patterns and the names of several
  locales, texts of every form that spells a time or fails to, and generated
  tick expressions with keys around the ends of their ranges.
- **Filters.** `FilterConjunctOrderTest` runs the conjuncts of a filter in every order,
  among them one that fails and one that draws random values, and
  `ParquetDictionaryFilterTest` filters on dictionaries of every type, over files with
  pages of indexes, of values and of both. Both compare with the LEGACY engine, the
  second also with the dictionaries turned off. `expr/tests/adaptive.rs` feeds the
  policy of the order with times.
- **Registry test.** It goes over every registration of
  `BuiltinFunctionLowerings` and every CAST pair the lowering accepts. Rust must
  implement all of them.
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

## Adding a family

A family is one file, or one directory, of `qdbr/src/kernel/expr/ops/`, that
implements the operations and conversions of one subject. It owns everything
that is specific to them; the evaluator, the vectors and the program know
nothing of it.

Files to touch:
1. **The family's file**: a `resolve` function, which returns the `Op` of a
   call it implements and `None` for any other, and `pub(super) const FAMILY:
   Family = Family::new(resolve)`. A family that converts values adds a
   `conversion` function with `.with_conversions(conversion)`; one that does
   nothing else is a `Family::of_conversions(conversion)`. A subject of several
   files is a directory whose files each have their own `FAMILY`, as `text/`,
   `decimal/`, `time/` and `wide/` do.
2. **`ops/mod.rs`**: its `mod` line and its line in `FAMILIES`. The order
   does not matter: no call and no conversion may belong to two families.
3. **`errors.rs`**, only for a new way a cell fails: an `ErrorKind` with a
   number of the family's block (the documentation of `ErrorKind` lists the
   blocks), and in Java the constant and the case of
   `NativeExpressions.cellError` that builds the exception of Java's function. A
   kernel reports it with `Failures::fail(row, RowError::new(kind, [..]))`, and
   `with_data` for what the message shows and no number holds.
4. **`NativeExpressionLowering`**, only for a constant type it does not write
   yet or an operation that needs more than its arguments.
5. **This note**: the sections the family affects.

Choosing the operation: a formula over fixed-width values is a `Kernel`,
through `kernel1!` and `kernel2!`; one over texts uses `map1`, `map2` and
`compute` of `ops/text/kernels.rs`; any other loop becomes a kernel through
`Kernel::new`. An operand that Java reads only for some rows needs `Guarded`,
whose usual guard, that the first operand is not NULL, is `rows::keep_present`
for every type, or a structural operation. State compiled from operands
needs `Prepared`. A new shape in the `Op` enum is the last resort, for an
evaluation order that none of these has.

Rules to keep:
- **Declare what an operand is read as.** `resolve` calls `convert_arg` with
  the type the kernel reads, and the Builder inserts the conversion. A kernel
  never looks at the types of its operands at run time.
- **Read operands as Java does**, in its order and only for the rows it reads,
  because a row whose operand fails is an error of that row.
- **A formula is total**: it returns something for every bit pattern, without
  a panic, since it runs over lanes that hold anything. A formula over views is
  handed selected rows alone and may dereference them.
- **Malformed input is input.** No `unwrap`, `expect` or unchecked index on
  anything that comes from a column, a constant or a slot. Texts may be no
  UTF-8 or hold lone surrogates; take the result from Java's function.
- **No allocation per row.** Computed texts go to the output's arena; other
  memory is the `Scratch` of a prepared kernel.
- **No state in statics or thread locals.** The program is shared by
  drivers, and `Scratch` belongs to one state. The registries of `ops/time/`
  are the exception, see Runtime values.
- **Leave the lifetime rule of views alone** (see Vectors): do not write into
  an operand's memory, and do not assume to be its only reader.
- **Vectorize what the head or the fixed width decides**, and settle the
  remaining lanes one at a time. Measure before adding a second path.
- **Mark a formula `#[inline(always)]`, a closure included.** A closure that
  several loops call may otherwise compile to a function of its own, which costs
  a call each time and lacks the instructions of the tier that calls it. For the
  same reason, fill a small array with a loop, not with `array::map`, in code
  that runs per vector.

Tests to add:
1. Unit tests in the family's file for the functions that work on one value,
   against a plain definition, malformed input included.
2. Programs in `qdbr/src/kernel/expr/tests/`, one file per family: every
   operation over dense, sparse and shared operands, on every tier the CPU has
   (`Isa::ALL`), against a model in plain Rust; each error kind; and that
   batches after the first allocate nothing.
3. The differential harness in Java: the operation names in
   `NativeExpressionTest.REQUIRED` when every argument has a fixed width, or
   projections in the test of the family, such as `NativeTextExpressionTest`.
4. A case of a benchmark such as `qdbr/benches/expr_ops.rs` for an operation
   meant to be fast, and one of a JMH benchmark such as `BatchExpressionBenchmark`
   against the LEGACY engine, with the machine's load noted.

Before a family is done: `cargo fmt`, `cargo clippy --all-targets`, `cargo test
--lib kernel`, the same tests on x86-64 with
`QDB_KERNEL_TEST_FORCE_ISA=avx2`, and the Java harness with the release
library.

## The family of a conversion

A new conversion belongs to the first of these families that fits its two types:
1. a SYMBOL: symbols, which read or write its text and take the other step from
   the family of the other type;
2. an array: arrays;
3. a LONG256, UUID, LONG128, GEOHASH or IPv4: wide types;
4. text and a DATE, TIMESTAMP or INTERVAL: time;
5. text and anything else: text.

An operation reads its operands through `convert_arg` whatever their types, so it
takes a new type of operand as soon as the conversion exists.

The binder keeps a few shapes away from the engine: it takes no sub-query for a
value of an ARRAY type, and only a SYMBOL has an `IN (sub-query)` that is an
expression; any other is a join.
