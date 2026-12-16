# CompiledTickExpression IR Format

The `CompiledTickExpression` stores all pre-parsed tick expression data in a
single `long[]` called `ir`. This eliminates per-field array allocations and
keeps the runtime `evaluate()` path free of string parsing — pure long
arithmetic only.

## Overall Layout

```
ir[0]                          header (flags)
ir[1]                          numericTzOffset
ir[2]                          element count
ir[3]                          time override count     (T)
ir[4]                          duration word count     (D)
ir[5 .. 5+D)                   duration section        (D longs: folded fixed runs and raw steps)
ir[5+D .. 5+D+3T)              time override triples   (T triples, 3 longs each)
ir[5+D+3T .. end)              elements                (variable-length)
```

Each count takes a whole slot, so no count overflows its slot.

## Header — `ir[0]`

```
bit 63                                                              bit 0
         ┤PO ┤HS ┤PF ┤     ┤DWE┤          ┤dayMask┤
 [63 .. 28] [27] [26] [25] [24] [23] [22 .. 7] [6 .. 0]
```

| Bits    | Name                     | Description                              |
|---------|--------------------------|------------------------------------------|
| 27      | `probeOnly`              | `evaluate()` parses the list; the IR only supplies `computeProbeBounds()` |
| 26      | `hasStaticElement`       | A non-calendar static element consumed the list time and duration suffixes at compile time |
| 25      | `parseFirst`             | `evaluate()` parses the list first, see below |
| 23      | `hasDurationWithExchange`| Duration applied after exchange schedule |
| 6 – 0   | `dayFilterMask`         | Bitmask of allowed days (Mon=bit 0, Sun=bit 6) |

Bits 63–28, 24 and 22–7 are reserved (zero).

## Expressions Parsed on Evaluation

`compileTickExpr()` returns an expression without IR when the IR cannot hold
it or bound it, see `compileMode()`: numeric brackets in the time
(`T[09..17]:30`), brackets after a time list, a repeating interval suffix
(`;1h;1d;3`, or any second `;`), an element with its own timezone or day filter
(`[$today#Mon]`), a static element under a time list or with a time of its own
under a time override, or a month or year element with a duration outside the
forms the IR expands. It does the same for an offset or duration unit
that the timestamp driver does not add, and for a time override that
`parseInterval()` rejects but `parseTickExpr()` accepts (such as an ISO `Z` or
numeric offset suffix like `T15:00:00Z` or `T15:00:00+01:00`). `evaluate()`
parses such an expression against the "now" of the query, as it parses a bind
variable.

A list with a tick calendar whose only `;` starts its duration compiles each
fixed date directly with its own extent in its STATIC entries (validating
unknown duration units without adding the duration to static dates): the tick
calendar cuts the fixed date itself, and the duration extends what the sessions
keep, once. Only when those own extents exceed the interval cap does the
compiler fall back to building an IR whose fixed dates are windows as long as
the duration and set `parseFirst`: `evaluate()` parses the list as its bind
variable, and evaluates the window IR only where the evaluation is lenient and
the parse fails. If building that window IR overflows timestamp bounds on a
fixed date, `compileTickExpr()` returns a parse-on-evaluation expression without
IR (`ir == null`).

The compiler sets `probeOnly` for a parse-on-evaluation expression whose
elements are all dynamic date variables without per-element filters, timezones,
or durations, and whose global duration/repeat suffix parses cleanly (e.g.
`$todayT15:00:00Z#XNYS;1h` or `$today#Sat;1h;1d;2`): `evaluate()` parses the
expression as its bind variable, JIT interval count bounds treat it like an
expression without IR, and `computeProbeBounds()` uses its dynamic elements,
duration, repeat stride, timezone, and day/calendar metadata to bound
compile-time monotonic inversion. When an expression falls back to no IR
(`ir == null`), `computeProbeBounds()` returns `false` so monotonic inversion
keeps its residual row filter.

The compiler compiles plain time lists whose slots carry their own timezone
(e.g. `[$today-400d..$today]T[09:00@Europe/London,14:30@America/New_York]`)
into full executable IR: the constructor pre-resolves each slot's numeric offset
or `TimeZoneRules` and deduplicates per-zone DST transition caches across slots,
and `evaluate()` runs local clipping, local day filtering, per-slot UTC
conversion, and UTC clipping per slot. If compiling such a time list fails
(malformed slot, trailing comma, or an over-cap overlapping slot list),
`compileTickExpr()` falls back to parse-on-evaluation without IR so `validate()`
and lenient engine jobs observe the parser's exact behavior.

The compiler flushes each static segment of a list before the next distinct
day-iterating date variable range (and at the end of the list) where the first
static element of that segment stood, so each range's interval limit check
counts only the fixed dates before it, as `parseTickExpr()` does. When static
segments split by ranges together exceed the interval cap even after unioning
the overflowing segment, the list falls back to parse-on-evaluation (or
`parseFirst` in a calendar list) so the IR never holds more than the cap of
STATIC entries.

`isParsedOnEvaluation()` tells these forms apart from an evaluated IR.

## Timezone Offset — `ir[1]`

A pre-computed numeric timezone offset in the driver's time units (micros or
nanos), or `Long.MIN_VALUE` if the timezone is not a fixed numeric offset.

Named timezones (e.g. `Europe/London`) are stored separately as a
`TimeZoneRules` object reference on the `CompiledTickExpression` instance, since
DST rules cannot be encoded as a single long.

## Duration Section — `ir[5 .. 5+D)`

`compileDurationParts()` folds consecutive fixed-length units (`n`, `u`, `T`,
`s`, `m`, `h`, `d`, `w`) whose running tick sum stays within
`[-Long.MAX_VALUE, Long.MAX_VALUE]` into a 4-long `TAG_FIXED_RUN` record, and
encodes calendar units (`M`, `y`) and overflowing fixed parts as 1-long raw
steps. When the folded section exceeds `MAX_RETAINED_SCRATCH_CAPACITY` (4096
longs), `compileTickExpr()` falls back to parse-on-evaluation (`ir == null`) so
cached IR never pins an oversized array.

### Folded Fixed Run — 4 longs (`entry < 0`, bit 63 = 1)

```
ir[i + 0] = TAG_FIXED_RUN      (1L << 63)
ir[i + 1] = minTimestamp       (Long.MIN_VALUE + 1L) - minPrefixSum
ir[i + 2] = maxTimestamp       Long.MAX_VALUE - maxPrefixSum
ir[i + 3] = delta              total tick delta of the run
```

Any timestamp inside `[minTimestamp, maxTimestamp]` stays within timestamp
bounds across every intermediate part of the run, so applying the run checks
two bounds and adds `delta`.

### Raw Step — 1 long (`entry >= 0`, bit 63 = 0)

```
bit 63                                    bit 0
                   ┤── unit ──┤           ┤──── value ────┤
 [63 .. 48]        [47     32]  [31 .. 0]
   (zero)            char         int
```

| Bits    | Field  | Description                              |
|---------|--------|------------------------------------------|
| 47 – 32 | `unit` | Duration unit char (`M`, `y`, or an overflowing fixed unit) |
| 31 – 0  | `value`| Duration amount (signed int stored as 32-bit pattern) |

`CompiledTickExpression.applyFoldedDuration()` evaluates this format for both
the IR and `IntervalUtils.ParsedIntervalSuffix`, and `evaluate()` charges
multi-step unfolded durations against the `maxExpandedLeaves` work budget.

## Time Override Triples — `ir[5+D .. 5+D+3T)`

Each time override (e.g. `T09:30` or each entry in `T[09:00,14:00]`) is stored
as three consecutive longs:

```
ir[offset + 0] = timeOffset       local offset from midnight (in driver units)
ir[offset + 1] = precisionWidth   width derived from string precision
ir[offset + 2] = zoneMatch        Long.MIN_VALUE (global TZ),
                                  0xC000_0000_0000_0000L | (offsetMinutes & 0xFFFF_FFFFL) (numeric per-slot offset),
                                  or dateLocale.matchZone() result > 0 (named per-slot TZ)
```

For example, `T09:30` produces `timeOffset = micros(9h30m)` from epoch midnight
and `precisionWidth = micros(1 minute) - 1` (minute precision).

When any slot carries its own timezone (`zoneMatch != Long.MIN_VALUE`),
`CompiledTickExpression` pre-resolves each slot's fixed offset or
`TimeZoneRules` (and deduplicated per-zone DST transition cache) in the
constructor. `evaluate()` emits each slot in local time, runs local day
filtering and per-slot UTC conversion, and clips owned-zone slots in UTC
against the enclosing zone's UTC clip windows. `getMaxIntervalCount()` uses the
same pre-resolved per-slot rules: a numeric offset never repeats and counts one
interval, a zoneless slot inherits the global `tzRules`, and a named zone
counts repeated times of day for that slot.

## Elements

Elements are packed sequentially. Each element starts with a long whose top 2
bits (63–62) encode the tag. The walker reads the tag to determine the element
type and how many longs to consume.

### Tag Values

| Bits 63–62 | Tag            | Longs | Description          |
|------------|----------------|-------|----------------------|
| `00`       | `TAG_SINGLE_VAR` | 1   | Single `$variable`   |
| `01`       | `TAG_STATIC`     | 3   | Pre-computed [lo, hi]|
| `10`       | `TAG_RANGE`      | 2   | Range `$start..$end` |

### Expr Encoding (bits 59–0)

A `DateVariableExpr` (`$variable ± offset`) fits in a single long. The encoding
occupies bits 59–0, leaving bits 63–60 free for tag/flags:

```
bit 63                                                              bit 0
 ┤tag/flags┤varType┤BD┤HO┤── offsetUnit ──┤          ┤──── offsetValue ────┤
 [63    60] [59 58] [57][56][55         40]  [39 .. 32] [31                0]
```

| Bits    | Field          | Description                              |
|---------|----------------|------------------------------------------|
| 59 – 58 | `varType`     | `0`=NOW, `1`=TODAY, `2`=TOMORROW, `3`=YESTERDAY |
| 57      | `isBusinessDays` | Offset is in business days            |
| 56      | `hasOffset`   | Offset is present (distinguishes no offset from unit `\0`) |
| 55 – 40 | `offsetUnit`  | Unit char (`h`, `d`, `M`, etc.) or `0` if no offset |
| 31 – 0  | `offsetValue` | Signed int offset amount (stored as 32-bit pattern) |

Bits 63–60 and 39–32 are available for element-level flags.

### SINGLE_VAR — 1 long

```
long[0]:  [63-62] = 00 (TAG_SINGLE_VAR)
          [59-0]  = encoded expr
```

At runtime, `DateExpressionEvaluator.evaluateEncoded` decodes the variable type and offset, computes
the base timestamp (`$now` → now, `$today` → start of day, etc.), then applies
the offset.

### STATIC — 3 longs

```
long[0]:  [63-62] = 01 (TAG_STATIC), remaining bits unused
long[1]:  lo  (interval start, fully resolved at compile time)
long[2]:  hi  (interval end, fully resolved at compile time)
```

The compiler applies the time override, the duration, the day filter and the
timezone to the intervals of the static elements, so each STATIC entry holds an
interval of a fixed date after the day filter, in UTC. The compiler flushes
each static segment before the next distinct date variable range (and at the
end of the list) in place of the first static element of that segment, among
the date variable elements. The exchange schedule applies at run time, to the
whole list.

### RANGE — 2 longs

```
long[0]:  [63-62] = 10 (TAG_RANGE)
          [61]    = isBusinessDay (skip weekends when iterating)
          [59-0]  = encoded start expr
long[1]:  [59-0]  = encoded end expr
```

At runtime, both expressions are evaluated. If both have sub-day time
components, a single interval `[start, end]` is emitted. Otherwise, the range
iterates day-by-day from `startDay` to `endDay`, emitting per-day intervals
(with optional business-day filtering).

## Section Offsets

Computed once in the constructor from the counts:

```
durationOff      = 5
toOff            = 5 + durationWordCount
elemOff          = toOff + timeOverrideCount * 3
```

## Non-IR Fields

These cannot be encoded in `long[]` and remain as object references:

| Field              | Type               | When present                         |
|--------------------|--------------------|--------------------------------------|
| `timestampDriver`  | `TimestampDriver`  | Always (micro or nano driver)        |
| `tzRules`          | `TimeZoneRules`    | Global named timezone (e.g. `@Europe/London`) |
| `exchangeSchedule` | `LongList`         | Exchange calendar (e.g. `#NYSE`)     |

The `expression` string serves `toPlan()`, and `evaluate()` parses it for an
expression parsed on evaluation.

## Evaluate Algorithm

An expression parsed on evaluation skips these phases, see above.

```
1. Walk elements (elemOff → end of ir):
   - SINGLE_VAR: decode expr → evaluate → emit day/point interval
   - STATIC:     skip
   - RANGE:      decode both exprs → evaluate → emit day-by-day or single interval;
                 once the list holds the merge threshold of intervals, merge them
                 on each day where the merged and the new ones together exceed
                 the interval cap, where it applies, which fails on the day the
                 parser fails, and otherwise once the new ones are as many as
                 the merged ones

2. Apply day filter (bitmask check on day-of-week of each lo)

3. Apply timezone:
   - Numeric: subtract fixed offset from all timestamps
   - Named:   DST-aware conversion via driver.toUTC(timestamp, tzRules)

   Then append the STATIC entries as stored: the compiler applied phases 2
   and 3 to them.

4. Apply exchange schedule (if present):
   - Union the intervals, so that an interval inside another one cannot end
     the other one's part of a session
   - Filter intervals to exchange trading hours
   - Optionally apply duration to filtered intervals

5. Sort and merge overlapping intervals
```

All phases operate on the output `LongList` in-place. No intermediate
allocations.

## Interval Count Bound

The JIT filter compiles a fixed number of range checks for an expression and
fills their bounds on every execution (`CompiledFilterTickBounds`), so it needs
an upper bound on the interval count that holds for every "now".
`getMaxIntervalCount(cap)` walks the elements and sums:

| Element    | Bound                                                        |
|------------|--------------------------------------------------------------|
| STATIC     | all entries together: runs plus empty intervals (see below)  |
| SINGLE_VAR | `max(1, T)`, up to three times that under a named timezone with clock changes (whole days count 1 unless midnight repeats, then 2 or 3 by `getMinRepeatGap()`) |
| RANGE      | 1 if contiguous (see below), otherwise no bound              |

The compiler writes one STATIC entry per bracket leaf, day or list value, or
one per interval of their union once they exceed the interval cap, and phase 5
merges the intervals that overlap or touch, so the 20 STATIC entries of
`[$today, 2024-01-[01..20]]` yield one interval. The STATIC entries count as the
runs of overlapping or adjacent intervals they form, plus one per empty interval
(lo > hi, as a zero duration yields), which the merge may keep apart from a run.
The compiler stores them after the day filter and the timezone conversion, and
`evaluate()` emits them as stored, so the method counts their runs as they are.

A range is contiguous when it has no business-day walk and the expression has
no time override, duration, day filter or named timezone. `emitRange()` then
emits one interval or a run of adjacent whole days, which phase 5 merges into
one.

For the date variable elements, the day filter only drops intervals, and a
numeric offset maps each interval to one. A named timezone with clock changes
converts an interval that starts or ends inside a repeated hour to up to two
when its fixed-length span stays within `getMinRepeatGap()`, or up to three
when both ends can fall inside two different clock changes or its duration
holds variable-length months/years or exceeds a year
(for time lists with per-slot timezones, each slot checks its own timezone
rules or inherits the global zone if omitted, while a numeric per-slot offset
counts one);
a whole day stays whole (bound 1) when the zone never repeats local midnight,
counts 2 where a clock change falls back across midnight (or repeats a full day),
and counts 3 only if two such clock changes can lie within a day of each other
(`getMinRepeatGap() < 1 day`). A fixed-day variable shifted by a sub-day unit
(`$today + 9h`) always lands at a constant local time of day and checks its
exact endpoints via `countIntervals()`; only `$now` assumes an arbitrary time of
day. Phase 5 only joins intervals. The method returns -1 (no bound) for an
expression without IR or with `parseFirst` or `probeOnly`, for an exchange calendar, for any
other range, and when the sum exceeds `cap`.

`getNormalIntervalCount(cap)` computes the same bound without timezone repeat
multipliers so `CompiledFilterIRSerializer` gates `cairo.sql.jit.max.in.list.size.threshold`
on the normal-day interval count while compiling the worst-case fallback up to
`3 * threshold`. `getLeanIntervalCount(maxIntervalCount)` returns each IN's
normal-day check count `k` (`1 <= k <= maxIntervalCount`); when `k < maxIntervalCount`,
`compactToLeanFilter()` trims the trailing padded checks in place and `CompiledFilterLeanSelector`
selects the lean function whenever every lean-eligible IN emits at most its limit `k`.

## Compile-Time Construction

`IntervalUtils.compileTickExpr()` builds the IR into a single `LongList`:

1. Append the header placeholder, the numeric timezone offset and three count
   placeholders at `ir[0..5)`
2. Append duration parts at `ir[5..5+D)`
3. Append time override triples at `ir[5+D..5+D+3T)`
4. Append elements at `ir[5+D+3T..)`: the distinct date variable elements in
   list order, flushing each static segment in place of its first static
   element before the next distinct range and at the end of the list
5. Write the header at `ir[0]` and the counts at `ir[2..5)`

The compiler collects the intervals of the static elements of a list in a
scratch list before it writes them. Each static element, and each day of a
month or year with a time, gets the day filter and the timezone conversion of
phases 2 and 3 on its own, as `parseTickExpr()` finishes each element before
its list union. A union of the list then joins final UTC intervals only; a
union in local time would join two days across a fall-back into a block that
spans the repeated hour.
Every `evaluate()` emits all STATIC entries, so the list keeps at most the
interval cap (`cairo.sql.interval.max.intervals.after.merge`) of them: the
compiler unions the collected intervals whenever they exceed the cap and the
merge threshold together, and once more at the end when they exceed the cap,
and fails if the union still exceeds the cap.

Every `evaluate()` also emits up to `max(1, T)` intervals for each date variable
element of a list, per day of a range, so the list keeps the distinct date
variable elements times `max(1, T)` within the interval cap, and fails at the
first element over it, with the same error as the static intervals. An element
that repeats an earlier one, the same SINGLE_VAR word or the same pair of
RANGE words, emits the same intervals for every "now", so the compiler stores
and counts it once: `$today` and `$TODAY` are one element, as are `$today - 1d`
and `$today-01d`, while `$today` and `$today + 0d` are two.

This produces exactly **one `LongList`** for the stored IR. Compile-time
temporaries (`StringSink`s, two `LongList`s and a `LongLongHashSet`) are
thread-local and reused across all parsing phases via `clear()` between uses.
