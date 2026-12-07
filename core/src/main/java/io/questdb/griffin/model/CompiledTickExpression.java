/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.griffin.model;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ExpiryPolicyFunction;
import io.questdb.griffin.engine.functions.UntypedFunction;
import io.questdb.std.Interval;
import io.questdb.std.LongGroupSort;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.IdentityHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A Function that represents a pre-parsed tick expression containing date variables
 * ($now, $today, $yesterday, $tomorrow). The entire expression is pre-parsed into
 * a single {@code long[]} IR (intermediate representation) at compile time;
 * {@link #evaluate} performs only long arithmetic to produce [lo, hi] interval pairs.
 * <p>
 * IR layout:
 * <pre>
 *   ir[0]:                         header (flags, see HDR_* constants)
 *   ir[1]:                         numericTzOffset (Long.MIN_VALUE if not numeric)
 *   ir[2]:                         element count
 *   ir[3]:                         time override count (T)
 *   ir[4]:                         duration word count (D)
 *   ir[5 .. 5+D):                  duration section (folded TAG_FIXED_RUN records and encoded parts)
 *   ir[5+D .. 5+D+3T):             time override triples (offset, width, zoneMatch)
 *   ir[5+D+3T .. end):             elements
 * </pre>
 * Each count takes a whole IR slot, so no count can overflow its field.
 * Element encodings (tag in bits 63-62, expr in bits 59-0):
 * <ul>
 *   <li>SINGLE_VAR (tag 00): 1 long — encoded DateVariableExpr</li>
 *   <li>STATIC (tag 01): 3 longs — tag, lo, hi of an interval of a fixed date, after the day filter
 *   and in UTC; the compiler flushes each static segment before the next date variable range (and
 *   at the end of the list) where the first static element of that segment stood</li>
 *   <li>RANGE (tag 10): 2 longs — tag+isBusinessDay+startExpr, endExpr</li>
 * </ul>
 * {@link #evaluate} runs the steps of the parser in the same order, and stops at the interval
 * limit where the parser stops, with the same error.
 * <p>
 * In a list with a tick calendar whose only ';' starts its duration, each static date keeps its own
 * extent in UTC, as the parser keeps it for a bind variable, see {@link IntervalUtils#compileTickExpr}.
 * Where the own extents of a static date alone exceed the interval limit, the IR holds windows as long
 * as the duration instead, and {@link #evaluate} parses the list first, see {@link #HDR_PARSE_FIRST_BIT}.
 * <p>
 * An expression that the IR cannot represent exactly has no IR: {@link #evaluate} parses it with
 * {@link IntervalUtils#parseTickExpr} instead, the way a bind variable is parsed, so that a
 * literal and a bind variable with the same expression always produce the same intervals.
 * <p>
 * A query that a user runs fails on a range that starts after it ends, on more intervals than
 * the limit, and on an expression without IR that does not parse, except on a range of the EXPIRE
 * ROWS policy of a table, see {@link #setExpiryPolicy}, which every read of the table evaluates and
 * the reader cannot change. The SQL that the engine runs on
 * its own, see {@link SqlExecutionContext#isBackgroundJob()}, has no caller to report a failure
 * to: WAL apply would suspend the table on an UPDATE that the client was told succeeded. A cursor
 * that the compiler holds to inspect a query, see {@link SqlExecutionContext#isCompileProbe()},
 * hands nobody its results, and its "now" need not be the one the query runs at. In both, see
 * {@link IntervalUtils#isTickEvaluationLenient}, such a range adds no interval, the limit does not
 * apply, as {@link #validate} checked it when the SQL compiled, and an expression that does not
 * parse resolves to no interval, see {@link #evaluate(LongList)}.
 */
public class CompiledTickExpression extends UntypedFunction implements ExpiryPolicyFunction {
    // ---- Element tag (bits 63-62) ----
    static final long RANGE_BD_BIT = 1L << 61;
    // Header sentinel in folded duration sections (IR and ParsedIntervalSuffix) for a folded
    // fixed-length run: [TAG_FIXED_RUN, minTs, maxTs, delta]. Encoded raw/calendar steps place the
    // 16-bit ASCII unit in bits 32..47, so bit 63 is always 0.
    static final long TAG_FIXED_RUN = 1L << 63;
    static final long TAG_RANGE = 0x8000_0000_0000_0000L;
    static final long TAG_SINGLE_VAR = 0x0000_0000_0000_0000L;
    static final long TAG_STATIC = 0x4000_0000_0000_0000L;
    // ---- Header (ir[0]) bits that IntervalUtils.compileTickExpr() sets ----
    // evaluate() parses the expression as its bind variable, and the IR only supplies
    // computeProbeBounds() with the dynamic elements, duration, repeat, timezone, and day/calendar
    // metadata; JIT interval bounds treat it like ir == null.
    static final long HDR_PROBE_ONLY_BIT = 1L << 27;
    // At least one non-calendar static element consumed the list time and duration suffixes during
    // compilation, even if the list day filter dropped all its intervals.
    static final long HDR_HAS_STATIC_ELEMENT_BIT = 1L << 26;
    // evaluate() parses the expression as its bind variable, with the dates of the list keeping their
    // own extent, and evaluates the IR, whose static dates are windows as long as the duration, only
    // where the evaluation is lenient and the parse fails
    static final long HDR_PARSE_FIRST_BIT = 1L << 25;

    // ---- Time-override zoneMatch encodings (ir[toOff + j * 3 + 2]) ----
    // Slot inherits the global timezone (numericTzOffset / tzRules).
    static final long ZONE_INHERIT_GLOBAL = Long.MIN_VALUE;
    // Bits 63-62 = 11 tag a fixed numeric per-slot offset in signed minutes in the low 32 bits;
    // disjoint from ZONE_INHERIT_GLOBAL (bits 63-62 = 10) and DateLocale.matchZone() (> 0).
    static final long ZONE_NUMERIC_OFFSET_MASK = 0xC000_0000_0000_0000L;

    // ---- IR prefix slots ----
    static final int IR_DURATION_COUNT_INDEX = 4;
    static final int IR_ELEM_COUNT_INDEX = 2;
    static final int IR_HEADER_INDEX = 0;
    static final int IR_PREFIX_SIZE = 5;
    static final int IR_TIME_OVERRIDE_COUNT_INDEX = 3;
    static final int IR_TZ_OFFSET_INDEX = 1;

    private static final int DAY_DROP_CONTIGUOUS = 2;
    private static final int DAY_DROP_DISJOINT = 1;
    private static final int DAY_DROP_NONE = 0;
    private static final int DAY_FILTER_ALL_DAYS = 0x7F;
    // Immutable empty list shared by expressions whose pre-merged static run has no calendar overlap;
    // callers must never mutate preMergedStatic after construction.
    private static final LongList EMPTY_INTERVALS = new LongList(0);
    // ---- Header (ir[0]) bit layout ----
    private static final long HDR_DAY_MASK = 0x7FL;
    private static final long HDR_DWE_BIT = 1L << 23;
    // Caps compile-time calendar pre-intersection calls across interleaved static segments.
    private static final int MAX_PRE_INTERSECT_SEGMENTS = 64;
    // Sentinel returned by emitRange() when pending pre-intersected static segments overlap an
    // overflowing day range and evaluateWithStaticSegments() must re-run evaluatePlain() so the
    // raw interval limit matches IntervalUtils.parseTickExpr().
    private static final int RANGE_FALLBACK_RAW = -2;

    private static final int SATURDAY = 6;
    private static final long TAG_MASK = 0xC000_0000_0000_0000L;
    private static final int SUNDAY = 7;
    // Test-only observability counters read as deltas around a compile or cursor open, see
    // getValidateCallCountForTesting() and getEvaluateCallCountForTesting().
    private static final AtomicLong evaluateCallCount = new AtomicLong();
    private static final AtomicLong validateCallCount = new AtomicLong();

    // True when a non-empty exchange schedule has a fixed-length post-calendar duration with
    // non-negative intermediate prefix sums and a non-negative total delta, so extending hi by
    // fixedDurationDelta commutes with interval union and overflow checks stay upward-closed.
    private final boolean canApplyCalendarDurationEarly;
    // the interval limits, and the parser for an expression without IR
    private final CairoConfiguration configuration;
    // Compile-time single-day dropped-interval summary for day-filtered ranges with non-decreasing
    // slot offsets and non-negative fixed (or absent) duration: relative bounds [dayDropFirstLo,
    // dayDropLastHi], unioned count per day, and whether consecutive days stay disjoint or coalesce.
    private final long dayDropFirstLo;
    private final long dayDropLastHi;
    private final long dayDropLastLo;
    private final int dayDropMode;
    private final int dayDropUnionedCount;
    private final int dayFilterMask;
    private final int durationOff;
    private final int durationStepCount;
    private final int durationWordCount;
    private final int elemCount;
    private final int elemOff;
    private final LongList exchangeSchedule;
    private final String expression;
    // Precomputed tick delta and inclusive safe-anchor range when every duration part uses a
    // fixed-length unit (n/u/T/s/m/h/d/w) and every per-part delta and running prefix sum stays
    // within [-Long.MAX_VALUE, Long.MAX_VALUE]. applyDuration() uses these fields to avoid
    // walking the folded IR duration section per day while preserving intermediate overflow checks.
    private final long fixedDurationDelta;
    private final long fixedDurationMaxTimestamp;
    private final long fixedDurationMinTimestamp;
    // Constant UTC offset for either a numeric @+HH:MM suffix or a fixed-offset named zone such
    // as @Etc/GMT-2 or @UTC; Long.MIN_VALUE for zoneless or DST-varying named zones.
    private final long fixedTzOffset;
    private final boolean hasDurationWithExchange;
    private final boolean hasEffectiveTz;
    private final boolean hasElementSteps;
    private final boolean hasFixedDurationDelta;
    private final boolean hasNonDecreasingTimeOffsets;
    private final boolean hasPerSlotZones;
    private final boolean hasPreIntersectedStatic;
    private final boolean hasPreMergedStaticRun;
    private final boolean hasVariableLengthDuration;
    // null for an expression without IR, which evaluate() parses
    private final LongList ir;
    private final boolean isDropEmptyOnFixedTz;
    // see HDR_PARSE_FIRST_BIT
    private final boolean isParseFirst;
    // see HDR_PROBE_ONLY_BIT
    private final boolean isProbeOnly;
    // Extreme time-override offsets precomputed at compile time for O(1) duration-overflow checks
    // when every day-level range in the expression yields zero days.
    private final long maxTimeOffset;
    private final long minTimeOffset;
    // DST transition window reused across intervals of a non-fixed named zone
    private final long[] nextDstCache;
    private final long numericTzOffset;
    // set only for an expression that evaluate() parses
    private final StringSink parseSink;
    // the position of the expression, for errors
    private final int position;
    // Non-null when a range-free IR either unions unsorted/touching STATIC intervals once at
    // compile time or pre-intersects the static run with exchangeSchedule (without mutating ir,
    // preserving getElementCount/getMaxIntervalCount/computeProbeBounds). Never mutated after construction.
    private final LongList preMergedStatic;
    private final int preMergedStaticCount;
    private final int preMergedStaticOff;
    // Total repeating stride encoded as (unit << 32) | (totalOffset & 0xFFFFFFFFL) for probe-only
    // repeating expressions (e.g. ';1h;1d;3' encodes +2d), or 0 when absent.
    private final long probeRepeatEncoded;
    // Per-slot timezone state pre-resolved when hasPerSlotZones holds; null otherwise so non-zoned
    // time lists pay zero extra memory or runtime overhead.
    private final ObjList<long[]> slotNextDstCaches;
    private final long[] slotNumericOffsets;
    private final ObjList<TimeZoneRules> slotTzRules;
    // Non-null when an IR contains day-level ranges (or non-contiguous static runs) alongside at
    // least one contiguous run of > 1 non-empty TAG_STATIC entries. Holds each run's pre-merged
    // (or calendar pre-intersected) intervals in ascending irOff order without mutating ir.
    private final @Nullable ObjList<StaticSegment> staticSegments;
    private final int timeOverrideCount;
    private final TimestampDriver timestampDriver;
    private final int toOff;
    private final TimeZoneRules tzRules;
    // Private per-instance UTC clip windows reused across clipped days when hasPerSlotZones holds.
    private final LongList utcClipWindows;
    // Paranoia-gated observability: cumulative intervals sorted, merged, moved, or compared by the
    // pre-calendar union in applyTickCalendarFilter() across evaluations of this expression.
    private long calendarUnionIntervalCount;
    // the checks that evaluate() runs, see IntervalUtils.TICK_CHECK_ALL
    private int checks = IntervalUtils.TICK_CHECK_ALL;
    private SqlExecutionCircuitBreaker circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
    // Per-evaluation scratch reset at the start of evaluate(): first full-day fallback timestamp
    // recorded by an empty day-level range, and whether the last emitRange() emitted an active day.
    private long emptyRangeFallbackDay = Numbers.LONG_NULL;
    private int evaluatedWorkUnits;
    // Assertion-gated observability: cumulative intervals sorted, merged, moved, or compared by the
    // final unionAndCheckLimit() across evaluations of this expression.
    private long finalUnionIntervalCount;
    private boolean hasCalendarMergedPrefix;
    private boolean hasPendingStaticOverlap;
    private boolean hasRangeAppliedDuration;
    // see setExpiryPolicy()
    private boolean isExpiryPolicy;
    // set where IntervalUtils.isTickEvaluationLenient() holds: an expression that does not parse
    // resolves to no interval there instead of failing
    private boolean isLenient;
    private long now;
    // Per-evaluation range [pendingSegStart, pendingSegEnd) over staticSegments holding
    // pre-intersected calendar segments deferred until a calendar flush or Phase 4, together with
    // the raw unioned count and bounding endpoints used to match parseTickExpr()'s mid-range cap.
    private int pendingRawStaticCount;
    private long pendingRawMaxHi;
    private long pendingRawMinLo;
    private int pendingSegEnd;
    private int pendingSegStart;
    // the intervals that the days of date ranges sorted for their merges, and that the merges sorted,
    // merged, moved or compared, over all evaluations of this expression
    private long rangeMergeIntervalCount;
    // the merges after the days of date ranges, and the final ones, whose new intervals were out of
    // order, over all evaluations of this expression, which only an assertion counts, see
    // countUnsortedMerge()
    private long unsortedMergeCount;

    CompiledTickExpression(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList ir,
            CharSequence expression,
            int position,
            TimeZoneRules tzRules,
            DateLocale dateLocale,
            LongList exchangeSchedule,
            LongList scratch,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        this(timestampDriver, configuration, ir, expression, position, tzRules, dateLocale, exchangeSchedule, scratch, 0L, circuitBreaker);
    }

    CompiledTickExpression(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList ir,
            CharSequence expression,
            int position,
            TimeZoneRules tzRules,
            DateLocale dateLocale,
            LongList exchangeSchedule,
            LongList scratch,
            long probeRepeatEncoded,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        assert circuitBreaker != null;
        this.timestampDriver = timestampDriver;
        this.configuration = configuration;
        this.ir = ir;
        this.expression = expression.toString();
        this.position = position;
        this.tzRules = tzRules;
        this.exchangeSchedule = exchangeSchedule;

        // Pre-decode header, counts and section offsets
        long header = ir.getQuick(IR_HEADER_INDEX);
        this.isParseFirst = (header & HDR_PARSE_FIRST_BIT) != 0;
        this.isProbeOnly = (header & HDR_PROBE_ONLY_BIT) != 0;
        this.probeRepeatEncoded = probeRepeatEncoded;
        this.parseSink = isParseFirst || isProbeOnly ? new StringSink() : null;
        this.elemCount = (int) ir.getQuick(IR_ELEM_COUNT_INDEX);
        this.timeOverrideCount = (int) ir.getQuick(IR_TIME_OVERRIDE_COUNT_INDEX);
        this.durationWordCount = (int) ir.getQuick(IR_DURATION_COUNT_INDEX);
        this.hasDurationWithExchange = (header & HDR_DWE_BIT) != 0;
        this.dayFilterMask = (int) (header & HDR_DAY_MASK);
        // IntervalUtils.compileTickExpr() parses the '#' suffix as a day filter only when it names no
        // tick calendar, so the day filter of evaluate() never meets both.
        assert dayFilterMask == 0 || exchangeSchedule == null;
        this.numericTzOffset = ir.getQuick(IR_TZ_OFFSET_INDEX);
        final boolean isFixedNamedTz = numericTzOffset == Long.MIN_VALUE && tzRules != null && tzRules.hasFixedOffset();
        this.fixedTzOffset = numericTzOffset != Long.MIN_VALUE
                ? numericTzOffset
                : (isFixedNamedTz ? tzRules.getOffset(0) : Long.MIN_VALUE);
        this.isDropEmptyOnFixedTz = isFixedNamedTz;
        this.nextDstCache = !isProbeOnly && tzRules != null && !isFixedNamedTz
                ? new long[]{Long.MAX_VALUE, Long.MIN_VALUE, 0L}
                : null;
        this.durationOff = IR_PREFIX_SIZE;
        this.toOff = durationOff + durationWordCount;
        this.elemOff = toOff + timeOverrideCount * 3;
        boolean hasPerSlotZones = false;
        if (!isProbeOnly && timeOverrideCount > 0) {
            for (int j = 0; j < timeOverrideCount; j++) {
                if (((j + 1) & IntervalUtils.CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                if (ir.getQuick(toOff + j * 3 + 2) != ZONE_INHERIT_GLOBAL) {
                    hasPerSlotZones = true;
                    break;
                }
            }
        }
        this.hasPerSlotZones = hasPerSlotZones;
        final boolean isEffectiveDayFilter = dayFilterMask != 0 && dayFilterMask != DAY_FILTER_ALL_DAYS;
        this.hasEffectiveTz = fixedTzOffset != Long.MIN_VALUE
                ? (fixedTzOffset != 0L || isDropEmptyOnFixedTz)
                : tzRules != null;
        this.hasElementSteps = isEffectiveDayFilter || hasEffectiveTz || hasPerSlotZones;
        if (hasPerSlotZones) {
            final long[] offsets = new long[timeOverrideCount];
            final ObjList<TimeZoneRules> rulesList = new ObjList<>(timeOverrideCount);
            final ObjList<long[]> dstCaches = new ObjList<>(timeOverrideCount);
            TimeZoneRules firstDstRules = null;
            long[] firstDstCache = null;
            IdentityHashMap<TimeZoneRules, long[]> dstCacheByRules = null;
            for (int j = 0; j < timeOverrideCount; j++) {
                if (((j + 1) & IntervalUtils.CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final long zoneMatch = ir.getQuick(toOff + j * 3 + 2);
                if (zoneMatch == ZONE_INHERIT_GLOBAL) {
                    offsets[j] = numericTzOffset;
                    rulesList.add(tzRules);
                    dstCaches.add(nextDstCache);
                } else if (isNumericSlotZone(zoneMatch)) {
                    offsets[j] = timestampDriver.fromMinutes(decodeNumericSlotZoneMinutes(zoneMatch));
                    rulesList.add(null);
                    dstCaches.add(null);
                } else {
                    assert zoneMatch > 0L : "unexpected zoneMatch: " + zoneMatch;
                    final TimeZoneRules slotRules = dateLocale.getZoneRules(
                            Numbers.decodeLowInt(zoneMatch),
                            timestampDriver.getTZRuleResolution()
                    );
                    offsets[j] = Long.MIN_VALUE;
                    rulesList.add(slotRules);
                    if (slotRules.hasFixedOffset()) {
                        dstCaches.add(null);
                    } else if (slotRules == tzRules) {
                        dstCaches.add(nextDstCache);
                    } else if (slotRules == firstDstRules) {
                        dstCaches.add(firstDstCache);
                    } else if (firstDstRules == null) {
                        firstDstRules = slotRules;
                        firstDstCache = new long[]{Long.MAX_VALUE, Long.MIN_VALUE, 0L};
                        dstCaches.add(firstDstCache);
                    } else if (dstCacheByRules == null && j + 1 == timeOverrideCount) {
                        dstCaches.add(new long[]{Long.MAX_VALUE, Long.MIN_VALUE, 0L});
                    } else {
                        if (dstCacheByRules == null) {
                            dstCacheByRules = new IdentityHashMap<>(8);
                        }
                        long[] sharedCache = dstCacheByRules.get(slotRules);
                        if (sharedCache == null) {
                            sharedCache = new long[]{Long.MAX_VALUE, Long.MIN_VALUE, 0L};
                            dstCacheByRules.put(slotRules, sharedCache);
                        }
                        dstCaches.add(sharedCache);
                    }
                }
            }
            this.slotNumericOffsets = offsets;
            this.slotTzRules = rulesList;
            this.slotNextDstCaches = dstCaches;
            this.utcClipWindows = new LongList(6);
        } else {
            this.slotNumericOffsets = null;
            this.slotTzRules = null;
            this.slotNextDstCaches = null;
            this.utcClipWindows = null;
        }
        if (durationWordCount == 0) {
            this.hasFixedDurationDelta = false;
            this.fixedDurationDelta = 0L;
            this.fixedDurationMinTimestamp = 0L;
            this.fixedDurationMaxTimestamp = 0L;
            this.durationStepCount = 0;
            this.hasVariableLengthDuration = false;
        } else if (durationWordCount == 4 && ir.getQuick(durationOff) == TAG_FIXED_RUN) {
            final long runMin = ir.getQuick(durationOff + 1);
            final long runMax = ir.getQuick(durationOff + 2);
            final long runDelta = ir.getQuick(durationOff + 3);
            this.durationStepCount = 1;
            this.hasVariableLengthDuration = false;
            if (!isProbeOnly) {
                this.hasFixedDurationDelta = true;
                this.fixedDurationMinTimestamp = runMin;
                this.fixedDurationMaxTimestamp = runMax;
                this.fixedDurationDelta = runDelta;
            } else {
                this.hasFixedDurationDelta = false;
                this.fixedDurationDelta = 0L;
                this.fixedDurationMinTimestamp = 0L;
                this.fixedDurationMaxTimestamp = 0L;
            }
        } else {
            int steps = 0;
            boolean isVariableLen = false;
            for (int i = durationOff, lim = durationOff + durationWordCount; i < lim; ) {
                final long entry = ir.getQuick(i);
                steps++;
                if (entry < 0L) {
                    assert entry == TAG_FIXED_RUN;
                    i += 4;
                } else {
                    final char unit = (char) ((entry >>> 32) & 0xFFFF);
                    if (unit == 'M' || unit == 'y') {
                        isVariableLen = true;
                    }
                    i++;
                }
            }
            this.hasFixedDurationDelta = false;
            this.fixedDurationDelta = 0L;
            this.fixedDurationMinTimestamp = 0L;
            this.fixedDurationMaxTimestamp = 0L;
            this.durationStepCount = steps;
            this.hasVariableLengthDuration = isVariableLen;
        }
        // runMin = (Long.MIN_VALUE + 1L) - runMinPrefix where runMinPrefix <= 0L, so
        // runMin == Long.MIN_VALUE + 1L iff every intermediate prefix sum stayed >= 0L.
        this.canApplyCalendarDurationEarly = hasDurationWithExchange
                && exchangeSchedule != null
                && exchangeSchedule.size() > 0
                && hasFixedDurationDelta
                && fixedDurationDelta >= 0L
                && fixedDurationMinTimestamp == Long.MIN_VALUE + 1L;
        if (timeOverrideCount > 0) {
            long minOffset = Long.MAX_VALUE;
            long maxOffset = Long.MIN_VALUE;
            long prevOffset = Long.MIN_VALUE;
            boolean isNonDecreasing = true;
            for (int j = 0; j < timeOverrideCount; j++) {
                if (((j + 1) & IntervalUtils.CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final long offset = ir.getQuick(toOff + j * 3);
                if (offset < minOffset) {
                    minOffset = offset;
                }
                if (offset > maxOffset) {
                    maxOffset = offset;
                }
                if (offset < prevOffset) {
                    isNonDecreasing = false;
                }
                prevOffset = offset;
            }
            this.minTimeOffset = (durationWordCount > 0 && !hasDurationWithExchange) ? minOffset : 0L;
            this.maxTimeOffset = (durationWordCount > 0 && !hasDurationWithExchange) ? maxOffset : 0L;
            this.hasNonDecreasingTimeOffsets = isNonDecreasing;
        } else {
            this.minTimeOffset = 0L;
            this.maxTimeOffset = 0L;
            this.hasNonDecreasingTimeOffsets = true;
        }
        final boolean isNonNegativeFixedOrNoDuration = durationWordCount == 0
                || hasDurationWithExchange
                || (hasFixedDurationDelta && fixedDurationDelta >= 0L);
        if (!isProbeOnly
                && !hasPerSlotZones
                && dayFilterMask != 0
                && dayFilterMask != DAY_FILTER_ALL_DAYS
                && isNonNegativeFixedOrNoDuration
                && (durationWordCount == 0 || maxTimeOffset <= fixedDurationMaxTimestamp)) {
            assert exchangeSchedule == null && !hasDurationWithExchange;
            assert durationWordCount == 0 || minTimeOffset >= fixedDurationMinTimestamp;
            scratch.clear();
            final boolean emitted = emitDayInterval(0L, 0L, scratch);
            assert emitted;
            for (int i = 0, n = scratch.size(); i < n; i += 2) {
                final long lo = scratch.getQuick(i);
                if (scratch.getQuick(i + 1) < lo) {
                    scratch.setQuick(i + 1, lo);
                }
            }
            if (scratch.size() > 2) {
                IntervalUtils.unionBracketExpandedIntervals(scratch, 0);
            }
            final int n = scratch.size();
            assert n >= 2;
            final long firstLo = scratch.getQuick(0);
            final long lastLo = scratch.getQuick(n - 2);
            final long lastHi = scratch.getQuick(n - 1);
            final long dayTicks = timestampDriver.fromDays(1);
            scratch.clear();
            if (lastHi - dayTicks < firstLo - 1L) {
                this.dayDropMode = DAY_DROP_DISJOINT;
                this.dayDropFirstLo = firstLo;
                this.dayDropLastLo = lastLo;
                this.dayDropLastHi = lastHi;
                this.dayDropUnionedCount = n / 2;
            } else if (n == 2) {
                this.dayDropMode = DAY_DROP_CONTIGUOUS;
                this.dayDropFirstLo = firstLo;
                this.dayDropLastLo = lastLo;
                this.dayDropLastHi = lastHi;
                this.dayDropUnionedCount = 1;
            } else {
                this.dayDropMode = DAY_DROP_NONE;
                this.dayDropFirstLo = 0L;
                this.dayDropLastLo = 0L;
                this.dayDropLastHi = 0L;
                this.dayDropUnionedCount = 0;
            }
        } else {
            this.dayDropMode = DAY_DROP_NONE;
            this.dayDropFirstLo = 0L;
            this.dayDropLastLo = 0L;
            this.dayDropLastHi = 0L;
            this.dayDropUnionedCount = 0;
        }

        // Scan elements to identify contiguous runs of non-empty TAG_STATIC entries and count
        // day-level date ranges. Point-in-time TAG_RANGE elements ($now-1h..$now) emit a single
        // interval without mid-range merges, so they share the single-run fast path when all
        // static entries form one contiguous run.
        int dayRangeCount = 0;
        int totalStaticRuns = 0;
        int qualifyingStaticRuns = 0;
        int firstRunStart = -1;
        int firstRunCount = 0;
        boolean isFirstRunSortedDisjoint = true;
        if (!isParseFirst && !isProbeOnly) {
            int p = elemOff;
            int runStart = -1;
            int runCount = 0;
            boolean hasRunEmpty = false;
            boolean isRunSortedDisjoint = true;
            long prevHi = Long.MIN_VALUE;
            for (int i = 0; i < elemCount; i++) {
                if (((i + 1) & IntervalUtils.CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final long word = ir.getQuick(p);
                final long tag = word & TAG_MASK;
                if (tag == TAG_STATIC) {
                    if (runStart < 0) {
                        runStart = p;
                        runCount = 0;
                        hasRunEmpty = false;
                        isRunSortedDisjoint = true;
                        prevHi = Long.MIN_VALUE;
                        totalStaticRuns++;
                    }
                    final long lo = ir.getQuick(p + 1);
                    final long hi = ir.getQuick(p + 2);
                    if (lo > hi) {
                        hasRunEmpty = true;
                        isRunSortedDisjoint = false;
                    } else if (runCount > 0 && (prevHi == Long.MAX_VALUE || lo <= prevHi + 1)) {
                        isRunSortedDisjoint = false;
                    }
                    prevHi = hi;
                    runCount++;
                    p += 3;
                } else {
                    if (runStart >= 0) {
                        if (runCount > 1 && !hasRunEmpty) {
                            qualifyingStaticRuns++;
                            if (firstRunStart < 0) {
                                firstRunStart = runStart;
                                firstRunCount = runCount;
                                isFirstRunSortedDisjoint = isRunSortedDisjoint;
                            }
                        }
                        runStart = -1;
                    }
                    if (tag == TAG_SINGLE_VAR) {
                        p++;
                    } else {
                        final long endWord = ir.getQuick(p + 1);
                        if (DateVariableExpr.isDayLevel(word) || DateVariableExpr.isDayLevel(endWord)) {
                            dayRangeCount++;
                        }
                        p += 2;
                    }
                }
            }
            if (runStart >= 0 && runCount > 1 && !hasRunEmpty) {
                qualifyingStaticRuns++;
                if (firstRunStart < 0) {
                    firstRunStart = runStart;
                    firstRunCount = runCount;
                    isFirstRunSortedDisjoint = isRunSortedDisjoint;
                }
            }
        }
        if (dayRangeCount == 0 && qualifyingStaticRuns == 1) {
            // compileTickExpr() only flushes static runs before day-level ranges and at end of list,
            // so a day-range-free IR never has more than one static run.
            assert totalStaticRuns == 1;
            final boolean hasCalendar = exchangeSchedule != null && exchangeSchedule.size() > 0;
            final StaticSegment seg = buildStaticSegment(
                    firstRunStart,
                    firstRunCount,
                    isFirstRunSortedDisjoint,
                    hasCalendar,
                    hasCalendar ? configuration.getSqlIntervalMaxIntervalsAfterMerge() : 0,
                    scratch
            );
            this.hasPreMergedStaticRun = true;
            this.hasPreIntersectedStatic = seg.isPreIntersected;
            this.preMergedStaticOff = firstRunStart;
            this.preMergedStaticCount = firstRunCount;
            this.preMergedStatic = seg.intervals;
            this.staticSegments = null;
        } else if (qualifyingStaticRuns > 0) {
            final ObjList<StaticSegment> segments = buildStaticSegments(qualifyingStaticRuns, scratch, circuitBreaker);
            boolean hasAnyPreIntersected = false;
            for (int i = 0, n = segments.size(); i < n; i++) {
                if (segments.getQuick(i).isPreIntersected) {
                    hasAnyPreIntersected = true;
                    break;
                }
            }
            this.hasPreMergedStaticRun = false;
            this.hasPreIntersectedStatic = hasAnyPreIntersected;
            this.preMergedStaticOff = -1;
            this.preMergedStaticCount = 0;
            this.preMergedStatic = null;
            this.staticSegments = segments;
        } else {
            this.hasPreIntersectedStatic = false;
            this.hasPreMergedStaticRun = false;
            this.preMergedStaticOff = -1;
            this.preMergedStaticCount = 0;
            this.preMergedStatic = null;
            this.staticSegments = null;
        }
    }

    /**
     * An expression that the IR cannot represent exactly. {@link #evaluate} parses it at every
     * evaluation with the captured "now".
     */
    CompiledTickExpression(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence expression,
            int position
    ) {
        this.timestampDriver = timestampDriver;
        this.configuration = configuration;
        this.expression = expression.toString();
        this.position = position;
        this.parseSink = new StringSink();
        this.ir = null;
        this.isParseFirst = false;
        this.isProbeOnly = false;
        this.probeRepeatEncoded = 0L;
        this.maxTimeOffset = 0L;
        this.minTimeOffset = 0L;
        this.tzRules = null;
        this.exchangeSchedule = null;
        this.canApplyCalendarDurationEarly = false;
        this.fixedDurationDelta = 0L;
        this.fixedDurationMaxTimestamp = 0L;
        this.fixedDurationMinTimestamp = 0L;
        this.fixedTzOffset = Long.MIN_VALUE;
        this.hasDurationWithExchange = false;
        this.hasEffectiveTz = false;
        this.hasElementSteps = false;
        this.hasFixedDurationDelta = false;
        this.hasNonDecreasingTimeOffsets = true;
        this.hasPerSlotZones = false;
        this.hasPreIntersectedStatic = false;
        this.hasPreMergedStaticRun = false;
        this.hasVariableLengthDuration = false;
        this.isDropEmptyOnFixedTz = false;
        this.preMergedStatic = null;
        this.preMergedStaticOff = -1;
        this.preMergedStaticCount = 0;
        this.staticSegments = null;
        this.dayDropFirstLo = 0L;
        this.dayDropLastHi = 0L;
        this.dayDropLastLo = 0L;
        this.dayDropMode = DAY_DROP_NONE;
        this.dayDropUnionedCount = 0;
        this.dayFilterMask = 0;
        this.numericTzOffset = Long.MIN_VALUE;
        this.nextDstCache = null;
        this.slotNextDstCaches = null;
        this.slotNumericOffsets = null;
        this.slotTzRules = null;
        this.utcClipWindows = null;
        this.durationStepCount = 0;
        this.durationWordCount = 0;
        this.timeOverrideCount = 0;
        this.elemCount = 0;
        this.durationOff = 0;
        this.toOff = 0;
        this.elemOff = 0;
    }

    /**
     * Returns the cumulative number of {@link #evaluate(LongList)} invocations since class load.
     * Tests capture the count before an operation and assert on the delta afterwards. Only calls
     * inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this counter.
     */
    @TestOnly
    public static long getEvaluateCallCountForTesting() {
        return evaluateCallCount.get();
    }

    /**
     * Returns the cumulative number of {@link #validate(long, LongList)} invocations since class
     * load. Tests capture the count before a compile and assert on the delta afterwards. Only
     * calls inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this
     * counter.
     */
    @TestOnly
    public static long getValidateCallCountForTesting() {
        return validateCallCount.get();
    }

    static long applyFoldedDuration(
            TimestampDriver timestampDriver,
            LongList parts,
            int lo,
            int lim,
            long timestamp,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        int stepCount = 0;
        for (int i = lo; i < lim; ) {
            if ((++stepCount & 0x3FF) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long entry = parts.getQuick(i);
            if (entry < 0L) {
                assert entry == TAG_FIXED_RUN;
                final long runMin = parts.getQuick(i + 1);
                final long runMax = parts.getQuick(i + 2);
                final long runDelta = parts.getQuick(i + 3);
                if (timestamp < runMin || timestamp > runMax) {
                    return Numbers.LONG_NULL;
                }
                timestamp += runDelta;
                i += 4;
            } else {
                final char unit = (char) ((entry >>> 32) & 0xFFFF);
                final int value = (int) entry;
                timestamp = DateExpressionEvaluator.safeAdd(timestampDriver, timestamp, unit, value);
                if (timestamp == Numbers.LONG_NULL) {
                    return Numbers.LONG_NULL;
                }
                i++;
            }
        }
        return timestamp;
    }

    static int decodeNumericSlotZoneMinutes(long zoneMatch) {
        assert isNumericSlotZone(zoneMatch);
        return (int) zoneMatch;
    }

    static long encodeDuration(char unit, int value) {
        return ((long) (unit & 0xFFFF) << 32) | (value & 0xFFFFFFFFL);
    }

    static long encodeNumericSlotZone(int offsetMinutes) {
        return ZONE_NUMERIC_OFFSET_MASK | (offsetMinutes & 0xFFFF_FFFFL);
    }

    static boolean isNumericSlotZone(long zoneMatch) {
        return (zoneMatch & ZONE_NUMERIC_OFFSET_MASK) == ZONE_NUMERIC_OFFSET_MASK;
    }

    // The timezone step of evaluate(): converts each interval from startIndex on from local time to
    // UTC, a named zone with IntervalUtils.localIntervalsToUtc(). IntervalUtils.compileTickExpr()
    // converts the static intervals of a list with it.
    static void applyTimezone(
            TimestampDriver timestampDriver,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules,
            LongList out,
            int startIndex
    ) {
        final boolean isFixedNamedTz = numericTzOffset == Long.MIN_VALUE && tzRules != null && tzRules.hasFixedOffset();
        final long fixedOffset = numericTzOffset != Long.MIN_VALUE
                ? numericTzOffset
                : (isFixedNamedTz ? tzRules.getOffset(0) : Long.MIN_VALUE);
        applyTimezone(fixedOffset, isFixedNamedTz, tzRules, out, startIndex, null, null);
    }

    static long encodeHeader(boolean hasDurationWithExchange, int dayFilterMask) {
        return (hasDurationWithExchange ? HDR_DWE_BIT : 0L) | (dayFilterMask & HDR_DAY_MASK);
    }

    static boolean isFixedDurationUnit(char unit) {
        return switch (unit) {
            case 'n', 'u', 'T', 's', 'm', 'h', 'd', 'w' -> true;
            default -> false;
        };
    }

    private static void applyTimezone(
            long fixedTzOffset,
            boolean isDropEmptyOnFixedTz,
            @Nullable TimeZoneRules tzRules,
            LongList out,
            int startIndex,
            @Nullable long[] nextDstCache,
            @Nullable IntervalUtils.MergeRange dropTarget
    ) {
        if (fixedTzOffset != Long.MIN_VALUE) {
            if (fixedTzOffset != 0L || isDropEmptyOnFixedTz) {
                IntervalUtils.applyFixedOffsetToUtc(fixedTzOffset, out, startIndex, isDropEmptyOnFixedTz, dropTarget);
            }
        } else if (tzRules != null) {
            IntervalUtils.localIntervalsToUtc(tzRules, out, startIndex, nextDstCache, dropTarget);
        }
    }

    // Separates empty static intervals (lo > hi) from non-empty runs and unions the non-empty runs
    // in place. Returns the number of empty intervals removed.
    private static int compactAndUnionStaticIntervals(LongList staticIntervals) {
        int emptyCount = 0;
        int writeIndex = 0;
        for (int i = 0, n = staticIntervals.size(); i < n; i += 2) {
            final long lo = staticIntervals.getQuick(i);
            final long hi = staticIntervals.getQuick(i + 1);
            if (lo > hi) {
                emptyCount++;
            } else {
                staticIntervals.setQuick(writeIndex++, lo);
                staticIntervals.setQuick(writeIndex++, hi);
            }
        }
        staticIntervals.setPos(writeIndex);
        if (staticIntervals.size() > 2) {
            IntervalUtils.unionBracketExpandedIntervals(staticIntervals, 0);
        }
        return emptyCount;
    }

    private static boolean isFixedOffsetExpr(long encoded) {
        if ((encoded & DateVariableExpr.BD_BIT) != 0) {
            return false;
        }
        final char unit = (char) ((encoded >>> DateVariableExpr.UNIT_SHIFT) & 0xFFFF);
        return unit != 'M' && unit != 'y';
    }

    // Returns true when inclusive non-empty intervals [aLo, aHi] and [bLo, bHi] neither overlap
    // nor touch (hi + 1 == lo), without signed overflow at Long.MIN_VALUE or Long.MAX_VALUE.
    private static boolean isSeparatedByGap(long aLo, long aHi, long bLo, long bHi) {
        return (aHi < bLo && aHi != bLo - 1) || (bHi < aLo && bHi != aLo - 1);
    }

    private static int prependIntervals(LongList out, int outStart, LongList intervals) {
        final int dynLen = out.size() - outStart;
        final int staticLen = intervals.size();
        assert staticLen > 0;
        out.setPos(outStart + staticLen + dynLen);
        out.arrayCopy(outStart, outStart + staticLen, dynLen);
        for (int i = 0; i < staticLen; i++) {
            out.setQuick(outStart + i, intervals.getQuick(i));
        }
        return outStart + staticLen;
    }

    /**
     * Computes a bounding interval {@code [minLo, maxHi]} of this expression at the current clock
     * of {@code executionContext} (falling back to the configuration clock when
     * {@code executionContext} is null). See {@link #computeProbeBounds(long, Interval)}.
     */
    public boolean computeProbeBounds(@Nullable SqlExecutionContext executionContext, Interval out) {
        final SqlExecutionCircuitBreaker cb = executionContext != null
                ? executionContext.getCircuitBreaker()
                : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        return computeProbeBounds(validationNow(executionContext), out, cb);
    }

    /**
     * Computes a bounding interval {@code [minLo, maxHi]} of this expression at {@code now},
     * ignoring day/calendar filters, named-zone DST gaps, and reversed range order. Compile-time
     * monotonic inversion probing calls this method so overflowing shifts keep their residual
     * filter when {@link #validate} drops intervals at {@code now} (e.g. {@code $today#workday} on
     * a weekend or {@code $today+10y#Fri}).
     * <p>
     * Read-only: does not mutate {@code this.now} or any other instance field. Returns
     * {@code false} for parse-on-evaluation expressions without IR (because this method cannot
     * bound their future offsets, durations, or day alignment statically) and whenever an endpoint,
     * duration, repeat, timezone, or lookahead step overflows the timestamp range or exceeds the
     * leaf work budget.
     */
    public boolean computeProbeBounds(long now, Interval out) {
        return computeProbeBounds(now, out, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    @Override
    public void close() {
        circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
    }

    /**
     * Evaluates the tick expression with the given "now" timestamp and appends
     * the resulting [lo, hi] interval pairs to outIntervals. For callers that
     * read "now" themselves, and for tests without a SqlExecutionContext.
     */
    public void evaluate(LongList outIntervals, long now) {
        this.now = now;
        this.circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        evaluate(outIntervals);
    }

    /**
     * Initializes this expression from {@code executionContext}, appends its intervals to
     * {@code outIntervals}, and resets the borrowed circuit breaker to {@code NOOP_CIRCUIT_BREAKER}
     * before returning so cached query plans never retain a closed connection's breaker.
     */
    public void evaluate(LongList outIntervals, SqlExecutionContext executionContext) {
        try {
            init(null, executionContext);
            evaluate(outIntervals);
        } finally {
            circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        }
    }

    /**
     * Evaluates the tick expression using the captured "now" timestamp and appends
     * the resulting [lo, hi] interval pairs to outIntervals. With IR this is pure long
     * arithmetic, without IR it parses the expression.
     * <p>
     * Where {@link IntervalUtils#isTickEvaluationLenient} holds, an expression without IR that does
     * not parse appends nothing, as an expression that resolves to no interval does, which IN
     * matches no row with, and NOT IN every row, the same as a null value. A query that a user runs
     * fails on it instead.
     * <p>
     * An expression whose IR holds windows for static dates whose own extents alone exceed the limit,
     * see {@link #HDR_PARSE_FIRST_BIT}, parses as its bind variable, with the limit also where the
     * evaluation is lenient, and there the IR evaluates it as it always has where the parse fails.
     */
    public void evaluate(LongList outIntervals) {
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            evaluateCallCount.incrementAndGet();
        }
        evaluatedWorkUnits = 0;
        if (ir == null || isProbeOnly) {
            parse(outIntervals);
            return;
        }
        if (isParseFirst && parseFirst(outIntervals)) {
            return;
        }
        final int outStart = outIntervals.size();
        final int maxExpandedLeaves = maxExpandedLeaves();
        // the end of the intervals that the last merge after a day of a range left merged
        int mergedEnd;
        hasCalendarMergedPrefix = false;
        pendingSegStart = 0;
        pendingSegEnd = 0;
        pendingRawStaticCount = 0;
        hasPendingStaticOverlap = false;

        // Emit the intervals of each date variable element, and run its day filter and timezone
        // steps on them, or on the intervals of each day of a range. The compiler applied the day
        // filter and the time zone to the STATIC entries, so they join the intervals as they are.
        if (hasPreMergedStaticRun) {
            mergedEnd = emitPreMergedStaticAndVars(outIntervals, outStart, maxExpandedLeaves);
        } else if (staticSegments != null) {
            mergedEnd = evaluateWithStaticSegments(outIntervals, outStart, maxExpandedLeaves);
        } else {
            mergedEnd = evaluatePlain(outIntervals, outStart, maxExpandedLeaves);
        }
        if (mergedEnd < 0) {
            return;
        }

        // The tick calendar filter and its duration apply to the whole result, in UTC. Own extents
        // can hold one another, as a day holds a minute of a static date, and the filter unions
        // them before it intersects them. When preMergedStatic or pending staticSegments already
        // hold (S intersect E), or emitRange() already calendar-filtered [outStart, mergedEnd)
        // (and applied a monotone forward fixed duration when canApplyCalendarDurationEarly holds),
        // evaluate() intersects only the unmerged dynamic intervals because ((A union B) intersect E)
        // equals ((A intersect E) union (B intersect E)) on integer timestamps, and a monotone
        // non-shrinking fixed duration with non-negative intermediate prefix sums commutes with union.
        if (exchangeSchedule != null) {
            if (hasPreMergedStaticRun && hasPreIntersectedStatic) {
                if (outIntervals.size() > mergedEnd) {
                    final int calendarUnionCount = IntervalUtils.applyTickCalendarFilter(
                            timestampDriver,
                            exchangeSchedule,
                            outIntervals,
                            mergedEnd,
                            mergedEnd
                    );
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        calendarUnionIntervalCount += calendarUnionCount;
                    }
                }
                if (hasDurationWithExchange && mergedEnd > outStart && outIntervals.size() > mergedEnd) {
                    final int mergeCount = IntervalUtils.unionAppendedIntervals(outIntervals, outStart, mergedEnd);
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        calendarUnionIntervalCount += mergeCount;
                    }
                }
                if (hasDurationWithExchange && !applyDurationToAllIntervals(outIntervals, outStart, maxExpandedLeaves)) {
                    return;
                }
            } else if (hasCalendarMergedPrefix) {
                if (outIntervals.size() > mergedEnd) {
                    final int calendarUnionCount = IntervalUtils.applyTickCalendarFilter(
                            timestampDriver,
                            exchangeSchedule,
                            outIntervals,
                            mergedEnd,
                            mergedEnd
                    );
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        calendarUnionIntervalCount += calendarUnionCount;
                    }
                    if (canApplyCalendarDurationEarly
                            && outIntervals.size() > mergedEnd
                            && !IntervalUtils.applyMonotoneForwardFixedDuration(outIntervals, mergedEnd, fixedDurationDelta, fixedDurationMaxTimestamp)) {
                        failTimestampOverflow(outIntervals, outStart);
                        return;
                    }
                }
                if (pendingSegStart < pendingSegEnd) {
                    if (mergedEnd > outStart && outIntervals.size() > mergedEnd) {
                        final int mergeCount = IntervalUtils.unionAppendedIntervals(outIntervals, outStart, mergedEnd);
                        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                            calendarUnionIntervalCount += mergeCount;
                        }
                    }
                    mergedEnd = foldPendingPreIntersectedSegments(
                            outIntervals,
                            outStart,
                            outIntervals.size(),
                            canApplyCalendarDurationEarly,
                            !hasDurationWithExchange || canApplyCalendarDurationEarly,
                            false
                    );
                    if (mergedEnd < 0) {
                        return;
                    }
                }
                if (hasDurationWithExchange && !canApplyCalendarDurationEarly) {
                    if (mergedEnd > outStart && outIntervals.size() > mergedEnd) {
                        final int mergeCount = IntervalUtils.unionAppendedIntervals(outIntervals, outStart, mergedEnd);
                        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                            calendarUnionIntervalCount += mergeCount;
                        }
                    }
                    checkIntervalLimit(outIntervals, outStart, "Bracket expansion");
                    if (!applyDurationToAllIntervals(outIntervals, outStart, maxExpandedLeaves)) {
                        return;
                    }
                }
            } else {
                if (outIntervals.size() > outStart) {
                    final int calendarUnionCount = IntervalUtils.applyTickCalendarFilter(
                            timestampDriver,
                            exchangeSchedule,
                            outIntervals,
                            outStart,
                            mergedEnd
                    );
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        calendarUnionIntervalCount += calendarUnionCount;
                    }
                }
                mergedEnd = outIntervals.size();
                if (pendingSegStart < pendingSegEnd) {
                    mergedEnd = foldPendingPreIntersectedSegments(
                            outIntervals,
                            outStart,
                            mergedEnd,
                            false,
                            !hasDurationWithExchange,
                            false
                    );
                    assert mergedEnd >= outStart;
                }
                if (hasDurationWithExchange && !applyDurationToAllIntervals(outIntervals, outStart, maxExpandedLeaves)) {
                    return;
                }
            }
        }

        // Sort and merge the intervals, then check the final count, as the parser does. Without the
        // tick calendar filter, the intervals before mergedEnd are still the output of the last merge
        // of a range (or pre-merged static run), so the union sorts only the ones after them.
        if (outIntervals.size() > outStart + 2) {
            final int finalMergedEnd;
            if (hasDurationWithExchange && !(hasCalendarMergedPrefix && canApplyCalendarDurationEarly)) {
                finalMergedEnd = outStart;
            } else if (exchangeSchedule == null) {
                finalMergedEnd = mergedEnd;
            } else if ((hasPreIntersectedStatic || hasCalendarMergedPrefix) && mergedEnd > outStart && outIntervals.size() > mergedEnd) {
                finalMergedEnd = mergedEnd;
            } else {
                finalMergedEnd = outIntervals.size();
                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                    assert exchangeSchedule.size() == 0 || isSortedAndDisjoint(outIntervals, outStart);
                }
            }
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                countUnsortedMerge(outIntervals, finalMergedEnd);
            }
            final int finalUnionCount = unionAndCheckLimit(outIntervals, outStart, finalMergedEnd, "Bracket expansion");
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                finalUnionIntervalCount += finalUnionCount;
            }
        }
    }

    /**
     * Returns the cumulative number of intervals sorted, merged, moved, or compared by the
     * pre-intersection union in {@link IntervalUtils#applyTickCalendarFilter} and any pre-duration
     * merge of pre-intersected static and dynamic intervals over all evaluations of this expression.
     * Only evaluations inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) count
     * them.
     */
    @TestOnly
    public long getCalendarUnionIntervalCountForTesting() {
        return calendarUnionIntervalCount;
    }

    /**
     * Returns the number of folded duration steps in the IR (1 for a single folded fixed-length
     * run, or 0 when the expression has no duration or no IR).
     */
    @TestOnly
    public int getDurationStepCountForTesting() {
        return durationStepCount;
    }

    /**
     * Returns the number of IR elements: one per SINGLE_VAR, RANGE and STATIC entry.
     */
    @TestOnly
    public int getElementCount() {
        return isProbeOnly ? 0 : elemCount;
    }

    public String getExpression() {
        return expression;
    }

    /**
     * Returns the cumulative number of intervals sorted, merged, moved, or compared by the final
     * union in {@link #evaluate(LongList)} over all evaluations of this expression. Only
     * evaluations inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) count them.
     */
    @TestOnly
    public long getFinalUnionIntervalCountForTesting() {
        return finalUnionIntervalCount;
    }

    /**
     * Returns the interval count that a lean JIT filter should check on normal (non-DST-fall-back)
     * executions, in {@code [1, maxIntervalCount]}, or {@code maxIntervalCount} when no lean filter
     * helps.
     * <p>
     * Expressions whose normal-day count is already {@code maxIntervalCount} and that never collapse
     * to one interval return {@code maxIntervalCount}, skipping lean JIT compilation and avoiding
     * dead native functions. Expressions whose {@code maxIntervalCount} grows above their normal-day
     * count under DST repeat bounds return their normal-day count {@code k} (at most
     * {@code getNormalIntervalCount()}), so the lean filter checks {@code k} ranges on normal days
     * while the full filter handles clock-change splits.
     */
    public int getLeanIntervalCount(int maxIntervalCount) {
        if (maxIntervalCount <= 1 || ir == null || isParseFirst || isProbeOnly || exchangeSchedule != null) {
            return maxIntervalCount;
        }
        final boolean isContiguousRange = timeOverrideCount == 0
                && durationWordCount == 0
                && dayFilterMask == 0
                && tzRules == null;
        int dayVarCount = 0;
        int pointVarCount = 0;
        int rangeCount = 0;
        boolean hasFixedDayBase = false;
        boolean hasNowBase = false;
        boolean hasVariableOffset = false;
        LongList staticIntervals = null;
        int pos = elemOff;
        for (int i = 0; i < elemCount; i++) {
            final long word = ir.getQuick(pos);
            final long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                if (DateVariableExpr.isDayLevel(word)) {
                    dayVarCount++;
                } else {
                    pointVarCount++;
                }
                if (((word >>> DateVariableExpr.VAR_SHIFT) & 0x3) == DateVariableExpr.VAR_NOW) {
                    hasNowBase = true;
                } else {
                    hasFixedDayBase = true;
                }
                if (!isFixedOffsetExpr(word)) {
                    hasVariableOffset = true;
                }
                pos++;
            } else if (tag == TAG_STATIC) {
                if (staticIntervals == null) {
                    staticIntervals = new LongList();
                }
                staticIntervals.add(ir.getQuick(pos + 1), ir.getQuick(pos + 2));
                pos += 3;
            } else {
                if (!isContiguousRange || (word & RANGE_BD_BIT) != 0) {
                    return maxIntervalCount;
                }
                final long endWord = ir.getQuick(pos + 1);
                rangeCount++;
                final boolean isStartNow = ((word >>> DateVariableExpr.VAR_SHIFT) & 0x3) == DateVariableExpr.VAR_NOW;
                final boolean isEndNow = ((endWord >>> DateVariableExpr.VAR_SHIFT) & 0x3) == DateVariableExpr.VAR_NOW;
                if (isStartNow || isEndNow) {
                    hasNowBase = true;
                }
                if (!isStartNow || !isEndNow) {
                    hasFixedDayBase = true;
                }
                if (!isFixedOffsetExpr(word) || !isFixedOffsetExpr(endWord)) {
                    hasVariableOffset = true;
                }
                pos += 2;
            }
        }
        final int perDayCount = Math.max(1, timeOverrideCount);
        final long dynamicUpper = (long) dayVarCount * perDayCount + pointVarCount + rangeCount;
        if (staticIntervals != null) {
            final int emptyCount = compactAndUnionStaticIntervals(staticIntervals);
            final long totalNormal = dynamicUpper + staticIntervals.size() / 2 + emptyCount;
            if (totalNormal < maxIntervalCount) {
                return (int) Math.max(1L, totalNormal);
            }
            return hasBridgeableStaticIntervals(staticIntervals, emptyCount, dayVarCount + pointVarCount, rangeCount)
                    ? 1
                    : maxIntervalCount;
        }
        // Fast path: a single dynamic element with at most one time slot only exceeds one interval
        // when a DST fall-back splits it, so normal executions yield at most one interval.
        final int dynamicCount = dayVarCount + pointVarCount + rangeCount;
        if (dynamicCount <= 1 && (dayVarCount == 0 || timeOverrideCount <= 1)) {
            return 1;
        }
        // Partial weekday filters, variable offsets/durations, and mixed $now/day anchors:
        // when DST repeat bounds inflate maxIntervalCount above dynamicUpper, cut at dynamicUpper so
        // active weekdays and typical hours stay on the lean filter instead of running padded checks.
        final boolean isPartialDayFilter = dayFilterMask != 0 && dayFilterMask != HDR_DAY_MASK;
        if (isPartialDayFilter || hasVariableOffset || (hasFixedDayBase && hasNowBase) || hasVariableLengthDuration) {
            return dynamicUpper < maxIntervalCount ? (int) dynamicUpper : 1;
        }
        final int refCount = countReferenceIntervals();
        if (refCount < 0) {
            return dynamicUpper < maxIntervalCount ? (int) dynamicUpper : 1;
        }
        return (int) Math.min(Math.min(dynamicUpper, refCount), maxIntervalCount);
    }

    /**
     * Returns an upper bound on the number of intervals {@link #evaluate} yields for any "now", or
     * -1 when this method knows no bound or the bound exceeds {@code cap}. The JIT filter compiles a
     * fixed number of range checks for the expression and fills them on every execution, so the
     * bound has to hold for every clock value, not only for the current one: '$today#workday' yields
     * one interval on a weekday and none at a weekend.
     * <p>
     * An expression without IR, or one that {@link #evaluate} parses first, see
     * {@link #HDR_PARSE_FIRST_BIT}, gets no bound. Otherwise the bound is the sum of the element
     * bounds, where the STATIC entries count together.
     * The final merge joins the intervals that overlap or touch, so it yields no more intervals than
     * the STATIC bound below plus the intervals that the date variable elements emit.
     * <ul>
     *     <li>STATIC: the runs of overlapping or adjacent intervals that the STATIC entries form,
     *     plus one for each empty interval (lo &gt; hi, as a zero duration yields), which the merge
     *     may keep apart from a run. The compiler stores the STATIC entries after the day filter and
     *     the timezone conversion: one per bracket leaf, day or list value, or one per interval of
     *     their union once they exceed the interval cap, so '[$today, 2024-01-[01..20]]' holds twenty
     *     in one run. {@link #evaluate} emits them as stored, so this method counts their runs as
     *     they are.</li>
     *     <li>SINGLE_VAR: the time override count, or 1 without time overrides.
     *     {@link #emitSingleVar} emits one interval per time override for a day-aligned value, and
     *     one interval otherwise. The day filter only drops intervals. A numeric offset maps each
     *     interval to one, and so does a named timezone whose clocks never went back. Where the
     *     clocks go back, {@link IntervalUtils#localIntervalsToUtc} turns an interval into one more
     *     for each of its ends, its start or the instant right after it, that falls strictly inside
     *     the local times that the clocks repeat, see {@link TimeZoneRules#isRepeatedTimeOfDay}.
     *     A day-aligned value starts at a local midnight, so its time slots, and the whole day with a
     *     duration, start and end at the same times of day on every date, and each counts one, plus
     *     one for each end at a time of day that its timezone (per-slot if present, otherwise global)
     *     ever repeats, capped at two when both ends repeat but the duration has no variable-length
     *     month or year unit and its length stays within {@link TimeZoneRules#getMinRepeatGap} (so
     *     both ends cannot fall inside two different clock changes); a numeric offset always counts
     *     one. A duration of more than a year counts three in a repeating zone: its end can overflow
     *     on some date, which puts it at another time of day there. A whole day starts at local
     *     midnight and ends right before the next one, so it counts one where the zone never repeats
     *     midnight (a repeated hour that starts or ends at midnight, or holds no midnight, leaves
     *     the days whole), two where a clock change repeats midnight (such as a fall-back across
     *     midnight or a full-day fall-back), or three where two such clock changes can lie within a
     *     day of each other, see {@link TimeZoneRules#getMinRepeatGap}. A fixed-day variable shifted
     *     by a sub-day unit ({@code $today + 9h}) lands at a constant local time of day on every
     *     date and uses the same endpoint repeat check via {@link #countIntervals}. {@code $now}
     *     yields one interval, whatever the time overrides, which can start and end at any time of
     *     day, so it counts two, one more for its ends inside the local times that one clock change
     *     repeats, or three where it can reach those that two clock changes repeat, see
     *     {@link TimeZoneRules#getMinRepeatGap}, or where its duration holds months or years, which
     *     vary in length.</li>
     *     <li>RANGE: 1 when the range is contiguous, that is, it has no business-day walk, and the
     *     expression has no time override, duration, day filter or named timezone (a numeric offset
     *     is fine). {@link #emitRange} then emits no interval (bounds reversed by an offset), one
     *     interval, or a run of adjacent whole days, which the final merge joins into one. Any other range yields a count that follows
     *     the length of the range, the weekends in it or the clock changes of the zone, and gets no
     *     bound.</li>
     * </ul>
     * An exchange calendar splits intervals into sessions, so it gets no bound.
     */
    public int getMaxIntervalCount(int cap) {
        return getMaxIntervalCount(cap, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    public int getMaxIntervalCount(int cap, SqlExecutionCircuitBreaker circuitBreaker) {
        return countBoundIntervals(cap, true, circuitBreaker);
    }

    /**
     * Returns the number of intervals stored in {@code preMergedStatic} (or across materialized
     * {@code staticSegments}), or {@code -1} when this expression has no materialized static list.
     */
    @TestOnly
    public int getPreMergedStaticIntervalCountForTesting() {
        if (preMergedStatic != null) {
            return preMergedStatic.size() / 2;
        }
        if (staticSegments != null) {
            int total = 0;
            boolean hasMaterialized = false;
            for (int i = 0, n = staticSegments.size(); i < n; i++) {
                final LongList intervals = staticSegments.getQuick(i).intervals;
                if (intervals != null) {
                    hasMaterialized = true;
                    total += intervals.size() / 2;
                }
            }
            return hasMaterialized ? total : -1;
        }
        return -1;
    }

    /**
     * Returns whether this expression precomputed a fixed tick delta for {@code applyDuration()}.
     */
    @TestOnly
    public boolean hasFixedDurationDeltaForTesting() {
        return hasFixedDurationDelta;
    }

    /**
     * Returns whether this expression pre-intersected its static run against {@code exchangeSchedule}
     * at compile time so {@link #evaluate} intersects only dynamic intervals.
     */
    @TestOnly
    public boolean hasPreIntersectedStaticForTesting() {
        return hasPreIntersectedStatic;
    }

    /**
     * Returns an upper bound on the number of intervals {@link #evaluate} yields on a normal
     * (non-DST-fall-back) execution, or -1 when this method knows no bound or the bound exceeds
     * {@code cap}. This counts the same bounded elements as {@link #getMaxIntervalCount(int)}
     * without timezone repeat multipliers, so the JIT filter can gate the IN list threshold on the
     * normal-day interval count while compiling the full worst-case bound alongside a lean filter.
     */
    public int getNormalIntervalCount(int cap) {
        return countBoundIntervals(cap, false, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    /**
     * Returns the number of intervals that the days of date ranges sorted for their merges, as a day
     * with more than one interval does, and that the merges sorted, merged, moved or compared to find
     * where the new ones land, over all evaluations of this expression. Only evaluations inside
     * JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) count them.
     */
    @TestOnly
    public long getRangeMergeIntervalCountForTesting() {
        return rangeMergeIntervalCount;
    }

    /**
     * Returns the DST transition cache array assigned to time override slot {@code slotIndex},
     * or {@code null} when this expression has no per-slot zones or the slot needs no DST cache.
     */
    @TestOnly
    public @Nullable long[] getSlotNextDstCacheForTesting(int slotIndex) {
        return slotNextDstCaches != null ? slotNextDstCaches.getQuick(slotIndex) : null;
    }

    @Override
    public int getType() {
        return ColumnType.UNDEFINED;
    }

    /**
     * Returns the number of merges after the days of date ranges, and of final unions, whose new
     * intervals were out of order, which their sort then had to reorder, over all evaluations of
     * this expression. Only evaluations inside JUnit/Surefire
     * ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) count them.
     */
    @TestOnly
    public long getUnsortedMergeCountForTesting() {
        return unsortedMergeCount;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
        now = executionContext.getNow(timestampDriver.getTimestampType());
        circuitBreaker = executionContext.getCircuitBreaker();
        isLenient = IntervalUtils.isTickEvaluationLenient(executionContext);
        if (isLenient) {
            checks = 0;
        } else {
            // a read checks the expression of an EXPIRE ROWS policy the way the statement that set
            // the policy did, see validate()
            final boolean checkRangeOrder = !isExpiryPolicy && IntervalUtils.isTickRangeOrderChecked(executionContext);
            checks = (checkRangeOrder ? IntervalUtils.TICK_CHECK_ALL : IntervalUtils.TICK_CHECK_INTERVAL_LIMIT)
                    | IntervalUtils.tickWalRecoverableRangeOrderFlag(executionContext);
        }
    }

    @Override
    public boolean isNonDeterministic() {
        return true;
    }

    /**
     * Returns whether {@link #evaluate} parses the expression, as it does for one without IR,
     * probe-only IR, or {@link #HDR_PARSE_FIRST_BIT}, rather than evaluating the IR directly. The
     * parse produces the intervals that an IR would, so only tests tell the forms apart this way.
     */
    public boolean isParsedOnEvaluation() {
        return ir == null || isParseFirst || isProbeOnly;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    /**
     * Marks the expression as part of the EXPIRE ROWS policy of a table, see
     * {@link ExpiryPolicyFunction}. A read of the table checks the expression only the way
     * {@link #validate} checked it when the policy was set: whether a range starts after it ends
     * depends on the time of the read. Such a range adds no interval, so that IN expires no row and
     * NOT IN every row, as where the evaluation is lenient, see
     * {@link IntervalUtils#isTickEvaluationLenient}.
     */
    @Override
    public void setExpiryPolicy(boolean isExpiryPolicy) {
        this.isExpiryPolicy = isExpiryPolicy;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("tick('").val(expression).val("')");
    }

    /**
     * Checks the expression as {@link #validate(long)} does, against the current clock of
     * {@code executionContext} (falling back to the configuration clock when {@code executionContext}
     * is null).
     */
    public void validate(@Nullable SqlExecutionContext executionContext) throws SqlException {
        final LongList scratch = IntervalUtils.acquireCompileTmp();
        try {
            validate(executionContext, scratch);
        } finally {
            IntervalUtils.releaseCompileTmp(scratch);
        }
    }

    /**
     * Checks the expression as {@link #validate(long, LongList)} does, against the current clock of
     * {@code executionContext} (falling back to the configuration clock when {@code executionContext}
     * is null), and appends the resulting intervals to {@code outIntervals}.
     */
    public void validate(@Nullable SqlExecutionContext executionContext, LongList outIntervals) throws SqlException {
        final SqlExecutionCircuitBreaker previous = this.circuitBreaker;
        this.circuitBreaker = executionContext != null
                ? executionContext.getCircuitBreaker()
                : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        try {
            validate0(validationNow(executionContext), outIntervals);
        } finally {
            this.circuitBreaker = previous;
        }
    }

    /**
     * Checks the expression as its SQL compiles, against the given "now": an expression that does
     * not parse, and one with more intervals than the limit, fail with the error that evaluating
     * it would raise. A range that starts after it ends does not fail here, because whether it
     * does depends on the "now" the query runs at, which a prepared statement does not know yet.
     * <p>
     * SQL that the engine runs on its own evaluates without the limit, so this is what keeps an
     * expression with too many intervals out of a WAL UPDATE: the client sees the error before
     * the UPDATE is acknowledged.
     */
    public void validate(long now) throws SqlException {
        final LongList scratch = IntervalUtils.acquireCompileTmp();
        try {
            validate(now, scratch);
        } finally {
            IntervalUtils.releaseCompileTmp(scratch);
        }
    }

    /**
     * Checks the expression as {@link #validate(long)} does, and appends the intervals that it
     * evaluates to at the given "now" to outIntervals.
     */
    public void validate(long now, LongList outIntervals) throws SqlException {
        this.circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        validate0(now, outIntervals);
    }

    private static boolean isSortedAndDisjoint(LongList out, int startIndex) {
        for (int i = startIndex, n = out.size(); i < n; i += 2) {
            final long lo = out.getQuick(i);
            final long hi = out.getQuick(i + 1);
            if (lo > hi) {
                return false;
            }
            if (i > startIndex) {
                final long prevHi = out.getQuick(i - 1);
                if (prevHi == Long.MAX_VALUE || lo <= prevHi + 1) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean accountSkippedDayFilterDays(
            long firstSkippedDay,
            int firstSkippedDow,
            int skippedDays,
            boolean isBusinessDay,
            long activeDayWorkUnits,
            int maxIntervals,
            long maxDropped,
            int maxExpandedLeaves,
            long dayTicks,
            LongList out,
            int outStart,
            @Nullable IntervalUtils.MergeRange dropTarget
    ) {
        assert skippedDays >= 1 && skippedDays <= 6;
        final int droppedDays;
        final long skippedWorkUnits;
        if (isBusinessDay) {
            droppedDays = Integer.bitCount(
                    IntervalUtils.createDayRangeMask(firstSkippedDow, skippedDays) & IntervalUtils.DAY_FILTER_WORKDAY
            );
            skippedWorkUnits = (skippedDays - droppedDays) + (long) droppedDays * activeDayWorkUnits;
        } else {
            droppedDays = skippedDays;
            skippedWorkUnits = (long) skippedDays * activeDayWorkUnits;
        }

        final long upperNewDrops = dayDropMode == DAY_DROP_DISJOINT
                ? (long) droppedDays * dayDropUnionedCount
                : 1L;
        if (skippedWorkUnits <= (long) maxExpandedLeaves - evaluatedWorkUnits
                && (dropTarget == null || dropTarget.monotoneDroppedCount() + upperNewDrops <= maxDropped)) {
            final boolean charged = chargeWorkUnits(skippedWorkUnits, maxExpandedLeaves, out, outStart);
            assert charged;
            if (dropTarget != null && droppedDays > 0) {
                if (dayDropMode == DAY_DROP_DISJOINT) {
                    long firstDropped = firstSkippedDay;
                    long lastDropped = firstSkippedDay + (skippedDays - 1L) * dayTicks;
                    if (isBusinessDay) {
                        int d = firstSkippedDow;
                        while (d >= 5) {
                            firstDropped += dayTicks;
                            d = d == 6 ? 0 : d + 1;
                        }
                        int ld = (firstSkippedDow + skippedDays - 1) % 7;
                        while (ld >= 5) {
                            lastDropped -= dayTicks;
                            ld--;
                        }
                    }
                    dropTarget.addMonotoneDisjointDrops(
                            firstDropped + dayDropFirstLo,
                            lastDropped + dayDropLastLo,
                            lastDropped + dayDropLastHi,
                            (long) droppedDays * dayDropUnionedCount
                    );
                } else {
                    assert !isBusinessDay;
                    final long lastSkipped = firstSkippedDay + (skippedDays - 1L) * dayTicks;
                    dropTarget.addDropped(firstSkippedDay + dayDropFirstLo, lastSkipped + dayDropLastHi);
                }
                dropTarget.hasUncheckedDrops = false;
            }
            return true;
        }

        // Either maxExpandedLeaves or maxDropped may trip inside these <= 6 days: step one day at
        // a time so chargeWorkUnits() vs checkDroppedLimit() precedence matches emitRangeUntilMerge().
        long day = firstSkippedDay;
        int dow = firstSkippedDow;
        for (int i = 0; i < skippedDays; i++) {
            final boolean isSkippedWeekend = isBusinessDay && dow >= 5;
            if (!chargeWorkUnits(isSkippedWeekend ? 1L : activeDayWorkUnits, maxExpandedLeaves, out, outStart)) {
                return false;
            }
            if (!isSkippedWeekend && dropTarget != null) {
                if (dayDropMode == DAY_DROP_DISJOINT) {
                    dropTarget.addMonotoneDisjointDrops(
                            day + dayDropFirstLo,
                            day + dayDropLastLo,
                            day + dayDropLastHi,
                            dayDropUnionedCount
                    );
                } else {
                    dropTarget.addDropped(day + dayDropFirstLo, day + dayDropLastHi);
                }
                if (dropTarget.hasUncheckedDrops) {
                    final long exceededLimit = dropTarget.checkDroppedLimit(configuration, checks, maxIntervals, false);
                    if (exceededLimit >= 0) {
                        out.setPos(outStart);
                        throw tickEvaluationException(position)
                                .put("Date range expansion produces too many intervals (max ").put(exceededLimit).put(')');
                    }
                }
            }
            day += dayTicks;
            dow = dow == 6 ? 0 : dow + 1;
        }
        return true;
    }

    private @Nullable IntervalUtils.MergeRange acquireRangeDropTarget(
            boolean isLimitChecked,
            boolean isClipped,
            boolean isEffectiveDayFilter,
            boolean hasEffectiveTz,
            boolean isSafeFixedOffset,
            boolean isStrideEligible
    ) {
        if (!isLimitChecked) {
            return null;
        }
        if (!isClipped && !isEffectiveDayFilter && !hasPerSlotZones && (!hasEffectiveTz || isSafeFixedOffset)) {
            return null;
        }
        final boolean isMonotone = !hasPerSlotZones && (
                timeOverrideCount <= 1
                        || (!isClipped
                        && (hasNonDecreasingTimeOffsets || isStrideEligible)
                        && (durationWordCount == 0
                        || hasDurationWithExchange
                        || (hasFixedDurationDelta && fixedDurationDelta >= 0L)))
        );
        return isMonotone ? IntervalUtils.acquireMonotoneMergeRange() : IntervalUtils.acquireMergeRange();
    }

    private long addFixedPeriodExact(long base, char unit, int value) {
        if (unit == 0 || value == 0) {
            return base;
        }
        final char normalizedUnit = unit == 'D' ? 'd' : unit;
        final long unitSize = timestampDriver.add(0, normalizedUnit, 1);
        final long delta = unitSize == 0
                ? timestampDriver.add(0, normalizedUnit, value)
                : Math.multiplyExact((long) value, unitSize);
        return Math.addExact(base, delta);
    }

    private long applyDuration(long timestamp) {
        return applyDuration(timestamp, circuitBreaker);
    }

    private long applyDuration(long timestamp, SqlExecutionCircuitBreaker cb) {
        if (hasFixedDurationDelta) {
            if (timestamp < fixedDurationMinTimestamp || timestamp > fixedDurationMaxTimestamp) {
                return Numbers.LONG_NULL;
            }
            return timestamp + fixedDurationDelta;
        }
        return applyFoldedDuration(timestampDriver, ir, durationOff, durationOff + durationWordCount, timestamp, cb);
    }

    private void applyDayFilter(LongList out, int startIndex, @Nullable IntervalUtils.MergeRange dropTarget) {
        final int originalSize = out.size();
        int writeIdx = startIndex;
        for (int readIdx = startIndex; readIdx < originalSize; readIdx += 2) {
            final long lo = out.getQuick(readIdx);
            final long hi = out.getQuick(readIdx + 1);
            final int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1;
            if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                if (writeIdx != readIdx) {
                    out.setQuick(writeIdx, lo);
                    out.setQuick(writeIdx + 1, hi);
                }
                writeIdx += 2;
            } else if (dropTarget != null) {
                dropTarget.addDropped(lo, hi);
            }
        }
        out.setPos(writeIdx);
    }

    private boolean applyDurationToAllIntervals(LongList out, int startIndex, int maxExpandedLeaves) {
        final int intervalCount = (out.size() - startIndex) / 2;
        if (durationStepCount > 1 && intervalCount > 0
                && !chargeWorkUnits((long) intervalCount * (durationStepCount - 1), maxExpandedLeaves, out, startIndex)) {
            return false;
        }
        for (int i = startIndex + 1; i < out.size(); i += 2) {
            long hi = out.getQuick(i);
            long extendedHi = applyDuration(hi);
            if (extendedHi == Numbers.LONG_NULL) {
                return failTimestampOverflow(out, startIndex);
            }
            out.setQuick(i, extendedHi);
        }
        return true;
    }

    /**
     * Runs the day filter, in local time, and the timezone steps on the intervals from
     * {@code startIndex} on, which belong to one element, or one day of a range.
     * IntervalUtils.compileTickExpr() runs both on the static intervals once and stores the result
     * for every "now", so neither may read "now".
     */
    private void applyElementSteps(LongList out, int startIndex) {
        applyElementSteps(out, startIndex, null);
    }

    private void applyElementSteps(LongList out, int startIndex, @Nullable IntervalUtils.MergeRange dropTarget) {
        if (!hasElementSteps) {
            return;
        }
        if (dayFilterMask != 0 && dayFilterMask != DAY_FILTER_ALL_DAYS) {
            assert exchangeSchedule == null;
            applyDayFilter(out, startIndex, dropTarget);
        }
        applyTimezone(fixedTzOffset, isDropEmptyOnFixedTz, tzRules, out, startIndex, nextDstCache, dropTarget);
    }

    private long applyFixedDurationExact(long timestamp) {
        if (hasFixedDurationDelta) {
            if (timestamp < fixedDurationMinTimestamp || timestamp > fixedDurationMaxTimestamp) {
                throw new ArithmeticException("long overflow");
            }
            return timestamp + fixedDurationDelta;
        }
        long result = timestamp;
        for (int i = durationOff, lim = durationOff + durationWordCount; i < lim; ) {
            final long entry = ir.getQuick(i);
            if (entry < 0L) {
                assert entry == TAG_FIXED_RUN;
                final long runMin = ir.getQuick(i + 1);
                final long runMax = ir.getQuick(i + 2);
                final long runDelta = ir.getQuick(i + 3);
                if (result < runMin || result > runMax) {
                    throw new ArithmeticException("long overflow");
                }
                result += runDelta;
                i += 4;
            } else {
                final char unit = (char) ((entry >>> 32) & 0xFFFF);
                final int value = (int) entry;
                result = addFixedPeriodExact(result, unit, value);
                i++;
            }
        }
        return result;
    }

    private void appendStaticSegment(LongList out, StaticSegment seg) {
        if (seg.intervals != null) {
            assert seg.intervals.size() > 0;
            out.add(seg.intervals);
        } else {
            for (int p = seg.irOff, end = seg.irOff + seg.irCount * 3; p < end; p += 3) {
                out.add(ir.getQuick(p + 1), ir.getQuick(p + 2));
            }
        }
    }

    private StaticSegment buildStaticSegment(
            int runStart,
            int runCount,
            boolean isSortedDisjoint,
            boolean isCalendarPreIntersectEnabled,
            int preIntersectBudget,
            LongList scratch
    ) {
        final int runEnd = runStart + runCount * 3;
        if (isSortedDisjoint && !isCalendarPreIntersectEnabled) {
            return new StaticSegment(
                    runStart,
                    runCount,
                    false,
                    null,
                    runCount,
                    ir.getQuick(runStart + 1),
                    ir.getQuick(runEnd - 1)
            );
        }
        scratch.clear();
        for (int p = runStart; p < runEnd; p += 3) {
            scratch.add(ir.getQuick(p + 1), ir.getQuick(p + 2));
        }
        if (!isSortedDisjoint) {
            IntervalUtils.unionBracketExpandedIntervals(scratch, 0);
        }
        final int rawMergedCount = scratch.size() / 2;
        final long rawMinLo = scratch.getQuick(0);
        final long rawMaxHi = scratch.getQuick(scratch.size() - 1);
        final int preIntersectStatus = isCalendarPreIntersectEnabled
                ? IntervalUtils.tryPreIntersectTickCalendar(
                timestampDriver,
                exchangeSchedule,
                scratch,
                preIntersectBudget
        )
                : IntervalUtils.PRE_INTERSECT_SKIPPED;
        final boolean isPreIntersected;
        final LongList intervals;
        if (preIntersectStatus == IntervalUtils.PRE_INTERSECT_OK) {
            isPreIntersected = true;
            if (scratch.size() == 0) {
                intervals = EMPTY_INTERVALS;
            } else {
                intervals = new LongList(scratch.size());
                intervals.add(scratch);
            }
        } else {
            isPreIntersected = false;
            if (isSortedDisjoint) {
                intervals = null;
            } else {
                if (preIntersectStatus == IntervalUtils.PRE_INTERSECT_OVERFLOW) {
                    scratch.clear();
                    for (int p = runStart; p < runEnd; p += 3) {
                        scratch.add(ir.getQuick(p + 1), ir.getQuick(p + 2));
                    }
                    IntervalUtils.unionBracketExpandedIntervals(scratch, 0);
                }
                intervals = new LongList(scratch.size());
                intervals.add(scratch);
            }
        }
        scratch.clear();
        return new StaticSegment(runStart, runCount, isPreIntersected, intervals, rawMergedCount, rawMinLo, rawMaxHi);
    }

    private ObjList<StaticSegment> buildStaticSegments(
            int qualifyingStaticRuns,
            LongList scratch,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final boolean hasCalendar = exchangeSchedule != null && exchangeSchedule.size() > 0;
        int remainingPreIntersectBudget = hasCalendar ? configuration.getSqlIntervalMaxIntervalsAfterMerge() : 0;
        int remainingPreIntersectSegments = hasCalendar ? MAX_PRE_INTERSECT_SEGMENTS : 0;
        final ObjList<StaticSegment> segments = new ObjList<>(qualifyingStaticRuns);
        int p = elemOff;
        int runStart = -1;
        int runCount = 0;
        boolean hasRunEmpty = false;
        boolean isRunSortedDisjoint = true;
        long prevHi = Long.MIN_VALUE;
        for (int i = 0; i <= elemCount; i++) {
            if (i < elemCount && ((i + 1) & IntervalUtils.CIRCUIT_BREAKER_PART_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long tag = i < elemCount ? (ir.getQuick(p) & TAG_MASK) : -1L;
            if (tag == TAG_STATIC) {
                if (runStart < 0) {
                    runStart = p;
                    runCount = 0;
                    hasRunEmpty = false;
                    isRunSortedDisjoint = true;
                    prevHi = Long.MIN_VALUE;
                }
                final long lo = ir.getQuick(p + 1);
                final long hi = ir.getQuick(p + 2);
                if (lo > hi) {
                    hasRunEmpty = true;
                    isRunSortedDisjoint = false;
                } else if (runCount > 0 && (prevHi == Long.MAX_VALUE || lo <= prevHi + 1)) {
                    isRunSortedDisjoint = false;
                }
                prevHi = hi;
                runCount++;
                p += 3;
            } else {
                if (runStart >= 0) {
                    if (runCount > 1 && !hasRunEmpty) {
                        final StaticSegment seg = buildStaticSegment(
                                runStart,
                                runCount,
                                isRunSortedDisjoint,
                                hasCalendar && remainingPreIntersectSegments > 0,
                                remainingPreIntersectBudget,
                                scratch
                        );
                        segments.add(seg);
                        if (seg.isPreIntersected) {
                            remainingPreIntersectSegments--;
                            remainingPreIntersectBudget -= seg.intervals.size() / 2;
                        }
                    }
                    runStart = -1;
                }
                if (i < elemCount) {
                    p += tag == TAG_SINGLE_VAR ? 1 : 2;
                }
            }
        }
        assert segments.size() == qualifyingStaticRuns;
        return segments;
    }

    private boolean chargeWorkUnits(long workUnits, int maxExpandedLeaves, LongList out, int outStart) {
        assert workUnits > 0;
        if (workUnits > (long) maxExpandedLeaves - evaluatedWorkUnits) {
            out.setPos(outStart);
            if (isLenient) {
                return false;
            }
            throw tickEvaluationException(position)
                    .put(IntervalUtils.MAX_EXPANDED_LEAVES_ERROR_PREFIX)
                    .put(" (max ").put(maxExpandedLeaves).put(')');
        }
        final int prevWorkUnits = evaluatedWorkUnits;
        evaluatedWorkUnits = prevWorkUnits + (int) workUnits;
        if ((prevWorkUnits >>> 10) != (evaluatedWorkUnits >>> 10)) {
            try {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            } catch (CairoException e) {
                out.setPos(outStart);
                throw e;
            }
        }
        return true;
    }

    private void checkIntervalLimit(LongList out, int outStart, String expansion) {
        final int maxIntervals = configuration.getSqlIntervalMaxIntervalsAfterMerge();
        if ((checks & IntervalUtils.TICK_CHECK_INTERVAL_LIMIT) != 0 && (out.size() - outStart) / 2 > maxIntervals) {
            out.setPos(outStart);
            throw tickEvaluationException(position)
                    .put(expansion).put(" produces too many intervals (max ").put(maxIntervals).put(')');
        }
    }

    private boolean computeProbeBounds(long now, Interval out, SqlExecutionCircuitBreaker cb) {
        if (ir == null) {
            return false;
        }
        final long perCallWork = durationWordCount > 0 ? Math.max(1, durationStepCount) : 1L;
        final long spanCalls = (durationWordCount > 0 && isProbeOnly) ? 2L : 1L;
        final long dayWork = (long) Math.max(1, timeOverrideCount) * spanCalls * perCallWork;
        final long pointWork = perCallWork;
        long remainingWork = maxExpandedLeaves();
        long dynLo = Long.MAX_VALUE;
        long dynHi = Long.MIN_VALUE;
        long staticLo = Long.MAX_VALUE;
        long staticHi = Long.MIN_VALUE;
        int pos = elemOff;
        for (int i = 0; i < elemCount; i++) {
            if ((i & 0x3FF) == 0 && i > 0) {
                cb.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long word = ir.getQuick(pos);
            final long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                final boolean isDay = DateVariableExpr.isDayLevel(word);
                final long elemWork = isDay ? dayWork : pointWork;
                if (elemWork > remainingWork) {
                    return false;
                }
                remainingWork -= elemWork;
                final long ts = DateExpressionEvaluator.evaluateEncoded(timestampDriver, word, now);
                if (ts == Numbers.LONG_NULL) {
                    return false;
                }
                final boolean ok = isDay
                        ? expandDayProbeBounds(ts, out, cb)
                        : expandSpanProbeBounds(ts, ts, out, cb);
                if (!ok) {
                    return false;
                }
                dynLo = Math.min(dynLo, out.getLo());
                dynHi = Math.max(dynHi, out.getHi());
                pos++;
            } else if (tag == TAG_STATIC) {
                final long sLo = ir.getQuick(pos + 1);
                final long sHi = ir.getQuick(pos + 2);
                if (sLo <= sHi) {
                    staticLo = Math.min(staticLo, sLo);
                    staticHi = Math.max(staticHi, sHi);
                }
                pos += 3;
            } else {
                final long endWord = ir.getQuick(pos + 1);
                final boolean isStartDay = DateVariableExpr.isDayLevel(word);
                final boolean isEndDay = DateVariableExpr.isDayLevel(endWord);
                final long start = DateExpressionEvaluator.evaluateEncoded(timestampDriver, word, now);
                final long end = DateExpressionEvaluator.evaluateEncoded(timestampDriver, endWord, now);
                if (start == Numbers.LONG_NULL || end == Numbers.LONG_NULL) {
                    return false;
                }
                if (!isStartDay && !isEndDay) {
                    final long spanWork = start == end ? pointWork : spanCalls * perCallWork;
                    if (spanWork > remainingWork) {
                        return false;
                    }
                    remainingWork -= spanWork;
                    if (!expandSpanProbeBounds(Math.min(start, end), Math.max(start, end), out, cb)) {
                        return false;
                    }
                    dynLo = Math.min(dynLo, out.getLo());
                    dynHi = Math.max(dynHi, out.getHi());
                } else {
                    final long startDay = isStartDay ? start : DateExpressionEvaluator.safeStartOfDay(timestampDriver, start, 0);
                    final long endDay = isEndDay ? end : DateExpressionEvaluator.safeStartOfDay(timestampDriver, end, 0);
                    if (dayWork > remainingWork) {
                        return false;
                    }
                    remainingWork -= dayWork;
                    if (!expandDayProbeBounds(startDay, out, cb)) {
                        return false;
                    }
                    dynLo = Math.min(dynLo, out.getLo());
                    dynHi = Math.max(dynHi, out.getHi());
                    if (endDay != startDay) {
                        if (dayWork > remainingWork) {
                            return false;
                        }
                        remainingWork -= dayWork;
                        if (!expandDayProbeBounds(endDay, out, cb)) {
                            return false;
                        }
                        dynLo = Math.min(dynLo, out.getLo());
                        dynHi = Math.max(dynHi, out.getHi());
                    }
                }
                pos += 2;
            }
        }
        // Static entries in IR are already in UTC and do not shift with now; apply timezone
        // adjustments and day/calendar lookahead only to the dynamic elements.
        if (dynLo <= dynHi) {
            if (isProbeOnly) {
                // Probe-only IR leaves per-slot and ISO time-override offsets unparsed, so widen
                // symmetrically by 24h plus any global numeric offset to cover both inherited and
                // overridden zones.
                long margin = timestampDriver.fromHours(24);
                if (numericTzOffset != Long.MIN_VALUE) {
                    margin += Math.abs(numericTzOffset);
                }
                dynLo = DateExpressionEvaluator.safeAddTicks(dynLo, -margin);
                dynHi = DateExpressionEvaluator.safeAddTicks(dynHi, margin);
                if (dynLo == Numbers.LONG_NULL || dynHi == Numbers.LONG_NULL) {
                    return false;
                }
            } else if (hasPerSlotZones) {
                // Per-slot offsets stay within +/-23:59 and IANA zones within [-12h, +14h], as do
                // global timezones inherited by zoneless slots or $now, so +/-24h bounds every slot.
                final long margin = timestampDriver.fromHours(24);
                dynLo = DateExpressionEvaluator.safeAddTicks(dynLo, -margin);
                dynHi = DateExpressionEvaluator.safeAddTicks(dynHi, margin);
                if (dynLo == Numbers.LONG_NULL || dynHi == Numbers.LONG_NULL) {
                    return false;
                }
            } else {
                if (numericTzOffset != Long.MIN_VALUE) {
                    dynLo = DateExpressionEvaluator.safeAddTicks(dynLo, -numericTzOffset);
                    dynHi = DateExpressionEvaluator.safeAddTicks(dynHi, -numericTzOffset);
                    if (dynLo == Numbers.LONG_NULL || dynHi == Numbers.LONG_NULL) {
                        return false;
                    }
                }
                if (tzRules != null) {
                    final long margin = timestampDriver.fromHours(24);
                    dynLo = DateExpressionEvaluator.safeAddTicks(dynLo, -margin);
                    dynHi = DateExpressionEvaluator.safeAddTicks(dynHi, margin);
                    if (dynLo == Numbers.LONG_NULL || dynHi == Numbers.LONG_NULL) {
                        return false;
                    }
                }
            }
            if (dayFilterMask != 0 || exchangeSchedule != null) {
                dynHi = DateExpressionEvaluator.safeAddTicks(dynHi, timestampDriver.fromDays(6));
                if (dynHi == Numbers.LONG_NULL) {
                    return false;
                }
            }
        }
        out.of(Math.min(dynLo, staticLo), Math.max(dynHi, staticHi));
        return true;
    }

    private int countBoundIntervals(int cap, boolean includeDstRepeats, SqlExecutionCircuitBreaker cb) {
        if (ir == null || isParseFirst || isProbeOnly || exchangeSchedule != null) {
            return -1;
        }
        final int perDayCount = Math.max(1, timeOverrideCount);
        // a named timezone whose clocks went back turns a local interval into up to three where an
        // end falls inside the local times that the clocks repeat
        final boolean hasRepeatedTimes = includeDstRepeats && tzRules != null && tzRules.hasRepeatedTimesOfDay();
        // a time list with per-slot timezones can carry per-slot rules even when tzRules is null
        assert !hasPerSlotZones || timeOverrideCount > 0;
        final boolean hasDayZoneBounds = hasRepeatedTimes || (includeDstRepeats && hasPerSlotZones);
        final boolean isContiguousRange = timeOverrideCount == 0
                && durationWordCount == 0
                && dayFilterMask == 0
                && tzRules == null;
        long count = 0;
        // the count of a day-aligned element, the same for every such element
        long dayElementCount = -1;
        // the count of a $now element, the same for every such element
        long nowElementCount = -1;
        LongList staticIntervals = null;
        int pos = elemOff;
        for (int i = 0; i < elemCount; i++) {
            if ((i & 0x3FF) == 0 && i > 0) {
                cb.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long word = ir.getQuick(pos);
            final long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                assert DateVariableExpr.hasKnownOffsetUnit(timestampDriver, word);
                if (!DateVariableExpr.isDayLevel(word)) {
                    // emitSingleVar() emits one interval for $now and an offset below a day, whatever
                    // the time overrides
                    if (!hasRepeatedTimes) {
                        count++;
                    } else if (((word >>> DateVariableExpr.VAR_SHIFT) & 0x3) == DateVariableExpr.VAR_NOW) {
                        if (nowElementCount < 0) {
                            nowElementCount = countPointElementIntervals(cb);
                        }
                        count += nowElementCount;
                    } else {
                        count += countFixedPointElementIntervals(word, cb);
                    }
                } else if (!hasDayZoneBounds) {
                    // a zone whose clocks never went back, or normal-day count without DST splits
                    count += perDayCount;
                } else {
                    if (dayElementCount < 0) {
                        dayElementCount = countDayElementIntervals(cap, cb);
                    }
                    count += dayElementCount;
                }
                pos++;
            } else if (tag == TAG_STATIC) {
                if (staticIntervals == null) {
                    staticIntervals = new LongList();
                }
                staticIntervals.add(ir.getQuick(pos + 1), ir.getQuick(pos + 2));
                pos += 3;
            } else {
                assert DateVariableExpr.hasKnownOffsetUnit(timestampDriver, word);
                assert DateVariableExpr.hasKnownOffsetUnit(timestampDriver, ir.getQuick(pos + 1));
                if (!isContiguousRange || (word & RANGE_BD_BIT) != 0) {
                    return -1;
                }
                count++;
                pos += 2;
            }
            if (count > cap) {
                return -1;
            }
        }
        if (staticIntervals != null) {
            final int emptyCount = compactAndUnionStaticIntervals(staticIntervals);
            count += staticIntervals.size() / 2 + emptyCount;
            if (count > cap) {
                return -1;
            }
        }
        return (int) count;
    }

    // The intervals that the timezone step makes at most of those of a day-aligned element, see
    // getMaxIntervalCount(). The element starts at a local midnight, as emitDayInterval() receives
    // it, so each interval starts and ends at the same times of day on every date. Each time slot
    // uses its own timezone if present (a fixed numeric offset never repeats) and otherwise
    // inherits the global tzRules.
    private long countDayElementIntervals(int cap, SqlExecutionCircuitBreaker cb) {
        if (timeOverrideCount == 0) {
            if (durationWordCount == 0) {
                // a whole day starts at local midnight and ends right before the next one, so it
                // splits only where a clock change repeats midnight: into two for one clock change,
                // or three where two can lie within a day of each other
                if (!tzRules.isRepeatedTimeOfDay(0)) {
                    return 1;
                }
                return timestampDriver.fromDays(1) <= tzRules.getMinRepeatGap() ? 2 : 3;
            }
            // the whole day with a duration
            return countIntervals(0, applyDuration(0, cb), tzRules);
        }
        long count = 0;
        for (int j = 0; j < timeOverrideCount; j++) {
            final int slot = toOff + j * 3;
            final TimeZoneRules slotRules = hasPerSlotZones ? slotTzRules.getQuick(j) : tzRules;
            if (slotRules == null || !slotRules.hasRepeatedTimesOfDay()) {
                count++;
            } else {
                final long offset = ir.getQuick(slot);
                final long end = durationWordCount > 0 ? applyDuration(offset, cb) : offset + ir.getQuick(slot + 1) + 1;
                count += countIntervals(offset, end, slotRules);
            }
            if (count > cap) {
                return count;
            }
        }
        return count;
    }

    // The intervals that the timezone step makes at most of a fixed-day variable shifted by a
    // sub-day unit ($today + 9h, $yesterday - 30m, ...), which always lands at the same local time
    // of day on every date, see getMaxIntervalCount().
    private long countFixedPointElementIntervals(long encoded, SqlExecutionCircuitBreaker cb) {
        final long startTod = fixedSubDayTimeOfDay(encoded);
        final long end = durationWordCount > 0 ? applyDuration(startTod, cb) : startTod + 1;
        return countIntervals(startTod, end, tzRules);
    }

    // The intervals that the timezone step makes at most of a local interval of a day-aligned
    // element, which starts at the given start on 1970-01-01 and ends right before the given end, or
    // starts at the end and ends right before the start, for a negative duration: one, plus one for
    // each end at a time of day that the clocks of the zone repeat, capped at two when both ends
    // repeat but the duration has fixed length no greater than the shortest gap between two clock
    // changes of the zone.
    private long countIntervals(long start, long end, TimeZoneRules rules) {
        if (end == Numbers.LONG_NULL) {
            return 3;
        }
        final long year = timestampDriver.fromDays(366);
        if (end > start + year || end < start - year) {
            // the end of a longer duration can overflow on some date, which puts it at another time
            // of day there
            return 3;
        }
        final long day = timestampDriver.fromDays(1);
        final boolean isStartRepeated = rules.isRepeatedTimeOfDay(Math.floorMod(start, day));
        final boolean isEndRepeated = rules.isRepeatedTimeOfDay(Math.floorMod(end, day));
        if (isStartRepeated && isEndRepeated) {
            return !hasVariableLengthDuration && Math.abs(end - start) <= rules.getMinRepeatGap() ? 2 : 3;
        }
        return isStartRepeated || isEndRepeated ? 2 : 1;
    }

    // The intervals that the timezone step makes at most of the interval of $now or of an offset
    // below a day, which can start and end at any time of day, see getMaxIntervalCount(): two, as one
    // clock change splits it once at most, or three where its ends can fall inside the local times
    // that two clock changes repeat.
    private long countPointElementIntervals(SqlExecutionCircuitBreaker cb) {
        // a point in time ends right before the next unit
        long length = 1;
        if (durationWordCount > 0) {
            if (hasVariableLengthDuration) {
                // the length of months and years depends on the date
                return 3;
            }
            final long end = applyDuration(0, cb);
            final long year = timestampDriver.fromDays(366);
            if (end == Numbers.LONG_NULL || end > year || end < -year) {
                // the end of a longer duration can overflow on some date
                return 3;
            }
            length = Math.max(length, Math.abs(end));
        }
        return length <= tzRules.getMinRepeatGap() ? 2 : 3;
    }

    // Counts a merge whose new intervals, after mergedEnd, are out of order, see
    // getUnsortedMergeCountForTesting(). Callers gate it on ParanoiaState.TICK_EXPR_PARANOIA_MODE.
    private void countUnsortedMerge(LongList out, int mergedEnd) {
        for (int i = mergedEnd + 2, n = out.size(); i < n; i += 2) {
            if (IntervalUtils.isGroupBefore(out.getQuick(i), out.getQuick(i + 1), out.getQuick(i - 2), out.getQuick(i - 1))) {
                unsortedMergeCount++;
                break;
            }
        }
    }

    private long emitDayFilteredRangeUntilMerge(
            long currentDay,
            long endDay,
            boolean isBusinessDay,
            boolean isSafeFixedOffset,
            LongList out,
            int outStart,
            long mergeThresholdSize,
            long mergeSize,
            int maxIntervals,
            int maxExpandedLeaves,
            @Nullable IntervalUtils.MergeRange dropTarget
    ) {
        assert DateExpressionEvaluator.isFullDayInRange(timestampDriver, endDay);
        assert dayDropMode != DAY_DROP_NONE;
        assert !isBusinessDay || dayDropMode == DAY_DROP_DISJOINT;
        assert !hasCalendarMergedPrefix;
        assert dropTarget == null || dropTarget.isMonotoneDropsOnly();

        assert !hasDurationWithExchange;
        final long dayTicks = timestampDriver.fromDays(1);
        final long perIntervalWork = durationWordCount > 0 ? Math.max(1, durationStepCount) : 1L;
        final long activeDayWorkUnits = (long) Math.max(1, timeOverrideCount) * perIntervalWork;
        final long maxDropped = IntervalUtils.DROPPED_INTERVAL_LIMIT_MULTIPLIER * maxIntervals;
        final int effectiveMask = isBusinessDay ? (dayFilterMask & IntervalUtils.DAY_FILTER_WORKDAY) : dayFilterMask;
        final long inlineUtcOffset = isSafeFixedOffset ? fixedTzOffset : 0L;
        final boolean hasDeferredTimezone = hasEffectiveTz && !isSafeFixedOffset;

        long remainingDays = endDay / dayTicks - currentDay / dayTicks;
        int dow = timestampDriver.getDayOfWeek(currentDay) - 1;

        if (effectiveMask == 0) {
            assert isBusinessDay && dayDropMode == DAY_DROP_DISJOINT;
            final long totalDays = remainingDays + 1L;
            final long fullWeeks = totalDays / 7L;
            final int remDays = (int) (totalDays - fullWeeks * 7L);
            final long weekdays = fullWeeks * 5L
                    + (remDays > 0 ? Integer.bitCount(IntervalUtils.createDayRangeMask(dow, remDays) & IntervalUtils.DAY_FILTER_WORKDAY) : 0L);
            final long weekends = totalDays - weekdays;
            final long workUnits = weekends + weekdays * activeDayWorkUnits;
            final long drops = weekdays * dayDropUnionedCount;
            assert drops > 0L;
            if (workUnits <= (long) maxExpandedLeaves - evaluatedWorkUnits
                    && (dropTarget == null || dropTarget.monotoneDroppedCount() + drops <= maxDropped)) {
                final boolean charged = chargeWorkUnits(workUnits, maxExpandedLeaves, out, outStart);
                assert charged;
                if (dropTarget != null) {
                    long firstWeekday = currentDay;
                    if (dow >= 5) {
                        firstWeekday += (7 - dow) * dayTicks;
                    }
                    long lastWeekday = endDay;
                    final int lastDow = (dow + remDays + 6) % 7;
                    if (lastDow >= 5) {
                        lastWeekday -= (lastDow - 4) * dayTicks;
                    }
                    assert firstWeekday <= lastWeekday;
                    dropTarget.addMonotoneDisjointDrops(
                            firstWeekday + dayDropFirstLo,
                            lastWeekday + dayDropLastLo,
                            lastWeekday + dayDropLastHi,
                            drops
                    );
                    dropTarget.hasUncheckedDrops = false;
                }
                return timestampDriver.addDays(endDay, 1);
            }
            // Step via accountSkippedDayFilterDays() so reversed-slot ranges keep feeding unioned
            // monotone drops instead of emitting raw unsorted slots into a monotone dropTarget.
            while (true) {
                final int chunk = (int) Math.min(6L, remainingDays + 1L);
                if (!accountSkippedDayFilterDays(
                        currentDay,
                        dow,
                        chunk,
                        true,
                        activeDayWorkUnits,
                        maxIntervals,
                        maxDropped,
                        maxExpandedLeaves,
                        dayTicks,
                        out,
                        outStart,
                        dropTarget
                )) {
                    return Numbers.LONG_NULL;
                }
                assert chunk <= remainingDays : "effectiveMask==0 budget overrun must fail before endDay";
                currentDay += chunk * dayTicks;
                remainingDays -= chunk;
                dow += chunk;
                if (dow >= 7) {
                    dow -= 7;
                }
            }
        }

        int stride = IntervalUtils.daysToFirstMatch(dow, effectiveMask);
        while (true) {
            if (stride > 0) {
                final int skippedDays = (int) Math.min(stride, remainingDays + 1L);
                if (!accountSkippedDayFilterDays(
                        currentDay,
                        dow,
                        skippedDays,
                        isBusinessDay,
                        activeDayWorkUnits,
                        maxIntervals,
                        maxDropped,
                        maxExpandedLeaves,
                        dayTicks,
                        out,
                        outStart,
                        dropTarget
                )) {
                    return Numbers.LONG_NULL;
                }
                if (stride > remainingDays) {
                    return timestampDriver.addDays(endDay, 1);
                }
                currentDay += stride * dayTicks;
                remainingDays -= stride;
                dow += stride;
                if (dow >= 7) {
                    dow -= 7;
                }
            }

            if (!chargeWorkUnits(activeDayWorkUnits, maxExpandedLeaves, out, outStart)) {
                return Numbers.LONG_NULL;
            }
            final int dayStart = out.size();
            final boolean emitted = emitDayInterval(currentDay, inlineUtcOffset, out);
            assert emitted : "unexpected overflow on pre-validated day-filtered range";
            assert (dayFilterMask & (1 << (timestampDriver.getDayOfWeek(currentDay) - 1))) != 0;
            if (hasDeferredTimezone) {
                applyTimezone(fixedTzOffset, isDropEmptyOnFixedTz, tzRules, out, dayStart, nextDstCache, dropTarget);
                if (dropTarget != null && dropTarget.hasUncheckedDrops) {
                    final long exceededLimit = dropTarget.checkDroppedLimit(configuration, checks, maxIntervals, false);
                    if (exceededLimit >= 0) {
                        out.setPos(outStart);
                        throw tickEvaluationException(position)
                                .put("Date range expansion produces too many intervals (max ").put(exceededLimit).put(')');
                    }
                }
            }
            if (out.size() >= mergeThresholdSize) {
                final int daySize = out.size() - dayStart;
                if (daySize == 2) {
                    if (dayStart > outStart) {
                        final long prevLo = out.getQuick(dayStart - 2);
                        final long prevHi = out.getQuick(dayStart - 1);
                        final long lo = out.getQuick(dayStart);
                        if (lo >= prevLo && (lo <= prevHi || lo == prevHi + 1)) {
                            out.setQuick(dayStart - 1, Math.max(prevHi, out.getQuick(dayStart + 1)));
                            out.setPos(dayStart);
                        }
                    }
                } else if (daySize > 2) {
                    LongGroupSort.quickSort(2, out, dayStart / 2, out.size() / 2);
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        rangeMergeIntervalCount += daySize / 2;
                    }
                }
                if (out.size() >= mergeSize) {
                    return currentDay;
                }
            }

            if (remainingDays == 0L) {
                return timestampDriver.addDays(endDay, 1);
            }
            currentDay += dayTicks;
            remainingDays--;
            dow = dow == 6 ? 0 : dow + 1;
            stride = IntervalUtils.daysToFirstMatch(dow, effectiveMask);
        }
    }

    private boolean emitDayInterval(long dayStart, long utcOffset, LongList out) {
        if (timeOverrideCount > 0) {
            for (int j = 0; j < timeOverrideCount; j++) {
                long offset = ir.getQuick(toOff + j * 3);
                long width = ir.getQuick(toOff + j * 3 + 1);
                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                    assert ir.getQuick(toOff + j * 3 + 2) == ZONE_INHERIT_GLOBAL : "time slot with its own timezone";
                }
                long anchor = dayStart + offset;
                long lo = anchor;
                long hi;
                if (durationWordCount > 0 && !hasDurationWithExchange) {
                    long endExclusive = applyDuration(anchor);
                    if (endExclusive == Numbers.LONG_NULL) {
                        return false;
                    }
                    lo = IntervalUtils.resolveDurationLo(anchor, endExclusive);
                    hi = IntervalUtils.resolveDurationHi(anchor, endExclusive);
                } else {
                    hi = anchor + width;
                }
                out.add(lo - utcOffset, hi - utcOffset);
            }
        } else if (durationWordCount > 0 && !hasDurationWithExchange) {
            long endExclusive = applyDuration(dayStart);
            if (endExclusive == Numbers.LONG_NULL) {
                return false;
            }
            out.add(
                    IntervalUtils.resolveDurationLo(dayStart, endExclusive) - utcOffset,
                    IntervalUtils.resolveDurationHi(dayStart, endExclusive) - utcOffset
            );
        } else {
            out.add(dayStart - utcOffset, timestampDriver.endOfDay(dayStart) - utcOffset);
        }
        return true;
    }

    /**
     * Emits all time-list slots for {@code dayStart} and runs per-slot clipping, local day
     * filtering, and per-slot (or inherited global) timezone conversion in the same order as
     * {@link IntervalUtils#parseTickExpr}. A slot with its own timezone clips in UTC against
     * {@code utcClipWindows} after timezone conversion; a zoneless slot clips in local time before
     * day filtering and timezone conversion.
     */
    private boolean emitDayIntervalWithPerSlotZones(
            long dayStart,
            boolean isClipped,
            long clipLo,
            long clipHi,
            LongList out,
            @Nullable IntervalUtils.MergeRange dropTarget
    ) {
        assert hasPerSlotZones && timeOverrideCount > 0;
        final boolean isDayFiltered = dayFilterMask != 0 && dayFilterMask != DAY_FILTER_ALL_DAYS;
        for (int j = 0; j < timeOverrideCount; j++) {
            final int slot = toOff + j * 3;
            final long offset = ir.getQuick(slot);
            final long anchor = dayStart + offset;
            final long lo;
            final long hi;
            if (durationWordCount > 0 && !hasDurationWithExchange) {
                final long endExclusive = applyDuration(anchor);
                if (endExclusive == Numbers.LONG_NULL) {
                    return false;
                }
                lo = IntervalUtils.resolveDurationLo(anchor, endExclusive);
                hi = IntervalUtils.resolveDurationHi(anchor, endExclusive);
            } else {
                lo = anchor;
                hi = anchor + ir.getQuick(slot + 1);
            }
            final int slotOutStart = out.size();
            out.add(lo, hi);
            final boolean isOwnZone = ir.getQuick(slot + 2) != ZONE_INHERIT_GLOBAL;
            if (isClipped && !isOwnZone) {
                IntervalUtils.clipIntervals(out, slotOutStart, clipLo, clipHi, dropTarget);
                if (out.size() == slotOutStart) {
                    continue;
                }
            }
            if (isDayFiltered) {
                applyDayFilter(out, slotOutStart, dropTarget);
                if (out.size() == slotOutStart) {
                    continue;
                }
            }
            final long slotNumericOffset = slotNumericOffsets[j];
            if (slotNumericOffset != Long.MIN_VALUE) {
                IntervalUtils.applyFixedOffsetToUtc(slotNumericOffset, out, slotOutStart, false, dropTarget);
            } else {
                final TimeZoneRules slotRules = slotTzRules.getQuick(j);
                if (slotRules != null) {
                    IntervalUtils.localIntervalsToUtc(slotRules, out, slotOutStart, slotNextDstCaches.getQuick(j), dropTarget);
                }
            }
            if (isClipped && isOwnZone && out.size() > slotOutStart) {
                IntervalUtils.clipIntervalsToWindows(out, slotOutStart, utcClipWindows, dropTarget);
            }
        }
        return true;
    }

    private int emitPreMergedStaticAndVars(LongList outIntervals, int outStart, int maxExpandedLeaves) {
        assert !hasPerSlotZones;
        final int staticEnd = preMergedStaticOff + preMergedStaticCount * 3;
        if (preMergedStatic != null) {
            if (preMergedStatic.size() > 0) {
                outIntervals.add(preMergedStatic);
            }
        } else {
            for (int p = preMergedStaticOff; p < staticEnd; p += 3) {
                outIntervals.add(ir.getQuick(p + 1), ir.getQuick(p + 2));
            }
        }
        final int mergedEnd = outIntervals.size();
        int pos = elemOff;
        for (int i = 0; i < elemCount; i++) {
            if (pos == preMergedStaticOff) {
                pos = staticEnd;
                i += preMergedStaticCount - 1;
                continue;
            }
            final long word = ir.getQuick(pos);
            final long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                final int elementStart = outIntervals.size();
                if (!emitSingleVar(word, maxExpandedLeaves, outIntervals, outStart)) {
                    return -1;
                }
                applyElementSteps(outIntervals, elementStart);
                pos++;
            } else {
                assert tag == TAG_RANGE;
                final long endWord = ir.getQuick(pos + 1);
                assert !DateVariableExpr.isDayLevel(word) && !DateVariableExpr.isDayLevel(endWord);
                if (emitRange(word, endWord, outIntervals, outStart, mergedEnd) < 0) {
                    return -1;
                }
                pos += 2;
            }
        }
        return mergedEnd;
    }

    /**
     * Emits the intervals of a date variable range, and returns the end of the intervals that the
     * last merge after one of its days left merged, {@code mergedEnd}, that of an earlier range,
     * when none of its days merged, or {@code -1} when a lenient evaluation aborted on timestamp
     * overflow (after rolling back {@code out} to {@code outStart}).
     */
    private int emitRange(
            long startEncoded,
            long endEncoded,
            LongList out,
            int outStart,
            int mergedEnd
    ) {
        long start = DateExpressionEvaluator.evaluateEncoded(timestampDriver, startEncoded, now);
        if (start == Numbers.LONG_NULL) {
            failTimestampOverflow(out, outStart);
            return -1;
        }
        long end = DateExpressionEvaluator.evaluateEncoded(timestampDriver, endEncoded, now);
        if (end == Numbers.LONG_NULL) {
            failTimestampOverflow(out, outStart);
            return -1;
        }
        // The expression, not its value, decides whether an endpoint is a whole day or a point
        // in time, so a point in time that falls exactly on midnight stays a point in time.
        boolean isStartDay = DateVariableExpr.isDayLevel(startEncoded);
        boolean isEndDay = DateVariableExpr.isDayLevel(endEncoded);
        long startDay = isStartDay ? DateExpressionEvaluator.safeStartOfDay(timestampDriver, start, 0) : Numbers.LONG_NULL;
        if (isStartDay && !DateExpressionEvaluator.isFullDayInRange(timestampDriver, startDay)) {
            failFullDayOverflow(out, outStart);
            return -1;
        }
        long endDay = isEndDay ? DateExpressionEvaluator.safeStartOfDay(timestampDriver, end, 0) : Numbers.LONG_NULL;
        if (isEndDay && !DateExpressionEvaluator.isFullDayInRange(timestampDriver, endDay)) {
            failFullDayOverflow(out, outStart);
            return -1;
        }
        // As in the parser, a whole-day endpoint starts the range at the start of its day, and
        // ends it at the end of its day, and a range that starts after it ends fails, or adds no
        // interval without the range order check
        final long rangeLo = isStartDay ? startDay : start;
        final long rangeHi = isEndDay ? timestampDriver.endOfDay(endDay) : end;
        if (rangeLo > rangeHi) {
            if ((checks & IntervalUtils.TICK_CHECK_RANGE_ORDER) != 0) {
                out.setPos(outStart);
                throw tickEvaluationException(position).put("Invalid date range: start is after end");
            }
            if ((isStartDay || isEndDay) && emptyRangeFallbackDay == Numbers.LONG_NULL) {
                final long firstDay = isStartDay ? startDay : DateExpressionEvaluator.safeStartOfDay(timestampDriver, start, 0);
                emptyRangeFallbackDay = DateExpressionEvaluator.isFullDayInRange(timestampDriver, firstDay) ? firstDay : endDay;
            }
            return mergedEnd;
        }

        if (!isStartDay && !isEndDay) {
            final int rangeStart = out.size();
            out.add(start, end);
            applyElementSteps(out, rangeStart);
            return mergedEnd;
        }

        if (!isStartDay) {
            startDay = DateExpressionEvaluator.safeStartOfDay(timestampDriver, start, 0);
            if (!DateExpressionEvaluator.isFullDayInRange(timestampDriver, startDay)) {
                failFullDayOverflow(out, outStart);
                return -1;
            }
        }
        if (!isEndDay) {
            endDay = DateExpressionEvaluator.safeStartOfDay(timestampDriver, end, 0);
            if (!DateExpressionEvaluator.isFullDayInRange(timestampDriver, endDay)) {
                failFullDayOverflow(out, outStart);
                return -1;
            }
        }

        // Iterate the days of the range, and clip their intervals to the endpoint that is a point
        // in time, if any. A whole-day endpoint covers its entire day. Like the parser, run the
        // steps of each day on its intervals before any merge. A union holds no more intervals than
        // the merged and the new ones together, and the limit exceeds the threshold, so only a day
        // where they together exceed the limit can fail. Both emitRange() and the parser merge on
        // each such day via IntervalUtils.nextRangeMergeSize(), failing on the exact same day, and
        // otherwise once the new intervals are as many as the merged ones, and at least the
        // threshold. That bounds memory, and keeps days that land before many merged intervals
        // from moving them on every day. Only the intervals after mergedEnd are new to a merge: the
        // ones before it are the output of the last merge.
        final boolean isBusinessDay = (startEncoded & RANGE_BD_BIT) != 0;
        if (isBusinessDay) {
            // A contiguous day range contains zero business days iff it starts on Saturday and
            // spans at most Sunday, or starts and ends on Sunday. Short-circuit in O(1) so
            // evaluate() can still check list-level duration overflow against startDay.
            final int dow = timestampDriver.getDayOfWeek(startDay);
            if ((dow == SATURDAY && (endDay == startDay || endDay == DateExpressionEvaluator.safeAddDays(timestampDriver, startDay, 1)))
                    || (dow == SUNDAY && endDay == startDay)) {
                if (emptyRangeFallbackDay == Numbers.LONG_NULL) {
                    emptyRangeFallbackDay = startDay;
                }
                return mergedEnd;
            }
        }
        final boolean isClipped = !isStartDay || !isEndDay;
        final long clipLo = isStartDay ? Long.MIN_VALUE : start;
        final long clipHi = isEndDay ? Long.MAX_VALUE : end;
        if (hasPerSlotZones && isClipped) {
            utcClipWindows.clear();
            utcClipWindows.add(clipLo, clipHi);
            applyTimezone(fixedTzOffset, isDropEmptyOnFixedTz, tzRules, utcClipWindows, 0, nextDstCache, null);
        }
        final int mergeThreshold = IntervalUtils.incrementalMergeThreshold(configuration);
        final int maxIntervals = configuration.getSqlIntervalMaxIntervalsAfterMerge();
        final int maxExpandedLeaves = IntervalUtils.maxExpandedLeaves(configuration, maxIntervals);
        final boolean isLimitChecked = (checks & IntervalUtils.TICK_CHECK_INTERVAL_LIMIT) != 0;
        final boolean isCalendarRange = exchangeSchedule != null && exchangeSchedule.size() > 0;
        final long dayTicks = timestampDriver.fromDays(1);
        final boolean isEffectiveDayFilter = dayFilterMask != 0 && dayFilterMask != DAY_FILTER_ALL_DAYS;
        final boolean isSafeFixedOffset = isRangeFixedOffsetOverflowFree(startDay, endDay, dayTicks);
        final boolean isInlineFixedOffsetInPlainLoop = isSafeFixedOffset && !isClipped && !isEffectiveDayFilter;
        final boolean isStrideEligible = dayDropMode != DAY_DROP_NONE
                && !(isBusinessDay && dayDropMode == DAY_DROP_CONTIGUOUS)
                && isRangeDurationOverflowFree(startDay, endDay, isBusinessDay)
                && (hasNonDecreasingTimeOffsets || !hasEffectiveTz || isSafeFixedOffset);
        // below the threshold, the days only append their intervals
        assert pendingRawStaticCount <= maxIntervals;
        long mergeThresholdSize = outStart + 2L * Math.max(0, mergeThreshold - pendingRawStaticCount);
        long mergeSize = hasCalendarMergedPrefix
                ? IntervalUtils.nextRangeMergeSize(outStart, mergedEnd, mergeThreshold, maxIntervals, false) - 2L * pendingRawStaticCount
                : IntervalUtils.nextRangeMergeSize(outStart, mergedEnd, mergeThreshold, (long) maxIntervals - pendingRawStaticCount, isLimitChecked);
        final IntervalUtils.MergeRange dropTarget = acquireRangeDropTarget(
                isLimitChecked,
                isClipped,
                isEffectiveDayFilter,
                hasEffectiveTz,
                isSafeFixedOffset,
                isStrideEligible
        );
        try {
            final boolean isDayFilterStride;
            final long firstUnclippedDay;
            final long lastUnclippedDay;
            if (isStrideEligible && !isClipped) {
                isDayFilterStride = true;
                firstUnclippedDay = startDay;
                lastUnclippedDay = endDay;
            } else if (isStrideEligible && (dropTarget == null || dropTarget.isMonotoneDropsOnly())) {
                final long totalSpanDays = endDay / dayTicks - startDay / dayTicks;
                final long leadClipDays = isStartDay ? 0L : 1L;
                final long tailClipDays = isEndDay ? 0L : (dayDropLastHi / dayTicks) + 1L;
                // Require at least 3 interior days so isBusinessDay always hits at least one weekday.
                if (totalSpanDays >= leadClipDays + tailClipDays + 2L) {
                    isDayFilterStride = true;
                    firstUnclippedDay = startDay + leadClipDays * dayTicks;
                    lastUnclippedDay = endDay - tailClipDays * dayTicks;
                } else {
                    isDayFilterStride = false;
                    firstUnclippedDay = Long.MAX_VALUE;
                    lastUnclippedDay = Long.MIN_VALUE;
                }
            } else {
                isDayFilterStride = false;
                firstUnclippedDay = Long.MAX_VALUE;
                lastUnclippedDay = Long.MIN_VALUE;
            }
            int coalesceIdx = -1;
            long currentDay = startDay;
            while (currentDay <= endDay) {
                final long phaseEnd;
                final boolean isStridePhase;
                if (isDayFilterStride) {
                    if (currentDay < firstUnclippedDay) {
                        phaseEnd = firstUnclippedDay - dayTicks;
                        isStridePhase = false;
                    } else if (currentDay <= lastUnclippedDay) {
                        phaseEnd = lastUnclippedDay;
                        isStridePhase = true;
                    } else {
                        phaseEnd = endDay;
                        isStridePhase = false;
                    }
                } else {
                    phaseEnd = endDay;
                    isStridePhase = false;
                }
                currentDay = isStridePhase
                        ? emitDayFilteredRangeUntilMerge(
                        currentDay,
                        phaseEnd,
                        isBusinessDay,
                        isSafeFixedOffset,
                        out,
                        outStart,
                        mergeThresholdSize,
                        mergeSize,
                        maxIntervals,
                        maxExpandedLeaves,
                        dropTarget
                )
                        : emitRangeUntilMerge(
                        currentDay,
                        phaseEnd,
                        isBusinessDay,
                        isClipped,
                        isInlineFixedOffsetInPlainLoop,
                        clipLo,
                        clipHi,
                        out,
                        outStart,
                        hasCalendarMergedPrefix ? mergedEnd : outStart,
                        mergeThresholdSize,
                        mergeSize,
                        maxIntervals,
                        maxExpandedLeaves,
                        dropTarget
                );
                if (currentDay == Numbers.LONG_NULL) {
                    return -1;
                }
                if (currentDay > phaseEnd) {
                    continue;
                }
                if (!hasCalendarMergedPrefix
                        && mergeSize == mergedEnd + 2
                        && out.size() == mergedEnd + 2
                        && coalesceIdx >= outStart
                        && coalesceIdx + 2 < mergedEnd
                        && IntervalUtils.joinsInterval(out, coalesceIdx, mergedEnd)) {
                    // out[mergedEnd..mergedEnd+2) extends an already-merged interval in [outStart, mergedEnd),
                    // so keeping it as the sole unmerged slot cannot exceed maxIntervals and lets
                    // emitRangeUntilMerge() coalesce subsequent contiguous days in place.
                    mergeSize = mergedEnd + 4L;
                    final long nextDay = timestampDriver.addDays(currentDay, 1);
                    assert nextDay > currentDay : "Date range iteration wrapped";
                    currentDay = nextDay;
                    continue;
                }
                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                    countUnsortedMerge(out, mergedEnd);
                }
                if (hasCalendarMergedPrefix) {
                    mergedEnd = flushCalendarRangeBatch(out, outStart, mergedEnd);
                    if (mergedEnd < 0) {
                        return -1;
                    }
                    mergeThresholdSize = outStart + 2L * mergeThreshold;
                    mergeSize = IntervalUtils.nextRangeMergeSize(outStart, mergedEnd, mergeThreshold, maxIntervals, false);
                } else {
                    assert out.size() > outStart;
                    final long lastLo = out.getQuick(out.size() - 2);
                    final int mergedCount = IntervalUtils.unionAppendedIntervals(out, outStart, mergedEnd);
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        rangeMergeIntervalCount += mergedCount;
                    }
                    if ((out.size() - outStart) / 2 + (long) pendingRawStaticCount > maxIntervals) {
                        if (isCalendarRange) {
                            // Lazy calendar flush: raw range intervals exceeded maxIntervals, so
                            // intersect the already-unioned prefix with the tick calendar (and fold
                            // any monotone forward fixed duration) before enforcing the cap.
                            if (pendingRawStaticCount > 0) {
                                assert out.size() > outStart;
                                if (isLimitChecked
                                        && (hasPendingStaticOverlap
                                        || !isSeparatedByGap(out.getQuick(outStart), out.getQuick(out.size() - 1), pendingRawMinLo, pendingRawMaxHi))) {
                                    return RANGE_FALLBACK_RAW;
                                }
                                mergedEnd = flushCalendarPrefixWithPendingStatic(out, outStart);
                            } else {
                                mergedEnd = flushCalendarPrefix(out, outStart);
                            }
                            if (mergedEnd < 0) {
                                return -1;
                            }
                            hasCalendarMergedPrefix = true;
                            coalesceIdx = -1;
                            mergeThresholdSize = outStart + 2L * mergeThreshold;
                            mergeSize = IntervalUtils.nextRangeMergeSize(outStart, mergedEnd, mergeThreshold, maxIntervals, false);
                        } else if (isLimitChecked) {
                            assert pendingRawStaticCount == 0;
                            out.setPos(outStart);
                            throw tickEvaluationException(position)
                                    .put("Date range expansion produces too many intervals (max ").put(maxIntervals).put(')');
                        } else {
                            assert pendingRawStaticCount == 0;
                            mergedEnd = out.size();
                            assert mergedEnd > outStart;
                            mergeSize = IntervalUtils.nextRangeMergeSize(outStart, mergedEnd, mergeThreshold, maxIntervals, false);
                            coalesceIdx = -1;
                        }
                    } else {
                        mergedEnd = out.size();
                        assert mergedEnd > outStart;
                        mergeSize = IntervalUtils.nextRangeMergeSize(outStart, mergedEnd, mergeThreshold, (long) maxIntervals - pendingRawStaticCount, isLimitChecked);
                        coalesceIdx = mergeSize == mergedEnd + 2
                                ? IntervalUtils.findIntervalIndex(out, outStart, mergedEnd, lastLo)
                                : -1;
                    }
                }
                final long nextDay = timestampDriver.addDays(currentDay, 1);
                assert nextDay > currentDay : "Date range iteration wrapped";
                currentDay = nextDay;
            }
            if (dropTarget != null && dropTarget.hasUncheckedDrops) {
                final long exceededLimit = dropTarget.checkDroppedLimit(configuration, checks, maxIntervals, true);
                if (exceededLimit >= 0) {
                    out.setPos(outStart);
                    throw tickEvaluationException(position)
                            .put("Date range expansion produces too many intervals (max ").put(exceededLimit).put(')');
                }
                assert !dropTarget.hasUncheckedDrops;
            }
            if (hasCalendarMergedPrefix && (out.size() > mergedEnd || pendingSegStart < pendingSegEnd)) {
                mergedEnd = flushCalendarRangeBatch(out, outStart, mergedEnd);
                if (mergedEnd < 0) {
                    return -1;
                }
            }
            hasRangeAppliedDuration = true;
            return mergedEnd;
        } finally {
            if (dropTarget != null) {
                IntervalUtils.releaseMergeRange(dropTarget);
            }
        }
    }

    // Separate helper from the outer merge loop so the hot per-day loop stays out of the merge
    // locals' live ranges and avoids register spilling. Returns the day that reached mergeSize
    // (still <= endDay), or a day > endDay when the range finishes without needing another merge.
    private long emitRangeUntilMerge(
            long currentDay,
            long endDay,
            boolean isBusinessDay,
            boolean isClipped,
            boolean isInlineFixedOffset,
            long clipLo,
            long clipHi,
            LongList out,
            int outStart,
            int coalesceFloor,
            long mergeThresholdSize,
            long mergeSize,
            int maxIntervals,
            int maxExpandedLeaves,
            @Nullable IntervalUtils.MergeRange dropTarget
    ) {
        assert DateExpressionEvaluator.isFullDayInRange(timestampDriver, endDay);
        final long dayTicks = timestampDriver.fromDays(1);
        final long inlineUtcOffset = isInlineFixedOffset ? fixedTzOffset : 0L;
        final long perIntervalWork = (durationWordCount > 0 && !hasDurationWithExchange) ? Math.max(1, durationStepCount) : 1L;
        final long activeDayWorkUnits = (long) Math.max(1, timeOverrideCount) * perIntervalWork;
        while (currentDay <= endDay) {
            final boolean isSkippedWeekend;
            if (isBusinessDay) {
                final int dow = timestampDriver.getDayOfWeek(currentDay);
                isSkippedWeekend = dow == SATURDAY || dow == SUNDAY;
            } else {
                isSkippedWeekend = false;
            }
            final long dayWorkUnits = isSkippedWeekend ? 1L : activeDayWorkUnits;
            if (!chargeWorkUnits(dayWorkUnits, maxExpandedLeaves, out, outStart)) {
                return Numbers.LONG_NULL;
            }
            if (isSkippedWeekend) {
                currentDay += dayTicks;
                continue;
            }
            final int dayStart = out.size();
            if (hasPerSlotZones) {
                if (!emitDayIntervalWithPerSlotZones(currentDay, isClipped, clipLo, clipHi, out, dropTarget)) {
                    failTimestampOverflow(out, outStart);
                    return Numbers.LONG_NULL;
                }
            } else {
                if (!emitDayInterval(currentDay, inlineUtcOffset, out)) {
                    failTimestampOverflow(out, outStart);
                    return Numbers.LONG_NULL;
                }
                if (isClipped) {
                    IntervalUtils.clipIntervals(out, dayStart, clipLo, clipHi, dropTarget);
                }
                if (!isInlineFixedOffset) {
                    applyElementSteps(out, dayStart, dropTarget);
                }
            }
            if (dropTarget != null && dropTarget.hasUncheckedDrops) {
                final long exceededLimit = dropTarget.checkDroppedLimit(configuration, checks, maxIntervals, false);
                if (exceededLimit >= 0) {
                    out.setPos(outStart);
                    throw tickEvaluationException(position)
                            .put("Date range expansion produces too many intervals (max ").put(exceededLimit).put(')');
                }
            }
            if (out.size() >= mergeThresholdSize) {
                final int daySize = out.size() - dayStart;
                if (daySize == 2) {
                    // a day of one interval that starts inside the interval before it, or right
                    // after it, as the days of a duration longer than a day do, extends that
                    // interval, as the union would
                    if (dayStart > coalesceFloor) {
                        final long prevLo = out.getQuick(dayStart - 2);
                        final long prevHi = out.getQuick(dayStart - 1);
                        final long lo = out.getQuick(dayStart);
                        // the two-clause check avoids prevHi + 1 wrapping around at Long.MAX_VALUE
                        if (lo >= prevLo && (lo <= prevHi || lo == prevHi + 1)) {
                            out.setQuick(dayStart - 1, Math.max(prevHi, out.getQuick(dayStart + 1)));
                            out.setPos(dayStart);
                        }
                    }
                } else if (daySize > 2) {
                    // the days come in order, unless time slots have zones of their own, so sorting
                    // the intervals of each day keeps the days of a merge in order, which its sort
                    // then only scans
                    LongGroupSort.quickSort(2, out, dayStart / 2, out.size() / 2);
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        rangeMergeIntervalCount += daySize / 2;
                    }
                }
                if (out.size() >= mergeSize) {
                    return currentDay;
                }
            }
            currentDay += dayTicks;
        }
        return currentDay;
    }

    private void emitReferenceInterval(long anchor, long width, boolean isNamedZone, LongList out) {
        final long lo;
        final long hi;
        if (durationWordCount > 0) {
            final long endExclusive = applyFixedDurationExact(anchor);
            lo = IntervalUtils.resolveDurationLo(anchor, endExclusive);
            hi = Math.subtractExact(Math.max(anchor, endExclusive), 1L);
        } else {
            lo = anchor;
            hi = Math.addExact(anchor, width);
        }
        if (!isNamedZone || lo <= hi) {
            out.add(lo, hi);
        }
    }

    private boolean emitSingleVar(long encoded, int maxExpandedLeaves, LongList out, int outStart) {
        long timestamp = DateExpressionEvaluator.evaluateEncoded(timestampDriver, encoded, now);
        if (timestamp == Numbers.LONG_NULL) {
            return failTimestampOverflow(out, outStart);
        }

        final long perIntervalWork = (durationWordCount > 0 && !hasDurationWithExchange) ? Math.max(1, durationStepCount) : 1L;
        if (DateVariableExpr.isDayLevel(encoded)) {
            if (!DateExpressionEvaluator.isFullDayInRange(timestampDriver, timestamp)) {
                return failFullDayOverflow(out, outStart);
            }
            if (!chargeWorkUnits((long) Math.max(1, timeOverrideCount) * perIntervalWork, maxExpandedLeaves, out, outStart)) {
                return false;
            }
            if (hasPerSlotZones) {
                if (!emitDayIntervalWithPerSlotZones(timestamp, false, 0L, 0L, out, null)) {
                    return failTimestampOverflow(out, outStart);
                }
            } else if (!emitDayInterval(timestamp, 0L, out)) {
                return failTimestampOverflow(out, outStart);
            }
        } else if (durationWordCount > 0 && !hasDurationWithExchange) {
            if (!chargeWorkUnits(perIntervalWork, maxExpandedLeaves, out, outStart)) {
                return false;
            }
            long endExclusive = applyDuration(timestamp);
            if (endExclusive == Numbers.LONG_NULL) {
                return failTimestampOverflow(out, outStart);
            }
            out.add(IntervalUtils.resolveDurationLo(timestamp, endExclusive),
                    IntervalUtils.resolveDurationHi(timestamp, endExclusive));
        } else {
            if (!chargeWorkUnits(1L, maxExpandedLeaves, out, outStart)) {
                return false;
            }
            out.add(timestamp, timestamp);
        }
        return true;
    }

    private boolean expandDayProbeBounds(long dayStart, Interval out, SqlExecutionCircuitBreaker cb) {
        if (!DateExpressionEvaluator.isFullDayInRange(timestampDriver, dayStart)) {
            return false;
        }
        if (timeOverrideCount == 0) {
            return expandSpanProbeBounds(dayStart, timestampDriver.endOfDay(dayStart), out, cb);
        }
        long lo = Long.MAX_VALUE;
        long hi = Long.MIN_VALUE;
        for (int j = 0; j < timeOverrideCount; j++) {
            final long anchor = DateExpressionEvaluator.safeAddTicks(dayStart, ir.getQuick(toOff + j * 3));
            final long slotEnd = DateExpressionEvaluator.safeAddTicks(anchor, ir.getQuick(toOff + j * 3 + 1));
            if (slotEnd == Numbers.LONG_NULL || !expandSpanProbeBounds(anchor, slotEnd, out, cb)) {
                return false;
            }
            lo = Math.min(lo, out.getLo());
            hi = Math.max(hi, out.getHi());
        }
        out.of(lo, hi);
        return true;
    }

    private boolean expandSpanProbeBounds(long spanLo, long spanHi, Interval out, SqlExecutionCircuitBreaker cb) {
        long lo = spanLo;
        long hi = spanHi;
        if (durationWordCount > 0) {
            if (isProbeOnly) {
                // Probe-only IR leaves time overrides unparsed, so apply the duration from both
                // ends of the span to bound any time-of-day anchor and either duration sign.
                final long loEnd = applyDuration(spanLo, cb);
                final long hiEnd = spanHi == spanLo ? loEnd : applyDuration(spanHi, cb);
                if (loEnd == Numbers.LONG_NULL || hiEnd == Numbers.LONG_NULL) {
                    return false;
                }
                lo = Math.min(lo, Math.min(loEnd, hiEnd));
                hi = Math.max(hi, Math.max(loEnd, hiEnd));
            } else {
                final long durBase = hasDurationWithExchange ? spanHi : spanLo;
                final long durEnd = applyDuration(durBase, cb);
                if (durEnd == Numbers.LONG_NULL) {
                    return false;
                }
                if (hasDurationWithExchange) {
                    lo = Math.min(lo, durEnd);
                    hi = Math.max(hi, durEnd);
                } else {
                    // Match emitDayInterval()/emitSingleVar(), whose duration upper end is inclusive
                    // (durEnd - 1) rather than exclusive durEnd.
                    lo = Math.min(lo, IntervalUtils.resolveDurationLo(durBase, durEnd));
                    hi = Math.max(hi, IntervalUtils.resolveDurationHi(durBase, durEnd));
                }
            }
        }
        if (probeRepeatEncoded != 0L) {
            final char repeatUnit = (char) ((probeRepeatEncoded >>> 32) & 0xFFFF);
            final int repeatValue = (int) probeRepeatEncoded;
            final long loRep = DateExpressionEvaluator.safeAdd(timestampDriver, lo, repeatUnit, repeatValue);
            final long hiRep = DateExpressionEvaluator.safeAdd(timestampDriver, hi, repeatUnit, repeatValue);
            if (loRep == Numbers.LONG_NULL || hiRep == Numbers.LONG_NULL) {
                return false;
            }
            lo = Math.min(lo, loRep);
            hi = Math.max(hi, hiRep);
        }
        out.of(lo, hi);
        return true;
    }

    private boolean failFullDayOverflow(LongList out, int outStart) {
        out.setPos(outStart);
        if (isLenient) {
            return false;
        }
        throw tickEvaluationException(position)
                .put(DateExpressionEvaluator.fullDayRangeErrorMessage(timestampDriver));
    }

    private boolean failTimestampOverflow(LongList out, int outStart) {
        out.setPos(outStart);
        if (isLenient) {
            return false;
        }
        throw tickEvaluationException(position)
                .put(DateExpressionEvaluator.timestampRangeErrorMessage(timestampDriver));
    }

    // Evaluates fixed-anchor elements at a reference epoch without DST splits and returns their
    // unioned interval count (>= 1), or -1 when mixed named DST per-slot zones or arithmetic
    // overflow prevent a fixed reference layout.
    private int countReferenceIntervals() {
        long[] slotFixedOffsets = null;
        TimeZoneRules sharedDstRules = null;
        boolean allSlotsNamedZone = tzRules != null;
        if (hasPerSlotZones) {
            boolean allFixed = true;
            for (int j = 0; j < timeOverrideCount; j++) {
                final TimeZoneRules slotRules = slotTzRules.getQuick(j);
                if (slotRules != null && !slotRules.hasFixedOffset()) {
                    allFixed = false;
                    if (sharedDstRules == null) {
                        sharedDstRules = slotRules;
                    } else if (sharedDstRules != slotRules) {
                        // Distinct named DST zones can overlap during part of the year or DST skew.
                        return -1;
                    }
                }
            }
            if (allFixed) {
                slotFixedOffsets = new long[timeOverrideCount];
                for (int j = 0; j < timeOverrideCount; j++) {
                    final long slotNumOffset = slotNumericOffsets[j];
                    if (slotNumOffset != Long.MIN_VALUE) {
                        slotFixedOffsets[j] = slotNumOffset;
                    } else {
                        final TimeZoneRules slotRules = slotTzRules.getQuick(j);
                        slotFixedOffsets[j] = slotRules != null ? slotRules.getOffset(0) : 0L;
                    }
                }
            } else {
                // Verify every slot uses that same DST zone rather than mixing with a fixed offset.
                for (int j = 0; j < timeOverrideCount; j++) {
                    if (slotTzRules.getQuick(j) != sharedDstRules) {
                        return -1;
                    }
                }
                allSlotsNamedZone = true;
            }
        }

        final long day = timestampDriver.fromDays(1);
        final LongList tmp = new LongList();
        try {
            int pos = elemOff;
            for (int i = 0; i < elemCount; i++) {
                final long word = ir.getQuick(pos);
                final long tag = word & TAG_MASK;
                if (tag == TAG_SINGLE_VAR) {
                    final long ts = evaluateFixedExprAtZero(word);
                    if (DateVariableExpr.isDayLevel(word)) {
                        if (timeOverrideCount > 0) {
                            for (int j = 0; j < timeOverrideCount; j++) {
                                final int slot = toOff + j * 3;
                                long anchor = Math.addExact(ts, ir.getQuick(slot));
                                final boolean isNamedSlot;
                                if (slotFixedOffsets != null) {
                                    anchor = Math.subtractExact(anchor, slotFixedOffsets[j]);
                                    isNamedSlot = slotTzRules.getQuick(j) != null;
                                } else {
                                    isNamedSlot = allSlotsNamedZone;
                                }
                                emitReferenceInterval(anchor, ir.getQuick(slot + 1), isNamedSlot, tmp);
                            }
                        } else {
                            emitReferenceInterval(ts, day - 1, allSlotsNamedZone, tmp);
                        }
                    } else {
                        if (slotFixedOffsets != null) {
                            if (tzRules != null && !tzRules.hasFixedOffset()) {
                                return -1;
                            }
                            final long globalOffset = numericTzOffset != Long.MIN_VALUE
                                    ? numericTzOffset
                                    : (tzRules != null ? tzRules.getOffset(0) : 0L);
                            emitReferenceInterval(Math.subtractExact(ts, globalOffset), 0L, tzRules != null, tmp);
                        } else if (hasPerSlotZones && tzRules != sharedDstRules) {
                            // Point-in-time elements use the global timezone, not the slots' shared DST zone.
                            return -1;
                        } else {
                            emitReferenceInterval(ts, 0L, allSlotsNamedZone, tmp);
                        }
                    }
                    pos++;
                } else {
                    // Contiguous RANGE: no time override, duration, day filter, or named timezone.
                    final long endWord = ir.getQuick(pos + 1);
                    final long rangeLo = evaluateFixedExprAtZero(word);
                    final long end = evaluateFixedExprAtZero(endWord);
                    final long rangeHi = DateVariableExpr.isDayLevel(endWord) ? Math.addExact(end, day - 1) : end;
                    if (rangeLo <= rangeHi) {
                        tmp.add(rangeLo, rangeHi);
                    }
                    pos += 2;
                }
            }
        } catch (ArithmeticException e) {
            return -1;
        }
        if (tmp.size() > 2) {
            IntervalUtils.unionBracketExpandedIntervals(tmp, 0);
        }
        return Math.max(1, tmp.size() / 2);
    }

    private long evaluateFixedExprAtZero(long encoded) {
        final int varType = (int) ((encoded >>> DateVariableExpr.VAR_SHIFT) & 0x3);
        final long base = switch (varType) {
            case DateVariableExpr.VAR_YESTERDAY -> -timestampDriver.fromDays(1);
            case DateVariableExpr.VAR_TOMORROW -> timestampDriver.fromDays(1);
            default -> 0L;
        };
        final char offsetUnit = (char) ((encoded >>> DateVariableExpr.UNIT_SHIFT) & 0xFFFF);
        final int offsetValue = (int) (encoded & DateVariableExpr.OFFSET_MASK);
        return addFixedPeriodExact(base, offsetUnit, offsetValue);
    }

    private int evaluatePlain(LongList outIntervals, int outStart, int maxExpandedLeaves) {
        int mergedEnd = outStart;
        int pos = elemOff;
        boolean hasAppliedDuration = false;
        emptyRangeFallbackDay = Numbers.LONG_NULL;
        for (int i = 0; i < elemCount; i++) {
            final long word = ir.getQuick(pos);
            final long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                final int elementStart = outIntervals.size();
                if (!emitSingleVar(word, maxExpandedLeaves, outIntervals, outStart)) {
                    return -1;
                }
                if (timeOverrideCount == 0 || DateVariableExpr.isDayLevel(word)) {
                    hasAppliedDuration = true;
                }
                if (!hasPerSlotZones || !DateVariableExpr.isDayLevel(word)) {
                    applyElementSteps(outIntervals, elementStart);
                }
                pos++;
            } else if (tag == TAG_STATIC) {
                outIntervals.add(ir.getQuick(pos + 1), ir.getQuick(pos + 2));
                hasAppliedDuration = true;
                pos += 3;
            } else {
                hasRangeAppliedDuration = false;
                final long endWord = ir.getQuick(pos + 1);
                mergedEnd = emitRange(word, endWord, outIntervals, outStart, mergedEnd);
                if (mergedEnd < 0) {
                    return -1;
                }
                hasAppliedDuration |= hasRangeAppliedDuration;
                pos += 2;
            }
        }
        if (durationWordCount > 0 && !hasDurationWithExchange
                && !hasAppliedDuration && emptyRangeFallbackDay != Numbers.LONG_NULL
                && (ir.getQuick(IR_HEADER_INDEX) & HDR_HAS_STATIC_ELEMENT_BIT) == 0
                && !validateEmptyDayRangeDuration(emptyRangeFallbackDay, maxExpandedLeaves, outIntervals, outStart)) {
            return -1;
        }
        return mergedEnd;
    }

    private int evaluateWithStaticSegments(LongList outIntervals, int outStart, int maxExpandedLeaves) {
        assert !hasPerSlotZones;
        assert staticSegments != null;
        int mergedEnd = outStart;
        int pos = elemOff;
        int nextSegIdx = 0;
        final int segCount = staticSegments.size();
        StaticSegment nextSeg = staticSegments.getQuick(0);
        emptyRangeFallbackDay = Numbers.LONG_NULL;
        for (int i = 0; i < elemCount; i++) {
            if (nextSeg != null && pos == nextSeg.irOff) {
                final StaticSegment seg = nextSeg;
                final int segIdx = nextSegIdx;
                nextSegIdx++;
                nextSeg = nextSegIdx < segCount ? staticSegments.getQuick(nextSegIdx) : null;
                pos += seg.irCount * 3;
                i += seg.irCount - 1;
                if (seg.isPreIntersected) {
                    if (pendingSegStart == pendingSegEnd) {
                        pendingSegStart = segIdx;
                        pendingRawMinLo = seg.rawMinLo;
                        pendingRawMaxHi = seg.rawMaxHi;
                        hasPendingStaticOverlap = false;
                    } else {
                        if (!isSeparatedByGap(pendingRawMinLo, pendingRawMaxHi, seg.rawMinLo, seg.rawMaxHi)) {
                            hasPendingStaticOverlap = true;
                        }
                        pendingRawMinLo = Math.min(pendingRawMinLo, seg.rawMinLo);
                        pendingRawMaxHi = Math.max(pendingRawMaxHi, seg.rawMaxHi);
                    }
                    pendingSegEnd = segIdx + 1;
                    pendingRawStaticCount += seg.rawMergedCount;
                } else if (hasCalendarMergedPrefix) {
                    appendStaticSegment(outIntervals, seg);
                } else if (outIntervals.size() == outStart) {
                    appendStaticSegment(outIntervals, seg);
                    mergedEnd = outIntervals.size();
                } else if (mergedEnd == outStart && seg.rawMergedCount > (outIntervals.size() - outStart) / 2) {
                    mergedEnd = prependStaticSegment(outIntervals, outStart, seg);
                } else {
                    if (mergedEnd > outStart
                            && outIntervals.size() > mergedEnd
                            && seg.rawMergedCount > (outIntervals.size() - mergedEnd) / 2) {
                        final int mergedCount = IntervalUtils.unionAppendedIntervals(outIntervals, outStart, mergedEnd);
                        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                            rangeMergeIntervalCount += mergedCount;
                        }
                        mergedEnd = outIntervals.size();
                    }
                    appendStaticSegment(outIntervals, seg);
                }
                continue;
            }
            final long word = ir.getQuick(pos);
            final long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                final int elementStart = outIntervals.size();
                if (!emitSingleVar(word, maxExpandedLeaves, outIntervals, outStart)) {
                    return -1;
                }
                applyElementSteps(outIntervals, elementStart);
                pos++;
            } else if (tag == TAG_STATIC) {
                outIntervals.add(ir.getQuick(pos + 1), ir.getQuick(pos + 2));
                pos += 3;
            } else {
                final long endWord = ir.getQuick(pos + 1);
                mergedEnd = emitRange(word, endWord, outIntervals, outStart, mergedEnd);
                if (mergedEnd == RANGE_FALLBACK_RAW) {
                    outIntervals.setPos(outStart);
                    evaluatedWorkUnits = 0;
                    hasCalendarMergedPrefix = false;
                    emptyRangeFallbackDay = Numbers.LONG_NULL;
                    pendingSegStart = 0;
                    pendingSegEnd = 0;
                    pendingRawStaticCount = 0;
                    hasPendingStaticOverlap = false;
                    return evaluatePlain(outIntervals, outStart, maxExpandedLeaves);
                }
                if (mergedEnd < 0) {
                    return -1;
                }
                pos += 2;
            }
        }
        assert nextSegIdx == segCount;
        return mergedEnd;
    }

    private long fixedSubDayTimeOfDay(long encoded) {
        final char unit = (char) ((encoded >>> DateVariableExpr.UNIT_SHIFT) & 0xFFFF);
        final int offsetValue = (int) (encoded & DateVariableExpr.OFFSET_MASK);
        return switch (unit) {
            case 'n' -> ColumnType.isTimestampNano(timestampDriver.getTimestampType())
                    ? Math.floorMod((long) offsetValue, timestampDriver.fromDays(1))
                    : Math.floorMod(offsetValue / 1000L, timestampDriver.fromDays(1));
            case 'u' -> Math.floorMod((long) offsetValue, Micros.DAY_MICROS) * timestampDriver.fromMicros(1);
            case 'T' -> Math.floorMod((long) offsetValue, 86_400_000L) * timestampDriver.fromMillis(1);
            case 's' -> Math.floorMod((long) offsetValue, 86_400L) * timestampDriver.fromSeconds(1);
            case 'm' -> Math.floorMod((long) offsetValue, 1_440L) * timestampDriver.fromMinutes(1);
            default -> {
                assert unit == 'h' : "unexpected sub-day unit: " + unit;
                yield Math.floorMod((long) offsetValue, 24L) * timestampDriver.fromHours(1);
            }
        };
    }

    private int flushCalendarPrefix(LongList out, int outStart) {
        final int calUnion = IntervalUtils.applyTickCalendarFilter(
                timestampDriver,
                exchangeSchedule,
                out,
                outStart,
                out.size()
        );
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            calendarUnionIntervalCount += calUnion;
        }
        if (canApplyCalendarDurationEarly
                && out.size() > outStart
                && !IntervalUtils.applyMonotoneForwardFixedDuration(out, outStart, fixedDurationDelta, fixedDurationMaxTimestamp)) {
            failTimestampOverflow(out, outStart);
            return -1;
        }
        checkIntervalLimit(out, outStart, "Date range expansion");
        return out.size();
    }

    private int flushCalendarPrefixWithPendingStatic(LongList out, int outStart) {
        assert out.size() > outStart;
        final int calUnion = IntervalUtils.applyTickCalendarFilter(
                timestampDriver,
                exchangeSchedule,
                out,
                outStart,
                out.size()
        );
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            calendarUnionIntervalCount += calUnion;
        }
        final int mergedEnd = foldPendingPreIntersectedSegments(out, outStart, out.size(), false, false, true);
        assert mergedEnd >= outStart;
        if (canApplyCalendarDurationEarly
                && mergedEnd > outStart
                && !IntervalUtils.applyMonotoneForwardFixedDuration(out, outStart, fixedDurationDelta, fixedDurationMaxTimestamp)) {
            failTimestampOverflow(out, outStart);
            return -1;
        }
        checkIntervalLimit(out, outStart, "Date range expansion");
        return out.size();
    }

    private int flushCalendarRangeBatch(LongList out, int outStart, int mergedEnd) {
        if (out.size() > mergedEnd + 2) {
            final int tailMergedCount = IntervalUtils.unionAppendedIntervals(out, mergedEnd, mergedEnd);
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                rangeMergeIntervalCount += tailMergedCount;
            }
        }
        if (out.size() > mergedEnd) {
            final int calUnion = IntervalUtils.applyTickCalendarFilter(
                    timestampDriver,
                    exchangeSchedule,
                    out,
                    mergedEnd,
                    out.size()
            );
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                calendarUnionIntervalCount += calUnion;
            }
            if (canApplyCalendarDurationEarly
                    && out.size() > mergedEnd
                    && !IntervalUtils.applyMonotoneForwardFixedDuration(out, mergedEnd, fixedDurationDelta, fixedDurationMaxTimestamp)) {
                failTimestampOverflow(out, outStart);
                return -1;
            }
        }
        if (mergedEnd > outStart && out.size() > mergedEnd) {
            final int prefixMergedCount = IntervalUtils.unionAppendedIntervals(out, outStart, mergedEnd);
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                rangeMergeIntervalCount += prefixMergedCount;
            }
        }
        mergedEnd = out.size();
        if (pendingSegStart < pendingSegEnd) {
            mergedEnd = foldPendingPreIntersectedSegments(out, outStart, mergedEnd, canApplyCalendarDurationEarly, false, true);
            if (mergedEnd < 0) {
                return -1;
            }
        }
        checkIntervalLimit(out, outStart, "Date range expansion");
        return mergedEnd;
    }

    private int foldPendingPreIntersectedSegments(
            LongList out,
            int outStart,
            int mergedEnd,
            boolean isEarlyDurationApplied,
            boolean isLastMergeDeferred,
            boolean isRecordedAsRangeMerge
    ) {
        assert staticSegments != null;
        assert out.size() == mergedEnd;
        int lastNonEmpty = -1;
        if (isLastMergeDeferred) {
            for (int s = pendingSegEnd - 1; s >= pendingSegStart; s--) {
                final StaticSegment seg = staticSegments.getQuick(s);
                if (seg.isPreIntersected && seg.intervals.size() > 0) {
                    lastNonEmpty = s;
                    break;
                }
            }
        }
        for (int s = pendingSegStart; s < pendingSegEnd; s++) {
            final StaticSegment seg = staticSegments.getQuick(s);
            if (!seg.isPreIntersected) {
                continue;
            }
            final LongList segIntervals = seg.intervals;
            assert segIntervals != null;
            final int segSize = segIntervals.size();
            if (segSize == 0) {
                continue;
            }
            if (mergedEnd == outStart) {
                out.add(segIntervals);
                if (isEarlyDurationApplied
                        && !IntervalUtils.applyMonotoneForwardFixedDuration(out, outStart, fixedDurationDelta, fixedDurationMaxTimestamp)) {
                    failTimestampOverflow(out, outStart);
                    return -1;
                }
                mergedEnd = out.size();
                continue;
            }
            final int mergeBoundary;
            if (!isEarlyDurationApplied && segSize > mergedEnd - outStart) {
                mergeBoundary = prependIntervals(out, outStart, segIntervals);
            } else {
                mergeBoundary = mergedEnd;
                out.add(segIntervals);
                if (isEarlyDurationApplied
                        && !IntervalUtils.applyMonotoneForwardFixedDuration(out, mergeBoundary, fixedDurationDelta, fixedDurationMaxTimestamp)) {
                    failTimestampOverflow(out, outStart);
                    return -1;
                }
            }
            if (s == lastNonEmpty) {
                mergedEnd = mergeBoundary;
                break;
            }
            final int mergeCount = IntervalUtils.unionAppendedIntervals(out, outStart, mergeBoundary);
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                if (isRecordedAsRangeMerge) {
                    rangeMergeIntervalCount += mergeCount;
                } else {
                    calendarUnionIntervalCount += mergeCount;
                }
            }
            mergedEnd = out.size();
        }
        pendingSegStart = pendingSegEnd;
        pendingRawStaticCount = 0;
        hasPendingStaticOverlap = false;
        return mergedEnd;
    }

    private boolean hasBridgeableStaticIntervals(LongList staticIntervals, int emptyCount, int singleVarCount, int rangeCount) {
        final int runCount = staticIntervals.size() / 2;
        if (emptyCount > 0 || runCount <= 1 || rangeCount > 0 || durationWordCount > 0) {
            return true;
        }
        final long day = timestampDriver.fromDays(1);
        final long maxSpanPerVar = tzRules != null && !tzRules.hasFixedOffset() ? 2L * day : day;
        long wholeSpans = 0;
        long remainder = 0;
        for (int i = 2, n = staticIntervals.size(); i < n; i += 2) {
            // Unioned non-empty runs are strictly separated (nextLo > prevHi + 1), so the
            // unsigned difference is the exact uncovered gap across the full signed long range.
            final long gap = (staticIntervals.getQuick(i) - 1) - staticIntervals.getQuick(i - 1);
            wholeSpans += Long.divideUnsigned(gap, maxSpanPerVar);
            remainder += Long.remainderUnsigned(gap, maxSpanPerVar);
            if (remainder >= maxSpanPerVar) {
                wholeSpans++;
                remainder -= maxSpanPerVar;
            }
            if (wholeSpans > singleVarCount || (wholeSpans == singleVarCount && remainder > 0)) {
                return false;
            }
        }
        return true;
    }

    private boolean isRangeDurationOverflowFree(long startDay, long endDay, boolean isBusinessDay) {
        assert !hasDurationWithExchange;
        if (durationWordCount == 0) {
            return true;
        }
        assert hasFixedDurationDelta && fixedDurationDelta >= 0L;
        long firstDay = startDay;
        long lastDay = endDay;
        if (isBusinessDay) {
            final int firstDow = timestampDriver.getDayOfWeek(firstDay);
            if (firstDow == SATURDAY) {
                firstDay = timestampDriver.addDays(firstDay, 2);
            } else if (firstDow == SUNDAY) {
                firstDay = timestampDriver.addDays(firstDay, 1);
            }
            final int lastDow = timestampDriver.getDayOfWeek(lastDay);
            if (lastDow == SATURDAY) {
                lastDay = timestampDriver.addDays(lastDay, -1);
            } else if (lastDow == SUNDAY) {
                lastDay = timestampDriver.addDays(lastDay, -2);
            }
            assert firstDay <= lastDay;
        }
        return firstDay + minTimeOffset >= fixedDurationMinTimestamp
                && lastDay + maxTimeOffset <= fixedDurationMaxTimestamp;
    }

    private boolean isRangeFixedOffsetOverflowFree(long startDay, long endDay, long dayTicks) {
        if (hasPerSlotZones || fixedTzOffset == Long.MIN_VALUE) {
            return false;
        }
        final long safeLo = fixedTzOffset > 0L ? Long.MIN_VALUE + 1L + fixedTzOffset : Long.MIN_VALUE + 1L;
        final long safeHi = fixedTzOffset < 0L ? Long.MAX_VALUE + fixedTzOffset : Long.MAX_VALUE - 1L;
        if (durationWordCount == 0 || hasDurationWithExchange) {
            return startDay >= safeLo && endDay + (dayTicks - 1L) <= safeHi;
        }
        if (!hasFixedDurationDelta || fixedDurationDelta <= 0L) {
            return false;
        }
        return isRangeDurationOverflowFree(startDay, endDay, false)
                && startDay + minTimeOffset >= safeLo
                && (endDay + maxTimeOffset) + (fixedDurationDelta - 1L) <= safeHi;
    }

    private int maxExpandedLeaves() {
        return IntervalUtils.maxExpandedLeaves(configuration, configuration.getSqlIntervalMaxIntervalsAfterMerge());
    }

    /**
     * Parses the expression the same way as a bind variable, against the captured "now", and fails
     * with the parser's error, or, where {@link IntervalUtils#isTickEvaluationLenient} holds,
     * appends nothing.
     */
    private void parse(LongList outIntervals) {
        final int outStart = outIntervals.size();
        try {
            IntervalUtils.parseTickExpr(
                    timestampDriver,
                    configuration,
                    expression,
                    0,
                    expression.length(),
                    position,
                    outIntervals,
                    parseSink,
                    now,
                    isLenient ? checks | IntervalUtils.TICK_CHECK_LENIENT_INTERVAL_LIMIT : checks,
                    circuitBreaker
            );
        } catch (SqlException e) {
            outIntervals.setPos(outStart);
            if (isLenient) {
                return;
            }
            throw tickParseException(e);
        }
    }

    /**
     * Parses the expression as its bind variable, with each date of the list keeping its own extent,
     * see {@link #HDR_PARSE_FIRST_BIT}, and returns true, or fails with the error of the parser at its
     * position. Where {@link IntervalUtils#isTickEvaluationLenient} holds, it parses with the interval
     * limit too, which bounds the parse, and where the parse fails, it drops what the parse appended and
     * returns false, so that the IR evaluates the expression.
     */
    private boolean parseFirst(LongList outIntervals) {
        final int outStart = outIntervals.size();
        try {
            IntervalUtils.parseTickExpr(
                    timestampDriver,
                    configuration,
                    expression,
                    0,
                    expression.length(),
                    position,
                    outIntervals,
                    parseSink,
                    now,
                    isLenient ? checks | IntervalUtils.TICK_CHECK_INTERVAL_LIMIT : checks,
                    true,
                    circuitBreaker
            );
            return true;
        } catch (SqlException e) {
            outIntervals.setPos(outStart);
            if (isLenient) {
                return false;
            }
            throw tickParseException(e);
        }
    }

    private int prependStaticSegment(LongList out, int outStart, StaticSegment seg) {
        if (seg.intervals != null) {
            return prependIntervals(out, outStart, seg.intervals);
        }
        final int dynLen = out.size() - outStart;
        final int staticLen = seg.rawMergedCount * 2;
        assert staticLen == seg.irCount * 2;
        out.setPos(outStart + staticLen + dynLen);
        out.arrayCopy(outStart, outStart + staticLen, dynLen);
        int dst = outStart;
        for (int p = seg.irOff, end = seg.irOff + seg.irCount * 3; p < end; p += 3) {
            out.setQuick(dst++, ir.getQuick(p + 1));
            out.setQuick(dst++, ir.getQuick(p + 2));
        }
        assert dst == outStart + staticLen;
        return outStart + staticLen;
    }

    private CairoException tickEvaluationException(int pos) {
        return (checks & IntervalUtils.TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER) != 0
                ? CairoException.partitionManipulationRecoverable().position(pos)
                : CairoException.nonCritical().position(pos);
    }

    private CairoException tickParseException(SqlException e) {
        final boolean isRecoverable = e.isWalRecoverable()
                || (e.isTickEvalLimit() && (checks & IntervalUtils.TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER) != 0);
        return (isRecoverable
                ? CairoException.partitionManipulationRecoverable()
                : CairoException.nonCritical())
                .position(e.getPosition()).put(e.getFlyweightMessage());
    }

    /**
     * Sorts and merges the intervals from {@code outStart} on, where those before {@code mergedEnd}
     * are the output of the last merge, see {@link IntervalUtils#unionAppendedIntervals}, and fails
     * when more of them remain than the limit, as the parser does after each day of a date variable
     * range, and at the end. Without the interval limit check, it only merges.
     *
     * @return the number of intervals that the merge sorted, merged, moved or compared
     */
    private int unionAndCheckLimit(LongList out, int outStart, int mergedEnd, String expansion) {
        final int mergeCount = IntervalUtils.unionAppendedIntervals(out, outStart, mergedEnd);
        checkIntervalLimit(out, outStart, expansion);
        return mergeCount;
    }

    private void validate0(long now, LongList outIntervals) throws SqlException {
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            validateCallCount.incrementAndGet();
        }
        this.now = now;
        isLenient = false;
        checks = IntervalUtils.TICK_CHECK_INTERVAL_LIMIT;
        try {
            evaluate(outIntervals);
        } catch (CairoException e) {
            if (e.isInterruption()) {
                throw e;
            }
            throw SqlException.$(e.getPosition(), e.getFlyweightMessage());
        } finally {
            checks = IntervalUtils.TICK_CHECK_ALL;
        }
    }

    /**
     * Checks that the list duration does not overflow the timestamp range on an empty day-level
     * range's fallback day. Because {@link DateExpressionEvaluator#safeAdd} preserves timestamp
     * order across every unit, checking {@code minTimeOffset} and {@code maxTimeOffset} covers
     * every time override in O(durationStepCount).
     */
    private boolean validateEmptyDayRangeDuration(long dayStart, int maxExpandedLeaves, LongList out, int outStart) {
        final int callCount = timeOverrideCount == 0 || maxTimeOffset == minTimeOffset ? 1 : 2;
        if (durationStepCount > 1
                && !chargeWorkUnits((long) callCount * durationStepCount, maxExpandedLeaves, out, outStart)) {
            return false;
        }
        if (timeOverrideCount == 0) {
            if (applyDuration(dayStart) == Numbers.LONG_NULL) {
                return failTimestampOverflow(out, outStart);
            }
            return true;
        }
        if (applyDuration(dayStart + minTimeOffset) == Numbers.LONG_NULL) {
            return failTimestampOverflow(out, outStart);
        }
        if (maxTimeOffset != minTimeOffset && applyDuration(dayStart + maxTimeOffset) == Numbers.LONG_NULL) {
            return failTimestampOverflow(out, outStart);
        }
        return true;
    }

    private long validationNow(@Nullable SqlExecutionContext executionContext) {
        final boolean isNano = ColumnType.isTimestampNano(timestampDriver.getTimestampType());
        if (executionContext != null) {
            return isNano ? executionContext.getNanosecondTimestamp() : executionContext.getMicrosecondTimestamp();
        }
        return isNano ? configuration.getNanosecondClock().getTicks() : configuration.getMicrosecondClock().getTicks();
    }

    private static final class StaticSegment {
        final @Nullable LongList intervals;
        final int irCount;
        final int irOff;
        final boolean isPreIntersected;
        final long rawMaxHi;
        final long rawMinLo;
        final int rawMergedCount;

        StaticSegment(
                int irOff,
                int irCount,
                boolean isPreIntersected,
                @Nullable LongList intervals,
                int rawMergedCount,
                long rawMinLo,
                long rawMaxHi
        ) {
            this.irOff = irOff;
            this.irCount = irCount;
            this.isPreIntersected = isPreIntersected;
            this.intervals = intervals;
            this.rawMergedCount = rawMergedCount;
            this.rawMinLo = rawMinLo;
            this.rawMaxHi = rawMaxHi;
        }
    }
}
