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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TickCalendarService;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Chars;
import io.questdb.std.FiberLocal;
import io.questdb.std.Interval;
import io.questdb.std.LongGroupSort;
import io.questdb.std.LongList;
import io.questdb.std.LongLongHashSet;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectStackPool;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.FlyweightCharSequence;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

public final class IntervalUtils {
    public static final int HI_INDEX = 1;
    public static final int LO_INDEX = 0;
    public static final int OPERATION_PERIOD_TYPE_ADJUSTMENT_INDEX = 2;
    public static final int PERIOD_COUNT_INDEX = 3;
    public static final int STATIC_LONGS_PER_DYNAMIC_INTERVAL = 4;
    /**
     * Makes {@link #parseTickExpr} fail on an expansion with more intervals than
     * {@code cairo.sql.interval.max.intervals.after.merge} after merging.
     */
    public static final int TICK_CHECK_INTERVAL_LIMIT = 1 << 1;
    /**
     * Makes {@link #parseTickExpr} stop lenient evaluations (such as WAL apply, views and compile
     * probes) at a safety multiple of {@code cairo.sql.interval.max.intervals.after.merge}.
     */
    public static final int TICK_CHECK_LENIENT_INTERVAL_LIMIT = 1 << 3;
    /**
     * Makes {@link #parseTickExpr} fail on date variables ({@code $now}, {@code $today},
     * {@code $yesterday}, {@code $tomorrow}), for contexts that disallow non-deterministic
     * functions such as materialized and live view refreshes.
     */
    public static final int TICK_CHECK_NO_DATE_VARIABLES = 1 << 2;
    /**
     * Makes {@link #parseTickExpr} fail on a date variable range that starts after it ends.
     * Without it, such a range adds no interval.
     */
    public static final int TICK_CHECK_RANGE_ORDER = 1;
    /**
     * Marks strict WAL partition-filter TICK failures as WAL-recoverable (reversed date-variable
     * ranges, interval/leaf caps, timestamp range overflows, and unvalidated non-constant
     * {@code EqTimestampStrFunction} parse errors) so WAL apply of
     * {@code ALTER TABLE ... PARTITION WHERE} fails closed without changing partitions or
     * suspending the table.
     */
    public static final int TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER = 1 << 4;
    public static final int TICK_CHECK_ALL = TICK_CHECK_RANGE_ORDER | TICK_CHECK_INTERVAL_LIMIT;
    /**
     * Default TICK evaluation mode: follows {@link SqlExecutionContext#isBackgroundJob()} and
     * {@link SqlExecutionContext#isCompileProbe()}.
     */
    public static final byte TICK_EVAL_DEFAULT = 0;
    /**
     * Defers only {@link #TICK_CHECK_RANGE_ORDER} while keeping syntax, timezone, interval-limit,
     * and overflow checks strict. Partition filter compilation sets this for WAL client compile
     * and {@code /api/v1/sql/validate}.
     */
    public static final byte TICK_EVAL_DEFER_RANGE_ORDER = 2;
    /**
     * Forces strict TICK evaluation regardless of {@link SqlExecutionContext#isBackgroundJob()} or
     * {@link SqlExecutionContext#isCompileProbe()}. Partition filter compilation sets this for
     * synchronous non-WAL execution and WAL apply so a bad predicate never becomes match-all under
     * {@code NOT IN}.
     */
    public static final byte TICK_EVAL_STRICT = 1;

    static final int CIRCUIT_BREAKER_CHAR_MASK = 0x3FFF;
    static final int CIRCUIT_BREAKER_PART_MASK = 0x3FF;
    // Day filter bitmask constants (bit 0 = Monday, bit 6 = Sunday)
    static final int DAY_FILTER_WORKDAY = 0x1F; // Mon-Fri
    // Multiplier on the interval cap for disjoint intervals dropped by local steps (day filters,
    // DST spring-forward gaps and $now clips): a single-day filter like #mon can legitimately drop
    // up to 6 non-matching days per matching day plus 6 on each boundary (at most 12 * max).
    static final long DROPPED_INTERVAL_LIMIT_MULTIPLIER = 12L;
    static final String MAX_EXPANDED_LEAVES_ERROR_PREFIX = "Interval expansion exceeds maximum leaf count";
    static final int PRE_INTERSECT_OK = 1;
    static final int PRE_INTERSECT_OVERFLOW = -1;
    static final int PRE_INTERSECT_SKIPPED = 0;

    private static final int COMPILE_DURATION_OVERSIZED = -2;
    private static final int COMPILE_DURATION_UNKNOWN_UNIT = -1;
    private static final int COMPILE_FALLBACK_PARSE = -1;
    private static final int COMPILE_IR = 1;
    private static final int COMPILE_IR_PER_SLOT_ZONE = 2;
    private static final int COMPILE_NONE = 0;
    private static final int COMPILE_OWN_EXTENT_OVERFLOW = -2;
    // Duration handling modes for parseIntervalSuffix() / parseRange()
    private static final int DURATION_ANY_FORMAT_ONLY = 3;
    private static final int DURATION_APPLY = 0;
    private static final int DURATION_SKIP = 2;
    private static final int DURATION_VALIDATE_ONLY = 1;
    private static final int FRIDAY = 5;
    // Safety multiplier on the interval cap for lenient non-IR evaluations so legitimate calendar
    // drift (e.g. February 28/29 days to March 31 days) succeeds while runaway expansions stop.
    private static final long LENIENT_INTERVAL_LIMIT_MULTIPLIER = 8L;
    // Sentinel for knownLimit passed to dropped-interval checks when the caller has not read it.
    private static final long LIMIT_UNREAD = -1L;
    // Caps retained BracketLevel entries per pooled BracketExpansionCache (matches default
    // maxBracketDepth=8, covering realistic bracket depths while bounding idle fiber memory).
    private static final int MAX_RETAINED_BRACKET_LEVELS = 8;
    // Caps total retained capacity of BracketLevel.numericRanges per pooled BracketExpansionCache
    // (512 longs = 4 KiB, equal to 8 levels x 64 longs): covers all distinct non-adjacent revisited
    // numeric brackets under default maxIntervalsAfterMerge=1024 without raising peak idle memory.
    private static final int MAX_RETAINED_CACHE_NUMERIC_RANGES_CAPACITY = 512;
    // Caps total retained BracketLevel.slots across all levels of a pooled BracketExpansionCache
    // (256 slots, equal to 8 levels x 32 slots): covers revisited 4+ day intraday schedules (48
    // half-hourly, 96 quarter-hourly, 144 10-minute slots) without raising peak idle fiber memory.
    private static final int MAX_RETAINED_CACHE_TIME_LIST_SLOTS = 256;
    // Caps retained capacity of MergeRange.droppedIntervals (32,768 longs = 256 KiB): the legal
    // default dropped-interval cap is DROPPED_INTERVAL_LIMIT_MULTIPLIER * 1024 = 12,288 intervals
    // (24,576 longs), and LongList's power-of-2 doubling from 16 allocates 32,768 longs to hold it.
    private static final int MAX_RETAINED_DROPPED_SCRATCH_CAPACITY = 32_768;
    // Caps retained capacity of compile, exchange-filter, union and time-suffix scratch LongLists
    // (4096 longs = 32 KiB, sufficient for default maxIntervalsAfterMerge=1024 + mergeThreshold=256
    // + sort stack without reallocating).
    private static final int MAX_RETAINED_SCRATCH_CAPACITY = 4096;
    // Caps retained capacity of TimeListSlot.slotSuffix.variableParts (16 longs = 128 B): fixed
    // durations allocate no list, ;1y6M15d uses 6 longs, and 16 longs cover 3 alternating
    // calendar/fixed groups while bounding nested slot x level x cache retention.
    private static final int MAX_RETAINED_SLOT_VARIABLE_PARTS_CAPACITY = 16;
    // Day of week constants (Monday=1, Sunday=7, matching TimestampDriver.getDayOfWeek())
    private static final int MONDAY = 1;
    // Bitmask flags returned by expandDateVariableRange()
    private static final int RANGE_CALENDAR_DURATION_APPLIED = 128;
    private static final int RANGE_CALENDAR_DURATION_UNAPPLIED = 256;
    private static final int RANGE_DAY_ITERATED = 512;
    private static final int RANGE_EMPTY_DAY_RANGE = 8;
    private static final int RANGE_EMPTY_DAY_RANGE_WITH_CALENDAR = 16;
    private static final int RANGE_GLOBAL_TZ_USED = 1;
    private static final int RANGE_SUFFIX_DURATION_APPLIED = 64;
    private static final int RANGE_SUFFIX_DURATION_USED = 4;
    private static final int RANGE_SUFFIX_TIME_USED = 2;
    private static final int RANGE_SUFFIX_TIME_WITHOUT_DURATION = 32;
    private static final int SATURDAY = 6;
    private static final int SUNDAY = 7;
    private static final int DAY_FILTER_WEEKEND = (1 << (SATURDAY - 1)) | (1 << (SUNDAY - 1)); // Sat-Sun
    private static final int THURSDAY = 4;
    private static final int TUESDAY = 2;
    private static final int WEDNESDAY = 3;
    // Test-only observability counters gated on ParanoiaState.TICK_EXPR_PARANOIA_MODE so
    // production builds (which run with -ea) eliminate all counter updates via C2 constant folding.
    private static final AtomicLong compileStaticMergeIntervalCount = new AtomicLong();
    private static final AtomicLong compileTickExprCallCount = new AtomicLong();
    private static final AtomicLong dateVarRangeMergeIntervalCount = new AtomicLong();
    private static final AtomicLong droppedMergeIntervalCount = new AtomicLong();
    private static final AtomicLong durationValidateCallCount = new AtomicLong();
    private static final AtomicLong finalMergeSortedIntervalCount = new AtomicLong();
    private static final AtomicLong repeatCapScanIterationCount = new AtomicLong();
    private static final AtomicLong staticElementCompileCallCount = new AtomicLong();
    private static final AtomicLong staticOwnExtentMergeIntervalCount = new AtomicLong();
    private static final AtomicLong timeSuffixValidateCallCount = new AtomicLong();
    private static final AtomicLong unionRangeMergeIntervalCount = new AtomicLong();
    private static final FiberLocal<ObjectStackPool<BracketExpansionCache>> tlBracketCaches =
            new FiberLocal<>(() -> new ObjectStackPool<>(BracketExpansionCache::new, 2));
    // compileTickExpr thread-locals (3 sinks + 2 LongLists + 1 LongLongHashSet):
    //   tlCompileDateVarElements — the date variable elements of the date list being compiled, by
    //                              their IR words
    //   tlCompileSink1  — day-filter stripping (effectiveSeq)
    //   tlCompileSink2  — time override parsing (parseSink)
    //   tlCompileSink3  — bracket expansion inside static elements (expansionSink)
    //   tlCompileStaticIntervals — the static intervals of the date list being compiled, with the
    //                              day filter and the time zone applied
    //   tlCompileTmp    — scratch list for intermediate parsing and CompiledTickExpression.validate()
    private static final FiberLocal<LongLongHashSet> tlCompileDateVarElements = new FiberLocal<>(
            () -> new LongLongHashSet(16, 0.5, Long.MIN_VALUE, LongLongHashSet.LONG_LONG_STRATEGY)
    );
    private static final FiberLocal<StringSink> tlCompileSink1 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<StringSink> tlCompileSink2 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<StringSink> tlCompileSink3 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<LongList> tlCompileStaticIntervals = new FiberLocal<>(LongList::new);
    private static final FiberLocal<LongList> tlCompileTmp = new FiberLocal<>(LongList::new);
    private static final FiberLocal<StringSink> tlDateVarSink = new FiberLocal<>(StringSink::new);
    // Scratch [safeLocalLo, safeLocalHi, offset] buffer for uncached localIntervalsToUtc() calls without a caller cache
    private static final FiberLocal<long[]> tlDstRunBuf = new FiberLocal<>(() -> new long[3]);
    private static final FiberLocal<FlyweightCharSequence> tlExchangeCs = new FiberLocal<>(FlyweightCharSequence::new);
    private static final FiberLocal<LongList> tlExchangeFilterTemp = new FiberLocal<>(LongList::new);
    private static final FiberLocal<ObjectStackPool<StringSink>> tlExpansionSinks =
            new FiberLocal<>(() -> new ObjectStackPool<>(StringSink::new, 2));
    // the merge ranges of the expansions that run at once: a date list, and the time part that an
    // element of it checks, see validateTimeSuffix()
    private static final FiberLocal<ObjectStackPool<MergeRange>> tlMergeRanges =
            new FiberLocal<>(() -> new ObjectStackPool<>(MergeRange::new, 2));
    private static final FiberLocal<ObjectStackPool<ParsedIntervalSuffix>> tlParsedSuffixes =
            new FiberLocal<>(() -> new ObjectStackPool<>(ParsedIntervalSuffix::new, 2));
    private static final FiberLocal<ObjectStackPool<PendingSteps>> tlPendingSteps =
            new FiberLocal<>(() -> new ObjectStackPool<>(PendingSteps::new, 4));
    private static final FiberLocal<StringSink> tlSink1 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<StringSink> tlSink2 = new FiberLocal<>(StringSink::new);
    // the intervals of the time part of a date list that validateTimeSuffix() parses and drops
    private static final FiberLocal<LongList> tlTimeSuffixIntervals = new FiberLocal<>(LongList::new);
    // Scratch output buffer for out-of-order merges in unionAppendedIntervals() so out never grows
    // past its pre-merge size during incremental unions.
    private static final FiberLocal<LongList> tlUnionScratch = new FiberLocal<>(LongList::new);

    /**
     * Exposes {@link MergeRange#absorbDroppedIntervals(LongList, int, long)} to tests that live
     * outside this package.
     *
     * @param dropped    interval list whose prefix {@code [0, mergedLim)} is sorted, disjoint, and
     *                   non-adjacent, followed by appended intervals {@code [mergedLim, size)}
     * @param mergedLim  end index (even, positive) of the merged prefix
     * @param maxDropped maximum allowed disjoint dropped intervals
     * @return {@code 1} when the union is proven to exceed {@code maxDropped}, {@code 0} when all
     * appended intervals were absorbed within {@code maxDropped}, or {@code -1} when unabsorbed
     * intervals remain and require {@link #unionAppendedIntervals(LongList, int, int)}
     */
    @TestOnly
    public static int absorbDroppedIntervalsForTesting(LongList dropped, int mergedLim, long maxDropped) {
        return MergeRange.absorbDroppedIntervals(dropped, mergedLim, maxDropped);
    }

    /**
     * Formats a timestamp as "YYYY-MM-DD" into the given sink.
     *
     * @param timestampDriver the timestamp driver for extracting date parts
     * @param timestamp       the timestamp to format
     * @param sink            the sink to write to
     */
    public static void appendDate(TimestampDriver timestampDriver, long timestamp, CharSink<?> sink) {
        int year = timestampDriver.getYear(timestamp);
        int month = timestampDriver.getMonthOfYear(timestamp);
        int day = timestampDriver.getDayOfMonth(timestamp);

        MicrosFormatUtils.appendYear000(sink, year);
        sink.putAscii('-');
        MicrosFormatUtils.append0(sink, month);
        sink.putAscii('-');
        MicrosFormatUtils.append0(sink, day);
    }

    /**
     * Formats a timestamp with full precision (microseconds or nanoseconds depending on driver).
     * Uses the driver's native append method to ensure correct precision is preserved.
     * Used for $now which preserves time component with full sub-second precision.
     */
    public static void appendDateTime(TimestampDriver timestampDriver, long timestamp, CharSink<?> sink) {
        // Use the driver's append method which formats with correct precision
        // (microseconds for TIMESTAMP_MICRO, nanoseconds for TIMESTAMP_NANO)
        timestampDriver.append(sink, timestamp);
    }

    public static void applyLastEncodedInterval(TimestampDriver timestampDriver, LongList intervals) {
        int index = intervals.size() - 4;
        long lo = decodeIntervalLo(intervals, index);
        long hi = decodeIntervalHi(intervals, index);
        int period = decodePeriod(intervals, index);
        char periodType = decodePeriodType(intervals, index);
        int count = decodePeriodCount(intervals, index);

        intervals.setPos(index);
        if (periodType == PeriodType.NONE) {
            intervals.extendAndSet(index + 1, hi);
            intervals.setQuick(index, lo);
            return;
        }
        apply(timestampDriver, intervals, lo, hi, period, periodType, count);
    }

    /**
     * Pre-parses a tick expression containing date variables and returns a
     * {@link CompiledTickExpression} with all suffix data pre-parsed so that
     * runtime evaluation uses only long arithmetic (no string parsing).
     * <p>
     * When the IR cannot represent or bound the expression, see {@link #compileMode}, or its
     * duration has a unit that the timestamp driver does not add, the returned expression parses
     * it with {@link #parseTickExpr} at every evaluation instead, the same way as a bind variable.
     * This method rejects only the errors that building the IR finds. SQL that a user compiles
     * also calls {@link CompiledTickExpression#validate}, which rejects an expression without IR
     * that does not parse, and one with too many intervals, either form.
     *
     * @param timestampDriver the timestamp driver determining precision
     * @param configuration   the Cairo configuration
     * @param seq             the tick expression string
     * @param lo              start index (inclusive) within seq
     * @param lim             end index (exclusive) within seq
     * @param position        source position for error reporting
     * @return a compiled expression that can be re-evaluated with different "now" values
     * @throws SqlException if the expression is structurally invalid, or if a date list yields more
     *                      intervals than the interval cap
     *                      ({@code cairo.sql.interval.max.intervals.after.merge}) allows
     */
    public static CompiledTickExpression compileTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position
    ) throws SqlException {
        return compileTickExpr(timestampDriver, configuration, seq, lo, lim, position, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    public static CompiledTickExpression compileTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            compileTickExprCallCount.incrementAndGet();
        }
        StringSink sink = tlCompileSink1.get();
        sink.clear();
        final LongList tmp = acquireCompileTmp();
        try {
            return compileTickExpr0(timestampDriver, configuration, seq, lo, lim, position, sink, tmp, circuitBreaker);
        } finally {
            releaseCompileTmp(tmp);
        }
    }

    public static long decodeIntervalHi(LongList out, int index) {
        return out.getQuick(index + HI_INDEX);
    }

    public static long decodeIntervalLo(LongList out, int index) {
        return out.getQuick(index + LO_INDEX);
    }

    public static int decodePeriod(LongList intervals, int index) {
        return Numbers.decodeLowInt(intervals.getQuick(index + PERIOD_COUNT_INDEX));
    }

    public static int decodePeriodCount(LongList intervals, int index) {
        return Numbers.decodeHighInt(intervals.getQuick(index + PERIOD_COUNT_INDEX));
    }

    public static char decodePeriodType(LongList intervals, int index) {
        int pts = Numbers.decodeHighShort(
                Numbers.decodeLowInt(
                        intervals.getQuick(index + OPERATION_PERIOD_TYPE_ADJUSTMENT_INDEX)
                )
        );
        return (char) (pts - (int) Short.MIN_VALUE);
    }

    public static void encodeInterval(
            long lo,
            long hi,
            int period,
            char periodType,
            int periodCount,
            short operation,
            LongList out
    ) {
        encodeInterval(
                lo,
                hi,
                period,
                periodType,
                periodCount,
                IntervalDynamicIndicator.NONE,
                IntervalOperation.NONE,
                operation,
                out
        );
    }

    public static void encodeInterval(Interval interval, short operation, LongList out) {
        encodeInterval(interval.getLo(), interval.getHi(), operation, out);
    }

    public static void encodeInterval(
            long lo,
            long hi,
            int period,
            char periodType,
            int periodCount,
            short adjustment,
            short dynamicIndicator,
            short operation,
            LongList out
    ) {
        out.add(
                lo,
                hi,
                Numbers.encodeLowHighInts(
                        Numbers.encodeLowHighShorts(operation, (short) ((int) periodType + Short.MIN_VALUE)),
                        Numbers.encodeLowHighShorts(adjustment, dynamicIndicator)
                ),
                Numbers.encodeLowHighInts(period, periodCount)
        );
    }

    public static void encodeInterval(
            long lo,
            long hi,
            short adjustment,
            short dynamicIndicator,
            short operation,
            LongList out
    ) {
        encodeInterval(lo, hi, 0, PeriodType.NONE, 1, adjustment, dynamicIndicator, operation, out);
    }

    public static void encodeInterval(long lo, long hi, short operation, LongList out) {
        encodeInterval(lo, hi, 0, PeriodType.NONE, 1, operation, out);
    }

    public static int findInterval(LongList intervals, long timestamp) {
        assert intervals.size() % 2 == 0 : "interval list has an odd size";
        int left = 0;
        int right = (intervals.size() >>> 1) - 1;
        while (left <= right) {
            int mid = (left + right) >>> 1;
            long lo = decodeIntervalLo(intervals, mid << 1);
            long hi = decodeIntervalHi(intervals, mid << 1);
            if (lo > timestamp) {
                right = mid - 1;
            } else if (hi < timestamp) {
                left = mid + 1;
            } else {
                return mid;
            }
        }
        return -1;
    }

    public static short getEncodedAdjustment(LongList intervals, int index) {
        return Numbers.decodeLowShort(
                Numbers.decodeHighInt(
                        intervals.getQuick(index + OPERATION_PERIOD_TYPE_ADJUSTMENT_INDEX)
                )
        );
    }

    public static short getEncodedDynamicIndicator(LongList intervals, int index) {
        return Numbers.decodeHighShort(
                Numbers.decodeHighInt(
                        intervals.getQuick(index + OPERATION_PERIOD_TYPE_ADJUSTMENT_INDEX)
                )
        );
    }

    public static short getEncodedOperation(LongList intervals, int index) {
        return Numbers.decodeLowShort(
                Numbers.decodeLowInt(
                        intervals.getQuick(index + OPERATION_PERIOD_TYPE_ADJUSTMENT_INDEX)
                )
        );
    }

    public static int getIntervalType(int timestampType) {
        assert ColumnType.isTimestamp(timestampType);
        return switch (timestampType) {
            case ColumnType.TIMESTAMP_MICRO -> ColumnType.INTERVAL_TIMESTAMP_MICRO;
            case ColumnType.TIMESTAMP_NANO -> ColumnType.INTERVAL_TIMESTAMP_NANO;
            default -> ColumnType.UNDEFINED;
        };
    }

    /**
     * Returns the number of idle pooled {@link BracketExpansionCache} instances in the current
     * thread/fiber's {@code tlBracketCaches} pool.
     */
    @TestOnly
    public static int getBracketCachePoolSizeForTesting() {
        return tlBracketCaches.get().getSize();
    }

    /**
     * Returns the backing capacity (in longs) of the current thread/fiber's
     * {@code tlCompileStaticIntervals} scratch list, for tests asserting that tick expression
     * compilation never permanently retains oversized buffers.
     */
    @TestOnly
    public static int getCompileStaticIntervalsCapacityForTesting() {
        return tlCompileStaticIntervals.get().capacity();
    }

    /**
     * Returns the number of intervals that compile-time static segment merges in
     * {@link #checkStaticIntervalCount} and {@link #flushStaticIntervals} sorted, merged, moved or
     * compared via {@link #unionAppendedIntervals} since class load. Only calls inside
     * JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this counter.
     */
    @TestOnly
    public static long getCompileStaticMergeIntervalCountForTesting() {
        return compileStaticMergeIntervalCount.get();
    }

    /**
     * Returns the cumulative number of {@link #compileTickExpr} invocations since class load.
     * Tests capture the count before a compile or query and assert on the delta afterwards.
     * Only calls inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment
     * this counter.
     */
    @TestOnly
    public static long getCompileTickExprCallCountForTesting() {
        return compileTickExprCallCount.get();
    }

    /**
     * Returns the backing capacity (in longs) of the current thread/fiber's {@code tlCompileTmp}
     * scratch list, for tests asserting that tick expression compilation and validation never
     * permanently retain oversized buffers.
     */
    @TestOnly
    public static int getCompileTmpCapacityForTesting() {
        return tlCompileTmp.get().capacity();
    }

    /**
     * Returns the number of intervals that the incremental merges of {@link #expandDateVariableRange}
     * sorted, merged, moved or compared since class load. Only calls inside JUnit/Surefire
     * ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this counter.
     */
    @TestOnly
    public static long getDateVarRangeMergeIntervalCountForTesting() {
        return dateVarRangeMergeIntervalCount.get();
    }

    /**
     * Returns the backing capacity (in longs) of the dropped-interval scratch list on the top
     * pooled {@link MergeRange} of the current thread/fiber, or {@code 0} if none is allocated.
     */
    @TestOnly
    public static int getDroppedIntervalsCapacityForTesting() {
        final ObjectStackPool<MergeRange> pool = tlMergeRanges.get();
        final MergeRange mr = pool.next();
        try {
            return mr.droppedIntervalsCapacity();
        } finally {
            pool.release(mr);
        }
    }

    /**
     * Returns the cumulative count of dropped intervals that {@link MergeRange#checkDroppedLimit}
     * passed through {@link #unionAppendedIntervals} since class load. Only calls inside
     * JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this counter.
     */
    @TestOnly
    public static long getDroppedMergeIntervalCountForTesting() {
        return droppedMergeIntervalCount.get();
    }

    /**
     * Returns the cumulative number of {@link #validateDuration} invocations since class load.
     * Tests capture the count before a parse, compile, or query and assert on the delta afterwards.
     * Only calls inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment
     * this counter.
     */
    @TestOnly
    public static long getDurationValidateCallCountForTesting() {
        return durationValidateCallCount.get();
    }

    /**
     * Returns the backing capacity (in longs) of the current thread/fiber's
     * {@code tlExchangeFilterTemp} scratch list, for tests asserting that tick calendar
     * intersection never retains oversized buffers.
     */
    @TestOnly
    public static int getExchangeFilterTempCapacityForTesting() {
        return tlExchangeFilterTemp.get().capacity();
    }

    /**
     * Returns the number of intervals passed to {@link LongGroupSort} by the final merge of
     * {@link #parseTickExpr} since class load. Only calls inside JUnit/Surefire
     * ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this counter.
     */
    @TestOnly
    public static long getFinalMergeSortedIntervalCountForTesting() {
        return finalMergeSortedIntervalCount.get();
    }

    /**
     * Returns the maximum number of retained {@link BracketLevel} entries across all idle slots
     * of the current thread/fiber's {@code tlBracketCaches} pool.
     */
    @TestOnly
    public static int getMaxRetainedBracketLevelsForTesting() {
        final ObjectStackPool<BracketExpansionCache> pool = tlBracketCaches.get();
        int maxLevels = 0;
        for (int i = 0, n = pool.getSize(); i < n; i++) {
            maxLevels = Math.max(maxLevels, pool.peekForTesting(i).levelCount());
        }
        return maxLevels;
    }

    /**
     * Returns the maximum total retained backing capacity (in longs) of
     * {@code BracketLevel.numericRanges} summed across all levels of any idle slot in the current
     * thread/fiber's {@code tlBracketCaches} pool.
     */
    @TestOnly
    public static int getMaxRetainedBracketNumericRangesCapacityForTesting() {
        final ObjectStackPool<BracketExpansionCache> pool = tlBracketCaches.get();
        int maxCap = 0;
        for (int i = 0, n = pool.getSize(); i < n; i++) {
            maxCap = Math.max(maxCap, pool.peekForTesting(i).totalNumericRangesCapacity());
        }
        return maxCap;
    }

    /**
     * Returns the maximum backing capacity (in longs) of {@code TimeListSlot.slotSuffix.variableParts}
     * across all idle slots of the current thread/fiber's {@code tlBracketCaches} pool.
     */
    @TestOnly
    public static int getMaxRetainedBracketSlotVariablePartsCapacityForTesting() {
        final ObjectStackPool<BracketExpansionCache> pool = tlBracketCaches.get();
        int maxCap = 0;
        for (int i = 0, n = pool.getSize(); i < n; i++) {
            maxCap = Math.max(maxCap, pool.peekForTesting(i).maxSlotVariablePartsCapacity());
        }
        return maxCap;
    }

    /**
     * Returns the maximum total retained {@code BracketLevel.slots} count summed across all levels
     * of any idle slot in the current thread/fiber's {@code tlBracketCaches} pool.
     */
    @TestOnly
    public static int getMaxRetainedBracketTimeListSlotsForTesting() {
        final ObjectStackPool<BracketExpansionCache> pool = tlBracketCaches.get();
        int maxSlots = 0;
        for (int i = 0, n = pool.getSize(); i < n; i++) {
            maxSlots = Math.max(maxSlots, pool.peekForTesting(i).totalTimeListSlots());
        }
        return maxSlots;
    }

    /**
     * Returns the maximum backing capacity (in longs) of {@code droppedIntervals} across all idle
     * slots of the current thread/fiber's {@code tlMergeRanges} pool, or {@code 0} when no idle
     * slot holds a dropped-interval buffer.
     */
    @TestOnly
    public static int getMaxRetainedDroppedIntervalsCapacityForTesting() {
        final ObjectStackPool<MergeRange> pool = tlMergeRanges.get();
        int maxCap = 0;
        for (int i = 0, n = pool.getSize(); i < n; i++) {
            maxCap = Math.max(maxCap, pool.peekForTesting(i).droppedIntervalsCapacity());
        }
        return maxCap;
    }

    /**
     * Returns the maximum backing capacity (in longs) of {@code variableParts} across all idle
     * slots of the current thread/fiber's {@code tlParsedSuffixes} pool.
     */
    @TestOnly
    public static int getMaxRetainedParsedSuffixVariablePartsCapacityForTesting() {
        final ObjectStackPool<ParsedIntervalSuffix> pool = tlParsedSuffixes.get();
        int maxCap = 0;
        for (int i = 0, n = pool.getSize(); i < n; i++) {
            maxCap = Math.max(maxCap, pool.peekForTesting(i).variablePartsCapacity());
        }
        return maxCap;
    }

    /**
     * Returns the number of pooled objects - expansion sinks, merge ranges and pending steps - that
     * the tick expressions of the calling thread or fiber took from their pools and have not returned.
     * A parse, compile or evaluation returns every object it takes, also when it fails, so the count
     * is the same before and after it. Capture it before on the same thread and assert on the delta.
     */
    @TestOnly
    public static int getPooledObjectsInUseCountForTesting() {
        return tlBracketCaches.get().getOutieCount()
                + tlExpansionSinks.get().getOutieCount()
                + tlMergeRanges.get().getOutieCount()
                + tlParsedSuffixes.get().getOutieCount()
                + tlPendingSteps.get().getOutieCount();
    }

    /**
     * Returns the cumulative number of existing intervals scanned by
     * {@link #checkRepeatingIntervalCap} since class load. Only calls inside JUnit/Surefire
     * ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this counter.
     */
    @TestOnly
    public static long getRepeatCapScanIterationCountForTesting() {
        return repeatCapScanIterationCount.get();
    }

    /**
     * Returns the cumulative number of {@link #compileStaticElement} invocations since class load.
     * Tests capture the count before compiling a tick expression and assert on the delta afterwards.
     * Only calls inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment
     * this counter.
     */
    @TestOnly
    public static long getStaticElementCompileCallCountForTesting() {
        return staticElementCompileCallCount.get();
    }

    /**
     * Returns the number of intervals that the merges of own extents sorted, merged, moved or compared
     * since class load: of the fixed dates of a list with a tick calendar and a duration, as
     * {@link #compileTickExpr} expands them, and of the dates of such a list that
     * {@link CompiledTickExpression} parses first, see {@link PendingSteps#isAppendedUnion}. Only
     * calls inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this
     * counter.
     */
    @TestOnly
    public static long getStaticOwnExtentMergeIntervalCountForTesting() {
        return staticOwnExtentMergeIntervalCount.get();
    }

    /**
     * Returns the backing capacity (in longs) of the current thread/fiber's {@code tlTimeSuffixIntervals}
     * scratch list, for tests asserting that time suffix validation never permanently retains oversized
     * buffers.
     */
    @TestOnly
    public static int getTimeSuffixIntervalsCapacityForTesting() {
        return tlTimeSuffixIntervals.get().capacity();
    }

    /**
     * Returns the number of intervals that {@link #unionRange} sorted, merged, moved or compared
     * since class load. Only calls inside JUnit/Surefire
     * ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this counter.
     */
    @TestOnly
    public static long getUnionRangeMergeIntervalCountForTesting() {
        return unionRangeMergeIntervalCount.get();
    }

    /**
     * Returns the backing capacity (in longs) of the current thread/fiber's {@code tlUnionScratch}
     * list, for tests asserting that out-of-order incremental unions never retain oversized scratch.
     */
    @TestOnly
    public static int getUnionScratchCapacityForTesting() {
        return tlUnionScratch.get().capacity();
    }

    /**
     * Returns the cumulative number of {@link #validateTimeSuffix} invocations since class load.
     * Tests capture the count before a parse or query and assert on the delta afterwards. Only
     * calls inside JUnit/Surefire ({@link ParanoiaState#TICK_EXPR_PARANOIA_MODE}) increment this
     * counter.
     */
    @TestOnly
    public static long getTimeSuffixValidateCallCountForTesting() {
        return timeSuffixValidateCallCount.get();
    }

    public static TimestampDriver getTimestampDriverByIntervalType(int intervalType) {
        assert ColumnType.isInterval(intervalType);
        if (intervalType == ColumnType.INTERVAL_TIMESTAMP_NANO) {
            return NanosTimestampDriver.INSTANCE;
        }
        return MicrosTimestampDriver.INSTANCE;
    }

    public static int getTimestampTypeByIntervalType(int intervalType) {
        assert ColumnType.isInterval(intervalType);
        return switch (intervalType) {
            case ColumnType.INTERVAL_RAW, ColumnType.INTERVAL_TIMESTAMP_MICRO -> ColumnType.TIMESTAMP_MICRO;
            case ColumnType.INTERVAL_TIMESTAMP_NANO -> ColumnType.TIMESTAMP_NANO;
            default -> ColumnType.UNDEFINED;
        };
    }

    /**
     * Intersects two lists of intervals compacted in one list in place.
     * Intervals to be chronologically ordered and result list will be ordered as well.
     * <p>
     * Treat a as 2 lists,
     * a: first from 0 to divider
     * b: from divider to the end of list
     *
     * @param concatenatedIntervals 2 lists of intervals concatenated in 1
     */
    public static void intersectInPlace(LongList concatenatedIntervals, int dividerIndex) {
        final int sizeA = dividerIndex / 2;
        final int sizeB = sizeA + (concatenatedIntervals.size() - dividerIndex) / 2;
        int aLower = 0;

        int intervalB = sizeA;
        int writePoint = 0;

        int aUpperSize = sizeB;
        int aUpper = sizeB;

        while ((aLower < sizeA || aUpper < aUpperSize) && intervalB < sizeB) {
            int intervalA = aUpper < aUpperSize ? aUpper : aLower;
            long aLo = concatenatedIntervals.getQuick(intervalA * 2);
            long aHi = concatenatedIntervals.getQuick(intervalA * 2 + 1);

            long bLo = concatenatedIntervals.getQuick(intervalB * 2);
            long bHi = concatenatedIntervals.getQuick(intervalB * 2 + 1);

            if (aHi < bLo) {
                // a fully above b
                // a loses
                if (aUpper < aUpperSize) {
                    aUpper++;
                } else {
                    aLower++;
                }
            } else if (aLo > bHi) {
                // a fully below b
                // b loses
                intervalB++;
            } else {
                if (aHi < bHi) {
                    // b hanging lower than a
                    // a loses
                    if (aUpper < aUpperSize) {
                        aUpper++;
                    } else {
                        aLower++;
                    }
                } else {
                    // otherwise a lower than b
                    // a loses
                    intervalB++;
                }

                final long lo = Math.max(aLo, bLo);
                final long hi = Math.min(aHi, bHi);
                if (lo <= hi) {
                    assert writePoint <= aLower || writePoint >= sizeA;
                    if (writePoint == aLower && aLower < sizeA) {
                        // We cannot keep A position, it will be overwritten, hence intervalB++; is not possible
                        // Copy a point to A area instead
                        concatenatedIntervals.add(
                                concatenatedIntervals.getQuick(writePoint * 2),
                                concatenatedIntervals.getQuick(writePoint * 2 + 1)
                        );
                        aUpperSize = concatenatedIntervals.size() / 2;
                        aLower++;
                    }

                    writePoint = append(concatenatedIntervals, writePoint, lo, hi);
                }
            }
        }

        concatenatedIntervals.setPos(2 * writePoint);
    }

    /**
     * Inverts intervals. This method also produces inclusive edges that differ from source ones by 1.
     *
     * @param intervals collection of intervals
     * @see #invert(LongList, int)
     */
    public static void invert(LongList intervals) {
        invert(intervals, 0);
    }

    /**
     * Calculates the complement for a list of sorted, non-overlapping intervals. This operation
     * finds all the "gaps" between the given intervals, covering the full range from
     * {@code Long.MIN_VALUE} to {@code Long.MAX_VALUE}.
     * <p>
     * The calculation is performed <strong>in-place</strong>, overwriting the original list
     * content starting from {@code startIndex} with the resulting inverted intervals. The list's
     * logical size is adjusted to reflect the result.
     * <p>
     * <strong>Precondition:</strong> For the result to be correct, the source intervals in the list must be
     * sorted in ascending order and must not overlap.
     * <p>
     * <b>Example:</b>
     * <pre>
     * // Source intervals: [100, 200], [500, 600]
     * LongList list = new LongList(new long[]{100, 200, 500, 600});
     * invert(list, 0);
     * // After inversion, list contains: [Long.MIN_VALUE, 99, 201, 499, 601, Long.MAX_VALUE]
     * </pre>
     * An empty list inverts to the full range {@code [Long.MIN_VALUE, Long.MAX_VALUE]}.
     *
     * @param intervals  A {@code LongList} containing a flat sequence of sorted, non-overlapping,
     *                   inclusive intervals (e.g., {@code [start1, end1, start2, end2, ...]}).
     *                   This list will be modified directly.
     * @param startIndex The index in the list from which to start processing. Elements
     *                   before this index are ignored and preserved.
     */
    public static void invert(LongList intervals, int startIndex) {
        final int n = intervals.size();
        if (n == startIndex) {
            // The loop below would leave the list empty: it can't tell an empty list from a list
            // whose last interval ends at Long.MAX_VALUE, as both leave last at Long.MIN_VALUE.
            intervals.extendAndSet(startIndex + 1, Long.MAX_VALUE);
            intervals.setQuick(startIndex, Long.MIN_VALUE);
            return;
        }
        long last = Long.MIN_VALUE;
        int writeIndex = startIndex;
        for (int i = startIndex; i < n; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo > last) {
                intervals.setQuick(writeIndex, last);
                intervals.setQuick(writeIndex + 1, lo - 1);
                writeIndex += 2;
            }
            last = hi + 1;
        }

        // If last hi was Long.MAX_VALUE then last will be Long.MIN_VALUE after +1 overflow
        if (last != Long.MIN_VALUE) {
            intervals.extendAndSet(writeIndex + 1, Long.MAX_VALUE);
            intervals.setQuick(writeIndex, last);
            writeIndex += 2;
        }

        intervals.setPos(writeIndex);
    }

    // Checks if the timestamp is in the intervals, both sides inclusive.
    public static boolean isInIntervals(LongList intervals, long timestamp) {
        return findInterval(intervals, timestamp) != -1;
    }

    /**
     * Returns whether a tick expression evaluates in the context without failing. An engine job,
     * see {@link SqlExecutionContext#isBackgroundJob()}, has no caller to report a failure to. A
     * cursor or function that the compiler probes to inspect a statement, see
     * {@link SqlExecutionContext#isCompileProbe()}, hands nobody its results, and may see a "now"
     * other than the one the statement runs at. There a range that starts after it ends adds no
     * interval, a literal skips the interval limit, as {@link CompiledTickExpression#validate}
     * checked it when the SQL compiled, and a bind or row value that does not parse, or that has
     * more intervals than the limit, resolves to no interval. The statement reports each of these
     * when it runs.
     * <p>
     * A non-default {@link SqlExecutionContext#getTickEvaluationMode()} overrides this to false
     * so partition filter DDL never silently turns a bad expression into NULL or an empty set.
     */
    public static boolean isTickEvaluationLenient(SqlExecutionContext executionContext) {
        return executionContext.getTickEvaluationMode() == TICK_EVAL_DEFAULT
                && (executionContext.isBackgroundJob() || executionContext.isCompileProbe());
    }

    /**
     * Returns whether TICK evaluation enforces {@link #TICK_CHECK_RANGE_ORDER} in the context.
     * {@link #TICK_EVAL_STRICT} always enforces it, {@link #TICK_EVAL_DEFER_RANGE_ORDER} always
     * defers it, and {@link #TICK_EVAL_DEFAULT} enforces it outside background jobs and compile
     * probes.
     */
    public static boolean isTickRangeOrderChecked(SqlExecutionContext executionContext) {
        final byte mode = executionContext.getTickEvaluationMode();
        return mode == TICK_EVAL_STRICT
                || (mode == TICK_EVAL_DEFAULT && !executionContext.isBackgroundJob() && !executionContext.isCompileProbe());
    }

    /**
     * Converts the local intervals from {@code startIndex} on to UTC with the rules of a named
     * timezone. A local interval stands for the instants whose local time falls in it:
     * <ul>
     * <li>Where clocks fall back, local times repeat, and an interval covers both occurrences of
     * the repeated times in it. When one of its ends repeats, the instants between the two
     * occurrences of that end fall outside it, so it turns into two intervals, or three when both
     * of its ends repeat, at different transitions.</li>
     * <li>Where clocks spring forward, local times are skipped. An interval that starts in the
     * skipped time starts at the transition, and one that ends in it ends right before the
     * transition. No instant matches an interval that falls entirely in the skipped time, so the
     * conversion drops it.</li>
     * </ul>
     * So the result never depends on how the local time splits into intervals: a day covers the
     * same instants as its hours or minutes. An unbounded end, Long.MIN_VALUE or Long.MAX_VALUE,
     * stays unbounded. The intervals that the conversion adds go after the others, then the
     * intervals from {@code startIndex} on are sorted and merged.
     */
    public static void localIntervalsToUtc(TimeZoneRules tzRules, LongList intervals, int startIndex) {
        localIntervalsToUtc(tzRules, intervals, startIndex, null);
    }

    /**
     * Parses a TICK (Temporal Interval Calendar Kit) interval string with bracket expansion,
     * timezone support, and duration suffixes. This method is the main entry point for parsing
     * complex interval expressions that can expand to multiple disjoint time intervals.
     *
     * <h4>Supported Features</h4>
     * <ul>
     *   <li><b>Bracket Expansion:</b> {@code [a,b,c]} for comma-separated values,
     *       {@code [a..b]} for inclusive ranges</li>
     *   <li><b>Date Lists:</b> {@code [date1,date2,...]} for non-contiguous dates</li>
     *   <li><b>Time Lists:</b> {@code T[09:00,14:30]} for multiple complete times</li>
     *   <li><b>Timezone Support:</b> {@code @timezone} for DST-aware conversion</li>
     *   <li><b>Duration Suffix:</b> {@code ;6h}, {@code ;30m}, {@code ;1h30m} for interval duration</li>
     *   <li><b>Cartesian Product:</b> Multiple bracket groups combine all possibilities</li>
     * </ul>
     *
     * <h4>Bracket Expansion Examples</h4>
     * <pre>{@code
     * // Comma-separated values - expands to days 10, 15, 20 of January 2024
     * "2024-01-[10,15,20]"
     *
     * // Inclusive range - expands to days 10, 11, 12
     * "2024-01-[10..12]"
     *
     * // Mixed values and ranges - expands to days 5, 10, 11, 12, 20
     * "2024-01-[5,10..12,20]"
     *
     * // Multiple bracket groups (Cartesian product) - 4 intervals
     * "2024-[01,06]-[10,15]"  // Jan 10, Jan 15, Jun 10, Jun 15
     *
     * // With duration suffix - two 1-hour intervals
     * "2024-01-[10,15]T10:30;1h"
     * }</pre>
     *
     * <h4>Date List Examples</h4>
     * <pre>{@code
     * // Non-contiguous dates
     * "[2024-01-15,2024-03-20,2024-06-01]"
     *
     * // Date list with nested field expansion
     * "[2024-12-31,2025-01-[03..05]]"  // Dec 31, Jan 3, Jan 4, Jan 5
     *
     * // Date list with time suffix
     * "[2024-01-15,2024-01-20]T09:30;6h30m"
     * }</pre>
     *
     * <h4>Time List Examples</h4>
     * <pre>{@code
     * // Multiple times on same day (note: colon inside bracket = time list)
     * "2024-01-15T[09:00,14:30,18:00];1h"  // Three 1-hour intervals
     *
     * // Contrast with numeric expansion (no colon inside bracket)
     * "2024-01-15T[09,14]:30"  // Expands hour field only -> 09:30 and 14:30
     *
     * // Per-element timezone in time list
     * "2024-01-15T[09:00@UTC,14:30@Europe/London];1h"
     * }</pre>
     *
     * <h4>Timezone Examples</h4>
     * <pre>{@code
     * // Numeric offset: 08:00 in UTC+3 = 05:00 UTC
     * "2024-01-15T08:00@+03:00"
     *
     * // Named timezone with DST awareness
     * "2024-07-15T08:00@Europe/London"  // Summer: 08:00 BST = 07:00 UTC
     * "2024-01-15T08:00@Europe/London"  // Winter: 08:00 GMT = 08:00 UTC
     *
     * // Timezone with bracket expansion and duration
     * "2024-01-[15..19]T09:30@America/New_York;6h30m"
     * }</pre>
     *
     * <h4>Multi-Unit Duration Examples</h4>
     * <pre>{@code
     * // Single unit (traditional)
     * "2024-01-15T09:00;1h"
     *
     * // Multi-unit duration
     * "2024-01-15T09:00;1h30m"      // 1 hour 30 minutes
     * "2024-01-15T09:00;2h15m30s"   // 2 hours 15 minutes 30 seconds
     * "2024-01-15T09:00;500T250u"   // 500 milliseconds + 250 microseconds
     *
     * // Supported units: y(years), M(months), w(weeks), d(days), h(hours),
     * //                  m(minutes), s(seconds), T(milliseconds), u(microseconds), n(nanoseconds)
     * }</pre>
     *
     * <h4>Output Format</h4>
     * <p>Intervals are appended to the {@code out} list, each stored as 2 longs: {@code [lo, hi]}.
     * When multiple intervals are generated, they are automatically unioned (merged if overlapping).</p>
     *
     * @param timestampDriver the timestamp driver determining precision (microseconds or nanoseconds)
     * @param seq             the interval string to parse (e.g., {@code "2024-01-[10,15]T09:00;1h"})
     * @param lo              start index (inclusive) within {@code seq} to parse from
     * @param lim             end index (exclusive) within {@code seq} to parse to
     * @param position        source position for error reporting (typically the token position in SQL)
     * @param out             output list where parsed intervals will be appended as lo/hi pairs
     * @param sink            a reusable string sink for internal string manipulation; contents may be modified
     * @throws SqlException if the interval string is malformed (e.g., unclosed bracket, invalid range,
     *                      empty bracket, invalid timezone, invalid duration format)
     * @see TimestampDriver
     */
    public static void parseTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            StringSink sink
    ) throws SqlException {
        parseTickExpr(timestampDriver, configuration, seq, lo, lim, position, out, sink, timestampDriver.getTicks());
    }

    /**
     * Parses a TICK interval expression with support for date variables ($today, $now, etc.).
     * This overload allows specifying a custom "now" timestamp for deterministic testing.
     *
     * @param timestampDriver the timestamp driver determining precision (microseconds or nanoseconds)
     * @param configuration   the Cairo configuration
     * @param seq             the interval string to parse
     * @param lo              start index (inclusive) within seq
     * @param lim             end index (exclusive) within seq
     * @param position        source position for error reporting
     * @param out             output list where parsed intervals will be appended
     * @param sink            a reusable string sink for internal string manipulation
     * @param nowTimestamp    the timestamp to use for resolving date variables ($today, $now, etc.)
     */
    public static void parseTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            StringSink sink,
            long nowTimestamp
    ) throws SqlException {
        parseTickExpr(timestampDriver, configuration, seq, lo, lim, position, out, sink, nowTimestamp, TICK_CHECK_ALL);
    }

    /**
     * Parses a TICK interval expression against the given "now", running only the given checks of
     * the two that can depend on "now": {@link #TICK_CHECK_RANGE_ORDER} and
     * {@link #TICK_CHECK_INTERVAL_LIMIT}. A malformed expression fails whatever the checks.
     * Without the range order check, a date variable range that starts after it ends adds no
     * interval. Without the interval limit check, nothing bounds the
     * number of intervals, so leave it off only for an expression that passed it when its SQL
     * compiled.
     *
     * @param checks a combination of {@link #TICK_CHECK_RANGE_ORDER} and
     *               {@link #TICK_CHECK_INTERVAL_LIMIT}, or {@link #TICK_CHECK_ALL}
     */
    public static void parseTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            StringSink sink,
            long nowTimestamp,
            int checks
    ) throws SqlException {
        parseTickExpr(timestampDriver, configuration, seq, lo, lim, position, out, sink, nowTimestamp, checks, false, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    public static void parseTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            StringSink sink,
            long nowTimestamp,
            int checks,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        parseTickExpr(timestampDriver, configuration, seq, lo, lim, position, out, sink, nowTimestamp, checks, false, circuitBreaker);
    }

    /**
     * Parses a TICK interval expression as {@link #parseTickExpr(TimestampDriver, CairoConfiguration,
     * CharSequence, int, int, int, LongList, StringSink, long, int)} does, except
     * that with {@code isDateListDurationAfterCalendar} a date list with a tick calendar, whose only ';'
     * starts its duration, such as {@code [$today, 2025-01-24]#XNYS;1h}, makes each of its dates and time
     * slots keep its own extent, while it still parses with the duration, and the tick calendar extends
     * what it keeps of them by the duration, as the bare branch does, see
     * {@link PendingSteps#isDurationAfterCalendar}: the dates of the list read as
     * {@link #compileTickExpr} reads its fixed dates. {@link CompiledTickExpression} sets it only for
     * such a list whose fixed dates have more own extents than its IR holds. Own extents can stay apart
     * where the windows of the IR merged, so each element of the list merges the intervals that it adds
     * into those merged so far, as {@link #compileTickExpr} merges the own extents of a fixed date, see
     * {@link PendingSteps#isAppendedUnion}.
     */
    static void parseTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            StringSink sink,
            long nowTimestamp,
            int checks,
            boolean isDateListDurationAfterCalendar,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        assert configuration.getSqlIntervalMaxIntervalsAfterMerge() > configuration.getSqlIntervalIncrementalMergeThreshold()
                : "sqlIntervalMaxIntervalsAfterMerge must be greater than sqlIntervalIncrementalMergeThreshold";
        final SqlExecutionCircuitBreaker effectiveCircuitBreaker = circuitBreaker != null
                ? circuitBreaker
                : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        // Skip leading whitespace
        int firstNonSpace = lo;
        while (firstNonSpace < lim && Chars.isAsciiWhitespace(seq.charAt(firstNonSpace))) {
            firstNonSpace++;
        }

        // Find day filter marker (#) - must be outside brackets and before ; (duration)
        // Timezone is optional: "2024-01-01#Mon" and "2024-01-01@+05:00#Mon" are both valid
        // Day filter or tick calendar is applied based on LOCAL time (before timezone conversion)
        int dayFilterMarkerPos = findDayFilterMarker(seq, firstNonSpace, lim);
        int dayFilterMask = 0;
        int dayFilterHi = -1;
        LongList exchangeSchedule = null;

        if (dayFilterMarkerPos >= 0) {
            // Find end of filter (at ; or end of string)
            dayFilterHi = lim;
            for (int i = dayFilterMarkerPos + 1; i < lim; i++) {
                if (seq.charAt(i) == ';') {
                    dayFilterHi = i;
                    break;
                }
            }
            // First try to look up as tick calendar
            exchangeSchedule = getExchangeSchedule(configuration, seq, dayFilterMarkerPos + 1, dayFilterHi);
            if (exchangeSchedule == null) {
                // Not an tick calendar, parse as day filter
                dayFilterMask = parseDayFilter(seq, dayFilterMarkerPos + 1, dayFilterHi, position);
            }
        }

        // Determine effective limits after removing day filter
        int effectiveSeqLo = firstNonSpace;
        int effectiveSeqLim = lim;
        CharSequence effectiveSeq = seq;

        if (dayFilterMarkerPos >= 0) {
            // Reconstruct the string without the day filter part
            sink.clear();
            sink.put(seq, firstNonSpace, dayFilterMarkerPos);
            sink.put(seq, dayFilterHi, lim);
            effectiveSeq = sink;
            effectiveSeqLo = 0;
            effectiveSeqLim = sink.length();
        }

        // Check if this is a date list (starts with '[')
        // A date list looks like: [date1,date2,...] or [date1,date2,...]T09:30;1h
        // Each date element can contain field expansion brackets like: [2025-12-31,2026-01-[03..05]]
        //
        // To distinguish from field expansion like [1]-[1]-[1]T..., we check:
        // - Find the first ']' that matches the opening '[' (depth 0)
        // - If it's followed by end-of-string, 'T', ';', ',', or whitespace -> date list
        // - If it's followed by '-', ':', '.', or digit -> field expansion (part of date format)
        if (effectiveSeqLo < effectiveSeqLim && effectiveSeq.charAt(effectiveSeqLo) == '[' && isDateList(effectiveSeq, effectiveSeqLo, effectiveSeqLim)) {
            int outSize = out.size();
            StringSink dateSink = dayFilterMarkerPos >= 0 ? tlSink1.get() : sink;
            dateSink.clear();
            try {
                // When global exchange schedule + duration, exclude duration from date list expansion
                // (duration will be applied after the exchange filter by applyExchangeFilterAndDuration),
                // unless the dates parse with it and keep their own extent
                int expandDateListLim = effectiveSeqLim;
                int globalSemicolon = -1;
                boolean isDurationStripped = false;
                if (exchangeSchedule != null) {
                    globalSemicolon = findDurationSemicolon(effectiveSeq, effectiveSeqLo, effectiveSeqLim);
                    if (globalSemicolon >= 0 && !isDateListDurationAfterCalendar) {
                        expandDateListLim = globalSemicolon;
                        isDurationStripped = true;
                    }
                }
                // the caller sets it only for a list with a tick calendar whose only ';' starts its
                // duration
                assert !isDateListDurationAfterCalendar
                        || (globalSemicolon >= 0 && findDurationSemicolon(effectiveSeq, globalSemicolon + 1, effectiveSeqLim) < 0);
                // The own extents of such a list stay apart where the windows of its IR merged, so each
                // element merges the intervals that it adds into those merged so far, as
                // compileStaticElement() merges the own extents of a fixed date
                final int mergedLim = expandDateList(
                        timestampDriver,
                        configuration,
                        checks,
                        effectiveSeq,
                        effectiveSeqLo,
                        expandDateListLim,
                        position,
                        out,
                        dateSink,
                        outSize,
                        dayFilterMask,
                        nowTimestamp,
                        isDateListDurationAfterCalendar,
                        isDateListDurationAfterCalendar,
                        exchangeSchedule,
                        effectiveSeq,
                        globalSemicolon >= 0 ? globalSemicolon + 1 : -1,
                        effectiveSeqLim,
                        isDurationStripped,
                        effectiveCircuitBreaker
                );
                // Union all bracket-expanded intervals and validate count
                mergeAndValidateIntervals(configuration, checks, out, outSize, mergedLim, position);
            } catch (SqlException | CairoException e) {
                out.setPos(outSize);
                throw e;
            }
            return;
        }

        // Check for bare date variable expression (starts with '$' without brackets)
        // e.g., '$now - 2h..$now' or '$today + 5d'
        // We wrap it in brackets and process as a date list
        if (effectiveSeqLo < effectiveSeqLim && effectiveSeq.charAt(effectiveSeqLo) == '$') {
            int outSize = out.size();
            StringSink dateSink = dayFilterMarkerPos >= 0 ? tlSink1.get() : sink;
            dateSink.clear();

            // Find where the date variable expression ends (before suffix like T, @, ;)
            // Note: '#' (day filter) is already stripped from effectiveSeq at this point
            // Note: 'T' is only a time suffix if followed by a digit (e.g., T09:30) or a bracket
            // (e.g., T[09:00,14:30]). This allows variable names containing 'T' like $TOMORROW
            // Note: ',' is a stop character - comma lists require brackets
            int exprEnd = effectiveSeqLo;
            while (exprEnd < effectiveSeqLim) {
                char c = effectiveSeq.charAt(exprEnd);
                // Stop at suffix markers (but allow '..' for ranges, and '+'/'-' for arithmetic)
                if (c == '@' || c == ';' || c == ',') {
                    break;
                }
                if (c == 'T' && DateExpressionEvaluator.isTimeSuffixStart(effectiveSeq, exprEnd + 1, effectiveSeqLim)) {
                    break;
                }
                exprEnd++;
            }

            // Reject bare comma lists - they require brackets
            if (exprEnd < effectiveSeqLim && effectiveSeq.charAt(exprEnd) == ',') {
                throw SqlException.$(position, "comma-separated date lists require brackets, e.g., [$now,$tomorrow]");
            }

            // Wrap in brackets: "$now - 2h" -> "[$now - 2h]"
            StringSink wrappedSink = tlSink2.get();
            wrappedSink.clear();
            wrappedSink.putAscii('[');
            wrappedSink.put(effectiveSeq, effectiveSeqLo, exprEnd);
            wrappedSink.putAscii(']');
            // Append any suffix (T09:30, @timezone, ;duration, #dayfilter)
            if (exprEnd < effectiveSeqLim) {
                wrappedSink.put(effectiveSeq, exprEnd, effectiveSeqLim);
            }

            // A tick calendar keeps what its sessions hold of the dates of the expression, and the
            // duration extends what they keep, as for a date list. The dates still parse with the
            // duration, which fails them as it does without a calendar, but keep their own extent, see
            // PendingSteps.isDurationAfterCalendar. A suffix with another ';', such as a repeating
            // interval, keeps parsing with each date as its suffix.
            int semicolon = -1;
            boolean isDurationAfterCalendar = false;
            if (exchangeSchedule != null) {
                semicolon = findDurationSemicolon(wrappedSink, 0, wrappedSink.length());
                isDurationAfterCalendar = semicolon >= 0
                        && findDurationSemicolon(wrappedSink, semicolon + 1, wrappedSink.length()) < 0;
            }
            try {
                final int mergedLim = expandDateList(
                        timestampDriver,
                        configuration,
                        checks,
                        wrappedSink,
                        0,
                        wrappedSink.length(),
                        position,
                        out,
                        dateSink,
                        outSize,
                        dayFilterMask,
                        nowTimestamp,
                        isDurationAfterCalendar,
                        false,
                        exchangeSchedule,
                        wrappedSink,
                        semicolon >= 0 ? semicolon + 1 : -1,
                        wrappedSink.length(),
                        !isDurationAfterCalendar,
                        effectiveCircuitBreaker
                );
                mergeAndValidateIntervals(configuration, checks, out, outSize, mergedLim, position);
            } catch (SqlException | CairoException e) {
                out.setPos(outSize);
                throw e;
            }
            return;
        }

        // Check for bare imprecise date with time or duration suffix
        // (e.g. "2024-01T09:30" or "2024-01;6h30m").
        // Wrap in brackets and route through expandDateList, which handles the
        // imprecise-to-day expansion.
        if (effectiveSeqLo < effectiveSeqLim && Chars.isAsciiDigit(effectiveSeq.charAt(effectiveSeqLo))) {
            int suffixSplitPos = -1;
            for (int i = effectiveSeqLo; i < effectiveSeqLim - 1; i++) {
                char c = effectiveSeq.charAt(i);
                if (c == '[') {
                    break; // Has brackets — use bracket expansion path below
                }
                if (c == 'T' && (Chars.isAsciiDigit(effectiveSeq.charAt(i + 1)) || effectiveSeq.charAt(i + 1) == '[')) {
                    suffixSplitPos = i;
                    break;
                }
                if (c == ';') {
                    suffixSplitPos = i;
                    break;
                }
            }
            if (suffixSplitPos >= 0 && !hasDatePrecision(effectiveSeq, effectiveSeqLo, suffixSplitPos)) {
                int outSize = out.size();
                StringSink dateSink = dayFilterMarkerPos >= 0 ? tlSink1.get() : sink;
                dateSink.clear();
                StringSink wrappedSink = tlSink2.get();
                wrappedSink.clear();
                wrappedSink.putAscii('[');
                wrappedSink.put(effectiveSeq, effectiveSeqLo, suffixSplitPos);
                wrappedSink.putAscii(']');
                wrappedSink.put(effectiveSeq, suffixSplitPos, effectiveSeqLim);
                try {
                    int mergedLim = expandDateList(
                            timestampDriver, configuration, checks, wrappedSink, 0, wrappedSink.length(),
                            position, out, dateSink, outSize,
                            dayFilterMask, nowTimestamp, false, false,
                            null, null, -1, -1, false, circuitBreaker
                    );
                    if (exchangeSchedule != null) {
                        int semicolon = findDurationSemicolon(wrappedSink, 0, wrappedSink.length());
                        boolean hasExtraSemicolon = semicolon >= 0
                                && findDurationSemicolon(wrappedSink, semicolon + 1, wrappedSink.length()) >= 0;
                        applyExchangeFilterAndDuration(
                                timestampDriver,
                                configuration,
                                exchangeSchedule,
                                out,
                                outSize,
                                mergedLim,
                                wrappedSink,
                                semicolon >= 0 ? semicolon + 1 : -1,
                                wrappedSink.length(),
                                position,
                                hasExtraSemicolon,
                                null,
                                effectiveCircuitBreaker,
                                null
                        );
                        mergedLim = outSize;
                    }
                    mergeAndValidateIntervals(configuration, checks, out, outSize, mergedLim, position);
                } catch (SqlException | CairoException e) {
                    out.setPos(outSize);
                    throw e;
                }
                return;
            }
        }

        // Single scan: detect brackets, find semicolon and timezone marker positions
        int dateLim = effectiveSeqLim;
        int semicolonPos = -1;
        int depth = 0;
        boolean hasBrackets = false;
        for (int i = effectiveSeqLo; i < effectiveSeqLim; i++) {
            char c = effectiveSeq.charAt(i);
            if (c == '[') {
                hasBrackets = true;
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (c == ';' && depth == 0) {
                semicolonPos = i;
                dateLim = i;
                break;
            }
        }

        // Find timezone marker (@ before semicolon, outside brackets)
        int tzMarkerPos = findTimezoneMarker(effectiveSeq, effectiveSeqLo, semicolonPos >= 0 ? semicolonPos : effectiveSeqLim);
        int tzLo = -1;
        int tzHi = -1;
        int effectiveDateLim = dateLim;

        if (tzMarkerPos >= 0) {
            // Extract timezone bounds
            tzLo = tzMarkerPos + 1;
            tzHi = semicolonPos >= 0 ? semicolonPos : effectiveSeqLim;
            // Adjust date limit to exclude timezone (stays an index in effectiveSeq)
            effectiveDateLim = tzMarkerPos;
        }

        int outSize = out.size();

        if (!hasBrackets) {
            try {
                // When tick calendar filter AND duration are both present, parse without duration first,
                // apply the filter, then extend intervals with duration
                boolean hasDurationWithExchange = exchangeSchedule != null && semicolonPos >= 0;
                if (hasDurationWithExchange) {
                    // Parse without duration - use effectiveDateLim which excludes timezone and duration
                    parseIntervalSuffix(timestampDriver, effectiveSeq, effectiveSeqLo, effectiveDateLim, position, out, IntervalOperation.INTERSECT, DURATION_APPLY, effectiveCircuitBreaker);
                } else if (tzMarkerPos >= 0 && semicolonPos >= 0) {
                    // Build the interval string without timezone but with duration suffix
                    // e.g., "2024-01-01T08:00@Europe/London;1h" -> "2024-01-01T08:00;1h"
                    StringSink tzSink = dayFilterMarkerPos >= 0 ? tlSink1.get() : sink;
                    tzSink.clear();
                    tzSink.put(effectiveSeq, effectiveSeqLo, tzMarkerPos);
                    tzSink.put(effectiveSeq, semicolonPos, effectiveSeqLim);
                    parseIntervalSuffix(timestampDriver, tzSink, 0, tzSink.length(), position, out, IntervalOperation.INTERSECT, DURATION_APPLY, effectiveCircuitBreaker);
                } else if (tzMarkerPos >= 0) {
                    // No semicolon, just truncate at timezone marker
                    parseIntervalSuffix(timestampDriver, effectiveSeq, effectiveSeqLo, tzMarkerPos, position, out, IntervalOperation.INTERSECT, DURATION_APPLY, effectiveCircuitBreaker);
                } else {
                    parseIntervalSuffix(timestampDriver, effectiveSeq, effectiveSeqLo, effectiveSeqLim, position, out, IntervalOperation.INTERSECT, DURATION_APPLY, effectiveCircuitBreaker);
                }
                final int idx = out.size() - 4;
                final char periodType = decodePeriodType(out, idx);
                final int repeatCount = periodType != PeriodType.NONE ? decodePeriodCount(out, idx) : 1;
                final long intervalLimit = repeatCount > 1 ? effectiveIntervalLimit(configuration, checks) : -1L;
                long preParsedTzOffset = Long.MIN_VALUE;
                TimeZoneRules preParsedTzRules = null;
                boolean canTzDrop = false;
                if (intervalLimit >= 0
                        && dayFilterMask == 0
                        && tzMarkerPos >= 0
                        && repeatCount > intervalLimit
                        && repeatCount <= (DROPPED_INTERVAL_LIMIT_MULTIPLIER + 1L) * intervalLimit) {
                    final DateLocale dateLocale = configuration.getDefaultDateLocale();
                    try {
                        final long l = Dates.parseOffset(effectiveSeq, tzLo, tzHi);
                        if (l != Long.MIN_VALUE) {
                            preParsedTzOffset = timestampDriver.fromMinutes(Numbers.decodeLowInt(l));
                        } else {
                            preParsedTzRules = dateLocale.getZoneRules(
                                    Numbers.decodeLowInt(dateLocale.matchZone(effectiveSeq, tzLo, tzHi)),
                                    timestampDriver.getTZRuleResolution()
                            );
                        }
                    } catch (NumericException e) {
                        throw SqlException.$(position, "invalid timezone: ").put(effectiveSeq, tzLo, tzHi);
                    }
                    canTzDrop = canTimezoneDropRepeat(
                            timestampDriver,
                            decodeIntervalLo(out, idx),
                            decodeIntervalHi(out, idx),
                            decodePeriod(out, idx),
                            periodType,
                            repeatCount,
                            preParsedTzOffset,
                            preParsedTzRules
                    );
                }
                final long maxCount = repeatingIntervalMaxCount(intervalLimit, dayFilterMask != 0 || canTzDrop);
                if (intervalLimit >= 0) {
                    checkRepeatingIntervalCap(
                            timestampDriver,
                            out,
                            idx,
                            outSize,
                            intervalLimit,
                            maxCount,
                            null,
                            0,
                            0,
                            false,
                            null,
                            position,
                            "Interval expansion"
                    );
                }
                checkEncodedRepeatBudget(configuration, effectiveCircuitBreaker, out, outSize, position);
                if (intervalLimit >= 0 && repeatCount > maxCount) {
                    applyLastEncodedIntervalCapped(
                            timestampDriver,
                            out,
                            idx,
                            outSize,
                            intervalLimit,
                            maxCount,
                            position,
                            "Interval expansion"
                    );
                } else {
                    applyLastEncodedInterval(timestampDriver, out);
                }
                long droppedIntervals = 0;
                // Day filter applies BEFORE timezone conversion (based on local time)
                if (dayFilterMask != 0) {
                    // the '#' token is parsed as a day filter only when it names no tick calendar
                    assert exchangeSchedule == null;
                    final int beforeDayFilter = (out.size() - outSize) / 2;
                    applyDayFilter(
                            timestampDriver,
                            out,
                            outSize,
                            dayFilterMask,
                            hasDatePrecision(effectiveSeq, effectiveSeqLo, effectiveDateLim)
                    );
                    if (intervalLimit >= 0) {
                        droppedIntervals += Math.max(0, beforeDayFilter - (out.size() - outSize) / 2);
                    }
                }
                // Apply timezone conversion if present (before tick calendar filter)
                if (tzMarkerPos >= 0) {
                    final int beforeTz = (out.size() - outSize) / 2;
                    if (preParsedTzOffset != Long.MIN_VALUE) {
                        applyFixedOffsetToUtc(preParsedTzOffset, out, outSize, false);
                    } else if (preParsedTzRules != null) {
                        localIntervalsToUtc(preParsedTzRules, out, outSize);
                    } else {
                        applyTimezoneToIntervals(timestampDriver, configuration, out, outSize, effectiveSeq, tzLo, tzHi, position);
                    }
                    if (intervalLimit >= 0) {
                        droppedIntervals += Math.max(0, beforeTz - (out.size() - outSize) / 2);
                    }
                }
                // Tick calendar filter applies AFTER timezone conversion (intersects with UTC trading hours)
                if (exchangeSchedule != null) {
                    applyExchangeFilterAndDuration(timestampDriver, configuration, exchangeSchedule, out, outSize, effectiveSeq,
                            semicolonPos >= 0 ? semicolonPos + 1 : -1, effectiveSeqLim, position, true, null, effectiveCircuitBreaker);
                }
                // The tick calendar pass can make intervals overlap, e.g. with a duration longer than a
                // lunch break, and interval scans need a sorted, disjoint list.
                if (tzMarkerPos >= 0 || exchangeSchedule != null) {
                    sortAndUnionInPlace(out, outSize);
                }
                if (intervalLimit >= 0
                        && ((out.size() - outSize) / 2 > intervalLimit
                        || droppedIntervals > DROPPED_INTERVAL_LIMIT_MULTIPLIER * intervalLimit)) {
                    throw tooManyIntervalsException(position, "Interval expansion", intervalLimit);
                }
                return;
            } catch (SqlException | CairoException e) {
                out.setPos(outSize);
                throw e;
            }
        }

        // When tick calendar filter AND duration are both present, exclude duration from parsing;
        // applyExchangeFilterAndDuration() applies the duration after the tick calendar filter.
        final boolean isDurationExcluded = exchangeSchedule != null && semicolonPos >= 0;
        final ObjectStackPool<ParsedIntervalSuffix> suffixPool = semicolonPos >= 0 && !isDurationExcluded
                ? tlParsedSuffixes.get()
                : null;
        final ParsedIntervalSuffix parsedSuffix = suffixPool != null
                ? suffixPool.next().of(effectiveSeq, semicolonPos, effectiveSeqLim)
                : null;

        StringSink expansionSink = tlSink1.get();
        expansionSink.clear();
        // The day filter, timezone and tick calendar steps of the expression. The incremental merge
        // of the bracket expansion runs them early on the intervals it is about to merge.
        final ObjectStackPool<PendingSteps> stepsPool = tlPendingSteps.get();
        final PendingSteps expressionSteps = stepsPool.next();
        final ObjectStackPool<MergeRange> mergeRanges = tlMergeRanges.get();
        final MergeRange mergeRange = mergeRanges.next().of(outSize, configuration, effectiveCircuitBreaker);
        try {
            expressionSteps.isElement = true;
            expressionSteps.startAt(outSize);
            expressionSteps.isDayFiltered = dayFilterMask != 0 && exchangeSchedule == null;
            expressionSteps.dayFilterMask = dayFilterMask;
            expressionSteps.isMultiDayIgnored = hasDatePrecision(effectiveSeq, effectiveSeqLo, effectiveDateLim);
            if (tzMarkerPos >= 0) {
                expressionSteps.tzSeq = effectiveSeq;
                expressionSteps.tzLo = tzLo;
                expressionSteps.tzHi = tzHi;
                expressionSteps.tzCacheOwner = mergeRange;
            }
            expressionSteps.exchangeSchedule = exchangeSchedule;
            expressionSteps.durationSeq = effectiveSeq;
            expressionSteps.durationLo = semicolonPos >= 0 ? semicolonPos + 1 : -1;
            expressionSteps.durationLim = effectiveSeqLim;

            boolean hadTimeListBracket = expandBracketsRecursive(
                    timestampDriver,
                    configuration,
                    checks,
                    effectiveSeq,
                    effectiveSeqLo,
                    effectiveDateLim,
                    parsedSuffix,
                    position,
                    out,
                    expansionSink,
                    0,
                    true,
                    false,
                    mergeRange,
                    expressionSteps,
                    effectiveSeq, // globalTzSeq - sequence with timezone
                    tzLo,         // globalTzLo
                    tzHi,         // globalTzHi
                    null,
                    false
            );
            // Time list brackets run the day filter and timezone of the expression on their slots,
            // and mark the expression so that its steps skip them
            assert expressionSteps.hasTimeList == hadTimeListBracket;
            // Day filter applies BEFORE timezone conversion (based on local time), tick calendar
            // filter AFTER it (intersects with UTC trading hours)
            applyPendingSteps(timestampDriver, configuration, checks, out, expressionSteps, mergeRange, LIMIT_UNREAD, true, position, "Bracket expansion");
            assert !mergeRange.hasUncheckedDrops;
            if (isDurationExcluded && out.size() == outSize) {
                validateDuration(timestampDriver, effectiveSeq, semicolonPos + 1, effectiveSeqLim, position, effectiveCircuitBreaker);
            }
            if (tzMarkerPos >= 0 && !expressionSteps.isTzUsed) {
                // Every time-list slot carried its own timezone and skipped the expression's;
                // validate the shadowed timezone so an invalid one still fails the expression.
                applyTimezoneToIntervals(timestampDriver, configuration, out, out.size(), effectiveSeq, tzLo, tzHi, position);
            }
            // Union all bracket-expanded intervals using the incremental-merge watermark whenever
            // deferred steps did not rewrite [outSize, mergedLim).
            final int finalMergedLim = expressionSteps.isLocalDeferred() || exchangeSchedule != null
                    ? outSize
                    : mergeRange.mergedLim;
            mergeAndValidateIntervals(configuration, checks, out, outSize, finalMergedLim, position);
        } catch (SqlException | CairoException e) {
            // Unwind output on error
            out.setPos(outSize);
            throw e;
        } finally {
            releaseParsedSuffix(suffixPool, parsedSuffix);
            mergeRanges.release(mergeRange);
            stepsPool.release(expressionSteps);
        }
    }

    public static void parseTickExprAndIntersect(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            @Nullable CharSequence seq,
            LongList out,
            int position,
            StringSink sink
    ) throws SqlException {
        parseTickExprAndIntersect(timestampDriver, configuration, seq, out, position, sink, timestampDriver.getTicks(), TICK_CHECK_ALL);
    }

    /**
     * Parses a tick expression that SQL receives when the query runs, in a bind variable or a
     * value of each row, against the "now" of the query, so that it resolves its date variables the
     * way a literal does. See {@link #parseTickExpr(TimestampDriver, CairoConfiguration, CharSequence, int, int, int, LongList, StringSink, long, int)}
     * for the checks.
     */
    public static void parseTickExprAndIntersect(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            @Nullable CharSequence seq,
            LongList out,
            int position,
            StringSink sink,
            long nowTimestamp,
            int checks
    ) throws SqlException {
        parseTickExprAndIntersect(
                timestampDriver,
                configuration,
                seq,
                out,
                position,
                sink,
                nowTimestamp,
                checks,
                SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
        );
    }

    public static void parseTickExprAndIntersect(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            @Nullable CharSequence seq,
            LongList out,
            int position,
            StringSink sink,
            long nowTimestamp,
            int checks,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        if (seq != null) {
            parseTickExpr(timestampDriver, configuration, seq, 0, seq.length(), position, out, sink, nowTimestamp, checks, circuitBreaker);
        } else {
            // null expression
            encodeInterval(Numbers.LONG_NULL, Numbers.LONG_NULL, IntervalOperation.INTERSECT, out);
            applyLastEncodedInterval(timestampDriver, out);
        }
    }

    public static void replaceHiLoInterval(long lo, long hi, int period, char periodType, int periodCount, short operation, LongList out) {
        int lastIndex = out.size() - 4;
        out.setQuick(lastIndex, lo);
        out.setQuick(lastIndex + HI_INDEX, hi);
        out.setQuick(
                lastIndex + OPERATION_PERIOD_TYPE_ADJUSTMENT_INDEX,
                Numbers.encodeLowHighInts(
                        Numbers.encodeLowHighShorts(operation, (short) ((int) periodType + Short.MIN_VALUE)),
                        0
                )
        );
        out.setQuick(lastIndex + PERIOD_COUNT_INDEX, Numbers.encodeLowHighInts(period, periodCount));
    }

    /**
     * Sorts the intervals at {@code [startIndex, size)} chronologically and unions them with
     * each other in place, leaving {@code [0, startIndex)} untouched. Coalescing follows the
     * same rule as {@link #unionInPlace(LongList, int)} - intervals merge only when they overlap
     * or touch ({@code lo <= prevHi}) - so unioning a batch through this method produces exactly
     * the same list as feeding the batch one interval at a time through
     * {@link #unionInPlace(LongList, int)}, at O(D log D) cost instead of O(D^2) for D
     * intervals. The batch may arrive in any order.
     *
     * @param intervals  list holding an already-merged prefix followed by an unordered batch
     * @param startIndex first index of the batch; must be even
     */
    public static void sortAndUnionInPlace(LongList intervals, int startIndex) {
        final int size = intervals.size();
        if (size - startIndex <= 2) {
            // empty batch or a single interval is already a merged union
            return;
        }
        LongGroupSort.quickSort(2, intervals, startIndex >> 1, size >> 1);
        int writePoint = startIndex + 2;
        for (int readPoint = startIndex + 2; readPoint < size; readPoint += 2) {
            final long lo = intervals.getQuick(readPoint);
            final long hi = intervals.getQuick(readPoint + 1);
            final long prevHi = intervals.getQuick(writePoint - 1);
            if (lo <= prevHi) {
                // overlaps or touches the previously written interval - extend it
                if (hi > prevHi) {
                    intervals.setQuick(writePoint - 1, hi);
                }
            } else {
                intervals.setQuick(writePoint, lo);
                intervals.setQuick(writePoint + 1, hi);
                writePoint += 2;
            }
        }
        intervals.setPos(writePoint);
    }

    public static void subtract(LongList intervals, int divider) {
        IntervalUtils.invert(intervals, divider);
        IntervalUtils.intersectInPlace(intervals, divider);
    }

    /**
     * Packs the TICK evaluation flags that affect {@link CompiledTickExpression#evaluate} results
     * (leniency and range-order enforcement) into a single byte for reuse checks.
     */
    public static byte tickEvalFlags(SqlExecutionContext executionContext) {
        return (byte) ((isTickEvaluationLenient(executionContext) ? 1 : 0)
                | (isTickRangeOrderChecked(executionContext) ? 2 : 0));
    }

    /**
     * Returns {@link #TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER} when WAL apply evaluates a strict
     * partition filter, and {@code 0} otherwise.
     */
    public static int tickWalRecoverableRangeOrderFlag(SqlExecutionContext executionContext) {
        return executionContext.isWalApplication() && executionContext.getTickEvaluationMode() == TICK_EVAL_STRICT
                ? TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER
                : 0;
    }

    /**
     * Exposes the package-private {@link #unionAppendedIntervals(LongList, int, int)} to tests that
     * live outside this package.
     *
     * @param out        list of intervals to union in place
     * @param startIndex index of the first interval to union; earlier intervals stay untouched
     * @param mergedEnd  end of the intervals from startIndex on that an earlier union left merged
     * @return the number of intervals that the union sorted, merged, moved or compared
     */
    @TestOnly
    public static int unionAppendedIntervalsForTesting(LongList out, int startIndex, int mergedEnd) {
        return unionAppendedIntervals(out, startIndex, mergedEnd);
    }

    /**
     * Exposes the package-private {@link #unionBracketExpandedIntervals(LongList, int)}
     * to tests that live outside this package.
     *
     * @param out        list of intervals to union in place
     * @param startIndex index of the first interval to union; earlier intervals stay untouched
     */
    @TestOnly
    public static void unionBracketExpandedIntervalsForTesting(LongList out, int startIndex) {
        unionBracketExpandedIntervals(out, startIndex);
    }

    /**
     * Unions two lists of intervals compacted in one list in place.
     * Intervals to be chronologically ordered and result list will be ordered as well.
     * <p>
     * Treat a as 2 lists,
     * a: first from 0 to divider
     * b: from divider to the end of list
     * <p>
     * When either region is empty, or B begins strictly after A ends, the concatenation is
     * already the final result and the call returns in O(1). Callers that append intervals in
     * ascending order and re-union after every append therefore pay linear total cost instead
     * of one full re-merge per append. Interleaved regions pay one linear merge pass.
     *
     * @param intervals 2 lists of intervals concatenated in 1
     */
    public static void unionInPlace(LongList intervals, int dividerIndex) {
        final int sizeB = intervals.size();
        // Fast paths. An empty region leaves the other region as the result verbatim. A B region
        // that begins strictly after A ends cannot coalesce with anything (each region is already
        // sorted and merged internally), so the concatenation is the final result as-is. Both
        // cases return byte-identical output to the merge loop below.
        if (dividerIndex == 0 || sizeB == dividerIndex
                || intervals.getQuick(dividerIndex) > intervals.getQuick(dividerIndex - 1)) {
            return;
        }
        int aLower = 0;

        int intervalB = dividerIndex;
        int writePoint = 0;

        int aUpperSize = sizeB;
        int aUpper = sizeB;
        long aLo = 0, aHi = 0, bLo = 0, bHi = 0;

        while (aLower < dividerIndex || aUpper < aUpperSize || intervalB < sizeB) {
            // This tries to get either interval from A or from B
            // where it's available
            // and union with last interval in writePoint position
            boolean hasA = aLower < dividerIndex || aUpper < aUpperSize;
            if (hasA) {
                int intervalA = aUpper < aUpperSize ? aUpper : aLower;
                aLo = intervals.getQuick(intervalA);
                aHi = intervals.getQuick(intervalA + 1);
            }

            boolean hasB = intervalB < sizeB;
            if (hasB) {
                bLo = intervals.getQuick(intervalB);
                bHi = intervals.getQuick(intervalB + 1);
            }

            long nextLo, nextHi;

            if (hasA) {
                if (hasB && bLo < aLo) {
                    nextLo = bLo;
                    nextHi = bHi;
                    intervalB += 2;
                } else {
                    nextLo = aLo;
                    nextHi = aHi;
                    if (aUpper < aUpperSize) {
                        aUpper += 2;
                    } else {
                        aLower += 2;
                    }
                }
            } else {
                nextLo = bLo;
                nextHi = bHi;
                intervalB += 2;
            }

            if (writePoint > 0) {
                long prevHi = intervals.getQuick(writePoint - 1);
                if (nextLo <= prevHi) {
                    // Intersection with a previously saved interval
                    intervals.setQuick(writePoint - 1, Math.max(nextHi, prevHi));
                    continue;
                }
            }

            // new interval to save
            assert writePoint <= aLower || writePoint >= dividerIndex;
            if (writePoint == aLower && aLower < dividerIndex) {
                // We cannot keep A position, it will be overwritten
                // Copy a point to A area instead
                intervals.add(
                        intervals.getQuick(writePoint),
                        intervals.getQuick(writePoint + 1)
                );
                aUpperSize = intervals.size();
                aLower += 2;
            }
            intervals.setQuick(writePoint++, nextLo);
            intervals.setQuick(writePoint++, nextHi);
        }

        intervals.setPos(writePoint);
    }

    /**
     * Converts the UTC intervals from {@code startIndex} on to the local times that
     * {@code t - tzRules.getLocalOffset(t)}, the instant that to_utc() and dateadd() with a zone
     * convert a local time {@code t} to, maps into them. Around a change of the clocks at T,
     * getLocalOffset() returns the offset from before the change up to the local time
     * {@code T + max(offset before, offset after)}, and the offset from after it from there on.
     * So the local times of each run of one offset map to their instants shifted by the offset:
     * <ul>
     * <li>Where clocks spring forward, the skipped local times take the offset from before, and
     * map to the instants from T on, which the first local times after the gap map to as well.
     * An instant there has two local times, and an interval that ends there two pieces.</li>
     * <li>Where clocks fall back, a repeated local time maps to its first occurrence, so no local
     * time maps to the instants of the second.</li>
     * </ul>
     * An open end, Long.MIN_VALUE or Long.MAX_VALUE, stays open. The intervals that the conversion
     * makes go after the others, then the intervals from {@code startIndex} on are sorted and
     * merged. A finite end must lie further than {@code 2 * margin} from the ends of the long
     * range, and {@code margin} must exceed any offset and any change of an offset.
     *
     * @return {@code true} if converted, or {@code false} if {@code tzRules.getNextDST()} failed
     * to advance past the current instant (leaving {@code intervals} unchanged)
     */
    public static boolean utcIntervalsToLocal(TimeZoneRules tzRules, LongList intervals, int startIndex, long margin) {
        final int size = intervals.size();
        if (size <= startIndex) {
            return true;
        }
        if (tzRules.hasFixedOffset()) {
            final long offset = tzRules.getOffset(0);
            int writeIndex = startIndex;
            for (int i = startIndex; i < size; i += 2) {
                final long lo = intervals.getQuick(i);
                final long hi = intervals.getQuick(i + 1);
                final long start = lo == Long.MIN_VALUE ? Long.MIN_VALUE : lo + offset;
                final long end = hi == Long.MAX_VALUE ? Long.MAX_VALUE : hi + offset;
                if (start <= end) {
                    intervals.setQuick(writeIndex++, start);
                    intervals.setQuick(writeIndex++, end);
                }
            }
            intervals.setPos(writeIndex);
            return true;
        }
        // Cache the last transition-free run [cachedFrom, cachedNextDst) across consecutive narrow
        // intervals (e.g. daily/hourly TICK lists between two DST transitions).
        long cachedFrom = Long.MAX_VALUE;
        long cachedNextDst = Long.MIN_VALUE;
        long cachedOffset = 0;
        for (int i = startIndex; i < size; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo == Long.MIN_VALUE && hi == Long.MAX_VALUE) {
                intervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
                continue;
            }
            if (lo == Long.MIN_VALUE || hi == Long.MAX_VALUE || lo + 2 * margin >= hi - 2 * margin) {
                // Single window covers the whole interval (or the single finite endpoint).
                final long walkLo = (lo != Long.MIN_VALUE ? lo : hi) - margin;
                final long walkHi = (hi != Long.MAX_VALUE ? hi : lo) + margin;
                if (walkLo >= cachedFrom && walkHi < cachedNextDst) {
                    final long pieceLo = lo != Long.MIN_VALUE ? lo + cachedOffset : Long.MIN_VALUE;
                    final long pieceHi = hi != Long.MAX_VALUE ? hi + cachedOffset : Long.MAX_VALUE;
                    if (pieceLo <= pieceHi) {
                        intervals.add(pieceLo, pieceHi);
                    }
                    continue;
                }
                long instant = walkLo;
                long offset = tzRules.getOffset(instant);
                // the first local time of the run, where the first run starts well before the interval
                long runLo = Long.MIN_VALUE;
                boolean isFirstRun = true;
                while (true) {
                    final long transition = tzRules.getNextDST(instant);
                    if (transition <= instant) {
                        intervals.setPos(size);
                        return false;
                    }
                    final boolean isLastRun = transition > walkHi;
                    if (isFirstRun && isLastRun) {
                        cachedFrom = walkLo;
                        cachedNextDst = transition;
                        cachedOffset = offset;
                    }
                    final long nextOffset = isLastRun ? offset : tzRules.getOffset(transition);
                    // the first local time after the run, where the last run ends well after the interval
                    final long runHi = isLastRun ? Long.MAX_VALUE : transition + Math.max(offset, nextOffset);
                    final long pieceLo = Math.max(lo != Long.MIN_VALUE ? lo + offset : Long.MIN_VALUE, runLo);
                    final long pieceHi = Math.min(hi != Long.MAX_VALUE ? hi + offset : Long.MAX_VALUE, isLastRun ? Long.MAX_VALUE : runHi - 1);
                    if (pieceLo <= pieceHi) {
                        intervals.add(pieceLo, pieceHi);
                    }
                    if (isLastRun) {
                        break;
                    }
                    runLo = runHi;
                    offset = nextOffset;
                    instant = transition;
                    isFirstRun = false;
                }
            } else {
                // Wide finite interval (hi - lo > 4 * margin): every interior local time maps
                // strictly inside [lo, hi], so interior DST transitions cannot create holes. Walk
                // only the two endpoint windows and bridge them directly in O(1).
                final long bridgeLo = walkUtcToLocalLoWindow(tzRules, lo, lo - margin, lo + margin, intervals);
                if (bridgeLo == Long.MIN_VALUE || !walkUtcToLocalHiWindow(tzRules, hi, hi - margin, hi + margin, bridgeLo, intervals)) {
                    intervals.setPos(size);
                    return false;
                }
            }
        }
        // move the pieces down over the UTC intervals, and join overlapping or adjacent pieces
        final int pieceSize = intervals.size() - size;
        for (int k = 0; k < pieceSize; k++) {
            intervals.setQuick(startIndex + k, intervals.getQuick(size + k));
        }
        intervals.setPos(startIndex + pieceSize);
        unionBracketExpandedIntervals(intervals, startIndex);
        return true;
    }

    /**
     * Adds a duration string to a timestamp. Supports multi-unit format like "5h3m31s".
     * Supported units: y (years), M (months), w (weeks), d (days), h (hours),
     * m (minutes), s (seconds), T (millis), u (micros), n (nanos).
     *
     * @param timestampDriver the timestamp driver
     * @param timestamp       the base timestamp
     * @param seq             the duration string
     * @param lo              start position in seq
     * @param lim             end position in seq
     * @param position        position for error reporting
     * @return the new timestamp after adding the duration
     */
    private static long addDuration(
            TimestampDriver timestampDriver,
            long timestamp,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        int numStart = lo;
        int partCount = 0;
        for (int i = lo; i < lim; i++) {
            if (((i - lo) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > lo) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            char c = seq.charAt(i);
            if ((c == '-' || c == '+') && i == numStart) {
                continue;
            }
            if ((c >= '0' && c <= '9') || c == '_') {
                continue;
            }
            // Found a unit character
            if (i == numStart) {
                throw SqlException.$(position, "Expected number before unit '").put(c).put('\'');
            }
            int period;
            try {
                period = Numbers.parseInt(seq, numStart, i);
            } catch (NumericException e) {
                throw SqlException.$(position, "Duration not a number: ").put(seq, numStart, i);
            }
            if (timestampDriver.add(0, c, 1) == Numbers.LONG_NULL) {
                throw SqlException.$(position, "Invalid duration unit: ").put(c);
            }
            timestamp = DateExpressionEvaluator.safeAdd(timestampDriver, timestamp, c, period);
            if (timestamp == Numbers.LONG_NULL) {
                throw DateExpressionEvaluator.timestampRangeException(position, timestampDriver);
            }
            if ((++partCount & ParsedIntervalSuffix.CIRCUIT_BREAKER_PART_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            numStart = i + 1;
        }
        if (numStart < lim) {
            throw SqlException.$(position, "Missing unit at end of duration");
        }
        return timestamp;
    }

    private static void addLinearInterval(long period, int count, LongList out) {
        int k = out.size();
        long lo = out.getQuick(k - 2);
        long hi = out.getQuick(k - 1);
        int n = count - 1;
        if (period < 0) {
            lo += period * n;
            hi += period * n;
            out.setQuick(k - 2, lo);
            out.setQuick(k - 1, hi);
            period = -period;
        }
        int writePoint = k / 2;

        for (int i = 0; i < n; i++) {
            lo += period;
            hi += period;
            writePoint = append(out, writePoint, lo, hi);
        }
    }

    private static void addMonthInterval(TimestampDriver timestampDriver, int period, int count, LongList out) {
        int k = out.size();
        long baseLo = out.getQuick(k - 2);
        long baseHi = out.getQuick(k - 1);
        int writePoint = k / 2;
        int n = count - 1;
        int startOffset;
        int step;
        if (period < 0) {
            startOffset = period * n;
            step = -period;
            out.setQuick(k - 2, timestampDriver.addMonths(baseLo, startOffset));
            out.setQuick(k - 1, timestampDriver.addMonths(baseHi, startOffset));
        } else {
            startOffset = 0;
            step = period;
        }

        for (int i = 1; i <= n; i++) {
            int months = startOffset + step * i;
            writePoint = append(out, writePoint,
                    timestampDriver.addMonths(baseLo, months),
                    timestampDriver.addMonths(baseHi, months));
        }
    }

    private static void addYearIntervals(TimestampDriver timestampDriver, int period, int count, LongList out) {
        int k = out.size();
        long baseLo = out.getQuick(k - 2);
        long baseHi = out.getQuick(k - 1);
        int writePoint = k / 2;
        int n = count - 1;
        int startOffset;
        int step;
        if (period < 0) {
            startOffset = period * n;
            step = -period;
            out.setQuick(k - 2, timestampDriver.addYears(baseLo, startOffset));
            out.setQuick(k - 1, timestampDriver.addYears(baseHi, startOffset));
        } else {
            startOffset = 0;
            step = period;
        }

        for (int i = 1; i <= n; i++) {
            int years = startOffset + step * i;
            writePoint = append(out, writePoint,
                    timestampDriver.addYears(baseLo, years),
                    timestampDriver.addYears(baseHi, years));
        }
    }

    // Gallops forward from startIdx (whose hi is already < targetMicros) to the first even index
    // in (startIdx, endIdx] whose hi >= targetMicros, or endIdx when no session reaches it.
    private static int advanceScheduleTo(LongList schedule, int startIdx, int endIdx, long targetMicros) {
        int lo = (startIdx >>> 1) + 1;
        final int limit = endIdx >>> 1;
        int step = 1;
        while (lo < limit && schedule.getQuick((lo << 1) + 1) < targetMicros) {
            if (limit - lo <= step) {
                return binarySearchScheduleHi(schedule, lo + 1, limit, targetMicros) << 1;
            }
            final int next = lo + step;
            if (schedule.getQuick((next << 1) + 1) >= targetMicros) {
                return binarySearchScheduleHi(schedule, lo + 1, next + 1, targetMicros) << 1;
            }
            lo = next;
            step <<= 1;
        }
        return lo << 1;
    }

    private static void appendCoalescedInterval(LongList dst, int base, long lo, long hi) {
        final int size = dst.size();
        if (size > base) {
            final long prevHi = dst.getQuick(size - 1);
            // The two-clause check avoids prevHi + 1 wrapping around at Long.MAX_VALUE.
            if (lo <= prevHi || lo == prevHi + 1) {
                if (hi > prevHi) {
                    dst.setQuick(size - 1, hi);
                }
                return;
            }
        }
        dst.add(lo, hi);
    }

    private static void appendPaddedInt(StringSink sink, int value, int padWidth) {
        if (padWidth <= 0) {
            Numbers.append(sink, value);
            return;
        }
        // Calculate number of digits
        int digits = 1;
        int temp = value;
        while (temp >= 10) {
            temp /= 10;
            digits++;
        }
        // Add leading zeros
        for (int i = digits; i < padWidth; i++) {
            sink.put('0');
        }
        Numbers.append(sink, value);
    }

    /**
     * Appends repeating intervals in chronological order starting at {@code startStep} (0-based out
     * of {@code count}) into {@code out}, coalescing overlapping or adjacent repeats within the
     * current chunk only, and stops once all repeats are emitted or {@code maxChunkIntervals}
     * disjoint intervals have been written.
     *
     * @return the next unprocessed step index ({@code count} when complete)
     */
    private static int appendRepeatChunk(
            TimestampDriver timestampDriver,
            LongList out,
            long lo,
            long hi,
            int period,
            char periodType,
            int count,
            int startStep,
            int maxChunkIntervals
    ) {
        assert startStep >= 0 && startStep < count && maxChunkIntervals >= 1;
        final int chunkStartWritePoint = out.size() / 2;
        int writePoint = chunkStartWritePoint;
        final int n = count - 1;
        if (periodType == PeriodType.MONTH || periodType == PeriodType.YEAR) {
            final int startOffset = period < 0 ? period * n : 0;
            final int step = period < 0 ? -period : period;
            if (periodType == PeriodType.MONTH) {
                for (int i = startStep; i < count; i++) {
                    final int months = startOffset + step * i;
                    final long rLo = months == 0 ? lo : timestampDriver.addMonths(lo, months);
                    final long rHi = months == 0 ? hi : timestampDriver.addMonths(hi, months);
                    final int nextWritePoint = appendRepeatInterval(out, chunkStartWritePoint, writePoint, maxChunkIntervals, rLo, rHi);
                    if (nextWritePoint < 0) {
                        return i;
                    }
                    writePoint = nextWritePoint;
                }
            } else {
                for (int i = startStep; i < count; i++) {
                    final int years = startOffset + step * i;
                    final long rLo = years == 0 ? lo : timestampDriver.addYears(lo, years);
                    final long rHi = years == 0 ? hi : timestampDriver.addYears(hi, years);
                    final int nextWritePoint = appendRepeatInterval(out, chunkStartWritePoint, writePoint, maxChunkIntervals, rLo, rHi);
                    if (nextWritePoint < 0) {
                        return i;
                    }
                    writePoint = nextWritePoint;
                }
            }
            return count;
        }

        final long rawStep = switch (periodType) {
            case PeriodType.HOUR -> timestampDriver.fromHours(period);
            case PeriodType.MINUTE -> timestampDriver.fromMinutes(period);
            case PeriodType.SECOND -> timestampDriver.fromSeconds(period);
            default -> {
                assert periodType == PeriodType.DAY;
                yield timestampDriver.fromDays(period);
            }
        };
        final long baseLo;
        final long baseHi;
        final long step;
        if (rawStep < 0) {
            baseLo = lo + rawStep * n;
            baseHi = hi + rawStep * n;
            step = -rawStep;
        } else {
            baseLo = lo;
            baseHi = hi;
            step = rawStep;
        }
        long curLo = baseLo + step * startStep;
        long curHi = baseHi + step * startStep;
        for (int i = startStep; i < count; i++) {
            final int nextWritePoint = appendRepeatInterval(out, chunkStartWritePoint, writePoint, maxChunkIntervals, curLo, curHi);
            if (nextWritePoint < 0) {
                return i;
            }
            writePoint = nextWritePoint;
            curLo += step;
            curHi += step;
        }
        return count;
    }

    private static int appendRepeatInterval(
            LongList out,
            int chunkStartWritePoint,
            int writePoint,
            int maxChunkIntervals,
            long lo,
            long hi
    ) {
        if (writePoint > chunkStartWritePoint) {
            final long prevLo = out.getQuick(2 * writePoint - 2);
            final long prevHi = out.getQuick(2 * writePoint - 1);
            // Require lo >= prevLo so signed timestamp or calendar wraparound does not swallow
            // disjoint wrapped intervals. The two-clause check avoids prevHi + 1 overflow.
            if (lo >= prevLo && (lo <= prevHi || lo == prevHi + 1)) {
                if (hi > prevHi) {
                    out.setQuick(2 * writePoint - 1, hi);
                }
                return writePoint;
            }
        }
        if (writePoint - chunkStartWritePoint >= maxChunkIntervals) {
            return -1;
        }
        out.extendAndSet(2 * writePoint + 1, hi);
        out.setQuick(2 * writePoint, lo);
        return writePoint + 1;
    }

    private static void apply(TimestampDriver timestampDriver, LongList temp, long lo, long hi, int period, char periodType, int count) {
        temp.add(lo, hi);
        if (count > 1) {
            switch (periodType) {
                case PeriodType.YEAR:
                    addYearIntervals(timestampDriver, period, count, temp);
                    break;
                case PeriodType.MONTH:
                    addMonthInterval(timestampDriver, period, count, temp);
                    break;
                case PeriodType.HOUR:
                    addLinearInterval(timestampDriver.fromHours(period), count, temp);
                    break;
                case PeriodType.MINUTE:
                    addLinearInterval(timestampDriver.fromMinutes(period), count, temp);
                    break;
                case PeriodType.SECOND:
                    addLinearInterval(timestampDriver.fromSeconds(period), count, temp);
                    break;
                case PeriodType.DAY:
                    addLinearInterval(timestampDriver.fromDays(period), count, temp);
                    break;
            }
        }
    }

    private static void appendFoldedFixedRun(LongList dst, long runMinPrefix, long runMaxPrefix, long runDelta) {
        dst.add(CompiledTickExpression.TAG_FIXED_RUN);
        dst.add((Long.MIN_VALUE + 1L) - runMinPrefix);
        dst.add(Long.MAX_VALUE - runMaxPrefix);
        dst.add(runDelta);
    }

    /**
     * Applies a day-of-week filter to intervals in the output list.
     * For multi-day intervals, optionally expands them into individual days and filters each day.
     * For single-day intervals, checks if the day matches the filter.
     * Uses a variable stride algorithm to jump directly to matching days, avoiding
     * iteration over non-matching days.
     *
     * @param timestampDriver the timestamp driver for day-of-week calculation
     * @param out             the interval list to filter
     * @param startIndex      index to start filtering from
     * @param dayFilterMask   bitmask of allowed days (bit 0 = Monday, bit 6 = Sunday)
     * @param ignoreMultiDay  if true, expand multi-day intervals into individual matching days;
     *                        if false, just filter based on start day (for precise dates with duration)
     */
    private static void applyDayFilter(
            TimestampDriver timestampDriver,
            LongList out,
            int startIndex,
            int dayFilterMask,
            boolean ignoreMultiDay
    ) {
        applyDayFilter(timestampDriver, out, startIndex, dayFilterMask, ignoreMultiDay, null);
    }

    private static void applyDayFilter(
            TimestampDriver timestampDriver,
            LongList out,
            int startIndex,
            int dayFilterMask,
            boolean ignoreMultiDay,
            @Nullable MergeRange dropTarget
    ) {
        assert dayFilterMask != 0; // Callers must check dayFilterMask != 0 before calling
        // A start past the end would extend the list over stale memory below
        assert startIndex <= out.size();

        int originalSize = out.size();
        if (ignoreMultiDay) {
            int writeIdx = startIndex;
            for (int readIdx = startIndex; readIdx < originalSize; readIdx += 2) {
                long lo = out.getQuick(readIdx);
                long hi = out.getQuick(readIdx + 1);
                int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1; // 0-6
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
            return;
        }

        // Pass 1: Count total output intervals using strides (no day-by-day iteration)
        int totalIntervals = 0;
        for (int readIdx = startIndex; readIdx < originalSize; readIdx += 2) {
            long lo = out.getQuick(readIdx);
            long hi = out.getQuick(readIdx + 1);

            long loDay = timestampDriver.startOfDay(lo, 0);
            long hiDay = timestampDriver.startOfDay(hi, 0);

            if (loDay == hiDay) {
                // Single day - just check if start day matches
                int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1; // 0-6
                if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                    totalIntervals++;
                } else if (dropTarget != null) {
                    dropTarget.addDropped(lo, hi);
                }
            } else {
                // Multi-day imprecise interval (year/month) - count matching days using strides
                totalIntervals += countMatchingDays(timestampDriver, loDay, hiDay, dayFilterMask);
            }
        }

        // Write expanded intervals at end of list, then copy back
        // This avoids overwriting data we haven't read yet
        out.setPos(originalSize + totalIntervals * 2);

        int writeIdx = originalSize;
        for (int readIdx = startIndex; readIdx < originalSize; readIdx += 2) {
            long lo = out.getQuick(readIdx);
            long hi = out.getQuick(readIdx + 1);

            long loDay = timestampDriver.startOfDay(lo, 0);
            long hiDay = timestampDriver.startOfDay(hi, 0);

            if (loDay == hiDay) {
                // Single day - keep entire interval if start day matches
                int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1; // 0-6
                if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                    out.setQuick(writeIdx++, lo);
                    out.setQuick(writeIdx++, hi);
                }
            } else {
                // Multi-day imprecise interval (year/month) - expand using strides
                // For imprecise dates: lo is at midnight, hi is at end of last day
                // No clamping needed since currentDay is always within [loDay, hiDay]
                int startDow = timestampDriver.getDayOfWeek(loDay) - 1; // 0-6
                long currentDay = DateExpressionEvaluator.safeAddDays(timestampDriver, loDay, daysToFirstMatch(startDow, dayFilterMask));

                while (currentDay != Numbers.LONG_NULL && currentDay <= hiDay) {
                    out.setQuick(writeIdx++, currentDay);
                    out.setQuick(writeIdx++, timestampDriver.endOfDay(currentDay));

                    int currentDow = timestampDriver.getDayOfWeek(currentDay) - 1;
                    currentDay = DateExpressionEvaluator.safeAddDays(timestampDriver, currentDay, nextMatchingDayStride(currentDow, dayFilterMask));
                }
            }
        }

        // Copy from temp area back to start
        for (int i = 0; i < totalIntervals * 2; i++) {
            out.setQuick(startIndex + i, out.getQuick(originalSize + i));
        }
        out.setPos(startIndex + totalIntervals * 2);
    }

    /**
     * Applies duration suffix to intervals by extending the hi bound of each interval.
     * This is used when both an tick calendar filter and duration are present.
     * The duration is applied after the tick calendar filter to extend trading hours.
     *
     * @param timestampDriver the timestamp driver
     * @param out             the interval list
     * @param startIndex      index to start from
     * @param seq             the duration string (e.g., "1h", "30m")
     * @param lo              start position in seq
     * @param lim             end position in seq
     * @param position        position for error reporting
     */
    private static void applyDurationToIntervals(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList out,
            int startIndex,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            @Nullable MergeRange mergeRange,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable ParsedIntervalSuffix sharedDuration
    ) throws SqlException {
        final int size = out.size();
        assert startIndex + 1 < size;
        final int maxExpandedLeaves = mergeRange == null
                ? maxExpandedLeaves(configuration, configuration.getSqlIntervalMaxIntervalsAfterMerge())
                : 0;
        final ObjectStackPool<ParsedIntervalSuffix> suffixPool = sharedDuration == null ? tlParsedSuffixes.get() : null;
        final ParsedIntervalSuffix parsedDuration = sharedDuration != null ? sharedDuration : suffixPool.next();
        try {
            int i = startIndex + 1;
            final int intervalsToCharge;
            if (sharedDuration == null || !sharedDuration.isParsed) {
                final long firstHi = out.getQuick(i);
                out.setQuick(
                        i,
                        parsedDuration.parseAndApplyDuration(
                                timestampDriver, firstHi, seq, lo, lim, position, mergeRange, maxExpandedLeaves, circuitBreaker
                        )
                );
                if (sharedDuration != null) {
                    sharedDuration.isParsed = true;
                }
                i += 2;
                intervalsToCharge = (size - startIndex) / 2 - 1;
            } else {
                intervalsToCharge = (size - startIndex) / 2;
            }
            if (intervalsToCharge > 0 && parsedDuration.variableStepCount > 1) {
                if (mergeRange != null) {
                    mergeRange.checkAdditionalWorkUnits((long) intervalsToCharge * (parsedDuration.variableStepCount - 1), position);
                } else {
                    final long totalSteps = (long) ((size - startIndex) / 2) * parsedDuration.variableStepCount;
                    if (totalSteps > maxExpandedLeaves) {
                        throw maxExpandedLeavesException(position, maxExpandedLeaves);
                    }
                }
            }
            for (; i < size; i += 2) {
                final long hi = out.getQuick(i);
                out.setQuick(i, parsedDuration.applyDuration(timestampDriver, hi, position, circuitBreaker));
            }
        } catch (SqlException | CairoException e) {
            out.setPos(startIndex);
            throw e;
        } finally {
            if (suffixPool != null) {
                releaseParsedSuffix(suffixPool, parsedDuration);
            }
        }
    }

    /**
     * Applies tick calendar filter and optional duration extension.
     * The filter intersects query intervals with the exchange's trading schedule,
     * then extends each interval's hi bound by the duration if present.
     * When {@code validateIfEmpty} holds and no interval survives the filter, validates the
     * duration syntax and units once without applying timestamp arithmetic.
     */
    private static void applyExchangeFilterAndDuration(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList exchangeSchedule,
            LongList out,
            int startIndex,
            CharSequence durationSeq,
            int durationLo,
            int durationLim,
            int position,
            boolean validateIfEmpty,
            @Nullable MergeRange mergeRange,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        applyExchangeFilterAndDuration(
                timestampDriver,
                configuration,
                exchangeSchedule,
                out,
                startIndex,
                startIndex,
                durationSeq,
                durationLo,
                durationLim,
                position,
                validateIfEmpty,
                mergeRange,
                circuitBreaker,
                null
        );
    }

    private static void applyExchangeFilterAndDuration(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList exchangeSchedule,
            LongList out,
            int startIndex,
            int mergedEnd,
            CharSequence durationSeq,
            int durationLo,
            int durationLim,
            int position,
            boolean validateIfEmpty,
            @Nullable MergeRange mergeRange,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable ParsedIntervalSuffix sharedDuration
    ) throws SqlException {
        applyTickCalendarFilter(timestampDriver, exchangeSchedule, out, startIndex, mergedEnd);
        if (durationLo >= 0) {
            if (startIndex < out.size()) {
                applyDurationToIntervals(
                        timestampDriver, configuration, out, startIndex, durationSeq, durationLo, durationLim,
                        position, mergeRange, circuitBreaker, sharedDuration
                );
            } else if (validateIfEmpty) {
                validateDuration(timestampDriver, durationSeq, durationLo, durationLim, position, circuitBreaker);
            }
        }
    }

    private static void applyFixedOffsetToUtcSlow(
            long offset,
            LongList intervals,
            int startIndex,
            boolean dropEmpty,
            @Nullable MergeRange dropTarget
    ) {
        final int size = intervals.size();
        int writeIndex = startIndex;
        for (int i = startIndex; i < size; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo > hi) {
                if (!dropEmpty && (offset > 0 ? hi >= Long.MIN_VALUE + 1 + offset : lo <= Long.MAX_VALUE + offset)) {
                    intervals.setQuick(writeIndex++, lo - offset);
                    intervals.setQuick(writeIndex++, hi - offset);
                } else if (dropTarget != null) {
                    dropTarget.addDropped(lo, lo);
                }
                continue;
            }
            final long start;
            final long end;
            if (offset > 0) {
                final long minValidLocal = Long.MIN_VALUE + 1 + offset;
                if (hi < minValidLocal) {
                    if (dropTarget != null) {
                        dropTarget.addDropped(lo, hi);
                    }
                    continue;
                }
                start = lo == Long.MIN_VALUE ? Long.MIN_VALUE : (lo < minValidLocal ? Long.MIN_VALUE + 1 : lo - offset);
                end = hi == Long.MAX_VALUE ? Long.MAX_VALUE : hi - offset;
            } else if (offset < 0) {
                final long maxValidLocal = Long.MAX_VALUE + offset;
                if (lo > maxValidLocal) {
                    if (dropTarget != null) {
                        dropTarget.addDropped(lo, hi);
                    }
                    continue;
                }
                start = lo == Long.MIN_VALUE ? Long.MIN_VALUE : lo - offset;
                end = hi == Long.MAX_VALUE ? Long.MAX_VALUE : (hi > maxValidLocal ? Long.MAX_VALUE : hi - offset);
            } else {
                start = lo;
                end = hi;
            }
            intervals.setQuick(writeIndex++, start);
            intervals.setQuick(writeIndex++, end);
        }
        intervals.setPos(writeIndex);
    }

    /**
     * Runs the steps of an element that an incremental merge runs before it unions the intervals,
     * see {@link #mergeIncrementally}, on the intervals from {@code steps.lo} on, and then the steps
     * that wait for the end of the element on its intervals from {@code steps.deferredLo} on, see
     * {@link PendingSteps#isLocalDeferred()}. The element calls it once its expansion completes.
     */
    private static void applyPendingSteps(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList out,
            PendingSteps steps,
            @Nullable MergeRange mergeRange,
            long knownLimit,
            boolean forceDroppedCheck,
            int errorPos,
            String expansion
    ) throws SqlException {
        assert !forceDroppedCheck || mergeRange != null;
        if (!steps.isLocalDeferred()) {
            applyLocalSteps(timestampDriver, configuration, checks, out, steps, steps.lo, mergeRange, errorPos);
            if (mergeRange != null && mergeRange.hasUncheckedDrops) {
                mergeRange.checkDroppedIntervals(configuration, checks, knownLimit, forceDroppedCheck, errorPos, expansion);
            }
        } else if (forceDroppedCheck && mergeRange.hasUncheckedDrops) {
            mergeRange.checkDroppedIntervals(configuration, checks, knownLimit, true, errorPos, expansion);
        }
        final int calendarMergedEnd = !steps.isLocalDeferred() && mergeRange != null && mergeRange.mergeBase == steps.deferredLo
                ? mergeRange.mergedLim
                : steps.deferredLo;
        applyDeferredSteps(
                timestampDriver,
                configuration,
                checks,
                out,
                steps,
                mergeRange,
                calendarMergedEnd,
                mergeRange != null ? mergeRange.circuitBreaker : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER,
                errorPos
        );
    }

    /**
     * Runs the steps of an element that wait for the end of the element on its intervals from
     * {@code steps.deferredLo} on: the tick calendar, after the local steps where they wait too,
     * see {@link PendingSteps#isLocalDeferred()}. A union does not change what these steps keep of
     * the intervals, so the incremental merges join the intervals before them, and the cap counts
     * the intervals before a tick calendar or an expanding day filter shrinks them.
     */
    private static void applyDeferredSteps(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList out,
            PendingSteps steps,
            @Nullable MergeRange mergeRange,
            int calendarMergedEnd,
            SqlExecutionCircuitBreaker circuitBreaker,
            int errorPos
    ) throws SqlException {
        final int lo = steps.deferredLo;
        if (steps.isLocalDeferred()) {
            applyLocalSteps(timestampDriver, configuration, checks, out, steps, lo, null, errorPos);
        }

        // Tick calendar filter applies AFTER timezone conversion (intersects with UTC trading hours)
        if (steps.exchangeSchedule != null) {
            applyExchangeFilterAndDuration(
                    timestampDriver,
                    configuration,
                    steps.exchangeSchedule,
                    out,
                    lo,
                    calendarMergedEnd,
                    steps.durationSeq,
                    steps.durationLo,
                    steps.durationLim,
                    errorPos,
                    false,
                    mergeRange,
                    circuitBreaker,
                    steps.calendarDurationSuffix
            );
        }
    }

    private static void applyLastEncodedIntervalCapped(
            TimestampDriver timestampDriver,
            LongList out,
            int idx,
            int unwindPos,
            long intervalLimit,
            long maxCount,
            int errorPos,
            String expansion
    ) throws SqlException {
        final long lo = decodeIntervalLo(out, idx);
        final long hi = decodeIntervalHi(out, idx);
        final int period = decodePeriod(out, idx);
        final char periodType = decodePeriodType(out, idx);
        final int count = decodePeriodCount(out, idx);
        assert periodType != PeriodType.NONE && count > maxCount && maxCount >= 1;
        out.setPos(idx);
        final int maxChunk = (int) Math.min(maxCount, Integer.MAX_VALUE);
        final int nextStep = appendRepeatChunk(timestampDriver, out, lo, hi, period, periodType, count, 0, maxChunk);
        if (nextStep < count) {
            out.setPos(unwindPos);
            throw tooManyIntervalsException(errorPos, expansion, intervalLimit);
        }
    }

    /**
     * Runs the clip, day filter and timezone steps of an element on its intervals from {@code lo}
     * on, in that order. A clip with UTC endpoints runs after the timezone step instead. Each step
     * processes every interval on its own, so running the steps on the intervals in several batches
     * gives the same result as one run. When {@code mergeRange} is non-null and an interval limit
     * check is active, records dropped intervals into {@code mergeRange} so callers bound
     * expansions that drop large numbers of disjoint intervals.
     * <p>
     * A time list runs the clip, day filter and timezone steps of its enclosing element on each
     * of its slots, see {@link #expandTimeListBracket}, so an element whose intervals come from
     * a time list runs none of them.
     */
    private static void applyLocalSteps(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList out,
            PendingSteps steps,
            int lo,
            @Nullable MergeRange mergeRange,
            int errorPos
    ) throws SqlException {
        if (steps.isElement && steps.hasTimeList) {
            return;
        }
        final MergeRange dropTarget = mergeRange != null && hasIntervalLimitCheck(checks) ? mergeRange : null;
        if (steps.isClipped && !steps.isClippedInUtc) {
            clipIntervals(out, lo, steps.clipLo, steps.clipHi, dropTarget);
        }

        // Day filter applies BEFORE timezone conversion (based on local time)
        if (steps.isDayFiltered) {
            applyDayFilter(timestampDriver, out, lo, steps.dayFilterMask, steps.isMultiDayIgnored, dropTarget);
        }

        if (!steps.hasParsedTz && steps.tzLo >= 0) {
            resolvePendingTimezone(timestampDriver, configuration, steps, errorPos);
        }
        if (steps.hasParsedTz) {
            if (steps.numericTzOffset != Long.MIN_VALUE) {
                applyFixedOffsetToUtc(steps.numericTzOffset, out, lo, false, dropTarget);
            } else {
                assert steps.tzRules != null;
                localIntervalsToUtc(steps.tzRules, out, lo, steps.nextDstCache, dropTarget);
            }
            steps.isTzUsed = true;
        }

        if (steps.isClipped && steps.isClippedInUtc) {
            clipIntervalsToWindows(out, lo, steps.clipWindows, dropTarget);
        }
    }

    /**
     * Applies timezone conversion to all intervals in the output list from outSizeBeforeConversion to end.
     * This converts local timestamps to UTC. Handles both numeric offsets (+03:00) and named
     * timezones (Europe/London). An unbounded end, Long.MIN_VALUE or Long.MAX_VALUE, stays unbounded.
     * <p>
     * A named timezone converts an interval to the instants whose local time falls in it, which
     * takes care of DST changes, see {@link #localIntervalsToUtc}. Where clocks fall back, an
     * interval can turn into two or three, so the number of intervals can grow.
     *
     * @param timestampDriver         the timestamp driver
     * @param out                     the interval list
     * @param outSizeBeforeConversion size of output before intervals that need conversion
     * @param tz                      timezone string
     * @param tzLo                    start index in tz
     * @param tzHi                    end index in tz
     * @param position                position for error reporting
     */
    private static void applyTimezoneToIntervals(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList out,
            int outSizeBeforeConversion,
            CharSequence tz,
            int tzLo,
            int tzHi,
            int position
    ) throws SqlException {
        applyTimezoneToIntervals(timestampDriver, configuration, out, outSizeBeforeConversion, tz, tzLo, tzHi, position, null);
    }

    private static void applyTimezoneToIntervals(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList out,
            int outSizeBeforeConversion,
            CharSequence tz,
            int tzLo,
            int tzHi,
            int position,
            @Nullable MergeRange tzCache
    ) throws SqlException {
        if (tzCache != null) {
            if (!tzCache.hasCachedTz) {
                tzCache.resolveTimezone(timestampDriver, configuration, tz, tzLo, tzHi, position);
            }
            if (tzCache.tzNumericOffset != Long.MIN_VALUE) {
                applyFixedOffsetToUtc(tzCache.tzNumericOffset, out, outSizeBeforeConversion, false);
            } else {
                assert tzCache.tzRules != null;
                localIntervalsToUtc(tzCache.tzRules, out, outSizeBeforeConversion, tzCache.tzDstCache);
            }
            return;
        }
        // Pre-parse timezone once outside the loop to avoid repeated parsing
        final long l = Dates.parseOffset(tz, tzLo, tzHi);
        if (l != Long.MIN_VALUE) {
            // Numeric offset - convert minutes to timestamp units
            applyFixedOffsetToUtc(timestampDriver.fromMinutes(Numbers.decodeLowInt(l)), out, outSizeBeforeConversion, false);
        } else {
            // Named timezone - get timezone rules
            final TimeZoneRules tzRules = resolveNamedTimeZone(timestampDriver, configuration, tz, tzLo, tzHi, position);
            localIntervalsToUtc(tzRules, out, outSizeBeforeConversion);
        }
    }

    private static int binarySearchScheduleHi(LongList schedule, int lo, int hi, long targetMicros) {
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (schedule.getQuick((mid << 1) + 1) < targetMicros) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static void checkEncodedRepeatBudget(
            CairoConfiguration configuration,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker,
            LongList out,
            int outStart,
            int errorPos
    ) throws SqlException {
        final int idx = out.size() - 4;
        if (decodePeriodType(out, idx) != PeriodType.NONE) {
            final int count = decodePeriodCount(out, idx);
            if (count > 1) {
                int maxLeaves = Math.max(1, configuration.getSqlIntervalMaxExpandedLeaves());
                if (count > maxLeaves) {
                    maxLeaves = Math.max(maxLeaves, configuration.getSqlIntervalMaxIntervalsAfterMerge());
                    if (count > maxLeaves) {
                        out.setPos(outStart);
                        throw maxExpandedLeavesException(errorPos, maxLeaves);
                    }
                }
                if (count >= 1024 && circuitBreaker != null) {
                    try {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    } catch (CairoException e) {
                        out.setPos(outStart);
                        throw e;
                    }
                }
            }
        }
    }

    private static void checkEncodedRepeatWorkUnits(MergeRange mergeRange, LongList out, int errorPos) throws SqlException {
        final int idx = out.size() - 4;
        if (decodePeriodType(out, idx) != PeriodType.NONE) {
            final int count = decodePeriodCount(out, idx);
            if (count > 1) {
                try {
                    mergeRange.checkAdditionalWorkUnits(count - 1, errorPos);
                } catch (SqlException | CairoException e) {
                    out.setPos(idx);
                    throw e;
                }
            }
        }
    }

    private static void checkRepeatingIntervalCap(
            TimestampDriver timestampDriver,
            LongList encodedOut,
            int idx,
            int unwindPos,
            long intervalLimit,
            long maxCount,
            @Nullable LongList existing,
            int existingLo,
            int existingHi,
            boolean hasPendingTimezone,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker,
            int errorPos,
            String expansion
    ) throws SqlException {
        if (!isRepeatCapScanNeeded(timestampDriver, encodedOut, idx, maxCount)) {
            return;
        }
        final char periodType = decodePeriodType(encodedOut, idx);
        final int count = decodePeriodCount(encodedOut, idx);
        final int period = decodePeriod(encodedOut, idx);
        final long lo = decodeIntervalLo(encodedOut, idx);
        final long hi = decodeIntervalHi(encodedOut, idx);
        final long minStep = minPeriodSpan(timestampDriver, periodType, period);
        long maxBridged = 0;
        if (existing != null && existingHi > existingLo) {
            assert circuitBreaker != null;
            final long seriesLo = computeRepeatSeriesBound(timestampDriver, lo, hi, period, periodType, count, true, hasPendingTimezone);
            final long seriesHi = computeRepeatSeriesBound(timestampDriver, lo, hi, period, periodType, count, false, hasPendingTimezone);
            long scanned = 0;
            try {
                for (int i = existingLo; i < existingHi; i += 2) {
                    if (i > existingLo && (((i - existingLo) >>> 1) & CIRCUIT_BREAKER_PART_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        scanned++;
                    }
                    final long eLo = existing.getQuick(i);
                    final long eHi = existing.getQuick(i + 1);
                    if (eLo <= eHi) {
                        if ((eHi != Long.MAX_VALUE && eHi + 1 < seriesLo)
                                || (seriesHi != Long.MAX_VALUE && eLo > seriesHi + 1)) {
                            continue;
                        }
                        final long ovLo = Math.max(eLo, seriesLo);
                        final long ovHi = Math.min(eHi, seriesHi);
                        final long bridged = ovLo <= ovHi
                                ? Long.divideUnsigned(ovHi - ovLo, minStep) + 3
                                : 2;
                        if (bridged >= count - maxBridged) {
                            maxBridged = count;
                            break;
                        }
                        maxBridged += bridged;
                    }
                }
            } catch (CairoException e) {
                encodedOut.setPos(unwindPos);
                throw e;
            } finally {
                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                    repeatCapScanIterationCount.addAndGet(scanned);
                }
            }
        }
        if (count - maxBridged > maxCount) {
            encodedOut.setPos(unwindPos);
            throw tooManyIntervalsException(errorPos, expansion, intervalLimit);
        }
    }

    private static long computeRepeatSeriesBound(
            TimestampDriver timestampDriver,
            long lo,
            long hi,
            int period,
            char periodType,
            int count,
            boolean isLower,
            boolean hasPendingTimezone
    ) {
        assert count > 1 && period != 0;
        final long fallback = isLower ? Long.MIN_VALUE : Long.MAX_VALUE;
        final long baseLo = Math.min(lo, hi);
        final long baseHi = Math.max(lo, hi);
        final int n = count - 1;
        final long bound;
        if (periodType == PeriodType.MONTH || periodType == PeriodType.YEAR) {
            final long totalUnits = (long) period * n;
            if (totalUnits < Integer.MIN_VALUE || totalUnits > Integer.MAX_VALUE) {
                return fallback;
            }
            final char unit = periodType == PeriodType.MONTH ? 'M' : 'y';
            final long end = DateExpressionEvaluator.safeAdd(
                    timestampDriver,
                    period > 0 ? baseHi : baseLo,
                    unit,
                    (int) totalUnits
            );
            if (end == Numbers.LONG_NULL) {
                return fallback;
            }
            bound = period > 0 ? (isLower ? baseLo : end) : (isLower ? end : baseHi);
        } else {
            final long absStep = minPeriodSpan(timestampDriver, periodType, period);
            if (absStep == Long.MAX_VALUE || absStep > Long.MAX_VALUE / n) {
                return fallback;
            }
            final long span = absStep * n;
            if (period > 0) {
                if (baseHi > Long.MAX_VALUE - span) {
                    return fallback;
                }
                bound = isLower ? baseLo : baseHi + span;
            } else {
                if (baseLo < Long.MIN_VALUE + span) {
                    return fallback;
                }
                bound = isLower ? baseLo - span : baseHi;
            }
        }
        if (!hasPendingTimezone) {
            return bound;
        }
        final long pad = timestampDriver.fromHours(24);
        return isLower
                ? (bound > Long.MIN_VALUE + pad ? bound - pad : Long.MIN_VALUE)
                : (bound < Long.MAX_VALUE - pad ? bound + pad : Long.MAX_VALUE);
    }

    // The static intervals of a date list that compileTickExpr() compiles are final: in UTC, after
    // the day filter. Once they exceed the cap by more than slack and pending unmerged intervals
    // cover both slack and accumulated non-append merge debt, this unions only the appended tail
    // into the previously merged prefix and returns whether the union still exceeds the cap under
    // isChecked. A list within the cap keeps its intervals as its elements left them.
    private static boolean checkStaticIntervalCount(
            LongList staticIntervals,
            int slack,
            int maxIntervalsAfterMerge,
            boolean isChecked,
            MergeRange mergeRange
    ) {
        assert mergeRange.mergeBase == 0 && mergeRange.ownMergeRangeDepth == 0 && mergeRange.mergedLim <= staticIntervals.size();
        final int total = staticIntervals.size() / 2;
        if (total - slack > maxIntervalsAfterMerge) {
            final int pending = (staticIntervals.size() - mergeRange.mergedLim) / 2;
            if (slack > 0 && pending < Math.max(slack, mergeRange.mergeWorkDebt)) {
                return false;
            }
            if (pending > 0) {
                assert staticIntervals.size() > 2;
                final int mergedCount = unionAppendedIntervals(staticIntervals, 0, mergeRange.mergedLim);
                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                    compileStaticMergeIntervalCount.addAndGet(mergedCount);
                }
                mergeRange.merged(staticIntervals);
                final int intervalCount = staticIntervals.size() / 2;
                mergeRange.updateWorkDebt(Math.max(0, mergedCount - pending), pending, intervalCount, false);
            }
            return isChecked && staticIntervals.size() / 2 > maxIntervalsAfterMerge;
        }
        return false;
    }

    /**
     * Compiles a bare variable (possibly a range like "$today..$today+5bd") into irList, and
     * returns whether {@code timestampDriver} adds every offset unit in it.
     */
    private static boolean compileBareVarElement(
            TimestampDriver timestampDriver,
            CharSequence effectiveSeq,
            int elemListLo,
            int elemListHi,
            int position,
            LongList irList
    ) throws SqlException {
        int rangeOpPos = findRangeOperator(effectiveSeq, elemListLo, elemListHi);
        if (rangeOpPos >= 0) {
            int startExprHi = rangeOpPos;
            int endExprLo = rangeOpPos + 2;
            int endExprHi = elemListHi;
            while (startExprHi > elemListLo && Chars.isAsciiWhitespace(effectiveSeq.charAt(startExprHi - 1))) {
                startExprHi--;
            }
            while (endExprLo < endExprHi && Chars.isAsciiWhitespace(effectiveSeq.charAt(endExprLo))) {
                endExprLo++;
            }
            while (endExprHi > endExprLo && Chars.isAsciiWhitespace(effectiveSeq.charAt(endExprHi - 1))) {
                endExprHi--;
            }
            boolean isBusinessDay = isBusinessDayExpression(effectiveSeq, endExprHi);
            final long startWord = CompiledTickExpression.TAG_RANGE
                    | (isBusinessDay ? CompiledTickExpression.RANGE_BD_BIT : 0L)
                    | DateVariableExpr.parseEncoded(effectiveSeq, elemListLo, startExprHi, position);
            final long endWord = DateVariableExpr.parseEncoded(effectiveSeq, endExprLo, endExprHi, position);
            irList.add(startWord);
            irList.add(endWord);
            return DateVariableExpr.hasKnownOffsetUnit(timestampDriver, startWord)
                    && DateVariableExpr.hasKnownOffsetUnit(timestampDriver, endWord);
        }
        final long word = CompiledTickExpression.TAG_SINGLE_VAR
                | DateVariableExpr.parseEncoded(effectiveSeq, elemListLo, elemListHi, position);
        irList.add(word);
        return DateVariableExpr.hasKnownOffsetUnit(timestampDriver, word);
    }

    /**
     * Iterates comma-separated elements within a bracket list. Appends each distinct date variable
     * element to irList, collects the intervals of the static elements with the day filter and the
     * time zone applied, and flushes each static segment before the next distinct date variable
     * range (and at the end of the list) where the first static element of that segment stood, so
     * {@link CompiledTickExpression#evaluate} meets each fixed date on the same side of every date
     * variable range as the parser does. Fails when the distinct date variable elements times
     * max(1, timeOverrideCount) exceed the interval cap.
     *
     * @param isStaticOwnExtent   whether each static element keeps its own extent in UTC, see
     *                            {@link #compileStaticElement}
     * @param isStaticCapChecked  whether the static intervals of the list fail on more intervals than
     *                            the cap, rather than only union to bound the memory, see
     *                            {@link #compileTickExpr}
     * @param isDurationValidated whether Phase 3c ({@link #compileDurationParts}) already verified
     *                            every duration unit in the suffix
     * @return number of elements appended, {@link #COMPILE_FALLBACK_PARSE} when a date variable
     * element has an offset unit that {@code timestampDriver} does not add or non-own-extent static
     * segments across ranges exceed the cap, or {@link #COMPILE_OWN_EXTENT_OVERFLOW} when static
     * own-extents exceed the cap
     */
    private static int compileBracketListElements(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int elemListLo,
            int elemListHi,
            int timeLo,
            int timeHi,
            int timeOverrideCount,
            int tzMarkerPos,
            int durationSemicolon,
            int durationHi,
            int tzContentHi,
            int dayFilterMask,
            LongList exchangeSchedule,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            boolean isStaticOwnExtent,
            boolean isStaticCapChecked,
            boolean isDurationValidated,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        // Every evaluate() emits all static intervals of the list, so the list keeps at most the cap
        // of them, as parseTickExpr() keeps a list within the cap.
        final LongList staticIntervals = tlCompileStaticIntervals.get();
        staticIntervals.clear();
        final ObjectStackPool<MergeRange> mergeRanges = tlMergeRanges.get();
        final MergeRange compileMergeRange = mergeRanges.next().of(0, configuration, circuitBreaker);
        final ObjectStackPool<ParsedIntervalSuffix> suffixPool = durationSemicolon >= 0 ? tlParsedSuffixes.get() : null;
        final ParsedIntervalSuffix listSuffix = suffixPool != null
                ? suffixPool.next().of(effectiveSeq, durationSemicolon, durationHi)
                : null;
        try {
            return compileBracketListElements0(
                    timestampDriver, configuration, effectiveSeq,
                    elemListLo, elemListHi,
                    timeLo, timeHi, timeOverrideCount, tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                    dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                    position, irList, parseSink, tmp, staticIntervals,
                    isStaticOwnExtent, isStaticCapChecked, isDurationValidated, compileMergeRange, listSuffix
            );
        } finally {
            releaseParsedSuffix(suffixPool, listSuffix);
            mergeRanges.release(compileMergeRange);
            releaseOversizedScratch(tlCompileStaticIntervals, staticIntervals);
        }
    }

    private static int compileBracketListElements0(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int elemListLo,
            int elemListHi,
            int timeLo,
            int timeHi,
            int timeOverrideCount,
            int tzMarkerPos,
            int durationSemicolon,
            int durationHi,
            int tzContentHi,
            int dayFilterMask,
            LongList exchangeSchedule,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            LongList staticIntervals,
            boolean isStaticOwnExtent,
            boolean isStaticCapChecked,
            boolean isDurationValidated,
            MergeRange compileMergeRange,
            @Nullable ParsedIntervalSuffix listSuffix
    ) throws SqlException {
        // evaluate() emits up to max(1, T) intervals for each date variable element, per day of a
        // range, on every execution, so the list keeps at most the cap of them, as parseTickExpr()
        // keeps a list within the cap. An element that repeats an earlier one emits the same
        // intervals for every "now", so the list stores and counts it once.
        final LongLongHashSet dateVarElements = tlCompileDateVarElements.get();
        dateVarElements.clear();
        final int dateVarIntervalsPerElement = Math.max(1, timeOverrideCount);
        long dateVarIntervalCount = 0;
        final int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
        final int mergeThreshold = incrementalMergeThreshold(configuration);
        // where the first static element of the current segment stands among the date variables, or -1
        int staticIrIndex = -1;
        // total STATIC entries flushed across earlier segments, or -1 after a multi-segment cap overflow
        int flushedStaticCount = 0;
        int elemCount = 0;
        int parsedElemCount = 0;
        boolean hasUnknownUnit = false;
        int depth = 0;
        int elementStart = elemListLo;
        while (elementStart < elemListHi && Chars.isAsciiWhitespace(effectiveSeq.charAt(elementStart))) {
            elementStart++;
            if (((elementStart - elemListLo) & CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                compileMergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }

        for (int elementEnd = elementStart; elementEnd <= elemListHi; elementEnd++) {
            if (((elementEnd - elemListLo) & CIRCUIT_BREAKER_CHAR_MASK) == 0 && elementEnd > elemListLo) {
                compileMergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            char c = elementEnd < elemListHi ? effectiveSeq.charAt(elementEnd) : ',';

            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (c == ',' && depth == 0) {
                if ((++parsedElemCount & CIRCUIT_BREAKER_PART_MASK) == 0) {
                    compileMergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                int es = elementStart;
                int ee = elementEnd;
                while (es < ee && Chars.isAsciiWhitespace(effectiveSeq.charAt(es))) {
                    es++;
                }
                while (ee > es && Chars.isAsciiWhitespace(effectiveSeq.charAt(ee - 1))) {
                    ee--;
                }
                if (es >= ee) {
                    throw SqlException.$(position, "Empty element in date list");
                }

                if (effectiveSeq.charAt(es) == '$') {
                    final int elementLo = irList.size();
                    hasUnknownUnit |= !compileVarElement(timestampDriver, effectiveSeq, es, ee, position, irList);
                    // a RANGE takes two words, a SINGLE_VAR one
                    final boolean isRange = irList.size() - elementLo > 1;
                    final long firstWord = irList.getQuick(elementLo);
                    final long secondWord = isRange ? irList.getQuick(elementLo + 1) : 0;
                    if (dateVarElements.add(firstWord, secondWord)) {
                        elemCount++;
                        dateVarIntervalCount += dateVarIntervalsPerElement;
                        if (dateVarIntervalCount > maxIntervalsAfterMerge) {
                            throw SqlException.$(position, "Bracket expansion produces too many intervals (max ")
                                    .put(maxIntervalsAfterMerge).put(')');
                        }
                        // Only a day-iterating range merges and checks the interval limit mid-list;
                        // a point-in-time range emits a single interval like SINGLE_VAR.
                        final boolean isDayRange = isRange
                                && (DateVariableExpr.isDayLevel(firstWord) || DateVariableExpr.isDayLevel(secondWord));
                        if (isDayRange && staticIntervals.size() > 0) {
                            irList.setPos(elementLo);
                            flushedStaticCount = flushStaticIntervals(
                                    irList,
                                    staticIntervals,
                                    staticIrIndex,
                                    flushedStaticCount,
                                    maxIntervalsAfterMerge,
                                    isStaticOwnExtent,
                                    isStaticCapChecked,
                                    true,
                                    compileMergeRange,
                                    position
                            );
                            if (flushedStaticCount == COMPILE_OWN_EXTENT_OVERFLOW) {
                                return COMPILE_OWN_EXTENT_OVERFLOW;
                            }
                            staticIrIndex = -1;
                            irList.add(firstWord);
                            irList.add(secondWord);
                        }
                    } else {
                        irList.setPos(elementLo);
                    }
                } else {
                    if (isStaticOwnExtent) {
                        try {
                            compileStaticElement(
                                    timestampDriver, configuration, effectiveSeq,
                                    es, ee, timeLo, timeHi, tzMarkerPos,
                                    durationSemicolon, durationHi, tzContentHi,
                                    dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                                    maxIntervalsAfterMerge, mergeThreshold,
                                    position, staticIntervals, parseSink, tmp, true, true, isDurationValidated, compileMergeRange, listSuffix
                            );
                        } catch (SqlException e) {
                            if (Chars.startsWith(e.getFlyweightMessage(), "Bracket expansion produces too many intervals")) {
                                return COMPILE_OWN_EXTENT_OVERFLOW;
                            }
                            throw e;
                        }
                        if (checkStaticIntervalCount(staticIntervals, mergeThreshold, maxIntervalsAfterMerge, true, compileMergeRange)) {
                            return COMPILE_OWN_EXTENT_OVERFLOW;
                        }
                    } else {
                        compileStaticElement(
                                timestampDriver, configuration, effectiveSeq,
                                es, ee, timeLo, timeHi, tzMarkerPos,
                                durationSemicolon, durationHi, tzContentHi,
                                dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                                maxIntervalsAfterMerge, mergeThreshold,
                                position, staticIntervals, parseSink, tmp, false, isStaticCapChecked, isDurationValidated, compileMergeRange, listSuffix
                        );
                        if (exchangeSchedule == null) {
                            irList.setQuick(
                                    CompiledTickExpression.IR_HEADER_INDEX,
                                    irList.getQuick(CompiledTickExpression.IR_HEADER_INDEX) | CompiledTickExpression.HDR_HAS_STATIC_ELEMENT_BIT
                            );
                        }
                        if (checkStaticIntervalCount(staticIntervals, mergeThreshold, maxIntervalsAfterMerge, isStaticCapChecked, compileMergeRange)) {
                            throw SqlException.$(position, "Bracket expansion produces too many intervals (max ")
                                    .put(maxIntervalsAfterMerge).put(')');
                        }
                    }
                    if (staticIrIndex < 0 && staticIntervals.size() > 0) {
                        staticIrIndex = irList.size();
                    }
                }
                elementStart = elementEnd + 1;
            }
        }
        if (compileMergeRange.hasUncheckedDrops) {
            compileMergeRange.checkDroppedIntervals(configuration, TICK_CHECK_ALL, maxIntervalsAfterMerge, true, position, "Bracket expansion");
        }
        assert !compileMergeRange.hasUncheckedDrops;
        flushedStaticCount = flushStaticIntervals(
                irList,
                staticIntervals,
                staticIrIndex,
                flushedStaticCount,
                maxIntervalsAfterMerge,
                isStaticOwnExtent,
                isStaticCapChecked,
                false,
                compileMergeRange,
                position
        );
        if (flushedStaticCount == COMPILE_OWN_EXTENT_OVERFLOW) {
            return COMPILE_OWN_EXTENT_OVERFLOW;
        }
        return hasUnknownUnit || flushedStaticCount < 0 ? COMPILE_FALLBACK_PARSE : elemCount + flushedStaticCount;
    }

    /**
     * Parses duration parts (e.g. "6h30m"), folds consecutive fixed-length runs into 4-long
     * {@link CompiledTickExpression#TAG_FIXED_RUN} records, and appends the folded duration section
     * to {@code irList}.
     *
     * @return number of longs appended to {@code irList}, {@link #COMPILE_DURATION_UNKNOWN_UNIT}
     * when any part has a unit that the timestamp driver does not add, or
     * {@link #COMPILE_DURATION_OVERSIZED} when the folded duration section exceeds
     * {@link #MAX_RETAINED_SCRATCH_CAPACITY} longs (so the expression falls back to
     * parse-on-evaluation without pinning an oversized IR array)
     */
    private static int compileDurationParts(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int durationLo,
            int durationHi,
            int position,
            LongList irList,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        final int startPos = irList.size();
        int durationWordCount = 0;
        int partCount = 0;
        boolean hasUnknownUnit = false;
        boolean isOversized = false;
        boolean hasRunParts = false;
        long runDelta = 0L;
        long runMinPrefix = 0L;
        long runMaxPrefix = 0L;
        int numStart = durationLo;
        for (int i = durationLo; i < durationHi; i++) {
            if (((i - durationLo) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > durationLo) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            char c = seq.charAt(i);
            if ((c == '-' || c == '+') && i == numStart) {
                continue;
            }
            if (Chars.isAsciiDigit(c) || c == '_') {
                continue;
            }
            if (i == numStart) {
                throw SqlException.$(position, "Expected number before unit '").put(c).put('\'');
            }
            int value;
            try {
                value = Numbers.parseInt(seq, numStart, i);
            } catch (NumericException e) {
                throw SqlException.$(position, "Duration not a number: ").put(seq, numStart, i);
            }
            if ((++partCount & ParsedIntervalSuffix.CIRCUIT_BREAKER_PART_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            // add() returns LONG_NULL for a unit that the driver does not add, as addDuration() checks
            if (timestampDriver.add(0, c, 1) == Numbers.LONG_NULL) {
                hasUnknownUnit = true;
            } else if (!hasUnknownUnit && !isOversized) {
                boolean isFolded = false;
                if (CompiledTickExpression.isFixedDurationUnit(c)) {
                    final long partDelta = DateExpressionEvaluator.safeAdd(timestampDriver, 0L, c, value);
                    if (partDelta != Numbers.LONG_NULL) {
                        final long nextDelta = DateExpressionEvaluator.safeAddTicks(runDelta, partDelta);
                        if (nextDelta != Numbers.LONG_NULL) {
                            runDelta = nextDelta;
                            if (runDelta < runMinPrefix) {
                                runMinPrefix = runDelta;
                            }
                            if (runDelta > runMaxPrefix) {
                                runMaxPrefix = runDelta;
                            }
                            hasRunParts = true;
                            isFolded = true;
                        }
                    }
                }
                if (!isFolded) {
                    if (hasRunParts) {
                        if (durationWordCount + 4 > MAX_RETAINED_SCRATCH_CAPACITY) {
                            isOversized = true;
                        } else {
                            appendFoldedFixedRun(irList, runMinPrefix, runMaxPrefix, runDelta);
                            durationWordCount += 4;
                        }
                        runDelta = 0L;
                        runMinPrefix = 0L;
                        runMaxPrefix = 0L;
                        hasRunParts = false;
                    }
                    if (!isOversized) {
                        if (durationWordCount + 1 > MAX_RETAINED_SCRATCH_CAPACITY) {
                            isOversized = true;
                        } else {
                            irList.add(CompiledTickExpression.encodeDuration(c, value));
                            durationWordCount++;
                        }
                    }
                }
            }
            numStart = i + 1;
        }
        if (numStart < durationHi) {
            throw SqlException.$(position, "Missing unit at end of duration");
        }
        if (hasUnknownUnit) {
            irList.setPos(startPos);
            return COMPILE_DURATION_UNKNOWN_UNIT;
        }
        if (!isOversized && hasRunParts) {
            if (durationWordCount + 4 > MAX_RETAINED_SCRATCH_CAPACITY) {
                isOversized = true;
            } else {
                appendFoldedFixedRun(irList, runMinPrefix, runMaxPrefix, runDelta);
                durationWordCount += 4;
            }
        }
        if (isOversized) {
            irList.setPos(startPos);
            return COMPILE_DURATION_OVERSIZED;
        }
        return durationWordCount;
    }

    /**
     * Appends element entries (SINGLE_VAR, STATIC, RANGE) to irList.
     *
     * @return number of elements appended, or -1 when a date variable element has an offset unit
     * that {@code timestampDriver} does not add
     */
    private static int compileElements(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int elemListLo,
            int elemListHi,
            boolean isBareVar,
            boolean isPerSlotZoneTimeList,
            int timeLo,
            int timeHi,
            int irTimeOverridesLo,
            int timeOverrideCount,
            int durationWordCount,
            int tzMarkerPos,
            int durationSemicolon,
            int durationHi,
            int tzContentHi,
            int dayFilterMask,
            LongList exchangeSchedule,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        if (isBareVar) {
            final int elementLo = irList.size();
            if (!compileBareVarElement(timestampDriver, effectiveSeq, elemListLo, elemListHi, position, irList)) {
                return -1;
            }
            if (timeOverrideCount > configuration.getSqlIntervalMaxIntervalsAfterMerge()) {
                if (isPerSlotZoneTimeList) {
                    // Per-slot timezones can collapse overlapping slots across different offsets
                    // or DST rules; fall back to parseTickExpr() so the cap runs on merged UTC
                    // intervals and oversized IR is never cached.
                    return -1;
                }
                // A point-in-time element ignores the time overrides when its IR runs, and a day-level
                // range or day-filtered variable can emit zero intervals at compile time (e.g. a weekend
                // 0bd range, a reversed mixed range, or an excluded weekday), while parseTickExpr() and
                // active-day evaluations enforce the interval cap on the time suffix. Check the merged
                // override count here so bare literals match bind variables and fail consistently on
                // every day/hour without rejecting >cap overlapping or duration-merged slots.
                final long firstWord = irList.getQuick(elementLo);
                final boolean isRange = irList.size() - elementLo > 1;
                final boolean isPointInTime = !DateVariableExpr.isDayLevel(firstWord)
                        && (!isRange || !DateVariableExpr.isDayLevel(irList.getQuick(elementLo + 1)));
                // Only merge in local/fixed-offset coordinates when all slots share the same
                // simple zone representation and there is no named list timezone (DST rules).
                // Otherwise fall back to parseTickExpr(), where validateTimeSuffix() evaluates
                // exact timezone conversions on the date and enforces the cap.
                if (tzRules != null) {
                    return -1;
                }
                final long firstZoneMatch = irList.getQuick(irTimeOverridesLo + 2);
                assert firstZoneMatch == CompiledTickExpression.ZONE_INHERIT_GLOBAL;
                for (int j = 1; j < timeOverrideCount; j++) {
                    assert irList.getQuick(irTimeOverridesLo + j * 3 + 2) == CompiledTickExpression.ZONE_INHERIT_GLOBAL;
                }
                final boolean applyDuration = !isPointInTime && durationWordCount != 0 && exchangeSchedule == null;
                long fixedDurationMin = Long.MIN_VALUE + 1L;
                long fixedDurationMax = Long.MAX_VALUE;
                long fixedDurationDelta = 0L;
                if (applyDuration) {
                    if (durationWordCount != 4
                            || irList.getQuick(CompiledTickExpression.IR_PREFIX_SIZE) != CompiledTickExpression.TAG_FIXED_RUN) {
                        return -1;
                    }
                    fixedDurationMin = irList.getQuick(CompiledTickExpression.IR_PREFIX_SIZE + 1);
                    fixedDurationMax = irList.getQuick(CompiledTickExpression.IR_PREFIX_SIZE + 2);
                    fixedDurationDelta = irList.getQuick(CompiledTickExpression.IR_PREFIX_SIZE + 3);
                }
                tmp.clear();
                for (int j = 0; j < timeOverrideCount; j++) {
                    if (((j + 1) & CIRCUIT_BREAKER_PART_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final int slot = irTimeOverridesLo + j * 3;
                    final long offset = irList.getQuick(slot);
                    if (applyDuration) {
                        if (offset < fixedDurationMin || offset > fixedDurationMax) {
                            return -1;
                        }
                        final long endExclusive = offset + fixedDurationDelta;
                        tmp.add(resolveDurationLo(offset, endExclusive), resolveDurationHi(offset, endExclusive));
                    } else {
                        tmp.add(offset, offset + irList.getQuick(slot + 1));
                    }
                }
                mergeAndValidateIntervals(configuration, TICK_CHECK_INTERVAL_LIMIT, tmp, 0, 0, position);
                tmp.clear();
            }
            return 1;
        }
        return compileBracketListElements(
                timestampDriver, configuration, effectiveSeq,
                elemListLo, elemListHi,
                timeLo, timeHi, timeOverrideCount, tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                position, irList, parseSink, tmp, false, true, true, circuitBreaker
        );
    }

    /**
     * Finds the end of a bare variable expression (stops at '@', ';', or 'T' followed by a digit
     * or a bracket).
     */
    private static int compileFindBareVarEnd(CharSequence seq, int from, int lim) {
        int pos = from;
        while (pos < lim) {
            char c = seq.charAt(pos);
            if (c == '@' || c == ';') {
                break;
            }
            if (c == 'T' && DateExpressionEvaluator.isTimeSuffixStart(seq, pos + 1, lim)) {
                break;
            }
            pos++;
        }
        return pos;
    }

    /**
     * Finds the first occurrence of {@code target} in [from, lim), or returns -1 if not found.
     */
    private static int compileFindCharOrNeg1(CharSequence seq, int from, int lim, char target) {
        for (int i = from; i < lim; i++) {
            if (seq.charAt(i) == target) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Finds the matching ']' for a '[' that was already consumed.
     */
    private static int compileFindClosingBracket(CharSequence seq, int from, int lim, int position) throws SqlException {
        int bracketDepth = 1;
        for (int i = from; i < lim; i++) {
            char c = seq.charAt(i);
            if (c == '[') {
                bracketDepth++;
            } else if (c == ']' && --bracketDepth == 0) {
                return i;
            }
        }
        throw SqlException.$(position, "Unclosed '[' in date list");
    }

    /**
     * Finds the first occurrence of {@code target} in [from, lim), or returns lim if not found.
     */
    private static int compileFindSemicolonOrEnd(CharSequence seq, int from, int lim) {
        for (int i = from; i < lim; i++) {
            if (seq.charAt(i) == ';') {
                return i;
            }
        }
        return lim;
    }

    /**
     * Handles imprecise (month or year level) date elements that have a time
     * override suffix. Expands the imprecise date to individual days, then
     * builds a precise YYYY-MM-DD + time string for each day and parses it.
     * This allows expressions like {@code [2024-01, 2024-02]T09:30#workday;6h29m}
     * and {@code 2024-[01..02]T09:30} to work without requiring explicit day ranges.
     * Appends the interval of each day to staticIntervals, with the day filter and the
     * time zone applied, and checks the static intervals of the list after each day.
     */
    private static void compileImpreciseDateWithTime(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int es,
            int ee,
            int timeLo,
            int timeHi,
            int durationSemicolon,
            int durationHi,
            int dayFilterMask,
            LongList exchangeSchedule,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules,
            int maxIntervalsAfterMerge,
            int mergeThreshold,
            int position,
            LongList staticIntervals,
            StringSink parseSink,
            LongList tmp,
            MergeRange compileMergeRange,
            @Nullable ParsedIntervalSuffix listSuffix
    ) throws SqlException {
        // Step 1: Parse date-only portion (with bracket expansion if needed)
        parseSink.clear();
        parseSink.put(effectiveSeq, es, ee);
        tmp.clear();

        boolean elemHasBrackets = false;
        for (int j = es; j < ee; j++) {
            if (effectiveSeq.charAt(j) == '[') {
                elemHasBrackets = true;
                break;
            }
        }

        if (elemHasBrackets) {
            StringSink expansionSink = tlCompileSink3.get();
            expansionSink.clear();
            // step 2 below filters every day of every interval, so no step is pending here
            final int savedMergedLim = compileMergeRange.mergedLim;
            final int savedMergeWorkDebt = compileMergeRange.mergeWorkDebt;
            final int savedOverCapMergeDebt = compileMergeRange.overCapMergeDebt;
            compileMergeRange.openMergeRange(0);
            compileMergeRange.isDurationValidated = false;
            try {
                expandBracketsRecursive(
                        timestampDriver, configuration, TICK_CHECK_ALL, parseSink,
                        0, parseSink.length(), null,
                        position, tmp,
                        expansionSink, 0, true, false, compileMergeRange, null,
                        null, -1, -1,
                        null, false
                );
            } finally {
                compileMergeRange.restoreMergeRange(0, savedMergedLim, savedMergeWorkDebt, savedOverCapMergeDebt);
            }
        } else {
            parseIntervalSuffix(timestampDriver, parseSink, 0, parseSink.length(), position, tmp, IntervalOperation.INTERSECT, DURATION_APPLY, compileMergeRange.circuitBreaker);
            assert decodePeriodType(tmp, tmp.size() - 4) == PeriodType.NONE;
            applyLastEncodedInterval(timestampDriver, tmp);
        }

        // Step 2: Expand each multi-day interval directly to individual days, build
        // "YYYY-MM-DD" + time suffix (keeping the duration in listSuffix), and parse it to the end of staticIntervals.
        // Day filter is only applied at compile time when there is no exchange schedule.
        // A negative duration part (e.g. ";-2h", ";1h-3h", ";-1M+30d") can move interval lo to an
        // earlier day, so pre-filtering anchor days before applying the duration would drop
        // intervals whose post-duration lo lands on a matching weekday (e.g. Saturday T00:30;-2h
        // starts on Friday 22:30). Skip the pre-filter when the duration contains '-' and let
        // finishStaticIntervals() filter once on the final lo.
        final int effectiveDayMask = exchangeSchedule == null ? dayFilterMask : 0;
        final boolean hasNegativeDuration = durationSemicolon >= 0
                && compileFindCharOrNeg1(effectiveSeq, durationSemicolon + 1, durationHi, '-') >= 0;
        final int preFilterMask = hasNegativeDuration ? 0 : effectiveDayMask;
        final int postFilterMask = preFilterMask == 0 ? effectiveDayMask : 0;
        final int origSize = tmp.size();
        for (int r = 0; r < origSize; r += 2) {
            final long lo = tmp.getQuick(r);
            final long hi = tmp.getQuick(r + 1);
            final long loDay = timestampDriver.startOfDay(lo, 0);
            final long hiDay = timestampDriver.startOfDay(hi, 0);
            long currentDay = loDay;
            while (currentDay != Numbers.LONG_NULL && currentDay <= hiDay) {
                compileMergeRange.checkWorkUnit(position);
                if (preFilterMask == 0 || (preFilterMask & (1 << (timestampDriver.getDayOfWeek(currentDay) - 1))) != 0) {
                    final int year = timestampDriver.getYear(currentDay);
                    final int month = timestampDriver.getMonthOfYear(currentDay);
                    final int dayOfMonth = timestampDriver.getDayOfMonth(currentDay);

                    parseSink.clear();
                    appendPaddedInt(parseSink, year, 4);
                    parseSink.put('-');
                    appendPaddedInt(parseSink, month, 2);
                    parseSink.put('-');
                    appendPaddedInt(parseSink, dayOfMonth, 2);
                    parseSink.put(effectiveSeq, timeLo, timeHi);

                    final int dayLo = staticIntervals.size();
                    parseIntervalWithSuffix(
                            timestampDriver, parseSink, 0, parseSink.length(), position,
                            staticIntervals, IntervalOperation.INTERSECT, DURATION_APPLY,
                            listSuffix, compileMergeRange, compileMergeRange.circuitBreaker
                    );
                    assert decodePeriodType(staticIntervals, staticIntervals.size() - 4) == PeriodType.NONE;
                    applyLastEncodedInterval(timestampDriver, staticIntervals);
                    finishStaticIntervals(timestampDriver, staticIntervals, dayLo, postFilterMask, numericTzOffset, tzRules);
                    // compileMode() leaves no IR to a list with a tick calendar, a duration and such an element
                    if (staticIntervals.size() > dayLo
                            && checkStaticIntervalCount(staticIntervals, mergeThreshold, maxIntervalsAfterMerge, true, compileMergeRange)) {
                        throw SqlException.$(position, "Bracket expansion produces too many intervals (max ")
                                .put(maxIntervalsAfterMerge).put(')');
                    }
                }
                currentDay = DateExpressionEvaluator.safeAddDays(timestampDriver, currentDay, 1);
            }
        }
    }

    /**
     * Parses a single time element (e.g. "09:00" or "09:00@+05:00") and appends
     * one (offset, width, zoneMatch) triple to irList.
     *
     * @return true if encoded into irList, or false if the time is accepted by
     * {@link #parseTickExpr} (e.g. ISO 'Z' or numeric offset suffix) but cannot be encoded in IR
     */
    private static boolean compileOneTimeOverride(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int elemStart,
            int elemEnd,
            boolean hasDuration,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp
    ) throws SqlException {
        int es = elemStart;
        int etzHi = elemEnd;
        while (es < etzHi && Chars.isAsciiWhitespace(effectiveSeq.charAt(es))) {
            es++;
        }
        while (etzHi > es && Chars.isAsciiWhitespace(effectiveSeq.charAt(etzHi - 1))) {
            etzHi--;
        }
        if (es >= etzHi) {
            throw SqlException.$(position, "Empty element in time list");
        }

        // Find per-element timezone marker
        int elemTzMarker = compileFindCharOrNeg1(effectiveSeq, es, etzHi, '@');
        int timeEnd = elemTzMarker >= 0 ? elemTzMarker : etzHi;

        parseSink.clear();
        parseSink.put("1970-01-01T");
        parseSink.put(effectiveSeq, es, timeEnd);
        tmp.clear();
        try {
            timestampDriver.parseInterval(parseSink, 0, parseSink.length(), IntervalOperation.INTERSECT, tmp);
        } catch (NumericException e) {
            if (isParserAcceptedTime(timestampDriver, parseSink, hasDuration)) {
                return false;
            }
            throw SqlException.$(position, "Invalid time in time list: ").put(effectiveSeq, es, timeEnd);
        }
        long tLo = decodeIntervalLo(tmp, 0);
        long tHi = decodeIntervalHi(tmp, 0);

        // Per-element timezone: keep tLo/tHi in pure local time so duration, day filtering, and
        // overflow checks run in local coordinates before timezone conversion.
        long zoneMatch = CompiledTickExpression.ZONE_INHERIT_GLOBAL;
        if (elemTzMarker >= 0) {
            int etzLo = elemTzMarker + 1;
            try {
                long l = Dates.parseOffset(effectiveSeq, etzLo, etzHi);
                if (l != Long.MIN_VALUE) {
                    zoneMatch = CompiledTickExpression.encodeNumericSlotZone(Numbers.decodeLowInt(l));
                } else {
                    DateLocale dateLocale = configuration.getDefaultDateLocale();
                    zoneMatch = dateLocale.matchZone(effectiveSeq, etzLo, etzHi);
                }
            } catch (NumericException e) {
                throw SqlException.$(position, "invalid timezone in time list: ").put(effectiveSeq, etzLo, etzHi);
            }
        }

        irList.add(tLo);
        irList.add(tHi - tLo);
        irList.add(zoneMatch);
        return true;
    }

    /**
     * Compiles a static (non-variable) element by pre-computing its [lo, hi] intervals and appending
     * them to staticIntervals, with the day filter and the time zone applied.
     * <p>
     * Each date of the element parses with the duration of the list, so the duration fails it as it
     * fails the date without a tick calendar. Otherwise the duration makes it a window from its start
     * as long as the duration, in local time, which this method converts with the timezone of the
     * list (or, for nested time-list slots, each slot's own timezone with the list's timezone as
     * fallback, after the day filter runs in local time), matching {@link #parseTickExpr}. With
     * isStaticOwnExtent, which {@link #compileTickExpr} passes only for a list with a tick calendar
     * whose only ';' starts its duration, each date keeps its own extent instead, see
     * {@link PendingSteps#isDurationAfterCalendar}. The own extents of a date can stay apart
     * where its windows merged, so the expansion merges the new ones into those merged so far, see
     * {@link PendingSteps#isAppendedUnion}, and fails where more of them remain than the limit.
     */
    private static void compileStaticElement(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int es,
            int ee,
            int timeLo,
            int timeHi,
            int tzMarkerPos,
            int durationSemicolon,
            int durationHi,
            int tzContentHi,
            int dayFilterMask,
            LongList exchangeSchedule,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules,
            int maxIntervalsAfterMerge,
            int mergeThreshold,
            int position,
            LongList staticIntervals,
            StringSink parseSink,
            LongList tmp,
            boolean isStaticOwnExtent,
            boolean isStaticCapChecked,
            boolean isDurationValidated,
            MergeRange compileMergeRange,
            @Nullable ParsedIntervalSuffix listSuffix
    ) throws SqlException {
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            staticElementCompileCallCount.incrementAndGet();
        }
        // When the date has month or year precision and a time override follows,
        // expand to individual days first so each day receives the correct time.
        // Without this, "2024-01T09:30" would reach parseInterval which only
        // accepts YYYY-MM-DD'T'HH:mm format.
        if (timeLo < timeHi && !hasDatePrecision(effectiveSeq, es, ee)) {
            // compileMode() leaves no IR to a list with a tick calendar, a duration and such an element
            assert !isStaticOwnExtent;
            compileImpreciseDateWithTime(
                    timestampDriver, configuration, effectiveSeq, es, ee,
                    timeLo, timeHi, durationSemicolon, durationHi,
                    dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                    maxIntervalsAfterMerge, mergeThreshold, position, staticIntervals, parseSink, tmp, compileMergeRange, listSuffix
            );
            return;
        }

        // Build the date + time override without copying the list-level duration suffix.
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            assert Chars.indexOf(effectiveSeq, timeLo, timeHi, '[') < 0;
        }
        parseSink.clear();
        parseSink.put(effectiveSeq, es, ee);
        if (timeLo < timeHi) {
            parseSink.put(effectiveSeq, timeLo, timeHi);
        }
        final int elemSemicolon = findDurationSemicolonOutsideBrackets(parseSink, 0, parseSink.length());
        final int dateLimInSink;
        final ObjectStackPool<ParsedIntervalSuffix> elemSuffixPool;
        final ParsedIntervalSuffix elemSuffix;
        final ParsedIntervalSuffix activeSuffix;
        if (elemSemicolon >= 0) {
            if (listSuffix != null) {
                listSuffix.appendSplitTailTo(
                        parseSink,
                        countSemicolonsOutsideBrackets(parseSink, elemSemicolon, parseSink.length()),
                        compileMergeRange.circuitBreaker
                );
            }
            dateLimInSink = elemSemicolon;
            elemSuffixPool = tlParsedSuffixes.get();
            elemSuffix = elemSuffixPool.next().of(parseSink, elemSemicolon, parseSink.length());
            activeSuffix = elemSuffix;
        } else {
            dateLimInSink = parseSink.length();
            elemSuffixPool = null;
            elemSuffix = null;
            activeSuffix = listSuffix;
        }

        tmp.clear();

        // Check if element contains brackets (e.g. 2025-01-[13..15])
        boolean elemHasBrackets = false;
        for (int j = es; j < ee; j++) {
            if (effectiveSeq.charAt(j) == '[') {
                elemHasBrackets = true;
                break;
            }
        }

        // Day filter in local time (before tz conversion). The incremental merge of the bracket
        // expansion runs it early on the intervals it is about to merge, the same way as when
        // parseTickExpr() expands the element.
        final ObjectStackPool<PendingSteps> stepsPool = tlPendingSteps.get();
        final PendingSteps elementSteps = stepsPool.next();
        try {
            elementSteps.isElement = true;
            elementSteps.isDayFiltered = dayFilterMask != 0 && exchangeSchedule == null;
            elementSteps.dayFilterMask = dayFilterMask;
            elementSteps.isMultiDayIgnored = hasDatePrecision(effectiveSeq, es, ee);
            // the timezone of the list, which the time slots without one of their own take, as
            // expandDateList() passes it
            CharSequence listTzSeq = null;
            int listTzLo = -1;
            int listTzHi = -1;
            if (tzMarkerPos >= 0) {
                listTzSeq = effectiveSeq;
                listTzLo = tzMarkerPos + 1;
                listTzHi = tzContentHi;
                compileMergeRange.attachPreParsedTz(elementSteps, numericTzOffset, tzRules);
            }
            if (isStaticOwnExtent) {
                elementSteps.isDurationAfterCalendar = true;
                elementSteps.isAppendedUnion = true;
            }
            if (elemHasBrackets) {
                StringSink expansionSink = tlCompileSink3.get();
                expansionSink.clear();
                final ObjectStackPool<MergeRange> mergeRanges = tlMergeRanges.get();
                final MergeRange mergeRange = mergeRanges.next().ofChild(0, compileMergeRange);
                // Phase 3c (compileDurationParts) already verified every duration unit when
                // isDurationValidated holds; otherwise validate on the first leaf without
                // adding duration to static dates.
                mergeRange.isDurationValidated = isStaticOwnExtent && isDurationValidated;
                try {
                    expandBracketsRecursive(
                            timestampDriver, configuration, TICK_CHECK_ALL, parseSink,
                            0, dateLimInSink, activeSuffix,
                            position, tmp,
                            expansionSink, 0, true, false, mergeRange, elementSteps,
                            listTzSeq, listTzLo, listTzHi,
                            null, false
                    );
                    if (tmp.size() >= 2) {
                        applyPendingSteps(timestampDriver, configuration, TICK_CHECK_ALL, tmp, elementSteps, mergeRange, maxIntervalsAfterMerge, true, position, "Bracket expansion");
                    } else if (mergeRange.hasUncheckedDrops) {
                        mergeRange.checkDroppedIntervals(configuration, TICK_CHECK_ALL, maxIntervalsAfterMerge, true, position, "Bracket expansion");
                    }
                    assert !mergeRange.hasUncheckedDrops;
                } finally {
                    compileMergeRange.copyBudgetStateFrom(mergeRange);
                    mergeRanges.release(mergeRange);
                }
            } else {
                compileMergeRange.checkWorkUnit(position);
                parseIntervalWithSuffix(
                        timestampDriver,
                        parseSink,
                        0,
                        dateLimInSink,
                        position,
                        tmp,
                        IntervalOperation.INTERSECT,
                        isStaticOwnExtent ? (isDurationValidated ? DURATION_SKIP : DURATION_VALIDATE_ONLY) : DURATION_APPLY,
                        activeSuffix,
                        compileMergeRange,
                        compileMergeRange.circuitBreaker
                );
                final int idx = tmp.size() - 4;
                final char periodType = decodePeriodType(tmp, idx);
                final int repeatCount = periodType != PeriodType.NONE ? decodePeriodCount(tmp, idx) : 1;
                if (repeatCount > 1) {
                    assert isStaticCapChecked && !isStaticOwnExtent;
                    final boolean canTzDrop = tzMarkerPos >= 0 && canTimezoneDropRepeat(
                            timestampDriver,
                            decodeIntervalLo(tmp, idx),
                            decodeIntervalHi(tmp, idx),
                            decodePeriod(tmp, idx),
                            periodType,
                            repeatCount,
                            numericTzOffset,
                            tzRules
                    );
                    final long maxCount = repeatingIntervalMaxCount(
                            maxIntervalsAfterMerge,
                            elementSteps.isDayFiltered || canTzDrop
                    ) + mergeThreshold;
                    checkRepeatingIntervalCap(
                            timestampDriver,
                            tmp,
                            idx,
                            0,
                            maxIntervalsAfterMerge,
                            maxCount,
                            staticIntervals,
                            0,
                            staticIntervals.size(),
                            tzMarkerPos >= 0,
                            compileMergeRange.circuitBreaker,
                            position,
                            "Bracket expansion"
                    );
                }
                checkEncodedRepeatWorkUnits(compileMergeRange, tmp, position);
                if (repeatCount > mergeThreshold) {
                    assert isStaticCapChecked && !isStaticOwnExtent;
                    expandCompiledStaticRepeatChunked(
                            timestampDriver,
                            configuration,
                            tmp,
                            idx,
                            elementSteps,
                            staticIntervals,
                            maxIntervalsAfterMerge,
                            mergeThreshold,
                            compileMergeRange,
                            position
                    );
                    return;
                }
                applyLastEncodedInterval(timestampDriver, tmp);
                assert tmp.size() >= 2;
                final MergeRange dropRange = isStaticCapChecked && !isStaticOwnExtent ? compileMergeRange : null;
                applyPendingSteps(
                        timestampDriver,
                        configuration,
                        TICK_CHECK_ALL,
                        tmp,
                        elementSteps,
                        dropRange,
                        dropRange != null ? maxIntervalsAfterMerge : LIMIT_UNREAD,
                        false,
                        position,
                        "Bracket expansion"
                );
            }
        } finally {
            releaseParsedSuffix(elemSuffixPool, elemSuffix);
            stepsPool.release(elementSteps);
        }

        // the intervals of the element go after those of the earlier static elements,
        // already day-filtered and converted to UTC by applyPendingSteps() or expandTimeListBracket()
        for (int k = 0, n = tmp.size(); k < n; k += 2) {
            staticIntervals.add(tmp.getQuick(k), tmp.getQuick(k + 1));
        }
    }

    /**
     * Determines the end of the time override region within the suffix.
     */
    private static int compileSuffixTimeHi(int tzMarkerPos, int durationSemicolon, int durationHi) {
        if (tzMarkerPos >= 0) {
            return tzMarkerPos;
        }
        if (durationSemicolon >= 0) {
            return durationSemicolon;
        }
        return durationHi;
    }

    private static CompiledTickExpression compileTickExpr0(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            StringSink sink,
            LongList tmp,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        final SqlExecutionCircuitBreaker effectiveCircuitBreaker = circuitBreaker != null
                ? circuitBreaker
                : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        // Phase 1: Strip whitespace and day filter
        int firstNonSpace = lo;
        while (firstNonSpace < lim && Chars.isAsciiWhitespace(seq.charAt(firstNonSpace))) {
            firstNonSpace++;
        }

        int dayFilterMarkerPos = findDayFilterMarker(seq, firstNonSpace, lim);
        int dayFilterMask = 0;
        int dayFilterHi = -1;
        LongList exchangeSchedule = null;

        if (dayFilterMarkerPos >= 0) {
            dayFilterHi = lim;
            for (int i = dayFilterMarkerPos + 1; i < lim; i++) {
                if (seq.charAt(i) == ';') {
                    dayFilterHi = i;
                    break;
                }
            }
            exchangeSchedule = getExchangeSchedule(configuration, seq, dayFilterMarkerPos + 1, dayFilterHi);
            if (exchangeSchedule == null) {
                dayFilterMask = parseDayFilter(seq, dayFilterMarkerPos + 1, dayFilterHi, position);
            }
        }

        CharSequence effectiveSeq;
        int effectiveSeqLo;
        int effectiveSeqLim;

        if (dayFilterMarkerPos >= 0) {
            sink.put(seq, firstNonSpace, dayFilterMarkerPos);
            sink.put(seq, dayFilterHi, lim);
            effectiveSeq = sink;
            effectiveSeqLo = 0;
            effectiveSeqLim = sink.length();
        } else {
            effectiveSeq = seq;
            effectiveSeqLo = firstNonSpace;
            effectiveSeqLim = lim;
        }

        if (effectiveSeqLo >= effectiveSeqLim) {
            throw SqlException.$(position, "Empty tick expression");
        }

        // Phase 2: Detect expression structure — find element list bounds and suffix start
        int elemListLo;
        int elemListHi;
        int suffixLo;
        boolean isBareVar;

        if (effectiveSeq.charAt(effectiveSeqLo) == '[') {
            int listEnd = compileFindClosingBracket(effectiveSeq, effectiveSeqLo + 1, effectiveSeqLim, position);
            elemListLo = effectiveSeqLo + 1;
            elemListHi = listEnd;
            suffixLo = listEnd + 1;
            isBareVar = false;
        } else {
            isBareVar = true;
            int exprEnd = compileFindBareVarEnd(effectiveSeq, effectiveSeqLo, effectiveSeqLim);
            elemListLo = effectiveSeqLo;
            elemListHi = exprEnd;
            suffixLo = exprEnd;
        }

        // Phase 3: Parse suffix — timezone, duration, and time overrides
        int durationHi = effectiveSeqLim;

        // 3a: Timezone
        int tzMarkerPos = findTimezoneMarker(effectiveSeq, suffixLo, durationHi);
        long numericTzOffset = Long.MIN_VALUE;
        TimeZoneRules tzRules = null;
        int tzContentHi = -1;

        if (tzMarkerPos >= 0) {
            int tzContentLo = tzMarkerPos + 1;
            tzContentHi = compileFindSemicolonOrEnd(effectiveSeq, tzContentLo, durationHi);
            try {
                long l = Dates.parseOffset(effectiveSeq, tzContentLo, tzContentHi);
                if (l != Long.MIN_VALUE) {
                    numericTzOffset = timestampDriver.fromMinutes(Numbers.decodeLowInt(l));
                } else {
                    DateLocale dateLocale = configuration.getDefaultDateLocale();
                    tzRules = dateLocale.getZoneRules(
                            Numbers.decodeLowInt(dateLocale.matchZone(effectiveSeq, tzContentLo, tzContentHi)),
                            timestampDriver.getTZRuleResolution()
                    );
                }
            } catch (NumericException e) {
                throw SqlException.$(position, "invalid timezone: ").put(effectiveSeq, tzContentLo, tzContentHi);
            }
        }

        // 3b: Find duration semicolon
        int durationSemicolon = compileFindCharOrNeg1(effectiveSeq, suffixLo, durationHi, ';');

        // Time overrides span from the suffix start to the timezone or duration
        int timeLo = suffixLo;
        int timeHi = compileSuffixTimeHi(tzMarkerPos, durationSemicolon, durationHi);

        final int mode = compileMode(
                effectiveSeq,
                elemListLo,
                elemListHi,
                isBareVar,
                timeLo,
                timeHi,
                durationSemicolon,
                durationHi,
                exchangeSchedule != null,
                effectiveCircuitBreaker
        );
        if (mode == COMPILE_NONE) {
            // The expression parses when it evaluates, against the "now" of the query: whether a
            // range starts after it ends, or expands to too many intervals, can depend on "now",
            // which the clock at compile time does not stand for. CompiledTickExpression.validate()
            // parses it once as user SQL compiles, without the range order check. Build a
            // probe-only IR when the dynamic elements and duration/repeat suffix parse cleanly so
            // computeProbeBounds() can bound monotonic inversion without guessing [now-1d, now+6d].
            return compileProbeOnlyTickExpr(
                    timestampDriver,
                    configuration,
                    seq,
                    lo,
                    lim,
                    effectiveSeq,
                    elemListLo,
                    elemListHi,
                    isBareVar,
                    durationSemicolon,
                    durationHi,
                    dayFilterMask,
                    exchangeSchedule,
                    numericTzOffset,
                    tzRules,
                    position,
                    tmp,
                    effectiveCircuitBreaker
            );
        }
        final boolean isPerSlotZoneTimeList = mode == COMPILE_IR_PER_SLOT_ZONE;

        // Build IR using LongList — no manual capacity management, no shift hack.
        // Layout: [header, numericTz, elemCount, timeOverrideCount, durationWordCount,
        //          durationWords..., timeOverrides..., elements...]
        LongList irList = new LongList(64);
        irList.add(0L);               // [0] header placeholder
        irList.add(numericTzOffset);   // [1] numeric timezone offset
        irList.add(0L);               // [2] element count placeholder
        irList.add(0L);               // [3] time override count placeholder
        irList.add(0L);               // [4] duration word count placeholder
        assert irList.size() == CompiledTickExpression.IR_PREFIX_SIZE;

        // A list with a tick calendar whose only ';' starts its duration compiles fixed dates with
        // their own extents directly in Phase 4, falling back to window compilation with
        // HDR_PARSE_FIRST_BIT only when static own-extents exceed the interval cap.
        final boolean isOwnExtentCalendarList = !isBareVar
                && exchangeSchedule != null
                && durationSemicolon >= 0
                && compileFindCharOrNeg1(effectiveSeq, effectiveSeqLo, effectiveSeqLim, ';') == durationSemicolon;

        // Second sink for parsing (sink may be effectiveSeq)
        StringSink parseSink = (effectiveSeq == sink) ? tlCompileSink2.get() : sink;

        int durationWordCount = 0;
        boolean hasDurationWithExchange;
        int timeOverrideCount = 0;
        final int irElementsLo;
        int elemCount;
        boolean isParseFirst = false;
        // A time list whose slots name their own timezone compiles to full executable IR, while
        // falling back to parse-on-evaluation on any compile error (malformed slot, trailing comma,
        // or over-cap overlapping slot list) so validate() and lenient engine jobs observe the
        // parser's exact error, trailing-comma acceptance, and leniency.
        try {
            // 3c: Duration parts
            if (durationSemicolon >= 0) {
                durationWordCount = compileDurationParts(timestampDriver, effectiveSeq, durationSemicolon + 1, durationHi, position, irList, effectiveCircuitBreaker);
            }
            hasDurationWithExchange = exchangeSchedule != null && durationWordCount > 0;

            // 3d: Time overrides
            parseSink.clear();
            final int irTimeOverridesLo = irList.size();
            if (timeLo < timeHi) {
                final boolean hasDurationForTime = durationSemicolon >= 0 && (isBareVar || exchangeSchedule == null);
                timeOverrideCount = compileTimeOverrides(
                        timestampDriver, configuration, effectiveSeq,
                        timeLo, timeHi, hasDurationForTime, position, irList, parseSink, tmp, effectiveCircuitBreaker
                );
                if (timeOverrideCount < 0) {
                    // A time override that parseInterval() rejects but parseFloor()/parseAnyFormat()
                    // accepts (e.g. an ISO 'Z' or numeric offset suffix such as T15:00:00Z or
                    // T15:00:00+01:00): parse it on every evaluation like a bind variable, keeping
                    // a probe-only IR when the dynamic elements and duration parse cleanly.
                    return compileProbeOnlyTickExpr(
                            timestampDriver,
                            configuration,
                            seq,
                            lo,
                            lim,
                            effectiveSeq,
                            elemListLo,
                            elemListHi,
                            isBareVar,
                            durationSemicolon,
                            durationHi,
                            dayFilterMask,
                            exchangeSchedule,
                            numericTzOffset,
                            tzRules,
                            position,
                            tmp,
                            effectiveCircuitBreaker
                    );
                }
            }

            // Phase 4: Append elements to IR. For an own-extent calendar list, compile fixed dates
            // with their own extents in one pass (validating unknown duration units without adding
            // duration to static dates, so non-trading dates near timestamp bounds never fail before
            // the calendar drops them). Fall back to compiling duration windows into the IR and
            // setting HDR_PARSE_FIRST_BIT only when static own-extents exceed the interval cap.
            assert durationSemicolon < 0 || compileFindCharOrNeg1(effectiveSeq, durationSemicolon + 1, effectiveSeqLim, ';') < 0;
            irElementsLo = irList.size();
            if (isOwnExtentCalendarList) {
                final boolean isDurationValidated = durationWordCount != COMPILE_DURATION_UNKNOWN_UNIT;
                elemCount = compileBracketListElements(
                        timestampDriver, configuration, effectiveSeq,
                        elemListLo, elemListHi,
                        timeLo, timeHi, timeOverrideCount, tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                        dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                        position, irList, parseSink, tmp, true, true, isDurationValidated, effectiveCircuitBreaker
                );
                if (elemCount == COMPILE_OWN_EXTENT_OVERFLOW && durationWordCount >= 0) {
                    // Any unknown duration unit already failed on the first valid leaf above.
                    assert isDurationValidated;
                    // Compact irList if a multi-segment own-extent pass flushed many STATIC entries
                    // before overflowing, so the cached fallback IR never pins an oversized array.
                    if (irList.capacity() > 128) {
                        final LongList compactIr = new LongList(Math.max(64, irElementsLo + 16));
                        for (int i = 0; i < irElementsLo; i++) {
                            compactIr.add(irList.getQuick(i));
                        }
                        irList = compactIr;
                    } else {
                        irList.setPos(irElementsLo);
                    }
                    try {
                        elemCount = compileBracketListElements(
                                timestampDriver, configuration, effectiveSeq,
                                elemListLo, elemListHi,
                                timeLo, timeHi, timeOverrideCount, tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                                dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                                position, irList, parseSink, tmp, false, false, true, effectiveCircuitBreaker
                        );
                        isParseFirst = true;
                    } catch (SqlException e) {
                        if (Chars.equals(e.getFlyweightMessage(), DateExpressionEvaluator.timestampRangeErrorMessage(timestampDriver))) {
                            // Static own-extents exceeded the cap and another static date's window
                            // overflows timestamp limits under DURATION_APPLY; parse on evaluation
                            // without IR so strict SQL matches bind variables and computeProbeBounds()
                            // fails closed.
                            return new CompiledTickExpression(timestampDriver, configuration, seq.subSequence(lo, lim), position);
                        }
                        throw e;
                    }
                }
            } else {
                elemCount = compileElements(
                        timestampDriver, configuration, effectiveSeq,
                        elemListLo, elemListHi, isBareVar, isPerSlotZoneTimeList,
                        timeLo, timeHi, irTimeOverridesLo, timeOverrideCount, durationWordCount,
                        tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                        dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                        position, irList, parseSink, tmp, effectiveCircuitBreaker
                );
            }
        } catch (SqlException e) {
            if (isPerSlotZoneTimeList) {
                return new CompiledTickExpression(timestampDriver, configuration, seq.subSequence(lo, lim), position);
            }
            throw e;
        }

        if (durationWordCount < 0 || elemCount < 0) {
            // Fall back to parse-on-evaluation when an offset/duration unit is unknown to the
            // timestamp driver, the folded duration exceeds the retained IR cap, or static segments
            // split by date variable ranges exceed the interval cap together, once building the IR
            // checked the rest of the expression.
            return new CompiledTickExpression(timestampDriver, configuration, seq.subSequence(lo, lim), position);
        }

        // Phase 5: Finalize header and counts
        final long header = irList.getQuick(CompiledTickExpression.IR_HEADER_INDEX)
                | CompiledTickExpression.encodeHeader(hasDurationWithExchange, dayFilterMask)
                | (isParseFirst ? CompiledTickExpression.HDR_PARSE_FIRST_BIT : 0L);
        irList.setQuick(CompiledTickExpression.IR_HEADER_INDEX, header);
        irList.setQuick(CompiledTickExpression.IR_ELEM_COUNT_INDEX, elemCount);
        irList.setQuick(CompiledTickExpression.IR_TIME_OVERRIDE_COUNT_INDEX, timeOverrideCount);
        irList.setQuick(CompiledTickExpression.IR_DURATION_COUNT_INDEX, durationWordCount);

        return new CompiledTickExpression(
                timestampDriver,
                configuration,
                irList,
                seq.subSequence(lo, lim),
                position,
                tzRules,
                configuration.getDefaultDateLocale(),
                exchangeSchedule,
                tmp,
                effectiveCircuitBreaker
        );
    }

    /**
     * Parses a bracket time list like T[09:00,14:00,16:30@+05:00] and appends
     * (offset, width, zoneMatch) triples to irList.
     *
     * @return number of time overrides parsed, or -1 if any slot is accepted by
     * {@link #parseTickExpr} (e.g. ISO 'Z' or numeric offset suffix) but cannot be encoded in IR
     */
    private static int compileTimeOverrideBracketList(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int tContentLo,
            int timeHi,
            boolean hasDuration,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        int bracketEnd = -1;
        for (int i = tContentLo + 1; i < timeHi; i++) {
            if (((i - tContentLo) & CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (effectiveSeq.charAt(i) == ']') {
                bracketEnd = i;
                break;
            }
        }
        if (bracketEnd < 0) {
            throw SqlException.$(position, "Unclosed '[' in time list");
        }

        int timeOverrideCount = 0;
        boolean hasUncompilableTime = false;
        int elemStart = tContentLo + 1;
        for (int i = tContentLo + 1; i <= bracketEnd; i++) {
            if (((i - tContentLo) & CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            char c = i < bracketEnd ? effectiveSeq.charAt(i) : ',';
            if (c == ',') {
                hasUncompilableTime |= !compileOneTimeOverride(
                        timestampDriver, configuration, effectiveSeq,
                        elemStart, i, hasDuration, position, irList, parseSink, tmp
                );
                if ((++timeOverrideCount & CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                elemStart = i + 1;
            }
        }
        return hasUncompilableTime ? -1 : timeOverrideCount;
    }

    /**
     * Parses time override(s) from the suffix (e.g. "T09:30" or "T[09:00,14:00]")
     * and appends (offset, width, zoneMatch) triples to irList.
     *
     * @return number of time overrides parsed, or -1 if a time override is accepted by
     * {@link #parseTickExpr} (e.g. ISO 'Z' or numeric offset suffix) but cannot be encoded in IR
     */
    private static int compileTimeOverrides(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int timeLo,
            int timeHi,
            boolean hasDuration,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        if (effectiveSeq.charAt(timeLo) != 'T') {
            throw SqlException.$(position, "Expected 'T' time override, got: ").put(effectiveSeq.charAt(timeLo));
        }
        int tContentLo = timeLo + 1;
        if (tContentLo >= timeHi) {
            throw SqlException.$(position, "Invalid time override: T with no value");
        }

        if (effectiveSeq.charAt(tContentLo) == '[') {
            return compileTimeOverrideBracketList(
                    timestampDriver, configuration, effectiveSeq,
                    tContentLo, timeHi, hasDuration, position, irList, parseSink, tmp, circuitBreaker
            );
        }

        // Single time value: T09:30
        parseSink.clear();
        parseSink.put("1970-01-01T");
        parseSink.put(effectiveSeq, tContentLo, timeHi);
        tmp.clear();
        try {
            timestampDriver.parseInterval(parseSink, 0, parseSink.length(), IntervalOperation.INTERSECT, tmp);
        } catch (NumericException e) {
            if (isParserAcceptedTime(timestampDriver, parseSink, hasDuration)) {
                return -1;
            }
            throw SqlException.$(position, "Invalid time override: ").put(effectiveSeq, tContentLo, timeHi);
        }
        long tLo = decodeIntervalLo(tmp, 0);
        long tHi = decodeIntervalHi(tmp, 0);
        irList.add(tLo);
        irList.add(tHi - tLo);
        irList.add(Long.MIN_VALUE);
        return 1;
    }

    /**
     * Builds a probe-only {@link CompiledTickExpression} for a parse-on-evaluation expression so
     * {@link CompiledTickExpression#computeProbeBounds} can bound its dynamic date variables,
     * duration, repeating suffix, timezone, and day/calendar lookahead without guessing a fixed
     * window. Falls back to an IR-less expression (for which {@code computeProbeBounds} returns
     * {@code false}) whenever any part cannot be bounded cleanly.
     */
    private static CompiledTickExpression compileProbeOnlyTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence rawSeq,
            int rawLo,
            int rawLim,
            CharSequence effectiveSeq,
            int elemListLo,
            int elemListHi,
            boolean isBareVar,
            int durationSemicolon,
            int durationHi,
            int dayFilterMask,
            LongList exchangeSchedule,
            long numericTzOffset,
            TimeZoneRules tzRules,
            int position,
            LongList tmp,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final LongList irList = new LongList(16);
        irList.add(0L);               // [0] header placeholder
        irList.add(numericTzOffset);  // [1] numeric timezone offset
        irList.add(0L);               // [2] element count placeholder
        irList.add(0L);               // [3] time override count (0: full-day probe bounds)
        irList.add(0L);               // [4] duration word count placeholder

        int durationWordCount = 0;
        long probeRepeatEncoded = 0L;
        try {
            if (durationSemicolon >= 0) {
                final int secondSemicolon = compileFindCharOrNeg1(effectiveSeq, durationSemicolon + 1, durationHi, ';');
                if (secondSemicolon < 0) {
                    durationWordCount = compileDurationParts(
                            timestampDriver, effectiveSeq, durationSemicolon + 1, durationHi, position, irList, circuitBreaker
                    );
                    if (durationWordCount < 0) {
                        return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
                    }
                } else {
                    final int thirdSemicolon = compileFindCharOrNeg1(effectiveSeq, secondSemicolon + 1, durationHi, ';');
                    if (thirdSemicolon < 0
                            || compileFindCharOrNeg1(effectiveSeq, thirdSemicolon + 1, durationHi, ';') >= 0
                            || thirdSemicolon - secondSemicolon < 2) {
                        return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
                    }
                    durationWordCount = compileDurationParts(
                            timestampDriver, effectiveSeq, durationSemicolon + 1, secondSemicolon, position, irList, circuitBreaker
                    );
                    if (durationWordCount < 0) {
                        return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
                    }
                    final char periodType = effectiveSeq.charAt(thirdSemicolon - 1);
                    if (!isRepeatPeriodType(periodType)) {
                        return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
                    }
                    final int period = Numbers.parseInt(effectiveSeq, secondSemicolon + 1, thirdSemicolon - 1);
                    final int count = Numbers.parseInt(effectiveSeq, thirdSemicolon + 1, durationHi);
                    if (count < 1) {
                        return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
                    }
                    final long totalRepeat = (long) period * (long) (count - 1);
                    if (totalRepeat < Integer.MIN_VALUE || totalRepeat > Integer.MAX_VALUE) {
                        return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
                    }
                    if (totalRepeat != 0L) {
                        probeRepeatEncoded = CompiledTickExpression.encodeDuration(periodType, (int) totalRepeat);
                    }
                }
            }

            final int elemCount = compileProbeOnlyVarElements(
                    timestampDriver, configuration, effectiveSeq, elemListLo, elemListHi, isBareVar, position, irList, circuitBreaker
            );
            if (elemCount <= 0) {
                return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
            }

            final boolean hasDurationWithExchange = exchangeSchedule != null && durationWordCount > 0;
            final long header = CompiledTickExpression.HDR_PROBE_ONLY_BIT
                    | CompiledTickExpression.encodeHeader(hasDurationWithExchange, dayFilterMask);
            irList.setQuick(CompiledTickExpression.IR_HEADER_INDEX, header);
            irList.setQuick(CompiledTickExpression.IR_ELEM_COUNT_INDEX, elemCount);
            irList.setQuick(CompiledTickExpression.IR_TIME_OVERRIDE_COUNT_INDEX, 0);
            irList.setQuick(CompiledTickExpression.IR_DURATION_COUNT_INDEX, durationWordCount);
            return new CompiledTickExpression(
                    timestampDriver,
                    configuration,
                    irList,
                    rawSeq.subSequence(rawLo, rawLim),
                    position,
                    tzRules,
                    configuration.getDefaultDateLocale(),
                    exchangeSchedule,
                    tmp,
                    probeRepeatEncoded,
                    circuitBreaker
            );
        } catch (SqlException | NumericException e) {
            return new CompiledTickExpression(timestampDriver, configuration, rawSeq.subSequence(rawLo, rawLim), position);
        }
    }

    private static int compileProbeOnlyVarElements(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int elemListLo,
            int elemListHi,
            boolean isBareVar,
            int position,
            LongList irList,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        if (isBareVar) {
            return compileVarElement(timestampDriver, effectiveSeq, elemListLo, elemListHi, position, irList) ? 1 : -1;
        }
        final LongLongHashSet dateVarElements = tlCompileDateVarElements.get();
        dateVarElements.clear();
        final int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
        int elemCount = 0;
        int parsedCount = 0;
        int elementStart = elemListLo;
        for (int i = elemListLo; i <= elemListHi; i++) {
            if (((i - elemListLo) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > elemListLo) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final char c = i < elemListHi ? effectiveSeq.charAt(i) : ',';
            if (c == '[' || c == '#' || c == '@' || c == ';') {
                return -1;
            }
            if (c == ',') {
                int es = elementStart;
                int ee = i;
                while (es < ee && Chars.isAsciiWhitespace(effectiveSeq.charAt(es))) {
                    es++;
                }
                while (ee > es && Chars.isAsciiWhitespace(effectiveSeq.charAt(ee - 1))) {
                    ee--;
                }
                final int elementLo = irList.size();
                if (es >= ee
                        || effectiveSeq.charAt(es) != '$'
                        || !compileVarElement(timestampDriver, effectiveSeq, es, ee, position, irList)) {
                    return -1;
                }
                if ((++parsedCount & ParsedIntervalSuffix.CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final boolean isRange = irList.size() - elementLo > 1;
                final long firstWord = irList.getQuick(elementLo);
                final long secondWord = isRange ? irList.getQuick(elementLo + 1) : 0L;
                if (dateVarElements.add(firstWord, secondWord)) {
                    if (++elemCount > maxIntervalsAfterMerge) {
                        return -1;
                    }
                } else {
                    irList.setPos(elementLo);
                }
                elementStart = i + 1;
            }
        }
        return elemCount;
    }

    private static boolean isRepeatPeriodType(char periodType) {
        return switch (periodType) {
            case PeriodType.YEAR, PeriodType.MONTH, PeriodType.DAY,
                 PeriodType.HOUR, PeriodType.MINUTE, PeriodType.SECOND -> true;
            default -> false;
        };
    }

    /**
     * Compiles a single variable element (possibly a range), appends it to irList, and returns
     * whether {@code timestampDriver} adds every offset unit in it.
     */
    private static boolean compileVarElement(
            TimestampDriver timestampDriver,
            CharSequence effectiveSeq,
            int es,
            int ee,
            int position,
            LongList irList
    ) throws SqlException {
        int rangeOpPos = findRangeOperator(effectiveSeq, es, ee);
        if (rangeOpPos >= 0) {
            int startHi = rangeOpPos;
            int endLo = rangeOpPos + 2;
            while (startHi > es && Chars.isAsciiWhitespace(effectiveSeq.charAt(startHi - 1))) {
                startHi--;
            }
            while (endLo < ee && Chars.isAsciiWhitespace(effectiveSeq.charAt(endLo))) {
                endLo++;
            }
            boolean isBd = isBusinessDayExpression(effectiveSeq, ee);
            final long startWord = CompiledTickExpression.TAG_RANGE
                    | (isBd ? CompiledTickExpression.RANGE_BD_BIT : 0L)
                    | DateVariableExpr.parseEncoded(effectiveSeq, es, startHi, position);
            final long endWord = DateVariableExpr.parseEncoded(effectiveSeq, endLo, ee, position);
            irList.add(startWord);
            irList.add(endWord);
            return DateVariableExpr.hasKnownOffsetUnit(timestampDriver, startWord)
                    && DateVariableExpr.hasKnownOffsetUnit(timestampDriver, endWord);
        }
        final long word = CompiledTickExpression.TAG_SINGLE_VAR
                | DateVariableExpr.parseEncoded(effectiveSeq, es, ee, position);
        irList.add(word);
        return DateVariableExpr.hasKnownOffsetUnit(timestampDriver, word);
    }

    private static int convertLocalIntervalToUtcSlow(
            TimeZoneRules tzRules,
            LongList intervals,
            int writeIndex,
            long lo,
            long hi,
            long[] runBuf
    ) {
        final long safeLocalLo = runBuf[0];
        final long safeLocalHi = runBuf[1];
        final long cachedOffset = runBuf[2];

        // the first instant whose local time is lo or later
        long start = Long.MIN_VALUE;
        // When lo repeats, the instants from the transition to the second occurrence of lo
        // fall outside the interval
        long loTransition = Long.MIN_VALUE;
        long loRepeat = Long.MIN_VALUE;
        boolean hasLoTransition = false;
        long nextTransition = Long.MIN_VALUE;
        long slowOffset = 0;
        long offsetAfterNextTransition = 0;
        if (lo != Long.MIN_VALUE) {
            if (lo >= safeLocalLo && lo < safeLocalHi) {
                start = lo - cachedOffset;
            } else {
                // getLocalOffset() resolves a repeated local time to its first occurrence, and a
                // skipped one to the offset from before the transition, which no instant has there
                final long offset = tzRules.getLocalOffset(lo);
                if (offset > 0 && lo < Long.MIN_VALUE + 1 + offset) {
                    // Subtracting offset would hit Long.MIN_VALUE (Numbers.LONG_NULL) or underflow;
                    // clamp to the earliest representable UTC instant, matching applyFixedOffsetToUtc().
                    start = Long.MIN_VALUE + 1;
                } else if (offset < 0 && lo > Long.MAX_VALUE + offset) {
                    // Every instant with local time >= lo lies past Long.MAX_VALUE.
                    return writeIndex;
                } else {
                    start = lo - offset;
                    if (tzRules.getOffset(start) != offset) {
                        // getDstGapOffset() is the distance into the gap, so this is the transition
                        start -= tzRules.getDstGapOffset(lo);
                    } else {
                        nextTransition = tzRules.getNextDST(start);
                        assert nextTransition > start || nextTransition == Long.MAX_VALUE;
                        slowOffset = offset;
                        offsetAfterNextTransition = nextTransition != Long.MAX_VALUE ? tzRules.getOffset(nextTransition) : offset;
                        hasLoTransition = true;
                        if (offsetAfterNextTransition < offset && lo - offsetAfterNextTransition >= nextTransition) {
                            loTransition = nextTransition;
                            loRepeat = lo - offsetAfterNextTransition;
                        }
                    }
                }
            }
        }

        // the last instant whose local time is hi or earlier
        long end = Long.MAX_VALUE;
        // When hi repeats, the instants from the first occurrence of hi to the transition fall
        // outside the interval
        long hiFirst = Long.MIN_VALUE;
        long hiTransition = Long.MIN_VALUE;
        if (hi != Long.MAX_VALUE) {
            if (hi >= safeLocalLo && hi < safeLocalHi) {
                end = hi - cachedOffset;
            } else if (hasLoTransition
                    && (slowOffset >= 0 || hi <= Long.MAX_VALUE + slowOffset)
                    && (end = hi - slowOffset) < nextTransition) {
                assert end >= start;
                if (offsetAfterNextTransition < slowOffset && hi - offsetAfterNextTransition >= nextTransition) {
                    hiFirst = end;
                    hiTransition = nextTransition;
                    end = hi - offsetAfterNextTransition;
                }
            } else if (tzRules.getLocalTransitionFreeRange(hi, runBuf)) {
                end = hi - runBuf[2];
            } else {
                final long offset = tzRules.getLocalOffset(hi);
                if (offset > 0 && hi < Long.MIN_VALUE + 1 + offset) {
                    // Every instant with local time <= hi lies at or below Long.MIN_VALUE.
                    return writeIndex;
                }
                if (offset < 0 && hi > Long.MAX_VALUE + offset) {
                    // Subtracting offset would overflow Long.MAX_VALUE; clamp to match applyFixedOffsetToUtc().
                    end = Long.MAX_VALUE;
                } else {
                    end = hi - offset;
                    if (tzRules.getOffset(end) != offset) {
                        // right before the transition
                        end -= tzRules.getDstGapOffset(hi) + 1;
                    } else {
                        final long hiNextTransition = tzRules.getNextDST(end);
                        assert hiNextTransition > end || hiNextTransition == Long.MAX_VALUE;
                        final long hiOffsetAfter = hiNextTransition != Long.MAX_VALUE ? tzRules.getOffset(hiNextTransition) : offset;
                        if (hiOffsetAfter < offset && hi - hiOffsetAfter >= hiNextTransition) {
                            hiFirst = end;
                            hiTransition = hiNextTransition;
                            end = hi - hiOffsetAfter;
                        }
                    }
                }
            }
        }

        if (start > end) {
            // no instant has a local time in the interval, which falls entirely in a gap
            return writeIndex;
        }

        // The instants between start and end that fall outside the interval: up to two holes,
        // in order. When both ends repeat at the same transition, their holes are adjacent.
        final boolean hasLoHole = loRepeat > loTransition;
        final boolean hasHiHole = hiTransition > hiFirst + 1;
        long hole1Lo = Long.MAX_VALUE;
        long hole1Hi = Long.MAX_VALUE;
        long hole2Lo = Long.MAX_VALUE;
        long hole2Hi = Long.MAX_VALUE;
        if (hasLoHole && hasHiHole) {
            if (loTransition == hiTransition) {
                hole1Lo = hiFirst + 1;
                hole1Hi = loRepeat - 1;
            } else {
                hole1Lo = loTransition;
                hole1Hi = loRepeat - 1;
                hole2Lo = hiFirst + 1;
                hole2Hi = hiTransition - 1;
            }
        } else if (hasLoHole) {
            hole1Lo = loTransition;
            hole1Hi = loRepeat - 1;
        } else if (hasHiHole) {
            hole1Lo = hiFirst + 1;
            hole1Hi = hiTransition - 1;
        }

        intervals.setQuick(writeIndex, start);
        if (hole1Lo == Long.MAX_VALUE) {
            intervals.setQuick(writeIndex + 1, end);
        } else {
            intervals.setQuick(writeIndex + 1, hole1Lo - 1);
            if (hole2Lo == Long.MAX_VALUE) {
                intervals.add(hole1Hi + 1, end);
            } else {
                intervals.add(hole1Hi + 1, hole2Lo - 1);
                intervals.add(hole2Hi + 1, end);
            }
        }
        return writeIndex + 2;
    }

    /**
     * Counts matching days in a date range using O(1) mathematical computation.
     * Both loDay and hiDay must be at start of day (midnight).
     */
    private static int countMatchingDays(
            TimestampDriver timestampDriver,
            long loDay,
            long hiDay,
            int dayFilterMask
    ) {
        // Total days in range (inclusive)
        int totalDays = (int) ((hiDay - loDay) / timestampDriver.fromDays(1)) + 1;

        // Full weeks contribute Integer.bitCount(mask) matching days each
        int fullWeeks = totalDays / 7;
        int matchingDaysPerWeek = Integer.bitCount(dayFilterMask);
        int count = fullWeeks * matchingDaysPerWeek;

        // Handle remainder days (partial week starting from same dow as loDay)
        int remainderDays = totalDays % 7;
        if (remainderDays > 0) {
            int startDow = timestampDriver.getDayOfWeek(loDay) - 1; // 0-6
            int remainderMask = createDayRangeMask(startDow, remainderDays);
            count += Integer.bitCount(dayFilterMask & remainderMask);
        }

        return count;
    }

    private static int countSemicolonsOutsideBrackets(CharSequence seq, int lo, int lim) {
        int count = 0;
        int depth = 0;
        for (int i = lo; i < lim; i++) {
            final char c = seq.charAt(i);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                if (depth > 0) {
                    depth--;
                }
            } else if (c == ';' && depth == 0) {
                count++;
            }
        }
        return count;
    }

    private static int determinePadWidth(CharSequence sink) {
        // Determine field width based on position in timestamp
        // For accurate analysis after prior bracket expansions, check the sink content
        // which contains the expanded prefix up to this bracket
        //
        // Format: YYYY-MM-DDTHH:MM:SS.ffffff or YYYY-Www-DTHH:MM:SS (ISO week)

        // First, analyze the sink (expanded content so far)
        int sinkLen = sink.length();
        if (sinkLen > 0) {
            boolean afterDot = false;
            boolean afterT = false;
            int wPos = -1;

            for (int i = 0; i < sinkLen; i++) {
                char c = sink.charAt(i);
                if (c == '.') {
                    afterDot = true;
                } else if (c == 'T' || c == ' ') {
                    afterT = true;
                } else if (c == 'W') {
                    wPos = i;
                }
            }

            if (afterDot) {
                // Microseconds/nanoseconds - no padding (variable width)
                return 0;
            }
            if (afterT) {
                // Time field: hour, minute, or second - 2 digits
                return 2;
            }

            // Check for ISO week format in sink: YYYY-Www-D
            if (wPos >= 0) {
                // Count chars after W to determine which field
                int charsAfterW = sinkLen - wPos - 1;
                if (charsAfterW == 0) {
                    // Sink ends with "W" - week number position (2 digits)
                    return 2;
                }
                // Sink ends with "Wxx-" - day of week position (1 digit)
                return 1;
            }

            // Standard date format - month or day (2 digits)
            return 2;
        }

        // First bracket with empty sink - no padding needed
        return 0;
    }

    /**
     * Recursive bracket expansion. Finds the first bracket, iterates through its values,
     * and recurses to handle remaining brackets. When no brackets remain, parses the
     * fully-expanded string.
     * <p>
     * The sink accumulates the expanded string as recursion proceeds. Each call restores
     * the sink to its entry state before returning, allowing the parent to continue
     * iterating through other values.
     * <p>
     * {@code pendingSteps} holds the clip, day filter, timezone and tick calendar steps that the
     * enclosing elements apply once their expansion completes, or is null. The incremental merge
     * applies them before it sorts and unions the merge range, see {@link MergeRange}, so it never
     * combines an interval with one that has not been through its steps yet.
     *
     * @return true if any time list brackets were processed, false otherwise
     */
    private static boolean expandBracketsRecursive(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            // start of interval in seq (for pad width calculation)
            int pos,        // current position in seq (within date part)
            int dateLim,    // end of date part (before semicolon)
            @Nullable ParsedIntervalSuffix parsedSuffix, // trailing ';...' suffix, null if none
            int errorPos,
            LongList out,
            StringSink sink,
            int depth,
            boolean isMergeRangeRoot,
            boolean isFromTimeList,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps, // steps of the enclosing elements, null if none
            CharSequence globalTzSeq, // original sequence containing timezone (for applying global TZ)
            int globalTzLo,           // start of global timezone in globalTzSeq (-1 if none)
            int globalTzHi,           // end of global timezone in globalTzSeq (-1 if none)
            @Nullable BracketExpansionCache bracketCache,
            boolean isRevisited
    ) throws SqlException {
        assert !isRevisited || bracketCache != null;
        final BracketLevel level = isRevisited ? bracketCache.level(depth) : null;
        final int bracketStart;
        final int bracketEnd;
        final boolean isTimeList;
        boolean hasSuffixBrackets;
        boolean hasCheckedSuffixBrackets;
        if (level != null && level.pos == pos) {
            bracketStart = level.bracketStart;
            bracketEnd = level.bracketEnd;
            isTimeList = level.isTimeList;
            hasSuffixBrackets = level.hasSuffixBrackets;
            hasCheckedSuffixBrackets = level.hasCheckedSuffixBrackets;
        } else {
            assert level == null || level.pos == -1;
            int found = -1;
            for (int i = pos; i < dateLim; i++) {
                if (((i - pos) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > pos) {
                    mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                if (seq.charAt(i) == '[') {
                    found = i;
                    break;
                }
            }
            if (found >= 0) {
                final int foundEnd = findMatchingBracket(seq, found, dateLim, errorPos, mergeRange.circuitBreaker);
                final boolean timeList = isTimeListBracket(seq, found, foundEnd, mergeRange.circuitBreaker);
                final boolean suffixBrackets = timeList && hasOpenBracket(seq, foundEnd + 1, dateLim, mergeRange.circuitBreaker);
                bracketEnd = foundEnd;
                isTimeList = timeList;
                hasSuffixBrackets = suffixBrackets;
                hasCheckedSuffixBrackets = timeList;
                if (level != null) {
                    level.bracketStart = found;
                    level.bracketEnd = foundEnd;
                    level.isTimeList = timeList;
                    level.hasSuffixBrackets = suffixBrackets;
                    level.hasCheckedSuffixBrackets = timeList;
                    level.nextScanIdx = found + 1;
                }
            } else {
                bracketEnd = -1;
                isTimeList = false;
                hasSuffixBrackets = false;
                hasCheckedSuffixBrackets = true;
            }
            if (level != null) {
                level.pos = pos;
            }
            bracketStart = found;
        }

        // Save sink state before modifications
        int startLen = sink.length();

        if (bracketStart < 0) {
            parseBracketLeaf(
                    timestampDriver, configuration, checks, seq, pos, dateLim,
                    parsedSuffix, errorPos, out, sink, startLen, mergeRange, pendingSteps
            );
            return false; // No time list bracket processed
        }

        // Copy text before bracket
        sink.put(seq, pos, bracketStart);
        int afterPrefixLen = sink.length();

        // Check if bracket contains time list (has ':' inside, e.g., [09:00,14:30])
        // vs numeric expansion (no ':', e.g., [09,14])
        if (isTimeList) {
            // When the prefix (before 'T') is an imprecise date, expand to
            // individual days so each day gets the time list applied correctly.
            if (afterPrefixLen > 1
                    && (afterPrefixLen > startLen + 1 || isFromTimeList)
                    && sink.charAt(afterPrefixLen - 1) == 'T'
                    && !hasDatePrecision(sink, 0, afterPrefixLen - 1)) {
                expandImpreciseDateWithTimeListBracket(
                        timestampDriver, configuration, checks, seq,
                        pos, bracketStart, bracketEnd, dateLim, hasSuffixBrackets, parsedSuffix, errorPos, out,
                        sink, startLen, afterPrefixLen, depth,
                        mergeRange, pendingSteps,
                        globalTzSeq, globalTzLo, globalTzHi,
                        bracketCache, level
                );
                sink.clear(startLen);
                return true;
            }
            expandTimeListBracket(
                    timestampDriver,
                    configuration,
                    checks,
                    seq,
                    bracketStart,
                    bracketEnd,
                    dateLim,
                    hasSuffixBrackets,
                    parsedSuffix,
                    errorPos,
                    out,
                    sink,
                    afterPrefixLen,
                    depth,
                    mergeRange,
                    pendingSteps,
                    globalTzSeq,
                    globalTzLo,
                    globalTzHi,
                    bracketCache,
                    level
            );
            sink.clear(startLen);
            return true; // Time list bracket was processed
        }

        // Determine zero-padding width based on position in timestamp
        // Use sink content for accurate analysis after prior bracket expansions
        int padWidth = determinePadWidth(sink);
        final int maxBracketDepth = configuration.getSqlIntervalMaxBracketDepth();

        // Track if any time list bracket was found in recursive calls
        boolean foundTimeListBracket = false;

        // Stream directly when visited once; when revisited, lazily cache parsed (value, rangeEnd)
        // pairs in level.numericRanges on visit 1 so subsequent outer leaves avoid rescanning seq.
        final LongList numericRanges = level != null ? level.ensureNumericRanges() : null;
        int scanIdx = level != null ? level.nextScanIdx : bracketStart + 1;
        boolean isComplete = level != null && level.isComplete;
        int itemIdx = 0;
        ObjectStackPool<BracketExpansionCache> ownedBracketCaches = null;
        BracketExpansionCache ownedBracketCache = null;
        BracketExpansionCache activeBracketCache = bracketCache;

        try {
            while (true) {
                final int value;
                final int rangeEnd;
                final boolean isNewlyParsed;
                int scanPos = 0;

                if (numericRanges != null && itemIdx < numericRanges.size()) {
                    final long packed = numericRanges.getQuick(itemIdx);
                    value = Numbers.decodeLowInt(packed);
                    rangeEnd = Numbers.decodeHighInt(packed);
                    isNewlyParsed = false;
                    // Check for military time format (e.g., [0900,1430] instead of [09:00,14:30])
                    if (afterPrefixLen > 0 && sink.charAt(afterPrefixLen - 1) == 'T' && value >= 100) {
                        throw SqlException.$(errorPos, "Military time format not supported in bracket expansion. Use colons: [09:00,14:30] instead of [0900,1430]");
                    }
                    assert depth < maxBracketDepth;
                } else if (isComplete) {
                    break;
                } else {
                    int i = scanIdx;
                    // Skip whitespace
                    final int wsStart = i;
                    while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                        if (((i - wsStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > wsStart) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        i++;
                    }
                    if (i >= bracketEnd) {
                        scanIdx = i;
                        isComplete = true;
                        if (level != null) {
                            level.nextScanIdx = i;
                            level.isComplete = true;
                        }
                        break;
                    }

                    // Parse number (skip leading zeros so long zero-padded numbers stay fast and cancellable)
                    int numStart = i;
                    while (i < bracketEnd && Chars.isAsciiDigit(seq.charAt(i))) {
                        if (((i - numStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > numStart) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        i++;
                    }
                    if (numStart == i) {
                        throw SqlException.$(errorPos, "Expected number in bracket expansion");
                    }
                    int parseStart = numStart;
                    while (parseStart < i - 1 && seq.charAt(parseStart) == '0') {
                        if (((parseStart - numStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && parseStart > numStart) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        parseStart++;
                    }

                    try {
                        value = Numbers.parseInt(seq, parseStart, i);
                    } catch (NumericException e) {
                        throw SqlException.$(errorPos, "Expected number in bracket expansion");
                    }

                    // Check for military time format (e.g., [0900,1430] instead of [09:00,14:30])
                    // If prefix ends with 'T' and value >= 100, user likely meant military time
                    if (afterPrefixLen > 0 && sink.charAt(afterPrefixLen - 1) == 'T' && value >= 100) {
                        throw SqlException.$(errorPos, "Military time format not supported in bracket expansion. Use colons: [09:00,14:30] instead of [0900,1430]");
                    }

                    // Skip whitespace
                    final int wsAfterVal = i;
                    while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                        if (((i - wsAfterVal) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > wsAfterVal) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        i++;
                    }

                    // Check for range (..)
                    int parsedRangeEnd = value;
                    if (i + 1 < bracketEnd && seq.charAt(i) == '.' && seq.charAt(i + 1) == '.') {
                        i += 2;
                        // Skip whitespace
                        final int wsAfterDots = i;
                        while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                            if (((i - wsAfterDots) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > wsAfterDots) {
                                mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                            i++;
                        }
                        // Parse range end
                        int endStart = i;
                        while (i < bracketEnd && Chars.isAsciiDigit(seq.charAt(i))) {
                            if (((i - endStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > endStart) {
                                mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                            i++;
                        }
                        if (endStart == i) {
                            throw SqlException.$(errorPos, "Expected number after '..'");
                        }
                        int endParseStart = endStart;
                        while (endParseStart < i - 1 && seq.charAt(endParseStart) == '0') {
                            if (((endParseStart - endStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && endParseStart > endStart) {
                                mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                            endParseStart++;
                        }
                        try {
                            parsedRangeEnd = Numbers.parseInt(seq, endParseStart, i);
                        } catch (NumericException e) {
                            throw SqlException.$(errorPos, "Expected number after '..'");
                        }
                        if (parsedRangeEnd < value) {
                            throw SqlException.$(errorPos, "Range must be ascending: ").put(value).put("..").put(parsedRangeEnd);
                        }
                    }
                    rangeEnd = parsedRangeEnd;

                    if (depth >= maxBracketDepth) {
                        throw SqlException.$(errorPos, "Too many bracket groups (max ").put(maxBracketDepth).put(')');
                    }

                    if (numericRanges != null) {
                        numericRanges.add(Numbers.encodeLowHighInts(value, rangeEnd));
                    }
                    scanPos = i;
                    isNewlyParsed = true;
                }

                // Lazily detect whether another bracket follows ']' so leaf brackets parse inline
                // without allocating a trailing BracketLevel at depth + 1 (notably at depth == maxBracketDepth).
                if (!hasCheckedSuffixBrackets) {
                    hasSuffixBrackets = hasOpenBracket(seq, bracketEnd + 1, dateLim, mergeRange.circuitBreaker);
                    hasCheckedSuffixBrackets = true;
                    if (level != null) {
                        level.hasSuffixBrackets = hasSuffixBrackets;
                        level.hasCheckedSuffixBrackets = true;
                    }
                }

                int nextNonWs = scanPos;
                boolean hasPeekedWs = false;
                boolean childRevisited = false;
                if (hasSuffixBrackets) {
                    if (isRevisited || rangeEnd > value || itemIdx > 0) {
                        childRevisited = true;
                    } else {
                        assert isNewlyParsed;
                        // Peek past whitespace without throwing on non-comma so leaf errors keep precedence.
                        final int wsEnd = nextNonWs;
                        while (nextNonWs < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(nextNonWs))) {
                            if (((nextNonWs - wsEnd) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && nextNonWs > wsEnd) {
                                mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                            nextNonWs++;
                        }
                        hasPeekedWs = true;
                        childRevisited = nextNonWs < bracketEnd && seq.charAt(nextNonWs) == ',';
                    }
                    if (childRevisited && activeBracketCache == null) {
                        ownedBracketCaches = tlBracketCaches.get();
                        ownedBracketCache = ownedBracketCaches.next();
                        activeBracketCache = ownedBracketCache;
                    }
                }

                // Expand range (or single value if value == rangeEnd)
                for (long v = value; v <= rangeEnd; v++) {
                    appendPaddedInt(sink, (int) v, padWidth);
                    if (hasSuffixBrackets) {
                        if (expandBracketsRecursive(
                                timestampDriver, configuration, checks, seq, bracketEnd + 1, dateLim, parsedSuffix,
                                errorPos, out, sink, depth + 1, false, false, mergeRange,
                                pendingSteps, globalTzSeq, globalTzLo, globalTzHi, activeBracketCache, childRevisited
                        )) {
                            foundTimeListBracket = true;
                        }
                        sink.clear(afterPrefixLen);
                    } else {
                        parseBracketLeaf(
                                timestampDriver, configuration, checks, seq, bracketEnd + 1, dateLim,
                                parsedSuffix, errorPos, out, sink, afterPrefixLen, mergeRange, pendingSteps
                        );
                    }

                    // Incremental merge: once the current merge range grew enough since its last union,
                    // merge it to bound memory. This prevents unbounded growth from large ranges like
                    // [1..1000000]. The merge joins only the intervals of the current range, see
                    // MergeRange, after the steps that the enclosing elements owe them.
                    if (mergeRange.shouldMerge(configuration, out)) {
                        mergeIncrementally(timestampDriver, configuration, checks, out, pendingSteps, mergeRange, errorPos);
                    }
                }

                itemIdx++;

                if (isNewlyParsed) {
                    int i = nextNonWs;
                    if (!hasPeekedWs) {
                        // Skip whitespace
                        final int wsEnd = i;
                        while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                            if (((i - wsEnd) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > wsEnd) {
                                mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                            i++;
                        }
                    }

                    // Expect comma or end
                    if (i < bracketEnd) {
                        if (seq.charAt(i) == ',') {
                            i++;
                        } else {
                            throw SqlException.$(errorPos, "Expected ',' or end of bracket");
                        }
                    }
                    scanIdx = i;
                    if (level != null) {
                        level.nextScanIdx = i;
                    }
                    if (i >= bracketEnd) {
                        isComplete = true;
                        if (level != null) {
                            level.isComplete = true;
                        }
                    }
                }
            }
        } finally {
            releaseBracketCache(ownedBracketCaches, ownedBracketCache);
        }

        if (itemIdx == 0) {
            throw SqlException.$(errorPos, "Empty bracket expansion");
        }

        // The root expansion of a merge range merges its range once more after its last leaf
        // when the range holds the threshold or more intervals, so the range ends merged and
        // counted against the cap before a later time zone, expanding day filter, tick calendar or
        // covering element shrinks it. Nested expansions sharing an enclosing merge range skip this
        // flush so small suffixes never trigger per-leaf merges. The leaves under a date-precise
        // day filter wait for the element, which filters them after the expansion. On a zoneless day
        // of a date variable range, skip this merge inside time-list slots (so all slots of the day
        // merge together in expandDateVariableRange()) and otherwise trigger it only once total
        // intervals exceed the cached cap, letting expandDateVariableRange() batch cross-day merges
        // without re-merging after every day.
        if (isMergeRangeRoot
                && !isDatePreciseDayFilterPending(pendingSteps)
                && !mergeRange.isInRangeTimeListSlot
                && (mergeRange.rangeMaxIntervals < 0
                || (out.size() - mergeRange.mergeBase) / 2 > mergeRange.rangeMaxIntervals)
                && mergeRange.shouldFlushRangeEnd(configuration, checks, out, 0)) {
            mergeIncrementally(timestampDriver, configuration, checks, out, pendingSteps, mergeRange, errorPos);
        }

        // Restore sink to entry state
        sink.clear(startLen);
        return foundTimeListBracket;
    }

    /**
     * Expands a date list in the format: [date1,date2,...]suffix
     * Each date element can contain field expansion brackets.
     * The suffix (like T09:30;1h) is appended to each date.
     *
     * @param timestampDriver         timestamp driver for parsing
     * @param checks                  the checks to run, see {@link #TICK_CHECK_ALL}
     * @param seq                     input string starting with '['
     * @param lo                      position of the opening '['
     * @param lim                     end of string
     * @param errorPos                position for error reporting
     * @param out                     output list for parsed intervals
     * @param sink                    reusable StringSink for building expanded strings.
     * @param outSizeBeforeExpansion  size of out before expansion started
     * @param dayFilterMask           bitmask for day-of-week filter (0 if not specified)
     * @param nowTimestamp            timestamp to use for resolving date variables ($today, $now, etc.)
     * @param isDurationAfterCalendar whether the dates keep their own extent with the duration of the
     *                                list, see {@link PendingSteps#isDurationAfterCalendar}
     * @param isAppendedUnion         whether each incremental merge unions only the intervals added
     *                                since the last merge of its range into those merged, see
     *                                {@link PendingSteps#isAppendedUnion}
     */
    private static int expandDateList(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int lo,
            int lim,
            int errorPos,
            LongList out,
            StringSink sink,
            int outSizeBeforeExpansion,
            int dayFilterMask,
            long nowTimestamp,
            boolean isDurationAfterCalendar,
            boolean isAppendedUnion,
            @Nullable LongList listExchangeSchedule,
            @Nullable CharSequence listDurationSeq,
            int listDurationLo,
            int listDurationLim,
            boolean validateEmptyListDuration,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        // the list's merge range: the elements' bracket expansions count their growth from here
        final ObjectStackPool<MergeRange> mergeRanges = tlMergeRanges.get();
        final MergeRange mergeRange = mergeRanges.next().of(outSizeBeforeExpansion, configuration, circuitBreaker);
        try {
            if (listExchangeSchedule != null && listExchangeSchedule.size() > 0) {
                mergeRange.configureListCalendar(listExchangeSchedule, listDurationSeq, listDurationLo, listDurationLim);
            }
            expandDateList0(
                    timestampDriver, configuration, checks, seq, lo, lim, errorPos, out, sink,
                    outSizeBeforeExpansion, dayFilterMask, nowTimestamp, isDurationAfterCalendar,
                    isAppendedUnion, mergeRange
            );
            if (listExchangeSchedule != null) {
                return finishListCalendarFilter(
                        timestampDriver,
                        configuration,
                        checks,
                        listExchangeSchedule,
                        out,
                        outSizeBeforeExpansion,
                        mergeRange,
                        listDurationSeq,
                        listDurationLo,
                        listDurationLim,
                        errorPos,
                        validateEmptyListDuration
                );
            }
            return mergeRange.mergedLim;
        } finally {
            mergeRanges.release(mergeRange);
        }
    }

    private static void expandDateList0(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int lo,
            int lim,
            int errorPos,
            LongList out,
            StringSink sink,
            int outSizeBeforeExpansion,
            int dayFilterMask,
            long nowTimestamp,
            boolean isDurationAfterCalendar,
            boolean isAppendedUnion,
            MergeRange mergeRange
    ) throws SqlException {
        // lo points to '[' - find the matching ']' for the date list
        int depth = 1;
        int listEnd = -1;
        for (int i = lo + 1; i < lim; i++) {
            char c = seq.charAt(i);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
                if (depth == 0) {
                    listEnd = i;
                    break;
                }
            }
        }

        if (listEnd < 0) {
            throw SqlException.$(errorPos, "Unclosed '[' in date list");
        }

        // Check for empty brackets
        int contentStart = lo + 1;
        int contentEnd = listEnd;

        // Skip leading whitespace in content
        while (contentStart < contentEnd && Chars.isAsciiWhitespace(seq.charAt(contentStart))) {
            contentStart++;
        }

        if (contentStart >= contentEnd) {
            throw SqlException.$(errorPos, "Empty date list");
        }

        // The suffix is everything after the closing bracket (like T09:30;1h or T09:30@Europe/London;1h)
        int suffixStart = listEnd + 1;

        // Check for global timezone in suffix (applies to elements without per-element timezone)
        int globalTzMarker = findTimezoneMarker(seq, suffixStart, lim);
        int globalTzLo = -1;
        int globalTzHi = -1;

        // Find duration semicolon in suffix (for applying duration after tick calendar filter)
        int globalDurationSemicolon = findDurationSemicolon(seq, suffixStart, lim);

        if (globalTzMarker >= 0) {
            globalTzLo = globalTzMarker + 1;
            // Find where timezone ends (at ';' or end of string)
            int semicolonPos = -1;
            for (int j = globalTzMarker + 1; j < lim; j++) {
                if (seq.charAt(j) == ';') {
                    semicolonPos = j;
                    break;
                }
            }
            globalTzHi = semicolonPos >= 0 ? semicolonPos : lim;
        }

        // The time part of the suffix, as in T10:00, T10:00;1h, T10:00@TZ;1h or T[10:00@TZ,11:00],
        // ends where a day reads its time to: at the first ';', or at the timezone of the list,
        // which leaves the slots of a time list their own timezones
        int suffixHeadEnd = globalDurationSemicolon >= 0 ? globalDurationSemicolon : lim;
        if (globalTzMarker >= 0 && globalTzMarker < suffixHeadEnd) {
            suffixHeadEnd = globalTzMarker;
        }
        int suffixTimeEnd = suffixStart;
        if (suffixStart < lim && seq.charAt(suffixStart) == 'T') {
            suffixTimeEnd = suffixHeadEnd;
        }

        // Parse comma-separated date elements, respecting nested brackets
        int elementStart = contentStart;
        boolean globalTzUsed = false;
        // Whether the date list contains any day element that can consume the list's time suffix:
        // -1 = unchecked, 0 = no day element (validate inline once on the first point-in-time
        // element), 1 = has a day element (skip inline validation and only validate at the end if
        // every day element turns out empty, e.g., a weekend business-day range).
        int listHasDayElement = -1;
        // True once a day element consumes the list's time suffix or validateTimeSuffix() has
        // already validated it for this date list.
        boolean suffixTimeUsed = false;
        boolean hasSuffixTimeWithoutDuration = false;
        boolean suffixDurationUsed = false;
        boolean hasAppliedDuration = false;
        boolean hasAppliedCalendarDuration = false;
        boolean hasUnappliedCalendarDuration = false;
        boolean hasEmptyCalendarDayRange = false;
        boolean hasEmptyNonCalendarDayRange = false;
        // Pooled sink lazily acquired only when listHasDayElement == 1 (or an empty day range
        // occurs) to record the first element's fallback date for deferred validation if all day
        // elements add no days.
        StringSink timeSuffixDateSink = null;
        final ObjectStackPool<ParsedIntervalSuffix> listSuffixPool = globalDurationSemicolon >= 0 ? tlParsedSuffixes.get() : null;
        final ParsedIntervalSuffix listSuffix = listSuffixPool != null
                ? listSuffixPool.next().of(seq, globalDurationSemicolon, lim)
                : null;
        // Lazily acquired when any element or range carries a per-element tick calendar and the
        // list has a trailing ';duration', so the duration parses once across all trading days/elements
        // without aliasing listSuffix (whose repeating syntax must still fail under '#CAL').
        ParsedIntervalSuffix calendarDurationSuffix = null;
        boolean suffixHasBrackets = false;
        boolean suffixHasMultipleBrackets = false;
        for (int j = suffixStart; j < suffixHeadEnd; j++) {
            if (seq.charAt(j) == '[') {
                if (suffixHasBrackets) {
                    suffixHasMultipleBrackets = true;
                    break;
                }
                suffixHasBrackets = true;
            }
        }
        BracketExpansionCache listSuffixBracketCache = null;
        boolean hasPriorElement = false;
        // expandDateList0() acquires this lazily after a non-empty day-level date-variable range so
        // subsequent non-range elements compact and cap only the post-range tail, matching
        // CompiledTickExpression.evaluate().
        MergeRange tailMergeRange = null;

        try {
            for (int i = contentStart; i <= contentEnd; i++) {
                char c = i < contentEnd ? seq.charAt(i) : ','; // Treat end as virtual comma

                if (c == '[') {
                    depth++;
                } else if (c == ']') {
                    depth--;
                } else if (c == ',' && depth == 0) {
                    final boolean isSingleElementList = !hasPriorElement && i == contentEnd;
                    hasPriorElement = true;
                    // Found element boundary
                    int elementEnd = i;

                    // Trim whitespace from element
                    while (elementStart < elementEnd && Chars.isAsciiWhitespace(seq.charAt(elementStart))) {
                        elementStart++;
                    }
                    while (elementEnd > elementStart && Chars.isAsciiWhitespace(seq.charAt(elementEnd - 1))) {
                        elementEnd--;
                    }

                    if (elementStart >= elementEnd) {
                        throw SqlException.$(errorPos, "Empty element in date list");
                    }

                    // Check if element starts with '$' (date variable expression)
                    // Date variables like $today, $now, $yesterday, $tomorrow, $today+3bd
                    // The expression ends at '@' (timezone), '#' (day filter), or element end
                    CharSequence elementSeq = seq;
                    int resolvedElementStart = elementStart;
                    int resolvedElementEnd = elementEnd;
                    boolean isResolvedFullDay = true;

                    if (seq.charAt(elementStart) == '$') {
                        if ((checks & TICK_CHECK_NO_DATE_VARIABLES) != 0
                                && DateExpressionEvaluator.containsDateVariable(seq, elementStart, elementEnd)) {
                            final String dateVar = DateExpressionEvaluator.firstDateVariableName(seq, elementStart, elementEnd);
                            throw SqlException.$(errorPos, "non-deterministic date variable cannot be used here: ")
                                    .put(dateVar != null ? dateVar : "$now");
                        }
                        // Check for range operator (..) in element - e.g., "$today..$today+5d"
                        int rangeOpPos = findRangeOperator(seq, elementStart, elementEnd);

                        if (rangeOpPos >= 0) {
                            if (suffixStart < suffixHeadEnd && !suffixTimeUsed) {
                                if (isDayElementCandidate(seq, elementStart, elementEnd)) {
                                    listHasDayElement = 1;
                                } else {
                                    if (listHasDayElement < 0) {
                                        listHasDayElement = hasDayElementInDateList(seq, contentStart, contentEnd) ? 1 : 0;
                                    }
                                    if (listHasDayElement == 1 && timeSuffixDateSink == null) {
                                        timeSuffixDateSink = tlExpansionSinks.get().next();
                                    }
                                }
                            }
                            if (suffixHasBrackets && !isSingleElementList && listSuffixBracketCache == null) {
                                listSuffixBracketCache = tlBracketCaches.get().next();
                            }
                            if (globalDurationSemicolon >= 0
                                    && calendarDurationSuffix == null
                                    && Chars.indexOf(seq, elementStart, elementEnd, '#') >= 0) {
                                calendarDurationSuffix = tlParsedSuffixes.get().next();
                            }
                            // Handle date variable range - expand into multiple dates using a
                            // per-range dropped-interval budget matching CompiledTickExpression.emitRange().
                            final int outSizeBeforeRange = out.size();
                            final ObjectStackPool<MergeRange> mergeRanges = tlMergeRanges.get();
                            final MergeRange rangeMergeRange = mergeRanges.next().ofChild(mergeRange.mergeBase, mergeRange);
                            rangeMergeRange.copyListCalendarFrom(mergeRange);
                            rangeMergeRange.mergedLim = mergeRange.mergedLim;
                            rangeMergeRange.mergeWorkDebt = mergeRange.mergeWorkDebt;
                            rangeMergeRange.overCapMergeDebt = mergeRange.overCapMergeDebt;
                            rangeMergeRange.lastKnownIntervalLimit = mergeRange.lastKnownIntervalLimit;
                            rangeMergeRange.isDurationValidated = mergeRange.isDurationValidated;
                            int rangeFlags;
                            final boolean hasRangeMergedOuter;
                            try {
                                rangeFlags = expandDateVariableRange(
                                        timestampDriver,
                                        configuration,
                                        checks,
                                        seq,
                                        elementStart,
                                        elementEnd,
                                        rangeOpPos,
                                        lim,
                                        suffixStart,
                                        suffixHeadEnd,
                                        globalTzMarker,
                                        globalTzLo,
                                        globalTzHi,
                                        dayFilterMask,
                                        nowTimestamp,
                                        errorPos,
                                        out,
                                        sink,
                                        outSizeBeforeExpansion,
                                        rangeMergeRange,
                                        mergeRange,
                                        isDurationAfterCalendar,
                                        !suffixTimeUsed && listHasDayElement == 0,
                                        timeSuffixDateSink,
                                        listSuffix,
                                        calendarDurationSuffix,
                                        suffixHasBrackets,
                                        suffixHasMultipleBrackets,
                                        listSuffixBracketCache
                                );
                            } finally {
                                hasRangeMergedOuter = rangeMergeRange.outerMergeCount != 0;
                                mergeRange.copyBudgetStateFrom(rangeMergeRange);
                                mergeRange.copyListCalendarFrom(rangeMergeRange);
                                mergeRange.mergedLim = rangeMergeRange.mergedLim;
                                mergeRange.mergeWorkDebt = rangeMergeRange.mergeWorkDebt;
                                mergeRange.overCapMergeDebt = rangeMergeRange.overCapMergeDebt;
                                if (rangeMergeRange.lastKnownIntervalLimit >= 0) {
                                    mergeRange.lastKnownIntervalLimit = rangeMergeRange.lastKnownIntervalLimit;
                                }
                                mergeRange.isDurationValidated = rangeMergeRange.isDurationValidated;
                                if (mergeRange.emptyRangeFallbackDay == Numbers.LONG_NULL) {
                                    mergeRange.emptyRangeFallbackDay = rangeMergeRange.emptyRangeFallbackDay;
                                }
                                mergeRanges.release(rangeMergeRange);
                            }
                            if ((rangeFlags & RANGE_DAY_ITERATED) != 0
                                    && (out.size() != outSizeBeforeRange || hasRangeMergedOuter)) {
                                if (tailMergeRange == null) {
                                    tailMergeRange = mergeRanges.next().ofChild(out.size(), mergeRange);
                                } else {
                                    tailMergeRange.resetChild(out.size(), mergeRange);
                                }
                            }
                            globalTzUsed |= (rangeFlags & RANGE_GLOBAL_TZ_USED) != 0;
                            suffixTimeUsed |= (rangeFlags & RANGE_SUFFIX_TIME_USED) != 0;
                            hasSuffixTimeWithoutDuration |= (rangeFlags & RANGE_SUFFIX_TIME_WITHOUT_DURATION) != 0;
                            suffixDurationUsed |= (rangeFlags & RANGE_SUFFIX_DURATION_USED) != 0;
                            hasAppliedDuration |= (rangeFlags & RANGE_SUFFIX_DURATION_APPLIED) != 0;
                            hasAppliedCalendarDuration |= (rangeFlags & RANGE_CALENDAR_DURATION_APPLIED) != 0;
                            hasUnappliedCalendarDuration |= (rangeFlags & RANGE_CALENDAR_DURATION_UNAPPLIED) != 0;
                            if ((rangeFlags & RANGE_EMPTY_DAY_RANGE) != 0) {
                                final boolean isEmptyCalendar = (rangeFlags & RANGE_EMPTY_DAY_RANGE_WITH_CALENDAR) != 0;
                                if (isEmptyCalendar) {
                                    hasEmptyCalendarDayRange = true;
                                    if (globalDurationSemicolon >= 0) {
                                        hasUnappliedCalendarDuration = true;
                                    }
                                } else {
                                    hasEmptyNonCalendarDayRange = true;
                                }
                                if (suffixStart < suffixHeadEnd
                                        && (!suffixTimeUsed || (isEmptyCalendar && !hasSuffixTimeWithoutDuration))) {
                                    if (timeSuffixDateSink == null) {
                                        timeSuffixDateSink = tlExpansionSinks.get().next();
                                    }
                                    if (timeSuffixDateSink.isEmpty()) {
                                        timeSuffixDateSink.put(sink);
                                    }
                                }
                            }
                            elementStart = i + 1;
                            continue;
                        }

                        // Find where the date expression ends
                        int exprEnd = elementEnd;
                        for (int j = elementStart; j < elementEnd; j++) {
                            char ec = seq.charAt(j);
                            if (ec == '@' || ec == '#') {
                                exprEnd = j;
                                break;
                            }
                        }

                        // Parse and evaluate the date expression once
                        final long encoded = DateVariableExpr.parseEncoded(seq, elementStart, exprEnd, errorPos);
                        long resolvedTimestamp = DateExpressionEvaluator.evaluateEncoded(
                                timestampDriver, encoded, nowTimestamp, errorPos, errorPos + (exprEnd - 1) - elementStart
                        );

                        // The expression, not its value, decides whether the element is a whole day or a
                        // point in time, so a point in time that falls exactly on midnight keeps its time
                        StringSink dateVarSink = tlDateVarSink.get();
                        dateVarSink.clear();
                        if (DateVariableExpr.isDayLevel(encoded)) {
                            if (!DateExpressionEvaluator.isFullDayInRange(timestampDriver, resolvedTimestamp)) {
                                throw DateExpressionEvaluator.fullDayRangeException(errorPos, timestampDriver);
                            }
                            // $today, $yesterday, $tomorrow, optionally shifted by whole days - format as date only
                            appendDate(timestampDriver, resolvedTimestamp, dateVarSink);
                        } else {
                            // $now, or a shift below a day - format with full datetime, timezone suffix still applies
                            appendDateTime(timestampDriver, resolvedTimestamp, dateVarSink);
                            isResolvedFullDay = DateExpressionEvaluator.isFullDayInRange(
                                    timestampDriver,
                                    DateExpressionEvaluator.safeStartOfDay(timestampDriver, resolvedTimestamp, 0)
                            );
                        }

                        // Append any suffix (timezone/day filter) from the original element
                        if (exprEnd < elementEnd) {
                            dateVarSink.put(seq, exprEnd, elementEnd);
                        }

                        elementSeq = dateVarSink;
                        resolvedElementStart = 0;
                        resolvedElementEnd = dateVarSink.length();
                    }

                    // Check for per-element day filter (e.g., "2024-01-01#Mon")
                    // Order is: date@timezone#dayFilter, so find # first, then @ before it
                    int elemDayFilterMarker = -1;
                    for (int j = resolvedElementStart; j < resolvedElementEnd; j++) {
                        if (elementSeq.charAt(j) == '#') {
                            elemDayFilterMarker = j;
                            break;
                        }
                    }

                    int elemDayFilterMask = 0;
                    LongList elemExchangeSchedule = null;
                    int effectiveElementEndForTz = resolvedElementEnd;
                    if (elemDayFilterMarker >= 0) {
                        // First try to look up as tick calendar
                        elemExchangeSchedule = getExchangeSchedule(configuration, elementSeq, elemDayFilterMarker + 1, resolvedElementEnd);
                        if (elemExchangeSchedule == null) {
                            // Not an tick calendar, parse as day filter
                            elemDayFilterMask = parseDayFilter(elementSeq, elemDayFilterMarker + 1, resolvedElementEnd, errorPos);
                        }
                        effectiveElementEndForTz = elemDayFilterMarker;
                    }

                    // Check if element has per-date timezone (e.g., "2024-01-01@Europe/London")
                    // Look for @ only before the day filter marker (if present)
                    int elemTzMarker = findTimezoneMarker(elementSeq, resolvedElementStart, effectiveElementEndForTz);
                    int elemTzLo;
                    int elemTzHi;
                    int effectiveElementEnd = effectiveElementEndForTz;

                    // Determine which timezone to use: per-element takes precedence over global
                    // Track both the timezone bounds and the sequence they reference
                    int activeTzLo = -1;
                    int activeTzHi = -1;
                    CharSequence activeTzSeq = seq;

                    if (elemTzMarker >= 0) {
                        // Per-element timezone
                        elemTzLo = elemTzMarker + 1;
                        elemTzHi = effectiveElementEndForTz;
                        effectiveElementEnd = elemTzMarker;
                        activeTzLo = elemTzLo;
                        activeTzHi = elemTzHi;
                        activeTzSeq = elementSeq;
                    } else if (globalTzMarker >= 0) {
                        // Use global timezone from suffix
                        activeTzLo = globalTzLo;
                        activeTzHi = globalTzHi;
                    }

                    // Determine which day filter to use: per-element takes precedence over global
                    int activeDayFilterMask = elemDayFilterMask != 0 ? elemDayFilterMask : dayFilterMask;
                    // Per-element exchange schedule (no global fallback here - global is applied after expandDateList)
                    LongList activeExchangeSchedule = elemExchangeSchedule;
                    // the dates keep their own extent only under the tick calendar of the list, whose
                    // '#' the parser strips, so the element has no tick calendar of its own
                    assert !isDurationAfterCalendar || activeExchangeSchedule == null;

                    // Remember output size and outer merge count before parsing this element
                    int outSizeBeforeElement = out.size();
                    final int outerMergeCountBeforeElement = mergeRange.outerMergeCount;

                    // Check if element already has a time component (contains 'T' followed by digit)
                    int elementTimeStart = -1;
                    for (int j = resolvedElementStart; j < effectiveElementEnd - 1; j++) {
                        char ec = elementSeq.charAt(j);
                        if (ec == 'T' && Chars.isAsciiDigit(elementSeq.charAt(j + 1))) {
                            elementTimeStart = j;
                            break;
                        }
                    }
                    boolean elementHasTime = elementTimeStart >= 0;
                    if (suffixStart < suffixHeadEnd) {
                        if (!elementHasTime) {
                            suffixTimeUsed = true;
                            if (activeExchangeSchedule != null || globalDurationSemicolon < 0 || isDurationAfterCalendar) {
                                hasSuffixTimeWithoutDuration = true;
                            }
                        } else if (suffixStart < suffixTimeEnd && !suffixTimeUsed) {
                            if (listHasDayElement < 0) {
                                listHasDayElement = hasDayElementInDateList(seq, contentStart, contentEnd) ? 1 : 0;
                            }
                            if (listHasDayElement == 0) {
                                // The element keeps its own time and skips the time part of the list below.
                                // When no day element in the list consumes the time part, validate it once
                                // here as a day would, before the text after ';'.
                                validateTimeSuffix(
                                        timestampDriver,
                                        configuration,
                                        checks,
                                        elementSeq,
                                        resolvedElementStart,
                                        elementTimeStart,
                                        seq,
                                        suffixStart,
                                        suffixTimeEnd,
                                        globalDurationSemicolon >= 0,
                                        errorPos,
                                        mergeRange
                                );
                                suffixTimeUsed = true;
                            } else if (isResolvedFullDay && (timeSuffixDateSink == null || timeSuffixDateSink.isEmpty())) {
                                // A day element exists in the list and is expected to consume the time
                                // suffix; record this full-day-safe date in case every day element turns
                                // out empty.
                                if (timeSuffixDateSink == null) {
                                    timeSuffixDateSink = tlExpansionSinks.get().next();
                                }
                                timeSuffixDateSink.put(elementSeq, resolvedElementStart, elementTimeStart);
                            }
                        }
                    }

                    // When the element is an imprecise date (month or year level) and
                    // the suffix adds a time component or there is a day filter with
                    // duration, rewrite the element to include day-level bracket
                    // expansion so the existing bracket machinery produces valid
                    // YYYY-MM-DD dates. Without expansion, parseRange collapses
                    // a month+duration to a single interval from the month start.
                    boolean hasSuffixTime = !elementHasTime
                            && suffixStart < lim
                            && seq.charAt(suffixStart) == 'T'
                            && suffixStart + 1 < lim
                            && (Chars.isAsciiDigit(seq.charAt(suffixStart + 1)) || seq.charAt(suffixStart + 1) == '[');
                    boolean hasDuration = !elementHasTime
                            && globalDurationSemicolon >= 0;
                    if ((hasSuffixTime || hasDuration)
                            && !hasDatePrecision(elementSeq, resolvedElementStart, effectiveElementEnd)) {
                        int hyphenCount = 0;
                        int firstHyphenPos = -1;
                        boolean elemHasBrackets = false;
                        for (int j = resolvedElementStart; j < effectiveElementEnd; j++) {
                            char ch = elementSeq.charAt(j);
                            if (ch == '-' && firstHyphenPos < 0) {
                                firstHyphenPos = j;
                                hyphenCount++;
                            } else if (ch == '-') {
                                hyphenCount++;
                            } else if (ch == '[') {
                                elemHasBrackets = true;
                            }
                        }
                        if (!elemHasBrackets) {
                            // Rewrite imprecise date to include day-level brackets.
                            // tlDateVarSink is safe to reuse here: the $variable branch
                            // (which also uses tlDateVarSink) always produces day-precision
                            // dates via appendDate(), so hasDatePrecision() returns true
                            // and this block is never reached for $variable elements.
                            StringSink rewriteSink = tlDateVarSink.get();
                            rewriteSink.clear();
                            if (hyphenCount == 1 && firstHyphenPos > resolvedElementStart) {
                                // Month-level YYYY-MM: append -[01..DD]
                                long packed = parseMonthLevelDate(elementSeq, resolvedElementStart, effectiveElementEnd);
                                if (packed < 0) {
                                    throw SqlException.$(errorPos, "Invalid date: ").put(elementSeq, resolvedElementStart, effectiveElementEnd);
                                }
                                int lastDay = (int) (packed & 0xFF);
                                rewriteSink.put(elementSeq, resolvedElementStart, effectiveElementEnd);
                                rewriteSink.put("-[01..");
                                appendPaddedInt(rewriteSink, lastDay, 2);
                                rewriteSink.put(']');
                            } else if (hyphenCount == 0) {
                                // Year-level YYYY: append -[01..12] so bracket expansion
                                // produces month-level dates, which then trigger per-month
                                // day expansion via expandImpreciseDateInBracket.
                                rewriteSink.put(elementSeq, resolvedElementStart, effectiveElementEnd);
                                rewriteSink.put("-[01..12]");
                            }
                            if (!rewriteSink.isEmpty()) {
                                elementSeq = rewriteSink;
                                resolvedElementStart = 0;
                                effectiveElementEnd = rewriteSink.length();
                            }
                        }
                    }

                    final ParsedIntervalSuffix trailingListSuffix = activeExchangeSchedule == null ? listSuffix : null;
                    final boolean isPreciseElement = hasDatePrecision(elementSeq, resolvedElementStart, effectiveElementEnd);
                    final boolean canShareSuffixBrackets = suffixHasBrackets
                            && !elementHasTime
                            && isPreciseElement
                            && Chars.indexOf(elementSeq, resolvedElementStart, effectiveElementEnd, '[') < 0
                            && Chars.indexOf(elementSeq, resolvedElementStart, effectiveElementEnd, ';') < 0;

                    final int dateLim;
                    final ObjectStackPool<ParsedIntervalSuffix> elemSuffixPool;
                    final ParsedIntervalSuffix elemSuffix;
                    final ParsedIntervalSuffix activeSuffix;
                    final boolean hasBrackets;
                    final boolean isSharedSuffixRevisited = canShareSuffixBrackets && !isSingleElementList;
                    if (canShareSuffixBrackets) {
                        dateLim = 0;
                        elemSuffixPool = null;
                        elemSuffix = null;
                        activeSuffix = trailingListSuffix;
                        hasBrackets = true;
                        if (isSharedSuffixRevisited && listSuffixBracketCache == null) {
                            listSuffixBracketCache = tlBracketCaches.get().next();
                        }
                    } else {
                        // Build the date+time string without copying the global duration suffix;
                        // elements without a per-element ';' share listSuffix across the list.
                        sink.clear();
                        sink.put(elementSeq, resolvedElementStart, effectiveElementEnd);

                        // If element already has time, skip the time part of suffix
                        int effectiveSuffixStart = elementHasTime ? suffixTimeEnd : suffixStart;
                        if (effectiveSuffixStart < suffixHeadEnd) {
                            sink.put(seq, effectiveSuffixStart, suffixHeadEnd);
                        }

                        final int elemSemicolon = findDurationSemicolonOutsideBrackets(sink, 0, sink.length());
                        if (elemSemicolon >= 0) {
                            if (trailingListSuffix != null) {
                                trailingListSuffix.appendSplitTailTo(
                                        sink,
                                        countSemicolonsOutsideBrackets(sink, elemSemicolon, sink.length()),
                                        mergeRange.circuitBreaker
                                );
                            }
                            dateLim = elemSemicolon;
                            elemSuffixPool = tlParsedSuffixes.get();
                            elemSuffix = elemSuffixPool.next().of(sink, elemSemicolon, sink.length());
                            activeSuffix = elemSuffix;
                        } else {
                            dateLim = sink.length();
                            elemSuffixPool = null;
                            elemSuffix = null;
                            activeSuffix = trailingListSuffix;
                        }

                        // Check if the date+time prefix contains brackets that need expansion
                        boolean foundBrackets = false;
                        for (int j = 0; j < dateLim; j++) {
                            if (sink.charAt(j) == '[') {
                                foundBrackets = true;
                                break;
                            }
                        }
                        hasBrackets = foundBrackets;
                    }

                    if (activeExchangeSchedule != null && globalDurationSemicolon >= 0 && calendarDurationSuffix == null) {
                        calendarDurationSuffix = tlParsedSuffixes.get().next();
                    }

                    // The day filter, timezone and tick calendar steps of this element. The incremental
                    // merge of the bracket expansion runs them early on the intervals it is about to merge.
                    final ObjectStackPool<PendingSteps> stepsPool = tlPendingSteps.get();
                    final PendingSteps elementSteps = stepsPool.next();
                    try {
                        elementSteps.isElement = true;
                        elementSteps.startAt(outSizeBeforeElement);
                        elementSteps.isDayFiltered = activeDayFilterMask != 0 && activeExchangeSchedule == null;
                        elementSteps.dayFilterMask = activeDayFilterMask;
                        // Only expand to individual days if the element is an imprecise date (year/month)
                        // Precise dates (with day component) should just be filtered, not expanded
                        elementSteps.isMultiDayIgnored = isPreciseElement;
                        elementSteps.tzSeq = activeTzSeq;
                        elementSteps.tzLo = activeTzLo;
                        elementSteps.tzHi = activeTzHi;
                        if (elemTzMarker < 0 && globalTzMarker >= 0) {
                            mergeRange.attachCachedOrOwnedTz(elementSteps);
                        }
                        elementSteps.exchangeSchedule = activeExchangeSchedule;
                        elementSteps.durationSeq = seq;
                        elementSteps.durationLo = globalDurationSemicolon >= 0 ? globalDurationSemicolon + 1 : -1;
                        elementSteps.durationLim = lim;
                        elementSteps.calendarDurationSuffix = activeExchangeSchedule != null && globalDurationSemicolon >= 0
                                ? calendarDurationSuffix
                                : null;
                        elementSteps.isDurationAfterCalendar = isDurationAfterCalendar;
                        elementSteps.isAppendedUnion = isAppendedUnion;

                        if (hasBrackets) {
                            // The time zone, expanding day filter and tick calendar of this element
                            // convert or filter its intervals only, so an element with any of them merges
                            // its intervals in a range of its own, whose count the cap bounds. Any other
                            // element adds its intervals to the merge range of the list, where its merges
                            // union them with the finished intervals of the earlier elements.
                            final boolean hasOwnMergeRange = activeTzLo >= 0
                                    || activeExchangeSchedule != null
                                    || (activeDayFilterMask != 0 && !elementSteps.isMultiDayIgnored);
                            final int listMergedLim = mergeRange.mergedLim;
                            final int listMergeWorkDebt = mergeRange.mergeWorkDebt;
                            final int listOverCapMergeDebt = mergeRange.overCapMergeDebt;
                            if (hasOwnMergeRange) {
                                mergeRange.openMergeRange(outSizeBeforeElement);
                            }
                            final ObjectStackPool<StringSink> sinks = tlExpansionSinks.get();
                            final StringSink expansionSink = sinks.next();
                            final boolean hadTimeListBracket;
                            try {
                                final CharSequence bracketSeq;
                                final int bracketLo;
                                final int bracketLim;
                                final BracketExpansionCache activeBracketCache;
                                if (canShareSuffixBrackets) {
                                    expansionSink.put(elementSeq, resolvedElementStart, effectiveElementEnd);
                                    bracketSeq = seq;
                                    bracketLo = suffixStart;
                                    bracketLim = suffixHeadEnd;
                                    activeBracketCache = isSharedSuffixRevisited ? listSuffixBracketCache : null;
                                } else {
                                    bracketSeq = sink;
                                    bracketLo = 0;
                                    bracketLim = dateLim;
                                    activeBracketCache = null;
                                }
                                hadTimeListBracket = expandBracketsRecursive(
                                        timestampDriver,
                                        configuration,
                                        checks,
                                        bracketSeq,
                                        bracketLo,
                                        bracketLim,
                                        activeSuffix,
                                        errorPos,
                                        out,
                                        expansionSink,
                                        0,
                                        true,
                                        false,
                                        mergeRange,
                                        elementSteps,
                                        activeTzSeq,   // tzSeq - for time list TZ fallback
                                        activeTzLo,    // tzLo
                                        activeTzHi,    // tzHi
                                        activeBracketCache,
                                        isSharedSuffixRevisited
                                );
                            } finally {
                                sinks.release(expansionSink);
                                if (hasOwnMergeRange) {
                                    mergeRange.restoreMergeRange(outSizeBeforeExpansion, listMergedLim, listMergeWorkDebt, listOverCapMergeDebt);
                                }
                            }
                            // Time list brackets have run the day filter and TZ of the element on their
                            // slots, and marked the element so that its steps skip them
                            assert elementSteps.hasTimeList == hadTimeListBracket;
                        } else {
                            // No brackets - parse directly
                            parseExpandedInterval(timestampDriver, configuration, checks, sink, 0, dateLim, errorPos, out,
                                    isDurationAfterCalendar, elementSteps.isDayFiltered, mergeRange, elementSteps, "Bracket expansion", activeSuffix);
                        }

                        // Day filter applies BEFORE timezone conversion (based on local time), tick calendar
                        // filter AFTER it (intersects with UTC trading hours)
                        applyPendingSteps(timestampDriver, configuration, checks, out, elementSteps, mergeRange, LIMIT_UNREAD, false, errorPos, "Bracket expansion");
                        if (elemTzMarker >= 0) {
                            if (!elementSteps.isTzUsed) {
                                // Every time-list slot carried its own timezone and skipped the element's;
                                // validate the shadowed element timezone.
                                applyTimezoneToIntervals(timestampDriver, configuration, out, out.size(), elementSteps.tzSeq, elementSteps.tzLo, elementSteps.tzHi, errorPos);
                            }
                        } else if (globalTzMarker >= 0) {
                            globalTzUsed |= elementSteps.isTzUsed;
                        }
                    } finally {
                        releaseParsedSuffix(elemSuffixPool, elemSuffix);
                        stepsPool.release(elementSteps);
                    }
                    if (activeExchangeSchedule == null) {
                        suffixDurationUsed = true;
                        hasAppliedDuration = true;
                    } else if (globalDurationSemicolon >= 0) {
                        if (out.size() > outSizeBeforeElement) {
                            suffixDurationUsed = true;
                            hasAppliedCalendarDuration = true;
                        } else {
                            hasUnappliedCalendarDuration = true;
                        }
                    }

                    // An element with a merge range of its own unions only its own intervals, and any
                    // element may end below the threshold since the last union of the list, so this check
                    // counts the intervals that the elements added since the last union of the list, after
                    // each element's steps, against the list's merge watermark. After a non-empty day-level
                    // date-variable range, tailMergeRange bounds only the post-range non-range tail so the
                    // range's deferred intervals do not trigger a premature "Bracket expansion" cap error
                    // before a list tick calendar, a covering trailing range, or a subsequent date range.
                    if (tailMergeRange != null && mergeRange.outerMergeCount != outerMergeCountBeforeElement) {
                        tailMergeRange.resetChild(mergeRange.mergedLim, mergeRange);
                    }
                    assert tailMergeRange == null || (tailMergeRange.mergeBase >= mergeRange.mergedLim && out.size() >= tailMergeRange.mergeBase);
                    final MergeRange postElementMergeRange = tailMergeRange != null ? tailMergeRange : mergeRange;
                    if (postElementMergeRange.shouldMerge(configuration, out)) {
                        unionRange(timestampDriver, configuration, checks, out, isAppendedUnion, postElementMergeRange, errorPos, "Bracket expansion");
                    }

                    elementStart = i + 1;
                }
            }
            // Return the shared suffix cache before post-loop validateTimeSuffix() runs so
            // tlBracketCaches never exceeds 2 simultaneous checkouts.
            if (listSuffixBracketCache != null) {
                releaseBracketCache(tlBracketCaches.get(), listSuffixBracketCache);
                listSuffixBracketCache = null;
            }
            final boolean hasEmptyDayRange = hasEmptyCalendarDayRange || hasEmptyNonCalendarDayRange;
            if (suffixStart < suffixHeadEnd && !suffixTimeUsed && (listHasDayElement == 1 || hasEmptyDayRange)
                    && timeSuffixDateSink != null && !timeSuffixDateSink.isEmpty()) {
                // Every day element in the list turned out empty, so nothing consumed the list's time
                // (or non-T head) suffix; validate it now against the deferred fallback date.
                final boolean hasSingleDayDuration = hasEmptyDayRange
                        && globalDurationSemicolon >= 0
                        && (globalTzMarker < 0 || globalTzMarker < globalDurationSemicolon)
                        && !isDurationAfterCalendar
                        && !hasEmptyCalendarDayRange
                        && findDurationSemicolon(seq, globalDurationSemicolon + 1, lim) < 0;
                if (hasSingleDayDuration) {
                    // Validate the empty day range's fallback day + time/head + single ';duration'
                    // together so overlapping durations (e.g. T[00..23]:[00..59]:00;1h) merge as on
                    // an active day, while timestamp-range overflows match CompiledTickExpression
                    // instead of checking an earlier point-in-time element's date.
                    assert mergeRange.emptyRangeFallbackDay != Numbers.LONG_NULL;
                    timeSuffixDateSink.clear();
                    appendDate(timestampDriver, mergeRange.emptyRangeFallbackDay, timeSuffixDateSink);
                    validateTimeSuffix(
                            timestampDriver,
                            configuration,
                            checks,
                            timeSuffixDateSink,
                            0,
                            timeSuffixDateSink.length(),
                            seq,
                            suffixStart,
                            suffixHeadEnd,
                            listSuffix,
                            false,
                            errorPos,
                            mergeRange
                    );
                    suffixDurationUsed = true;
                    hasAppliedDuration = true;
                } else {
                    validateTimeSuffix(
                            timestampDriver,
                            configuration,
                            checks,
                            timeSuffixDateSink,
                            0,
                            timeSuffixDateSink.length(),
                            seq,
                            suffixStart,
                            suffixHeadEnd,
                            globalDurationSemicolon >= 0 && !hasEmptyCalendarDayRange,
                            errorPos,
                            mergeRange
                    );
                }
            } else if (suffixStart < suffixHeadEnd && hasEmptyCalendarDayRange && !hasSuffixTimeWithoutDuration) {
                // Another non-calendar element consumed the time suffix together with ';duration'
                // (allowing overlapping durations to merge), while an empty per-element calendar
                // range expands the time suffix without ';duration' on active days. Validate the
                // unmerged time suffix so >cap expansions still fail consistently.
                assert globalDurationSemicolon >= 0 && !isDurationAfterCalendar;
                assert timeSuffixDateSink != null && !timeSuffixDateSink.isEmpty();
                validateTimeSuffix(
                        timestampDriver,
                        configuration,
                        checks,
                        timeSuffixDateSink,
                        0,
                        timeSuffixDateSink.length(),
                        seq,
                        suffixStart,
                        suffixHeadEnd,
                        false,
                        errorPos,
                        mergeRange
                );
            }
            if (globalDurationSemicolon >= 0) {
                final boolean isSingleDuration = findDurationSemicolon(seq, globalDurationSemicolon + 1, lim) < 0;
                if (!hasAppliedDuration
                        && hasEmptyNonCalendarDayRange
                        && !isDurationAfterCalendar
                        && isSingleDuration) {
                    // No active non-calendar element applied the single list duration, and at least
                    // one non-calendar day-level range was empty; evaluate the duration against its
                    // fallback day through ParsedIntervalSuffix so malformed units, timestamp-range
                    // overflows, and calendar-step work budgets fail identically to active days.
                    assert mergeRange.emptyRangeFallbackDay != Numbers.LONG_NULL;
                    assert listSuffix != null;
                    listSuffix.parseAndApplyDuration(
                            timestampDriver,
                            mergeRange.emptyRangeFallbackDay,
                            seq,
                            globalDurationSemicolon + 1,
                            lim,
                            errorPos,
                            mergeRange,
                            0,
                            mergeRange.circuitBreaker
                    );
                    if (listSuffix.variableStepCount > 1) {
                        mergeRange.checkWorkUnit(errorPos);
                    }
                } else if (!suffixDurationUsed
                        || (hasUnappliedCalendarDuration && !hasAppliedCalendarDuration && (!hasAppliedDuration || !isSingleDuration))) {
                    // Every element either skipped the list duration or dropped all intervals under
                    // a per-element tick calendar; validate the duration once in O(len) without
                    // expanding repeat counts or applying timestamp arithmetic.
                    if (hasUnappliedCalendarDuration) {
                        validateDuration(timestampDriver, seq, globalDurationSemicolon + 1, lim, errorPos, mergeRange.circuitBreaker);
                    } else {
                        validateDurationSuffix(timestampDriver, seq, globalDurationSemicolon, lim, errorPos, mergeRange.circuitBreaker);
                    }
                }
            }
            if (mergeRange.hasUncheckedDrops) {
                mergeRange.checkDroppedIntervals(configuration, checks, LIMIT_UNREAD, true, errorPos, "Bracket expansion");
            }
            assert !mergeRange.hasUncheckedDrops;
            if (globalTzMarker >= 0 && !globalTzUsed) {
                // Every element or time-list slot overrode the list timezone (or no element produced
                // days); validate the shadowed list timezone so an invalid one still fails.
                applyTimezoneToIntervals(timestampDriver, configuration, out, out.size(), seq, globalTzLo, globalTzHi, errorPos);
            }
        } finally {
            if (tailMergeRange != null) {
                tlMergeRanges.get().release(tailMergeRange);
            }
            releaseBracketCache(tlBracketCaches.get(), listSuffixBracketCache);
            releaseParsedSuffix(tlParsedSuffixes.get(), calendarDurationSuffix);
            releaseParsedSuffix(listSuffixPool, listSuffix);
            if (timeSuffixDateSink != null) {
                tlExpansionSinks.get().release(timeSuffixDateSink);
            }
        }
    }

    /**
     * Expands a date variable range like "$today..$today+5d" or "$today..$today+5bd" into multiple individual dates.
     * <p>
     * Each endpoint expression is either a whole day ($today, $yesterday, $tomorrow, optionally shifted by
     * whole days) or a point in time ($now, or a shift below a day). A range between two points in time
     * produces a single interval, which ignores the time part and the duration of the list; a time part
     * or a duration that does not parse still fails it, whatever the order of the range. It takes the
     * day filter or tick calendar of its element as a day does: the day filter of the element, else the
     * one of the list, keeps or drops the interval by the day it starts on, and a tick calendar keeps
     * the parts of it in its sessions, and ends each later by the duration of the list. Otherwise the
     * range iterates the days from the start's day to the end's day, and clips the result to the
     * endpoint that is a point in time, if any. The timezone of the element ends at its '#'.
     * <p>
     * Range type is determined by the END expression:
     * - If end expression ends with "bd", iterate business days only (skip Sat/Sun)
     * - Otherwise, iterate all calendar days
     * <p>
     * Each generated date is processed like a single date element with the shared suffix.
     * Adjacent full-day intervals will be merged by the caller's unionBracketExpandedIntervals.
     * <p>
     * A range that adds no interval - one that starts after it ends, below the range order check,
     * or a range of business days within a weekend - still fails on a timezone or day filter of its
     * element that does not parse, as a day of it would, see {@link #validateRangeElementSuffix}.
     * <p>
     * Consider extracting a shared helper method if this becomes a maintenance burden.
     */
    private static int expandDateVariableRange(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int elementStart,
            int elementEnd,
            int rangeOpPos,
            int lim,
            int suffixStart,
            int suffixHeadEnd,
            int globalTzMarker,
            int globalTzLo,
            int globalTzHi,
            int dayFilterMask,
            long nowTimestamp,
            int errorPos,
            LongList out,
            StringSink sink,
            int outSizeBeforeExpansion,
            MergeRange mergeRange,
            MergeRange globalTzCache,
            boolean isDurationAfterCalendar,
            boolean validatePointInTimeSuffixNow,
            @Nullable StringSink timeSuffixDateSink,
            @Nullable ParsedIntervalSuffix listSuffix,
            @Nullable ParsedIntervalSuffix calendarDurationSuffix,
            boolean suffixHasBrackets,
            boolean suffixHasMultipleBrackets,
            @Nullable BracketExpansionCache listSuffixBracketCache
    ) throws SqlException {
        // Find duration semicolon in suffix (for applying duration after tick calendar filter)
        int durationSemicolon = findDurationSemicolon(seq, suffixStart, lim);

        // Find where the range expression ends (at '@' timezone or '#' exchange/day filter marker, or element end)
        // The global '#' is stripped from seq at the top level, but per-element '#' inside brackets is not.
        int rangeEnd = elementEnd;
        for (int j = rangeOpPos + 2; j < elementEnd; j++) {
            char ec = seq.charAt(j);
            if (ec == '@' || ec == '#') {
                rangeEnd = j;
                break;
            }
        }

        // Extract start and end expressions
        int startExprHi = rangeOpPos;
        int endExprLo = rangeOpPos + 2; // skip ".."
        int endExprHi = rangeEnd;

        // Trim whitespace from start expression (trailing)
        while (startExprHi > elementStart && Chars.isAsciiWhitespace(seq.charAt(startExprHi - 1))) {
            startExprHi--;
        }
        // Trim whitespace from end expression (leading and trailing)
        while (endExprLo < endExprHi && Chars.isAsciiWhitespace(seq.charAt(endExprLo))) {
            endExprLo++;
        }
        while (endExprHi > endExprLo && Chars.isAsciiWhitespace(seq.charAt(endExprHi - 1))) {
            endExprHi--;
        }

        // Start expression is never empty: we only enter this function if element starts with '$',
        // and '$' is not whitespace, so whitespace trimming always preserves at least '$'.
        assert elementStart < startExprHi : "Empty start expression in date range";
        if (endExprLo >= endExprHi) {
            throw SqlException.$(errorPos + rangeOpPos - elementStart, "Empty end expression in date range");
        }

        // Parse and evaluate start and end timestamps once (preserving left-to-right error order)
        final long startEncoded = DateVariableExpr.parseEncoded(seq, elementStart, startExprHi, errorPos);
        long startTimestamp = DateExpressionEvaluator.evaluateEncoded(
                timestampDriver, startEncoded, nowTimestamp, errorPos, errorPos + (startExprHi - 1) - elementStart
        );
        final long endEncoded = DateVariableExpr.parseEncoded(seq, endExprLo, endExprHi, errorPos);
        long endTimestamp = DateExpressionEvaluator.evaluateEncoded(
                timestampDriver, endEncoded, nowTimestamp, errorPos, errorPos + (endExprHi - 1) - endExprLo
        );

        // The expression, not its value, decides whether an endpoint is a whole day or a point in
        // time, so a point in time that falls exactly on midnight stays a point in time
        final boolean isStartDay = DateVariableExpr.isDayLevel(startEncoded);
        final boolean isEndDay = DateVariableExpr.isDayLevel(endEncoded);
        long startDay = isStartDay ? DateExpressionEvaluator.safeStartOfDay(timestampDriver, startTimestamp, 0) : Numbers.LONG_NULL;
        if (isStartDay && !DateExpressionEvaluator.isFullDayInRange(timestampDriver, startDay)) {
            throw DateExpressionEvaluator.fullDayRangeException(errorPos, timestampDriver);
        }
        long endDay = isEndDay ? DateExpressionEvaluator.safeStartOfDay(timestampDriver, endTimestamp, 0) : Numbers.LONG_NULL;
        if (isEndDay && !DateExpressionEvaluator.isFullDayInRange(timestampDriver, endDay)) {
            throw DateExpressionEvaluator.fullDayRangeException(errorPos, timestampDriver);
        }

        // Validate start <= end. A whole-day endpoint starts the range at the start of its day,
        // and ends it at the end of its day.
        final long rangeLo = isStartDay ? startDay : startTimestamp;
        final long rangeHi = isEndDay ? timestampDriver.endOfDay(endDay) : endTimestamp;
        final boolean isPointInTimeRange = !isStartDay && !isEndDay;
        if (rangeLo > rangeHi && (checks & TICK_CHECK_RANGE_ORDER) != 0) {
            throw ((checks & TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER) != 0
                    ? SqlException.walRecoverable(errorPos)
                    : SqlException.position(errorPos))
                    .put("Invalid date range: start is after end");
        }
        boolean suffixTimeHandled = false;
        if (isPointInTimeRange) {
            // The range is one interval from start to end, which ignores the time part and the duration
            // of the list, as the compiled form does. A time part that does not parse fails it as it
            // fails a day, on the date of the start, and so does a duration, after the time part. Both
            // fail it whatever the order of the range: that order depends on "now", and SQL checks a
            // literal against the "now" it compiles at, not the one it runs at.
            if (suffixStart < suffixHeadEnd) {
                if (validatePointInTimeSuffixNow) {
                    sink.clear();
                    appendDate(timestampDriver, startTimestamp, sink);
                    validateTimeSuffix(
                            timestampDriver,
                            configuration,
                            checks,
                            sink,
                            0,
                            sink.length(),
                            seq,
                            suffixStart,
                            suffixHeadEnd,
                            durationSemicolon >= 0,
                            errorPos,
                            mergeRange
                    );
                    suffixTimeHandled = true;
                } else if (timeSuffixDateSink != null && timeSuffixDateSink.isEmpty()
                        && DateExpressionEvaluator.isFullDayInRange(timestampDriver, DateExpressionEvaluator.safeStartOfDay(timestampDriver, startTimestamp, 0))) {
                    appendDate(timestampDriver, startTimestamp, timeSuffixDateSink);
                }
            }
            if (durationSemicolon >= 0) {
                validateDurationSuffix(timestampDriver, seq, durationSemicolon, lim, errorPos, mergeRange.circuitBreaker);
            }
        }
        if (rangeLo > rangeHi) {
            // without the range order check, such a range adds no interval, and still fails on a
            // timezone or day filter of its element that does not parse, as a day of it would
            final long firstDay = isPointInTimeRange ? Numbers.LONG_NULL
                    : (isStartDay ? startDay : DateExpressionEvaluator.safeStartOfDay(timestampDriver, startTimestamp, 0));
            final boolean hasElementCalendar = validateRangeElementSuffix(
                    timestampDriver, configuration, seq, rangeEnd, elementEnd, isPointInTimeRange, firstDay, errorPos, out, sink
            );
            if (isPointInTimeRange) {
                int flags = RANGE_SUFFIX_DURATION_USED | (suffixTimeHandled ? RANGE_SUFFIX_TIME_USED : 0);
                if (hasElementCalendar
                        && durationSemicolon >= 0
                        && findDurationSemicolon(seq, durationSemicolon + 1, lim) >= 0) {
                    flags |= RANGE_CALENDAR_DURATION_UNAPPLIED;
                }
                return flags;
            }
            final long fallbackDay = DateExpressionEvaluator.isFullDayInRange(timestampDriver, firstDay) ? firstDay : endDay;
            if (!hasElementCalendar && mergeRange.emptyRangeFallbackDay == Numbers.LONG_NULL) {
                mergeRange.emptyRangeFallbackDay = fallbackDay;
            }
            if (suffixStart < suffixHeadEnd && (timeSuffixDateSink == null || timeSuffixDateSink.isEmpty())) {
                sink.clear();
                appendDate(timestampDriver, fallbackDay, sink);
            }
            return hasElementCalendar
                    ? (RANGE_EMPTY_DAY_RANGE | RANGE_EMPTY_DAY_RANGE_WITH_CALENDAR)
                    : RANGE_EMPTY_DAY_RANGE;
        }

        if (isPointInTimeRange) {
            // The text after the range in its element: a timezone, then a day filter or tick
            // calendar after the first '#', which the range reads as a single element of the list
            // and a day of a range of days below read theirs. The timezone ends at that '#'.
            int elemDayFilterMask = 0;
            LongList elemExchangeSchedule = null;
            int elemTzHi = elementEnd;
            for (int j = rangeEnd; j < elementEnd; j++) {
                if (seq.charAt(j) == '#') {
                    elemExchangeSchedule = getExchangeSchedule(configuration, seq, j + 1, elementEnd);
                    if (elemExchangeSchedule == null) {
                        elemDayFilterMask = parseDayFilter(seq, j + 1, elementEnd, errorPos);
                    }
                    elemTzHi = j;
                    break;
                }
            }

            // Time-based range: produce single interval from start to end
            int outSizeBeforeInterval = out.size();
            encodeInterval(startTimestamp, endTimestamp, IntervalOperation.INTERSECT, out);
            // convert from 4-long format to 2-long format
            applyLastEncodedInterval(timestampDriver, out);

            // The day filter of the element replaces that of the list, and a tick calendar of the
            // element replaces both, as for a day of a range of days. The day filter applies before
            // the timezone (local time), by the day the interval starts on.
            final int activeDayFilterMask = elemDayFilterMask != 0 ? elemDayFilterMask : dayFilterMask;
            if (activeDayFilterMask != 0 && elemExchangeSchedule == null) {
                applyDayFilter(timestampDriver, out, outSizeBeforeInterval, activeDayFilterMask, true);
            }

            // Resolve active timezone: element-level takes precedence over global
            // This mirrors the timezone resolution in the day-based path below
            int activeTzLo = -1;
            int activeTzHi = -1;

            int elemTzMarker = findTimezoneMarker(seq, rangeEnd, elemTzHi);
            if (elemTzMarker >= 0) {
                // Element-level timezone (inside the range element)
                activeTzLo = elemTzMarker + 1;
                activeTzHi = elemTzHi;
            } else if (globalTzMarker >= 0) {
                // Fall back to global timezone (outside brackets)
                activeTzLo = globalTzLo;
                activeTzHi = globalTzHi;
            }

            // Apply timezone AFTER day filter (converts local to UTC)
            if (activeTzLo >= 0) {
                applyTimezoneToIntervals(
                        timestampDriver,
                        configuration,
                        out,
                        outSizeBeforeInterval,
                        seq,
                        activeTzLo,
                        activeTzHi,
                        errorPos,
                        elemTzMarker < 0 ? globalTzCache : null
                );
            }

            // The tick calendar of the element after the timezone (UTC trading hours), then the
            // duration of the list, which the range otherwise ignores, as for a day of a range of days
            int flags = (elemTzMarker < 0 && globalTzMarker >= 0 ? RANGE_GLOBAL_TZ_USED : 0) | RANGE_SUFFIX_DURATION_USED;
            if (elemExchangeSchedule != null) {
                applyExchangeFilterAndDuration(
                        timestampDriver, configuration, elemExchangeSchedule, out, outSizeBeforeInterval, outSizeBeforeInterval, seq,
                        durationSemicolon >= 0 ? durationSemicolon + 1 : -1, lim, errorPos, false, mergeRange,
                        mergeRange.circuitBreaker, calendarDurationSuffix
                );
                if (durationSemicolon >= 0) {
                    if (out.size() > outSizeBeforeInterval) {
                        flags |= RANGE_CALENDAR_DURATION_APPLIED;
                    } else if (findDurationSemicolon(seq, durationSemicolon + 1, lim) >= 0) {
                        flags |= RANGE_CALENDAR_DURATION_UNAPPLIED;
                    }
                }
            }
            if (suffixTimeHandled) {
                flags |= RANGE_SUFFIX_TIME_USED;
            }
            return flags;
        }

        // Day-based range: iterate from start to end by days. When one endpoint is a point in time,
        // clip the intervals of each day to it.
        if (!isStartDay) {
            startDay = DateExpressionEvaluator.safeStartOfDay(timestampDriver, startTimestamp, 0);
            if (!DateExpressionEvaluator.isFullDayInRange(timestampDriver, startDay)) {
                throw DateExpressionEvaluator.fullDayRangeException(errorPos, timestampDriver);
            }
        }
        if (!isEndDay) {
            endDay = DateExpressionEvaluator.safeStartOfDay(timestampDriver, endTimestamp, 0);
            if (!DateExpressionEvaluator.isFullDayInRange(timestampDriver, endDay)) {
                throw DateExpressionEvaluator.fullDayRangeException(errorPos, timestampDriver);
            }
        }
        final boolean isClipped = !isStartDay || !isEndDay;
        final long clipLo = isStartDay ? Long.MIN_VALUE : startTimestamp;
        final long clipHi = isEndDay ? Long.MAX_VALUE : endTimestamp;
        startTimestamp = startDay;
        endTimestamp = endDay;

        // Determine if business day range (end expression ends with "bd")
        boolean isBusinessDayRange = isBusinessDayExpression(seq, endExprHi);

        // Extract suffix after range expression (timezone/day filter)
        int suffixAfterRangeLo = -1;
        int suffixAfterRangeHi = -1;
        if (rangeEnd < elementEnd) {
            suffixAfterRangeLo = rangeEnd;
            suffixAfterRangeHi = elementEnd;
        }

        // Iterate from start to end, generating dates
        StringSink dateVarSink = tlDateVarSink.get();
        long currentTimestamp = startTimestamp;
        long previousTimestamp = currentTimestamp - 1; // For infinite loop protection
        boolean hasDay = false;
        boolean hasActiveElementCalendar = false;
        boolean hasAppliedCalendarDuration = false;
        boolean hasUnappliedCalendarDuration = false;
        boolean elemTzValidated = false;
        boolean rangeGlobalTzUsed = false;
        final int mergeThreshold = incrementalMergeThreshold(configuration);
        final long intervalLimit = effectiveIntervalLimit(configuration, checks);
        final boolean isLimitChecked = intervalLimit >= 0;
        final long calendarFlushLimit = isLimitChecked ? intervalLimit : configuration.getSqlIntervalMaxIntervalsAfterMerge();
        // below the threshold, the days only append their intervals
        final long mergeThresholdSize = outSizeBeforeExpansion + 2L * mergeThreshold;
        int coalesceIdx = -1;
        boolean hasDeferredMerge = false;
        boolean hasDeferredFlush = false;

        final boolean isRangeSuffixRevisited = listSuffixBracketCache != null || startTimestamp < endTimestamp;
        ObjectStackPool<BracketExpansionCache> rangeSuffixBracketCaches = null;
        BracketExpansionCache rangeSuffixBracketCache = null;

        mergeRange.lastKnownIntervalLimit = intervalLimit;
        try {
            while (currentTimestamp <= endTimestamp) {
                // Safety check: addDays always advances the timestamp, so this should never trigger
                assert currentTimestamp > previousTimestamp : "Date range iteration not advancing";
                previousTimestamp = currentTimestamp;

                int dow = timestampDriver.getDayOfWeek(currentTimestamp);

                // For business day ranges, skip weekends
                if (isBusinessDayRange && (dow == SATURDAY || dow == SUNDAY)) {
                    mergeRange.checkWorkUnit(errorPos);
                    currentTimestamp = timestampDriver.addDays(currentTimestamp, 1);
                    continue;
                }
                hasDay = true;

                // Format the date
                dateVarSink.clear();
                appendDate(timestampDriver, currentTimestamp, dateVarSink);
                final int datePrefixLen = dateVarSink.length();

                // Append suffix from original element (timezone/day filter after range)
                if (suffixAfterRangeLo >= 0) {
                    dateVarSink.put(seq, suffixAfterRangeLo, suffixAfterRangeHi);
                }

                // Now process this date like a single element
                // This is similar to the single date variable processing in expandDateList
                int resolvedElementStart = 0;
                int resolvedElementEnd = dateVarSink.length();

                // Check for per-element day filter
                int elemDayFilterMarker = -1;
                for (int j = resolvedElementStart; j < resolvedElementEnd; j++) {
                    if (dateVarSink.charAt(j) == '#') {
                        elemDayFilterMarker = j;
                        break;
                    }
                }

                int elemDayFilterMask = 0;
                LongList elemExchangeSchedule = null;
                int effectiveElementEndForTz = resolvedElementEnd;
                if (elemDayFilterMarker >= 0) {
                    // First try to look up as tick calendar
                    elemExchangeSchedule = getExchangeSchedule(configuration, dateVarSink, elemDayFilterMarker + 1, resolvedElementEnd);
                    if (elemExchangeSchedule == null) {
                        // Not an tick calendar, parse as day filter
                        elemDayFilterMask = parseDayFilter(dateVarSink, elemDayFilterMarker + 1, resolvedElementEnd, errorPos);
                    }
                    effectiveElementEndForTz = elemDayFilterMarker;
                }
                // Check for per-element timezone (search only up to '#' marker, matching expandDateList)
                int elemTzMarker = findTimezoneMarker(dateVarSink, resolvedElementStart, effectiveElementEndForTz);
                int effectiveElementEnd = effectiveElementEndForTz;

                int activeTzLo = -1;
                int activeTzHi = -1;
                CharSequence activeTzSeq = seq;

                if (elemTzMarker >= 0) {
                    activeTzLo = elemTzMarker + 1;
                    activeTzHi = effectiveElementEndForTz;
                    effectiveElementEnd = elemTzMarker;
                    activeTzSeq = dateVarSink;
                } else if (globalTzMarker >= 0) {
                    activeTzLo = globalTzLo;
                    activeTzHi = globalTzHi;
                }

                int activeDayFilterMask = elemDayFilterMask != 0 ? elemDayFilterMask : dayFilterMask;
                LongList activeExchangeSchedule = elemExchangeSchedule;
                hasActiveElementCalendar |= activeExchangeSchedule != null;
                // the days keep their own extent only under the tick calendar of the list, whose '#'
                // the parser strips, so the element has no tick calendar of its own
                assert !isDurationAfterCalendar || activeExchangeSchedule == null;
                // Note: per-element day filter would always be 0 since '#' is stripped at top level
                int outSizeBeforeElement = out.size();
                final int mergedEndBeforeDay = mergeRange.mergedLim;

                final ParsedIntervalSuffix activeSuffix = activeExchangeSchedule == null ? listSuffix : null;
                final boolean elemHasBrackets = effectiveElementEnd > datePrefixLen
                        && Chars.indexOf(dateVarSink, datePrefixLen, effectiveElementEnd, '[') >= 0;
                final boolean canShareSuffixBrackets = suffixHasBrackets && !elemHasBrackets;

                final int dateLim;
                final boolean hasBrackets;
                final boolean hasMultipleBrackets;
                boolean hasOwnMergeRange = false;
                boolean hadTimeListBracket = false;
                if (canShareSuffixBrackets) {
                    dateLim = 0;
                    hasBrackets = true;
                    hasMultipleBrackets = suffixHasMultipleBrackets;
                } else {
                    // Build the date+time string without copying the global duration suffix;
                    // all days share listSuffix across the range.
                    sink.clear();
                    sink.put(dateVarSink, resolvedElementStart, effectiveElementEnd);
                    if (suffixStart < suffixHeadEnd) {
                        sink.put(seq, suffixStart, suffixHeadEnd);
                    }
                    dateLim = sink.length();
                    if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                        assert findDurationSemicolonOutsideBrackets(sink, 0, dateLim) < 0;
                    }

                    // Check for brackets in the date+time prefix
                    boolean foundBrackets = false;
                    boolean foundMultipleBrackets = false;
                    for (int j = 0; j < dateLim; j++) {
                        if (sink.charAt(j) == '[') {
                            if (foundBrackets) {
                                foundMultipleBrackets = true;
                                break;
                            }
                            foundBrackets = true;
                        }
                    }
                    hasBrackets = foundBrackets;
                    hasMultipleBrackets = foundMultipleBrackets;
                }

                // The clip, day filter, timezone and tick calendar steps of this day. The incremental
                // merge of the bracket expansion runs them early on the intervals it is about to merge.
                final ObjectStackPool<PendingSteps> stepsPool = tlPendingSteps.get();
                final PendingSteps daySteps = stepsPool.next();
                try {
                    daySteps.isElement = true;
                    daySteps.startAt(outSizeBeforeElement);
                    daySteps.isClipped = isClipped;
                    daySteps.clipLo = clipLo;
                    daySteps.clipHi = clipHi;
                    daySteps.isDayFiltered = activeDayFilterMask != 0 && activeExchangeSchedule == null;
                    daySteps.dayFilterMask = activeDayFilterMask;
                    // expandMultiDay=false: appendDate always produces full "YYYY-MM-DD" dates
                    daySteps.isMultiDayIgnored = true;
                    daySteps.tzSeq = activeTzSeq;
                    daySteps.tzLo = activeTzLo;
                    daySteps.tzHi = activeTzHi;
                    if (activeTzLo >= 0) {
                        (elemTzMarker >= 0 ? mergeRange : globalTzCache).attachCachedOrOwnedTz(daySteps);
                    }
                    daySteps.exchangeSchedule = activeExchangeSchedule;
                    daySteps.durationSeq = seq;
                    daySteps.durationLo = durationSemicolon >= 0 ? durationSemicolon + 1 : -1;
                    daySteps.durationLim = lim;
                    daySteps.calendarDurationSuffix = activeExchangeSchedule != null && durationSemicolon >= 0
                            ? calendarDurationSuffix
                            : null;
                    daySteps.isDurationAfterCalendar = isDurationAfterCalendar;

                    if (hasBrackets) {
                        // The time zone and tick calendar of this day convert or filter its intervals
                        // only, so a day with either merges its intervals in a range of its own, whose
                        // count the cap bounds. Any other day adds its intervals to the merge range of the
                        // list. The day filter is always date-precise. Under a list-level tick calendar,
                        // isolate each day's bracket expansion so mid-day merges never mix raw slots with
                        // a calendar-filtered prefix.
                        hasOwnMergeRange = activeTzLo >= 0
                                || activeExchangeSchedule != null
                                || mergeRange.listExchangeSchedule != null;
                        final int listMergedLim = mergeRange.mergedLim;
                        final int listMergeWorkDebt = mergeRange.mergeWorkDebt;
                        final int listOverCapMergeDebt = mergeRange.overCapMergeDebt;
                        if (hasOwnMergeRange) {
                            mergeRange.openMergeRange(outSizeBeforeElement);
                        } else {
                            assert mergeRange.rangeMaxIntervals == -1L && !mergeRange.isInRangeTimeListSlot;
                            mergeRange.rangeMaxIntervals = isLimitChecked ? intervalLimit : Long.MAX_VALUE;
                        }
                        final ObjectStackPool<StringSink> sinks = tlExpansionSinks.get();
                        final StringSink expansionSink = sinks.next();
                        try {
                            final CharSequence bracketSeq;
                            final int bracketLo;
                            final int bracketLim;
                            final BracketExpansionCache dayBracketCache;
                            final boolean isDayBracketRevisited;
                            if (canShareSuffixBrackets) {
                                expansionSink.put(dateVarSink, resolvedElementStart, effectiveElementEnd);
                                bracketSeq = seq;
                                bracketLo = suffixStart;
                                bracketLim = suffixHeadEnd;
                                if (isRangeSuffixRevisited && listSuffixBracketCache == null && rangeSuffixBracketCache == null) {
                                    rangeSuffixBracketCaches = tlBracketCaches.get();
                                    rangeSuffixBracketCache = rangeSuffixBracketCaches.next();
                                }
                                dayBracketCache = listSuffixBracketCache != null ? listSuffixBracketCache : rangeSuffixBracketCache;
                                isDayBracketRevisited = isRangeSuffixRevisited;
                            } else {
                                bracketSeq = sink;
                                bracketLo = 0;
                                bracketLim = dateLim;
                                dayBracketCache = null;
                                isDayBracketRevisited = false;
                            }
                            hadTimeListBracket = expandBracketsRecursive(
                                    timestampDriver,
                                    configuration,
                                    checks,
                                    bracketSeq,
                                    bracketLo,
                                    bracketLim,
                                    activeSuffix,
                                    errorPos,
                                    out,
                                    expansionSink,
                                    0,
                                    true,
                                    false,
                                    mergeRange,
                                    daySteps,
                                    activeTzSeq,
                                    activeTzLo,
                                    activeTzHi,
                                    dayBracketCache,
                                    isDayBracketRevisited
                            );
                        } finally {
                            sinks.release(expansionSink);
                            if (hasOwnMergeRange) {
                                mergeRange.restoreMergeRange(outSizeBeforeExpansion, listMergedLim, listMergeWorkDebt, listOverCapMergeDebt);
                            } else {
                                mergeRange.rangeMaxIntervals = -1;
                            }
                        }
                    } else {
                        parseExpandedInterval(timestampDriver, configuration, checks, sink, 0, dateLim, errorPos, out,
                                isDurationAfterCalendar, daySteps.isDayFiltered, mergeRange, daySteps, "Date range expansion", activeSuffix);
                    }
                    // Time list brackets have run the clip, day filter and timezone of the day on their
                    // slots, and marked the day so that its steps skip them
                    assert daySteps.hasTimeList == hadTimeListBracket;

                    applyPendingSteps(
                            timestampDriver,
                            configuration,
                            checks,
                            out,
                            daySteps,
                            mergeRange,
                            intervalLimit,
                            false,
                            errorPos,
                            "Date range expansion"
                    );
                    if (activeExchangeSchedule != null && durationSemicolon >= 0) {
                        if (out.size() > outSizeBeforeElement) {
                            hasAppliedCalendarDuration = true;
                        } else {
                            hasUnappliedCalendarDuration = true;
                        }
                    }
                    if (elemTzMarker >= 0) {
                        if (!daySteps.isTzUsed && !elemTzValidated) {
                            // Validate the range element's shadowed timezone once across all days.
                            applyTimezoneToIntervals(timestampDriver, configuration, out, out.size(), daySteps.tzSeq, daySteps.tzLo, daySteps.tzHi, errorPos);
                            elemTzValidated = true;
                        }
                    } else if (globalTzMarker >= 0) {
                        rangeGlobalTzUsed |= daySteps.isTzUsed;
                    }
                } finally {
                    stepsPool.release(daySteps);
                }

                // Incremental merge: batch newly appended intervals with the same adaptive schedule as
                // CompiledTickExpression.emitRange() and union only the appended tail via
                // unionAppendedIntervals(). Days that emit no intervals leave out.size() == mergedEnd
                // and skip merging, while any day where merged + new intervals could exceed the cap
                // still merges and fails on the exact same day. Defer merging across days only when
                // the day cannot touch the enclosing mergeRange mid-day, so deferred unmerged intervals
                // never alter when nested bracket merges run or fail.
                assert mergeRange.mergeBase == outSizeBeforeExpansion;
                final int mergedEnd = mergeRange.mergedLim;
                final boolean hasListCalendar = mergeRange.listExchangeSchedule != null;
                assert !hasOwnMergeRange || mergedEnd == mergedEndBeforeDay;
                final boolean isMidDayMerge = mergedEnd != mergedEndBeforeDay;
                if (isMidDayMerge) {
                    hasDeferredMerge = false;
                    hasDeferredFlush = false;
                    coalesceIdx = -1;
                }
                final boolean isDeferMergeAllowed = !isMidDayMerge
                        && (!hasBrackets || hasOwnMergeRange || (hadTimeListBracket && !hasMultipleBrackets));
                assert !isDeferMergeAllowed || mergedEnd == mergedEndBeforeDay;
                boolean isMergeDeferred = false;
                if (hasDeferredMerge) {
                    assert isDeferMergeAllowed && !mergeRange.hasCalendarMergedPrefix;
                    if (out.size() == outSizeBeforeElement) {
                        isMergeDeferred = true;
                    } else if (out.size() - outSizeBeforeElement == 2
                            && joinsInterval(out, mergedEnd, outSizeBeforeElement)) {
                        out.setQuick(mergedEnd + 1, Math.max(out.getQuick(mergedEnd + 1), out.getQuick(outSizeBeforeElement + 1)));
                        out.setPos(outSizeBeforeElement);
                        isMergeDeferred = true;
                    } else {
                        hasDeferredMerge = false;
                    }
                }
                if (!isMergeDeferred && out.size() > mergedEnd && out.size() >= mergeThresholdSize) {
                    final long mergeSize = nextRangeMergeSize(
                            outSizeBeforeExpansion,
                            mergedEnd,
                            mergeThreshold,
                            intervalLimit,
                            !mergeRange.hasCalendarMergedPrefix && isLimitChecked
                    );
                    if (out.size() >= mergeSize) {
                        if (!mergeRange.hasCalendarMergedPrefix
                                && isDeferMergeAllowed
                                && mergedEnd > outSizeBeforeExpansion
                                && outSizeBeforeElement > mergedEnd
                                && outSizeBeforeElement < mergeSize
                                && out.size() - outSizeBeforeElement == 2
                                && joinsInterval(out, outSizeBeforeElement - 2, outSizeBeforeElement)) {
                            out.setQuick(outSizeBeforeElement - 1, Math.max(out.getQuick(outSizeBeforeElement - 1), out.getQuick(outSizeBeforeElement + 1)));
                            out.setPos(outSizeBeforeElement);
                            hasDeferredFlush = true;
                        } else if (!mergeRange.hasCalendarMergedPrefix
                                && mergeSize == mergedEnd + 2
                                && out.size() == mergedEnd + 2
                                && coalesceIdx >= outSizeBeforeExpansion
                                && joinsInterval(out, coalesceIdx, mergedEnd)) {
                            assert isDeferMergeAllowed;
                            hasDeferredMerge = true;
                            hasDeferredFlush = true;
                        } else if (mergeRange.hasCalendarMergedPrefix) {
                            hasDeferredFlush = false;
                            flushListCalendarTail(
                                    timestampDriver,
                                    out,
                                    outSizeBeforeExpansion,
                                    mergeRange,
                                    intervalLimit,
                                    false,
                                    errorPos,
                                    "Date range expansion",
                                    true
                            );
                        } else {
                            hasDeferredFlush = false;
                            final long lastLo = out.getQuick(out.size() - 2);
                            if (out.size() > outSizeBeforeExpansion + 2) {
                                final int mergedCount = unionAppendedIntervals(out, outSizeBeforeExpansion, mergedEnd);
                                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                                    dateVarRangeMergeIntervalCount.addAndGet(mergedCount);
                                }
                            }
                            mergeRange.merged(out);
                            final int intervalCount = (out.size() - outSizeBeforeExpansion) / 2;
                            mergeRange.clampWorkDebt(intervalCount);
                            if (hasListCalendar && intervalCount > calendarFlushLimit) {
                                // Lazy calendar flush: raw range intervals exceeded the interval cap;
                                // intersect the already-unioned prefix with the list tick calendar (and
                                // fold any monotone forward fixed duration) before enforcing the cap.
                                flushListCalendarPrefix(
                                        timestampDriver,
                                        out,
                                        outSizeBeforeExpansion,
                                        mergeRange,
                                        intervalLimit,
                                        errorPos,
                                        "Date range expansion"
                                );
                                coalesceIdx = -1;
                            } else {
                                if (isLimitChecked && intervalCount > intervalLimit) {
                                    throw tooManyIntervalsException(errorPos, "Date range expansion", intervalLimit);
                                }
                                final int newMergedEnd = mergeRange.mergedLim;
                                assert newMergedEnd > outSizeBeforeExpansion;
                                if (isDeferMergeAllowed) {
                                    final long nextMergeSize = nextRangeMergeSize(
                                            outSizeBeforeExpansion,
                                            newMergedEnd,
                                            mergeThreshold,
                                            intervalLimit,
                                            isLimitChecked
                                    );
                                    coalesceIdx = nextMergeSize == newMergedEnd + 2
                                            ? findIntervalIndex(out, outSizeBeforeExpansion, newMergedEnd, lastLo)
                                            : -1;
                                }
                            }
                        }
                    }
                }

                // Move to next day
                currentTimestamp = timestampDriver.addDays(currentTimestamp, 1);
            }
        } finally {
            releaseBracketCache(rangeSuffixBracketCaches, rangeSuffixBracketCache);
        }
        if (hasDeferredFlush) {
            assert !mergeRange.hasCalendarMergedPrefix;
            final int mergedEnd = mergeRange.mergedLim;
            assert out.size() > mergedEnd && out.size() > outSizeBeforeExpansion + 2;
            final int mergedCount = unionAppendedIntervals(out, outSizeBeforeExpansion, mergedEnd);
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                dateVarRangeMergeIntervalCount.addAndGet(mergedCount);
            }
            mergeRange.merged(out);
            mergeRange.clampWorkDebt((out.size() - outSizeBeforeExpansion) / 2);
            assert !isLimitChecked || (out.size() - outSizeBeforeExpansion) / 2 <= intervalLimit;
        } else if (hasDay && mergeRange.hasCalendarMergedPrefix && out.size() > mergeRange.mergedLim) {
            flushListCalendarTail(
                    timestampDriver,
                    out,
                    outSizeBeforeExpansion,
                    mergeRange,
                    intervalLimit,
                    false,
                    errorPos,
                    "Date range expansion",
                    true
            );
        }
        if (hasDay && mergeRange.hasUncheckedDrops) {
            mergeRange.checkDroppedIntervals(configuration, checks, intervalLimit, true, errorPos, "Date range expansion");
        }
        assert !hasDay || !mergeRange.hasUncheckedDrops;
        if (!hasDay) {
            // a range of business days within a weekend adds no day, and still fails on a
            // timezone or day filter of its element that does not parse, as a day of it would
            final boolean hasElementCalendar = validateRangeElementSuffix(
                    timestampDriver, configuration, seq, rangeEnd, elementEnd, false, startTimestamp, errorPos, out, sink
            );
            if (!hasElementCalendar && mergeRange.emptyRangeFallbackDay == Numbers.LONG_NULL) {
                mergeRange.emptyRangeFallbackDay = startTimestamp;
            }
            if (suffixStart < suffixHeadEnd && (timeSuffixDateSink == null || timeSuffixDateSink.isEmpty())) {
                sink.clear();
                appendDate(timestampDriver, startTimestamp, sink);
            }
            return hasElementCalendar
                    ? (RANGE_EMPTY_DAY_RANGE | RANGE_EMPTY_DAY_RANGE_WITH_CALENDAR)
                    : RANGE_EMPTY_DAY_RANGE;
        }
        int flags = rangeGlobalTzUsed ? RANGE_GLOBAL_TZ_USED : 0;
        flags |= RANGE_SUFFIX_TIME_USED | RANGE_DAY_ITERATED;
        if (!hasActiveElementCalendar || hasAppliedCalendarDuration || durationSemicolon < 0) {
            flags |= RANGE_SUFFIX_DURATION_USED;
        }
        if (hasAppliedCalendarDuration) {
            flags |= RANGE_CALENDAR_DURATION_APPLIED;
        } else if (hasUnappliedCalendarDuration) {
            flags |= RANGE_CALENDAR_DURATION_UNAPPLIED;
        }
        if (hasActiveElementCalendar || durationSemicolon < 0 || isDurationAfterCalendar) {
            flags |= RANGE_SUFFIX_TIME_WITHOUT_DURATION;
        }
        if (!hasActiveElementCalendar) {
            flags |= RANGE_SUFFIX_DURATION_APPLIED;
        }
        return flags;
    }

    private static void expandCompiledStaticRepeatChunked(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList tmp,
            int idx,
            PendingSteps elementSteps,
            LongList staticIntervals,
            int maxIntervalsAfterMerge,
            int mergeThreshold,
            MergeRange compileMergeRange,
            int position
    ) throws SqlException {
        assert idx == 0;
        final long lo = decodeIntervalLo(tmp, idx);
        final long hi = decodeIntervalHi(tmp, idx);
        final int period = decodePeriod(tmp, idx);
        final char periodType = decodePeriodType(tmp, idx);
        final int count = decodePeriodCount(tmp, idx);
        assert periodType != PeriodType.NONE && count > mergeThreshold;

        final boolean isLocalDeferred = elementSteps.isLocalDeferred();
        final long maxDropped = DROPPED_INTERVAL_LIMIT_MULTIPLIER * maxIntervalsAfterMerge;
        long deferredDroppedIntervals = 0;
        int nextStep = 0;
        while (nextStep < count) {
            tmp.clear();
            elementSteps.startAt(0);
            final int currentStatic = staticIntervals.size() / 2;
            final int batchSize = Math.max(mergeThreshold, Math.min(maxIntervalsAfterMerge, currentStatic));
            nextStep = appendRepeatChunk(timestampDriver, tmp, lo, hi, period, periodType, count, nextStep, batchSize);
            final int beforeSteps = tmp.size() / 2;
            applyPendingSteps(
                    timestampDriver,
                    configuration,
                    TICK_CHECK_ALL,
                    tmp,
                    elementSteps,
                    isLocalDeferred ? null : compileMergeRange,
                    isLocalDeferred ? LIMIT_UNREAD : maxIntervalsAfterMerge,
                    false,
                    position,
                    "Bracket expansion"
            );
            if (isLocalDeferred) {
                deferredDroppedIntervals += Math.max(0, beforeSteps - tmp.size() / 2);
                if (deferredDroppedIntervals > maxDropped) {
                    throw tooManyIntervalsException(position, "Bracket expansion", maxIntervalsAfterMerge);
                }
            }
            for (int k = 0, n = tmp.size(); k < n; k += 2) {
                staticIntervals.add(tmp.getQuick(k), tmp.getQuick(k + 1));
            }
            if (checkStaticIntervalCount(staticIntervals, mergeThreshold, maxIntervalsAfterMerge, true, compileMergeRange)) {
                throw tooManyIntervalsException(position, "Bracket expansion", maxIntervalsAfterMerge);
            }
        }
        tmp.clear();
    }

    /**
     * Expands an imprecise date (month level) accumulated in the sink during
     * bracket expansion into individual days, appending the time+duration suffix
     * from {@code seq[suffixPos..fullLim]} to each.
     * {@link #expandBracketsRecursive} calls this method when the expanded text
     * has month-level precision and the remaining suffix starts with a time
     * override.
     *
     * @param isDurationAfterCalendar whether each day keeps its own extent with the duration of the
     *                                list, see {@link PendingSteps#isDurationAfterCalendar}
     * @return true if expansion succeeded, false if the date format is not
     * recognized (caller falls back to normal parsing)
     */
    private static boolean expandImpreciseDateInBracket(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int suffixPos,
            int dateLim,
            @Nullable ParsedIntervalSuffix parsedSuffix,
            int errorPos,
            LongList out,
            StringSink sink,
            boolean isDurationAfterCalendar,
            boolean isDayFiltered,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps
    ) throws SqlException {
        long packed = parseMonthLevelDate(sink, 0, sink.length());
        if (packed < 0) {
            return false; // Not a recognized month-level date
        }
        int year = (int) (packed >> 16);
        int month = (int) ((packed >> 8) & 0xFF);
        int lastDay = (int) (packed & 0xFF);

        // Iterate each day in the month, building YYYY-MM-DD + time suffix and applying parsedSuffix
        for (int d = 1; d <= lastDay; d++) {
            sink.clear(0);
            appendPaddedInt(sink, year, 4);
            sink.put('-');
            appendPaddedInt(sink, month, 2);
            sink.put('-');
            appendPaddedInt(sink, d, 2);
            sink.put(seq, suffixPos, dateLim);
            parseExpandedInterval(timestampDriver, configuration, checks, sink, errorPos, out,
                    isDurationAfterCalendar, isDayFiltered, mergeRange, pendingSteps, "Bracket expansion", parsedSuffix);
        }
        return true;
    }

    private static void expandIntervalRepeatChunked(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList out,
            int idx,
            long intervalLimit,
            PendingSteps pendingSteps,
            MergeRange mergeRange,
            int errorPos,
            String expansion
    ) throws SqlException {
        final long lo = decodeIntervalLo(out, idx);
        final long hi = decodeIntervalHi(out, idx);
        final int period = decodePeriod(out, idx);
        final char periodType = decodePeriodType(out, idx);
        final int count = decodePeriodCount(out, idx);
        final int mergeThreshold = incrementalMergeThreshold(configuration);
        assert periodType != PeriodType.NONE && count > mergeThreshold;
        out.setPos(idx);

        final boolean hasOwnScope = mergeRange.ownMergeRangeDepth == 0
                && (pendingSteps.isLocalDeferred() || pendingSteps.exchangeSchedule != null);
        final int savedMergeBase = mergeRange.mergeBase;
        final int savedMergedLim = mergeRange.mergedLim;
        final int savedMergeWorkDebt = mergeRange.mergeWorkDebt;
        final int savedOverCapMergeDebt = mergeRange.overCapMergeDebt;
        final long savedRangeMaxIntervals = mergeRange.rangeMaxIntervals;
        final boolean savedInRangeTimeListSlot = mergeRange.isInRangeTimeListSlot;
        if (hasOwnScope) {
            mergeRange.openMergeRange(idx);
        }
        try {
            int nextStep = 0;
            while (nextStep < count) {
                final int currentMerged = (mergeRange.mergedLim - mergeRange.mergeBase) / 2;
                final int maxBatch = (int) Math.min(intervalLimit, Integer.MAX_VALUE);
                final int batchSize = Math.max(mergeThreshold, Math.min(maxBatch, currentMerged));
                nextStep = appendRepeatChunk(timestampDriver, out, lo, hi, period, periodType, count, nextStep, batchSize);
                if (nextStep < count) {
                    mergeIncrementally(timestampDriver, configuration, checks, out, pendingSteps, mergeRange, errorPos, expansion);
                }
            }
        } finally {
            if (hasOwnScope) {
                mergeRange.restoreMergeRange(
                        savedMergeBase,
                        savedMergedLim,
                        savedMergeWorkDebt,
                        savedOverCapMergeDebt,
                        savedRangeMaxIntervals,
                        savedInRangeTimeListSlot
                );
            }
        }
    }

    /**
     * Expands an imprecise date prefix (month level) to individual days,
     * calling {@link #expandTimeListBracket} for each day. The sink contains
     * a prefix like {@code "2024-01T"} where the part before {@code T} is
     * imprecise. This method replaces it with {@code "2024-01-01T"},
     * {@code "2024-01-02T"}, etc., invoking the time list expansion for each.
     */
    private static void expandImpreciseDateWithTimeListBracket(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int pos,
            int bracketStart,
            int bracketEnd,
            int dateLim,
            boolean hasSuffixBrackets,
            @Nullable ParsedIntervalSuffix parsedSuffix,
            int errorPos,
            LongList out,
            StringSink sink,
            int startLen,
            int afterPrefixLen,
            int depth,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps,
            CharSequence globalTzSeq,
            int globalTzLo,
            int globalTzHi,
            @Nullable BracketExpansionCache bracketCache,
            @Nullable BracketLevel level
    ) throws SqlException {
        // Parse the imprecise date from sink[0..afterPrefixLen-1] (before 'T')
        int dateEnd = afterPrefixLen - 1; // Position of 'T'
        long packed = parseMonthLevelDate(sink, 0, dateEnd);
        if (packed < 0) {
            // Not a recognized month-level date — fall back to normal expansion
            expandTimeListBracket(timestampDriver, configuration, checks, seq,
                    bracketStart, bracketEnd, dateLim, hasSuffixBrackets, parsedSuffix, errorPos, out,
                    sink, afterPrefixLen, depth, mergeRange, pendingSteps,
                    globalTzSeq, globalTzLo, globalTzHi, bracketCache, level);
            return;
        }
        int year = (int) (packed >> 16);
        int month = (int) ((packed >> 8) & 0xFF);
        int lastDay = (int) (packed & 0xFF);

        final ObjectStackPool<StringSink> sinks = startLen > 0 ? tlExpansionSinks.get() : null;
        final StringSink daySink = sinks != null ? sinks.next() : sink;
        final ObjectStackPool<BracketExpansionCache> ownedCaches = bracketCache == null ? tlBracketCaches.get() : null;
        final BracketExpansionCache activeCache = ownedCaches != null ? ownedCaches.next() : bracketCache;
        try {
            final BracketLevel activeLevel;
            if (level != null) {
                activeLevel = level;
            } else {
                activeLevel = activeCache.level(depth);
                assert activeLevel.pos == -1;
                activeLevel.bracketStart = bracketStart;
                activeLevel.bracketEnd = bracketEnd;
                activeLevel.isTimeList = true;
                activeLevel.hasSuffixBrackets = hasSuffixBrackets;
                activeLevel.hasCheckedSuffixBrackets = true;
                activeLevel.nextScanIdx = bracketStart + 1;
                activeLevel.pos = pos;
            }
            for (int d = 1; d <= lastDay; d++) {
                daySink.clear();
                appendPaddedInt(daySink, year, 4);
                daySink.put('-');
                appendPaddedInt(daySink, month, 2);
                daySink.put('-');
                appendPaddedInt(daySink, d, 2);
                daySink.put('T');
                int newPrefixLen = daySink.length();
                expandTimeListBracket(timestampDriver, configuration, checks, seq,
                        bracketStart, bracketEnd, dateLim, hasSuffixBrackets, parsedSuffix, errorPos, out,
                        daySink, newPrefixLen, depth, mergeRange, pendingSteps,
                        globalTzSeq, globalTzLo, globalTzHi, activeCache, activeLevel);
            }
        } finally {
            releaseBracketCache(ownedCaches, ownedCaches != null ? activeCache : null);
            if (sinks != null) {
                sinks.release(daySink);
            }
        }
    }

    /**
     * Expands a time list bracket where each element is a full time value.
     * Example: [09:00,14:30,16:00] expands to 3 intervals.
     * Supports per-element timezones: [09:00@Asia/Tokyo,08:00@Europe/London]
     * If no per-element timezone, falls back to global timezone if provided.
     * <p>
     * The time list converts each slot to UTC as it expands it, while the enclosing element
     * clips its intervals to a date variable range and filters them by day in local time. So
     * the time list runs the clip and the day filter of the enclosing element on each slot
     * before converting it, and the element runs only its tick calendar on the slots. The day
     * of a slot with its own timezone is the day of its date. Once converted, such a slot is a
     * point in time, so the clip compares it with the range endpoints converted to UTC.
     *
     * @param timestampDriver timestamp driver for parsing
     * @param seq             the full input string
     * @param bracketStart    position of the opening '['
     * @param bracketEnd      position of the closing ']'
     * @param dateLim         end of date/time prefix (before depth-0 ';')
     * @param errorPos        position for error reporting
     * @param out             output list for parsed intervals
     * @param sink            reusable StringSink containing the prefix (e.g., "2024-01-15T")
     * @param sinkPrefixLen   length of prefix to preserve in sink
     * @param mergeRange      the merge range of the enclosing expansion, see {@link MergeRange}
     * @param pendingSteps    steps of the enclosing elements, null if none
     * @param globalTzSeq     original sequence containing timezone (for applying global TZ)
     * @param globalTzLo      start of global timezone in globalTzSeq (-1 if none)
     * @param globalTzHi      end of global timezone in globalTzSeq (-1 if none)
     */
    private static void expandTimeListBracket(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int bracketStart,
            int bracketEnd,
            int dateLim,
            boolean hasSuffixBrackets,
            @Nullable ParsedIntervalSuffix parsedSuffix,
            int errorPos,
            LongList out,
            StringSink sink,
            int sinkPrefixLen,
            int depth,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps,
            CharSequence globalTzSeq,
            int globalTzLo,
            int globalTzHi,
            @Nullable BracketExpansionCache bracketCache,
            @Nullable BracketLevel level
    ) throws SqlException {
        assert level == null || bracketCache != null;
        // The time list runs the clip, day filter and timezone steps of the enclosing element on
        // its slots, so the element must not run them again
        PendingSteps enclosingSteps = null;
        for (PendingSteps steps = pendingSteps; steps != null; steps = steps.parent) {
            if (steps.isElement) {
                steps.hasTimeList = true;
                enclosingSteps = steps;
                break;
            }
        }
        final boolean isClipped = enclosingSteps != null && enclosingSteps.isClipped;
        final boolean isDayFiltered = enclosingSteps != null && enclosingSteps.isDayFiltered;
        final boolean isDurationAfterCalendar = enclosingSteps != null && enclosingSteps.isDurationAfterCalendar;

        final int maxBracketDepth = configuration.getSqlIntervalMaxBracketDepth();
        ObjectStackPool<BracketExpansionCache> ownedBracketCaches = null;
        BracketExpansionCache ownedBracketCache = null;
        BracketExpansionCache activeBracketCache = bracketCache;
        ParsedIntervalSuffix scratchSuffix = null;
        int scanIdx = level != null ? level.nextScanIdx : bracketStart + 1;
        boolean isComplete = level != null && level.isComplete;

        int slotIdx = 0;
        int localBase = out.size();
        int localMergedLim = localBase;
        int localWorkDebt = 0;
        try {
            while (true) {
                final @Nullable TimeListSlot slot;
                final int elemStart;
                final int timeEnd;
                final int semiPos;
                final int timePartEnd;
                final int tzLo;
                final int tzHi;
                final boolean hasMoreSlots;
                if (level != null && slotIdx < level.usedSlots) {
                    slot = level.slots.getQuick(slotIdx);
                    elemStart = slot.elemStart;
                    timeEnd = slot.timeEnd;
                    semiPos = slot.semiPos;
                    timePartEnd = slot.timePartEnd;
                    tzLo = slot.tzLo;
                    tzHi = slot.tzHi;
                    hasMoreSlots = true;
                    assert depth < maxBracketDepth;
                } else if (isComplete) {
                    break;
                } else {
                    int i = scanIdx;
                    // Skip leading whitespace
                    final int wsStart = i;
                    while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                        if (((i - wsStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > wsStart) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        i++;
                    }
                    if (i >= bracketEnd) {
                        scanIdx = i;
                        isComplete = true;
                        if (level != null) {
                            level.nextScanIdx = i;
                            level.isComplete = true;
                        }
                        break;
                    }

                    // Find element end (comma or bracket end)
                    elemStart = i;
                    while (i < bracketEnd && seq.charAt(i) != ',') {
                        if (((i - elemStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > elemStart) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        i++;
                    }
                    int elemEnd = i;
                    hasMoreSlots = i < bracketEnd;
                    final int nextIdx = hasMoreSlots ? i + 1 : bracketEnd;

                    // Trim trailing whitespace from element
                    final int trimBase = elemEnd;
                    while (elemEnd > elemStart && Chars.isAsciiWhitespace(seq.charAt(elemEnd - 1))) {
                        if (((trimBase - elemEnd) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && elemEnd < trimBase) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        elemEnd--;
                    }

                    if (elemStart >= elemEnd) {
                        throw SqlException.$(errorPos, "Empty element in time list");
                    }

                    // Single pass over the slot: reject nested '[', locate first '@', and locate first ';' before '@'
                    int tzMarker = -1;
                    int foundSemiPos = -1;
                    for (int j = elemStart; j < elemEnd; j++) {
                        if (((j - elemStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && j > elemStart) {
                            mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                        final char c = seq.charAt(j);
                        if (c == '[') {
                            throw SqlException.$(errorPos, "Nested brackets not supported in time list. Use separate expansions: T[09:00,09:30] instead of T[09:[00,30]]");
                        }
                        if (c == '@' && tzMarker < 0) {
                            tzMarker = j;
                        } else if (c == ';' && tzMarker < 0 && foundSemiPos < 0) {
                            foundSemiPos = j;
                        }
                    }

                    // Count this time-list bracket toward the bracket-depth budget so chained time lists
                    // (including leaf time lists without suffix brackets) cannot bypass maxBracketDepth.
                    if (depth >= maxBracketDepth) {
                        throw SqlException.$(errorPos, "Too many bracket groups (max ").put(maxBracketDepth).put(')');
                    }

                    timeEnd = tzMarker >= 0 ? tzMarker : elemEnd;
                    semiPos = foundSemiPos;
                    timePartEnd = semiPos >= 0 ? semiPos : timeEnd;
                    tzLo = tzMarker >= 0 ? tzMarker + 1 : -1;
                    tzHi = tzMarker >= 0 ? elemEnd : -1;
                    if (level != null) {
                        slot = level.slot(slotIdx);
                        slot.elemStart = elemStart;
                        slot.timeEnd = timeEnd;
                        slot.semiPos = semiPos;
                        slot.timePartEnd = timePartEnd;
                        slot.tzLo = tzLo;
                        slot.tzHi = tzHi;
                        level.nextScanIdx = nextIdx;
                        if (nextIdx >= bracketEnd) {
                            level.isComplete = true;
                        }
                    } else {
                        slot = null;
                    }
                    scanIdx = nextIdx;
                    if (nextIdx >= bracketEnd) {
                        isComplete = true;
                    }
                }

                final boolean hasElemSemicolon = semiPos >= 0;
                // Brackets never expand after a ';' (consistent with depth-0 ';'): an in-slot ';'
                // starts the duration suffix, so any trailing text after ']' belongs to that suffix.
                final boolean expandSuffixBrackets = hasSuffixBrackets && !hasElemSemicolon;

                // Remember output size and leaf count before parsing this element
                final int outSizeBeforeElement = out.size();
                final int leafCountBeforeSlot = mergeRange.leafCount;

                final ParsedIntervalSuffix effectiveSuffix;
                final int dateEnd;
                boolean clearSlotSuffixSeqAfterParse = false;
                if (!hasElemSemicolon) {
                    // Build date+time without copying trailing ';...' or suffix brackets
                    sink.put(seq, elemStart, timePartEnd);
                    if (!expandSuffixBrackets) {
                        sink.put(seq, bracketEnd + 1, dateLim);
                    }
                    dateEnd = sink.length();
                    effectiveSuffix = parsedSuffix;
                } else if (bracketEnd + 1 == dateLim) {
                    assert !isDurationAfterCalendar;
                    if (parsedSuffix == null) {
                        // Pure in-slot ';duration' / ';duration;period;count': wrap seq directly with zero copy
                        sink.put(seq, elemStart, semiPos);
                        if (slot != null) {
                            final ParsedIntervalSuffix slotSuffix = slot.ensureSlotSuffix();
                            if (!slotSuffix.isParsed) {
                                slotSuffix.of(seq, semiPos, timeEnd);
                            }
                            effectiveSuffix = slotSuffix;
                        } else {
                            if (scratchSuffix == null) {
                                scratchSuffix = tlParsedSuffixes.get().next();
                            }
                            effectiveSuffix = scratchSuffix.of(seq, semiPos, timeEnd).discardVariableParts();
                        }
                    } else {
                        // Split tail: slot holds ';duration' or ';duration;period', trailing holds ';period;count' or ';count'
                        final int slotSemiCount;
                        boolean isRawSplitFallback;
                        ParsedIntervalSuffix splitSuffix = null;
                        if (slot != null && slot.hasSplitChecked) {
                            slotSemiCount = slot.slotSemiCount;
                            isRawSplitFallback = slot.isRawSplitFallback;
                            splitSuffix = slot.slotSuffix;
                        } else {
                            parsedSuffix.ensureTailParsed(mergeRange.circuitBreaker);
                            int semi2 = -1;
                            int semiCount = 1;
                            for (int j = semiPos + 1; j < timeEnd; j++) {
                                if (((j - semiPos) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                                    mergeRange.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                                }
                                if (seq.charAt(j) == ';') {
                                    semiCount++;
                                    if (semiCount == 2) {
                                        semi2 = j;
                                    } else {
                                        assert semiCount == 3;
                                        break;
                                    }
                                }
                            }
                            slotSemiCount = semiCount;
                            isRawSplitFallback = true;
                            if (slotSemiCount == 1 && parsedSuffix.tailKind == ParsedIntervalSuffix.TAIL_PERIOD_COUNT) {
                                if (slot != null) {
                                    splitSuffix = slot.ensureSlotSuffix().ofSplitRepeat(
                                            seq, semiPos, timeEnd,
                                            parsedSuffix.tailPeriod, parsedSuffix.tailPeriodType, parsedSuffix.tailCount
                                    );
                                } else {
                                    if (scratchSuffix == null) {
                                        scratchSuffix = tlParsedSuffixes.get().next();
                                    }
                                    splitSuffix = scratchSuffix.ofSplitRepeat(
                                            seq, semiPos, timeEnd,
                                            parsedSuffix.tailPeriod, parsedSuffix.tailPeriodType, parsedSuffix.tailCount
                                    ).discardVariableParts();
                                }
                                isRawSplitFallback = false;
                            } else if (slotSemiCount == 2
                                    && parsedSuffix.tailKind == ParsedIntervalSuffix.TAIL_COUNT
                                    && timeEnd - 1 > semi2 + 1) {
                                final char pt = seq.charAt(timeEnd - 1);
                                if (isRepeatPeriodType(pt)) {
                                    try {
                                        final int p = Numbers.parseInt(seq, semi2 + 1, timeEnd - 1);
                                        if (slot != null) {
                                            splitSuffix = slot.ensureSlotSuffix().ofSplitRepeat(
                                                    seq, semiPos, semi2,
                                                    p, pt, parsedSuffix.tailCount
                                            );
                                        } else {
                                            if (scratchSuffix == null) {
                                                scratchSuffix = tlParsedSuffixes.get().next();
                                            }
                                            splitSuffix = scratchSuffix.ofSplitRepeat(
                                                    seq, semiPos, semi2,
                                                    p, pt, parsedSuffix.tailCount
                                            ).discardVariableParts();
                                        }
                                        isRawSplitFallback = false;
                                    } catch (NumericException ignore) {
                                        // Keep raw fallback so parseIntervalSuffix produces the exact original error.
                                    }
                                }
                            }
                            if (slot != null) {
                                slot.slotSemiCount = slotSemiCount;
                                slot.isRawSplitFallback = isRawSplitFallback;
                                slot.hasSplitChecked = true;
                            }
                        }
                        if (!isRawSplitFallback) {
                            sink.put(seq, elemStart, semiPos);
                            effectiveSuffix = splitSuffix;
                        } else {
                            sink.put(seq, elemStart, timeEnd);
                            parsedSuffix.appendSplitTailTo(sink, slotSemiCount, mergeRange.circuitBreaker);
                            effectiveSuffix = null;
                        }
                    }
                    dateEnd = sink.length();
                } else {
                    assert !isDurationAfterCalendar;
                    // Non-empty text after ']' following an in-slot ';' (e.g. T[09:00;1d1d...]1d or
                    // invalid T[09:00;1d][1..1]d): combine once on leaf 1 and fold. Append directly
                    // into sink after dateEnd when within MAX_RETAINED_SCRATCH_CAPACITY so per-row
                    // evaluation avoids heap allocation without pinning oversized scratch buffers.
                    sink.put(seq, elemStart, semiPos);
                    dateEnd = sink.length();
                    if (slot != null && slot.slotSuffix != null && slot.slotSuffix.isParsed) {
                        effectiveSuffix = slot.slotSuffix;
                    } else {
                        final int splitBaseLen = (timeEnd - semiPos) + (dateLim - (bracketEnd + 1));
                        int splitTailLen = 0;
                        if (parsedSuffix != null) {
                            parsedSuffix.ensureTailParsed(mergeRange.circuitBreaker);
                            splitTailLen = parsedSuffix.tailKind == ParsedIntervalSuffix.TAIL_RAW
                                    ? parsedSuffix.lim - parsedSuffix.semicolonPos
                                    : 24;
                        }
                        final StringSink combinedSink;
                        final int combinedStart;
                        if ((long) dateEnd + splitBaseLen + splitTailLen <= MAX_RETAINED_SCRATCH_CAPACITY) {
                            combinedSink = sink;
                            combinedStart = dateEnd;
                        } else {
                            combinedSink = new StringSink();
                            combinedStart = 0;
                        }
                        combinedSink.put(seq, semiPos, timeEnd);
                        combinedSink.put(seq, bracketEnd + 1, dateLim);
                        if (parsedSuffix != null) {
                            parsedSuffix.appendSplitTailTo(
                                    combinedSink,
                                    countSemicolonsOutsideBrackets(combinedSink, combinedStart, combinedSink.length()),
                                    mergeRange.circuitBreaker
                            );
                        }
                        if (slot != null) {
                            effectiveSuffix = slot.ensureSlotSuffix().of(combinedSink, combinedStart, combinedSink.length());
                        } else {
                            if (scratchSuffix == null) {
                                scratchSuffix = tlParsedSuffixes.get().next();
                            }
                            effectiveSuffix = scratchSuffix.of(combinedSink, combinedStart, combinedSink.length()).discardVariableParts();
                        }
                        clearSlotSuffixSeqAfterParse = true;
                    }
                }

                // The steps of this slot: the clip and day filter of the enclosing element, then
                // the timezone, per-element first, then the global fallback. A slot with its own
                // timezone clips after the timezone, in UTC.
                final int slotTzLo = tzLo >= 0 ? tzLo : globalTzLo;
                boolean isMultiIntervalPlainSlot = false;
                final PendingSteps slotSteps = isClipped || isDayFiltered || slotTzLo >= 0 ? tlPendingSteps.get().next() : null;
                // the finally below returns the steps to the pool, also when the timezone of the
                // range fails to convert the clip of the slot
                try {
                    if (slotSteps != null) {
                        slotSteps.parent = pendingSteps;
                        slotSteps.startAt(outSizeBeforeElement);
                        assert tzLo >= 0 || enclosingSteps != null;
                        if (slot != null && slot.hasParsedTz) {
                            slotSteps.hasParsedTz = true;
                            slotSteps.numericTzOffset = slot.numericTzOffset;
                            slotSteps.tzRules = slot.tzRules;
                            slotSteps.nextDstCache = slot.nextDstCache;
                        } else if (tzLo < 0 && globalTzLo >= 0 && enclosingSteps.hasParsedTz) {
                            slotSteps.hasParsedTz = true;
                            slotSteps.numericTzOffset = enclosingSteps.numericTzOffset;
                            slotSteps.tzRules = enclosingSteps.tzRules;
                            slotSteps.nextDstCache = enclosingSteps.nextDstCache;
                        } else {
                            slotSteps.tzSeq = tzLo >= 0 ? seq : globalTzSeq;
                            slotSteps.tzLo = slotTzLo;
                            slotSteps.tzHi = tzLo >= 0 ? tzHi : globalTzHi;
                            if (tzLo < 0 && globalTzLo >= 0) {
                                slotSteps.tzCacheOwner = enclosingSteps.tzCacheOwner;
                            }
                        }
                        if (isDayFiltered) {
                            slotSteps.isDayFiltered = true;
                            slotSteps.dayFilterMask = enclosingSteps.dayFilterMask;
                            slotSteps.isMultiDayIgnored = enclosingSteps.isMultiDayIgnored;
                        }
                        if (isClipped) {
                            slotSteps.isClipped = true;
                            if (tzLo >= 0) {
                                // The slot keeps the instants whose local time in the timezone of
                                // the range falls between the range endpoints. Where clocks fall
                                // back, an endpoint repeats, so these instants can form up to three
                                // windows.
                                slotSteps.isClippedInUtc = true;
                                final LongList clipWindows = slotSteps.clipWindows;
                                clipWindows.clear();
                                clipWindows.add(enclosingSteps.clipLo, enclosingSteps.clipHi);
                                if (enclosingSteps.tzLo >= 0) {
                                    if (!enclosingSteps.hasParsedTz) {
                                        resolvePendingTimezone(timestampDriver, configuration, enclosingSteps, errorPos);
                                    }
                                    if (enclosingSteps.numericTzOffset != Long.MIN_VALUE) {
                                        applyFixedOffsetToUtc(enclosingSteps.numericTzOffset, clipWindows, 0, false);
                                    } else {
                                        assert enclosingSteps.tzRules != null;
                                        localIntervalsToUtc(enclosingSteps.tzRules, clipWindows, 0, enclosingSteps.nextDstCache);
                                    }
                                    enclosingSteps.isTzUsed = true;
                                }
                            } else {
                                slotSteps.clipLo = enclosingSteps.clipLo;
                                slotSteps.clipHi = enclosingSteps.clipHi;
                            }
                        }
                    }

                    if (expandSuffixBrackets) {
                        // Recursively expand brackets in the suffix directly on seq using the same
                        // sink and bracketCache. The expansion may merge before the steps of this slot
                        // run below, so it takes them as pending steps. The time zone of the slot
                        // converts this value's intervals only, so a value with a zone merges them in a
                        // range of its own, whose count the cap bounds. A value without one adds its
                        // intervals to the enclosing merge range.
                        final boolean childRevisited = level != null || slotIdx > 0 || hasMoreSlots;
                        if (childRevisited && activeBracketCache == null) {
                            ownedBracketCaches = tlBracketCaches.get();
                            ownedBracketCache = ownedBracketCaches.next();
                            activeBracketCache = ownedBracketCache;
                        }
                        final int enclosingMergeBase = mergeRange.mergeBase;
                        final int enclosingMergedLim = mergeRange.mergedLim;
                        final int enclosingMergeWorkDebt = mergeRange.mergeWorkDebt;
                        final int enclosingOverCapMergeDebt = mergeRange.overCapMergeDebt;
                        final long enclosingRangeMaxIntervals = mergeRange.rangeMaxIntervals;
                        final boolean enclosingInRangeTimeListSlot = mergeRange.isInRangeTimeListSlot;
                        if (slotTzLo >= 0) {
                            mergeRange.openMergeRange(outSizeBeforeElement);
                        } else if (enclosingRangeMaxIntervals >= 0) {
                            mergeRange.isInRangeTimeListSlot = true;
                        }
                        try {
                            expandBracketsRecursive(
                                    timestampDriver,
                                    configuration,
                                    checks,
                                    seq,
                                    bracketEnd + 1,
                                    dateLim,
                                    effectiveSuffix,
                                    errorPos,
                                    out,
                                    sink,
                                    depth + 1,
                                    slotTzLo >= 0,
                                    true,
                                    mergeRange,
                                    slotSteps != null ? slotSteps : pendingSteps,
                                    globalTzSeq,
                                    tzLo >= 0 ? -1 : globalTzLo,  // Skip global TZ if per-element TZ
                                    tzLo >= 0 ? -1 : globalTzHi,
                                    activeBracketCache,
                                    childRevisited
                            );
                        } finally {
                            if (slotTzLo >= 0) {
                                mergeRange.restoreMergeRange(
                                        enclosingMergeBase,
                                        enclosingMergedLim,
                                        enclosingMergeWorkDebt,
                                        enclosingOverCapMergeDebt,
                                        enclosingRangeMaxIntervals,
                                        enclosingInRangeTimeListSlot
                                );
                            } else if (enclosingRangeMaxIntervals >= 0) {
                                mergeRange.isInRangeTimeListSlot = enclosingInRangeTimeListSlot;
                            }
                        }
                    } else {
                        // No suffix brackets to expand - parse directly
                        try {
                            assert !(hasElemSemicolon && mergeRange.isAnyFormatDateOnly);
                            parseExpandedInterval(timestampDriver, configuration, checks, sink, 0, dateEnd, errorPos, out,
                                    isDurationAfterCalendar, isDayFiltered, mergeRange, slotSteps != null ? slotSteps : pendingSteps,
                                    "Bracket expansion", effectiveSuffix);
                            // Measure before applyLocalSteps() so DST fall-back 1->2 splits stay
                            // on the single-interval path while repeating slots merge incrementally.
                            isMultiIntervalPlainSlot = out.size() - (slotSteps != null ? slotSteps.lo : outSizeBeforeElement) > 2;
                        } finally {
                            if (clearSlotSuffixSeqAfterParse) {
                                assert effectiveSuffix != null;
                                effectiveSuffix.seq = null;
                            }
                        }
                    }
                    // Run the steps on the intervals that no merge has processed yet
                    if (slotSteps != null) {
                        applyLocalSteps(timestampDriver, configuration, checks, out, slotSteps, slotSteps.lo, mergeRange, errorPos);
                        if (expandSuffixBrackets && mergeRange.hasUncheckedDrops) {
                            mergeRange.checkDroppedIntervals(configuration, checks, LIMIT_UNREAD, false, errorPos, "Bracket expansion");
                        }
                        if (slot != null && tzLo >= 0 && !slot.hasParsedTz) {
                            assert slotSteps.hasParsedTz;
                            slot.hasParsedTz = true;
                            slot.numericTzOffset = slotSteps.numericTzOffset;
                            slot.tzRules = slotSteps.tzRules;
                            if (slot.tzRules != null && !slot.tzRules.hasFixedOffset()) {
                                slot.ensureNextDstCache();
                            }
                        }
                        if (tzLo < 0 && globalTzLo >= 0) {
                            assert enclosingSteps != null && slotSteps.isTzUsed;
                            enclosingSteps.isTzUsed = true;
                            if (!enclosingSteps.hasParsedTz) {
                                assert slotSteps.hasParsedTz;
                                enclosingSteps.hasParsedTz = true;
                                enclosingSteps.numericTzOffset = slotSteps.numericTzOffset;
                                enclosingSteps.tzRules = slotSteps.tzRules;
                                enclosingSteps.nextDstCache = slotSteps.nextDstCache;
                                if (enclosingSteps.nextDstCache == null
                                        && enclosingSteps.tzRules != null
                                        && !enclosingSteps.tzRules.hasFixedOffset()) {
                                    enclosingSteps.nextDstCache = enclosingSteps.ensureOwnDstCache();
                                }
                            }
                        }
                    }
                } finally {
                    if (slotSteps != null) {
                        tlPendingSteps.get().release(slotSteps);
                    }
                }

                // A slot with bracketed suffixes or a multi-interval repeating suffix may append
                // many intervals. Once the slot's steps ran, the enclosing merge range unions them
                // once it grew by the threshold since its last union (or when a bracketed slot
                // processed at least threshold leaves outside a range-day time list). For flat
                // single-interval plain slots without an outer slot's pending timezone, compact the
                // local slice in place without enforcing the cap mid-list or moving
                // mergeRange.mergedLim, keeping trailing covering slots, error precedence, and
                // CompiledTickExpression IR parity while bounding out to O(distinct).
                final int slotLeaves = mergeRange.leafCount - leafCountBeforeSlot;
                if (expandSuffixBrackets || isMultiIntervalPlainSlot || mergeRange.isDiscardOnly) {
                    if (mergeRange.shouldMerge(configuration, out)
                            || (expandSuffixBrackets
                            && mergeRange.rangeMaxIntervals < 0
                            && slotLeaves >= mergeRange.cachedMergeThreshold(configuration)
                            && mergeRange.shouldFlushRangeEnd(configuration, checks, out, slotLeaves))) {
                        final String expansion = !expandSuffixBrackets && mergeRange.rangeMaxIntervals >= 0
                                ? "Date range expansion"
                                : "Bracket expansion";
                        mergeIncrementally(timestampDriver, configuration, checks, out, pendingSteps, mergeRange, errorPos, expansion);
                    }
                    localBase = out.size();
                    localMergedLim = localBase;
                    localWorkDebt = 0;
                } else if (pendingSteps == null || pendingSteps.isElement) {
                    if (slotLeaves > 1) {
                        // A repeating slot inside parseExpandedInterval() may have run
                        // mergeIncrementally() and rewritten out; restart the local watermark.
                        localBase = out.size();
                        localMergedLim = localBase;
                        localWorkDebt = 0;
                    } else {
                        assert localBase >= mergeRange.mergedLim && localMergedLim >= localBase && out.size() >= localMergedLim;
                        final int localPending = (out.size() - localMergedLim) / 2;
                        if (localPending >= mergeRange.cachedMergeThreshold(configuration) && localPending >= localWorkDebt) {
                            if (out.size() > localBase + 2) {
                                final int mergedCount = unionAppendedIntervals(out, localBase, localMergedLim);
                                final int intervalCount = (out.size() - localBase) / 2;
                                localWorkDebt = MergeRange.nextWorkDebt(
                                        localWorkDebt,
                                        Math.max(0, mergedCount - localPending),
                                        localPending,
                                        intervalCount
                                );
                            }
                            localMergedLim = out.size();
                        }
                    }
                }

                // Reset sink to prefix for next element
                sink.clear(sinkPrefixLen);
                slotIdx++;
            }
        } finally {
            if (scratchSuffix != null) {
                tlParsedSuffixes.get().release(scratchSuffix);
            }
            releaseBracketCache(ownedBracketCaches, ownedBracketCache);
        }
    }

    /**
     * Finds the position of '#' day filter marker in the string, respecting brackets.
     * The '#' must be outside brackets and before ';' (duration suffix).
     * Timezone is optional: both "2024-01-01#Mon" and "2024-01-01@+05:00#Mon" are valid.
     *
     * @param seq the input string
     * @param lo  start index
     * @param lim end index
     * @return position of '#' or -1 if not found
     */
    private static int findDayFilterMarker(CharSequence seq, int lo, int lim) {
        int depth = 0;
        for (int i = lo; i < lim; i++) {
            char c = seq.charAt(i);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (depth == 0) {
                if (c == '#') {
                    return i;
                }
                // Stop at duration marker
                if (c == ';') {
                    return -1;
                }
            }
        }
        return -1;
    }

    /**
     * Returns the index of the first ';' in seq[lo, lim), or -1 if none.
     */
    private static int findDurationSemicolon(CharSequence seq, int lo, int lim) {
        for (int i = lo; i < lim; i++) {
            if (seq.charAt(i) == ';') {
                return i;
            }
        }
        return -1;
    }

    /**
     * Returns the index of the first ';' at bracket depth 0 in seq[lo, lim), or -1 if none.
     */
    private static int findDurationSemicolonOutsideBrackets(CharSequence seq, int lo, int lim) {
        int depth = 0;
        for (int i = lo; i < lim; i++) {
            final char c = seq.charAt(i);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                if (depth > 0) {
                    depth--;
                }
            } else if (c == ';' && depth == 0) {
                return i;
            }
        }
        return -1;
    }

    private static int findMatchingBracket(
            CharSequence seq,
            int start,
            int lim,
            int position,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        // start points to '['
        int depth = 1;
        for (int i = start + 1; i < lim; i++) {
            if (((i - start) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            char c = seq.charAt(i);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        throw SqlException.$(position, "Unclosed '[' in interval");
    }

    /**
     * Finds the position of ".." range operator in a date variable expression.
     * Stops searching at '@' (timezone) or '#' (day filter) markers.
     *
     * @param seq the input string
     * @param lo  start index
     * @param hi  end index
     * @return position of the first '.' in ".." or -1 if not found
     */
    private static int findRangeOperator(CharSequence seq, int lo, int hi) {
        for (int i = lo; i < hi - 1; i++) {
            char c = seq.charAt(i);
            // Stop at '@' or '#' (timezone/day filter markers that appear after the range)
            if (c == '@' || c == '#') {
                break;
            }
            // Valid date variable expressions only use '.' in ".." range operator
            if (c == '.') {
                return i;
            }
        }
        return -1;
    }

    private static long findTickCalendarScheduleRange(boolean isNanos, LongList schedule, long queryLo, long queryHi) {
        // A microsecond session entry m covers [m * 1000, m * 1000 + 999] in nanos, so
        // hi_ns >= queryLo iff hi_us >= floorDiv(queryLo, 1000) and
        // lo_ns <= queryHi iff lo_us <= floorDiv(queryHi, 1000).
        final long queryLoMicros = isNanos ? Math.floorDiv(queryLo, 1000L) : queryLo;
        final long queryHiMicros = isNanos ? Math.floorDiv(queryHi, 1000L) : queryHi;
        final int scheduleIntervalCount = schedule.size() / 2;

        // Binary search for first schedule interval with hi >= queryLoMicros
        int lo = 0;
        int hi = scheduleIntervalCount;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (schedule.getQuick(mid * 2 + 1) < queryLoMicros) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int schedStart = lo * 2;

        // Binary search for last schedule interval with lo <= queryHiMicros
        lo = schedStart / 2;
        hi = scheduleIntervalCount;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (schedule.getQuick(mid * 2) <= queryHiMicros) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int schedEnd = lo * 2; // exclusive
        return Numbers.encodeLowHighInts(schedStart, schedEnd);
    }

    /**
     * Finds the position of '@' timezone marker in the string, respecting brackets.
     * The '@' must be outside brackets and before any ';' (duration suffix).
     * Searches backwards to find the LAST '@' before ';' to handle edge cases.
     *
     * @param seq the input string
     * @param lo  start index
     * @param lim end index (stop at ';' if found)
     * @return position of '@' or -1 if not found
     */
    private static int findTimezoneMarker(CharSequence seq, int lo, int lim) {
        // First find where ';' is (if any) to set the effective limit
        int effectiveLim = lim;
        int depth = 0;
        for (int i = lo; i < lim; i++) {
            char c = seq.charAt(i);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (c == ';' && depth == 0) {
                effectiveLim = i;
                break;
            }
        }

        // Now search backwards for '@' outside brackets
        depth = 0;
        for (int i = effectiveLim - 1; i >= lo; i--) {
            char c = seq.charAt(i);
            if (c == ']') {
                depth++;
            } else if (c == '[') {
                depth--;
            } else if (c == '@' && depth == 0) {
                return i;
            }
        }
        return -1;
    }

    private static int finishListCalendarFilter(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList exchangeSchedule,
            LongList out,
            int outSize,
            MergeRange mergeRange,
            @Nullable CharSequence durationSeq,
            int durationLo,
            int durationLim,
            int position,
            boolean validateIfEmpty
    ) throws SqlException {
        if (!mergeRange.hasCalendarMergedPrefix) {
            applyExchangeFilterAndDuration(
                    timestampDriver,
                    configuration,
                    exchangeSchedule,
                    out,
                    outSize,
                    mergeRange.mergedLim,
                    durationSeq,
                    durationLo,
                    durationLim,
                    position,
                    validateIfEmpty,
                    mergeRange,
                    mergeRange.circuitBreaker,
                    null
            );
            return outSize;
        }
        final int mergedEnd = mergeRange.mergedLim;
        if (out.size() > mergedEnd) {
            applyTickCalendarFilter(timestampDriver, exchangeSchedule, out, mergedEnd, mergedEnd);
            if (mergeRange.canApplyListDurationEarly
                    && out.size() > mergedEnd
                    && !applyMonotoneForwardFixedDuration(out, mergedEnd, mergeRange.listDurationDelta, mergeRange.listDurationMaxTimestamp)) {
                throw DateExpressionEvaluator.timestampRangeException(position, timestampDriver);
            }
        }
        if (durationLo >= 0) {
            if (!mergeRange.canApplyListDurationEarly) {
                if (mergedEnd > outSize && out.size() > mergedEnd) {
                    unionAppendedIntervals(out, outSize, mergedEnd);
                }
                final long intervalLimit = effectiveIntervalLimit(configuration, checks);
                if (intervalLimit >= 0 && (out.size() - outSize) / 2 > intervalLimit) {
                    throw tooManyIntervalsException(position, "Bracket expansion", intervalLimit);
                }
                if (outSize < out.size()) {
                    applyDurationToIntervals(
                            timestampDriver, configuration, out, outSize, durationSeq, durationLo, durationLim,
                            position, mergeRange, mergeRange.circuitBreaker, null
                    );
                } else if (validateIfEmpty) {
                    validateDuration(timestampDriver, durationSeq, durationLo, durationLim, position, mergeRange.circuitBreaker);
                }
                return outSize;
            } else if (out.size() == outSize && validateIfEmpty) {
                validateDuration(timestampDriver, durationSeq, durationLo, durationLim, position, mergeRange.circuitBreaker);
            }
        }
        if (mergedEnd > outSize && out.size() > mergedEnd) {
            unionAppendedIntervals(out, outSize, mergedEnd);
        }
        return outSize;
    }

    // evaluate() applies neither the day filter nor the time zone to STATIC entries, so this applies
    // both to the intervals that a static element or day added from lo on, each on its own, as
    // evaluate() applies them to the date variables. A union of the list then joins final UTC
    // intervals only.
    private static void finishStaticIntervals(
            TimestampDriver timestampDriver,
            LongList staticIntervals,
            int lo,
            int runtimeDayFilterMask,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules
    ) {
        if (runtimeDayFilterMask != 0 && staticIntervals.size() > lo) {
            // the day filter of evaluate(): keeps an interval by the weekday of its lo
            applyDayFilter(timestampDriver, staticIntervals, lo, runtimeDayFilterMask, true);
        }
        CompiledTickExpression.applyTimezone(timestampDriver, numericTzOffset, tzRules, staticIntervals, lo);
    }

    private static void flushListCalendarPrefix(
            TimestampDriver timestampDriver,
            LongList out,
            int outStart,
            MergeRange mergeRange,
            long intervalLimit,
            int errorPos,
            String expansion
    ) throws SqlException {
        mergeRange.resolveListCalendarDuration(timestampDriver);
        applyTickCalendarFilter(timestampDriver, mergeRange.listExchangeSchedule, out, outStart, out.size());
        if (mergeRange.canApplyListDurationEarly
                && out.size() > outStart
                && !applyMonotoneForwardFixedDuration(out, outStart, mergeRange.listDurationDelta, mergeRange.listDurationMaxTimestamp)) {
            throw DateExpressionEvaluator.timestampRangeException(errorPos, timestampDriver);
        }
        mergeRange.merged(out);
        mergeRange.hasCalendarMergedPrefix = true;
        final int intervalCount = (out.size() - outStart) / 2;
        mergeRange.clampWorkDebt(intervalCount);
        if (intervalLimit >= 0) {
            mergeRange.lastKnownIntervalLimit = intervalLimit;
            if (intervalCount > intervalLimit) {
                throw tooManyIntervalsException(errorPos, expansion, intervalLimit);
            }
        }
    }

    private static void flushListCalendarTail(
            TimestampDriver timestampDriver,
            LongList out,
            int outStart,
            MergeRange mergeRange,
            long intervalLimit,
            boolean isAppendedUnion,
            int errorPos,
            String expansion,
            boolean isDateVarRange
    ) throws SqlException {
        final int mergedEnd = mergeRange.mergedLim;
        final int totalBefore = (out.size() - outStart) / 2;
        final int pendingBefore = (out.size() - mergedEnd) / 2;
        int tailMergedCount = 0;
        if (out.size() > mergedEnd + 2) {
            tailMergedCount = unionAppendedIntervals(out, mergedEnd, mergedEnd);
        }
        if (out.size() > mergedEnd) {
            applyTickCalendarFilter(timestampDriver, mergeRange.listExchangeSchedule, out, mergedEnd, out.size());
            if (mergeRange.canApplyListDurationEarly
                    && out.size() > mergedEnd
                    && !applyMonotoneForwardFixedDuration(out, mergedEnd, mergeRange.listDurationDelta, mergeRange.listDurationMaxTimestamp)) {
                throw DateExpressionEvaluator.timestampRangeException(errorPos, timestampDriver);
            }
        }
        final int tailAfterFilter = (out.size() - mergedEnd) / 2;
        int prefixMergedCount = 0;
        if (mergedEnd > outStart && out.size() > mergedEnd) {
            prefixMergedCount = unionAppendedIntervals(out, outStart, mergedEnd);
        }
        final int mergedCount = tailMergedCount + prefixMergedCount;
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            if (isDateVarRange) {
                dateVarRangeMergeIntervalCount.addAndGet(mergedCount);
            } else {
                unionRangeMergeIntervalCount.addAndGet(mergedCount);
                if (isAppendedUnion) {
                    staticOwnExtentMergeIntervalCount.addAndGet(mergedCount);
                }
            }
        }
        mergeRange.merged(out);
        mergeRange.hasCalendarMergedPrefix = true;
        final int intervalCount = (out.size() - outStart) / 2;
        if (intervalLimit >= 0) {
            mergeRange.lastKnownIntervalLimit = intervalLimit;
            if (intervalCount > intervalLimit) {
                throw tooManyIntervalsException(errorPos, expansion, intervalLimit);
            }
        }
        if (isDateVarRange) {
            mergeRange.clampWorkDebt(intervalCount);
        } else {
            // Charge only non-append prefix work (not the local tail union or calendar session splits)
            // so ascending calendar streams keep zero debt while out-of-order prefix shifts amortize.
            final int prefixOverhead = Math.max(0, prefixMergedCount - tailAfterFilter);
            mergeRange.updateWorkDebt(prefixOverhead, pendingBefore, intervalCount, intervalLimit >= 0 && totalBefore > intervalLimit);
        }
    }

    // Flushes the static intervals accumulated since the previous date variable range into irList
    // where the first static element of the segment stood, moving any date variable elements after
    // it behind them. Returns the updated count of flushed STATIC entries, COMPILE_FALLBACK_PARSE
    // when adding this non-own-extent segment to earlier flushed segments exceeds
    // maxIntervalsAfterMerge, or COMPILE_OWN_EXTENT_OVERFLOW when own-extent static intervals exceed
    // maxIntervalsAfterMerge so compileTickExpr0() falls back to window compilation with
    // HDR_PARSE_FIRST_BIT.
    private static int flushStaticIntervals(
            LongList irList,
            LongList staticIntervals,
            int staticIrIndex,
            int flushedStaticCount,
            int maxIntervalsAfterMerge,
            boolean isStaticOwnExtent,
            boolean isStaticCapChecked,
            boolean isBeforeRange,
            MergeRange compileMergeRange,
            int position
    ) throws SqlException {
        if (checkStaticIntervalCount(staticIntervals, 0, maxIntervalsAfterMerge, isStaticCapChecked, compileMergeRange)) {
            if (isStaticOwnExtent) {
                staticIntervals.clear();
                compileMergeRange.resetMergeWatermark();
                return COMPILE_OWN_EXTENT_OVERFLOW;
            }
            throw tooManyIntervalsException(position, "Bracket expansion", maxIntervalsAfterMerge);
        }
        if (staticIntervals.size() == 0) {
            return flushedStaticCount;
        }
        if (flushedStaticCount < 0) {
            staticIntervals.clear();
            compileMergeRange.resetMergeWatermark();
            return COMPILE_FALLBACK_PARSE;
        }
        if (isBeforeRange && !isStaticCapChecked && staticIntervals.size() > 2
                && staticIntervals.size() > compileMergeRange.mergedLim) {
            // The window fallback pass of a calendar list builds window intervals for lenient
            // fallback only: union overlapping windows before a range so later segments do not trip
            // the cumulative cap.
            final int mergedCount = unionAppendedIntervals(staticIntervals, 0, compileMergeRange.mergedLim);
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                compileStaticMergeIntervalCount.addAndGet(mergedCount);
            }
            compileMergeRange.merged(staticIntervals);
        }
        int segmentCount = staticIntervals.size() / 2;
        if (flushedStaticCount > 0 && flushedStaticCount + segmentCount > maxIntervalsAfterMerge) {
            if (staticIntervals.size() > 2 && staticIntervals.size() > compileMergeRange.mergedLim) {
                final int mergedCount = unionAppendedIntervals(staticIntervals, 0, compileMergeRange.mergedLim);
                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                    compileStaticMergeIntervalCount.addAndGet(mergedCount);
                }
                compileMergeRange.merged(staticIntervals);
                segmentCount = staticIntervals.size() / 2;
            }
            if (flushedStaticCount + segmentCount > maxIntervalsAfterMerge) {
                staticIntervals.clear();
                compileMergeRange.resetMergeWatermark();
                return isStaticOwnExtent ? COMPILE_OWN_EXTENT_OVERFLOW : COMPILE_FALLBACK_PARSE;
            }
        }
        final int tailLongs = irList.size() - staticIrIndex;
        final int staticLongs = segmentCount * 3;
        irList.setPos(irList.size() + staticLongs);
        irList.arrayCopy(staticIrIndex, staticIrIndex + staticLongs, tailLongs);
        for (int k = 0, n = staticIntervals.size(), w = staticIrIndex; k < n; k += 2, w += 3) {
            irList.setQuick(w, CompiledTickExpression.TAG_STATIC);
            irList.setQuick(w + 1, staticIntervals.getQuick(k));
            irList.setQuick(w + 2, staticIntervals.getQuick(k + 1));
        }
        staticIntervals.clear();
        compileMergeRange.resetMergeWatermark();
        return flushedStaticCount + segmentCount;
    }

    /**
     * Looks up an tick calendar schedule for the token between {@code lo} (inclusive) and
     * {@code hi} (exclusive) in {@code seq}. Returns the schedule {@link LongList} if the
     * token identifies a known exchange, or {@code null} otherwise.
     */
    @Nullable
    private static LongList getExchangeSchedule(CairoConfiguration configuration, CharSequence seq, int lo, int hi) {
        final FlyweightCharSequence cs = tlExchangeCs.get();
        try {
            return configuration.getFactoryProvider()
                    .getTickCalendarServiceFactory()
                    .getInstance()
                    .getSchedule(cs.of(seq, lo, hi - lo));
        } finally {
            cs.of(null, 0, 0);
        }
    }

    /**
     * Checks if a date string has day precision (contains at least 2 hyphens).
     * Callers must ensure [lo, hi) contains only the date part (no 'T', '@', '#').
     * - "2024" has 0 hyphens -> false (year only)
     * - "2024-01" has 1 hyphen -> false (year-month)
     * - "2024-W03" has 1 hyphen -> false (ISO week)
     * - "2024-01-15" has 2 hyphens -> true (full date)
     * - "2024-W03-1" has 2 hyphens -> true (ISO week with day)
     */
    private static boolean hasDatePrecision(CharSequence seq, int lo, int hi) {
        int hyphenCount = 0;
        for (int i = lo; i < hi; i++) {
            if (seq.charAt(i) == '-') {
                hyphenCount++;
                if (hyphenCount >= 2) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Returns whether any element in the date list {@code seq[contentStart, contentEnd)} is a day
     * element (a static date without a time component, a day-level date variable, or a date
     * variable range with at least one day-level endpoint) that can consume the list's time suffix.
     */
    private static boolean hasDayElementInDateList(CharSequence seq, int contentStart, int contentEnd) {
        int depth = 0;
        int elemStart = contentStart;
        for (int i = contentStart; i <= contentEnd; i++) {
            char c = i < contentEnd ? seq.charAt(i) : ',';
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (c == ',' && depth == 0) {
                int s = elemStart;
                int e = i;
                while (s < e && Chars.isAsciiWhitespace(seq.charAt(s))) {
                    s++;
                }
                while (e > s && Chars.isAsciiWhitespace(seq.charAt(e - 1))) {
                    e--;
                }
                if (s < e && isDayElementCandidate(seq, s, e)) {
                    return true;
                }
                elemStart = i + 1;
            }
        }
        return false;
    }

    private static boolean hasOpenBracket(
            CharSequence seq,
            int lo,
            int lim,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        for (int i = lo; i < lim; i++) {
            if (((i - lo) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > lo) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (seq.charAt(i) == '[') {
                return true;
            }
        }
        return false;
    }

    // a 'T' that starts a time part, see DateExpressionEvaluator.isTimeSuffixStart(), as in
    // 2024-01-05T09:00 or 2024-01T[09:00,10:00]
    private static boolean hasTimePart(CharSequence seq, int lo, int hi) {
        for (int i = lo; i < hi - 1; i++) {
            if (seq.charAt(i) == 'T' && DateExpressionEvaluator.isTimeSuffixStart(seq, i + 1, hi)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Checks if a date expression ends with "bd" (business days).
     * Used to determine if a range should iterate business days or calendar days.
     *
     * @param seq the input string
     * @param hi  end index
     * @return true if expression ends with "bd" (case-insensitive)
     */
    private static boolean isBusinessDayExpression(CharSequence seq, int hi) {
        // Caller guarantees hi - lo >= 4 (shortest valid expression is "$now")
        // via the empty expression check and DateExpressionEvaluator validation
        char c1 = seq.charAt(hi - 2);
        char c2 = seq.charAt(hi - 1);
        return (c1 | 32) == 'b' && (c2 | 32) == 'd';
    }

    /**
     * Determines if a string starting with '[' is a date list or field expansion.
     * <p>
     * A date list: [2025-01-01,2025-01-05] or [2025-01-01]T09:30
     * Field expansion: [1]-[1]-[1]T... or [2018,2019]-01-10
     * <p>
     * The key difference: after the closing ']' that matches the opening '[':
     * - Date list: followed by end-of-string, 'T', ';', '@' (timezone), or whitespace
     * - Field expansion: followed by '-', ':', '.', or digit (part of date format)
     *
     * @param seq string that starts with '['
     * @param lo  position of the opening '['
     * @param lim end of string
     * @return true if this is a date list, false if it's field expansion
     */
    /**
     * Returns how {@link CompiledTickExpression} compiles the expression:
     * <ul>
     *     <li>{@link #COMPILE_IR}: the IR represents the expression exactly.</li>
     *     <li>{@link #COMPILE_IR_PER_SLOT_ZONE}: a plain time list whose slots carry their own
     *     timezone ({@code T[09:00@Europe/London,10:00@America/New_York]}) over dynamic date
     *     variables or ranges (with or without a tick calendar). {@link CompiledTickExpression}
     *     evaluates the IR directly while falling back to parse-on-evaluation if a slot is
     *     malformed, carries a trailing comma, or exceeds the interval cap before merging.</li>
     *     <li>{@link #COMPILE_NONE}: parse on evaluation without IR. The IR cannot represent numeric
     *     brackets in the time ({@code T[09..17]:30}), brackets after a time list
     *     ({@code T[09:00,10:00]:[15,45]}), a repeating interval suffix ({@code ;1h;1d;3}, which
     *     holds more than one ';'), an element with its own timezone or day filter
     *     ({@code [$today#Mon]}), a static element under a time list or with a time part of its own
     *     under a time override, or a month or year element with a duration outside
     *     {@link #compileImpreciseDateWithTime}.</li>
     * </ul>
     */
    private static int compileMode(
            CharSequence seq,
            int elemListLo,
            int elemListHi,
            boolean isBareVar,
            int timeLo,
            int timeHi,
            int durationSemicolon,
            int durationHi,
            boolean hasTickCalendar,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        if (durationSemicolon >= 0 && compileFindCharOrNeg1(seq, durationSemicolon + 1, durationHi, ';') >= 0) {
            // repeating interval suffix (e.g. ";1h;1d;3") or malformed extra ';' — parse on evaluation
            return COMPILE_NONE;
        }
        boolean hasTimeList = false;
        boolean hasPerSlotZone = false;
        for (int i = timeLo; i < timeHi; i++) {
            if (seq.charAt(i) == '[') {
                // only a time list right after 'T', with plain times and nothing after it
                if (i != timeLo + 1) {
                    return COMPILE_NONE;
                }
                int bracketEnd = -1;
                for (int j = i + 1; j < timeHi; j++) {
                    if (((j - i) & CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final char c = seq.charAt(j);
                    if (c == ']') {
                        bracketEnd = j;
                        break;
                    }
                    if (c == '[' || (c == '.' && j + 1 < timeHi && seq.charAt(j + 1) == '.')) {
                        return COMPILE_NONE;
                    }
                    if (c == '@') {
                        hasPerSlotZone = true;
                    }
                }
                if (bracketEnd < 0 || !isTimeListBracket(seq, i, bracketEnd, circuitBreaker)) {
                    // an unclosed bracket without per-slot zones fails either way, and a bracket
                    // without ':' is a numeric expansion
                    return !hasPerSlotZone && bracketEnd < 0 ? COMPILE_IR : COMPILE_NONE;
                }
                for (int j = bracketEnd + 1; j < timeHi; j++) {
                    if (((j - bracketEnd) & CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    if (!Chars.isAsciiWhitespace(seq.charAt(j))) {
                        return COMPILE_NONE;
                    }
                }
                hasTimeList = true;
                break;
            }
        }
        if (isBareVar) {
            return hasPerSlotZone ? COMPILE_IR_PER_SLOT_ZONE : COMPILE_IR;
        }

        int depth = 0;
        int elementStart = elemListLo;
        for (int i = elemListLo; i <= elemListHi; i++) {
            if (((i - elemListLo) & CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > elemListLo) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final char c = i < elemListHi ? seq.charAt(i) : ',';
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (depth == 0) {
                if (c == '@' || c == '#') {
                    // the element has its own timezone or day filter
                    return COMPILE_NONE;
                }
                if (c == ',') {
                    int es = elementStart;
                    int ee = i;
                    while (es < ee && Chars.isAsciiWhitespace(seq.charAt(es))) {
                        es++;
                    }
                    while (ee > es && Chars.isAsciiWhitespace(seq.charAt(ee - 1))) {
                        ee--;
                    }
                    if (es < ee && seq.charAt(es) != '$') {
                        // a static element
                        if (hasTimeList) {
                            return COMPILE_NONE;
                        }
                        if (timeLo < timeHi && hasTimePart(seq, es, ee)) {
                            return COMPILE_NONE;
                        }
                        if (timeLo < timeHi && !hasDatePrecision(seq, es, ee)) {
                            final int elemSemi = compileFindCharOrNeg1(seq, es, ee, ';');
                            if (elemSemi >= 0 && compileFindCharOrNeg1(seq, elemSemi + 1, ee, ';') >= 0) {
                                return COMPILE_NONE;
                            }
                        }
                        if (durationSemicolon >= 0 && !hasDatePrecision(seq, es, ee) && (timeLo >= timeHi || hasTickCalendar)) {
                            return COMPILE_NONE;
                        }
                    }
                    elementStart = i + 1;
                }
            }
        }
        return hasPerSlotZone ? COMPILE_IR_PER_SLOT_ZONE : COMPILE_IR;
    }

    private static boolean isDateList(CharSequence seq, int lo, int lim) {
        // Find the matching ']' for the opening '['
        int depth = 1;
        for (int i = lo + 1; i < lim; i++) {
            char c = seq.charAt(i);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
                if (depth == 0) {
                    // Found matching ']', check what follows
                    if (i + 1 >= lim) {
                        // End of string - it's a date list
                        return true;
                    }
                    char next = seq.charAt(i + 1);
                    // Date list: followed by T, ;, @ (timezone marker), or whitespace
                    // Field expansion: followed by -, :, ., or digit (part of date format)
                    return next == 'T' || next == ';' || next == '@' || Chars.isAsciiWhitespace(next);
                }
            }
        }
        // No matching ']' found - will error later, treat as date list for now
        return true;
    }

    // the setting of the element whose steps these are, or that encloses them, see
    // PendingSteps.isAppendedUnion
    private static boolean isAppendedUnion(@Nullable PendingSteps steps) {
        for (PendingSteps s = steps; s != null; s = s.parent) {
            if (s.isElement) {
                return s.isAppendedUnion;
            }
        }
        return false;
    }

    // Whether the element whose steps these are, or that encloses them, keeps or drops each interval by
    // the day it starts on. A union joins days into blocks, so the incremental merges run the filter on
    // the leaves first, and the outermost bracket leaves the leaves after its last merge to the element.
    private static boolean isDatePreciseDayFilterPending(@Nullable PendingSteps steps) {
        for (PendingSteps s = steps; s != null; s = s.parent) {
            if (s.isElement) {
                return s.isDayFiltered && s.isMultiDayIgnored;
            }
        }
        return false;
    }

    /**
     * Returns whether a trimmed date-list element {@code seq[elemStart, elemEnd)} can consume a
     * list-level time suffix (i.e. does not carry its own time component). Does not throw on
     * malformed syntax.
     */
    private static boolean isDayElementCandidate(CharSequence seq, int elemStart, int elemEnd) {
        if (seq.charAt(elemStart) == '$') {
            int rangeOpPos = findRangeOperator(seq, elemStart, elemEnd);
            if (rangeOpPos >= 0) {
                int rangeEnd = elemEnd;
                for (int j = rangeOpPos + 2; j < elemEnd; j++) {
                    char ec = seq.charAt(j);
                    if (ec == '@' || ec == '#') {
                        rangeEnd = j;
                        break;
                    }
                }
                int startHi = rangeOpPos;
                while (startHi > elemStart && Chars.isAsciiWhitespace(seq.charAt(startHi - 1))) {
                    startHi--;
                }
                int endLo = rangeOpPos + 2;
                int endHi = rangeEnd;
                while (endLo < endHi && Chars.isAsciiWhitespace(seq.charAt(endLo))) {
                    endLo++;
                }
                while (endHi > endLo && Chars.isAsciiWhitespace(seq.charAt(endHi - 1))) {
                    endHi--;
                }
                return isDayLevelDateVarExpr(seq, elemStart, startHi) || isDayLevelDateVarExpr(seq, endLo, endHi);
            }
            int exprEnd = elemEnd;
            for (int j = elemStart; j < elemEnd; j++) {
                char ec = seq.charAt(j);
                if (ec == '@' || ec == '#') {
                    exprEnd = j;
                    break;
                }
            }
            while (exprEnd > elemStart && Chars.isAsciiWhitespace(seq.charAt(exprEnd - 1))) {
                exprEnd--;
            }
            return isDayLevelDateVarExpr(seq, elemStart, exprEnd);
        }
        int effEnd = elemEnd;
        for (int j = elemStart; j < elemEnd; j++) {
            if (seq.charAt(j) == '#') {
                effEnd = j;
                break;
            }
        }
        int tzMarker = findTimezoneMarker(seq, elemStart, effEnd);
        if (tzMarker >= 0) {
            effEnd = tzMarker;
        }
        for (int j = elemStart; j < effEnd - 1; j++) {
            if (seq.charAt(j) == 'T' && Chars.isAsciiDigit(seq.charAt(j + 1))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Non-throwing counterpart of {@link DateVariableExpr#isDayLevel(long)} for pre-scanning
     * date-list elements.
     */
    private static boolean isDayLevelDateVarExpr(CharSequence seq, int lo, int hi) {
        if (lo >= hi || seq.charAt(lo) != '$') {
            return false;
        }
        int varEnd = lo + 1;
        for (; varEnd < hi; varEnd++) {
            char c = seq.charAt(varEnd);
            if (c == ' ' || c == '+' || c == '-') {
                break;
            }
        }
        int varStart = lo + 1;
        int varLen = varEnd - varStart;
        boolean isDayVar = false;
        if (varLen == 5) {
            isDayVar = (seq.charAt(varStart) | 32) == 't'
                    && (seq.charAt(varStart + 1) | 32) == 'o'
                    && (seq.charAt(varStart + 2) | 32) == 'd'
                    && (seq.charAt(varStart + 3) | 32) == 'a'
                    && (seq.charAt(varStart + 4) | 32) == 'y';
        } else if (varLen == 8) {
            isDayVar = (seq.charAt(varStart) | 32) == 't'
                    && (seq.charAt(varStart + 1) | 32) == 'o'
                    && (seq.charAt(varStart + 2) | 32) == 'm'
                    && (seq.charAt(varStart + 3) | 32) == 'o'
                    && (seq.charAt(varStart + 4) | 32) == 'r'
                    && (seq.charAt(varStart + 5) | 32) == 'r'
                    && (seq.charAt(varStart + 6) | 32) == 'o'
                    && (seq.charAt(varStart + 7) | 32) == 'w';
        } else if (varLen == 9) {
            isDayVar = (seq.charAt(varStart) | 32) == 'y'
                    && (seq.charAt(varStart + 1) | 32) == 'e'
                    && (seq.charAt(varStart + 2) | 32) == 's'
                    && (seq.charAt(varStart + 3) | 32) == 't'
                    && (seq.charAt(varStart + 4) | 32) == 'e'
                    && (seq.charAt(varStart + 5) | 32) == 'r'
                    && (seq.charAt(varStart + 6) | 32) == 'd'
                    && (seq.charAt(varStart + 7) | 32) == 'a'
                    && (seq.charAt(varStart + 8) | 32) == 'y';
        }
        if (!isDayVar) {
            return false;
        }
        int opPos = varEnd;
        while (opPos < hi && seq.charAt(opPos) == ' ') {
            opPos++;
        }
        if (opPos >= hi) {
            return true;
        }
        char op = seq.charAt(opPos);
        if (op != '+' && op != '-') {
            return false;
        }
        int offsetStart = opPos + 1;
        while (offsetStart < hi && seq.charAt(offsetStart) == ' ') {
            offsetStart++;
        }
        int numEnd = offsetStart;
        while (numEnd < hi && (seq.charAt(numEnd) == '_' || Chars.isAsciiDigit(seq.charAt(numEnd)))) {
            numEnd++;
        }
        if (numEnd == offsetStart) {
            return false;
        }
        int unitStart = numEnd;
        while (unitStart < hi && seq.charAt(unitStart) == ' ') {
            unitStart++;
        }
        int remaining = hi - unitStart;
        if (remaining == 2) {
            return (seq.charAt(unitStart) | 32) == 'b' && (seq.charAt(unitStart + 1) | 32) == 'd';
        }
        if (remaining == 1) {
            char u = seq.charAt(unitStart);
            return u == 'd' || u == 'D' || u == 'w' || u == 'M' || u == 'y';
        }
        return false;
    }

    // the setting of the element whose steps these are, or that encloses them, see
    // PendingSteps.isDurationAfterCalendar
    private static boolean isDurationAfterCalendar(@Nullable PendingSteps steps) {
        for (PendingSteps s = steps; s != null; s = s.parent) {
            if (s.isElement) {
                return s.isDurationAfterCalendar;
            }
        }
        return false;
    }

    /**
     * Checks whether {@link #parseTickExpr} accepts a date+time string that
     * {@link TimestampDriver#parseInterval} rejected, using the same fallback
     * ({@link TimestampDriver#parseAnyFormat} with a duration suffix,
     * {@link TimestampDriver#parseFloor} without one) as {@link #parseRange} and
     * {@link #parseIntervalSuffix}.
     */
    private static boolean isParserAcceptedTime(TimestampDriver timestampDriver, CharSequence seq, boolean hasDuration) {
        try {
            if (hasDuration) {
                timestampDriver.parseAnyFormat(seq, 0, seq.length());
            } else {
                timestampDriver.parseFloor(seq, 0, seq.length());
            }
            return true;
        } catch (NumericException e) {
            return false;
        }
    }

    private static boolean isRepeatCapScanNeeded(
            TimestampDriver timestampDriver,
            LongList encodedOut,
            int idx,
            long maxCount
    ) {
        final char periodType = decodePeriodType(encodedOut, idx);
        assert periodType != PeriodType.NONE;
        final int count = decodePeriodCount(encodedOut, idx);
        final int period = decodePeriod(encodedOut, idx);
        if (count <= maxCount || period == 0) {
            return false;
        }
        final long lo = decodeIntervalLo(encodedOut, idx);
        final long hi = decodeIntervalHi(encodedOut, idx);
        final long minStep = minPeriodSpan(timestampDriver, periodType, period);
        return lo > hi || Long.compareUnsigned(hi - lo, minStep - 1) < 0;
    }

    /**
     * Checks if a bracket contains a time list (has ':' in content).
     * Time list brackets contain full time values like [09:00,14:30] vs numeric expansion like [09,14].
     *
     * @param seq          the input string
     * @param bracketStart position of the opening '['
     * @param bracketEnd   position of the closing ']'
     * @return true if this is a time list bracket, false if it's numeric expansion
     */
    private static boolean isTimeListBracket(
            CharSequence seq,
            int bracketStart,
            int bracketEnd,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        for (int i = bracketStart + 1; i < bracketEnd; i++) {
            if (((i - bracketStart) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (seq.charAt(i) == ':') {
                return true;
            }
        }
        return false;
    }

    private static SqlException maxExpandedLeavesException(int position, int maxLeaves) {
        return SqlException.$(position, MAX_EXPANDED_LEAVES_ERROR_PREFIX)
                .put(" (max ").put(maxLeaves).put(')')
                .setTickEvalLimit(true);
    }

    /**
     * Unions intervals in the range [startIndex, end) where [startIndex, mergedEnd) already holds
     * the untouched sorted, disjoint, non-adjacent output of an earlier union, and checks the
     * resulting interval count against the configured cap.
     * Pre-existing intervals at [0, startIndex) are preserved unchanged.
     * This operates in-place without allocations.
     */
    private static void mergeAndValidateIntervals(
            CairoConfiguration configuration,
            int checks,
            LongList out,
            int startIndex,
            int mergedEnd,
            int errorPos
    ) throws SqlException {
        if (out.size() > startIndex + 2) {
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                finalMergeSortedIntervalCount.addAndGet((out.size() - mergedEnd) / 2);
            }
            unionAppendedIntervals(out, startIndex, mergedEnd);
            int intervalCount = (out.size() - startIndex) / 2;
            final long intervalLimit = effectiveIntervalLimit(configuration, checks);
            if (intervalLimit >= 0 && intervalCount > intervalLimit) {
                throw tooManyIntervalsException(errorPos, "Bracket expansion", intervalLimit);
            }
        }
    }

    /**
     * Unions the current merge range of a bracket expansion, out[mergeBase, size), records the union
     * as the merge watermark of the range, and checks the interval count of the range against the
     * cap. The local steps (clip, date-precise day filter and timezone) that the enclosing elements
     * owe the intervals added since the last union run first, and those of the intervals expanded
     * from now on start after them; dropped intervals are bounded through {@link MergeRange}.
     * Expanding day filters and tick calendars wait for the end of the element, see
     * {@link #applyDeferredSteps}, so the cap counts the intervals before they shrink them.
     */
    private static void mergeIncrementally(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList out,
            @Nullable PendingSteps pendingSteps,
            MergeRange mergeRange,
            int errorPos
    ) throws SqlException {
        mergeIncrementally(timestampDriver, configuration, checks, out, pendingSteps, mergeRange, errorPos, "Bracket expansion");
    }

    private static void mergeIncrementally(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList out,
            @Nullable PendingSteps pendingSteps,
            MergeRange mergeRange,
            int errorPos,
            String expansion
    ) throws SqlException {
        for (PendingSteps steps = pendingSteps; steps != null; steps = steps.parent) {
            if (!steps.isLocalDeferred()) {
                applyLocalSteps(timestampDriver, configuration, checks, out, steps, steps.lo, mergeRange, errorPos);
            }
        }
        unionRange(timestampDriver, configuration, checks, out, isAppendedUnion(pendingSteps), mergeRange, errorPos, expansion);
        if (mergeRange.hasUncheckedDrops) {
            mergeRange.checkDroppedIntervals(
                    configuration,
                    checks,
                    mergeRange.lastKnownIntervalLimit,
                    false,
                    errorPos,
                    expansion
            );
        }
        // the intervals expanded from now on still need the steps
        for (PendingSteps steps = pendingSteps; steps != null; steps = steps.parent) {
            steps.lo = out.size();
        }
    }

    private static void mergeSortedIntervalsInPlace(LongList out, int readStart) {
        final int size = out.size();
        if (readStart >= size) {
            return;
        }
        int writeIdx = readStart;
        long prevHi = out.getQuick(writeIdx - 1);
        for (int readIdx = readStart; readIdx < size; readIdx += 2) {
            final long lo = out.getQuick(readIdx);
            final long hi = out.getQuick(readIdx + 1);
            if (lo <= prevHi || lo == prevHi + 1) {
                // Overlapping or adjacent to previous interval - extend it. The two-clause check
                // avoids prevHi + 1 wrapping around when prevHi == Long.MAX_VALUE: the adjacency
                // clause is only evaluated when lo > prevHi, which is unreachable at that maximum.
                if (hi > prevHi) {
                    prevHi = hi;
                    out.setQuick(writeIdx - 1, prevHi);
                }
            } else {
                if (writeIdx != readIdx) {
                    out.setQuick(writeIdx, lo);
                    out.setQuick(writeIdx + 1, hi);
                }
                writeIdx += 2;
                prevHi = hi;
            }
        }
        out.setPos(writeIdx);
    }

    private static void parseBracketLeaf(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int pos,
            int dateLim,
            @Nullable ParsedIntervalSuffix parsedSuffix,
            int errorPos,
            LongList out,
            StringSink sink,
            int startLen,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps
    ) throws SqlException {
        // No more brackets - parse the accumulated expansion.
        // Check if the accumulated date text is an imprecise date (month level)
        // and the remaining suffix starts with a time override or duration.
        // If so, expand to individual days so each gets the suffix applied.
        if ((pos < dateLim || parsedSuffix != null) && !hasDatePrecision(sink, 0, sink.length())) {
            boolean hasSuffixTime = pos < dateLim && seq.charAt(pos) == 'T'
                    && pos + 1 < dateLim && Chars.isAsciiDigit(seq.charAt(pos + 1));
            boolean hasSuffixDuration = pos == dateLim;
            assert !hasSuffixDuration || parsedSuffix != null;
            if (hasSuffixTime || hasSuffixDuration) {
                boolean isExpanded = expandImpreciseDateInBracket(
                        timestampDriver, configuration, checks, seq, pos, dateLim, parsedSuffix, errorPos, out,
                        sink, isDurationAfterCalendar(pendingSteps), isDayFilterPending(pendingSteps), mergeRange, pendingSteps
                );
                if (isExpanded) {
                    sink.clear(startLen);
                    return;
                }
            }
        }
        // Note: sink always has content here (at minimum the expanded bracket value)
        sink.put(seq, pos, dateLim);
        parseExpandedInterval(timestampDriver, configuration, checks, sink, errorPos, out,
                isDurationAfterCalendar(pendingSteps), isDayFilterPending(pendingSteps), mergeRange, pendingSteps, "Bracket expansion", parsedSuffix);
        sink.clear(startLen);
    }

    /**
     * Parses a day filter specification and returns a bitmask of allowed days.
     * Supported formats:
     * <ul>
     *   <li>{@code workday} or {@code wd} - Monday through Friday</li>
     *   <li>{@code weekend} - Saturday and Sunday</li>
     *   <li>{@code Mon}, {@code Tue}, {@code Wed}, {@code Thu}, {@code Fri}, {@code Sat}, {@code Sun} - specific day</li>
     *   <li>{@code Mon,Wed,Fri} - comma-separated list of days</li>
     * </ul>
     *
     * @param seq      the input string
     * @param lo       start index of day filter spec (after '#')
     * @param hi       end index of day filter spec
     * @param position position for error reporting
     * @return bitmask of allowed days (bit 0 = Monday, bit 6 = Sunday)
     * @throws SqlException if the day filter spec is invalid
     */
    private static int parseDayFilter(CharSequence seq, int lo, int hi, int position) throws SqlException {
        if (lo >= hi) {
            throw SqlException.$(position, "Empty day filter after '#'");
        }

        // Check for keywords first based on length
        int len = hi - lo;
        if (len == 2) {
            // wd
            if ((seq.charAt(lo) | 32) == 'w' && (seq.charAt(lo + 1) | 32) == 'd') {
                return DAY_FILTER_WORKDAY;
            }
        } else if (len == 7) {
            // workday or weekend
            if ((seq.charAt(lo) | 32) == 'w'
                    && (seq.charAt(lo + 1) | 32) == 'o'
                    && (seq.charAt(lo + 2) | 32) == 'r'
                    && (seq.charAt(lo + 3) | 32) == 'k'
                    && (seq.charAt(lo + 4) | 32) == 'd'
                    && (seq.charAt(lo + 5) | 32) == 'a'
                    && (seq.charAt(lo + 6) | 32) == 'y') {
                return DAY_FILTER_WORKDAY;
            }
            if ((seq.charAt(lo) | 32) == 'w'
                    && (seq.charAt(lo + 1) | 32) == 'e'
                    && (seq.charAt(lo + 2) | 32) == 'e'
                    && (seq.charAt(lo + 3) | 32) == 'k'
                    && (seq.charAt(lo + 4) | 32) == 'e'
                    && (seq.charAt(lo + 5) | 32) == 'n'
                    && (seq.charAt(lo + 6) | 32) == 'd') {
                return DAY_FILTER_WEEKEND;
            }
        }

        // Parse comma-separated day names
        int mask = 0;
        int start = lo;
        for (int i = lo; i <= hi; i++) {
            char c = i < hi ? seq.charAt(i) : ',';
            if (c == ',') {
                if (i > start) {
                    int dayBit = parseSingleDay(seq, start, i, position);
                    mask |= dayBit;
                }
                start = i + 1;
            }
        }

        if (mask == 0) {
            throw SqlException.$(position, "Invalid day filter: ").put(seq, lo, hi);
        }

        return mask;
    }

    /**
     * Parses a fully-expanded interval string (no brackets) and appends the result to the output
     * in 2-long format. Union of bracket-expanded intervals is done at the end of parseTickExpr.
     */
    private static void parseExpandedInterval(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int errorPos,
            LongList out,
            boolean isDurationAfterCalendar,
            boolean isDayFiltered,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps,
            String expansion,
            @Nullable ParsedIntervalSuffix parsedSuffix
    ) throws SqlException {
        parseExpandedInterval(
                timestampDriver, configuration, checks, seq, 0, seq.length(), errorPos, out,
                isDurationAfterCalendar, isDayFiltered, mergeRange, pendingSteps, expansion, parsedSuffix
        );
    }

    private static void parseExpandedInterval(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int lo,
            int lim,
            int errorPos,
            LongList out,
            boolean isDurationAfterCalendar,
            boolean isDayFiltered,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps,
            String expansion,
            @Nullable ParsedIntervalSuffix parsedSuffix
    ) throws SqlException {
        assert mergeRange != null;
        final int durationMode;
        if (!isDurationAfterCalendar) {
            durationMode = mergeRange.isAnyFormatDateOnly
                    ? DURATION_ANY_FORMAT_ONLY
                    : DURATION_APPLY;
        } else {
            durationMode = mergeRange.isDurationValidated ? DURATION_SKIP : DURATION_VALIDATE_ONLY;
        }
        parseExpandedInterval(timestampDriver, configuration, checks, seq, lo, lim, errorPos, out, durationMode, isDayFiltered, mergeRange, pendingSteps, expansion, parsedSuffix);
    }

    private static void parseExpandedInterval(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence seq,
            int seqLo,
            int seqLim,
            int errorPos,
            LongList out,
            int durationMode,
            boolean isDayFiltered,
            MergeRange mergeRange,
            @Nullable PendingSteps pendingSteps,
            String expansion,
            @Nullable ParsedIntervalSuffix parsedSuffix
    ) throws SqlException {
        mergeRange.checkWorkUnit(errorPos);
        if (parseIntervalWithSuffix(
                timestampDriver,
                seq,
                seqLo,
                seqLim,
                errorPos,
                out,
                IntervalOperation.INTERSECT,
                durationMode,
                parsedSuffix,
                mergeRange,
                mergeRange.circuitBreaker
        )) {
            mergeRange.isDurationValidated = true;
        }
        int idx = out.size() - 4;
        final char periodType = decodePeriodType(out, idx);
        final int repeatCount = periodType != PeriodType.NONE ? decodePeriodCount(out, idx) : 1;
        final long intervalLimit = repeatCount > 1 ? effectiveIntervalLimit(configuration, checks) : -1L;
        final boolean hasPendingTz = intervalLimit >= 0 && hasPendingTimezone(pendingSteps);
        final long maxCount = intervalLimit < 0
                ? -1L
                : repeatingIntervalMaxCount(
                intervalLimit,
                isDayFiltered || hasPendingTz || hasPendingClip(pendingSteps)
        );
        final boolean hasOwnRepeatScope = pendingSteps != null
                && mergeRange.ownMergeRangeDepth == 0
                && (pendingSteps.isLocalDeferred() || pendingSteps.exchangeSchedule != null);
        if (intervalLimit >= 0) {
            final boolean hasUnflushedListCalendar = mergeRange.ownMergeRangeDepth == 0
                    && mergeRange.listExchangeSchedule != null
                    && !mergeRange.hasCalendarMergedPrefix;
            if (!hasOwnRepeatScope
                    && !hasUnflushedListCalendar
                    && (idx - mergeRange.mergedLim) / 2 >= mergeRange.cachedMergeThreshold(configuration)
                    && isRepeatCapScanNeeded(timestampDriver, out, idx, maxCount)) {
                final long w0 = out.getQuick(idx);
                final long w1 = out.getQuick(idx + 1);
                final long w2 = out.getQuick(idx + 2);
                final long w3 = out.getQuick(idx + 3);
                final int savedIdx = idx;
                out.setPos(savedIdx);
                // Skip PendingSteps owning no intervals before savedIdx (such as the current
                // slot's slotSteps) so applyLocalSteps() does not resolve its timezone early.
                PendingSteps preSteps = pendingSteps;
                while (preSteps != null && preSteps.lo >= savedIdx) {
                    preSteps = preSteps.parent;
                }
                mergeIncrementally(timestampDriver, configuration, checks, out, preSteps, mergeRange, errorPos, expansion);
                idx = out.size();
                for (PendingSteps s = pendingSteps; s != preSteps; s = s.parent) {
                    s.lo = idx;
                    if (s.deferredLo == savedIdx) {
                        s.deferredLo = idx;
                    }
                }
                // mergeIncrementally() only compacts out, so capacity already covers idx + 4.
                out.add(w0);
                out.add(w1);
                out.add(w2);
                out.add(w3);
            }
            checkRepeatingIntervalCap(
                    timestampDriver,
                    out,
                    idx,
                    idx,
                    intervalLimit,
                    maxCount,
                    out,
                    hasOwnRepeatScope ? idx : mergeRange.mergeBase,
                    idx,
                    hasPendingTz,
                    mergeRange.circuitBreaker,
                    errorPos,
                    expansion
            );
        }
        checkEncodedRepeatWorkUnits(mergeRange, out, errorPos);
        if (intervalLimit >= 0 && repeatCount > incrementalMergeThreshold(configuration)) {
            assert pendingSteps != null;
            expandIntervalRepeatChunked(
                    timestampDriver,
                    configuration,
                    checks,
                    out,
                    idx,
                    intervalLimit,
                    pendingSteps,
                    mergeRange,
                    errorPos,
                    expansion
            );
            return;
        }
        applyLastEncodedInterval(timestampDriver, out);
    }

    private static boolean parseIntervalSuffix(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            short operation,
            int durationMode,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        // parseIntervalWithSuffix() handles DURATION_VALIDATE_ONLY and DURATION_SKIP via a non-null parsedSuffix.
        assert durationMode == DURATION_APPLY || durationMode == DURATION_ANY_FORMAT_ONLY;
        int writeIndex = out.size();
        int pos0 = 0, pos1 = 0, pos2 = 0;
        int p = -1;
        for (int i = lo; i < lim; i++) {
            if (((i - lo) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > lo) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (seq.charAt(i) == ';') {
                if (p > 1) {
                    throw SqlException.$(position, "Invalid interval format (too many semicolons): ").put(seq, lo, lim);
                }
                switch (++p) {
                    case 0 -> pos0 = i;
                    case 1 -> pos1 = i;
                    case 2 -> pos2 = i;
                }
            }
        }

        switch (p) {
            case -1:
                if (durationMode == DURATION_ANY_FORMAT_ONLY) {
                    // Date+time validated in the context of a list duration handled separately
                    // (point-in-time list, bare calendar, or repeating fallback): reuse parseRange()
                    // with DURATION_SKIP so the date+time grammar matches an active day with a
                    // duration (parseInterval -> parseAnyFormat) without applying duration arithmetic.
                    return parseRange(timestampDriver, seq, lo, lim, lim, position, operation, out, DURATION_SKIP, circuitBreaker);
                }
                // no semicolons, just date part, which can be the interval in itself
                try {
                    timestampDriver.parseInterval(seq, lo, lim, operation, out);
                    break;
                } catch (NumericException ignore) {
                    // this must be a date then?
                }

                try {
                    long timestamp = timestampDriver.parseFloor(seq, lo, lim);
                    encodeInterval(timestamp, timestamp, operation, out);
                    break;
                } catch (NumericException e) {
                    try {
                        final long timestamp = Numbers.parseLong(seq);
                        encodeInterval(timestamp, timestamp, operation, out);
                        break;
                    } catch (NumericException e2) {
                        throw SqlException.$(position, "Invalid date: ").put(seq, lo, lim);
                    }
                }
            case 0:
                // single semicolon, expect a period format after date
                return parseRange(
                        timestampDriver,
                        seq,
                        lo,
                        pos0,
                        lim,
                        position,
                        operation,
                        out,
                        DURATION_APPLY,
                        circuitBreaker
                );
            case 2:
                // 2018-01-10T10:30:00.000Z;30m;2d;2
                // means 10:30-11:00 every second day starting 2018-01-10
                int period;
                try {
                    period = Numbers.parseInt(seq, pos1 + 1, pos2 - 1);
                } catch (NumericException e) {
                    throw SqlException.$(position, "Period not a number");
                }
                int count;
                try {
                    count = Numbers.parseInt(seq, pos2 + 1, lim);
                } catch (NumericException e) {
                    throw SqlException.$(position, "Count not a number");
                }
                if (count < 1) {
                    throw SqlException.$(position, "Count must be positive");
                }

                parseRange(timestampDriver, seq, lo, pos0, pos1, position, operation, out, DURATION_APPLY, circuitBreaker);
                char type = seq.charAt(pos2 - 1);
                long low = decodeIntervalLo(out, writeIndex);
                long hi = decodeIntervalHi(out, writeIndex);

                replaceHiLoInterval(low, hi, period, type, count, operation, out);
                switch (type) {
                    case PeriodType.YEAR:
                    case PeriodType.MONTH:
                    case PeriodType.HOUR:
                    case PeriodType.MINUTE:
                    case PeriodType.SECOND:
                    case PeriodType.DAY:
                        break;
                    default:
                        throw SqlException.$(position, "Unknown period: ").put(type).put(" at ").put(p - 1);
                }
                break;
            default:
                throw SqlException.$(position, "Invalid interval format: ").put(seq, lo, lim);
        }
        return false;
    }

    /**
     * Parses a date/time slice {@code dateSeq[dateLo, dateLim)} together with an optional trailing
     * {@code ';...'} suffix held in {@code parsedSuffix}. The first leaf parses and folds the suffix
     * once while applying it in the exact error-precedence order of {@link #parseIntervalSuffix};
     * subsequent leaves apply the folded suffix directly without copying or scanning the suffix text.
     */
    private static boolean parseIntervalWithSuffix(
            TimestampDriver timestampDriver,
            CharSequence dateSeq,
            int dateLo,
            int dateLim,
            int position,
            LongList out,
            short operation,
            int durationMode,
            @Nullable ParsedIntervalSuffix parsedSuffix,
            MergeRange mergeRange,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        if (parsedSuffix == null) {
            return parseIntervalSuffix(timestampDriver, dateSeq, dateLo, dateLim, position, out, operation, durationMode, circuitBreaker);
        }
        assert parsedSuffix.semicolonPos >= 0;
        assert durationMode != DURATION_ANY_FORMAT_ONLY;
        if (durationMode == DURATION_SKIP) {
            // compileDurationParts() or leaf 1's DURATION_VALIDATE_ONLY already validated the duration.
            return parseRange(timestampDriver, dateSeq, dateLo, dateLim, dateLim, position, operation, out, DURATION_SKIP, circuitBreaker);
        }
        if (parsedSuffix.isParsed) {
            assert durationMode == DURATION_APPLY;
            final int writeIndex = out.size();
            parseRangeWithSuffix(
                    timestampDriver, dateSeq, dateLo, dateLim,
                    null, 0, 0,
                    position, operation, out, DURATION_APPLY, parsedSuffix, true, mergeRange, circuitBreaker
            );
            if (parsedSuffix.periodType != PeriodType.NONE) {
                final long low = decodeIntervalLo(out, writeIndex);
                final long hi = decodeIntervalHi(out, writeIndex);
                replaceHiLoInterval(low, hi, parsedSuffix.period, parsedSuffix.periodType, parsedSuffix.count, operation, out);
            }
            return false;
        }
        if (parsedSuffix.hasPreParsedRepeat) {
            assert durationMode == DURATION_APPLY;
            final int writeIndex = out.size();
            parseRangeWithSuffix(
                    timestampDriver, dateSeq, dateLo, dateLim,
                    parsedSuffix.seq, parsedSuffix.semicolonPos + 1, parsedSuffix.lim,
                    position, operation, out, DURATION_APPLY, parsedSuffix, false, mergeRange, circuitBreaker
            );
            final long low = decodeIntervalLo(out, writeIndex);
            final long hi = decodeIntervalHi(out, writeIndex);
            replaceHiLoInterval(low, hi, parsedSuffix.period, parsedSuffix.periodType, parsedSuffix.count, operation, out);
            parsedSuffix.isParsed = true;
            return false;
        }

        final CharSequence sufSeq = parsedSuffix.seq;
        final int pos0 = parsedSuffix.semicolonPos;
        final int sufLim = parsedSuffix.lim;
        int pos1 = 0;
        int pos2 = 0;
        int p = 0;
        for (int i = pos0 + 1; i < sufLim; i++) {
            if (((i - pos0) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (sufSeq.charAt(i) == ';') {
                if (p > 1) {
                    throw SqlException.$(position, "Invalid interval format (too many semicolons): ")
                            .put(dateSeq, dateLo, dateLim)
                            .put(sufSeq, pos0, sufLim);
                }
                if (++p == 1) {
                    pos1 = i;
                } else {
                    assert p == 2;
                    pos2 = i;
                }
            }
        }

        switch (p) {
            case 0 -> {
                final boolean isValidated = parseRangeWithSuffix(
                        timestampDriver, dateSeq, dateLo, dateLim,
                        sufSeq, pos0 + 1, sufLim,
                        position, operation, out, durationMode, parsedSuffix, false, mergeRange, circuitBreaker
                );
                if (durationMode == DURATION_APPLY) {
                    parsedSuffix.periodType = PeriodType.NONE;
                    parsedSuffix.isParsed = true;
                }
                return isValidated;
            }
            case 2 -> {
                assert durationMode == DURATION_APPLY;
                final int period;
                try {
                    period = Numbers.parseInt(sufSeq, pos1 + 1, pos2 - 1);
                } catch (NumericException e) {
                    throw SqlException.$(position, "Period not a number");
                }
                final int count;
                try {
                    count = Numbers.parseInt(sufSeq, pos2 + 1, sufLim);
                } catch (NumericException e) {
                    throw SqlException.$(position, "Count not a number");
                }
                if (count < 1) {
                    throw SqlException.$(position, "Count must be positive");
                }

                final int writeIndex = out.size();
                parseRangeWithSuffix(
                        timestampDriver, dateSeq, dateLo, dateLim,
                        sufSeq, pos0 + 1, pos1,
                        position, operation, out, DURATION_APPLY, parsedSuffix, false, mergeRange, circuitBreaker
                );
                final char type = sufSeq.charAt(pos2 - 1);
                final long low = decodeIntervalLo(out, writeIndex);
                final long hi = decodeIntervalHi(out, writeIndex);
                replaceHiLoInterval(low, hi, period, type, count, operation, out);
                if (!isRepeatPeriodType(type)) {
                    throw SqlException.$(position, "Unknown period: ").put(type).put(" at ").put(p - 1);
                }
                parsedSuffix.period = period;
                parsedSuffix.periodType = type;
                parsedSuffix.count = count;
                parsedSuffix.isParsed = true;
                return false;
            }
            default -> throw SqlException.$(position, "Invalid interval format: ")
                    .put(dateSeq, dateLo, dateLim)
                    .put(sufSeq, pos0, sufLim);
        }
    }

    /**
     * Parses a month-level date (YYYY-MM) and returns the year, month, and
     * last day of that month packed into a single long, or -1 if the text
     * does not match the expected format.
     * <p>
     * Encoding: {@code (year << 16) | (month << 8) | lastDay}.
     * Callers extract values via bit shifts.
     */
    private static long parseMonthLevelDate(CharSequence seq, int lo, int hi) {
        int firstHyphenPos = -1;
        int hyphenCount = 0;
        for (int j = lo; j < hi; j++) {
            if (seq.charAt(j) == '-') {
                if (firstHyphenPos < 0) {
                    firstHyphenPos = j;
                }
                hyphenCount++;
            }
        }
        if (hyphenCount != 1 || firstHyphenPos <= lo) {
            return -1;
        }
        int year;
        int month;
        try {
            year = Numbers.parseInt(seq, lo, firstHyphenPos);
            month = Numbers.parseInt(seq, firstHyphenPos + 1, hi);
        } catch (NumericException e) {
            return -1;
        }
        if (month < 1 || month > 12) {
            return -1;
        }
        int lastDay = CommonUtils.getDaysPerMonth(month, CommonUtils.isLeapYear(year));
        return ((long) year << 16) | ((long) month << 8) | lastDay;
    }

    /**
     * Parses a date followed by a duration, seq[lo, p) and seq(p, lim), into the interval from the
     * start of the date as long as the duration. With {@link #DURATION_SKIP}, the date keeps its
     * own extent (the interval that parseInterval() reads, or else the point in time that
     * parseAnyFormat() reads, see PendingSteps.isDurationAfterCalendar) without scanning or
     * applying any duration.
     */
    private static boolean parseRange(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int lo,
            int p,
            int lim,
            int position,
            short operation,
            LongList out,
            int durationMode,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        assert durationMode == DURATION_APPLY || durationMode == DURATION_SKIP;
        try {
            int index = out.size();
            timestampDriver.parseInterval(seq, lo, p, operation, out);
            if (durationMode == DURATION_APPLY) {
                long low = decodeIntervalLo(out, index);
                long endExclusive;
                try {
                    endExclusive = addDuration(timestampDriver, low, seq, p + 1, lim, position, circuitBreaker);
                } catch (SqlException | CairoException e) {
                    out.setPos(index);
                    throw e;
                }
                long intervalLo = resolveDurationLo(low, endExclusive);
                long intervalHi = resolveDurationHi(low, endExclusive);
                replaceHiLoInterval(intervalLo, intervalHi, operation, out);
                return false;
            }
            return false;
        } catch (NumericException ignore) {
            // try date instead
        }
        try {
            long loMicros = timestampDriver.parseAnyFormat(seq, lo, p);
            if (durationMode == DURATION_APPLY) {
                long endExclusive = addDuration(timestampDriver, loMicros, seq, p + 1, lim, position, circuitBreaker);
                long intervalLo = resolveDurationLo(loMicros, endExclusive);
                long intervalHi = resolveDurationHi(loMicros, endExclusive);
                encodeInterval(intervalLo, intervalHi, operation, out);
                return false;
            }
            encodeInterval(loMicros, loMicros, operation, out);
            return false;
        } catch (NumericException e) {
            throw SqlException.$(position, "Invalid date: ").put(seq, lo, p);
        }
    }

    private static boolean parseRangeWithSuffix(
            TimestampDriver timestampDriver,
            CharSequence dateSeq,
            int dateLo,
            int dateLim,
            @Nullable CharSequence durSeq,
            int durLo,
            int durLim,
            int position,
            short operation,
            LongList out,
            int durationMode,
            ParsedIntervalSuffix parsedSuffix,
            boolean isApplyParsed,
            MergeRange mergeRange,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        assert durationMode == DURATION_APPLY || durationMode == DURATION_VALIDATE_ONLY;
        try {
            final int index = out.size();
            timestampDriver.parseInterval(dateSeq, dateLo, dateLim, operation, out);
            if (durationMode == DURATION_APPLY) {
                final long low = decodeIntervalLo(out, index);
                final long endExclusive;
                try {
                    if (isApplyParsed) {
                        if (parsedSuffix.variableStepCount > 1) {
                            mergeRange.checkAdditionalWorkUnits(parsedSuffix.variableStepCount - 1, position);
                        }
                        endExclusive = parsedSuffix.applyDuration(timestampDriver, low, position, circuitBreaker);
                    } else {
                        endExclusive = parsedSuffix.parseAndApplyDuration(
                                timestampDriver, low, durSeq, durLo, durLim, position, mergeRange, 0, circuitBreaker
                        );
                    }
                } catch (SqlException | CairoException e) {
                    out.setPos(index);
                    throw e;
                }
                replaceHiLoInterval(resolveDurationLo(low, endExclusive), resolveDurationHi(low, endExclusive), operation, out);
                return false;
            }
            try {
                validateDuration(timestampDriver, durSeq, durLo, durLim, position, circuitBreaker);
            } catch (SqlException | CairoException e) {
                out.setPos(index);
                throw e;
            }
            return true;
        } catch (NumericException ignore) {
            // try date instead
        }
        try {
            final long loMicros = timestampDriver.parseAnyFormat(dateSeq, dateLo, dateLim);
            if (durationMode == DURATION_APPLY) {
                final long endExclusive;
                if (isApplyParsed) {
                    if (parsedSuffix.variableStepCount > 1) {
                        mergeRange.checkAdditionalWorkUnits(parsedSuffix.variableStepCount - 1, position);
                    }
                    endExclusive = parsedSuffix.applyDuration(timestampDriver, loMicros, position, circuitBreaker);
                } else {
                    endExclusive = parsedSuffix.parseAndApplyDuration(
                            timestampDriver, loMicros, durSeq, durLo, durLim, position, mergeRange, 0, circuitBreaker
                    );
                }
                encodeInterval(resolveDurationLo(loMicros, endExclusive), resolveDurationHi(loMicros, endExclusive), operation, out);
                return false;
            }
            validateDuration(timestampDriver, durSeq, durLo, durLim, position, circuitBreaker);
            encodeInterval(loMicros, loMicros, operation, out);
            return true;
        } catch (NumericException e) {
            throw SqlException.$(position, "Invalid date: ").put(dateSeq, dateLo, dateLim);
        }
    }

    /**
     * Parses a single day name and returns its bitmask.
     *
     * @param seq      the input string
     * @param lo       start index
     * @param hi       end index
     * @param position position for error reporting
     * @return bitmask for the day (single bit set)
     * @throws SqlException if the day name is invalid
     */
    private static int parseSingleDay(CharSequence seq, int lo, int hi, int position) throws SqlException {
        int len = hi - lo;
        switch (len) {
            case 3:
                // Mon, Tue, Wed, Thu, Fri, Sat, Sun
                char c0 = (char) (seq.charAt(lo) | 32);
                char c1 = (char) (seq.charAt(lo + 1) | 32);
                char c2 = (char) (seq.charAt(lo + 2) | 32);
                if (c0 == 'm' && c1 == 'o' && c2 == 'n') return 1 << (MONDAY - 1);
                if (c0 == 't' && c1 == 'u' && c2 == 'e') return 1 << (TUESDAY - 1);
                if (c0 == 'w' && c1 == 'e' && c2 == 'd') return 1 << (WEDNESDAY - 1);
                if (c0 == 't' && c1 == 'h' && c2 == 'u') return 1 << (THURSDAY - 1);
                if (c0 == 'f' && c1 == 'r' && c2 == 'i') return 1 << (FRIDAY - 1);
                if (c0 == 's' && c1 == 'a' && c2 == 't') return 1 << (SATURDAY - 1);
                if (c0 == 's' && c1 == 'u' && c2 == 'n') return 1 << (SUNDAY - 1);
                break;
            case 6:
                // Monday, Friday, Sunday
                if ((seq.charAt(lo) | 32) == 'm'
                        && (seq.charAt(lo + 1) | 32) == 'o'
                        && (seq.charAt(lo + 2) | 32) == 'n'
                        && (seq.charAt(lo + 3) | 32) == 'd'
                        && (seq.charAt(lo + 4) | 32) == 'a'
                        && (seq.charAt(lo + 5) | 32) == 'y') {
                    return 1 << (MONDAY - 1);
                }
                if ((seq.charAt(lo) | 32) == 'f'
                        && (seq.charAt(lo + 1) | 32) == 'r'
                        && (seq.charAt(lo + 2) | 32) == 'i'
                        && (seq.charAt(lo + 3) | 32) == 'd'
                        && (seq.charAt(lo + 4) | 32) == 'a'
                        && (seq.charAt(lo + 5) | 32) == 'y') {
                    return 1 << (FRIDAY - 1);
                }
                if ((seq.charAt(lo) | 32) == 's'
                        && (seq.charAt(lo + 1) | 32) == 'u'
                        && (seq.charAt(lo + 2) | 32) == 'n'
                        && (seq.charAt(lo + 3) | 32) == 'd'
                        && (seq.charAt(lo + 4) | 32) == 'a'
                        && (seq.charAt(lo + 5) | 32) == 'y') {
                    return 1 << (SUNDAY - 1);
                }
                break;
            case 7:
                // Tuesday
                if ((seq.charAt(lo) | 32) == 't'
                        && (seq.charAt(lo + 1) | 32) == 'u'
                        && (seq.charAt(lo + 2) | 32) == 'e'
                        && (seq.charAt(lo + 3) | 32) == 's'
                        && (seq.charAt(lo + 4) | 32) == 'd'
                        && (seq.charAt(lo + 5) | 32) == 'a'
                        && (seq.charAt(lo + 6) | 32) == 'y') {
                    return 1 << (TUESDAY - 1);
                }
                break;
            case 8:
                // Thursday, Saturday
                if ((seq.charAt(lo) | 32) == 't'
                        && (seq.charAt(lo + 1) | 32) == 'h'
                        && (seq.charAt(lo + 2) | 32) == 'u'
                        && (seq.charAt(lo + 3) | 32) == 'r'
                        && (seq.charAt(lo + 4) | 32) == 's'
                        && (seq.charAt(lo + 5) | 32) == 'd'
                        && (seq.charAt(lo + 6) | 32) == 'a'
                        && (seq.charAt(lo + 7) | 32) == 'y') {
                    return 1 << (THURSDAY - 1);
                }
                if ((seq.charAt(lo) | 32) == 's'
                        && (seq.charAt(lo + 1) | 32) == 'a'
                        && (seq.charAt(lo + 2) | 32) == 't'
                        && (seq.charAt(lo + 3) | 32) == 'u'
                        && (seq.charAt(lo + 4) | 32) == 'r'
                        && (seq.charAt(lo + 5) | 32) == 'd'
                        && (seq.charAt(lo + 6) | 32) == 'a'
                        && (seq.charAt(lo + 7) | 32) == 'y') {
                    return 1 << (SATURDAY - 1);
                }
                break;
            case 9:
                // Wednesday
                if ((seq.charAt(lo) | 32) == 'w'
                        && (seq.charAt(lo + 1) | 32) == 'e'
                        && (seq.charAt(lo + 2) | 32) == 'd'
                        && (seq.charAt(lo + 3) | 32) == 'n'
                        && (seq.charAt(lo + 4) | 32) == 'e'
                        && (seq.charAt(lo + 5) | 32) == 's'
                        && (seq.charAt(lo + 6) | 32) == 'd'
                        && (seq.charAt(lo + 7) | 32) == 'a'
                        && (seq.charAt(lo + 8) | 32) == 'y') {
                    return 1 << (WEDNESDAY - 1);
                }
                break;
        }
        throw SqlException.$(position, "Invalid day name: ").put(seq, lo, hi);
    }

    private static void releaseOversizedScratch(FiberLocal<LongList> local, LongList list) {
        list.clear();
        if (list.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            local.removeAndFree();
        }
    }

    /**
     * Appends the first expanded leaf of a numeric-bracketed date prefix {@code date[dateLo, dateHi)}
     * into an empty {@code sink}. Returns {@code true} when every bracket group is a well-formed
     * numeric expansion within {@code maxBracketDepth}; otherwise clears {@code sink} and returns
     * {@code false}.
     */
    private static boolean tryAppendFirstBracketDate(
            CharSequence date,
            int dateLo,
            int dateHi,
            int maxBracketDepth,
            StringSink sink
    ) {
        assert sink.isEmpty();
        int pos = dateLo;
        int depth = 0;
        while (pos < dateHi) {
            final int bracketStart = Chars.indexOf(date, pos, dateHi, '[');
            if (bracketStart < 0) {
                sink.put(date, pos, dateHi);
                break;
            }
            if (++depth > maxBracketDepth) {
                sink.clear();
                return false;
            }
            final int bracketEnd = Chars.indexOf(date, bracketStart + 1, dateHi, ']');
            if (bracketEnd < 0) {
                sink.clear();
                return false;
            }
            // Reject nested '[' or time-list ':' inside a date bracket
            for (int j = bracketStart + 1; j < bracketEnd; j++) {
                final char ch = date.charAt(j);
                if (ch == '[' || ch == ':') {
                    sink.clear();
                    return false;
                }
            }
            sink.put(date, pos, bracketStart);
            final int afterPrefixLen = sink.length();
            final int padWidth = determinePadWidth(sink);
            int i = bracketStart + 1;
            while (i < bracketEnd && Chars.isAsciiWhitespace(date.charAt(i))) {
                i++;
            }
            final int numStart = i;
            while (i < bracketEnd && Chars.isAsciiDigit(date.charAt(i))) {
                i++;
            }
            if (numStart == i) {
                sink.clear();
                return false;
            }
            final int value;
            try {
                value = Numbers.parseInt(date, numStart, i);
            } catch (NumericException e) {
                sink.clear();
                return false;
            }
            if (afterPrefixLen > 0 && sink.charAt(afterPrefixLen - 1) == 'T' && value >= 100) {
                sink.clear();
                return false;
            }
            while (i < bracketEnd && Chars.isAsciiWhitespace(date.charAt(i))) {
                i++;
            }
            if (i + 1 < bracketEnd && date.charAt(i) == '.' && date.charAt(i + 1) == '.') {
                i += 2;
                while (i < bracketEnd && Chars.isAsciiWhitespace(date.charAt(i))) {
                    i++;
                }
                final int endStart = i;
                while (i < bracketEnd && Chars.isAsciiDigit(date.charAt(i))) {
                    i++;
                }
                if (endStart == i) {
                    sink.clear();
                    return false;
                }
                final int rangeEnd;
                try {
                    rangeEnd = Numbers.parseInt(date, endStart, i);
                } catch (NumericException e) {
                    sink.clear();
                    return false;
                }
                if (rangeEnd < value) {
                    sink.clear();
                    return false;
                }
            }
            appendPaddedInt(sink, value, padWidth);
            pos = bracketEnd + 1;
        }
        // Month-level bracketed dates (e.g. "2024-[01..12]") expand to days 01..DD via
        // expandImpreciseDateInBracket(); append "-01" so validateTimeSuffix() checks the
        // time suffix against day 1 without failing on "YYYY-MMT..." or expanding 31 days.
        if (!hasDatePrecision(sink, 0, sink.length())
                && parseMonthLevelDate(sink, 0, sink.length()) >= 0) {
            sink.put("-01");
        }
        return true;
    }

    private static boolean canTimezoneDropRepeat(
            TimestampDriver timestampDriver,
            long lo,
            long hi,
            int period,
            char periodType,
            int count,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules
    ) {
        final long fixedOffset;
        if (tzRules != null) {
            if (!tzRules.hasFixedOffset()) {
                return true;
            }
            fixedOffset = tzRules.getOffset(0);
        } else {
            assert numericTzOffset != Long.MIN_VALUE;
            fixedOffset = numericTzOffset;
        }
        if (fixedOffset == 0 || period == 0) {
            return false;
        }
        if (fixedOffset > 0) {
            return computeRepeatSeriesBound(timestampDriver, lo, hi, period, periodType, count, true, false)
                    < Long.MIN_VALUE + 1 + fixedOffset;
        }
        return computeRepeatSeriesBound(timestampDriver, lo, hi, period, periodType, count, false, false)
                > Long.MAX_VALUE + fixedOffset;
    }

    private static long effectiveIntervalLimit(CairoConfiguration configuration, int checks) {
        if ((checks & TICK_CHECK_INTERVAL_LIMIT) != 0) {
            return configuration.getSqlIntervalMaxIntervalsAfterMerge();
        }
        if ((checks & TICK_CHECK_LENIENT_INTERVAL_LIMIT) != 0) {
            return LENIENT_INTERVAL_LIMIT_MULTIPLIER * configuration.getSqlIntervalMaxIntervalsAfterMerge();
        }
        return -1L;
    }

    private static boolean hasIntervalLimitCheck(int checks) {
        return (checks & (TICK_CHECK_INTERVAL_LIMIT | TICK_CHECK_LENIENT_INTERVAL_LIMIT)) != 0;
    }

    private static boolean hasPendingClip(@Nullable PendingSteps steps) {
        for (PendingSteps s = steps; s != null; s = s.parent) {
            if (s.isClipped) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasPendingTimezone(@Nullable PendingSteps steps) {
        for (PendingSteps s = steps; s != null; s = s.parent) {
            if (s.tzLo >= 0 || s.hasParsedTz) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDayFilterPending(@Nullable PendingSteps steps) {
        for (PendingSteps s = steps; s != null; s = s.parent) {
            if (s.isDayFiltered) {
                return true;
            }
        }
        return false;
    }

    private static long minPeriodSpan(TimestampDriver timestampDriver, char periodType, int period) {
        if (period == Integer.MIN_VALUE) {
            return Long.MAX_VALUE;
        }
        final int absPeriod = Math.abs(period);
        final long step = switch (periodType) {
            case PeriodType.SECOND -> DateExpressionEvaluator.safeAdd(timestampDriver, 0, 's', absPeriod);
            case PeriodType.MINUTE -> DateExpressionEvaluator.safeAdd(timestampDriver, 0, 'm', absPeriod);
            case PeriodType.HOUR -> DateExpressionEvaluator.safeAdd(timestampDriver, 0, 'h', absPeriod);
            case PeriodType.DAY -> DateExpressionEvaluator.safeAdd(timestampDriver, 0, 'd', absPeriod);
            case PeriodType.MONTH -> absPeriod > Integer.MAX_VALUE / 28
                    ? Numbers.LONG_NULL
                    : DateExpressionEvaluator.safeAdd(timestampDriver, 0, 'd', 28 * absPeriod);
            default -> {
                assert periodType == PeriodType.YEAR;
                yield absPeriod > Integer.MAX_VALUE / 365
                        ? Numbers.LONG_NULL
                        : DateExpressionEvaluator.safeAdd(timestampDriver, 0, 'd', 365 * absPeriod);
            }
        };
        return step == Numbers.LONG_NULL ? Long.MAX_VALUE : step;
    }

    private static long repeatingIntervalMaxCount(long intervalLimit, boolean hasDropSource) {
        if (intervalLimit < 0) {
            return -1L;
        }
        return hasDropSource ? (DROPPED_INTERVAL_LIMIT_MULTIPLIER + 1L) * intervalLimit : intervalLimit;
    }

    private static TimeZoneRules resolveNamedTimeZone(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence tz,
            int tzLo,
            int tzHi,
            int position
    ) throws SqlException {
        final DateLocale dateLocale = configuration.getDefaultDateLocale();
        try {
            return dateLocale.getZoneRules(
                    Numbers.decodeLowInt(dateLocale.matchZone(tz, tzLo, tzHi)),
                    timestampDriver.getTZRuleResolution()
            );
        } catch (NumericException e) {
            throw SqlException.$(position, "invalid timezone: ").put(tz, tzLo, tzHi);
        }
    }

    private static void resolvePendingTimezone(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            PendingSteps steps,
            int position
    ) throws SqlException {
        final MergeRange owner = steps.tzCacheOwner;
        if (owner != null) {
            if (!owner.hasCachedTz) {
                owner.resolveTimezone(timestampDriver, configuration, steps.tzSeq, steps.tzLo, steps.tzHi, position);
            }
            owner.attachCachedOrOwnedTz(steps);
            return;
        }
        final long l = Dates.parseOffset(steps.tzSeq, steps.tzLo, steps.tzHi);
        if (l != Long.MIN_VALUE) {
            steps.numericTzOffset = timestampDriver.fromMinutes(Numbers.decodeLowInt(l));
            steps.tzRules = null;
        } else {
            steps.numericTzOffset = Long.MIN_VALUE;
            steps.tzRules = resolveNamedTimeZone(timestampDriver, configuration, steps.tzSeq, steps.tzLo, steps.tzHi, position);
        }
        steps.hasParsedTz = true;
    }

    // Unions the current merge range, out[mergeBase, size), records the union as the merge watermark
    // of the range, and checks the interval count of the range against the cap. Intervals before the
    // watermark already hold the untouched output of the previous union of the range, so
    // unionAppendedIntervals() sorts only the newly added tail and merges it into them. When
    // mergeRange.isDiscardOnly holds (validateTimeSuffix() with no interval limit check), this
    // drops [mergeBase, size) in O(1) without sorting or retaining scratch intervals.
    private static void unionRange(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            LongList out,
            boolean isAppendedUnion,
            MergeRange mergeRange,
            int errorPos,
            String expansion
    ) throws SqlException {
        final int mergeBase = mergeRange.mergeBase;
        if (mergeRange.isDiscardOnly) {
            assert !hasIntervalLimitCheck(checks);
            out.setPos(mergeBase);
            mergeRange.merged(out);
            return;
        }
        if (mergeRange.hasCalendarMergedPrefix && mergeRange.ownMergeRangeDepth == 0) {
            flushListCalendarTail(
                    timestampDriver,
                    out,
                    mergeBase,
                    mergeRange,
                    effectiveIntervalLimit(configuration, checks),
                    isAppendedUnion,
                    errorPos,
                    expansion,
                    false
            );
            return;
        }
        final int totalBefore = (out.size() - mergeBase) / 2;
        final int pendingBefore = (out.size() - mergeRange.mergedLim) / 2;
        int mergedCount = 0;
        // the steps may drop every new interval, and the union needs at least two intervals
        if (out.size() > mergeBase + 2) {
            mergedCount = unionAppendedIntervals(out, mergeBase, mergeRange.mergedLim);
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                unionRangeMergeIntervalCount.addAndGet(mergedCount);
                if (isAppendedUnion) {
                    staticOwnExtentMergeIntervalCount.addAndGet(mergedCount);
                }
            }
        }
        mergeRange.merged(out);
        final int intervalCount = (out.size() - mergeBase) / 2;
        final long intervalLimit = effectiveIntervalLimit(configuration, checks);
        if (intervalLimit >= 0) {
            mergeRange.lastKnownIntervalLimit = intervalLimit;
            if (intervalCount > intervalLimit) {
                throw tooManyIntervalsException(errorPos, expansion, intervalLimit);
            }
        }
        mergeRange.updateWorkDebt(Math.max(0, mergedCount - pendingBefore), pendingBefore, intervalCount, intervalLimit >= 0 && totalBefore > intervalLimit);
    }

    private static void releaseBracketCache(
            @Nullable ObjectStackPool<BracketExpansionCache> pool,
            @Nullable BracketExpansionCache cache
    ) {
        if (cache != null) {
            assert pool != null;
            pool.release(cache);
        }
    }

    private static void releaseParsedSuffix(
            @Nullable ObjectStackPool<ParsedIntervalSuffix> pool,
            @Nullable ParsedIntervalSuffix suffix
    ) {
        if (suffix != null) {
            assert pool != null;
            pool.release(suffix);
        }
    }

    private static SqlException tooManyIntervalsException(int position, String expansion, long limit) {
        return SqlException.$(position, expansion)
                .put(" produces too many intervals (max ")
                .put(limit).put(')')
                .setTickEvalLimit(true);
    }

    /**
     * Fails with the error of addDuration() on the duration seq[lo, lim), without adding it to a
     * timestamp: it checks a unit as compileDurationParts() does, so no running sum can fail it.
     */
    private static void validateDuration(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            durationValidateCallCount.incrementAndGet();
        }
        int numStart = lo;
        int partCount = 0;
        for (int i = lo; i < lim; i++) {
            if (((i - lo) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > lo) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final char c = seq.charAt(i);
            if ((c == '-' || c == '+') && i == numStart) {
                continue;
            }
            if ((c >= '0' && c <= '9') || c == '_') {
                continue;
            }
            if (i == numStart) {
                throw SqlException.$(position, "Expected number before unit '").put(c).put('\'');
            }
            try {
                Numbers.parseInt(seq, numStart, i);
            } catch (NumericException e) {
                throw SqlException.$(position, "Duration not a number: ").put(seq, numStart, i);
            }
            // add() returns LONG_NULL for a unit that the driver does not add, as addDuration() checks
            if (timestampDriver.add(0, c, 1) == Numbers.LONG_NULL) {
                throw SqlException.$(position, "Invalid duration unit: ").put(c);
            }
            if ((++partCount & ParsedIntervalSuffix.CIRCUIT_BREAKER_PART_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            numStart = i + 1;
        }
        if (numStart < lim) {
            throw SqlException.$(position, "Missing unit at end of duration");
        }
    }

    /**
     * Checks the text after the first ';' of an interval, seq(semicolon, lim), as parseIntervalSuffix()
     * reads it after a date: a duration, or the duration, period and count of a repeating interval. Fails
     * with the error that parseIntervalSuffix() raises for that text, and applies nothing, for the suffix of
     * a range between two points in time, which no interval takes. Without a date, a text with a semicolon
     * count that the grammar does not take reports itself from the first ';'.
     */
    private static void validateDurationSuffix(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int semicolon,
            int lim,
            int position,
            SqlExecutionCircuitBreaker circuitBreaker
    ) throws SqlException {
        int periodSemicolon = -1;
        int countSemicolon = -1;
        for (int i = semicolon + 1; i < lim; i++) {
            if (((i - semicolon) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (seq.charAt(i) == ';') {
                if (periodSemicolon < 0) {
                    periodSemicolon = i;
                } else if (countSemicolon < 0) {
                    countSemicolon = i;
                } else {
                    throw SqlException.$(position, "Invalid interval format (too many semicolons): ").put(seq, semicolon, lim);
                }
            }
        }
        if (periodSemicolon < 0) {
            validateDuration(timestampDriver, seq, semicolon + 1, lim, position, circuitBreaker);
            return;
        }
        if (countSemicolon < 0) {
            throw SqlException.$(position, "Invalid interval format: ").put(seq, semicolon, lim);
        }
        // the last character of the period is its unit
        try {
            Numbers.parseInt(seq, periodSemicolon + 1, countSemicolon - 1);
        } catch (NumericException e) {
            throw SqlException.$(position, "Period not a number");
        }
        final int count;
        try {
            count = Numbers.parseInt(seq, countSemicolon + 1, lim);
        } catch (NumericException e) {
            throw SqlException.$(position, "Count not a number");
        }
        if (count < 1) {
            throw SqlException.$(position, "Count must be positive");
        }
        validateDuration(timestampDriver, seq, semicolon + 1, periodSemicolon, position, circuitBreaker);
        final char periodType = seq.charAt(countSemicolon - 1);
        switch (periodType) {
            case PeriodType.YEAR, PeriodType.MONTH, PeriodType.HOUR, PeriodType.MINUTE, PeriodType.SECOND,
                 PeriodType.DAY -> {
            }
            default -> throw SqlException.$(position, "Unknown period: ").put(periodType).put(" at 1");
        }
    }

    /**
     * Fails on the suffix of a date variable range element, {@code seq[rangeEnd, elementEnd)}, as
     * the expansion of the range fails on it, for a range that adds no interval. It reads that text
     * the way {@link #expandDateVariableRange} reads it, with the same functions, and appends
     * nothing to {@code out}: the day filter or tick calendar after the first '#', then the timezone,
     * the text after the last '@' outside brackets before a ';', up to that '#' or to the end of the
     * element. A range of days appends the suffix to the date of each day, which holds none of '#',
     * '@', '[', ']' and ';', so the searches find what they find there, and a day parses its date
     * with the text up to the timezone, which no date format takes when it is not empty, as it then
     * starts with an '@'. Such a text fails with the date of {@code firstDay}, the first day of the
     * range.
     */
    private static boolean validateRangeElementSuffix(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int rangeEnd,
            int elementEnd,
            boolean isPointInTimeRange,
            long firstDay,
            int errorPos,
            LongList out,
            StringSink sink
    ) throws SqlException {
        // the day filter or tick calendar after the first '#', then the timezone before it, as the
        // expansion reads them
        boolean hasExchangeSchedule = false;
        int tzSearchEnd = elementEnd;
        for (int i = rangeEnd; i < elementEnd; i++) {
            if (seq.charAt(i) == '#') {
                if (getExchangeSchedule(configuration, seq, i + 1, elementEnd) != null) {
                    hasExchangeSchedule = true;
                } else {
                    parseDayFilter(seq, i + 1, elementEnd, errorPos);
                }
                tzSearchEnd = i;
                break;
            }
        }
        final int tzMarker = findTimezoneMarker(seq, rangeEnd, tzSearchEnd);
        if (!isPointInTimeRange) {
            final int dateEnd = tzMarker >= 0 ? tzMarker : tzSearchEnd;
            if (rangeEnd < dateEnd) {
                sink.clear();
                appendDate(timestampDriver, firstDay, sink);
                sink.put(seq, rangeEnd, dateEnd);
                throw SqlException.$(errorPos, "Invalid date: ").put(sink);
            }
        }
        // the timezone converts no interval from out.size() on, so applyTimezoneToIntervals()
        // only parses it
        if (tzMarker >= 0) {
            applyTimezoneToIntervals(timestampDriver, configuration, out, out.size(), seq, tzMarker + 1, tzSearchEnd, errorPos);
        }
        return hasExchangeSchedule;
    }

    /**
     * Fails on the time part of a date list, {@code seq[timeLo, timeHi)}, which starts with 'T', as a
     * day fails on it, for an element that keeps a time of its own and so ignores that time part: a
     * point in time, a range between two points in time, or a date with a time. It parses the date
     * {@code date[dateLo, dateHi)} (collapsed to its first concrete day leaf when it contains
     * brackets, so date brackets neither multiply against time-suffix brackets nor consume their
     * bracket-depth budget) followed by the time part the way {@link #expandDateList} parses a day
     * of the list with it, with the same errors and interval limit checks, into a scratch list that
     * it then drops, so it appends nothing to the intervals of the caller. When
     * {@code isAnyFormatDateOnly} is true, the list carries a duration suffix handled separately
     * (point-in-time list, bare tick calendar, or repeating fallback), so each leaf parses with
     * {@link #parseRange}'s {@code parseInterval -> parseAnyFormat} grammar without applying or
     * validating the duration.
     */
    private static void validateTimeSuffix(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence date,
            int dateLo,
            int dateHi,
            CharSequence seq,
            int timeLo,
            int timeHi,
            boolean isAnyFormatDateOnly,
            int errorPos,
            MergeRange parentMergeRange
    ) throws SqlException {
        validateTimeSuffix(
                timestampDriver,
                configuration,
                checks,
                date,
                dateLo,
                dateHi,
                seq,
                timeLo,
                timeHi,
                null,
                isAnyFormatDateOnly,
                errorPos,
                parentMergeRange
        );
    }

    private static void validateTimeSuffix(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            int checks,
            CharSequence date,
            int dateLo,
            int dateHi,
            CharSequence seq,
            int timeLo,
            int timeHi,
            @Nullable ParsedIntervalSuffix parsedSuffix,
            boolean isAnyFormatDateOnly,
            int errorPos,
            MergeRange parentMergeRange
    ) throws SqlException {
        assert !(parsedSuffix != null && isAnyFormatDateOnly);
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            timeSuffixValidateCallCount.incrementAndGet();
        }
        final ObjectStackPool<StringSink> sinks = tlExpansionSinks.get();
        final StringSink timeSink = sinks.next();
        final LongList intervals = tlTimeSuffixIntervals.get();
        try {
            if (Chars.indexOf(date, dateLo, dateHi, '[') >= 0) {
                if (!tryAppendFirstBracketDate(date, dateLo, dateHi, configuration.getSqlIntervalMaxBracketDepth(), timeSink)) {
                    timeSink.put("2024-01-01");
                }
            } else {
                timeSink.put(date, dateLo, dateHi);
            }
            final int timeStartInSink = timeSink.length();
            if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                assert Chars.indexOf(timeSink, '[') < 0;
            }
            timeSink.put(seq, timeLo, timeHi);
            final int dateLim = timeSink.length();
            intervals.clear();
            if (Chars.indexOf(timeSink, timeStartInSink, dateLim, '[') < 0) {
                parseExpandedInterval(
                        timestampDriver,
                        configuration,
                        checks,
                        timeSink,
                        0,
                        dateLim,
                        errorPos,
                        intervals,
                        isAnyFormatDateOnly ? DURATION_ANY_FORMAT_ONLY : DURATION_APPLY,
                        false,
                        parentMergeRange,
                        null,
                        "Bracket expansion",
                        parsedSuffix
                );
                return;
            }
            final StringSink expansionSink = sinks.next();
            // the time part expands apart from the list that the caller expands, while sharing
            // the caller's leaf budget and circuit breaker
            final ObjectStackPool<MergeRange> mergeRanges = tlMergeRanges.get();
            final MergeRange mergeRange = mergeRanges.next().ofChild(0, parentMergeRange);
            final boolean isLimitChecked = hasIntervalLimitCheck(checks);
            mergeRange.isAnyFormatDateOnly = isAnyFormatDateOnly;
            mergeRange.isDiscardOnly = !isLimitChecked;
            try {
                expandBracketsRecursive(
                        timestampDriver,
                        configuration,
                        checks,
                        timeSink,
                        0,
                        dateLim,
                        parsedSuffix,
                        errorPos,
                        intervals,
                        expansionSink,
                        0,
                        true,
                        false,
                        mergeRange,
                        null,
                        null,
                        -1,
                        -1,
                        null,
                        false
                );
                if (isLimitChecked) {
                    unionRange(timestampDriver, configuration, checks, intervals, false, mergeRange, errorPos, "Bracket expansion");
                    if (mergeRange.hasUncheckedDrops) {
                        mergeRange.checkDroppedIntervals(configuration, checks, LIMIT_UNREAD, true, errorPos, "Bracket expansion");
                    }
                    assert !mergeRange.hasUncheckedDrops;
                }
            } finally {
                parentMergeRange.copyBudgetStateFrom(mergeRange);
                mergeRanges.release(mergeRange);
                sinks.release(expansionSink);
            }
        } finally {
            releaseOversizedScratch(tlTimeSuffixIntervals, intervals);
            sinks.release(timeSink);
        }
    }

    // Walks the upper endpoint window [walkLo, walkHi] of a wide UTC interval whose lower endpoint
    // already bridged to bridgeLo across the interior, emitting the bridge and any upper pieces.
    // Returns false if getNextDST() fails to advance past the current instant.
    private static boolean walkUtcToLocalHiWindow(
            TimeZoneRules tzRules,
            long hi,
            long walkLo,
            long walkHi,
            long bridgeLo,
            LongList out
    ) {
        long instant = walkLo;
        long offset = tzRules.getOffset(instant);
        long runLo = bridgeLo;
        boolean isBridgeRun = true;
        while (true) {
            final long transition = tzRules.getNextDST(instant);
            if (transition <= instant) {
                return false;
            }
            final boolean isLastRun = transition > walkHi;
            final long nextOffset = isLastRun ? offset : tzRules.getOffset(transition);
            final long runHi = isLastRun ? Long.MAX_VALUE : transition + Math.max(offset, nextOffset);
            final long pieceLo = runLo;
            final long pieceHi = Math.min(hi + offset, isLastRun ? Long.MAX_VALUE : runHi - 1);
            if (pieceLo <= pieceHi) {
                out.add(pieceLo, pieceHi);
            }
            if (isLastRun) {
                return true;
            }
            runLo = runHi;
            offset = nextOffset;
            instant = transition;
            isBridgeRun = false;
        }
    }

    // Walks the lower endpoint window [walkLo, walkHi] of a wide UTC interval, emitting any pieces
    // before the run that crosses walkHi and returning the starting local time of that bridge run,
    // or Long.MIN_VALUE if getNextDST() fails to advance past the current instant.
    private static long walkUtcToLocalLoWindow(
            TimeZoneRules tzRules,
            long lo,
            long walkLo,
            long walkHi,
            LongList out
    ) {
        long instant = walkLo;
        long offset = tzRules.getOffset(instant);
        long runLo = Long.MIN_VALUE;
        while (true) {
            final long transition = tzRules.getNextDST(instant);
            if (transition <= instant) {
                return Long.MIN_VALUE;
            }
            final boolean isLastRun = transition > walkHi;
            final long pieceLo = Math.max(lo + offset, runLo);
            if (isLastRun) {
                return pieceLo;
            }
            final long nextOffset = tzRules.getOffset(transition);
            final long runHi = transition + Math.max(offset, nextOffset);
            final long pieceHi = runHi - 1;
            if (pieceLo <= pieceHi) {
                out.add(pieceLo, pieceHi);
            }
            runLo = runHi;
            offset = nextOffset;
            instant = transition;
        }
    }

    private static boolean isMaxHi(LongList out, int startIndex, long queryHi) {
        long maxHi = out.getQuick(startIndex + 1);
        for (int i = startIndex + 3, n = out.size(); i < n; i += 2) {
            maxHi = Math.max(maxHi, out.getQuick(i));
        }
        return maxHi == queryHi;
    }

    static LongList acquireCompileTmp() {
        final LongList tmp = tlCompileTmp.get();
        assert tmp.size() == 0;
        tmp.clear();
        return tmp;
    }

    static MergeRange acquireMergeRange() {
        return tlMergeRanges.get().next().of(0);
    }

    static MergeRange acquireMonotoneMergeRange() {
        return tlMergeRanges.get().next().ofMonotone(0);
    }

    static int append(LongList list, int writePoint, long lo, long hi) {
        if (writePoint > 0) {
            final long prevLo = list.getQuick(2 * writePoint - 2);
            final long prevHi = list.getQuick(2 * writePoint - 1);
            // Match appendRepeatInterval() so count <= T and count > T stay identical on wraparound
            // and Long.MAX_VALUE endpoints.
            if (lo >= prevLo && (lo <= prevHi || lo == prevHi + 1)) {
                if (hi > prevHi) {
                    list.setQuick(2 * writePoint - 1, hi);
                }
                return writePoint;
            }
        }

        list.extendAndSet(2 * writePoint + 1, hi);
        list.setQuick(2 * writePoint, lo);
        return writePoint + 1;
    }

    /**
     * Extends the {@code hi} endpoint of every sorted, disjoint interval in {@code out[startIndex, size)}
     * by a non-negative fixed duration {@code delta >= 0} with non-negative intermediate prefix sums
     * (so overflow happens iff {@code hi > maxSafeTimestamp}) and merges any resulting overlaps or
     * adjacencies in place. Leaves {@code out[startIndex, size)} sorted and disjoint.
     *
     * @return {@code true} on success, or {@code false} if an interval's {@code hi} exceeds
     * {@code maxSafeTimestamp} (caller rolls back {@code out} and handles overflow)
     */
    static boolean applyMonotoneForwardFixedDuration(
            LongList out,
            int startIndex,
            long delta,
            long maxSafeTimestamp
    ) {
        assert delta >= 0L;
        if (delta == 0L && maxSafeTimestamp == Long.MAX_VALUE) {
            return true;
        }
        int writeIdx = startIndex;
        for (int i = startIndex, n = out.size(); i < n; i += 2) {
            final long lo = out.getQuick(i);
            final long hi = out.getQuick(i + 1);
            if (hi > maxSafeTimestamp) {
                return false;
            }
            final long extHi = hi + delta;
            if (writeIdx > startIndex) {
                final long prevHi = out.getQuick(writeIdx - 1);
                if (lo <= prevHi || lo == prevHi + 1) {
                    if (extHi > prevHi) {
                        out.setQuick(writeIdx - 1, extHi);
                    }
                    continue;
                }
            }
            out.setQuick(writeIdx, lo);
            out.setQuick(writeIdx + 1, extHi);
            writeIdx += 2;
        }
        out.setPos(writeIdx);
        return true;
    }

    /**
     * Applies tick calendar filter by intersecting query intervals with trading schedule, where the
     * intervals in [{@code startIndex}, {@code mergedEnd}) already form the sorted, non-overlapping,
     * non-adjacent output of an earlier union (see {@link #unionAppendedIntervals(LongList, int, int)}).
     * {@link TickCalendarService} provides the trading schedule as [lo, hi] pairs representing
     * trading sessions in microseconds.
     *
     * @param timestampDriver the timestamp driver for unit conversion
     * @param schedule        the trading schedule as [lo, hi] pairs (in microseconds)
     * @param out             the interval list to filter
     * @param startIndex      index to start filtering from
     * @param mergedEnd       exclusive end index of the already-merged prefix starting at {@code startIndex}
     * @return the number of intervals that the pre-intersection union sorted, merged, moved, or
     * compared, or {@code 0} when the filter skips the union
     */
    static int applyTickCalendarFilter(
            TimestampDriver timestampDriver,
            LongList schedule,
            LongList out,
            int startIndex,
            int mergedEnd
    ) {
        int queryIntervalCount = (out.size() - startIndex) / 2;
        if (queryIntervalCount == 0) {
            return 0;
        }
        assert schedule.size() % 2 == 0 : "odd element count in schedule";

        // The intersection loops below need ordered intervals that do not overlap: an interval that
        // lies inside an earlier one and ends inside a session would end the earlier one's piece of
        // that session at its own hi. The union sorts the query intervals and joins those that overlap
        // or touch, so the result depends on the set of the intervals only, including before a
        // post-calendar duration runs on an empty schedule, where skipping this union would expose
        // internal incremental-merge boundaries.
        final int unionCount = queryIntervalCount > 1
                ? unionAppendedIntervals(out, startIndex, mergedEnd)
                : 0;
        if (schedule.size() == 0) {
            return unionCount;
        }

        // Determine the query time range to narrow the schedule scan. The union leaves the intervals
        // sorted and apart (with every input interval satisfying hi >= lo - 1), so the largest hi is
        // the one of the last interval.
        long queryLo = out.getQuick(startIndex);
        long queryHi = out.getQuick(out.size() - 1);
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            assert isMaxHi(out, startIndex, queryHi);
        }

        // Find the sub-range of the schedule that overlaps with [queryLo, queryHi].
        // Schedule is sorted chronologically as [lo0, hi0, lo1, hi1, ...] in microseconds.
        // We need the first interval whose hi >= queryLo (after conversion) and
        // the last interval whose lo <= queryHi (after conversion).
        boolean isNanos = timestampDriver == NanosTimestampDriver.INSTANCE;
        final long range = findTickCalendarScheduleRange(isNanos, schedule, queryLo, queryHi);
        final int schedStart = Numbers.decodeLowInt(range);
        final int schedEnd = Numbers.decodeHighInt(range);

        if (schedStart >= schedEnd) {
            // No overlap - remove all query intervals
            out.setPos(startIndex);
            return unionCount;
        }

        // Intersect query intervals [startIndex, outEnd) with the overlapping trading schedule
        // [schedStart, schedEnd) directly without copying schedule into out or scratch. Schedule
        // intervals are [lo, hi] inclusive in microseconds; nanosecond hi bounds add 999 to cover
        // the full sub-microsecond range of the last inclusive microsecond.
        assert schedule != out;
        final int outEnd = out.size();
        if (outEnd - startIndex == 2) {
            final long aLo = out.getQuick(startIndex);
            final long aHi = out.getQuick(startIndex + 1);
            out.setPos(startIndex);
            for (int bIdx = schedStart; bIdx < schedEnd; bIdx += 2) {
                long bLo = schedule.getQuick(bIdx);
                long bHi = schedule.getQuick(bIdx + 1);
                if (isNanos) {
                    bLo *= 1000L;
                    bHi = bHi * 1000L + 999L;
                }
                final long lo = Math.max(aLo, bLo);
                final long hi = Math.min(aHi, bHi);
                if (lo <= hi) {
                    appendCoalescedInterval(out, startIndex, lo, hi);
                }
            }
            return unionCount;
        }

        final LongList temp = tlExchangeFilterTemp.get();
        temp.clear();
        try {
            int aIdx = startIndex;
            int bIdx = schedStart;
            while (aIdx < outEnd && bIdx < schedEnd) {
                final long aLo = out.getQuick(aIdx);
                final long aHi = out.getQuick(aIdx + 1);
                long bLo = schedule.getQuick(bIdx);
                long bHi = schedule.getQuick(bIdx + 1);
                if (isNanos) {
                    bLo *= 1000L;
                    bHi = bHi * 1000L + 999L;
                }
                if (aHi < bLo) {
                    aIdx += 2;
                } else if (aLo > bHi) {
                    bIdx += 2;
                    if (bIdx < schedEnd) {
                        final long aLoMicros = isNanos ? Math.floorDiv(aLo, 1000L) : aLo;
                        if (schedule.getQuick(bIdx + 1) < aLoMicros) {
                            bIdx = advanceScheduleTo(schedule, bIdx, schedEnd, aLoMicros);
                        }
                    }
                } else {
                    final long lo = Math.max(aLo, bLo);
                    final long hi = Math.min(aHi, bHi);
                    if (lo <= hi) {
                        appendCoalescedInterval(temp, 0, lo, hi);
                    }
                    if (aHi < bHi) {
                        aIdx += 2;
                    } else {
                        bIdx += 2;
                    }
                }
            }
            out.setPos(startIndex);
            out.add(temp);
        } finally {
            releaseOversizedScratch(tlExchangeFilterTemp, temp);
        }
        return unionCount;
    }

    /**
     * Clips the [lo, hi] pairs from {@code startIndex} on to [{@code clipLo}, {@code clipHi}]
     * and drops the pairs that fall entirely outside it. {@code startIndex} must not exceed
     * the size of the list, otherwise the list would grow over stale values.
     */
    static void clipIntervals(LongList intervals, int startIndex, long clipLo, long clipHi, @Nullable MergeRange dropTarget) {
        assert startIndex <= intervals.size() : "clip start beyond the list, index=" + startIndex + ", size=" + intervals.size();
        int writeIndex = startIndex;
        for (int readIndex = startIndex, n = intervals.size(); readIndex < n; readIndex += 2) {
            final long lo = intervals.getQuick(readIndex);
            final long hi = intervals.getQuick(readIndex + 1);
            if (hi >= clipLo && lo <= clipHi) {
                intervals.setQuick(writeIndex++, Math.max(lo, clipLo));
                intervals.setQuick(writeIndex++, Math.min(hi, clipHi));
            } else if (dropTarget != null) {
                dropTarget.addDropped(lo, hi);
            }
        }
        intervals.setPos(writeIndex);
    }

    /**
     * Clips the intervals from {@code startIndex} on to a list of windows, sorted and apart, and
     * drops the ones that fall outside all of them, the way {@link #clipIntervals} clips to one
     * window. An interval that spans the space between two windows splits.
     */
    static void clipIntervalsToWindows(LongList out, int startIndex, LongList windows, @Nullable MergeRange dropTarget) {
        if (windows.size() == 2) {
            clipIntervals(out, startIndex, windows.getQuick(0), windows.getQuick(1), dropTarget);
            return;
        }

        // write the clipped intervals after the others, then move them into place
        final int size = out.size();
        for (int i = startIndex; i < size; i += 2) {
            final long lo = out.getQuick(i);
            final long hi = out.getQuick(i + 1);
            boolean isKept = false;
            for (int w = 0, n = windows.size(); w < n; w += 2) {
                final long windowLo = windows.getQuick(w);
                final long windowHi = windows.getQuick(w + 1);
                if (hi >= windowLo && lo <= windowHi) {
                    out.add(Math.max(lo, windowLo), Math.min(hi, windowHi));
                    isKept = true;
                }
            }
            if (!isKept && dropTarget != null) {
                dropTarget.addDropped(lo, hi);
            }
        }
        final int clippedSize = out.size() - size;
        for (int k = 0; k < clippedSize; k++) {
            out.setQuick(startIndex + k, out.getQuick(size + k));
        }
        out.setPos(startIndex + clippedSize);
    }

    // the order of LongGroupSort over (lo, hi) groups, which a union sorts intervals by
    static boolean isGroupBefore(long lo1, long hi1, long lo2, long hi2) {
        return lo1 < lo2 || (lo1 == lo2 && hi1 < hi2);
    }

    static void applyFixedOffsetToUtc(long offset, LongList intervals, int startIndex, boolean dropEmpty) {
        applyFixedOffsetToUtc(offset, intervals, startIndex, dropEmpty, null);
    }

    static void applyFixedOffsetToUtc(long offset, LongList intervals, int startIndex, boolean dropEmpty, @Nullable MergeRange dropTarget) {
        assert offset != Long.MIN_VALUE;
        final int size = intervals.size();
        if (size <= startIndex || (offset == 0 && !dropEmpty)) {
            return;
        }
        // Keep the common overflow-free loop small so C2 inlines it into per-day TICK range loops.
        final long safeLo = offset > 0 ? Long.MIN_VALUE + 1L + offset : Long.MIN_VALUE + 1L;
        final long safeHi = offset < 0 ? Long.MAX_VALUE + offset : Long.MAX_VALUE - 1L;
        for (int i = startIndex; i < size; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo > hi || lo < safeLo || hi > safeHi) {
                applyFixedOffsetToUtcSlow(offset, intervals, i, dropEmpty, dropTarget);
                return;
            }
            intervals.setQuick(i, lo - offset);
            intervals.setQuick(i + 1, hi - offset);
        }
    }

    static void localIntervalsToUtc(TimeZoneRules tzRules, LongList intervals, int startIndex, @Nullable long[] nextDstCache) {
        localIntervalsToUtc(tzRules, intervals, startIndex, nextDstCache, null);
    }

    static void localIntervalsToUtc(
            TimeZoneRules tzRules,
            LongList intervals,
            int startIndex,
            @Nullable long[] nextDstCache,
            @Nullable MergeRange dropTarget
    ) {
        final int size = intervals.size();
        if (size <= startIndex) {
            return;
        }
        if (tzRules.hasFixedOffset()) {
            applyFixedOffsetToUtc(tzRules.getOffset(0), intervals, startIndex, true, dropTarget);
            return;
        }
        // Every local time x in [safeLocalLo, safeLocalHi) maps bijectively to UTC via
        // x - cachedOffset: constant offset, no DST gap, no fall-back repeat, no subtraction
        // overflow, and strictly excluding Long.MIN_VALUE / Long.MAX_VALUE.
        final long[] runBuf;
        long safeLocalLo;
        long safeLocalHi;
        long cachedOffset;
        if (nextDstCache != null) {
            runBuf = nextDstCache;
            safeLocalLo = runBuf[0];
            safeLocalHi = runBuf[1];
            cachedOffset = runBuf[2];
        } else {
            runBuf = tlDstRunBuf.get();
            safeLocalLo = Long.MAX_VALUE;
            safeLocalHi = Long.MIN_VALUE;
            cachedOffset = 0;
            runBuf[0] = Long.MAX_VALUE;
            runBuf[1] = Long.MIN_VALUE;
            runBuf[2] = 0;
        }
        // the converted intervals go to writeIndex, and their extra pieces after the others
        int writeIndex = startIndex;
        for (int i = startIndex; i < size; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo > hi) {
                if (dropTarget != null) {
                    dropTarget.addDropped(lo, lo);
                }
                continue;
            }
            if (lo >= safeLocalLo && hi < safeLocalHi) {
                intervals.setQuick(writeIndex, lo - cachedOffset);
                intervals.setQuick(writeIndex + 1, hi - cachedOffset);
                writeIndex += 2;
                continue;
            }
            if (lo != Long.MIN_VALUE && tzRules.getLocalTransitionFreeRange(lo, runBuf)) {
                safeLocalLo = runBuf[0];
                safeLocalHi = runBuf[1];
                cachedOffset = runBuf[2];
                // safeLocalHi <= Long.MAX_VALUE, so hi == Long.MAX_VALUE never takes this fast path
                if (hi < safeLocalHi) {
                    intervals.setQuick(writeIndex, lo - cachedOffset);
                    intervals.setQuick(writeIndex + 1, hi - cachedOffset);
                    writeIndex += 2;
                    continue;
                }
            }
            final int prevWriteIndex = writeIndex;
            writeIndex = convertLocalIntervalToUtcSlow(tzRules, intervals, writeIndex, lo, hi, runBuf);
            if (dropTarget != null && writeIndex == prevWriteIndex) {
                dropTarget.addDropped(lo, hi);
            }
            safeLocalLo = runBuf[0];
            safeLocalHi = runBuf[1];
            cachedOffset = runBuf[2];
        }

        // move the extra pieces down to the converted intervals
        final int pieceSize = intervals.size() - size;
        if (writeIndex < size) {
            for (int k = 0; k < pieceSize; k++) {
                intervals.setQuick(writeIndex + k, intervals.getQuick(size + k));
            }
            intervals.setPos(writeIndex + pieceSize);
        }
        if (nextDstCache != null) {
            nextDstCache[0] = safeLocalLo;
            nextDstCache[1] = safeLocalHi;
            nextDstCache[2] = cachedOffset;
        }
        if (pieceSize > 0) {
            unionBracketExpandedIntervals(intervals, startIndex);
        }
    }

    /**
     * Creates a bitmask for a contiguous range of days-of-week.
     * Handles wrap-around from Sunday (6) back to Monday (0).
     *
     * @param startDow starting day of week (0=Monday, 6=Sunday)
     * @param length   number of consecutive days
     * @return bitmask with bits set for each day in the range
     */
    static int createDayRangeMask(int startDow, int length) {
        if (startDow + length <= 7) {
            // No wrap: bits from startDow to startDow + length - 1
            return ((1 << length) - 1) << startDow;
        } else {
            // Wrap around: bits from startDow to 6, plus bits from 0 to wrap point
            int highBits = ((1 << (7 - startDow)) - 1) << startDow;
            int lowBits = (1 << (startDow + length - 7)) - 1;
            return highBits | lowBits;
        }
    }

    /**
     * Computes days from startDow to the first matching day in the mask.
     * Returns 0 if startDow itself matches.
     * Uses bit manipulation to avoid array allocation.
     */
    static int daysToFirstMatch(int startDow, int dayFilterMask) {
        // If current day matches, return 0
        if ((dayFilterMask & (1 << startDow)) != 0) {
            return 0;
        }
        // Otherwise find next matching day
        return nextMatchingDayStride(startDow, dayFilterMask);
    }

    // Returns the even index in [startIndex, endIndex) of the last interval whose lo <= targetLo,
    // or startIndex when all intervals start after targetLo. Fast-paths the tail (endIndex - 2)
    // so in-order ranges pay a single comparison.
    static int findIntervalIndex(LongList out, int startIndex, int endIndex, long targetLo) {
        assert startIndex < endIndex && ((endIndex - startIndex) & 1) == 0;
        final int last = endIndex - 2;
        if (out.getQuick(last) <= targetLo) {
            return last;
        }
        int low = 0;
        int high = (endIndex - startIndex) / 2 - 1;
        while (low < high) {
            final int mid = (low + high + 1) >>> 1;
            if (out.getQuick(startIndex + 2 * mid) <= targetLo) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        return startIndex + 2 * low;
    }

    // Returns the incremental merge threshold clamped to at least 1 so custom CairoConfiguration
    // implementations bypassing PropServerConfiguration cannot trigger empty-slice merges or signed
    // overflow in static slack calculations.
    static int incrementalMergeThreshold(CairoConfiguration configuration) {
        return Math.max(1, configuration.getSqlIntervalIncrementalMergeThreshold());
    }

    // Returns the expanded leaf budget clamped to at least max(1, maxIntervalsAfterMerge) so
    // raising maxIntervalsAfterMerge above the default leaf cap never undercuts the interval limit.
    static int maxExpandedLeaves(CairoConfiguration configuration, int maxIntervalsAfterMerge) {
        return Math.max(Math.max(1, configuration.getSqlIntervalMaxExpandedLeaves()), maxIntervalsAfterMerge);
    }

    // Returns true when out[appendedIdx] starts inside or immediately after out[targetIdx], so
    // unioning out[appendedIdx] with out[targetIdx] keeps them a single interval.
    static boolean joinsInterval(LongList out, int targetIdx, int appendedIdx) {
        final long targetLo = out.getQuick(targetIdx);
        final long targetHi = out.getQuick(targetIdx + 1);
        final long lo = out.getQuick(appendedIdx);
        // the two-clause check avoids targetHi + 1 wrapping around at Long.MAX_VALUE
        return lo >= targetLo && (lo <= targetHi || lo == targetHi + 1);
    }

    /**
     * Computes the stride (days) from currentDow to the next matching day in the mask.
     * Uses bit manipulation with a doubled mask to handle week wrap-around.
     * <p>
     * Example for Tue+Fri (mask = 0b0010010, bits 1=Tue, 4=Fri):
     * - From Tue (dow=1): stride = 3 (to Fri)
     * - From Fri (dow=4): stride = 4 (to next Tue)
     */
    static int nextMatchingDayStride(int currentDow, int dayFilterMask) {
        // Double the mask to handle wrap-around (7 days -> 14 bits)
        int doubleMask = dayFilterMask | (dayFilterMask << 7);
        // Clear bits at and before currentDow
        int cleared = doubleMask & -(1 << (currentDow + 1));
        // Distance to next set bit
        return Integer.numberOfTrailingZeros(cleared) - currentDow;
    }

    // The size of the list at which a date range merges the intervals after mergedEnd into the merged
    // ones before it, see expandDateVariableRange() and CompiledTickExpression.emitRange(): once the
    // new intervals are as many as the merged ones, and at least the merge threshold, or, where the
    // interval limit applies, once both together exceed it.
    static long nextRangeMergeSize(int outStart, int mergedEnd, int mergeThreshold, long maxIntervals, boolean isLimitChecked) {
        assert mergeThreshold >= 1;
        final int mergedCount = (mergedEnd - outStart) / 2;
        final long batchSize = mergedEnd + 2L * Math.max(mergeThreshold, mergedCount);
        if (isLimitChecked) {
            return Math.min(batchSize, mergedEnd + 2L * (maxIntervals - mergedCount + 1));
        }
        return batchSize;
    }

    static void releaseCompileTmp(LongList tmp) {
        releaseOversizedScratch(tlCompileTmp, tmp);
    }

    static void releaseMergeRange(MergeRange mergeRange) {
        tlMergeRanges.get().release(mergeRange);
    }

    static void replaceHiLoInterval(long lo, long hi, short operation, LongList out) {
        replaceHiLoInterval(lo, hi, 0, (char) 0, 1, operation, out);
    }

    static long resolveDurationHi(long anchor, long endExclusive) {
        if (endExclusive >= anchor) {
            return endExclusive - 1;
        }
        return anchor - 1;
    }

    static long resolveDurationLo(long anchor, long endExclusive) {
        return endExclusive >= anchor ? anchor : endExclusive;
    }

    /**
     * Intersects already-merged, sorted, disjoint static intervals in {@code out[0..size)} with
     * {@code schedule} when both the overlapping schedule slice and the resulting interval count
     * stay within {@code maxIntervals}.
     * <ul>
     *   <li>{@link #PRE_INTERSECT_OK}: {@code out} holds the intersected intervals (possibly empty).</li>
     *   <li>{@link #PRE_INTERSECT_SKIPPED}: the overlapping schedule slice exceeds {@code maxIntervals};
     *       this method leaves {@code out} untouched.</li>
     *   <li>{@link #PRE_INTERSECT_OVERFLOW}: the intersection exceeded {@code maxIntervals}; this method
     *       mutated {@code out}, so the caller must rebuild it if needed.</li>
     * </ul>
     */
    static int tryPreIntersectTickCalendar(
            TimestampDriver timestampDriver,
            LongList schedule,
            LongList out,
            int maxIntervals
    ) {
        assert out.size() > 0 && (out.size() & 1) == 0 : "invalid static intervals";
        assert schedule.size() > 0 && (schedule.size() & 1) == 0 : "invalid schedule";
        final boolean isNanos = timestampDriver == NanosTimestampDriver.INSTANCE;
        final long queryLo = out.getQuick(0);
        final long queryHi = out.getQuick(out.size() - 1);
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            assert isMaxHi(out, 0, queryHi);
        }
        final long range = findTickCalendarScheduleRange(isNanos, schedule, queryLo, queryHi);
        final int schedStart = Numbers.decodeLowInt(range);
        final int schedEnd = Numbers.decodeHighInt(range);
        if (schedStart >= schedEnd) {
            out.clear();
            return PRE_INTERSECT_OK;
        }
        if ((schedEnd - schedStart) / 2 > maxIntervals) {
            return PRE_INTERSECT_SKIPPED;
        }
        final int dividerIndex = out.size();
        for (int i = schedStart; i < schedEnd; i++) {
            long ts = schedule.getQuick(i);
            if (isNanos) {
                ts = ts * 1000L;
                if ((i & 1) == 1) {
                    ts += 999L;
                }
            }
            out.add(ts);
        }
        intersectInPlace(out, dividerIndex);
        return out.size() / 2 <= maxIntervals ? PRE_INTERSECT_OK : PRE_INTERSECT_OVERFLOW;
    }

    /**
     * Unions the intervals from {@code startIndex} on, and leaves the list exactly as
     * {@link #unionBracketExpandedIntervals(LongList, int)} from {@code startIndex} would, where the
     * intervals in [{@code startIndex}, {@code mergedEnd}) are the output of an earlier union that
     * nothing changed since. The intervals from {@code mergedEnd} on can land anywhere among the
     * merged ones. The union joins an interval only to the group before it in sorted order, so they
     * change only the merged group before the place where they land and the merged groups they
     * reach from there: this sorts only them, finds where they land with a binary search, merges
     * them with those groups, and moves the merged groups after those only when the number of
     * groups before them changed. Without merged intervals, {@code mergedEnd} equal to
     * {@code startIndex}, it unions all intervals.
     *
     * @return the number of intervals that it sorted, merged, moved, or compared to find where the
     * new ones land
     */
    static int unionAppendedIntervals(LongList out, int startIndex, int mergedEnd) {
        final int size = out.size();
        assert startIndex <= mergedEnd && mergedEnd <= size && ((mergedEnd - startIndex) & 1) == 0;
        if (mergedEnd == startIndex) {
            unionBracketExpandedIntervals(out, startIndex);
            return (size - startIndex) / 2;
        }
        if (mergedEnd == size) {
            // a union leaves its own output as it is
            return 0;
        }
        if (size - mergedEnd > 2) {
            LongGroupSort.quickSort(2, out, mergedEnd / 2, size / 2);
        }
        final long firstLo = out.getQuick(mergedEnd);
        final long firstHi = out.getQuick(mergedEnd + 1);
        int comparedCount = 1;
        if (isGroupBefore(out.getQuick(mergedEnd - 2), out.getQuick(mergedEnd - 1), firstLo, firstHi)) {
            mergeSortedIntervalsInPlace(out, mergedEnd);
            return (size - mergedEnd) / 2 + 1 + comparedCount;
        }
        // the number of merged groups that sort before the first new one, as the union sorts: by lo,
        // then by hi
        final int mergedCount = (mergedEnd - startIndex) / 2;
        int low = 0;
        int high = mergedCount - 1;
        while (low < high) {
            final int mid = (low + high) >>> 1;
            final int index = startIndex + 2 * mid;
            comparedCount++;
            if (isGroupBefore(out.getQuick(index), out.getQuick(index + 1), firstLo, firstHi)) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        final int landing = low;
        // The merged groups before the landing place stay. Run the union's merge pass from the last of
        // them, or from the first new group, over the merged and the new groups in sorted order, and
        // write its output to a FiberLocal scratch list so out never grows past size. Once the new
        // groups run out, stop at the first merged group that does not join: the union leaves it and
        // every merged group after it as they are.
        final int regionLo;
        int mergedIndex;
        int appendedIndex = mergedEnd;
        long curLo;
        long curHi;
        if (landing > 0) {
            regionLo = startIndex + 2 * (landing - 1);
            curLo = out.getQuick(regionLo);
            curHi = out.getQuick(regionLo + 1);
            mergedIndex = regionLo + 2;
        } else {
            regionLo = startIndex;
            curLo = firstLo;
            curHi = firstHi;
            appendedIndex += 2;
            mergedIndex = startIndex;
        }
        final LongList scratch = tlUnionScratch.get();
        scratch.clear();
        final int movedLongs;
        try {
            while (true) {
                final long lo;
                final long hi;
                if (appendedIndex < size) {
                    final long appendedLo = out.getQuick(appendedIndex);
                    final long appendedHi = out.getQuick(appendedIndex + 1);
                    if (mergedIndex < mergedEnd && isGroupBefore(out.getQuick(mergedIndex), out.getQuick(mergedIndex + 1), appendedLo, appendedHi)) {
                        lo = out.getQuick(mergedIndex);
                        hi = out.getQuick(mergedIndex + 1);
                        mergedIndex += 2;
                    } else {
                        lo = appendedLo;
                        hi = appendedHi;
                        appendedIndex += 2;
                    }
                } else if (mergedIndex < mergedEnd && (out.getQuick(mergedIndex) <= curHi || out.getQuick(mergedIndex) == curHi + 1)) {
                    lo = out.getQuick(mergedIndex);
                    hi = out.getQuick(mergedIndex + 1);
                    mergedIndex += 2;
                } else {
                    break;
                }
                // the merge rule of unionBracketExpandedIntervals()
                if (lo <= curHi || lo == curHi + 1) {
                    curHi = Math.max(hi, curHi);
                } else {
                    scratch.add(curLo, curHi);
                    curLo = lo;
                    curHi = hi;
                }
            }
            scratch.add(curLo, curHi);
            // replace the merged groups [regionLo, mergedIndex) with the output, after moving the
            // merged groups that follow them when the output has another number of groups
            final int outputLongs = scratch.size();
            final int tailLongs = mergedEnd - mergedIndex;
            final int tailLo = regionLo + outputLongs;
            assert tailLo + tailLongs <= size;
            if (tailLo != mergedIndex && tailLongs > 0) {
                out.arrayCopy(mergedIndex, tailLo, tailLongs);
                movedLongs = tailLongs;
            } else {
                movedLongs = 0;
            }
            for (int i = 0; i < outputLongs; i++) {
                out.setQuick(regionLo + i, scratch.getQuick(i));
            }
            out.setPos(tailLo + tailLongs);
        } finally {
            releaseOversizedScratch(tlUnionScratch, scratch);
        }
        return (size - mergedEnd + mergedIndex - regionLo + movedLongs) / 2 + comparedCount;
    }

    /**
     * Unions intervals in the range [startIndex, end) with each other.
     * Pre-existing intervals at [0, startIndex) are preserved unchanged.
     * Bracket values may be in any order (e.g., [20,10,15]), so we sort first.
     * This operates in-place without allocations.
     */
    static void unionBracketExpandedIntervals(LongList out, int startIndex) {
        int bracketCount = (out.size() - startIndex) / 2;
        if (bracketCount < 2) {
            return;
        }

        // Sort intervals in-place by lo value
        LongGroupSort.quickSort(2, out, startIndex / 2, startIndex / 2 + bracketCount);

        mergeSortedIntervalsInPlace(out, startIndex + 2);
    }

    /**
     * Pooled per-expansion cache of lazily parsed bracket levels (numeric ranges and time-list
     * slots, including per-slot {@link ParsedIntervalSuffix} and resolved per-slot timezones) so
     * inner brackets under outer date brackets or date-variable ranges scan and parse each piece
     * once instead of per leaf.
     */
    private static final class BracketExpansionCache implements Mutable {
        private final ObjList<BracketLevel> levels = new ObjList<>(4);
        private int usedLevels;

        @Override
        public void clear() {
            if (levels.size() > MAX_RETAINED_BRACKET_LEVELS) {
                levels.remove(MAX_RETAINED_BRACKET_LEVELS, levels.size() - 1);
            }
            final int totalRetained = levels.size();
            final int usedRetained = Math.min(usedLevels, totalRetained);
            int remainingNumericLongs = MAX_RETAINED_CACHE_NUMERIC_RANGES_CAPACITY;
            int remainingSlots = MAX_RETAINED_CACHE_TIME_LIST_SLOTS;
            int activeMask = 0;
            // Clear and budget levels active on this call first so stale idle levels cannot evict hot buffers.
            for (int i = 0; i < usedRetained; i++) {
                final BracketLevel level = levels.getQuick(i);
                if (level.pos >= 0) {
                    activeMask |= 1 << i;
                    level.clear(remainingNumericLongs, remainingSlots);
                    remainingNumericLongs -= level.numericRangesCapacity();
                    remainingSlots -= level.timeListSlotsSize();
                }
            }
            // Trim idle levels untouched on this call so alternating-depth queries cannot exceed the cache cap.
            for (int i = 0; i < totalRetained; i++) {
                if ((activeMask & (1 << i)) == 0) {
                    final BracketLevel level = levels.getQuick(i);
                    level.trimIdle(remainingNumericLongs, remainingSlots);
                    remainingNumericLongs -= level.numericRangesCapacity();
                    remainingSlots -= level.timeListSlotsSize();
                }
            }
            usedLevels = 0;
        }

        BracketLevel level(int depth) {
            while (levels.size() <= depth) {
                levels.add(new BracketLevel());
            }
            if (depth + 1 > usedLevels) {
                usedLevels = depth + 1;
            }
            return levels.getQuick(depth);
        }

        int levelCount() {
            return levels.size();
        }

        int maxSlotVariablePartsCapacity() {
            int maxCap = 0;
            for (int i = 0, n = levels.size(); i < n; i++) {
                maxCap = Math.max(maxCap, levels.getQuick(i).maxSlotVariablePartsCapacity());
            }
            return maxCap;
        }

        int totalNumericRangesCapacity() {
            int totalCap = 0;
            for (int i = 0, n = levels.size(); i < n; i++) {
                totalCap += levels.getQuick(i).numericRangesCapacity();
            }
            return totalCap;
        }

        int totalTimeListSlots() {
            int totalSlots = 0;
            for (int i = 0, n = levels.size(); i < n; i++) {
                totalSlots += levels.getQuick(i).timeListSlotsSize();
            }
            return totalSlots;
        }
    }

    private static final class BracketLevel {
        int bracketEnd = -1;
        int bracketStart = -1;
        boolean hasCheckedSuffixBrackets;
        boolean hasSuffixBrackets;
        boolean isComplete;
        boolean isTimeList;
        int nextScanIdx;
        @Nullable LongList numericRanges;
        int pos = -1;
        @Nullable ObjList<TimeListSlot> slots;
        int usedSlots;

        void clear(int maxNumericRangesCapacity, int maxTimeListSlots) {
            bracketEnd = -1;
            bracketStart = -1;
            hasCheckedSuffixBrackets = false;
            hasSuffixBrackets = false;
            isComplete = false;
            isTimeList = false;
            nextScanIdx = 0;
            pos = -1;
            if (numericRanges != null) {
                if (numericRanges.capacity() > maxNumericRangesCapacity) {
                    numericRanges = null;
                } else {
                    numericRanges.clear();
                }
            }
            if (slots != null) {
                if (slots.size() > maxTimeListSlots) {
                    slots = null;
                } else {
                    for (int i = 0; i < usedSlots; i++) {
                        slots.getQuick(i).clear();
                    }
                }
                usedSlots = 0;
            }
        }

        LongList ensureNumericRanges() {
            if (numericRanges == null) {
                numericRanges = new LongList(4);
            }
            return numericRanges;
        }

        int maxSlotVariablePartsCapacity() {
            if (slots == null) {
                return 0;
            }
            int maxCap = 0;
            for (int i = 0, n = slots.size(); i < n; i++) {
                maxCap = Math.max(maxCap, slots.getQuick(i).slotSuffixVariablePartsCapacity());
            }
            return maxCap;
        }

        int numericRangesCapacity() {
            return numericRanges != null ? numericRanges.capacity() : 0;
        }

        TimeListSlot slot(int index) {
            if (slots == null) {
                slots = new ObjList<>(4);
            }
            while (slots.size() <= index) {
                slots.add(new TimeListSlot());
            }
            assert index == usedSlots;
            usedSlots = index + 1;
            return slots.getQuick(index);
        }

        int timeListSlotsSize() {
            return slots != null ? slots.size() : 0;
        }

        void trimIdle(int maxNumericRangesCapacity, int maxTimeListSlots) {
            assert pos == -1 && usedSlots == 0 && (numericRanges == null || numericRanges.size() == 0);
            if (numericRanges != null && numericRanges.capacity() > maxNumericRangesCapacity) {
                numericRanges = null;
            }
            if (slots != null && slots.size() > maxTimeListSlots) {
                slots = null;
            }
        }
    }

    // The incremental merge state of a bracket expansion: the merge range that its merges union.
    //
    // A merge range is the part of the list, from mergeBase on, whose count the cap bounds after each
    // union: the whole expansion or date list; a date list element or a day of a date variable range
    // with a time zone, expanding day filter or tick calendar of its own; a time list value with
    // bracketed suffixes and a time zone, its own or an inherited one. Any other element, day or value
    // adds its intervals to the enclosing range. Every loop that adds to a range - a numeric bracket, a
    // time list value with bracketed suffixes, a date list element, a day of a date variable range -
    // unions the range once it grew by the merge threshold since its last union, mergedLim, and checks
    // the count of the range against the cap. Only a union of the range moves mergedLim, and a nested
    // range saves and restores the enclosing one, so each range holds fewer than cap + threshold
    // intervals after each iteration of its loops. The outermost numeric bracket of an expansion also
    // unions the range after its last leaf when the range holds the threshold or more intervals and no
    // date-precise day filter is pending, so the cap counts them before a time zone, expanding day
    // filter, tick calendar or covering element shrinks them. Before every union, the steps of the
    // enclosing elements run on the intervals added since the last one, see PendingSteps, so a union
    // joins finished intervals only, and the intervals before mergedLim are the output of that union.
    static final class MergeRange implements Mutable {
        private static final int CIRCUIT_BREAKER_CHECK_MASK = 0x3FF;
        boolean canApplyListDurationEarly;
        boolean hasCalendarMergedPrefix;
        boolean hasUncheckedDrops;
        long listDurationDelta;
        int listDurationLim = -1;
        int listDurationLo = -1;
        long listDurationMaxTimestamp;
        @Nullable CharSequence listDurationSeq;
        @Nullable LongList listExchangeSchedule;
        private int cachedMergeThreshold;
        private SqlExecutionCircuitBreaker circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        private CairoConfiguration configuration;
        // Lazily allocated list of unioned intervals dropped by local steps (day filters, DST
        // gaps and $now clips), bounded at DROPPED_INTERVAL_LIMIT_MULTIPLIER * intervalLimit.
        private @Nullable LongList droppedIntervals;
        // Unpaid non-append merge overhead (in intervals) for droppedIntervals, capped at
        // max(mergeThreshold, maxDropped / 4) so power-of-2 limits stay within the already
        // allocated LongList capacity (32,768 longs at the default 1,024 limit) while bounding
        // total merge scan work to O(N).
        private int droppedMergeWorkDebt;
        private int droppedMergedLim;
        // First full-day fallback timestamp recorded by an empty non-calendar day-level range in
        // expandDateList() so post-loop duration validation can run addDuration() without formatting
        // or extra allocations.
        private long emptyRangeFallbackDay = Numbers.LONG_NULL;
        // True once this checkout caches its single enclosing timezone and optional DST range.
        private boolean hasCachedTz;
        private boolean isAnyFormatDateOnly;
        // Drops intervals in [mergeBase, size) on each incremental merge instead of sorting/merging
        // them; validateTimeSuffix() sets this only when no interval limit check is active.
        private boolean isDiscardOnly;
        private boolean isDurationValidated;
        // True while expandTimeListBracket() expands a zoneless slot's suffix brackets inside a
        // zoneless date-variable range day, deferring root end merges until the day completes.
        private boolean isInRangeTimeListSlot;
        private boolean isMaxExpandedLeavesClampedToCap;
        // True when the caller guarantees every dropped interval arrives with non-decreasing lo,
        // letting MergeRange track the unioned dropped count and tail in 3 scalars without
        // allocating droppedIntervals.
        private boolean isMonotoneDropsOnly;
        // Interval limit cached by unionRange() or checkDroppedIntervals() to avoid duplicate
        // configuration reads across repeated drops.
        private long lastKnownIntervalLimit = LIMIT_UNREAD;
        // Monotonic count of expanded leaves and skipped range days across the entire expression;
        // nested openMergeRange()/restoreMergeRange() preserve it so zoned scopes cannot reset the budget.
        private int leafCount;
        private int maxExpandedLeaves = Integer.MAX_VALUE;
        // The incremental merge joins out[mergeBase, size), the intervals of the current merge range
        private int mergeBase;
        // Unpaid non-append merge overhead (in intervals) that bounds total unionRange() work to O(N)
        private int mergeWorkDebt;
        // out.size() after the last union of the current merge range, or the start of the range
        private int mergedLim;
        private long monotoneDroppedCount;
        private long monotoneLastHi;
        private long monotoneLastLo;
        // Count of outer-scope (ownMergeRangeDepth == 0) unions completed on this merge range
        private int outerMergeCount;
        // Unpaid non-append overhead from over-cap flushes that shrank back within the cap, so
        // first-time over-cap elements still flush for early cap checks while repeated at-cap
        // overlaps stay O(N).
        private int overCapMergeDebt;
        // Nesting depth of openMergeRange() scopes; when > 0, unionRange() operates on an
        // element/slot's own raw merge range rather than the list's calendar-filtered prefix.
        private int ownMergeRangeDepth;
        // Cached interval cap while expanding a zoneless day of expandDateVariableRange() (or
        // Long.MAX_VALUE when limit checking is off); -1L outside a zoneless range day.
        private long rangeMaxIntervals = -1L;
        // Lazily caches the DST transition-free range [safeLocalLo, safeLocalHi, offset] for tzRules.
        private @Nullable long[] tzDstCache;
        private long tzNumericOffset = Long.MIN_VALUE;
        private @Nullable TimeZoneRules tzRules;

        @Override
        public void clear() {
            if (droppedIntervals != null) {
                if (droppedIntervals.capacity() > MAX_RETAINED_DROPPED_SCRATCH_CAPACITY) {
                    droppedIntervals = null;
                } else {
                    droppedIntervals.clear();
                }
            }
            cachedMergeThreshold = 0;
            canApplyListDurationEarly = false;
            circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            configuration = null;
            droppedMergeWorkDebt = 0;
            droppedMergedLim = 0;
            emptyRangeFallbackDay = Numbers.LONG_NULL;
            hasCalendarMergedPrefix = false;
            hasUncheckedDrops = false;
            isAnyFormatDateOnly = false;
            isDiscardOnly = false;
            isDurationValidated = false;
            isInRangeTimeListSlot = false;
            isMaxExpandedLeavesClampedToCap = false;
            isMonotoneDropsOnly = false;
            lastKnownIntervalLimit = LIMIT_UNREAD;
            leafCount = 0;
            listDurationDelta = 0L;
            listDurationLim = -1;
            listDurationLo = -1;
            listDurationMaxTimestamp = 0L;
            listDurationSeq = null;
            listExchangeSchedule = null;
            maxExpandedLeaves = Integer.MAX_VALUE;
            mergeBase = 0;
            mergeWorkDebt = 0;
            mergedLim = 0;
            monotoneDroppedCount = 0L;
            monotoneLastHi = 0L;
            monotoneLastLo = 0L;
            outerMergeCount = 0;
            overCapMergeDebt = 0;
            ownMergeRangeDepth = 0;
            rangeMaxIntervals = -1L;
            if (hasCachedTz) {
                hasCachedTz = false;
                tzNumericOffset = Long.MIN_VALUE;
                tzRules = null;
                if (tzDstCache != null) {
                    tzDstCache[0] = Long.MAX_VALUE;
                    tzDstCache[1] = Long.MIN_VALUE;
                    tzDstCache[2] = 0L;
                }
            }
        }

        void attachCachedOrOwnedTz(PendingSteps steps) {
            if (hasCachedTz) {
                steps.hasParsedTz = true;
                steps.numericTzOffset = tzNumericOffset;
                steps.tzRules = tzRules;
                steps.nextDstCache = tzDstCache;
            } else {
                steps.tzCacheOwner = this;
            }
        }

        void attachPreParsedTz(PendingSteps steps, long numericOffset, @Nullable TimeZoneRules rules) {
            if (!hasCachedTz) {
                cacheTimezone(numericOffset, rules);
            }
            assert tzNumericOffset == numericOffset && tzRules == rules;
            attachCachedOrOwnedTz(steps);
        }

        void cacheTimezone(long numericOffset, @Nullable TimeZoneRules rules) {
            assert !hasCachedTz;
            hasCachedTz = true;
            tzNumericOffset = numericOffset;
            tzRules = rules;
            if (rules != null && !rules.hasFixedOffset() && tzDstCache == null) {
                tzDstCache = new long[]{Long.MAX_VALUE, Long.MIN_VALUE, 0L};
            }
        }

        void checkAdditionalWorkUnits(long extraUnits, int errorPos) throws SqlException {
            if (extraUnits > (long) maxExpandedLeaves - leafCount) {
                // Lazily enforce the maxIntervalsAfterMerge floor only on the slow path so
                // expressions under the leaf budget never add extra configuration getter calls.
                if (!isMaxExpandedLeavesClampedToCap) {
                    maxExpandedLeaves = Math.max(maxExpandedLeaves, configuration.getSqlIntervalMaxIntervalsAfterMerge());
                    isMaxExpandedLeavesClampedToCap = true;
                }
                if (extraUnits > (long) maxExpandedLeaves - leafCount) {
                    throw maxExpandedLeavesException(errorPos, maxExpandedLeaves);
                }
            }
            final int prev = leafCount;
            leafCount = prev + (int) extraUnits;
            if ((prev >>> 10) != (leafCount >>> 10)) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }

        void checkWorkUnit(int errorPos) throws SqlException {
            if (leafCount >= maxExpandedLeaves) {
                // Lazily enforce the maxIntervalsAfterMerge floor only on the slow path so
                // expressions under the leaf budget never add extra configuration getter calls.
                if (!isMaxExpandedLeavesClampedToCap) {
                    maxExpandedLeaves = Math.max(maxExpandedLeaves, configuration.getSqlIntervalMaxIntervalsAfterMerge());
                    isMaxExpandedLeavesClampedToCap = true;
                }
                if (leafCount >= maxExpandedLeaves) {
                    throw maxExpandedLeavesException(errorPos, maxExpandedLeaves);
                }
            }
            if ((++leafCount & CIRCUIT_BREAKER_CHECK_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }

        void clampWorkDebt(int intervalCount) {
            if (mergeWorkDebt > intervalCount) {
                mergeWorkDebt = intervalCount;
            }
            if (overCapMergeDebt > intervalCount) {
                overCapMergeDebt = intervalCount;
            }
        }

        void configureListCalendar(
                LongList schedule,
                @Nullable CharSequence durationSeq,
                int durationLo,
                int durationLim
        ) {
            this.listExchangeSchedule = schedule;
            this.listDurationSeq = durationSeq;
            this.listDurationLo = durationLo;
            this.listDurationLim = durationLim;
            this.canApplyListDurationEarly = false;
            this.listDurationDelta = 0L;
            this.listDurationMaxTimestamp = 0L;
        }

        void copyBudgetStateFrom(MergeRange child) {
            this.leafCount = child.leafCount;
            this.maxExpandedLeaves = child.maxExpandedLeaves;
            this.isMaxExpandedLeavesClampedToCap = child.isMaxExpandedLeavesClampedToCap;
        }

        void copyListCalendarFrom(MergeRange parent) {
            this.canApplyListDurationEarly = parent.canApplyListDurationEarly;
            this.hasCalendarMergedPrefix = parent.hasCalendarMergedPrefix;
            this.listDurationDelta = parent.listDurationDelta;
            this.listDurationLim = parent.listDurationLim;
            this.listDurationLo = parent.listDurationLo;
            this.listDurationMaxTimestamp = parent.listDurationMaxTimestamp;
            this.listDurationSeq = parent.listDurationSeq;
            this.listExchangeSchedule = parent.listExchangeSchedule;
        }

        // Growth (in intervals since mergedLim) that triggers a mid-expansion incremental merge.
        // Inside a zoneless date-variable range day, matches nextRangeMergeSize()'s exponential
        // batch growth max(mergeThreshold, mergedCount) without clamping below mergeThreshold.
        int growthThreshold(int mergeThreshold) {
            return rangeMaxIntervals >= 0
                    ? Math.max(mergeThreshold, (mergedLim - mergeBase) / 2)
                    : mergeThreshold;
        }

        void addDropped(long lo, long hi) {
            final long effectiveHi = hi < lo ? lo : hi;
            if (isMonotoneDropsOnly) {
                if (monotoneDroppedCount == 0L) {
                    monotoneLastLo = lo;
                    monotoneLastHi = effectiveHi;
                    monotoneDroppedCount = 1L;
                    hasUncheckedDrops = true;
                    return;
                }
                assert lo >= monotoneLastLo : "non-monotone drop: " + lo + " < " + monotoneLastLo;
                // The two-clause check avoids monotoneLastHi + 1 wrapping around at Long.MAX_VALUE.
                if (lo <= monotoneLastHi || lo == monotoneLastHi + 1L) {
                    if (effectiveHi > monotoneLastHi) {
                        monotoneLastHi = effectiveHi;
                    }
                    return;
                }
                monotoneLastLo = lo;
                monotoneLastHi = effectiveHi;
                monotoneDroppedCount++;
                hasUncheckedDrops = true;
                return;
            }
            addNonMonotoneDropped(lo, effectiveHi);
        }

        // Records disjointCount >= 1 strictly ascending, pairwise non-touching dropped intervals
        // starting strictly after any previously recorded tail and ending with [lastLo, lastHi].
        void addMonotoneDisjointDrops(long firstLo, long lastLo, long lastHi, long disjointCount) {
            assert isMonotoneDropsOnly && disjointCount >= 1L && lastLo <= lastHi && firstLo <= lastLo;
            assert monotoneDroppedCount == 0L
                    || (firstLo > monotoneLastLo && monotoneLastHi < Long.MAX_VALUE && firstLo > monotoneLastHi + 1L)
                    : "disjoint drop run overlaps tail: firstLo=" + firstLo + ", prevHi=" + monotoneLastHi;
            monotoneLastLo = lastLo;
            monotoneLastHi = lastHi;
            monotoneDroppedCount += disjointCount;
            hasUncheckedDrops = true;
        }

        void checkDroppedIntervals(
                CairoConfiguration configuration,
                int checks,
                long knownLimit,
                boolean forceCheck,
                int errorPos,
                String expansion
        ) throws SqlException {
            final long exceededLimit = checkDroppedLimit(configuration, checks, knownLimit, forceCheck);
            if (exceededLimit >= 0) {
                throw tooManyIntervalsException(errorPos, expansion, exceededLimit);
            }
        }

        long checkDroppedLimit(
                CairoConfiguration configuration,
                int checks,
                long knownLimit,
                boolean forceCheck
        ) {
            assert hasIntervalLimitCheck(checks);
            if (isMonotoneDropsOnly) {
                assert hasUncheckedDrops && monotoneDroppedCount > 0L;
                assert knownLimit >= 0L;
                lastKnownIntervalLimit = knownLimit;
                if (monotoneDroppedCount > DROPPED_INTERVAL_LIMIT_MULTIPLIER * knownLimit) {
                    return knownLimit;
                }
                hasUncheckedDrops = false;
                return -1;
            }
            return checkNonMonotoneDroppedLimit(configuration, checks, knownLimit, forceCheck);
        }

        int droppedIntervalsCapacity() {
            return droppedIntervals != null ? droppedIntervals.capacity() : 0;
        }

        boolean isMonotoneDropsOnly() {
            return isMonotoneDropsOnly;
        }

        // Every union of the current merge range calls this.
        void merged(LongList out) {
            mergedLim = out.size();
            if (ownMergeRangeDepth == 0) {
                outerMergeCount++;
            }
        }

        long monotoneDroppedCount() {
            assert isMonotoneDropsOnly;
            return monotoneDroppedCount;
        }

        // Starts a drop-only merge range (used by CompiledTickExpression for dropped-interval tracking).
        // Callers acquire a fresh instance from tlMergeRanges (already cleared in fill/release);
        // callers reusing an acquired instance call resetChild().
        MergeRange of(int base) {
            assert cachedMergeThreshold == 0;
            assert configuration == null;
            assert circuitBreaker == SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            assert listDurationSeq == null;
            assert listExchangeSchedule == null;
            assert droppedIntervals == null || droppedIntervals.size() == 0;
            assert droppedMergeWorkDebt == 0;
            assert !isMonotoneDropsOnly;
            assert leafCount == 0;
            assert monotoneDroppedCount == 0L;
            assert outerMergeCount == 0;
            assert !hasCachedTz;
            assert tzRules == null;
            assert tzNumericOffset == Long.MIN_VALUE;
            assert tzDstCache == null || (tzDstCache[0] == Long.MAX_VALUE && tzDstCache[1] == Long.MIN_VALUE && tzDstCache[2] == 0L);
            this.mergeBase = base;
            this.mergedLim = base;
            return this;
        }

        // Starts an expansion, or a date list, whose intervals begin at base.
        MergeRange of(int base, CairoConfiguration configuration, @Nullable SqlExecutionCircuitBreaker circuitBreaker) {
            of(base);
            this.circuitBreaker = circuitBreaker != null ? circuitBreaker : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            this.configuration = configuration;
            this.maxExpandedLeaves = Math.max(1, configuration.getSqlIntervalMaxExpandedLeaves());
            return this;
        }

        MergeRange ofChild(int base, MergeRange parent) {
            of(base);
            this.circuitBreaker = parent.circuitBreaker;
            this.configuration = parent.configuration;
            this.isMaxExpandedLeavesClampedToCap = parent.isMaxExpandedLeavesClampedToCap;
            this.leafCount = parent.leafCount;
            this.maxExpandedLeaves = parent.maxExpandedLeaves;
            return this;
        }

        MergeRange ofMonotone(int base) {
            of(base);
            this.isMonotoneDropsOnly = true;
            return this;
        }

        // Opens a merge range at base, nested in the current one, which the caller saves first.
        void openMergeRange(int base) {
            this.isInRangeTimeListSlot = false;
            this.mergeBase = base;
            this.mergeWorkDebt = 0;
            this.mergedLim = base;
            this.overCapMergeDebt = 0;
            this.ownMergeRangeDepth++;
            this.rangeMaxIntervals = -1L;
        }

        // Clears and reinitializes an already-acquired child merge range (used for tailMergeRange reuse).
        MergeRange resetChild(int base, MergeRange parent) {
            clear();
            return ofChild(base, parent);
        }

        // Resets the merge watermark and debt after flushing a compiled static segment.
        void resetMergeWatermark() {
            this.mergedLim = this.mergeBase;
            this.mergeWorkDebt = 0;
            this.overCapMergeDebt = 0;
        }

        void resolveListCalendarDuration(TimestampDriver timestampDriver) {
            this.canApplyListDurationEarly = false;
            this.listDurationDelta = 0L;
            this.listDurationMaxTimestamp = 0L;
            final CharSequence durationSeq = this.listDurationSeq;
            final int durationLo = this.listDurationLo;
            final int durationLim = this.listDurationLim;
            if (durationSeq == null || durationLo < 0 || durationLo >= durationLim) {
                return;
            }
            long runningDelta = 0L;
            long maxPrefix = 0L;
            int numStart = durationLo;
            int partCount = 0;
            for (int i = durationLo; i < durationLim; i++) {
                if (((i - durationLo) & ParsedIntervalSuffix.CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > durationLo) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final char c = durationSeq.charAt(i);
                if ((c == '-' || c == '+') && i == numStart) {
                    continue;
                }
                if ((c >= '0' && c <= '9') || c == '_') {
                    continue;
                }
                if (i == numStart || !CompiledTickExpression.isFixedDurationUnit(c)) {
                    return;
                }
                final int period;
                try {
                    period = Numbers.parseInt(durationSeq, numStart, i);
                } catch (NumericException e) {
                    return;
                }
                if (timestampDriver.add(0, c, 1) == Numbers.LONG_NULL) {
                    return;
                }
                final long partDelta = DateExpressionEvaluator.safeAdd(timestampDriver, 0L, c, period);
                if (partDelta == Numbers.LONG_NULL) {
                    return;
                }
                runningDelta = DateExpressionEvaluator.safeAddTicks(runningDelta, partDelta);
                if (runningDelta == Numbers.LONG_NULL || runningDelta < 0L) {
                    return;
                }
                if (runningDelta > maxPrefix) {
                    maxPrefix = runningDelta;
                }
                if ((++partCount & ParsedIntervalSuffix.CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                numStart = i + 1;
            }
            if (numStart < durationLim) {
                return;
            }
            this.canApplyListDurationEarly = true;
            this.listDurationDelta = runningDelta;
            this.listDurationMaxTimestamp = Long.MAX_VALUE - maxPrefix;
        }

        void resolveTimezone(
                TimestampDriver timestampDriver,
                CairoConfiguration configuration,
                CharSequence tz,
                int tzLo,
                int tzHi,
                int position
        ) throws SqlException {
            final long l = Dates.parseOffset(tz, tzLo, tzHi);
            if (l != Long.MIN_VALUE) {
                cacheTimezone(timestampDriver.fromMinutes(Numbers.decodeLowInt(l)), null);
            } else {
                cacheTimezone(Long.MIN_VALUE, resolveNamedTimeZone(timestampDriver, configuration, tz, tzLo, tzHi, position));
            }
        }

        // Closes a nested merge range and restores the enclosing one.
        void restoreMergeRange(int mergeBase, int mergedLim, int mergeWorkDebt, int overCapMergeDebt) {
            restoreMergeRange(mergeBase, mergedLim, mergeWorkDebt, overCapMergeDebt, -1L, false);
        }

        // Closes a nested merge range and restores the enclosing range-day state.
        void restoreMergeRange(int mergeBase, int mergedLim, int mergeWorkDebt, int overCapMergeDebt, long rangeMaxIntervals, boolean isInRangeTimeListSlot) {
            assert this.ownMergeRangeDepth > 0;
            this.ownMergeRangeDepth--;
            this.mergeBase = mergeBase;
            this.mergedLim = mergedLim;
            this.mergeWorkDebt = mergeWorkDebt;
            this.overCapMergeDebt = overCapMergeDebt;
            this.rangeMaxIntervals = rangeMaxIntervals;
            this.isInRangeTimeListSlot = isInRangeTimeListSlot;
        }

        boolean shouldFlushRangeEnd(CairoConfiguration configuration, int checks, LongList out, int creditLeaves) {
            if (out.size() <= mergedLim) {
                return false;
            }
            final int total = (out.size() - mergeBase) / 2;
            if (total < incrementalMergeThreshold(configuration)) {
                return false;
            }
            final int pending = (out.size() - mergedLim) / 2;
            if (Math.max(pending, creditLeaves) >= mergeWorkDebt) {
                return true;
            }
            if (!hasIntervalLimitCheck(checks)) {
                return false;
            }
            // pending < mergeWorkDebt implies mergeWorkDebt > 0, so an earlier unionRange() or
            // flushListCalendarTail() on this range already cached lastKnownIntervalLimit.
            assert lastKnownIntervalLimit >= 0;
            return total > lastKnownIntervalLimit && pending >= overCapMergeDebt;
        }

        boolean shouldMerge(CairoConfiguration configuration, LongList out) {
            final int threshold = cachedMergeThreshold(configuration);
            final int pending = (out.size() - mergedLim) / 2;
            if (isDiscardOnly) {
                return pending >= threshold;
            }
            final int growthThreshold = growthThreshold(threshold);
            if (pending < growthThreshold) {
                return false;
            }
            return pending >= mergeWorkDebt;
        }

        // Amortizes non-append merge overhead against pending leaves: unionAppendedIntervals()
        // touches or moves existing merged intervals only when new leaves land before the tail.
        // Charging that excess overhead to mergeWorkDebt keeps total merge work O(N) for
        // descending and ping-pong inputs without changing cadence for ascending streams.
        void updateWorkDebt(int overhead, int pendingBefore, int intervalCount, boolean isOverCap) {
            assert overhead >= 0;
            final boolean isOverCapBypass = isOverCap && pendingBefore < mergeWorkDebt;
            mergeWorkDebt = nextWorkDebt(mergeWorkDebt, overhead, pendingBefore, intervalCount);
            if (isOverCapBypass) {
                overCapMergeDebt = nextWorkDebt(overCapMergeDebt, overhead, pendingBefore, intervalCount);
            } else if (overCapMergeDebt > 0) {
                overCapMergeDebt = Math.max(0, overCapMergeDebt - pendingBefore);
            }
        }

        // Absorbs appended intervals in [mergedLim, size) that lie inside or extend a single
        // interval of the sorted, disjoint, non-adjacent prefix [0, mergedLim) without touching
        // a neighbor. Compacts unabsorbed intervals down to mergedLim and returns:
        //   1 when the union necessarily exceeds maxDropped,
        //   0 when every appended interval was absorbed and mergedLim / 2 <= maxDropped,
        //  -1 when unabsorbed intervals remain and callers must invoke unionAppendedIntervals().
        private static int absorbDroppedIntervals(LongList dropped, int mergedLim, long maxDropped) {
            final int size = dropped.size();
            assert mergedLim > 0 && (mergedLim & 1) == 0 && mergedLim < size && (size & 1) == 0;
            int writeIdx = mergedLim;
            boolean hasBridge = false;
            boolean hasExtended = false;
            for (int i = mergedLim; i < size; i += 2) {
                final long lo = dropped.getQuick(i);
                final long hi = dropped.getQuick(i + 1);
                assert hi >= lo;
                final int idx = findIntervalIndex(dropped, 0, mergedLim, lo);
                final long mLo = dropped.getQuick(idx);
                final long mHi = dropped.getQuick(idx + 1);
                if (lo >= mLo && (lo <= mHi || lo == mHi + 1L)) {
                    if (hi <= mHi) {
                        continue;
                    }
                    final int next = idx + 2;
                    if (next == mergedLim) {
                        dropped.setQuick(idx + 1, hi);
                        hasExtended = true;
                        continue;
                    }
                    final long nextLo = dropped.getQuick(next);
                    if (hi < nextLo && hi + 1L < nextLo) {
                        dropped.setQuick(idx + 1, hi);
                        hasExtended = true;
                        continue;
                    }
                    hasBridge = true;
                } else {
                    final int target = lo < mLo ? idx : idx + 2;
                    if (target < mergedLim) {
                        final long tLo = dropped.getQuick(target);
                        final long tHi = dropped.getQuick(target + 1);
                        if (hi >= tLo || hi + 1L == tLo) {
                            if (hi <= tHi) {
                                dropped.setQuick(target, lo);
                                hasExtended = true;
                                continue;
                            }
                            final int next = target + 2;
                            if (next == mergedLim) {
                                dropped.setQuick(target, lo);
                                dropped.setQuick(target + 1, hi);
                                hasExtended = true;
                                continue;
                            }
                            final long nextLo = dropped.getQuick(next);
                            if (hi < nextLo && hi + 1L < nextLo) {
                                dropped.setQuick(target, lo);
                                dropped.setQuick(target + 1, hi);
                                hasExtended = true;
                                continue;
                            }
                            hasBridge = true;
                        }
                    }
                }
                if (writeIdx != i) {
                    dropped.setQuick(writeIdx, lo);
                    dropped.setQuick(writeIdx + 1, hi);
                }
                writeIdx += 2;
            }
            dropped.setPos(writeIdx);
            final int mergedCount = mergedLim / 2;
            if (writeIdx == mergedLim) {
                return mergedCount > maxDropped ? 1 : 0;
            }
            if (!hasBridge && !hasExtended && mergedCount >= maxDropped) {
                return 1;
            }
            return -1;
        }

        private static int nextWorkDebt(int currentDebt, int overhead, int pending, int cap) {
            final long nextDebt = (long) currentDebt + overhead - pending;
            return nextDebt <= 0 ? 0 : (int) Math.min(nextDebt, cap);
        }

        private void addNonMonotoneDropped(long lo, long effectiveHi) {
            LongList dropped = droppedIntervals;
            if (dropped == null) {
                dropped = new LongList();
                droppedIntervals = dropped;
            }
            final int size = dropped.size();
            if (size == droppedMergedLim) {
                if (size == 0) {
                    dropped.add(lo, effectiveHi);
                    droppedMergedLim = 2;
                    hasUncheckedDrops = true;
                    return;
                }
                if (lo >= dropped.getQuick(size - 2)) {
                    final long prevHi = dropped.getQuick(size - 1);
                    // The two-clause check avoids prevHi + 1 wrapping around at Long.MAX_VALUE.
                    if (lo <= prevHi || lo == prevHi + 1) {
                        if (effectiveHi > prevHi) {
                            dropped.setQuick(size - 1, effectiveHi);
                        }
                        return;
                    }
                    dropped.add(lo, effectiveHi);
                    droppedMergedLim = size + 2;
                    hasUncheckedDrops = true;
                    return;
                }
                // Rewind droppedMergedLim by one interval so daily-reversed multi-slot drops stay
                // inside the unsorted suffix and merge in place without growing tlUnionScratch.
                droppedMergedLim = size - 2;
            }
            dropped.add(lo, effectiveHi);
            hasUncheckedDrops = true;
        }

        private int cachedMergeThreshold(CairoConfiguration cfg) {
            int threshold = cachedMergeThreshold;
            if (threshold == 0) {
                threshold = incrementalMergeThreshold(cfg);
                cachedMergeThreshold = threshold;
            }
            return threshold;
        }

        private long checkNonMonotoneDroppedLimit(
                CairoConfiguration configuration,
                int checks,
                long knownLimit,
                boolean forceCheck
        ) {
            assert hasUncheckedDrops && droppedIntervals != null && droppedIntervals.size() > 0;
            final int size = droppedIntervals.size();
            final long limit;
            if (knownLimit >= 0) {
                limit = knownLimit;
                lastKnownIntervalLimit = knownLimit;
            } else if (lastKnownIntervalLimit >= 0) {
                limit = lastKnownIntervalLimit;
            } else {
                final int mergeThreshold = cachedMergeThreshold(configuration);
                if (!forceCheck && size / 2 < mergeThreshold) {
                    return -1;
                }
                limit = effectiveIntervalLimit(configuration, checks);
                assert limit >= 0;
                lastKnownIntervalLimit = limit;
            }
            final long maxDropped = DROPPED_INTERVAL_LIMIT_MULTIPLIER * limit;
            if (size == droppedMergedLim) {
                if (size / 2 > maxDropped) {
                    return limit;
                }
                hasUncheckedDrops = false;
                return -1;
            }
            assert droppedMergedLim >= 0;
            final int mergeThreshold = cachedMergeThreshold(configuration);
            int pending = (size - droppedMergedLim) / 2;
            final boolean isForcedOverCap = forceCheck && size / 2 > maxDropped;
            if (isForcedOverCap || (size >= nextRangeMergeSize(0, droppedMergedLim, mergeThreshold, maxDropped, true)
                    && pending >= droppedMergeWorkDebt)) {
                // When droppedMergeWorkDebt == 0 and the unmerged tail is small relative to the
                // sorted prefix, absorb contained or single-neighbor-extending drops in place via
                // findIntervalIndex() to avoid unionAppendedIntervals() scratch allocations.
                // Include the single trailing interval rewound by addNonMonotoneDropped() as part
                // of the prefix during absorption, restoring droppedMergedLim only when every
                // remaining drop absorbs so unionAppendedIntervals() keeps its in-place append
                // fast path on daily-reversed runs.
                if (droppedMergeWorkDebt == 0 && pending <= (droppedMergedLim >>> 6)) {
                    final int absorbLim = droppedMergedLim + 2;
                    assert droppedIntervals.getQuick(droppedMergedLim - 1) < Long.MAX_VALUE
                            && droppedIntervals.getQuick(droppedMergedLim) > droppedIntervals.getQuick(droppedMergedLim - 1) + 1L;
                    assert absorbLim < size;
                    final int absorbed = absorbDroppedIntervals(droppedIntervals, absorbLim, maxDropped);
                    if (absorbed > 0) {
                        return limit;
                    }
                    if (absorbed == 0) {
                        droppedMergedLim = absorbLim;
                        hasUncheckedDrops = false;
                        return -1;
                    }
                    pending = (droppedIntervals.size() - droppedMergedLim) / 2;
                    assert pending > 0;
                }
                final int mergeWork = unionAppendedIntervals(droppedIntervals, 0, droppedMergedLim);
                if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
                    droppedMergeIntervalCount.addAndGet(mergeWork);
                }
                droppedMergedLim = droppedIntervals.size();
                final int mergedCount = droppedMergedLim / 2;
                final int overhead = Math.max(0, mergeWork - pending);
                final int maxDebt = (int) Math.min(mergedCount, Math.max(mergeThreshold, maxDropped >>> 2));
                droppedMergeWorkDebt = nextWorkDebt(droppedMergeWorkDebt, overhead, pending, maxDebt);
                if (mergedCount > maxDropped) {
                    return limit;
                }
            }
            if (droppedIntervals.size() / 2 <= maxDropped) {
                hasUncheckedDrops = false;
            }
            return -1;
        }
    }

    /**
     * Lazily-parsed trailing {@code ';duration'} or {@code ';duration;period;count'} suffix shared
     * across all leaves of an expansion so the parser neither copies nor re-parses the suffix per
     * leaf. Consecutive fixed-length duration units fold into an exact tick delta plus inclusive
     * safe-anchor bounds preserving intermediate overflow checks; calendar units ({@code M}/{@code y})
     * and steps whose sum from zero overflows {@code Long.MAX_VALUE} evaluate step-by-step from a
     * lazily allocated list.
     */
    private static final class ParsedIntervalSuffix implements Mutable {
        private static final int CIRCUIT_BREAKER_CHAR_MASK = IntervalUtils.CIRCUIT_BREAKER_CHAR_MASK;
        private static final int CIRCUIT_BREAKER_PART_MASK = IntervalUtils.CIRCUIT_BREAKER_PART_MASK;
        private static final int TAIL_COUNT = 2;
        private static final int TAIL_PERIOD_COUNT = 1;
        private static final int TAIL_RAW = 3;
        private static final int TAIL_UNPARSED = 0;

        int count;
        long fixedDelta;
        boolean hasFixedDelta;
        boolean hasPreParsedRepeat;
        boolean isDiscardVariableParts;
        boolean isParsed;
        int lim;
        long maxTimestamp;
        long minTimestamp;
        int period;
        char periodType = PeriodType.NONE;
        int semicolonPos = -1;
        CharSequence seq;
        int tailCount;
        int tailKind;
        int tailPeriod;
        char tailPeriodType = PeriodType.NONE;
        @Nullable LongList variableParts;
        int variableStepCount;

        @Override
        public void clear() {
            clear(MAX_RETAINED_SCRATCH_CAPACITY);
        }

        /**
         * Appends this trailing suffix onto an element that already contains {@code elemSemiCount}
         * depth-0 semicolons, scanning a valid {@code ';period;count'} or {@code ';count'} tail once
         * so each leaf avoids copying leading-zero padding.
         */
        void appendSplitTailTo(StringSink dst, int elemSemiCount, SqlExecutionCircuitBreaker circuitBreaker) {
            ensureTailParsed(circuitBreaker);
            if (elemSemiCount == 1 && tailKind == TAIL_PERIOD_COUNT) {
                dst.putAscii(';').put(tailPeriod).putAscii(tailPeriodType).putAscii(';').put(tailCount);
            } else if (elemSemiCount == 2 && tailKind == TAIL_COUNT) {
                dst.putAscii(';').put(tailCount);
            } else {
                dst.put(seq, semicolonPos, lim);
            }
        }

        long applyDuration(
                TimestampDriver timestampDriver,
                long timestamp,
                int position,
                SqlExecutionCircuitBreaker circuitBreaker
        ) throws SqlException {
            if (hasFixedDelta) {
                if (timestamp < minTimestamp || timestamp > maxTimestamp) {
                    throw DateExpressionEvaluator.timestampRangeException(position, timestampDriver);
                }
                return timestamp + fixedDelta;
            }
            assert !isDiscardVariableParts;
            final LongList parts = variableParts;
            assert parts != null;
            final long result = CompiledTickExpression.applyFoldedDuration(
                    timestampDriver, parts, 0, parts.size(), timestamp, circuitBreaker
            );
            if (result == Numbers.LONG_NULL) {
                throw DateExpressionEvaluator.timestampRangeException(position, timestampDriver);
            }
            return result;
        }

        void clear(int maxVariablePartsCapacity) {
            if (variableParts != null) {
                if (variableParts.capacity() > maxVariablePartsCapacity) {
                    variableParts = null;
                } else {
                    variableParts.clear();
                }
            }
            count = 0;
            fixedDelta = 0L;
            hasFixedDelta = false;
            hasPreParsedRepeat = false;
            isDiscardVariableParts = false;
            isParsed = false;
            lim = 0;
            maxTimestamp = 0L;
            minTimestamp = 0L;
            period = 0;
            periodType = PeriodType.NONE;
            semicolonPos = -1;
            seq = null;
            tailCount = 0;
            tailKind = TAIL_UNPARSED;
            tailPeriod = 0;
            tailPeriodType = PeriodType.NONE;
            variableStepCount = 0;
        }

        ParsedIntervalSuffix discardVariableParts() {
            isDiscardVariableParts = true;
            return this;
        }

        void ensureTailParsed(SqlExecutionCircuitBreaker circuitBreaker) {
            if (tailKind != TAIL_UNPARSED) {
                return;
            }
            int secondSemi = -1;
            int semiCount = 0;
            for (int i = semicolonPos; i < lim; i++) {
                if (((i - semicolonPos) & CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > semicolonPos) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                if (seq.charAt(i) == ';') {
                    semiCount++;
                    if (semiCount == 2) {
                        secondSemi = i;
                    } else if (semiCount > 2) {
                        break;
                    }
                }
            }
            tailKind = TAIL_RAW;
            if (semiCount == 2 && secondSemi - 1 > semicolonPos + 1) {
                final char pt = seq.charAt(secondSemi - 1);
                if (isRepeatPeriodType(pt)) {
                    try {
                        final int p = Numbers.parseInt(seq, semicolonPos + 1, secondSemi - 1);
                        final int c = Numbers.parseInt(seq, secondSemi + 1, lim);
                        if (c >= 1) {
                            tailKind = TAIL_PERIOD_COUNT;
                            tailPeriod = p;
                            tailPeriodType = pt;
                            tailCount = c;
                        }
                    } catch (NumericException ignore) {
                        // Keep TAIL_RAW so parseIntervalSuffix produces the exact original error.
                    }
                }
            } else if (semiCount == 1) {
                try {
                    final int c = Numbers.parseInt(seq, semicolonPos + 1, lim);
                    if (c >= 1) {
                        tailKind = TAIL_COUNT;
                        tailCount = c;
                    }
                } catch (NumericException ignore) {
                    // Keep TAIL_RAW.
                }
            }
        }

        ParsedIntervalSuffix of(CharSequence seq, int semicolonPos, int lim) {
            clear();
            this.seq = seq;
            this.semicolonPos = semicolonPos;
            this.lim = lim;
            return this;
        }

        ParsedIntervalSuffix ofSplitRepeat(
                CharSequence seq,
                int semicolonPos,
                int durLim,
                int repeatPeriod,
                char repeatPeriodType,
                int repeatCount
        ) {
            clear();
            this.seq = seq;
            this.semicolonPos = semicolonPos;
            this.lim = durLim;
            this.period = repeatPeriod;
            this.periodType = repeatPeriodType;
            this.count = repeatCount;
            this.hasPreParsedRepeat = true;
            return this;
        }

        long parseAndApplyDuration(
                TimestampDriver timestampDriver,
                long timestamp,
                CharSequence durSeq,
                int lo,
                int lim,
                int position,
                @Nullable MergeRange mergeRange,
                int maxExpandedLeaves,
                SqlExecutionCircuitBreaker circuitBreaker
        ) throws SqlException {
            if (variableParts != null) {
                variableParts.clear();
            }
            variableStepCount = 0;
            boolean isAllFixed = true;
            boolean hasRunParts = false;
            long runDelta = 0L;
            long runMinPrefix = 0L;
            long runMaxPrefix = 0L;
            int partCount = 0;
            int numStart = lo;

            for (int i = lo; i < lim; i++) {
                if (((i - lo) & CIRCUIT_BREAKER_CHAR_MASK) == 0 && i > lo) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final char c = durSeq.charAt(i);
                if ((c == '-' || c == '+') && i == numStart) {
                    continue;
                }
                if ((c >= '0' && c <= '9') || c == '_') {
                    continue;
                }
                if (i == numStart) {
                    throw SqlException.$(position, "Expected number before unit '").put(c).put('\'');
                }
                final int partValue;
                try {
                    partValue = Numbers.parseInt(durSeq, numStart, i);
                } catch (NumericException e) {
                    throw SqlException.$(position, "Duration not a number: ").put(durSeq, numStart, i);
                }
                if (timestampDriver.add(0, c, 1) == Numbers.LONG_NULL) {
                    throw SqlException.$(position, "Invalid duration unit: ").put(c);
                }
                timestamp = DateExpressionEvaluator.safeAdd(timestampDriver, timestamp, c, partValue);
                if (timestamp == Numbers.LONG_NULL) {
                    throw DateExpressionEvaluator.timestampRangeException(position, timestampDriver);
                }
                if ((++partCount & CIRCUIT_BREAKER_PART_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }

                boolean isFolded = false;
                if (CompiledTickExpression.isFixedDurationUnit(c)) {
                    final long partDelta = DateExpressionEvaluator.safeAdd(timestampDriver, 0L, c, partValue);
                    if (partDelta != Numbers.LONG_NULL) {
                        final long nextDelta = DateExpressionEvaluator.safeAddTicks(runDelta, partDelta);
                        if (nextDelta != Numbers.LONG_NULL) {
                            runDelta = nextDelta;
                            if (runDelta < runMinPrefix) {
                                runMinPrefix = runDelta;
                            }
                            if (runDelta > runMaxPrefix) {
                                runMaxPrefix = runDelta;
                            }
                            hasRunParts = true;
                            isFolded = true;
                        }
                    }
                }
                if (!isFolded) {
                    isAllFixed = false;
                    if (hasRunParts) {
                        appendFixedRun(runMinPrefix, runMaxPrefix, runDelta, position, mergeRange, maxExpandedLeaves);
                        runDelta = 0L;
                        runMinPrefix = 0L;
                        runMaxPrefix = 0L;
                        hasRunParts = false;
                    }
                    appendRawPart(c, partValue, position, mergeRange, maxExpandedLeaves);
                }
                numStart = i + 1;
            }
            if (numStart < lim) {
                throw SqlException.$(position, "Missing unit at end of duration");
            }
            if (isAllFixed) {
                hasFixedDelta = true;
                fixedDelta = runDelta;
                minTimestamp = (Long.MIN_VALUE + 1L) - runMinPrefix;
                maxTimestamp = Long.MAX_VALUE - runMaxPrefix;
                variableStepCount = partCount > 0 ? 1 : 0;
            } else {
                hasFixedDelta = false;
                if (hasRunParts) {
                    appendFixedRun(runMinPrefix, runMaxPrefix, runDelta, position, mergeRange, maxExpandedLeaves);
                }
            }
            return timestamp;
        }

        int variablePartsCapacity() {
            return variableParts != null ? variableParts.capacity() : 0;
        }

        private void appendFixedRun(
                long runMinPrefix,
                long runMaxPrefix,
                long runDelta,
                int position,
                @Nullable MergeRange mergeRange,
                int maxExpandedLeaves
        ) throws SqlException {
            recordVariableStep(position, mergeRange, maxExpandedLeaves);
            if (!isDiscardVariableParts) {
                appendFoldedFixedRun(ensureVariableParts(), runMinPrefix, runMaxPrefix, runDelta);
            }
        }

        private void appendRawPart(
                char unit,
                int value,
                int position,
                @Nullable MergeRange mergeRange,
                int maxExpandedLeaves
        ) throws SqlException {
            recordVariableStep(position, mergeRange, maxExpandedLeaves);
            if (!isDiscardVariableParts) {
                ensureVariableParts().add(CompiledTickExpression.encodeDuration(unit, value));
            }
        }

        private LongList ensureVariableParts() {
            if (variableParts == null) {
                variableParts = new LongList(8);
            }
            return variableParts;
        }

        private void recordVariableStep(
                int position,
                @Nullable MergeRange mergeRange,
                int maxExpandedLeaves
        ) throws SqlException {
            if (++variableStepCount > 1) {
                if (mergeRange != null) {
                    mergeRange.checkWorkUnit(position);
                } else if (variableStepCount > maxExpandedLeaves) {
                    throw maxExpandedLeavesException(position, maxExpandedLeaves);
                }
            }
        }
    }

    /**
     * The clip, day filter, timezone and tick calendar steps of an element of a date list, a day
     * of a date variable range, or an element of a time list, for the intervals from {@code lo}
     * on. The element runs them once its expansion completes. The incremental merge runs the
     * steps of all enclosing elements first, then moves {@code lo} past the merged intervals, so
     * that it never combines an interval with one that has not been through its steps yet.
     */
    private static class PendingSteps implements Mutable {
        // the UTC windows of a clip that runs after the timezone step, sorted and apart
        final LongList clipWindows = new LongList(4);
        @Nullable ParsedIntervalSuffix calendarDurationSuffix;
        long clipHi;
        long clipLo;
        int dayFilterMask;
        // the start of the intervals of this element that the steps that wait for its end run on,
        // which the incremental merges leave in place, see isLocalDeferred()
        int deferredLo;
        int durationLim;
        int durationLo = -1;
        CharSequence durationSeq;
        LongList exchangeSchedule;
        boolean hasParsedTz;
        // the intervals of this element come from a time list, which has run the clip, day filter
        // and timezone steps of this element on them
        boolean hasTimeList;
        // Each incremental merge of the expansion of this element unions the intervals added since
        // the last merge of its range into those that merge left, see unionAppendedIntervals(), rather
        // than all of them. compileStaticElement() sets it for the own extents of a fixed date, and
        // expandDateList() for each element of a list that CompiledTickExpression parses first, as own
        // extents stay apart where windows merged.
        boolean isAppendedUnion;
        boolean isClipped;
        // the clip runs after the timezone step, to clipWindows
        boolean isClippedInUtc;
        boolean isDayFiltered;
        // the dates of this element parse with the duration of the list after their only ';', which
        // fails them as it does without a tick calendar, but keep their own extent: the tick calendar
        // of the list adds the duration to what its sessions keep, see parseTickExpr()
        boolean isDurationAfterCalendar;
        // an element of a date list, or a day of a date variable range, rather than a time list element
        boolean isElement;
        boolean isMultiDayIgnored;
        // whether the timezone of this element has been applied/validated on at least one interval
        // or slot; when false at the end of an element with tzLo >= 0 (e.g. every time-list slot
        // overrode it), the caller validates the shadowed timezone so an invalid one still fails
        boolean isTzUsed;
        // the start of the intervals that the steps an incremental merge runs before it unions them
        // have not run on yet
        int lo;
        @Nullable long[] nextDstCache;
        long numericTzOffset = Long.MIN_VALUE;
        @Nullable long[] ownDstCache;
        PendingSteps parent;
        @Nullable MergeRange tzCacheOwner;
        int tzHi = -1;
        int tzLo = -1;
        TimeZoneRules tzRules;
        CharSequence tzSeq;

        @Override
        public void clear() {
            calendarDurationSuffix = null;
            clipWindows.clear();
            clipHi = 0;
            clipLo = 0;
            dayFilterMask = 0;
            deferredLo = 0;
            durationLim = 0;
            durationLo = -1;
            durationSeq = null;
            exchangeSchedule = null;
            hasParsedTz = false;
            hasTimeList = false;
            isAppendedUnion = false;
            isClipped = false;
            isClippedInUtc = false;
            isDayFiltered = false;
            isDurationAfterCalendar = false;
            isElement = false;
            isMultiDayIgnored = false;
            isTzUsed = false;
            lo = 0;
            nextDstCache = null;
            numericTzOffset = Long.MIN_VALUE;
            if (ownDstCache != null) {
                ownDstCache[0] = Long.MAX_VALUE;
                ownDstCache[1] = Long.MIN_VALUE;
                ownDstCache[2] = 0L;
            }
            parent = null;
            tzCacheOwner = null;
            tzHi = -1;
            tzLo = -1;
            tzRules = null;
            tzSeq = null;
        }

        long[] ensureOwnDstCache() {
            if (ownDstCache == null) {
                ownDstCache = new long[]{Long.MAX_VALUE, Long.MIN_VALUE, 0L};
            }
            return ownDstCache;
        }

        // Whether the clip, day filter and timezone steps of this element wait for its end, as its tick
        // calendar always does. An expanding day filter (year, month or week precision) keeps the days
        // of an interval that match, whatever the blocks a union joined them into, so the incremental
        // merges join the intervals before it, as they join them before a tick calendar, and the
        // timezone, which converts local time, runs after it. A date-precise filter keeps or drops each
        // interval by the day it starts on, so it runs before every union.
        boolean isLocalDeferred() {
            return isElement && isDayFiltered && !isMultiDayIgnored;
        }

        // Starts the steps of an element, a day or a slot whose intervals begin at lo.
        void startAt(int lo) {
            this.lo = lo;
            this.deferredLo = lo;
        }
    }

    private static final class TimeListSlot implements Mutable {
        int elemStart;
        boolean hasParsedTz;
        boolean hasSplitChecked;
        boolean isRawSplitFallback;
        @Nullable long[] nextDstCache;
        long numericTzOffset = Long.MIN_VALUE;
        int semiPos = -1;
        int slotSemiCount;
        @Nullable ParsedIntervalSuffix slotSuffix;
        int timeEnd;
        int timePartEnd;
        int tzHi = -1;
        int tzLo = -1;
        @Nullable TimeZoneRules tzRules;

        @Override
        public void clear() {
            elemStart = 0;
            hasParsedTz = false;
            hasSplitChecked = false;
            isRawSplitFallback = false;
            if (nextDstCache != null) {
                nextDstCache[0] = Long.MAX_VALUE;
                nextDstCache[1] = Long.MIN_VALUE;
                nextDstCache[2] = 0L;
            }
            numericTzOffset = Long.MIN_VALUE;
            semiPos = -1;
            slotSemiCount = 0;
            if (slotSuffix != null) {
                slotSuffix.clear(MAX_RETAINED_SLOT_VARIABLE_PARTS_CAPACITY);
            }
            timeEnd = 0;
            timePartEnd = 0;
            tzHi = -1;
            tzLo = -1;
            tzRules = null;
        }

        void ensureNextDstCache() {
            if (nextDstCache == null) {
                nextDstCache = new long[]{Long.MAX_VALUE, Long.MIN_VALUE, 0L};
            }
        }

        ParsedIntervalSuffix ensureSlotSuffix() {
            if (slotSuffix == null) {
                slotSuffix = new ParsedIntervalSuffix();
            }
            return slotSuffix;
        }

        int slotSuffixVariablePartsCapacity() {
            return slotSuffix != null ? slotSuffix.variablePartsCapacity() : 0;
        }
    }
}
