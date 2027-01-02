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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TickCalendarService;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.FiberLocal;
import io.questdb.std.Interval;
import io.questdb.std.LongGroupSort;
import io.questdb.std.LongList;
import io.questdb.std.LongLongHashSet;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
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

public final class IntervalUtils {
    public static final int HI_INDEX = 1;
    public static final int LO_INDEX = 0;
    public static final int OPERATION_PERIOD_TYPE_ADJUSTMENT_INDEX = 2;
    public static final int PERIOD_COUNT_INDEX = 3;
    public static final int STATIC_LONGS_PER_DYNAMIC_INTERVAL = 4;

    private static final int FRIDAY = 5;
    // Day of week constants (Monday=1, Sunday=7, matching TimestampDriver.getDayOfWeek())
    private static final int MONDAY = 1;
    private static final int SATURDAY = 6;
    private static final int SUNDAY = 7;
    private static final int DAY_FILTER_WEEKEND = (1 << (SATURDAY - 1)) | (1 << (SUNDAY - 1)); // Sat-Sun
    private static final int THURSDAY = 4;
    private static final int TUESDAY = 2;
    private static final int WEDNESDAY = 3;
    // Day filter bitmask constants (bit 0 = Monday, bit 6 = Sunday)
    private static final int DAY_FILTER_WORKDAY = (1 << (MONDAY - 1)) | (1 << (TUESDAY - 1)) | (1 << (WEDNESDAY - 1))
            | (1 << (THURSDAY - 1)) | (1 << (FRIDAY - 1)); // Mon-Fri
    // compileTickExpr thread-locals (3 sinks + 2 LongLists + 1 LongLongHashSet):
    //   tlCompileDateVarElements — the date variable elements of the date list being compiled, by
    //                              their IR words
    //   tlCompileSink1  — day-filter stripping (effectiveSeq)
    //   tlCompileSink2  — time override parsing (parseSink)
    //   tlCompileSink3  — bracket expansion inside static elements (expansionSink)
    //   tlCompileStaticIntervals — the static intervals of the date list being compiled, with the
    //                              day filter and the time zone applied
    //   tlCompileTmp    — scratch list for intermediate parsing
    private static final FiberLocal<LongLongHashSet> tlCompileDateVarElements = new FiberLocal<>(
            () -> new LongLongHashSet(16, 0.5, Long.MIN_VALUE, LongLongHashSet.LONG_LONG_STRATEGY)
    );
    private static final FiberLocal<StringSink> tlCompileSink1 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<StringSink> tlCompileSink2 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<StringSink> tlCompileSink3 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<LongList> tlCompileStaticIntervals = new FiberLocal<>(LongList::new);
    private static final FiberLocal<LongList> tlCompileTmp = new FiberLocal<>(LongList::new);
    private static final FiberLocal<StringSink> tlDateVarSink = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<FlyweightCharSequence> tlExchangeCs = new FiberLocal<>(FlyweightCharSequence::new);
    private static final FiberLocal<LongList> tlExchangeFilterTemp = new FiberLocal<>(LongList::new);
    private static final FiberLocal<ObjectStackPool<StringSink>> tlExpansionSinks =
            new FiberLocal<>(() -> new ObjectStackPool<>(StringSink::new, 2));
    private static final FiberLocal<PendingDayFilter> tlPendingDayFilter = new FiberLocal<>(PendingDayFilter::new);
    private static final FiberLocal<StringSink> tlSink1 = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<StringSink> tlSink2 = new FiberLocal<>(StringSink::new);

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
     * The expression is also validated at compile time by running
     * {@link #parseTickExpr} with the current timestamp. This ensures
     * structural errors are caught early.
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
        return compileTickExpr(timestampDriver, configuration, seq, lo, lim, position, timestampDriver.getTimestampType());
    }

    /**
     * Compiles a tick expression with date variables as
     * {@link #compileTickExpr(TimestampDriver, CairoConfiguration, CharSequence, int, int, int)} does, reading an epoch
     * number among its static elements in the unit of {@code epochType}.
     *
     * @param epochType the type whose unit an epoch number spells: the driver's timestamp type, or DATE for
     *                  milliseconds
     */
    public static CompiledTickExpression compileTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            int epochType
    ) throws SqlException {
        StringSink sink = tlCompileSink1.get();
        sink.clear();
        LongList tmp = tlCompileTmp.get();
        tmp.clear();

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

        // Build IR using LongList — no manual capacity management, no shift hack.
        // Layout: [header, numericTz, elemCount, timeOverrideCount, durationPartCount,
        //          durationParts..., timeOverrides..., elements...]
        LongList irList = new LongList(64);
        irList.add(0L);               // [0] header placeholder
        irList.add(numericTzOffset);   // [1] numeric timezone offset
        irList.add(0L);               // [2] element count placeholder
        irList.add(0L);               // [3] time override count placeholder
        irList.add(0L);               // [4] duration part count placeholder
        assert irList.size() == CompiledTickExpression.IR_PREFIX_SIZE;

        // 3c: Duration parts
        int durationPartCount = 0;
        if (durationSemicolon >= 0) {
            durationPartCount = compileDurationParts(effectiveSeq, durationSemicolon + 1, durationHi, position, irList);
        }
        boolean hasDurationWithExchange = exchangeSchedule != null && durationPartCount > 0;

        // 3d: Time overrides
        int timeLo = suffixLo;
        int timeHi = compileSuffixTimeHi(tzMarkerPos, durationSemicolon, durationHi);

        // Second sink for parsing (sink may be effectiveSeq)
        StringSink parseSink = (effectiveSeq == sink) ? tlCompileSink2.get() : sink;
        parseSink.clear();

        int timeOverrideCount = 0;
        if (timeLo < timeHi) {
            timeOverrideCount = compileTimeOverrides(
                    timestampDriver, configuration, effectiveSeq,
                    timeLo, timeHi, position, irList, parseSink, tmp, epochType
            );
        }

        final int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();

        // Phase 4: Append elements to IR
        int elemCount = compileElements(
                timestampDriver, configuration, effectiveSeq,
                elemListLo, elemListHi, isBareVar,
                timeLo, timeHi, timeOverrideCount, tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                position, irList, parseSink, tmp, epochType, maxIntervalsAfterMerge
        );

        // Phase 5: Finalize header and counts
        irList.setQuick(
                CompiledTickExpression.IR_HEADER_INDEX,
                CompiledTickExpression.encodeHeader(hasDurationWithExchange, dayFilterMask)
        );
        irList.setQuick(CompiledTickExpression.IR_ELEM_COUNT_INDEX, elemCount);
        irList.setQuick(CompiledTickExpression.IR_TIME_OVERRIDE_COUNT_INDEX, timeOverrideCount);
        irList.setQuick(CompiledTickExpression.IR_DURATION_COUNT_INDEX, durationPartCount);

        return new CompiledTickExpression(
                timestampDriver,
                irList,
                seq.subSequence(lo, lim),
                tzRules,
                configuration.getDefaultDateLocale(),
                exchangeSchedule,
                maxIntervalsAfterMerge
        );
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
        // the count field has 24 bits
        return Numbers.decodeHighInt(intervals.getQuick(index + PERIOD_COUNT_INDEX)) & 0x00FFFFFF;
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
                // the count field has 24 bits
                Numbers.encodeLowHighInts(period, periodCount & 0x00FFFFFF)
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

    public static TimestampDriver getTimestampDriverByIntervalType(int intervalType) {
        assert ColumnType.isInterval(intervalType);
        if (intervalType == ColumnType.INTERVAL_TIMESTAMP_NANO) {
            return NanosTimestampDriver.INSTANCE;
        }
        return MicrosTimestampDriver.INSTANCE;
    }

    /**
     * The timestamp type of the bounds of an interval of the given type. An untyped NULL reads as an interval of
     * microsecond bounds.
     */
    public static int getTimestampTypeByIntervalType(int intervalType) {
        assert ColumnType.isInterval(intervalType) || ColumnType.isNull(intervalType);
        return switch (intervalType) {
            case ColumnType.NULL, ColumnType.INTERVAL_RAW, ColumnType.INTERVAL_TIMESTAMP_MICRO ->
                    ColumnType.TIMESTAMP_MICRO;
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

                writePoint = append(concatenatedIntervals, writePoint, Math.max(aLo, bLo), Math.min(aHi, bHi));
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
        parseTickExpr(timestampDriver, configuration, seq, lo, lim, position, out, sink, nowTimestamp, timestampDriver.getTimestampType());
    }

    /**
     * Parses a TICK interval expression with a custom "now" as
     * {@link #parseTickExpr(TimestampDriver, CairoConfiguration, CharSequence, int, int, int, LongList, StringSink, long)}
     * does, reading every epoch number the text spells in the unit of {@code epochType}. A number reads as an epoch only
     * when it is the whole text, as written or as a day filter, a bracket expansion or a date list rebuilds it, and
     * neither a date nor an interval, so the inner range of a quoted token never does.
     *
     * @param epochType the type whose unit an epoch number spells: the driver's timestamp type, or DATE for
     *                  milliseconds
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
            int epochType
    ) throws SqlException {
        parseTickExpr(timestampDriver, configuration, seq, lo, lim, position, out, sink, nowTimestamp, epochType, NanosTimestampDriver.INSTANCE);
    }

    /**
     * Overload of {@link #parseTickExpr(TimestampDriver, CairoConfiguration, CharSequence, int, int, int, LongList, StringSink, long, int)}
     * allowing callers (such as DELETE predicate compilation) to supply a checked nanosecond driver
     * for sub-microsecond precision expressions.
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
            int epochType,
            TimestampDriver subPrecisionDriver
    ) throws SqlException {
        assert configuration.getSqlIntervalMaxIntervalsAfterMerge() > configuration.getSqlIntervalIncrementalMergeThreshold()
                : "sqlIntervalMaxIntervalsAfterMerge must be greater than sqlIntervalIncrementalMergeThreshold";
        if (hasSubPrecisionDigits(timestampDriver, seq, lo, lim)) {
            parseSubPrecisionTickExpr(timestampDriver, configuration, seq, lo, lim, position, out, sink, nowTimestamp, epochType, subPrecisionDriver);
            return;
        }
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
            expandDateListWithExchange(
                    timestampDriver, configuration, effectiveSeq, effectiveSeqLo, effectiveSeqLim,
                    position, out, dateSink, outSize, dayFilterMask, exchangeSchedule, nowTimestamp, epochType
            );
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
            // Note: 'T' is only a time suffix if followed by a digit (e.g., T09:30)
            // This allows variable names containing 'T' like $TOMORROW
            // Note: ',' is a stop character - comma lists require brackets
            int exprEnd = effectiveSeqLo;
            while (exprEnd < effectiveSeqLim) {
                char c = effectiveSeq.charAt(exprEnd);
                // Stop at suffix markers (but allow '..' for ranges, and '+'/'-' for arithmetic)
                if (c == '@' || c == ';' || c == ',') {
                    break;
                }
                // 'T' is only a time suffix if followed by a digit
                if (c == 'T' && exprEnd + 1 < effectiveSeqLim && Chars.isAsciiDigit(effectiveSeq.charAt(exprEnd + 1))) {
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

            expandDateListWithExchange(
                    timestampDriver, configuration, wrappedSink, 0, wrappedSink.length(),
                    position, out, dateSink, outSize, dayFilterMask, exchangeSchedule, nowTimestamp, epochType
            );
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
                expandDateListWithExchange(
                        timestampDriver, configuration, wrappedSink, 0, wrappedSink.length(),
                        position, out, dateSink, outSize, dayFilterMask, exchangeSchedule, nowTimestamp, epochType
                );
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
        int effectiveLim = effectiveSeqLim;

        // Use a separate sink for timezone reconstruction to avoid conflicts
        StringSink tzSink = dayFilterMarkerPos >= 0 ? tlSink1.get() : sink;

        if (tzMarkerPos >= 0) {
            // Extract timezone bounds
            tzLo = tzMarkerPos + 1;
            tzHi = semicolonPos >= 0 ? semicolonPos : effectiveSeqLim;
            // Adjust date limit to exclude timezone
            effectiveDateLim = tzMarkerPos;
            // Build the interval string without timezone but with duration suffix
            // e.g., "2024-01-01T08:00@Europe/London;1h" -> "2024-01-01T08:00;1h"
            if (semicolonPos >= 0) {
                // Has duration suffix - we need to reconstruct the string
                tzSink.clear();
                tzSink.put(effectiveSeq, effectiveSeqLo, tzMarkerPos);
                tzSink.put(effectiveSeq, semicolonPos, effectiveSeqLim);
                effectiveLim = tzSink.length();
                effectiveDateLim = tzMarkerPos - effectiveSeqLo; // Position in tzSink
            } else {
                effectiveLim = tzMarkerPos;
            }
        }

        int outSize = out.size();

        if (!hasBrackets) {
            // When tick calendar filter AND duration are both present, parse without duration first,
            // apply the filter, then extend intervals with duration
            boolean hasDurationWithExchange = exchangeSchedule != null && semicolonPos >= 0;
            if (hasDurationWithExchange) {
                // Parse without duration - use dateLim which excludes the duration suffix
                if (tzMarkerPos >= 0) {
                    // Reconstruct without timezone and without duration
                    parseIntervalSuffix(timestampDriver, effectiveSeq, effectiveSeqLo, tzMarkerPos, position, out, IntervalOperation.INTERSECT, epochType);
                } else {
                    parseIntervalSuffix(timestampDriver, effectiveSeq, effectiveSeqLo, dateLim, position, out, IntervalOperation.INTERSECT, epochType);
                }
            } else if (tzMarkerPos >= 0 && semicolonPos >= 0) {
                // Parse from reconstructed tzSink
                parseIntervalSuffix(timestampDriver, tzSink, 0, effectiveLim, position, out, IntervalOperation.INTERSECT, epochType);
            } else if (tzMarkerPos >= 0) {
                // No semicolon, just truncate at timezone marker
                parseIntervalSuffix(timestampDriver, effectiveSeq, effectiveSeqLo, effectiveLim, position, out, IntervalOperation.INTERSECT, epochType);
            } else {
                parseIntervalSuffix(timestampDriver, effectiveSeq, effectiveSeqLo, effectiveSeqLim, position, out, IntervalOperation.INTERSECT, epochType);
            }
            applyLastEncodedInterval(timestampDriver, out);
            // Day filter applies BEFORE timezone conversion (based on local time)
            if (dayFilterMask != 0) {
                // the '#' token is parsed as a day filter only when it names no tick calendar
                assert exchangeSchedule == null;
                applyDayFilter(
                        timestampDriver,
                        out,
                        outSize,
                        dayFilterMask,
                        hasDatePrecision(effectiveSeq, effectiveSeqLo, effectiveDateLim)
                );
            }
            // Apply timezone conversion if present (before tick calendar filter)
            if (tzMarkerPos >= 0) {
                applyTimezoneToIntervals(timestampDriver, configuration, out, outSize, effectiveSeq, tzLo, tzHi, position);
            }
            // Tick calendar filter applies AFTER timezone conversion (intersects with UTC trading hours)
            if (exchangeSchedule != null) {
                applyExchangeFilterAndDuration(timestampDriver, exchangeSchedule, out, outSize, effectiveSeq,
                        semicolonPos >= 0 ? semicolonPos + 1 : -1, effectiveSeqLim, position);
            }
            // Both passes above can reorder intervals or make them overlap, e.g. a DST gap shift
            // or a duration longer than a lunch break. Interval scans need a sorted, disjoint list.
            if (tzMarkerPos >= 0 || exchangeSchedule != null) {
                sortAndUnionInPlace(out, outSize);
            }
            return;
        }

        StringSink reconstructSink = dayFilterMarkerPos >= 0 ? tlSink2.get() : sink;
        reconstructSink.clear();
        CharSequence parseSeq = effectiveSeq;
        int parseLo = effectiveSeqLo;
        int parseDateLim = effectiveDateLim;
        int parseLim = effectiveSeqLim;

        // When tick calendar filter AND duration are both present, exclude duration from parsing
        // Duration will be applied after the tick calendar filter
        boolean excludeDurationFromParsing = exchangeSchedule != null && semicolonPos >= 0;

        if (tzMarkerPos >= 0) {
            // Reconstruct the string without timezone
            reconstructSink.put(effectiveSeq, effectiveSeqLo, tzMarkerPos);
            if (semicolonPos >= 0 && !excludeDurationFromParsing) {
                reconstructSink.put(effectiveSeq, semicolonPos, effectiveSeqLim);
            }
            parseSeq = reconstructSink;
            parseLo = 0;
            parseDateLim = tzMarkerPos - effectiveSeqLo;
            parseLim = reconstructSink.length();
        } else if (excludeDurationFromParsing) {
            // No timezone but need to exclude duration - use dateLim
            parseLim = dateLim;
        }

        StringSink expansionSink = tlSink1.get();
        expansionSink.clear();
        try {
            final boolean isDatePrecise = hasDatePrecision(parseSeq, parseLo, parseDateLim);
            final PendingDayFilter pendingDayFilter = tlPendingDayFilter.get().of(
                    exchangeSchedule == null ? dayFilterMask : 0,
                    isDatePrecise,
                    outSize
            );
            boolean hadTimeListBracket = expandBracketsRecursive(
                    timestampDriver,
                    configuration,
                    parseSeq,
                    parseLo,
                    parseDateLim,
                    parseLim,
                    position,
                    out,
                    expansionSink,
                    0,
                    effectiveSeq, // globalTzSeq - sequence with timezone
                    tzLo,         // globalTzLo
                    tzHi,         // globalTzHi
                    pendingDayFilter, epochType
            );
            // Day filter applies BEFORE timezone conversion (based on local time)
            if (dayFilterMask != 0 && exchangeSchedule == null) {
                if (pendingDayFilter.isPending()) {
                    // A date-precise filter ran on every leaf before any union of the expansion,
                    // so apply() filters only the leaves added after the last merge
                    pendingDayFilter.apply(timestampDriver, out);
                } else {
                    // An expanding filter (year, month or week precision) runs after the merge
                    applyDayFilter(timestampDriver, out, outSize, dayFilterMask, isDatePrecise);
                }
            }
            // Apply timezone conversion if present AND no time list brackets were processed
            // (time list brackets handle their own timezone internally)
            if (tzMarkerPos >= 0 && !hadTimeListBracket) {
                applyTimezoneToIntervals(timestampDriver, configuration, out, outSize, effectiveSeq, tzLo, tzHi, position);
            }
            // Tick calendar filter applies AFTER timezone conversion (intersects with UTC trading hours)
            if (exchangeSchedule != null) {
                applyExchangeFilterAndDuration(timestampDriver, exchangeSchedule, out, outSize, effectiveSeq,
                        semicolonPos >= 0 ? semicolonPos + 1 : -1, effectiveSeqLim, position);
            }
            // Union all bracket-expanded intervals with each other
            // (they were added without union during expansion)
            if (out.size() > outSize + 2) {
                unionBracketExpandedIntervals(out, outSize);
                // Check final interval count against limit
                int intervalCount = (out.size() - outSize) / 2;
                int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
                if (intervalCount > maxIntervalsAfterMerge) {
                    throw SqlException.$(position, "Bracket expansion produces too many intervals (max ")
                            .put(maxIntervalsAfterMerge).put(')');
                }
            }
        } catch (SqlException e) {
            // Unwind output on error
            out.setPos(outSize);
            throw e;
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
        if (seq != null) {
            parseTickExpr(timestampDriver, configuration, seq, 0, seq.length(), position, out, sink);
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
            int position
    ) throws SqlException {
        int numStart = lo;
        for (int i = lo; i < lim; i++) {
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
            timestamp = timestampDriver.add(timestamp, c, period);
            if (timestamp == Numbers.LONG_NULL) {
                throw SqlException.$(position, "Invalid duration unit: ").put(c);
            }
            numStart = i + 1;
        }
        if (numStart < lim) {
            throw SqlException.$(position, "Missing unit at end of duration");
        }
        return timestamp;
    }

    private static void addLinearInterval(TimestampDriver timestampDriver, char periodType, int period, int count, LongList out) {
        int k = out.size();
        long lo = out.getQuick(k - 2);
        long hi = out.getQuick(k - 1);
        int n = count - 1;
        if (period < 0) {
            for (int i = 0; i < n; i++) {
                lo = timestampDriver.add(lo, periodType, period);
                hi = timestampDriver.add(hi, periodType, period);
            }
            out.setQuick(k - 2, lo);
            out.setQuick(k - 1, hi);
            int writePoint = k / 2;
            for (int i = 0; i < n; i++) {
                if (period == Integer.MIN_VALUE) {
                    lo = timestampDriver.add(timestampDriver.add(lo, periodType, Integer.MAX_VALUE), periodType, 1);
                    hi = timestampDriver.add(timestampDriver.add(hi, periodType, Integer.MAX_VALUE), periodType, 1);
                } else {
                    lo = timestampDriver.add(lo, periodType, -period);
                    hi = timestampDriver.add(hi, periodType, -period);
                }
                writePoint = append(out, writePoint, lo, hi);
            }
            return;
        }
        int writePoint = k / 2;

        for (int i = 0; i < n; i++) {
            lo = timestampDriver.add(lo, periodType, period);
            hi = timestampDriver.add(hi, periodType, period);
            writePoint = append(out, writePoint, lo, hi);
        }
    }

    private static void addMonthInterval(TimestampDriver timestampDriver, int period, int count, LongList out) {
        int k = out.size();
        long baseLo = out.getQuick(k - 2);
        long baseHi = out.getQuick(k - 1);
        int writePoint = k / 2;
        int n = count - 1;
        long startOffset;
        long step;
        if (period < 0) {
            startOffset = (long) period * n;
            step = -(long) period;
            out.setQuick(k - 2, timestampDriver.addMonths(baseLo, clampToInt(startOffset)));
            out.setQuick(k - 1, timestampDriver.addMonths(baseHi, clampToInt(startOffset)));
        } else {
            startOffset = 0;
            step = period;
        }

        for (int i = 1; i <= n; i++) {
            int months = clampToInt(startOffset + step * i);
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
        long startOffset;
        long step;
        if (period < 0) {
            startOffset = (long) period * n;
            step = -(long) period;
            out.setQuick(k - 2, timestampDriver.addYears(baseLo, clampToInt(startOffset)));
            out.setQuick(k - 1, timestampDriver.addYears(baseHi, clampToInt(startOffset)));
        } else {
            startOffset = 0;
            step = period;
        }

        for (int i = 1; i <= n; i++) {
            int years = clampToInt(startOffset + step * i);
            writePoint = append(out, writePoint,
                    timestampDriver.addYears(baseLo, years),
                    timestampDriver.addYears(baseHi, years));
        }
    }

    private static int clampToInt(long value) {
        if (value > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        if (value < Integer.MIN_VALUE) {
            return Integer.MIN_VALUE;
        }
        return (int) value;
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

    private static void apply(TimestampDriver timestampDriver, LongList temp, long lo, long hi, int period, char periodType, int count) {
        temp.add(lo, hi);
        if (count > 1 && lo <= hi) {
            switch (periodType) {
                case PeriodType.YEAR:
                    addYearIntervals(timestampDriver, period, count, temp);
                    break;
                case PeriodType.MONTH:
                    addMonthInterval(timestampDriver, period, count, temp);
                    break;
                case PeriodType.HOUR:
                case PeriodType.MINUTE:
                case PeriodType.SECOND:
                case PeriodType.DAY:
                    addLinearInterval(timestampDriver, periodType, period, count, temp);
                    break;
            }
        }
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
        assert dayFilterMask != 0; // Callers must check dayFilterMask != 0 before calling
        // A start past the end would extend the list over stale memory below
        assert startIndex <= out.size();

        int originalSize = out.size();

        // Pass 1: Count total output intervals using strides (no day-by-day iteration)
        int totalIntervals = 0;
        for (int readIdx = startIndex; readIdx < originalSize; readIdx += 2) {
            long lo = out.getQuick(readIdx);
            long hi = out.getQuick(readIdx + 1);

            if (ignoreMultiDay || lo > hi) {
                // Precise date with duration OR empty interval - just check if start day matches
                int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1; // 0-6
                if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                    totalIntervals++;
                }
                continue;
            }

            long loDay = timestampDriver.startOfDay(lo, 0);
            long hiDay = timestampDriver.startOfDay(hi, 0);

            if (loDay == hiDay) {
                // Single day - just check if start day matches
                int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1; // 0-6
                if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                    totalIntervals++;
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

            if (ignoreMultiDay || lo > hi) {
                // Precise date with duration OR empty interval - keep entire interval if start day matches
                int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1; // 0-6
                if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                    out.setQuick(writeIdx++, lo);
                    out.setQuick(writeIdx++, hi);
                }
                continue;
            }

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
                final long dayUnit = timestampDriver.fromDays(1);
                int startDow = timestampDriver.getDayOfWeek(loDay) - 1; // 0-6
                int firstStride = daysToFirstMatch(startDow, dayFilterMask);
                if (loDay <= hiDay && Long.divideUnsigned(hiDay - loDay, dayUnit) >= firstStride) {
                    long currentDay = timestampDriver.addDays(loDay, firstStride);
                    while (true) {
                        out.setQuick(writeIdx++, currentDay);
                        out.setQuick(writeIdx++, timestampDriver.endOfDay(currentDay));

                        int currentDow = timestampDriver.getDayOfWeek(currentDay) - 1;
                        int stride = nextMatchingDayStride(currentDow, dayFilterMask);
                        if (Long.divideUnsigned(hiDay - currentDay, dayUnit) < stride) {
                            break;
                        }
                        currentDay = timestampDriver.addDays(currentDay, stride);
                    }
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
            LongList out,
            int startIndex,
            CharSequence seq,
            int lo,
            int lim,
            int position
    ) throws SqlException {
        for (int i = startIndex + 1; i < out.size(); i += 2) {
            long hi = out.getQuick(i);
            long extendedHi = addDuration(timestampDriver, hi, seq, lo, lim, position);
            out.setQuick(i, extendedHi);
        }
    }

    /**
     * Applies tick calendar filter and optional duration extension.
     * The filter intersects query intervals with the exchange's trading schedule,
     * then extends each interval's hi bound by the duration if present.
     */
    private static void applyExchangeFilterAndDuration(
            TimestampDriver timestampDriver,
            LongList exchangeSchedule,
            LongList out,
            int startIndex,
            CharSequence durationSeq,
            int durationLo,
            int durationLim,
            int position
    ) throws SqlException {
        applyTickCalendarFilter(timestampDriver, exchangeSchedule, out, startIndex);
        if (durationLo >= 0) {
            applyDurationToIntervals(timestampDriver, out, startIndex, durationSeq, durationLo, durationLim, position);
        }
    }

    /**
     * Applies timezone conversion to all intervals in the output list from outSizeBeforeConversion to end.
     * This converts local timestamps to UTC. Handles both numeric offsets (+03:00) and named
     * timezones (Europe/London).
     * <p>
     * <b>DST gap handling:</b> When the lo timestamp falls within a DST gap (a period that
     * doesn't exist in local time, e.g., 2:30 AM on spring-forward day), both lo and hi are
     * adjusted forward by the same offset to preserve the interval width. For example, if
     * clocks jump from 2:00 AM to 3:00 AM, a query for the minute 2:30 AM will be adjusted
     * to the minute 3:00 AM (both lo and hi shift by 30 minutes).
     * This behavior is consistent with {@code TimestampFloorFromOffsetFunctionFactory}.
     * <p>
     * <b>DST overlap handling:</b> When a local timestamp falls within a DST overlap (a period
     * that occurs twice, e.g., during fall-back), the daylight saving timezone offset is used.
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
        int currentSize = out.size();

        // Pre-parse timezone once outside the loop to avoid repeated parsing
        TimeZoneRules tzRules;
        DateLocale dateLocale = configuration.getDefaultDateLocale();

        try {
            long l = Dates.parseOffset(tz, tzLo, tzHi);
            if (l != Long.MIN_VALUE) {
                // Numeric offset - subtract offset minutes through timestampDriver so checked drivers catch overflow
                final int offsetMinutes = Numbers.decodeLowInt(l);
                for (int i = outSizeBeforeConversion; i < currentSize; i += 2) {
                    long lo = out.getQuick(i);
                    long hi = out.getQuick(i + 1);
                    long shiftedLo = timestampDriver.add(lo, 'm', -offsetMinutes);
                    out.setQuick(i, shiftedLo);
                    out.setQuick(i + 1, lo > hi ? shiftedLo - 1 : timestampDriver.add(hi, 'm', -offsetMinutes));
                }
            } else {
                // Named timezone - get timezone rules
                tzRules = dateLocale.getZoneRules(
                        Numbers.decodeLowInt(dateLocale.matchZone(tz, tzLo, tzHi)),
                        timestampDriver.getTZRuleResolution()
                );
                // Named timezone - handle DST gaps
                for (int i = outSizeBeforeConversion; i < currentSize; i += 2) {
                    long lo = out.getQuick(i);
                    long hi = out.getQuick(i + 1);

                    long adjustedLo = lo;
                    long gapDuration = tzRules.getDstGapOffset(lo);
                    if (gapDuration != 0) {
                        // lo is in a DST gap - adjust lo forward
                        adjustedLo = addSignedOffset(timestampDriver, lo, gapDuration);
                    }
                    long utcLo = timestampDriver.toUTC(adjustedLo, tzRules);
                    out.setQuick(i, utcLo);
                    if (lo > hi) {
                        // Preserve empty interval at the converted UTC anchor without shifting hi == LONG_NULL
                        out.setQuick(i + 1, utcLo - 1);
                    } else {
                        long adjustedHi = hi;
                        if (gapDuration != 0) {
                            // lo was in a DST gap - shift hi forward by the same amount to preserve width
                            adjustedHi = addSignedOffset(timestampDriver, hi, gapDuration);
                        } else {
                            // lo is not in a gap, but hi might be (edge case: interval spans gap boundary)
                            gapDuration = tzRules.getDstGapOffset(hi);
                            if (gapDuration != 0) {
                                adjustedHi = addSignedOffset(timestampDriver, hi, gapDuration);
                            }
                        }
                        out.setQuick(i + 1, timestampDriver.toUTC(adjustedHi, tzRules));
                    }
                }
            }
        } catch (NumericException e) {
            throw SqlException.$(position, "invalid timezone: ").put(tz, tzLo, tzHi);
        }
    }

    // The static intervals of a date list that compileTickExpr() compiles are final: in UTC, after
    // the day filter. Once they exceed the cap by more than slack, this unions them, as evaluate()
    // would, and fails when the union still exceeds the cap. A list within the cap keeps its
    // intervals as its elements left them.
    private static void checkStaticIntervalCount(LongList staticIntervals, int slack, int maxIntervalsAfterMerge, int position) throws SqlException {
        if (staticIntervals.size() / 2 - slack > maxIntervalsAfterMerge) {
            unionBracketExpandedIntervals(staticIntervals, 0);
            if (staticIntervals.size() / 2 > maxIntervalsAfterMerge) {
                throw SqlException.$(position, "Bracket expansion produces too many intervals (max ")
                        .put(maxIntervalsAfterMerge).put(')');
            }
        }
    }

    /**
     * Compiles a bare variable (possibly a range like "$today..$today+5bd") into irList.
     */
    private static void compileBareVarElement(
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
            irList.add(CompiledTickExpression.TAG_RANGE
                    | (isBusinessDay ? CompiledTickExpression.RANGE_BD_BIT : 0L)
                    | DateVariableExpr.parseEncoded(effectiveSeq, elemListLo, startExprHi, position));
            irList.add(DateVariableExpr.parseEncoded(effectiveSeq, endExprLo, endExprHi, position));
        } else {
            irList.add(CompiledTickExpression.TAG_SINGLE_VAR
                    | DateVariableExpr.parseEncoded(effectiveSeq, elemListLo, elemListHi, position));
        }
    }

    /**
     * Iterates comma-separated elements within a bracket list. Appends each distinct date variable
     * element to irList, collects the intervals of the static elements with the day filter and the
     * time zone applied, and appends one STATIC entry per collected interval after the date variable
     * elements. Fails when the distinct date variable elements times max(1, timeOverrideCount)
     * exceed the interval cap.
     *
     * @return number of elements appended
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
            int epochType,
            int maxIntervalsAfterMerge
    ) throws SqlException {
        // Every evaluate() emits all static intervals of the list, so the list keeps at most the cap
        // of them, as parseTickExpr() keeps a list within the cap.
        final LongList staticIntervals = tlCompileStaticIntervals.get();
        staticIntervals.clear();
        // evaluate() emits up to max(1, T) intervals for each date variable element, per day of a
        // range, on every execution, so the list keeps at most the cap of them, as parseTickExpr()
        // keeps a list within the cap. An element that repeats an earlier one emits the same
        // intervals for every "now", so the list stores and counts it once.
        final LongLongHashSet dateVarElements = tlCompileDateVarElements.get();
        dateVarElements.clear();
        final int dateVarIntervalsPerElement = Math.max(1, timeOverrideCount);
        long dateVarIntervalCount = 0;
        final int mergeThreshold = configuration.getSqlIntervalIncrementalMergeThreshold();
        int elemCount = 0;
        int depth = 0;
        int elementStart = elemListLo;
        while (elementStart < elemListHi && Chars.isAsciiWhitespace(effectiveSeq.charAt(elementStart))) {
            elementStart++;
        }

        for (int elementEnd = elementStart; elementEnd <= elemListHi; elementEnd++) {
            char c = elementEnd < elemListHi ? effectiveSeq.charAt(elementEnd) : ',';

            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (c == ',' && depth == 0) {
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
                    compileVarElement(effectiveSeq, es, ee, position, irList);
                    // a RANGE takes two words, a SINGLE_VAR one
                    final long secondWord = irList.size() - elementLo > 1 ? irList.getQuick(elementLo + 1) : 0;
                    if (dateVarElements.add(irList.getQuick(elementLo), secondWord)) {
                        elemCount++;
                        dateVarIntervalCount += dateVarIntervalsPerElement;
                        if (dateVarIntervalCount > maxIntervalsAfterMerge) {
                            throw SqlException.$(position, "Bracket expansion produces too many intervals (max ")
                                    .put(maxIntervalsAfterMerge).put(')');
                        }
                    } else {
                        irList.setPos(elementLo);
                    }
                } else {
                    compileStaticElement(
                            timestampDriver, configuration, effectiveSeq,
                            es, ee, timeLo, timeHi, tzMarkerPos,
                            durationSemicolon, durationHi, tzContentHi,
                            dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                            maxIntervalsAfterMerge, mergeThreshold,
                            position, staticIntervals, parseSink, tmp, epochType
                    );
                    checkStaticIntervalCount(staticIntervals, mergeThreshold, maxIntervalsAfterMerge, position);
                }
                elementStart = elementEnd + 1;
            }
        }
        checkStaticIntervalCount(staticIntervals, 0, maxIntervalsAfterMerge, position);
        for (int k = 0, n = staticIntervals.size(); k < n; k += 2) {
            irList.add(CompiledTickExpression.TAG_STATIC);
            irList.add(staticIntervals.getQuick(k));
            irList.add(staticIntervals.getQuick(k + 1));
        }
        return elemCount + staticIntervals.size() / 2;
    }

    /**
     * Parses duration parts (e.g. "6h30m") and appends each (unit, value) encoded
     * long to irList.
     *
     * @return number of duration parts parsed
     */
    private static int compileDurationParts(
            CharSequence seq,
            int durationLo,
            int durationHi,
            int position,
            LongList irList
    ) throws SqlException {
        int durationPartCount = 0;
        int numStart = durationLo;
        for (int i = durationLo; i < durationHi; i++) {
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
            irList.add(CompiledTickExpression.encodeDuration(c, value));
            durationPartCount++;
            numStart = i + 1;
        }
        if (numStart < durationHi) {
            throw SqlException.$(position, "Missing unit at end of duration");
        }
        return durationPartCount;
    }

    /**
     * Appends element entries (SINGLE_VAR, STATIC, RANGE) to irList.
     *
     * @return number of elements appended
     */
    private static int compileElements(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int elemListLo,
            int elemListHi,
            boolean isBareVar,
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
            int epochType,
            int maxIntervalsAfterMerge
    ) throws SqlException {
        if (isBareVar) {
            compileBareVarElement(effectiveSeq, elemListLo, elemListHi, position, irList);
            return 1;
        }
        return compileBracketListElements(
                timestampDriver, configuration, effectiveSeq,
                elemListLo, elemListHi,
                timeLo, timeHi, timeOverrideCount, tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                position, irList, parseSink, tmp, epochType, maxIntervalsAfterMerge
        );
    }

    /**
     * Finds the end of a bare variable expression (stops at '@', ';', or 'T' followed by digit).
     */
    private static int compileFindBareVarEnd(CharSequence seq, int from, int lim) {
        int pos = from;
        while (pos < lim) {
            char c = seq.charAt(pos);
            if (c == '@' || c == ';') {
                break;
            }
            if (c == 'T' && pos + 1 < lim && Chars.isAsciiDigit(seq.charAt(pos + 1))) {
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
            int epochType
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
            // step 2 below filters every day of every interval, so no filter is pending here
            expandBracketsRecursive(
                    timestampDriver, configuration, parseSink,
                    0, parseSink.length(), parseSink.length(),
                    position, tmp,
                    expansionSink, 0,
                    null, -1, -1,
                    tlPendingDayFilter.get().of(0, false, 0), epochType
            );
        } else {
            parseIntervalSuffix(timestampDriver, parseSink, 0, parseSink.length(), position, tmp, IntervalOperation.INTERSECT, epochType);
            applyLastEncodedInterval(timestampDriver, tmp);
        }

        // Step 2: Expand multi-day intervals to individual days with optional day filter.
        // Day filter is only applied at compile time when there is no exchange schedule.
        int effectiveDayMask = exchangeSchedule == null ? dayFilterMask : 0;
        int origSize = tmp.size();
        for (int r = 0; r < origSize; r += 2) {
            long lo = tmp.getQuick(r);
            long hi = tmp.getQuick(r + 1);
            long loDay = timestampDriver.startOfDay(lo, 0);
            long hiDay = timestampDriver.startOfDay(hi, 0);
            if (loDay == Numbers.LONG_NULL) {
                loDay = timestampDriver.addDays(loDay, 0);
            }
            long currentDay = loDay;
            while (currentDay <= hiDay) {
                if (effectiveDayMask == 0 || (effectiveDayMask & (1 << (timestampDriver.getDayOfWeek(currentDay) - 1))) != 0) {
                    tmp.add(currentDay);
                }
                if (currentDay >= hiDay) {
                    break;
                }
                currentDay = timestampDriver.addDays(currentDay, 1);
            }
        }
        int dayCount = tmp.size() - origSize;
        // Compact day starts to front of tmp so per-day parsing can append
        // after them without a separate array allocation.
        for (int i = 0; i < dayCount; i++) {
            tmp.setQuick(i, tmp.getQuick(origSize + i));
        }
        tmp.setPos(dayCount);

        // Step 3: For each day, build "YYYY-MM-DD" + time suffix + duration and parse it to the end of
        // the static intervals of the list
        for (int d = 0; d < dayCount; d++) {
            long dayStart = tmp.getQuick(d);
            int year = timestampDriver.getYear(dayStart);
            int month = timestampDriver.getMonthOfYear(dayStart);
            int dayOfMonth = timestampDriver.getDayOfMonth(dayStart);

            parseSink.clear();
            appendPaddedInt(parseSink, year, 4);
            parseSink.put('-');
            appendPaddedInt(parseSink, month, 2);
            parseSink.put('-');
            appendPaddedInt(parseSink, dayOfMonth, 2);

            // Append time override (same suffix logic as compileStaticElement).
            // When an exchange schedule is present, duration is applied in Phase 4 after filtering.
            if (tzMarkerPos >= 0) {
                parseSink.put(effectiveSeq, timeLo, tzMarkerPos);
            } else if (durationSemicolon >= 0 && exchangeSchedule == null) {
                parseSink.put(effectiveSeq, timeLo, durationHi);
            } else {
                parseSink.put(effectiveSeq, timeLo, timeHi);
            }
            if (durationSemicolon >= 0 && tzMarkerPos >= 0 && exchangeSchedule == null) {
                parseSink.put(effectiveSeq, tzContentHi, durationHi);
            }

            final int dayLo = staticIntervals.size();
            parseIntervalSuffix(timestampDriver, parseSink, 0, parseSink.length(), position, staticIntervals, IntervalOperation.INTERSECT, epochType);
            applyLastEncodedInterval(timestampDriver, staticIntervals);
            finishStaticIntervals(timestampDriver, staticIntervals, dayLo, effectiveDayMask, numericTzOffset, tzRules);
            checkStaticIntervalCount(staticIntervals, mergeThreshold, maxIntervalsAfterMerge, position);
        }
    }

    /**
     * Parses a single time element (e.g. "09:00" or "09:00@+05:00") and appends
     * one (offset, width, zoneMatch) triple to irList.
     */
    private static void compileOneTimeOverride(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int elemStart,
            int elemEnd,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            int epochType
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
            throw SqlException.$(position, "Invalid time in time list: ").put(effectiveSeq, es, timeEnd);
        }
        long tLo = decodeIntervalLo(tmp, 0);
        long tHi = decodeIntervalHi(tmp, 0);

        // Per-element timezone
        long zoneMatch = Long.MIN_VALUE;
        if (elemTzMarker >= 0) {
            int etzLo = elemTzMarker + 1;
            try {
                long l = Dates.parseOffset(effectiveSeq, etzLo, etzHi);
                if (l != Long.MIN_VALUE) {
                    long elemTzOffset = timestampDriver.fromMinutes(Numbers.decodeLowInt(l));
                    tLo -= elemTzOffset;
                    tHi -= elemTzOffset;
                    zoneMatch = Long.MAX_VALUE;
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
    }

    /**
     * Compiles a static (non-variable) element by pre-computing its [lo, hi] intervals and appending
     * them to staticIntervals, with the day filter and the time zone applied.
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
            int epochType
    ) throws SqlException {
        // When the date has month or year precision and a time override follows,
        // expand to individual days first so each day receives the correct time.
        // Without this, "2024-01T09:30" would reach parseInterval which only
        // accepts YYYY-MM-DD'T'HH:mm format.
        if (timeLo < timeHi && !hasDatePrecision(effectiveSeq, es, ee)) {
            compileImpreciseDateWithTime(
                    timestampDriver, configuration, effectiveSeq, es, ee,
                    timeLo, timeHi, tzMarkerPos, durationSemicolon, durationHi, tzContentHi,
                    dayFilterMask, exchangeSchedule, numericTzOffset, tzRules,
                    maxIntervalsAfterMerge, mergeThreshold, position, staticIntervals, parseSink, tmp, epochType
            );
            return;
        }

        // Build the full element string: date + time override + optional duration suffix.
        // When an exchange schedule is present, Phase 4 applies duration after filtering.
        parseSink.clear();
        parseSink.put(effectiveSeq, es, ee);
        int dateLimInSink = parseSink.length();
        if (timeLo < timeHi) {
            if (tzMarkerPos >= 0) {
                parseSink.put(effectiveSeq, timeLo, tzMarkerPos);
            } else if (durationSemicolon >= 0 && exchangeSchedule == null) {
                parseSink.put(effectiveSeq, timeLo, durationHi);
            } else {
                parseSink.put(effectiveSeq, timeLo, timeHi);
            }
        }
        if (exchangeSchedule == null) {
            if (durationSemicolon >= 0 && tzMarkerPos >= 0) {
                parseSink.put(effectiveSeq, tzContentHi, durationHi);
            } else if (durationSemicolon >= 0 && timeLo >= timeHi) {
                parseSink.put(effectiveSeq, durationSemicolon, durationHi);
            }
        }

        // the intervals of the element start after those of the earlier static elements
        final int base = staticIntervals.size();

        // Check if element contains brackets (e.g. 2025-01-[13..15])
        boolean elemHasBrackets = false;
        for (int j = es; j < ee; j++) {
            if (effectiveSeq.charAt(j) == '[') {
                elemHasBrackets = true;
                break;
            }
        }

        PendingDayFilter pendingDayFilter = null;
        if (elemHasBrackets) {
            StringSink expansionSink = tlCompileSink3.get();
            expansionSink.clear();
            pendingDayFilter = tlPendingDayFilter.get().of(
                    exchangeSchedule == null ? dayFilterMask : 0,
                    hasDatePrecision(effectiveSeq, es, ee),
                    base
            );
            expandBracketsRecursive(
                    timestampDriver, configuration, parseSink,
                    0, dateLimInSink, parseSink.length(),
                    position, staticIntervals,
                    expansionSink, 0,
                    null, -1, -1,
                    pendingDayFilter, epochType
            );
        } else {
            parseIntervalSuffix(timestampDriver, parseSink, 0, parseSink.length(), position, staticIntervals, IntervalOperation.INTERSECT, epochType);
            applyLastEncodedInterval(timestampDriver, staticIntervals);
        }

        // Day filter in local time (before tz conversion)
        if (dayFilterMask != 0 && exchangeSchedule == null && staticIntervals.size() - base >= 2) {
            if (pendingDayFilter != null && pendingDayFilter.isPending()) {
                pendingDayFilter.apply(timestampDriver, staticIntervals);
            } else {
                applyDayFilter(timestampDriver, staticIntervals, base, dayFilterMask, hasDatePrecision(effectiveSeq, es, ee));
            }
        }
        finishStaticIntervals(timestampDriver, staticIntervals, base, exchangeSchedule == null ? dayFilterMask : 0, numericTzOffset, tzRules);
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

    /**
     * Parses a bracket time list like T[09:00,14:00,16:30@+05:00] and appends
     * (offset, width, zoneMatch) triples to irList.
     *
     * @return number of time overrides parsed
     */
    private static int compileTimeOverrideBracketList(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int tContentLo,
            int timeHi,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            int epochType
    ) throws SqlException {
        int bracketEnd = -1;
        for (int i = tContentLo + 1; i < timeHi; i++) {
            if (effectiveSeq.charAt(i) == ']') {
                bracketEnd = i;
                break;
            }
        }
        if (bracketEnd < 0) {
            throw SqlException.$(position, "Unclosed '[' in time list");
        }

        int timeOverrideCount = 0;
        int elemStart = tContentLo + 1;
        for (int i = tContentLo + 1; i <= bracketEnd; i++) {
            char c = i < bracketEnd ? effectiveSeq.charAt(i) : ',';
            if (c == ',') {
                compileOneTimeOverride(
                        timestampDriver, configuration, effectiveSeq,
                        elemStart, i, position, irList, parseSink, tmp, epochType
                );
                timeOverrideCount++;
                elemStart = i + 1;
            }
        }
        return timeOverrideCount;
    }

    /**
     * Parses time override(s) from the suffix (e.g. "T09:30" or "T[09:00,14:00]")
     * and appends (offset, width, zoneMatch) triples to irList.
     *
     * @return number of time overrides parsed
     */
    private static int compileTimeOverrides(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence effectiveSeq,
            int timeLo,
            int timeHi,
            int position,
            LongList irList,
            StringSink parseSink,
            LongList tmp,
            int epochType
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
                    tContentLo, timeHi, position, irList, parseSink, tmp, epochType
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
     * Compiles a single variable element (possibly a range) and appends to irList.
     */
    private static void compileVarElement(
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
            irList.add(CompiledTickExpression.TAG_RANGE
                    | (isBd ? CompiledTickExpression.RANGE_BD_BIT : 0L)
                    | DateVariableExpr.parseEncoded(effectiveSeq, es, startHi, position));
            irList.add(DateVariableExpr.parseEncoded(effectiveSeq, endLo, ee, position));
        } else {
            irList.add(CompiledTickExpression.TAG_SINGLE_VAR
                    | DateVariableExpr.parseEncoded(effectiveSeq, es, ee, position));
        }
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
        if (loDay == Numbers.LONG_NULL) {
            loDay = timestampDriver.addDays(loDay, 0);
        }
        if (hiDay == Numbers.LONG_NULL) {
            hiDay = timestampDriver.addDays(hiDay, 0);
        }
        if (loDay > hiDay) {
            return 0;
        }
        // Total days in range (inclusive)
        int totalDays = (int) Long.divideUnsigned(hiDay - loDay, timestampDriver.fromDays(1)) + 1;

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

    /**
     * Creates a bitmask for a contiguous range of days-of-week.
     * Handles wrap-around from Sunday (6) back to Monday (0).
     *
     * @param startDow starting day of week (0=Monday, 6=Sunday)
     * @param length   number of consecutive days
     * @return bitmask with bits set for each day in the range
     */
    private static int createDayRangeMask(int startDow, int length) {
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
    private static int daysToFirstMatch(int startDow, int dayFilterMask) {
        // If current day matches, return 0
        if ((dayFilterMask & (1 << startDow)) != 0) {
            return 0;
        }
        // Otherwise find next matching day
        return nextMatchingDayStride(startDow, dayFilterMask);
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
     *
     * @return true if any time list brackets were processed, false otherwise
     */
    private static boolean expandBracketsRecursive(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            // start of interval in seq (for pad width calculation)
            int pos,        // current position in seq (within date part)
            int dateLim,    // end of date part (before semicolon)
            int fullLim,    // end of entire string (including duration suffix)
            int errorPos,
            LongList out,
            StringSink sink,
            int depth,
            CharSequence globalTzSeq, // original sequence containing timezone (for applying global TZ)
            int globalTzLo,           // start of global timezone in globalTzSeq (-1 if none)
            int globalTzHi,           // end of global timezone in globalTzSeq (-1 if none)
            PendingDayFilter pendingDayFilter,
            int epochType
    ) throws SqlException {
        int maxBracketDepth = configuration.getSqlIntervalMaxBracketDepth();
        if (depth > maxBracketDepth) {
            throw SqlException.$(errorPos, "Too many bracket groups (max ").put(maxBracketDepth).put(')');
        }

        // Find first bracket starting from pos
        int bracketStart = -1;
        for (int i = pos; i < dateLim; i++) {
            if (seq.charAt(i) == '[') {
                bracketStart = i;
                break;
            }
        }

        // Save sink state before modifications
        int startLen = sink.length();

        if (bracketStart < 0) {
            // No more brackets - parse the accumulated expansion.
            // Check if the accumulated date text is an imprecise date (month level)
            // and the remaining suffix starts with a time override or duration.
            // If so, expand to individual days so each gets the suffix applied.
            if (pos < fullLim && !hasDatePrecision(sink, 0, sink.length())) {
                boolean hasSuffixTime = seq.charAt(pos) == 'T'
                        && pos + 1 < fullLim && Chars.isAsciiDigit(seq.charAt(pos + 1));
                boolean hasSuffixDuration = seq.charAt(pos) == ';';
                if (hasSuffixTime || hasSuffixDuration) {
                    boolean isExpanded = expandImpreciseDateInBracket(
                            timestampDriver, seq, pos, fullLim, errorPos, out, sink, epochType
                    );
                    if (isExpanded) {
                        sink.clear(startLen);
                        return false;
                    }
                }
            }
            // Note: sink always has content here (at minimum the expanded bracket value)
            sink.put(seq, pos, fullLim);
            parseExpandedInterval(timestampDriver, sink, errorPos, out, epochType);
            sink.clear(startLen);
            return false; // No time list bracket processed
        }

        // Copy text before bracket
        sink.put(seq, pos, bracketStart);
        int afterPrefixLen = sink.length();

        // Find closing bracket
        int bracketEnd = findMatchingBracket(seq, bracketStart, dateLim, errorPos);

        // Check if bracket contains time list (has ':' inside, e.g., [09:00,14:30])
        // vs numeric expansion (no ':', e.g., [09,14])
        if (isTimeListBracket(seq, bracketStart, bracketEnd)) {
            // When the prefix (before 'T') is an imprecise date, expand to
            // individual days so each day gets the time list applied correctly.
            if (afterPrefixLen > startLen + 1
                    && sink.charAt(afterPrefixLen - 1) == 'T'
                    && !hasDatePrecision(sink, 0, afterPrefixLen - 1)) {
                expandImpreciseDateWithTimeListBracket(
                        timestampDriver, configuration, seq,
                        bracketStart, bracketEnd, fullLim, errorPos, out,
                        sink, startLen, afterPrefixLen,
                        globalTzSeq, globalTzLo, globalTzHi, pendingDayFilter, epochType
                );
                sink.clear(startLen);
                return true;
            }
            expandTimeListBracket(
                    timestampDriver,
                    configuration,
                    seq,
                    bracketStart,
                    bracketEnd,
                    fullLim,
                    errorPos,
                    out,
                    sink,
                    afterPrefixLen,
                    globalTzSeq,
                    globalTzLo,
                    globalTzHi,
                    pendingDayFilter, epochType
            );
            sink.clear(startLen);
            return true; // Time list bracket was processed
        }

        // Determine zero-padding width based on position in timestamp
        // Use sink content for accurate analysis after prior bracket expansions
        int padWidth = determinePadWidth(sink);

        // Track if any time list bracket was found in recursive calls
        boolean foundTimeListBracket = false;

        // Iterate through values in bracket without allocating collections
        int i = bracketStart + 1;
        int valueCount = 0;

        while (i < bracketEnd) {
            // Skip whitespace
            while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                i++;
            }
            if (i >= bracketEnd) {
                break;
            }

            // Parse number
            int numStart = i;
            while (i < bracketEnd && Chars.isAsciiDigit(seq.charAt(i))) {
                i++;
            }
            if (numStart == i) {
                throw SqlException.$(errorPos, "Expected number in bracket expansion");
            }

            int value;
            try {
                value = Numbers.parseInt(seq, numStart, i);
            } catch (NumericException e) {
                throw SqlException.$(errorPos, "Expected number in bracket expansion");
            }

            // Check for military time format (e.g., [0900,1430] instead of [09:00,14:30])
            // If prefix ends with 'T' and value >= 100, user likely meant military time
            if (afterPrefixLen > 0 && sink.charAt(afterPrefixLen - 1) == 'T' && value >= 100) {
                throw SqlException.$(errorPos, "Military time format not supported in bracket expansion. Use colons: [09:00,14:30] instead of [0900,1430]");
            }

            // Skip whitespace
            while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                i++;
            }

            // Check for range (..)
            int rangeEnd = value;
            if (i + 1 < bracketEnd && seq.charAt(i) == '.' && seq.charAt(i + 1) == '.') {
                i += 2;
                // Skip whitespace
                while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                    i++;
                }
                // Parse range end
                int endStart = i;
                while (i < bracketEnd && Chars.isAsciiDigit(seq.charAt(i))) {
                    i++;
                }
                if (endStart == i) {
                    throw SqlException.$(errorPos, "Expected number after '..'");
                }
                try {
                    rangeEnd = Numbers.parseInt(seq, endStart, i);
                } catch (NumericException e) {
                    throw SqlException.$(errorPos, "Expected number after '..'");
                }
                if (rangeEnd < value) {
                    throw SqlException.$(errorPos, "Range must be ascending: ").put(value).put("..").put(rangeEnd);
                }
            }

            // Expand range (or single value if value == rangeEnd)
            for (int v = value; v <= rangeEnd; v++) {
                appendPaddedInt(sink, v, padWidth);
                if (expandBracketsRecursive(
                        timestampDriver, configuration, seq, bracketEnd + 1, dateLim, fullLim,
                        errorPos, out, sink, depth + 1,
                        globalTzSeq, globalTzLo, globalTzHi, pendingDayFilter, epochType
                )) {
                    foundTimeListBracket = true;
                }
                sink.clear(afterPrefixLen);

                // Incremental merge: once the current merge range grew by the threshold since its
                // last union, merge it to bound memory. This prevents unbounded growth from large
                // ranges like [1..1000000]. The merge joins only the intervals of the current range
                // (see PendingDayFilter): those of the date list element, or of the time list value,
                // whose time zone, expanding day filter or tick calendar is still to come. Joining
                // them with the earlier, finished intervals would shift the start of this range and
                // leave its intervals partly unconverted. Counting the growth, not the size of the
                // range, keeps the merges at one per threshold leaves also when a union leaves the
                // threshold or more separate intervals in the range. An expanding day filter runs on
                // the merged blocks afterwards.
                if ((out.size() - pendingDayFilter.mergedLim) / 2 >= configuration.getSqlIntervalIncrementalMergeThreshold()) {
                    mergeIncrementally(timestampDriver, configuration, out, pendingDayFilter, errorPos);
                }
            }

            valueCount++;

            // Skip whitespace
            while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                i++;
            }

            // Expect comma or end
            if (i < bracketEnd) {
                if (seq.charAt(i) == ',') {
                    i++;
                } else {
                    throw SqlException.$(errorPos, "Expected ',' or end of bracket");
                }
            }
        }

        if (valueCount == 0) {
            throw SqlException.$(errorPos, "Empty bracket expansion");
        }

        // The outermost bracket of an expansion merges its range once more after its last leaf
        // when the range holds the threshold or more intervals, so the range ends merged and
        // counted against the cap before a later time zone, expanding day filter, tick calendar or
        // covering element shrinks it. The leaves under a pending date-precise day filter are
        // left to the caller, which filters them after the expansion.
        if (depth == 0
                && !pendingDayFilter.isPending()
                && out.size() > pendingDayFilter.mergedLim
                && (out.size() - pendingDayFilter.mergeBase) / 2 >= configuration.getSqlIntervalIncrementalMergeThreshold()) {
            mergeIncrementally(timestampDriver, configuration, out, pendingDayFilter, errorPos);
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
     * @param timestampDriver        timestamp driver for parsing
     * @param seq                    input string starting with '['
     * @param lo                     position of the opening '['
     * @param lim                    end of string
     * @param errorPos               position for error reporting
     * @param out                    output list for parsed intervals
     * @param sink                   reusable StringSink for building expanded strings.
     * @param outSizeBeforeExpansion size of out before expansion started
     * @param dayFilterMask          bitmask for day-of-week filter (0 if not specified)
     * @param nowTimestamp           timestamp to use for resolving date variables ($today, $now, etc.)
     */
    private static void expandDateList(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int errorPos,
            LongList out,
            StringSink sink,
            int outSizeBeforeExpansion,
            int dayFilterMask,
            long nowTimestamp,
            int epochType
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

        // Parse comma-separated date elements, respecting nested brackets
        int elementStart = contentStart;
        // the list's merge watermark: the elements' bracket expansions count their growth from here
        final PendingDayFilter pendingDayFilter = tlPendingDayFilter.get().of(0, false, outSizeBeforeExpansion);

        for (int i = contentStart; i <= contentEnd; i++) {
            char c = i < contentEnd ? seq.charAt(i) : ','; // Treat end as virtual comma

            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
            } else if (c == ',' && depth == 0) {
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

                if (seq.charAt(elementStart) == '$') {
                    // Check for range operator (..) in element - e.g., "$today..$today+5d"
                    int rangeOpPos = findRangeOperator(seq, elementStart, elementEnd);

                    if (rangeOpPos >= 0) {
                        // Handle date variable range - expand into multiple dates
                        expandDateVariableRange(
                                timestampDriver,
                                configuration,
                                seq,
                                elementStart,
                                elementEnd,
                                rangeOpPos,
                                lim,
                                suffixStart,
                                globalTzMarker,
                                globalTzLo,
                                globalTzHi,
                                dayFilterMask,
                                nowTimestamp,
                                errorPos,
                                out,
                                sink,
                                outSizeBeforeExpansion,
                                pendingDayFilter, epochType
                        );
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

                    // Evaluate the date expression
                    long resolvedTimestamp = DateExpressionEvaluator.evaluate(
                            timestampDriver, seq, elementStart, exprEnd, nowTimestamp, errorPos
                    );

                    // Check if timestamp has time component (e.g., $now)
                    // If so, format with full datetime; otherwise just date
                    StringSink dateVarSink = tlDateVarSink.get();
                    dateVarSink.clear();
                    long startOfDay = timestampDriver.startOfDay(resolvedTimestamp, 0);
                    boolean hasTimeComponent = resolvedTimestamp != startOfDay;

                    if (hasTimeComponent) {
                        // $now - format with full datetime, timezone suffix still applies
                        appendDateTime(timestampDriver, resolvedTimestamp, dateVarSink);
                    } else {
                        // $today, $yesterday, $tomorrow - format as date only
                        appendDate(timestampDriver, resolvedTimestamp, dateVarSink);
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

                // Remember output size before parsing this element
                int outSizeBeforeElement = out.size();

                // Check if element already has a time component (contains 'T' followed by digit)
                boolean elementHasTime = false;
                for (int j = resolvedElementStart; j < effectiveElementEnd - 1; j++) {
                    char ec = elementSeq.charAt(j);
                    if (ec == 'T' && Chars.isAsciiDigit(elementSeq.charAt(j + 1))) {
                        elementHasTime = true;
                        break;
                    }
                }

                // Find where the time part of suffix ends (at ';' or '@' or end)
                // Suffix format: T10:00, T10:00;1h, T10:00@TZ, T10:00@TZ;1h
                int suffixTimeEnd = suffixStart;
                if (suffixStart < lim && seq.charAt(suffixStart) == 'T') {
                    // Find where time ends (at ';', '@', or end)
                    while (suffixTimeEnd < lim) {
                        char sc = seq.charAt(suffixTimeEnd);
                        if (sc == ';' || sc == '@') {
                            break;
                        }
                        suffixTimeEnd++;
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

                // a day filter on an element without date precision (year or month) expands it to its
                // matching days, while one on a precise date keeps or drops each interval
                final boolean isElementDatePrecise = hasDatePrecision(elementSeq, resolvedElementStart, effectiveElementEnd);

                // Build the full interval string: element (without tz) + suffix (without tz)
                // When tick calendar filter is present, exclude duration from parsing
                // (duration will be applied after the tick calendar filter)
                sink.clear();
                sink.put(elementSeq, resolvedElementStart, effectiveElementEnd);

                // If element already has time, skip the time part of suffix but include duration
                int effectiveSuffixStart = elementHasTime ? suffixTimeEnd : suffixStart;

                // Determine suffix end - exclude duration if tick calendar is active
                int effectiveSuffixEnd = lim;
                if (activeExchangeSchedule != null && globalDurationSemicolon >= 0) {
                    effectiveSuffixEnd = globalDurationSemicolon;
                }

                if (globalTzMarker >= 0) {
                    // Add suffix without timezone: part before @
                    if (effectiveSuffixStart < globalTzMarker) {
                        sink.put(seq, effectiveSuffixStart, globalTzMarker);
                    }
                    // Add part after timezone but before duration end
                    if (globalTzHi < effectiveSuffixEnd) {
                        sink.put(seq, globalTzHi, effectiveSuffixEnd);
                    }
                } else {
                    sink.put(seq, effectiveSuffixStart, effectiveSuffixEnd);
                }

                // Check if the combined string contains brackets that need expansion
                // This includes brackets in the element part AND in the suffix part
                boolean hasBrackets = false;
                int expandedLen = sink.length();
                for (int j = 0; j < expandedLen; j++) {
                    if (sink.charAt(j) == '[') {
                        hasBrackets = true;
                        break;
                    }
                }

                if (hasBrackets) {
                    // Element has field expansion brackets - use existing recursive expansion
                    // Find where semicolon would be in the expanded string
                    int expandedLim = sink.length();
                    int dateLim = expandedLim;
                    for (int j = 0; j < expandedLim; j++) {
                        char ch = sink.charAt(j);
                        if (ch == ';') {
                            // Semicolon always appears after brackets close (in suffix like T[09,14]:30;1h)
                            dateLim = j;
                            break;
                        }
                    }

                    // The time zone, expanding day filter and tick calendar below run on this element's
                    // intervals only, so an element with any of them merges its intervals in a range
                    // of its own. Any other element adds its intervals to the merge range of the list,
                    // where its merges union them with the finished intervals of the earlier elements.
                    final boolean hasOwnMergeRange = activeTzLo >= 0
                            || activeExchangeSchedule != null
                            || (activeDayFilterMask != 0 && !isElementDatePrecise);
                    final int listMergedLim = pendingDayFilter.mergedLim;
                    pendingDayFilter.ofElement(
                            activeExchangeSchedule == null ? activeDayFilterMask : 0,
                            isElementDatePrecise,
                            outSizeBeforeElement
                    );
                    if (hasOwnMergeRange) {
                        pendingDayFilter.openMergeRange(outSizeBeforeElement);
                    }
                    final ObjectStackPool<StringSink> sinks = tlExpansionSinks.get();
                    final StringSink expansionSink = sinks.next();
                    final boolean hadTimeListBracket;
                    try {
                        hadTimeListBracket = expandBracketsRecursive(
                                timestampDriver,
                                configuration,
                                sink,
                                0,
                                dateLim,
                                sink.length(),
                                errorPos,
                                out,
                                expansionSink,
                                0,
                                activeTzSeq,   // tzSeq - for time list TZ fallback
                                activeTzLo,    // tzLo
                                activeTzHi,    // tzHi
                                pendingDayFilter, epochType
                        );
                    } finally {
                        sinks.release(expansionSink);
                        if (hasOwnMergeRange) {
                            pendingDayFilter.restoreMergeRange(outSizeBeforeExpansion, listMergedLim);
                        }
                    }
                    // If time list brackets were processed, they handled TZ internally
                    if (hadTimeListBracket) {
                        activeTzLo = -1; // Clear to skip TZ application below
                    }
                } else {
                    // No brackets - parse directly
                    parseExpandedInterval(timestampDriver, sink, errorPos, out, epochType);
                }

                // Day filter applies BEFORE timezone conversion (based on local time)
                if (activeDayFilterMask != 0 && activeExchangeSchedule == null) {
                    if (hasBrackets && pendingDayFilter.isPending()) {
                        // A date-precise filter ran on every leaf of the element before any union,
                        // so apply() filters only the leaves added after the last merge
                        pendingDayFilter.apply(timestampDriver, out);
                    } else {
                        // Only expand to individual days if the element is an imprecise date (year/month)
                        // Precise dates (with day component) should just be filtered, not expanded
                        applyDayFilter(
                                timestampDriver,
                                out,
                                outSizeBeforeElement,
                                activeDayFilterMask,
                                isElementDatePrecise
                        );
                    }
                }

                // Apply timezone conversion if present (per-element or global) and NOT already handled by time list
                if (activeTzLo >= 0) {
                    applyTimezoneToIntervals(timestampDriver, configuration, out, outSizeBeforeElement, activeTzSeq, activeTzLo, activeTzHi, errorPos);
                }

                // Tick calendar filter applies AFTER timezone conversion (intersects with UTC trading hours)
                if (activeExchangeSchedule != null) {
                    applyExchangeFilterAndDuration(timestampDriver, activeExchangeSchedule, out, outSizeBeforeElement, seq,
                            globalDurationSemicolon >= 0 ? globalDurationSemicolon + 1 : -1, lim, errorPos);
                }

                // An element with a merge range of its own unions only its own intervals, and any
                // element may end below the threshold since the last union of the list, so this check
                // counts the intervals that the elements added since the last union of the list, after
                // each element's filter, time zone and calendar, against the list's merge watermark.
                // The union then joins finished intervals only.
                if ((out.size() - pendingDayFilter.mergedLim) / 2 >= configuration.getSqlIntervalIncrementalMergeThreshold()) {
                    if (out.size() > outSizeBeforeExpansion + 2) {
                        unionBracketExpandedIntervals(out, outSizeBeforeExpansion);
                    }
                    pendingDayFilter.merged(out);
                    int intervalCount = (out.size() - outSizeBeforeExpansion) / 2;
                    int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
                    if (intervalCount > maxIntervalsAfterMerge) {
                        throw SqlException.$(errorPos, "Bracket expansion produces too many intervals (max ")
                                .put(maxIntervalsAfterMerge).put(')');
                    }
                }

                elementStart = i + 1;
            }
        }
    }

    /**
     * Expands a date variable range like "$today..$today+5d" or "$today..$today+5bd" into multiple individual dates.
     * <p>
     * Range type is determined by the END expression:
     * - If end expression ends with "bd", iterate business days only (skip Sat/Sun)
     * - Otherwise, iterate all calendar days
     * <p>
     * Each generated date is processed like a single date element with the shared suffix.
     * Adjacent full-day intervals will be merged by the caller's unionBracketExpandedIntervals.
     * <p>
     * Consider extracting a shared helper method if this becomes a maintenance burden.
     */
    private static void expandDateVariableRange(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int elementStart,
            int elementEnd,
            int rangeOpPos,
            int lim,
            int suffixStart,
            int globalTzMarker,
            int globalTzLo,
            int globalTzHi,
            int dayFilterMask,
            long nowTimestamp,
            int errorPos,
            LongList out,
            StringSink sink,
            int outSizeBeforeExpansion,
            PendingDayFilter pendingDayFilter,
            int epochType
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

        // Evaluate start and end timestamps
        long startTimestamp = DateExpressionEvaluator.evaluate(
                timestampDriver, seq, elementStart, startExprHi, nowTimestamp, errorPos
        );
        long endTimestamp = DateExpressionEvaluator.evaluate(
                timestampDriver, seq, endExprLo, endExprHi, nowTimestamp, errorPos
        );

        // Validate start <= end
        if (startTimestamp > endTimestamp) {
            throw SqlException.$(errorPos + rangeOpPos - elementStart, "Invalid date range: start is after end");
        }

        // Check if BOTH endpoints have time precision (not at start of day)
        // If so, produce a single interval from start to end instead of iterating by days
        // Note: we require BOTH to have time precision, so that expressions like
        // "$now..$tomorrow" still iterate by days (since $tomorrow is at midnight)
        long startDay = timestampDriver.startOfDay(startTimestamp, 0);
        long endDay = timestampDriver.startOfDay(endTimestamp, 0);
        boolean hasTimePrecision = (startTimestamp != startDay) && (endTimestamp != endDay);

        if (hasTimePrecision) {
            // Time-based range: produce single interval from start to end
            int outSizeBeforeInterval = out.size();
            encodeInterval(startTimestamp, endTimestamp, IntervalOperation.INTERSECT, out);
            // convert from 4-long format to 2-long format
            applyLastEncodedInterval(timestampDriver, out);

            // Apply day filter BEFORE timezone conversion (local-time semantics)
            // Day filter should check the day in local time, not UTC
            if (dayFilterMask != 0) {
                applyDayFilter(timestampDriver, out, outSizeBeforeInterval, dayFilterMask, true);
            }

            // Resolve active timezone: element-level takes precedence over global
            // This mirrors the timezone resolution in the day-based path below
            int activeTzLo = -1;
            int activeTzHi = -1;

            int elemTzMarker = findTimezoneMarker(seq, rangeEnd, elementEnd);
            if (elemTzMarker >= 0) {
                // Element-level timezone (inside the range element)
                activeTzLo = elemTzMarker + 1;
                activeTzHi = elementEnd;
            } else if (globalTzMarker >= 0) {
                // Fall back to global timezone (outside brackets)
                activeTzLo = globalTzLo;
                activeTzHi = globalTzHi;
            }

            // Apply timezone AFTER day filter (converts local to UTC)
            if (activeTzLo >= 0) {
                applyTimezoneToIntervals(timestampDriver, configuration, out, outSizeBeforeInterval, seq, activeTzLo, activeTzHi, errorPos);
            }
            return;
        }

        // Day-based range: iterate from start to end by days
        startTimestamp = startDay == Numbers.LONG_NULL ? timestampDriver.addDays(startDay, 0) : startDay;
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

        // O(1) fast path for contiguous whole-day ranges (mirroring CompiledTickExpression.emitRange):
        // either no suffix at all, or only a fixed numeric timezone offset (e.g., @+02:00).
        if (!isBusinessDayRange && suffixAfterRangeLo < 0 && dayFilterMask == 0 && startTimestamp <= endTimestamp) {
            if (suffixStart >= lim && globalTzMarker < 0) {
                out.add(startTimestamp, timestampDriver.endOfDay(endTimestamp));
                return;
            }
            if (globalTzMarker == suffixStart && globalTzHi == lim
                    && Dates.parseOffset(seq, globalTzLo, globalTzHi) != Long.MIN_VALUE) {
                final int outSizeBeforeInterval = out.size();
                out.add(startTimestamp, timestampDriver.endOfDay(endTimestamp));
                applyTimezoneToIntervals(timestampDriver, configuration, out, outSizeBeforeInterval, seq, globalTzLo, globalTzHi, errorPos);
                return;
            }
        }

        // Iterate from start to end, generating dates
        StringSink dateVarSink = tlDateVarSink.get();
        long currentTimestamp = startTimestamp;
        long previousTimestamp = currentTimestamp - 1; // For infinite loop protection
        long processedDays = 0;

        while (currentTimestamp <= endTimestamp) {
            // Safety check: addDays always advances the timestamp, so this should never trigger
            assert currentTimestamp > previousTimestamp : "Date range iteration not advancing";
            previousTimestamp = currentTimestamp;

            // Cap raw day iterations so huge non-contiguous ranges (e.g. @TZ, #Mon, per-element #XNYS,
            // or bd ranges whose incremental merge keeps intervalCount small) cannot hang CPU.
            if (++processedDays > 8192L) {
                final int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
                if (processedDays > Math.max((long) maxIntervalsAfterMerge, 1024L) * 8L) {
                    throw SqlException.$(errorPos, "Date range expansion produces too many intervals (max ")
                            .put(maxIntervalsAfterMerge).put(')');
                }
            }

            int dow = timestampDriver.getDayOfWeek(currentTimestamp);

            // For business day ranges, skip weekends
            if (isBusinessDayRange && (dow == SATURDAY || dow == SUNDAY)) {
                if (currentTimestamp >= endTimestamp) {
                    break;
                }
                currentTimestamp = timestampDriver.addDays(currentTimestamp, 1);
                continue;
            }

            // Format the date
            dateVarSink.clear();
            appendDate(timestampDriver, currentTimestamp, dateVarSink);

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
                activeTzHi = resolvedElementEnd;
                effectiveElementEnd = elemTzMarker;
                activeTzSeq = dateVarSink;
            } else if (globalTzMarker >= 0) {
                activeTzLo = globalTzLo;
                activeTzHi = globalTzHi;
            }

            int activeDayFilterMask = elemDayFilterMask != 0 ? elemDayFilterMask : dayFilterMask;
            LongList activeExchangeSchedule = elemExchangeSchedule;
            // Note: per-element day filter would always be 0 since '#' is stripped at top level
            int outSizeBeforeElement = out.size();

            // Build the full interval string
            // When tick calendar filter is present, exclude duration from parsing
            // (duration will be applied after the tick calendar filter)
            sink.clear();
            sink.put(dateVarSink, resolvedElementStart, effectiveElementEnd);

            // Determine suffix end - exclude duration if tick calendar is active
            int effectiveSuffixEnd = lim;
            if (activeExchangeSchedule != null && durationSemicolon >= 0) {
                effectiveSuffixEnd = durationSemicolon;
            }

            // Add suffix (time, duration) from global suffix
            if (globalTzMarker >= 0) {
                if (suffixStart < globalTzMarker) {
                    sink.put(seq, suffixStart, globalTzMarker);
                }
                if (globalTzHi < effectiveSuffixEnd) {
                    sink.put(seq, globalTzHi, effectiveSuffixEnd);
                }
            } else {
                sink.put(seq, suffixStart, effectiveSuffixEnd);
            }

            // Check for brackets in combined string
            boolean hasBrackets = false;
            int expandedLen = sink.length();
            for (int j = 0; j < expandedLen; j++) {
                if (sink.charAt(j) == '[') {
                    hasBrackets = true;
                    break;
                }
            }

            if (hasBrackets) {
                int expandedLim = sink.length();
                int dateLim = expandedLim;
                for (int j = 0; j < expandedLim; j++) {
                    char ch = sink.charAt(j);
                    if (ch == ';') {
                        dateLim = j;
                        break;
                    }
                }

                // The time zone and tick calendar below run on this day's intervals only, so a day
                // with either merges its intervals in a range of its own. Any other day adds its
                // intervals to the merge range of the list. The day filter is always date-precise.
                final boolean hasOwnMergeRange = activeTzLo >= 0 || activeExchangeSchedule != null;
                final int listMergedLim = pendingDayFilter.mergedLim;
                // appendDate always writes a full "YYYY-MM-DD" date
                pendingDayFilter.ofElement(
                        activeExchangeSchedule == null ? activeDayFilterMask : 0,
                        true,
                        outSizeBeforeElement
                );
                if (hasOwnMergeRange) {
                    pendingDayFilter.openMergeRange(outSizeBeforeElement);
                }
                final ObjectStackPool<StringSink> sinks = tlExpansionSinks.get();
                final StringSink expansionSink = sinks.next();
                final boolean hadTimeListBracket;
                try {
                    hadTimeListBracket = expandBracketsRecursive(
                            timestampDriver,
                            configuration,
                            sink,
                            0,
                            dateLim,
                            sink.length(),
                            errorPos,
                            out,
                            expansionSink,
                            0,
                            activeTzSeq,
                            activeTzLo,
                            activeTzHi,
                            pendingDayFilter, epochType
                    );
                } finally {
                    sinks.release(expansionSink);
                    if (hasOwnMergeRange) {
                        pendingDayFilter.restoreMergeRange(outSizeBeforeExpansion, listMergedLim);
                    }
                }
                if (hadTimeListBracket) {
                    activeTzLo = -1;
                }
            } else {
                parseExpandedInterval(timestampDriver, sink, errorPos, out, epochType);
            }

            // Day filter applies BEFORE timezone conversion (based on local time)
            if (activeDayFilterMask != 0 && activeExchangeSchedule == null) {
                if (hasBrackets) {
                    // The day's date-precise filter ran on every leaf before any union of its
                    // expansion, so apply() filters only the leaves added after the last merge
                    pendingDayFilter.apply(timestampDriver, out);
                } else {
                    // expandMultiDay=false: appendDate always produces full "YYYY-MM-DD" dates
                    applyDayFilter(timestampDriver, out, outSizeBeforeElement, activeDayFilterMask, true);
                }
            }

            // Apply timezone conversion
            if (activeTzLo >= 0) {
                applyTimezoneToIntervals(timestampDriver, configuration, out, outSizeBeforeElement, activeTzSeq, activeTzLo, activeTzHi, errorPos);
            }

            // Tick calendar filter applies AFTER timezone conversion (intersects with UTC trading hours)
            if (activeExchangeSchedule != null) {
                applyExchangeFilterAndDuration(timestampDriver, activeExchangeSchedule, out, outSizeBeforeElement, seq,
                        durationSemicolon >= 0 ? durationSemicolon + 1 : -1, lim, errorPos);
            }

            // Incremental merge: when interval count exceeds threshold, merge to bound memory
            // This prevents unbounded growth from large ranges like [$today..$today+10000d]. The day
            // filter above already ran on this day's intervals, so the union joins filtered intervals.
            int intervalCount = (out.size() - outSizeBeforeExpansion) / 2;
            if (intervalCount >= configuration.getSqlIntervalIncrementalMergeThreshold()) {
                unionBracketExpandedIntervals(out, outSizeBeforeExpansion);
                pendingDayFilter.merged(out);
                // Check if we still exceed max limit after merging
                intervalCount = (out.size() - outSizeBeforeExpansion) / 2;
                int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
                if (intervalCount > maxIntervalsAfterMerge) {
                    throw SqlException.$(errorPos, "Date range expansion produces too many intervals (max ")
                            .put(maxIntervalsAfterMerge).put(')');
                }
            }

            // Move to next day
            if (currentTimestamp >= endTimestamp) {
                break;
            }
            currentTimestamp = timestampDriver.addDays(currentTimestamp, 1);
        }
    }

    /**
     * Expands an imprecise date (month level) accumulated in the sink during
     * bracket expansion into individual days, appending the time+duration suffix
     * from {@code seq[suffixPos..fullLim]} to each.
     * {@link #expandBracketsRecursive} calls this method when the expanded text
     * has month-level precision and the remaining suffix starts with a time
     * override.
     *
     * @return true if expansion succeeded, false if the date format is not
     * recognized (caller falls back to normal parsing)
     */
    private static boolean expandImpreciseDateInBracket(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int suffixPos,
            int fullLim,
            int errorPos,
            LongList out,
            StringSink sink,
            int epochType
    ) throws SqlException {
        long packed = parseMonthLevelDate(sink, 0, sink.length());
        if (packed < 0) {
            return false; // Not a recognized month-level date
        }
        int year = (int) (packed >> 16);
        int month = (int) ((packed >> 8) & 0xFF);
        int lastDay = (int) (packed & 0xFF);

        // Iterate each day in the month, building YYYY-MM-DD + suffix and parsing
        for (int d = 1; d <= lastDay; d++) {
            sink.clear(0);
            appendPaddedInt(sink, year, 4);
            sink.put('-');
            appendPaddedInt(sink, month, 2);
            sink.put('-');
            appendPaddedInt(sink, d, 2);
            sink.put(seq, suffixPos, fullLim);
            parseExpandedInterval(timestampDriver, sink, errorPos, out, epochType);
        }
        return true;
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
            CharSequence seq,
            int bracketStart,
            int bracketEnd,
            int fullLim,
            int errorPos,
            LongList out,
            StringSink sink,
            int startLen,
            int afterPrefixLen,
            CharSequence globalTzSeq,
            int globalTzLo,
            int globalTzHi,
            PendingDayFilter pendingDayFilter,
            int epochType
    ) throws SqlException {
        // Parse the imprecise date from sink[0..afterPrefixLen-1] (before 'T')
        int dateEnd = afterPrefixLen - 1; // Position of 'T'
        long packed = parseMonthLevelDate(sink, 0, dateEnd);
        if (packed < 0) {
            // Not a recognized month-level date — fall back to normal expansion
            expandTimeListBracket(timestampDriver, configuration, seq,
                    bracketStart, bracketEnd, fullLim, errorPos, out,
                    sink, afterPrefixLen,
                    globalTzSeq, globalTzLo, globalTzHi, pendingDayFilter, epochType);
            return;
        }
        int year = (int) (packed >> 16);
        int month = (int) ((packed >> 8) & 0xFF);
        int lastDay = (int) (packed & 0xFF);

        for (int d = 1; d <= lastDay; d++) {
            sink.clear(startLen);
            appendPaddedInt(sink, year, 4);
            sink.put('-');
            appendPaddedInt(sink, month, 2);
            sink.put('-');
            appendPaddedInt(sink, d, 2);
            sink.put('T');
            int newPrefixLen = sink.length();
            expandTimeListBracket(timestampDriver, configuration, seq,
                    bracketStart, bracketEnd, fullLim, errorPos, out,
                    sink, newPrefixLen,
                    globalTzSeq, globalTzLo, globalTzHi, pendingDayFilter, epochType);
        }
    }

    /**
     * Expands a time list bracket where each element is a full time value.
     * Example: [09:00,14:30,16:00] expands to 3 intervals.
     * Supports per-element timezones: [09:00@Asia/Tokyo,08:00@Europe/London]
     * If no per-element timezone, falls back to global timezone if provided.
     *
     * @param timestampDriver timestamp driver for parsing
     * @param seq             the full input string
     * @param bracketStart    position of the opening '['
     * @param bracketEnd      position of the closing ']'
     * @param fullLim         end of entire string (including duration suffix)
     * @param errorPos        position for error reporting
     * @param out             output list for parsed intervals
     * @param sink            reusable StringSink containing the prefix (e.g., "2024-01-15T")
     * @param sinkPrefixLen   length of prefix to preserve in sink
     * @param globalTzSeq     original sequence containing timezone (for applying global TZ)
     * @param globalTzLo      start of global timezone in globalTzSeq (-1 if none)
     * @param globalTzHi      end of global timezone in globalTzSeq (-1 if none)
     */
    private static void expandTimeListBracket(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int bracketStart,
            int bracketEnd,
            int fullLim,
            int errorPos,
            LongList out,
            StringSink sink,
            int sinkPrefixLen,
            CharSequence globalTzSeq,
            int globalTzLo,
            int globalTzHi,
            PendingDayFilter pendingDayFilter,
            int epochType
    ) throws SqlException {
        int i = bracketStart + 1;

        // Check once if suffix contains brackets that need expansion (same for all elements)
        boolean hasSuffixBrackets = false;
        for (int j = bracketEnd + 1; j < fullLim; j++) {
            if (seq.charAt(j) == '[') {
                hasSuffixBrackets = true;
                break;
            }
        }

        final ObjectStackPool<StringSink> sinks = hasSuffixBrackets ? tlExpansionSinks.get() : null;
        final StringSink recursionSink = sinks != null ? sinks.next() : null;

        try {
            while (i < bracketEnd) {
                // Skip whitespace
                while (i < bracketEnd && Chars.isAsciiWhitespace(seq.charAt(i))) {
                    i++;
                }
                if (i >= bracketEnd) {
                    break;
                }

                // Find element end (comma or bracket end)
                int elemStart = i;
                while (i < bracketEnd && seq.charAt(i) != ',') {
                    i++;
                }
                int elemEnd = i;

                // Trim trailing whitespace from element
                while (elemEnd > elemStart && Chars.isAsciiWhitespace(seq.charAt(elemEnd - 1))) {
                    elemEnd--;
                }

                if (elemStart >= elemEnd) {
                    throw SqlException.$(errorPos, "Empty element in time list");
                }

                // Check for nested brackets in element (not supported)
                for (int j = elemStart; j < elemEnd; j++) {
                    if (seq.charAt(j) == '[') {
                        throw SqlException.$(errorPos, "Nested brackets not supported in time list. Use separate expansions: T[09:00,09:30] instead of T[09:[00,30]]");
                    }
                }

                // Check for per-element timezone (@)
                int tzMarker = -1;
                for (int j = elemStart; j < elemEnd; j++) {
                    if (seq.charAt(j) == '@') {
                        tzMarker = j;
                        break;
                    }
                }

                int timeEnd = tzMarker >= 0 ? tzMarker : elemEnd;
                int tzLo = tzMarker >= 0 ? tzMarker + 1 : -1;
                int tzHi = tzMarker >= 0 ? elemEnd : -1;
                // its own time zone, or the one it inherits from the list, the element or the string
                final boolean hasZone = tzLo >= 0 || globalTzLo >= 0;

                if (hasSuffixBrackets && hasZone) {
                    // The zone below converts this value's intervals as a merge range of their own.
                    // The filter of the leaves below the value runs first, so that no filter in the
                    // range compacts them and moves the value's first leaves below its start, where
                    // its zone would miss them. Those leaves are final: every earlier value's zone ran.
                    pendingDayFilter.apply(timestampDriver, out);
                }

                // Remember output size before parsing this element
                int outSizeBeforeElement = out.size();

                // Build full timestamp: prefix + time element (without @tz) + suffix after bracket
                sink.put(seq, elemStart, timeEnd);          // time value (e.g., "09:00")
                sink.put(seq, bracketEnd + 1, fullLim);     // suffix (e.g., ";6h")

                if (hasSuffixBrackets) {
                    // Suffix has brackets - need recursive expansion
                    // Find where the date part ends (before semicolon) in the expanded string
                    int expandedLen = sink.length();
                    int expandedDateLim = expandedLen;
                    for (int j = 0; j < expandedLen; j++) {
                        if (sink.charAt(j) == ';') {
                            expandedDateLim = j;
                            break;
                        }
                    }

                    // Recursively expand brackets in the suffix. The time zone below converts this
                    // value's intervals only, so a value with a zone merges them in a range of its own
                    // that must not join earlier values. A value without one adds its intervals to the
                    // enclosing merge range.
                    final int enclosingMergeBase = pendingDayFilter.mergeBase;
                    final int enclosingMergedLim = pendingDayFilter.mergedLim;
                    if (hasZone) {
                        pendingDayFilter.openMergeRange(outSizeBeforeElement);
                    }
                    try {
                        expandBracketsRecursive(
                                timestampDriver,
                                configuration,
                                sink,
                                // intervalStart
                                0,              // pos
                                expandedDateLim,
                                sink.length(),
                                errorPos,
                                out,
                                recursionSink,
                                0,              // depth
                                globalTzSeq,
                                tzLo >= 0 ? -1 : globalTzLo,  // Skip global TZ if per-element TZ
                                tzLo >= 0 ? -1 : globalTzHi,
                                pendingDayFilter, epochType
                        );
                    } finally {
                        if (hasZone) {
                            pendingDayFilter.restoreMergeRange(enclosingMergeBase, enclosingMergedLim);
                        }
                    }
                } else {
                    // No brackets in suffix - parse directly
                    parseExpandedInterval(timestampDriver, sink, errorPos, out, epochType);
                }

                // Apply timezone: per-element takes precedence, then global fallback
                if (tzLo >= 0) {
                    // Per-element timezone
                    applyTimezoneToIntervals(timestampDriver, configuration, out, outSizeBeforeElement, seq, tzLo, tzHi, errorPos);
                } else if (globalTzLo >= 0) {
                    // Global timezone as fallback
                    applyTimezoneToIntervals(timestampDriver, configuration, out, outSizeBeforeElement, globalTzSeq, globalTzLo, globalTzHi, errorPos);
                }

                // A value with bracketed suffixes may add many intervals, more so when its suffix
                // holds another time list, which no numeric bracket merges. Once the value's zone ran,
                // its intervals are final, and the enclosing merge range unions them once it grew by
                // the threshold since its last union, which may have run in an earlier call of this
                // time list. A value without bracketed suffixes adds the one interval it spells out.
                if (hasSuffixBrackets
                        && (out.size() - pendingDayFilter.mergedLim) / 2 >= configuration.getSqlIntervalIncrementalMergeThreshold()) {
                    mergeIncrementally(timestampDriver, configuration, out, pendingDayFilter, errorPos);
                }

                // Reset sink to prefix for next element
                sink.clear(sinkPrefixLen);

                // Skip comma (if i < bracketEnd, we exited the element loop at a comma)
                if (i < bracketEnd) {
                    i++;
                }
            }
        } finally {
            if (sinks != null) {
                sinks.release(recursionSink);
            }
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

    private static int findMatchingBracket(CharSequence seq, int start, int lim, int position) throws SqlException {
        // start points to '['
        int depth = 1;
        for (int i = start + 1; i < lim; i++) {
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

    // evaluate() applies neither the day filter nor the time zone to STATIC entries, so this applies
    // both to the intervals that a static element or day added from lo on, each on its own, as phases
    // 2 and 3 of evaluate() apply them to the date variables. A union of the list then joins final UTC
    // intervals only: a union of local intervals would not commute with a named zone, as a block that
    // joins two days across a fall-back takes the standard offset at its end and so spans the repeated
    // hour that the days leave out.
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

    /**
     * Looks up an tick calendar schedule for the token between {@code lo} (inclusive) and
     * {@code hi} (exclusive) in {@code seq}. Returns the schedule {@link LongList} if the
     * token identifies a known exchange, or {@code null} otherwise.
     */
    @Nullable
    private static LongList getExchangeSchedule(CairoConfiguration configuration, CharSequence seq, int lo, int hi) {
        return configuration.getFactoryProvider()
                .getTickCalendarServiceFactory()
                .getInstance()
                .getSchedule(tlExchangeCs.get().of(seq, lo, hi - lo));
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
     * Whether a tick expression spells a fraction finer than the driver's precision. Static parsing
     * resolves such an expression at nanosecond precision and keeps only the values of the driver's
     * precision inside its intervals.
     */
    private static boolean hasSubPrecisionDigits(TimestampDriver timestampDriver, CharSequence seq, int lo, int lim) {
        if (!ColumnType.isTimestampMicro(timestampDriver.getTimestampType())) {
            return false;
        }
        boolean hasFinerDigit = false;
        boolean isYear = true;
        int bracketDepth = 0;
        int fractionDigits = -1;
        int integerDigits = 0;
        int yearListDepth = 0;
        for (int i = lo; i < lim; i++) {
            final char c = seq.charAt(i);
            if (c >= '0' && c <= '9') {
                if (fractionDigits < 0) {
                    integerDigits++;
                } else if (++fractionDigits > 6 && c != '0') {
                    hasFinerDigit = true;
                }
            } else {
                if (isYear && integerDigits >= 3 && isBeyondNanoRange(seq, lo, i - integerDigits, i)) {
                    return false;
                }
                fractionDigits = c == '.' ? 0 : -1;
                if (c == '[') {
                    bracketDepth++;
                    if (isYear) {
                        yearListDepth = bracketDepth;
                    }
                } else if (c == ']') {
                    yearListDepth = Math.min(yearListDepth, --bracketDepth);
                    isYear = false;
                } else if (c == ',') {
                    isYear = bracketDepth <= yearListDepth;
                } else if (c == '.' && i + 1 < lim && seq.charAt(i + 1) == '.' && bracketDepth <= yearListDepth) {
                    isYear = true;
                    fractionDigits = -1;
                    i++;
                } else if (!Chars.isAsciiWhitespace(c) && ((c != '-' && c != '+') || integerDigits > 0)) {
                    isYear = false;
                }
                integerDigits = 0;
            }
        }
        return hasFinerDigit;
    }

    private static boolean isBeyondNanoRange(CharSequence seq, int lo, int yearLo, int yearHi) {
        if (yearLo > lo && (seq.charAt(yearLo - 1) == '-' || seq.charAt(yearLo - 1) == '+')) {
            yearLo--;
        }
        if (yearHi - yearLo < 4) {
            return false;
        }
        try {
            return ComparedInstant.isBeyondNanoRange(Numbers.parseInt(seq, yearLo, yearHi));
        } catch (NumericException e) {
            return true;
        }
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

    /**
     * Checks if a bracket contains a time list (has ':' in content).
     * Time list brackets contain full time values like [09:00,14:30] vs numeric expansion like [09,14].
     *
     * @param seq          the input string
     * @param bracketStart position of the opening '['
     * @param bracketEnd   position of the closing ']'
     * @return true if this is a time list bracket, false if it's numeric expansion
     */
    private static boolean isTimeListBracket(CharSequence seq, int bracketStart, int bracketEnd) {
        for (int i = bracketStart + 1; i < bracketEnd; i++) {
            if (seq.charAt(i) == ':') {
                return true;
            }
        }
        return false;
    }

    /**
     * Unions intervals in the range [startIndex, end) with each other.
     * Pre-existing intervals at [0, startIndex) are preserved unchanged.
     * Bracket values may be in any order (e.g., [20,10,15]), so we sort first.
     * This operates in-place without allocations.
     */
    private static void mergeAndValidateIntervals(CairoConfiguration configuration, LongList out, int startIndex, int errorPos) throws SqlException {
        if (out.size() > startIndex + 2) {
            unionBracketExpandedIntervals(out, startIndex);
            int intervalCount = (out.size() - startIndex) / 2;
            int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
            if (intervalCount > maxIntervalsAfterMerge) {
                throw SqlException.$(errorPos, "Bracket expansion produces too many intervals (max ")
                        .put(maxIntervalsAfterMerge).put(')');
            }
        }
    }

    // Unions the current merge range of a bracket expansion, out[mergeBase, size), records the union
    // as the merge watermark of the range, and checks the interval count of the range against the cap.
    private static void mergeIncrementally(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            LongList out,
            PendingDayFilter pendingDayFilter,
            int errorPos
    ) throws SqlException {
        // A pending day filter judges each leaf by its own day, so it runs on the leaves added since
        // the last filter before the union joins them into blocks. A disarmed holder filters nothing.
        pendingDayFilter.apply(timestampDriver, out);
        final int mergeBase = pendingDayFilter.mergeBase;
        // the filter may drop every new leaf, and the union needs at least two intervals
        if (out.size() > mergeBase + 2) {
            unionBracketExpandedIntervals(out, mergeBase);
        }
        pendingDayFilter.merged(out);
        final int intervalCount = (out.size() - mergeBase) / 2;
        final int maxIntervalsAfterMerge = configuration.getSqlIntervalMaxIntervalsAfterMerge();
        if (intervalCount > maxIntervalsAfterMerge) {
            throw SqlException.$(errorPos, "Bracket expansion produces too many intervals (max ")
                    .put(maxIntervalsAfterMerge).put(')');
        }
    }

    /**
     * Computes the stride (days) from currentDow to the next matching day in the mask.
     * Uses bit manipulation with a doubled mask to handle week wrap-around.
     * <p>
     * Example for Tue+Fri (mask = 0b0010010, bits 1=Tue, 4=Fri):
     * - From Tue (dow=1): stride = 3 (to Fri)
     * - From Fri (dow=4): stride = 4 (to next Tue)
     */
    private static int nextMatchingDayStride(int currentDow, int dayFilterMask) {
        // Double the mask to handle wrap-around (7 days → 14 bits)
        int doubleMask = dayFilterMask | (dayFilterMask << 7);
        // Clear bits at and before currentDow
        int cleared = doubleMask & -(1 << (currentDow + 1));
        // Distance to next set bit
        return Integer.numberOfTrailingZeros(cleared) - currentDow;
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
            CharSequence seq,
            int errorPos,
            LongList out,
            int epochType
    ) throws SqlException {
        parseIntervalSuffix(timestampDriver, seq, 0, seq.length(), errorPos, out, IntervalOperation.INTERSECT, epochType);
        applyLastEncodedInterval(timestampDriver, out);
    }

    // epochType: the type whose unit a whole text that spells a number reads in, as an epoch
    private static void parseIntervalSuffix(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            short operation,
            int epochType
    ) throws SqlException {
        int writeIndex = out.size();
        int pos0 = 0, pos1 = 0, pos2 = 0;
        int p = -1;
        for (int i = lo; i < lim; i++) {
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
                    if (lo == 0 && lim == seq.length()) {
                        try {
                            final long timestamp = timestampDriver.ceilFrom(Numbers.parseLong(seq, lo, lim), epochType);
                            encodeInterval(timestamp, timestamp, operation, out);
                            break;
                        } catch (NumericException ignore) {
                        }
                    }
                    throw SqlException.$(position, "Invalid date: ").put(seq, lo, lim);
                }
            case 0:
                // single semicolon, expect a period format after date
                parseRange(timestampDriver, seq, lo, pos0, lim, position, operation, out);
                break;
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

                parseRange(timestampDriver, seq, lo, pos0, pos1, position, operation, out);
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

    private static void parseRange(
            TimestampDriver timestampDriver,
            CharSequence seq,
            int lo,
            int p,
            int lim,
            int position,
            short operation,
            LongList out
    ) throws SqlException {
        try {
            int index = out.size();
            timestampDriver.parseInterval(seq, lo, p, operation, out);
            long low = decodeIntervalLo(out, index);
            long endExclusive = addDuration(timestampDriver, low, seq, p + 1, lim, position);
            long intervalLo = resolveDurationLo(low, endExclusive);
            long intervalHi = resolveDurationHi(low, endExclusive);
            replaceHiLoInterval(intervalLo, intervalHi, operation, out);
            return;
        } catch (NumericException ignore) {
            // try date instead
        }
        try {
            long loMicros = timestampDriver.parseAnyFormat(seq, lo, p);
            long endExclusive = addDuration(timestampDriver, loMicros, seq, p + 1, lim, position);
            long intervalLo = resolveDurationLo(loMicros, endExclusive);
            long intervalHi = resolveDurationHi(loMicros, endExclusive);
            encodeInterval(intervalLo, intervalHi, operation, out);
        } catch (NumericException e) {
            throw SqlException.$(position, "Invalid date: ").put(seq, lo, p);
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

    private static void expandDateListWithExchange(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            StringSink dateSink,
            int outSize,
            int dayFilterMask,
            @Nullable LongList exchangeSchedule,
            long nowTimestamp,
            int epochType
    ) throws SqlException {
        int expandLim = lim;
        int globalSemicolon = -1;
        if (exchangeSchedule != null) {
            globalSemicolon = findDurationSemicolon(seq, lo, lim);
            if (globalSemicolon >= 0) {
                expandLim = globalSemicolon;
            }
        }
        try {
            expandDateList(
                    timestampDriver, configuration, seq, lo, expandLim,
                    position, out, dateSink, outSize, dayFilterMask, nowTimestamp, epochType
            );
            if (exchangeSchedule != null) {
                applyExchangeFilterAndDuration(timestampDriver, exchangeSchedule, out, outSize, seq,
                        globalSemicolon >= 0 ? globalSemicolon + 1 : -1, lim, position);
            }
            mergeAndValidateIntervals(configuration, out, outSize, position);
        } catch (SqlException e) {
            out.setPos(outSize);
            throw e;
        }
    }

    private static void parseSubPrecisionTickExpr(
            TimestampDriver timestampDriver,
            CairoConfiguration configuration,
            CharSequence seq,
            int lo,
            int lim,
            int position,
            LongList out,
            StringSink sink,
            long nowTimestamp,
            int epochType,
            TimestampDriver subPrecisionDriver
    ) throws SqlException {
        final int outSize = out.size();
        parseTickExpr(subPrecisionDriver, configuration, seq, lo, lim, position, out, sink,
                subPrecisionDriver.from(nowTimestamp, timestampDriver.getTimestampType()), epochType, subPrecisionDriver);
        int write = outSize;
        for (int read = outSize, n = out.size(); read < n; read += 2) {
            final long ceil = timestampDriver.ceilFrom(out.getQuick(read), ColumnType.TIMESTAMP_NANO);
            final long floor = timestampDriver.floorFrom(out.getQuick(read + 1), ColumnType.TIMESTAMP_NANO);
            if (ceil <= floor) {
                out.setQuick(write++, ceil);
                out.setQuick(write++, floor);
            }
        }
        out.setPos(write);
    }

    /**
     * Adds business days (skipping Saturday=6 and Sunday=7) in O(1) time.
     */
    static long addBusinessDays(TimestampDriver timestampDriver, long timestamp, int businessDays) {
        if (timestamp == Numbers.LONG_NULL) {
            return timestampDriver.addDays(timestamp, 0);
        }
        if (businessDays == 0) {
            return timestamp;
        }
        final int direction = businessDays > 0 ? 1 : -1;
        long remaining = Math.abs((long) businessDays);
        long result = timestamp;
        int dow = timestampDriver.getDayOfWeek(result);
        if (dow == 6 || dow == 7) {
            final int step = direction > 0 ? (dow == 6 ? 2 : 1) : (dow == 6 ? -1 : -2);
            result = timestampDriver.addDays(result, step);
            dow = direction > 0 ? 1 : 5;
            remaining--;
        }
        // From any weekday (1..5), every 5 business days is 1 calendar week (7 days).
        final long fullWeeks = remaining / 5L;
        if (fullWeeks > 0) {
            result = timestampDriver.addWeeks(result, (int) (direction * fullWeeks));
        }
        final int tail = (int) (remaining % 5L);
        if (tail > 0) {
            final int calDays = direction > 0
                    ? (dow + tail > 5 ? tail + 2 : tail)
                    : (dow - tail < 1 ? -(tail + 2) : -tail);
            result = timestampDriver.addDays(result, calDays);
        }
        return result;
    }

    static long addSignedOffset(TimestampDriver timestampDriver, long ts, long offset) {
        if (offset == 0 && ts != Numbers.LONG_NULL) {
            return ts;
        }
        final long secUnit = timestampDriver.fromSeconds(1);
        final int secs = (int) (offset / secUnit);
        final int rem = (int) (offset % secUnit);
        long adjusted = (secs != 0 || rem == 0) ? timestampDriver.add(ts, 's', secs) : ts;
        if (rem != 0) {
            final char subSecUnit = ColumnType.isTimestampNano(timestampDriver.getTimestampType()) ? 'n' : 'u';
            adjusted = timestampDriver.add(adjusted, subSecUnit, rem);
        }
        return adjusted;
    }

    static int append(LongList list, int writePoint, long lo, long hi) {
        if (writePoint > 0) {
            long prevHi = list.getQuick(2 * writePoint - 1) + 1;
            if (prevHi >= lo) {
                list.setQuick(2 * writePoint - 1, hi);
                return writePoint;
            }
        }

        list.extendAndSet(2 * writePoint + 1, hi);
        list.setQuick(2 * writePoint, lo);
        return writePoint + 1;
    }

    /**
     * Applies tick calendar filter by intersecting query intervals with trading schedule.
     * The trading schedule is obtained from {@link TickCalendarService} and contains
     * [lo, hi] pairs representing trading sessions in microseconds.
     *
     * @param timestampDriver the timestamp driver for unit conversion
     * @param schedule        the trading schedule as [lo, hi] pairs (in microseconds)
     * @param out             the interval list to filter
     * @param startIndex      index to start filtering from
     */
    static void applyTickCalendarFilter(
            TimestampDriver timestampDriver,
            LongList schedule,
            LongList out,
            int startIndex
    ) {
        int queryIntervalCount = (out.size() - startIndex) / 2;
        if (queryIntervalCount == 0 || schedule.size() == 0) {
            return;
        }
        assert schedule.size() % 2 == 0 : "odd element count in schedule";

        // intersectInPlace() needs ordered intervals that do not overlap: an interval that lies inside
        // an earlier one and ends inside a session would end the earlier one's piece of that session
        // at its own hi. The union sorts the query intervals and joins those that overlap or touch, so
        // the result depends on the set of the intervals only.
        if (queryIntervalCount > 1) {
            unionBracketExpandedIntervals(out, startIndex);
        }

        // Determine the query time range to narrow the schedule scan. The union leaves the intervals
        // sorted and apart, so the largest hi that the scan finds is the one of the last interval.
        long queryLo = out.getQuick(startIndex);
        long queryHi = out.getQuick(startIndex + 1);
        for (int i = startIndex + 3, n = out.size(); i < n; i += 2) {
            queryHi = Math.max(queryHi, out.getQuick(i));
        }

        // Find the sub-range of the schedule that overlaps with [queryLo, queryHi].
        // Schedule is sorted chronologically as [lo0, hi0, lo1, hi1, ...] in microseconds.
        // We need the first interval whose hi >= queryLo (after conversion) and
        // the last interval whose lo <= queryHi (after conversion).
        boolean isNanos = ColumnType.isTimestampNano(timestampDriver.getTimestampType());
        // Convert query bounds to microseconds for comparison with the schedule.
        // queryLo: round down (floor) so we don't miss an overlapping schedule interval.
        // queryHi: round up (ceil) so we don't miss a schedule interval that starts
        //          within the last sub-microsecond of the query range.
        long queryLoMicros = isNanos ? (queryLo / 1000L) : queryLo;
        long queryHiMicros = isNanos ? (queryHi / 1000L + (queryHi % 1000L > 0 ? 1 : 0)) : queryHi;

        int scheduleIntervalCount = schedule.size() / 2;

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
        int schedStart = lo * 2;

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
        int schedEnd = lo * 2; // exclusive

        if (schedStart >= schedEnd) {
            // No overlap - remove all query intervals
            out.setPos(startIndex);
            return;
        }

        // Append the overlapping portion of the trading schedule.
        // Schedule intervals are [lo, hi] inclusive, matching the IntervalUtils convention.
        // Convert microseconds to nanoseconds if needed: hi bounds get +999 to cover
        // the full sub-microsecond range of the last inclusive microsecond.
        int dividerIndex = out.size();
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

        // Intersect in place: query intervals [startIndex, dividerIndex) with schedule [dividerIndex, end)
        // But intersectInPlace expects intervals from index 0, so we need to handle the offset
        if (startIndex == 0) {
            intersectInPlace(out, dividerIndex);
        } else {
            // Use thread-local temporary list for the intersection to avoid heap allocation
            LongList temp = tlExchangeFilterTemp.get();
            temp.clear();
            for (int i = startIndex; i < dividerIndex; i++) {
                temp.add(out.getQuick(i));
            }
            int tempDivider = temp.size();
            for (int i = dividerIndex, n = out.size(); i < n; i++) {
                temp.add(out.getQuick(i));
            }
            intersectInPlace(temp, tempDivider);

            // Copy result back
            out.setPos(startIndex);
            for (int i = 0; i < temp.size(); i++) {
                out.add(temp.getQuick(i));
            }
        }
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
     * Unions intervals in the range [startIndex, end) with each other.
     * Pre-existing intervals at [0, startIndex) are preserved unchanged.
     * Bracket values may be in any order (e.g., [20,10,15]), so we sort first.
     * This operates in-place without allocations.
     */
    static void unionBracketExpandedIntervals(LongList out, int startIndex) {
        int bracketCount = (out.size() - startIndex) / 2;
        // Note: caller guarantees bracketCount >= 2 via the guard: out.size() > outSize + 2

        // Sort intervals in-place by lo value
        LongGroupSort.quickSort(2, out, startIndex / 2, startIndex / 2 + bracketCount);

        // Merge overlapping intervals in-place (single linear pass since sorted)
        int writeIdx = startIndex + 2;  // First interval is already in place
        for (int readIdx = startIndex + 2; readIdx < out.size(); readIdx += 2) {
            long lo = out.getQuick(readIdx);
            long hi = out.getQuick(readIdx + 1);
            long prevHi = out.getQuick(writeIdx - 1);

            if (lo <= prevHi || lo == prevHi + 1) {
                // Overlapping or adjacent to previous interval - extend it. The two-clause check
                // avoids prevHi + 1 wrapping around when prevHi == Long.MAX_VALUE: the adjacency
                // clause is only evaluated when lo > prevHi, which is unreachable at that maximum.
                out.setQuick(writeIdx - 1, Math.max(hi, prevHi));
            } else {
                // Non-overlapping - write new interval
                out.setQuick(writeIdx, lo);
                out.setQuick(writeIdx + 1, hi);
                writeIdx += 2;
            }
        }

        out.setPos(writeIdx);
    }

    // The incremental merge state of a static bracket expansion: the merge range that its merges
    // union, and the date-precise day filter that it still owes its leaves.
    //
    // A merge range is the part of the list, from mergeBase on, that a later time zone, expanding day
    // filter or tick calendar treats as a whole: the whole expansion or date list; a date list element
    // or a day of a date variable range with a time zone, expanding day filter or tick calendar of its
    // own; a time list value with bracketed suffixes and a time zone, its own or an inherited one. Any
    // other element, day or value adds its intervals to the enclosing range. Every loop that adds to a
    // range - a numeric bracket, a time list value with bracketed suffixes, a date list element, a day
    // of a date variable range - unions the range once it grew by the merge threshold since its last
    // union, mergedLim, and checks the count of the range against the cap. Only a union of the range
    // moves mergedLim, and a nested range saves and restores the enclosing one, so each range holds
    // fewer than cap + threshold intervals after each iteration of its loops. The outermost numeric
    // bracket of an expansion also unions the range after its last leaf when the range holds the
    // threshold or more intervals and no date-precise filter is pending, so the cap counts them
    // before a time zone, expanding day filter, tick calendar or covering element shrinks them.
    //
    // With date precision applyDayFilter keeps or drops each interval by its start day, so a merge,
    // which joins adjacent days into one block, first filters the leaves added since the last filter,
    // out[filteredLim, size). The holder stays disarmed for an expanding filter (year, month or week
    // precision), so that expansion keeps its merge-then-filter order. filteredLim never lies below the
    // base of an open range: a zoned time list value finishes the filter below it before it opens its
    // range, so no filter compacts the list across the start of a range whose time zone is to come.
    private static final class PendingDayFilter {
        // 0: no filter pending (no '#', expanding precision, or a tick calendar)
        private int dayFilterMask;
        // out[.., filteredLim) has passed the filter
        private int filteredLim;
        // applyDayFilter's ignoreMultiDay argument; always true while a filter is pending
        private boolean isDatePrecise;
        // The incremental merge joins out[mergeBase, size), the intervals of the current merge range
        private int mergeBase;
        // out.size() after the last union of the current merge range, or the start of the range
        private int mergedLim;

        // Filters out[filteredLim, size) and advances the filter watermark.
        void apply(TimestampDriver timestampDriver, LongList out) {
            if (dayFilterMask != 0 && filteredLim < out.size()) {
                applyDayFilter(timestampDriver, out, filteredLim, dayFilterMask, isDatePrecise);
            }
            filteredLim = out.size();
        }

        boolean isPending() {
            return dayFilterMask != 0;
        }

        // Every union of the current merge range calls this.
        void merged(LongList out) {
            filteredLim = out.size();
            mergedLim = out.size();
        }

        // Starts an expansion, or a date list, whose intervals begin at base. Only a date-precise
        // filter arms the holder.
        PendingDayFilter of(int dayFilterMask, boolean isDatePrecise, int base) {
            this.dayFilterMask = isDatePrecise ? dayFilterMask : 0;
            this.isDatePrecise = isDatePrecise;
            this.filteredLim = base;
            this.mergeBase = base;
            this.mergedLim = base;
            return this;
        }

        // Arms the filter of one element of the date list that the last of() started, or of one day
        // of a date variable range in it. The merge range stays the list's unless the caller opens
        // one for the element. Only a date-precise filter arms the holder.
        void ofElement(int dayFilterMask, boolean isDatePrecise, int elementBase) {
            // Every rewrite of the list starts at or above the merge watermark of the list, and its
            // unions move the watermark to their end, so the list never shrinks below it.
            assert mergedLim <= elementBase;
            this.dayFilterMask = isDatePrecise ? dayFilterMask : 0;
            this.isDatePrecise = isDatePrecise;
            this.filteredLim = elementBase;
        }

        // Opens a merge range at base, nested in the current one, which the caller saves first.
        void openMergeRange(int base) {
            this.mergeBase = base;
            this.mergedLim = base;
        }

        // Closes a nested merge range and restores the enclosing one.
        void restoreMergeRange(int mergeBase, int mergedLim) {
            this.mergeBase = mergeBase;
            this.mergedLim = mergedLim;
        }
    }
}
