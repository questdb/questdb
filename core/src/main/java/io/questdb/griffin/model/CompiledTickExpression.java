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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.UntypedFunction;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRules;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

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
 *   ir[4]:                         duration part count (D)
 *   ir[5 .. 5+D):                  duration parts (encoded unit+value)
 *   ir[5+D .. 5+D+3T):             time override triples (offset, width, zoneMatch)
 *   ir[5+D+3T .. end):             elements
 * </pre>
 * Each count takes a whole IR slot, so no count can overflow its field.
 * Element encodings (tag in bits 63-62, expr in bits 59-0):
 * <ul>
 *   <li>SINGLE_VAR (tag 00): 1 long — encoded DateVariableExpr</li>
 *   <li>STATIC (tag 01): 3 longs — tag, lo, hi of an interval of a fixed date, after the day filter
 *   and in UTC; the compiler writes them after the date variable elements</li>
 *   <li>RANGE (tag 10): 2 longs — tag+isBusinessDay+startExpr, endExpr</li>
 * </ul>
 */
public class CompiledTickExpression extends UntypedFunction {
    // ---- Element tag (bits 63-62) ----
    static final long RANGE_BD_BIT = 1L << 61;
    static final long TAG_RANGE = 0x8000_0000_0000_0000L;
    static final long TAG_SINGLE_VAR = 0x0000_0000_0000_0000L;
    static final long TAG_STATIC = 0x4000_0000_0000_0000L;

    // ---- IR prefix slots ----
    static final int IR_DURATION_COUNT_INDEX = 4;
    static final int IR_ELEM_COUNT_INDEX = 2;
    static final int IR_HEADER_INDEX = 0;
    static final int IR_PREFIX_SIZE = 5;
    static final int IR_TIME_OVERRIDE_COUNT_INDEX = 3;
    static final int IR_TZ_OFFSET_INDEX = 1;

    // ---- Header (ir[0]) bit layout ----
    private static final long HDR_DAY_MASK = 0x7FL;
    private static final long HDR_DWE_BIT = 1L << 23;

    // ---- Expr encoding (bits 59-0) ----
    private static final long IR_BD_BIT = 1L << 57;
    private static final long IR_OFFSET_MASK = 0xFFFFFFFFL;
    private static final int IR_UNIT_SHIFT = 40;
    private static final int IR_VAR_SHIFT = 58;

    private static final int SATURDAY = 6;
    private static final long TAG_MASK = 0xC000_0000_0000_0000L;
    private static final int SUNDAY = 7;

    private final DateLocale dateLocale;
    private final int dayFilterMask;
    private final int durationOff;
    private final int durationPartCount;
    private final int elemCount;
    private final int elemOff;
    private final LongList exchangeSchedule;
    private final String expression;
    private final boolean hasDurationWithExchange;
    private final LongList ir;
    private final int maxIntervalsAfterMerge;
    private final int timeOverrideCount;
    private final TimestampDriver timestampDriver;
    private final int toOff;
    private final TimeZoneRules tzRules;
    private long now;

    CompiledTickExpression(
            TimestampDriver timestampDriver,
            LongList ir,
            CharSequence expression,
            TimeZoneRules tzRules,
            DateLocale dateLocale,
            LongList exchangeSchedule,
            int maxIntervalsAfterMerge
    ) {
        this.timestampDriver = timestampDriver;
        this.ir = ir;
        this.expression = expression.toString();
        this.tzRules = tzRules;
        this.dateLocale = dateLocale;
        this.exchangeSchedule = exchangeSchedule;
        this.maxIntervalsAfterMerge = maxIntervalsAfterMerge;

        // Pre-decode header, counts and section offsets
        long header = ir.getQuick(IR_HEADER_INDEX);
        this.elemCount = (int) ir.getQuick(IR_ELEM_COUNT_INDEX);
        this.timeOverrideCount = (int) ir.getQuick(IR_TIME_OVERRIDE_COUNT_INDEX);
        this.durationPartCount = (int) ir.getQuick(IR_DURATION_COUNT_INDEX);
        this.hasDurationWithExchange = (header & HDR_DWE_BIT) != 0;
        this.dayFilterMask = (int) (header & HDR_DAY_MASK);
        // IntervalUtils.compileTickExpr() parses the '#' suffix as a day filter only when it names no
        // tick calendar, so Phase 2 of evaluate() never meets both.
        assert dayFilterMask == 0 || exchangeSchedule == null;
        this.durationOff = IR_PREFIX_SIZE;
        this.toOff = durationOff + durationPartCount;
        this.elemOff = toOff + timeOverrideCount * 3;
    }

    // Phase 3 of evaluate(): converts each interval from startIndex on from local time to UTC on its
    // own. IntervalUtils.compileTickExpr() converts the static intervals of a list with it.
    static void applyTimezone(
            TimestampDriver timestampDriver,
            long numericTzOffset,
            @Nullable TimeZoneRules tzRules,
            LongList out,
            int startIndex
    ) {
        int size = out.size();
        if (numericTzOffset != Long.MIN_VALUE) {
            for (int i = startIndex; i < size; i += 2) {
                long lo = out.getQuick(i);
                long hi = out.getQuick(i + 1);
                long shiftedLo = IntervalUtils.addSignedOffset(timestampDriver, lo, -numericTzOffset);
                out.setQuick(i, shiftedLo);
                out.setQuick(i + 1, lo > hi ? shiftedLo - 1 : IntervalUtils.addSignedOffset(timestampDriver, hi, -numericTzOffset));
            }
        } else if (tzRules != null) {
            for (int i = startIndex; i < size; i += 2) {
                long lo = out.getQuick(i);
                long hi = out.getQuick(i + 1);

                long adjustedLo = lo;
                long gapDuration = tzRules.getDstGapOffset(lo);
                if (gapDuration != 0) {
                    adjustedLo = IntervalUtils.addSignedOffset(timestampDriver, lo, gapDuration);
                }
                long utcLo = timestampDriver.toUTC(adjustedLo, tzRules);
                out.setQuick(i, utcLo);
                if (lo > hi) {
                    // Preserve empty interval at the converted UTC anchor without shifting hi == LONG_NULL
                    out.setQuick(i + 1, utcLo - 1);
                } else {
                    long adjustedHi = hi;
                    if (gapDuration != 0) {
                        adjustedHi = IntervalUtils.addSignedOffset(timestampDriver, hi, gapDuration);
                    } else {
                        gapDuration = tzRules.getDstGapOffset(hi);
                        if (gapDuration != 0) {
                            adjustedHi = IntervalUtils.addSignedOffset(timestampDriver, hi, gapDuration);
                        }
                    }
                    out.setQuick(i + 1, timestampDriver.toUTC(adjustedHi, tzRules));
                }
            }
        }
    }

    static long encodeDuration(char unit, int value) {
        return ((long) (unit & 0xFFFF) << 32) | (value & 0xFFFFFFFFL);
    }

    static long encodeHeader(boolean hasDurationWithExchange, int dayFilterMask) {
        return (hasDurationWithExchange ? HDR_DWE_BIT : 0L) | (dayFilterMask & HDR_DAY_MASK);
    }

    // Micros.addPeriod() and Nanos.addPeriod() return NULL for a unit they do not know, and
    // DateVariableExpr.parseEncoded() accepts any single character as the unit. evaluateExpr()
    // maps 'D' to 'd', and a zero unit means no offset.
    private static boolean hasKnownOffsetUnit(long encoded) {
        final char unit = (char) ((encoded >>> IR_UNIT_SHIFT) & 0xFFFF);
        return unit == 0 || unit == 'D' || isKnownDurationUnit(unit);
    }

    // The units Micros.addPeriod() and Nanos.addPeriod() know. IntervalUtils.compileTickExpr()
    // accepts any character as a duration unit, and applyDuration() passes it to the driver as is.
    private static boolean isKnownDurationUnit(char unit) {
        return switch (unit) {
            case 'n', 'u', 'T', 's', 'm', 'h', 'd', 'w', 'M', 'y' -> true;
            default -> false;
        };
    }

    /**
     * Evaluates the tick expression with the given "now" timestamp and appends
     * the resulting [lo, hi] interval pairs to outIntervals. It reads and writes
     * no state of the expression, so the functions that share one compiled
     * expression, such as the per-worker copies of a filter, can evaluate it
     * at the same time. Pure long arithmetic, no string parsing.
     */
    public void evaluate(LongList outIntervals, long now) {
        int outStart = outIntervals.size();

        // Phase 1: Emit intervals for each date variable element
        int pos = elemOff;
        for (int i = 0; i < elemCount; i++) {
            long word = ir.getQuick(pos);
            long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                emitSingleVar(word, outIntervals, now);
                pos++;
            } else if (tag == TAG_STATIC) {
                pos += 3;
            } else {
                emitRange(word, ir.getQuick(pos + 1), outIntervals, outStart, now);
                pos += 2;
            }
        }

        // Phase 2: Apply day filter (before timezone conversion, in local time)
        // Phase 3: Apply timezone conversion
        applyDayFilterAndTimezone(outIntervals, outStart);

        // The compiler applied the day filter and the time zone to the STATIC entries, so they join
        // the intervals of the date variables after phases 2 and 3.
        pos = elemOff;
        for (int i = 0; i < elemCount; i++) {
            long tag = ir.getQuick(pos) & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                pos++;
            } else if (tag == TAG_STATIC) {
                outIntervals.add(ir.getQuick(pos + 1), ir.getQuick(pos + 2));
                pos += 3;
            } else {
                pos += 2;
            }
        }

        // Phase 4: Apply exchange schedule filter + optional duration
        if (exchangeSchedule != null) {
            IntervalUtils.applyTickCalendarFilter(timestampDriver, exchangeSchedule, outIntervals, outStart);
            if (hasDurationWithExchange) {
                applyDurationToAllIntervals(outIntervals, outStart);
            }
        }

        // Phase 5: Sort and merge overlapping intervals
        if (outIntervals.size() > outStart + 2) {
            IntervalUtils.unionBracketExpandedIntervals(outIntervals, outStart);
        }
    }

    /**
     * Evaluates the tick expression with the "now" {@link #init} captured, see {@link #evaluate(LongList, long)}.
     */
    public void evaluate(LongList outIntervals) {
        evaluate(outIntervals, now);
    }

    /**
     * Returns the number of IR elements: one per SINGLE_VAR, RANGE and STATIC entry.
     */
    @TestOnly
    public int getElementCount() {
        return elemCount;
    }

    public String getExpression() {
        return expression;
    }

    /**
     * Returns an upper bound on the number of intervals {@link #evaluate} yields for any "now", or
     * -1 when this method knows no bound or the bound exceeds {@code cap}. The JIT filter compiles a
     * fixed number of range checks for the expression and fills them on every execution, so the
     * bound has to hold for every clock value, not only for the current one: '$today#workday' yields
     * one interval on a weekday and none at a weekend.
     * <p>
     * The bound is the sum of the element bounds, where the STATIC entries count together. The final
     * merge joins the intervals that overlap or touch, so it yields no more intervals than the STATIC
     * bound below plus the intervals that the date variable elements emit.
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
     *     one interval otherwise. The day filter only drops intervals, and the timezone conversion
     *     maps each interval to one.</li>
     *     <li>RANGE: 1 when the range is contiguous, that is, it has no business-day walk, and the
     *     expression has no time override, duration, day filter or named timezone (a numeric offset
     *     is fine). {@link #emitRange} then emits no interval (bounds reversed by an offset), one
     *     interval, or a run of adjacent whole days, which the final merge joins into one. Any other range yields a count that follows
     *     the length of the range, the weekends in it or the clock changes of the zone, and gets no
     *     bound.</li>
     * </ul>
     * An exchange calendar splits intervals into sessions, so it gets no bound. Nor does an offset or
     * duration unit the timestamp driver does not know: the driver adds it as NULL, and the JIT
     * filter compares a NULL bound unlike the Java filter.
     */
    public int getMaxIntervalCount(int cap) {
        if (exchangeSchedule != null) {
            return -1;
        }
        for (int i = 0; i < durationPartCount; i++) {
            if (!isKnownDurationUnit((char) ((ir.getQuick(durationOff + i) >>> 32) & 0xFFFF))) {
                return -1;
            }
        }
        final int perDayCount = Math.max(1, timeOverrideCount);
        final boolean isContiguousRange = timeOverrideCount == 0
                && durationPartCount == 0
                && dayFilterMask == 0
                && tzRules == null;
        long count = 0;
        LongList staticIntervals = null;
        int pos = elemOff;
        for (int i = 0; i < elemCount; i++) {
            final long word = ir.getQuick(pos);
            final long tag = word & TAG_MASK;
            if (tag == TAG_SINGLE_VAR) {
                if (!hasKnownOffsetUnit(word)) {
                    return -1;
                }
                count += perDayCount;
                pos++;
            } else if (tag == TAG_STATIC) {
                if (staticIntervals == null) {
                    staticIntervals = new LongList();
                }
                staticIntervals.add(ir.getQuick(pos + 1), ir.getQuick(pos + 2));
                pos += 3;
            } else {
                if (!isContiguousRange
                        || (word & RANGE_BD_BIT) != 0
                        || !hasKnownOffsetUnit(word)
                        || !hasKnownOffsetUnit(ir.getQuick(pos + 1))) {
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
            count += staticIntervals.size() / 2 + emptyCount;
            if (count > cap) {
                return -1;
            }
        }
        return (int) count;
    }

    @Override
    public int getType() {
        return ColumnType.UNDEFINED;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
        now = executionContext.getNow(timestampDriver.getTimestampType());
    }

    @Override
    public boolean isNonDeterministic() {
        return true;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("tick('").val(expression).val("')");
    }

    private long applyDuration(long timestamp) {
        long result = timestamp;
        for (int i = 0; i < durationPartCount; i++) {
            long encoded = ir.getQuick(durationOff + i);
            char unit = (char) ((encoded >>> 32) & 0xFFFF);
            int value = (int) encoded;
            result = timestampDriver.add(result, unit, value);
        }
        return result;
    }

    private void applyDayFilter(LongList out, int startIndex) {
        int originalSize = out.size();
        int totalIntervals = 0;
        for (int readIdx = startIndex; readIdx < originalSize; readIdx += 2) {
            long lo = out.getQuick(readIdx);
            int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1;
            if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                totalIntervals++;
            }
        }
        out.setPos(originalSize + totalIntervals * 2);
        int writeIdx = originalSize;
        for (int readIdx = startIndex; readIdx < originalSize; readIdx += 2) {
            long lo = out.getQuick(readIdx);
            long hi = out.getQuick(readIdx + 1);
            int dayOfWeek = timestampDriver.getDayOfWeek(lo) - 1;
            if ((dayFilterMask & (1 << dayOfWeek)) != 0) {
                out.setQuick(writeIdx++, lo);
                out.setQuick(writeIdx++, hi);
            }
        }
        for (int i = 0; i < totalIntervals * 2; i++) {
            out.setQuick(startIndex + i, out.getQuick(originalSize + i));
        }
        out.setPos(startIndex + totalIntervals * 2);
    }

    // Phases 2 and 3 of evaluate(). IntervalUtils.compileTickExpr() runs both on the static intervals
    // once and stores the result for every "now", so neither may read "now".
    private void applyDayFilterAndTimezone(LongList out, int startIndex) {
        if (dayFilterMask != 0 && exchangeSchedule == null) {
            applyDayFilter(out, startIndex);
        }
        applyTimezone(out, startIndex);
    }

    private void applyDurationToAllIntervals(LongList out, int startIndex) {
        for (int i = startIndex + 1; i < out.size(); i += 2) {
            long hi = out.getQuick(i);
            out.setQuick(i, applyDuration(hi));
        }
    }

    private void applyTimezone(LongList out, int startIndex) {
        applyTimezone(timestampDriver, ir.getQuick(IR_TZ_OFFSET_INDEX), tzRules, out, startIndex);
    }

    private void emitDayInterval(long dayStart, LongList out) {
        if (timeOverrideCount > 0) {
            for (int j = 0; j < timeOverrideCount; j++) {
                long offset = ir.getQuick(toOff + j * 3);
                long width = ir.getQuick(toOff + j * 3 + 1);
                long zoneMatch = ir.getQuick(toOff + j * 3 + 2);
                long anchor = IntervalUtils.addSignedOffset(timestampDriver, dayStart, offset);
                long lo = anchor;
                long hi;
                if (durationPartCount > 0 && !hasDurationWithExchange) {
                    long endExclusive = applyDuration(anchor);
                    lo = IntervalUtils.resolveDurationLo(anchor, endExclusive);
                    hi = IntervalUtils.resolveDurationHi(anchor, endExclusive);
                } else {
                    hi = IntervalUtils.addSignedOffset(timestampDriver, anchor, width);
                }
                if (zoneMatch != Long.MIN_VALUE) {
                    final boolean empty = lo > hi;
                    // Per-element tz: convert to UTC first
                    if (zoneMatch != Long.MAX_VALUE && dateLocale != null) {
                        TimeZoneRules elemRules = dateLocale.getZoneRules(
                                Numbers.decodeLowInt(zoneMatch),
                                timestampDriver.getTZRuleResolution()
                        );
                        lo = timestampDriver.toUTC(lo, elemRules);
                        hi = empty ? lo - 1 : timestampDriver.toUTC(hi, elemRules);
                    }
                    // lo/hi are now UTC; convert to global-local so Phase 3
                    // (applyTimezone) produces the correct UTC result
                    lo = utcToGlobalLocal(lo);
                    hi = empty ? lo - 1 : utcToGlobalLocal(hi);
                }
                out.add(lo, hi);
            }
        } else if (durationPartCount > 0 && !hasDurationWithExchange) {
            long endExclusive = applyDuration(dayStart);
            out.add(
                    IntervalUtils.resolveDurationLo(dayStart, endExclusive),
                    IntervalUtils.resolveDurationHi(dayStart, endExclusive)
            );
        } else {
            out.add(dayStart, timestampDriver.endOfDay(dayStart));
        }
    }

    private void emitRange(long startEncoded, long endEncoded, LongList out, int outStart, long now) {
        boolean isBusinessDay = (startEncoded & RANGE_BD_BIT) != 0;
        long start = evaluateExpr(startEncoded, now);
        long end = evaluateExpr(endEncoded, now);

        long startDay = timestampDriver.startOfDay(start, 0);
        long endDay = timestampDriver.startOfDay(end, 0);
        boolean hasBothTimeComponents = (start != startDay) && (end != endDay);

        if (hasBothTimeComponents) {
            // Runtime offsets can reverse the bounds; such a range is empty.
            if (start <= end) {
                out.add(start, end);
            }
        } else {
            if (startDay == Numbers.LONG_NULL) {
                startDay = timestampDriver.addDays(startDay, 0);
            }
            if (endDay == Numbers.LONG_NULL) {
                endDay = timestampDriver.addDays(endDay, 0);
            }
            if (startDay <= endDay) {
                // O(1) fast path for contiguous whole-day ranges: Phase 5 (and applyTickCalendarFilter)
                // would union all consecutive days into a single [startDay, endOfDay(endDay)] anyway.
                if (!isBusinessDay
                        && timeOverrideCount == 0
                        && (durationPartCount == 0 || hasDurationWithExchange)
                        && dayFilterMask == 0
                        && tzRules == null) {
                    out.add(startDay, timestampDriver.endOfDay(endDay));
                    return;
                }
                // Cap raw emitted intervals before dayFilter/exchangeSchedule/union so huge runtime
                // ranges cannot exhaust JVM heap. 8x slack accommodates a single-weekday filter (#Mon)
                // up to maxIntervalsAfterMerge (7x days).
                final long maxRawIntervals = Math.max((long) maxIntervalsAfterMerge, 1024L) * 8L;
                long currentDay = startDay;
                while (currentDay <= endDay) {
                    if (isBusinessDay) {
                        int dow = timestampDriver.getDayOfWeek(currentDay);
                        if (dow == SATURDAY || dow == SUNDAY) {
                            if (currentDay >= endDay) {
                                break;
                            }
                            long nextDay = timestampDriver.addDays(currentDay, 1);
                            if (nextDay <= currentDay) {
                                break;
                            }
                            currentDay = nextDay;
                            continue;
                        }
                    }
                    emitDayInterval(currentDay, out);
                    if (((out.size() - outStart) >>> 1) > maxRawIntervals) {
                        throw CairoException.nonCritical()
                                .put("Bracket expansion produces too many intervals (max ")
                                .put(maxIntervalsAfterMerge).put(')');
                    }
                    if (currentDay >= endDay) {
                        break;
                    }
                    long nextDay = timestampDriver.addDays(currentDay, 1);
                    if (nextDay <= currentDay) {
                        break;
                    }
                    currentDay = nextDay;
                }
            }
        }
    }

    private void emitSingleVar(long encoded, LongList out, long now) {
        long timestamp = evaluateExpr(encoded, now);
        boolean isDayLevel = (timestamp == timestampDriver.startOfDay(timestamp, 0));

        if (isDayLevel) {
            emitDayInterval(timestamp, out);
        } else if (durationPartCount > 0 && !hasDurationWithExchange) {
            long endExclusive = applyDuration(timestamp);
            out.add(IntervalUtils.resolveDurationLo(timestamp, endExclusive),
                    IntervalUtils.resolveDurationHi(timestamp, endExclusive));
        } else {
            out.add(timestamp, timestamp);
        }
    }

    /**
     * Converts a UTC timestamp to the global timezone's local time,
     * so that Phase 3 (applyTimezone) can convert it back to UTC correctly.
     * Used for per-element timezone entries that are already in UTC.
     */
    private long utcToGlobalLocal(long utc) {
        long numericTzOffset = ir.getQuick(IR_TZ_OFFSET_INDEX);
        if (numericTzOffset != Long.MIN_VALUE) {
            return IntervalUtils.addSignedOffset(timestampDriver, utc, numericTzOffset);
        } else if (tzRules != null) {
            return IntervalUtils.addSignedOffset(timestampDriver, utc, tzRules.getOffset(utc));
        }
        return utc;
    }

    private long evaluateExpr(long encoded, long now) {
        int varType = (int) ((encoded >>> IR_VAR_SHIFT) & 0x3);
        long base = switch (varType) {
            case DateVariableExpr.VAR_NOW -> now;
            case DateVariableExpr.VAR_TODAY -> timestampDriver.startOfDay(now, 0);
            case DateVariableExpr.VAR_TOMORROW -> timestampDriver.startOfDay(now, 1);
            case DateVariableExpr.VAR_YESTERDAY -> timestampDriver.startOfDay(now, -1);
            default -> throw new IllegalStateException("Unknown variable type: " + varType);
        };
        char offsetUnit = (char) ((encoded >>> IR_UNIT_SHIFT) & 0xFFFF);
        boolean isBusinessDays = (encoded & IR_BD_BIT) != 0;
        if (offsetUnit == 0 && !isBusinessDays) {
            return base;
        }
        int offsetValue = (int) (encoded & IR_OFFSET_MASK);
        if (isBusinessDays) {
            return IntervalUtils.addBusinessDays(timestampDriver, base, offsetValue);
        }
        char normalizedUnit = (offsetUnit == 'D') ? 'd' : offsetUnit;
        return timestampDriver.add(base, normalizedUnit, offsetValue);
    }
}
