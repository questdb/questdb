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
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.NumericException;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * The intervals an interval IN searches, {@code key IN '<interval>'}, or a text element of an IN list over timestamps
 * that spells intervals rather than a timestamp, parsed once from the constant text at the key's precision: the
 * intervals themselves, or the compiled tick expression of a text with a date variable, which yields them for each
 * "now". The binder parses the text, and the Java filter, interval extraction and the parquet row-group pushdown all
 * read the result, so they search the same intervals; the JIT reads the search of an interval IN and leaves a list
 * element that searches intervals to the Java filter. Every function and interval model built from the binding shares
 * the result and reads it without changing it.
 * <p>
 * The only element of an IN, when it is STRING or VARCHAR text, reads as intervals, see {@link #isSingleIntervalText},
 * and a text element of a list, a SYMBOL included, reads as the instant it spells, else as intervals, see
 * {@link #parseElement}: the binder reads a constant element so, and the list reads a runtime one so when it runs.
 * Text over a key reads an epoch number in the key's unit, as a comparison with the key reads it, see
 * {@link ComparedInstant#ofText}: milliseconds for a DATE key and the key's precision for a TIMESTAMP one, whether the
 * number is the whole text or a part a day filter, a bracket expansion or a date list rebuilds.
 */
public final class IntervalSearch {
    private final CompiledTickExpression compiledExpr;
    private final LongList intervals;
    private final int timestampType;

    private IntervalSearch(int timestampType, LongList intervals, CompiledTickExpression compiledExpr) {
        this.timestampType = timestampType;
        this.intervals = intervals;
        this.compiledExpr = compiledExpr;
    }

    /**
     * Appends to {@code out} the point at which an element of an IN list that spells {@code instant} matches the values
     * of a key of {@code keyType}, at the precision of the key's intervals, see {@link ColumnType#getTimestampType}:
     * NULL for NULL, the instant when a key value equals it, and nothing when none does, as the binder drops such an
     * element.
     *
     * @throws io.questdb.cairo.ImplicitCastException when the instant lies outside the range of the key's precision
     */
    public static void addInstant(int keyType, ComparedInstant instant, LongList out) {
        final TimestampDriver keyDriver = ComparedInstant.getDriver(keyType);
        final long ceil = instant.getCeil(keyDriver);
        if (ceil == instant.getFloor(keyDriver)) {
            final long point = ColumnType.getTimestampDriver(ColumnType.getTimestampType(keyType)).ceilFrom(ceil, keyDriver.getTimestampType());
            out.add(point, point);
        }
    }

    /**
     * Whether the element of an IN with {@code argumentCount} arguments, its key included, reads as the intervals it
     * spells, see {@link #parse}: the only element, of STRING or VARCHAR type, as in {@code ts IN '2024-01'}. Any other
     * element, the only one of SYMBOL type included, reads as an element of a list, see {@link #parseElement}.
     */
    public static boolean isSingleIntervalText(int argumentCount, int elementType) {
        return argumentCount == 2 && ColumnType.isVarcharOrString(elementType);
    }

    /**
     * The search of the intervals an element of an IN list over a key of {@code keyType} spells, see
     * {@link #parseElement}, which it copies.
     */
    public static IntervalSearch ofElement(int keyType, LongList intervals) {
        return new IntervalSearch(ColumnType.getTimestampType(keyType), new LongList(intervals), null);
    }

    /**
     * Parses the text of an interval IN over a key of {@code keyType}, see {@link #parseIntervals}: NULL text searches
     * NULL. Returns null when the text holds no instant at the key's precision, e.g. '2024-01-06#workday', where the
     * day filter drops the only day, a Saturday: no row matches, NULL included.
     *
     * @throws SqlException at {@code position} for text that spells no interval
     */
    public static @Nullable IntervalSearch parse(
            int keyType,
            CairoConfiguration configuration,
            @Nullable CharSequence text,
            int position
    ) throws SqlException {
        final int timestampType = ColumnType.getTimestampType(keyType);
        if (text != null && DateExpressionEvaluator.containsDateVariable(text, 0, text.length())) {
            final CompiledTickExpression compiledExpr = IntervalUtils.compileTickExpr(ColumnType.getTimestampDriver(timestampType),
                    configuration, text, 0, text.length(), position, epochType(keyType));
            return new IntervalSearch(timestampType, null, compiledExpr);
        }
        final LongList intervals = new LongList();
        parseIntervals(keyType, configuration, text, position, new ComparedInstant(), intervals, new StringSink());
        return intervals.size() > 0 ? new IntervalSearch(timestampType, intervals, null) : null;
    }

    /**
     * Reads the text of an element of an IN list over a key of {@code keyType} by the one rule every element of such a
     * list reads by, whether a literal the binder reads or text the list reads when it runs: the instant the text spells
     * as a comparison with the key reads it, see {@link ComparedInstant#ofText} with {@link ComparedInstant#getDriver the
     * key's driver}, so a year, a month or an ISO week is the instant it starts at, and an epoch number or a PostgreSQL
     * date with a zone name is the instant it spells in the key's unit; any other text spells the intervals of its tick
     * expression, which the element matches the union of, which may be none. A date variable spells no element: its
     * intervals would follow the clock, which only a single interval text does, see {@link #parse}.
     *
     * @return true when the text spells an instant, which {@code instant} then holds; false when it spells intervals,
     * which the method appends to {@code out}
     * @throws SqlException at {@code position} when the text spells neither, with the message of the interval parser
     */
    public static boolean parseElement(
            int keyType,
            CairoConfiguration configuration,
            @Nullable CharSequence text,
            int position,
            ComparedInstant instant,
            LongList out,
            StringSink sink
    ) throws SqlException {
        try {
            instant.ofText(ComparedInstant.getDriver(keyType), text);
            return true;
        } catch (NumericException ignore) {
            // the text spells no instant, so it reads as intervals
        }
        assert text != null : "NULL text spells the NULL instant";
        if (DateExpressionEvaluator.containsDateVariable(text, 0, text.length())) {
            throw SqlException.position(position)
                    .put("date variables are not supported in an element of an IN list, use them in IN with a single interval text: ")
                    .put(text);
        }
        parseTickText(keyType, configuration, text, position, out, sink);
        return false;
    }

    /**
     * Parses into {@code out}, as sorted [lo, hi] pairs at the precision of a key of {@code keyType}, the intervals the
     * text of an interval IN over the key spells, constant text, text bound later and text that varies by row alike.
     * Text that spells its instant only in a form of the key's implicit conversion, see {@link ComparedInstant#ofText},
     * an epoch number in the key's unit or a PostgreSQL date with a zone name, spells that instant, as a comparison with
     * the key reads it, see {@link #addInstant}, and NULL text spells the NULL point. Any other text spells the
     * intervals of its tick expression, a timestamp literal the whole of its precision, so '2024-03' is the month.
     *
     * @throws SqlException at {@code position} for text that spells no interval
     */
    public static void parseIntervals(
            int keyType,
            CairoConfiguration configuration,
            @Nullable CharSequence text,
            int position,
            ComparedInstant instant,
            LongList out,
            StringSink sink
    ) throws SqlException {
        try {
            if (!instant.ofText(ComparedInstant.getDriver(keyType), text).isLiteral()) {
                addInstant(keyType, instant, out);
                return;
            }
        } catch (NumericException ignore) {
            // the text spells no instant, so it reads as intervals
        }
        assert text != null : "NULL text spells the NULL instant";
        parseTickText(keyType, configuration, text, position, out, sink);
    }

    private static void parseTickText(int keyType, CairoConfiguration configuration, CharSequence text, int position, LongList out, StringSink sink)
            throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(keyType));
        IntervalUtils.parseTickExpr(driver, configuration, text, 0, text.length(), position, out, sink, driver.getTicks(), epochType(keyType));
    }

    // The type whose unit an epoch number over a key of keyType spells: DATE, in milliseconds, for a DATE key.
    private static int epochType(int keyType) {
        return keyType == ColumnType.DATE ? ColumnType.DATE : ColumnType.getTimestampType(keyType);
    }

    /**
     * The search a key of {@code keyType} makes of the same text, when a key of this search's precision holds every
     * value of that key exactly, as a set operation widens the column of a branch: this search at the key's precision,
     * otherwise its intervals rounded inward to it, so a value matches exactly when its widened value does, and the
     * text keeps the reading of the key it was parsed for, its epoch unit included. A date variable, whose intervals
     * follow the clock, converts to no other precision, see {@link #isConvertibleTo}.
     */
    public IntervalSearch atKeyType(int keyType) {
        final int keyTimestampType = ColumnType.getTimestampType(keyType);
        if (keyTimestampType == timestampType) {
            return this;
        }
        assert compiledExpr == null : "a date variable converts to no other precision";
        final TimestampDriver driver = ColumnType.getTimestampDriver(keyTimestampType);
        final LongList converted = new LongList(intervals.size());
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            final long lo = driver.ceilFrom(intervals.getQuick(i), timestampType);
            final long hi = driver.floorFrom(intervals.getQuick(i + 1), timestampType);
            if (lo <= hi) {
                converted.add(lo, hi);
            }
        }
        return new IntervalSearch(keyTimestampType, converted, null);
    }

    /**
     * The compiled tick expression of a text with a date variable, or null for static intervals. Evaluate it with
     * {@link CompiledTickExpression#evaluate(LongList, long)}, which keeps no state.
     */
    public @Nullable CompiledTickExpression getCompiledExpr() {
        return compiledExpr;
    }

    /**
     * The sorted [lo, hi] pairs of a text without date variables, at least one but for a list element, see
     * {@link #ofElement}, or null for a text with a date variable. Callers must not modify the list.
     */
    public @Nullable LongList getIntervals() {
        return intervals;
    }

    /**
     * Whether a key of {@code keyType} reads the text of this search as the key it was parsed for does, see
     * {@link #atKeyType}.
     */
    public boolean isConvertibleTo(int keyType) {
        return compiledExpr == null || ColumnType.getTimestampType(keyType) == timestampType;
    }

    /**
     * The precision of the intervals: the timestamp type of the key, TIMESTAMP for a DATE key, see
     * {@link ColumnType#getTimestampType}.
     */
    public int getTimestampType() {
        return timestampType;
    }
}
