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
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * The intervals an interval IN searches, {@code key IN '<interval>'}, or a text element of an IN list over timestamps
 * that spells intervals rather than a timestamp, parsed once from the constant text at the key's precision: the
 * intervals themselves, or the compiled tick expression of a text with a date variable, which yields them for each
 * "now". The binder parses the text, and the Java filter, the JIT, interval extraction and the parquet row-group
 * pushdown all read the result, so they search the same intervals. Every function and interval model built from the
 * binding shares the result and reads it without changing it.
 * <p>
 * Text over a key reads a bare number as an epoch, see {@link #isEpochAllowed}, in the key's unit: milliseconds for a
 * DATE key, as a DATE reads a number, and the key's precision for a TIMESTAMP one.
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
     * Whether interval text over a key of {@code keyType} may spell an epoch number: a string literal over a TIMESTAMP
     * key reads a bare number as an invalid interval, while folded text, text over a DATE key and text bound later read
     * one as an epoch.
     *
     * @param isStringLiteral whether the text is a string literal spelled in SQL as itself, see
     *                        {@link io.questdb.griffin.plan.logical.ConstantExpression#isStringLiteral()}
     */
    public static boolean isEpochAllowed(int keyType, boolean isStringLiteral) {
        return ColumnType.tagOf(keyType) != ColumnType.TIMESTAMP || !isStringLiteral;
    }

    /**
     * Parses the text of an interval IN over a key of {@code keyType}: NULL text searches NULL. Returns null when the
     * text holds no instant at the key's precision, e.g. '2024-01-06#workday', where the day filter drops the only day,
     * a Saturday: no row matches, NULL included.
     *
     * @param isStringLiteral whether the text is a string literal, see {@link #isEpochAllowed}
     * @throws SqlException at {@code position} for text that spells no interval
     */
    public static @Nullable IntervalSearch parse(
            int keyType,
            CairoConfiguration configuration,
            @Nullable CharSequence text,
            boolean isStringLiteral,
            int position
    ) throws SqlException {
        final int timestampType = ColumnType.getTimestampType(keyType);
        if (text != null && DateExpressionEvaluator.containsDateVariable(text, 0, text.length())) {
            final CompiledTickExpression compiledExpr = IntervalUtils.compileTickExpr(ColumnType.getTimestampDriver(timestampType),
                    configuration, text, 0, text.length(), position);
            return new IntervalSearch(timestampType, null, compiledExpr);
        }
        final LongList intervals = new LongList();
        parseIntervals(keyType, configuration, text, isStringLiteral, position, intervals, new StringSink());
        return intervals.size() > 0 ? new IntervalSearch(timestampType, intervals, null) : null;
    }

    /**
     * Parses a text element of an IN list over a key of {@code keyType} that spells intervals rather than a
     * timestamp; the element matches the union of the intervals, which may be none. Returns null when the text spells
     * no interval free of date variables.
     *
     * @param isStringLiteral whether the text is a string literal, see {@link #isEpochAllowed}
     */
    public static @Nullable IntervalSearch parseElement(int keyType, CairoConfiguration configuration, CharSequence text, boolean isStringLiteral) {
        if (DateExpressionEvaluator.containsDateVariable(text, 0, text.length())) {
            return null;
        }
        final LongList intervals = new LongList();
        try {
            parseIntervals(keyType, configuration, text, isStringLiteral, 0, intervals, new StringSink());
        } catch (SqlException e) {
            return null;
        }
        return new IntervalSearch(ColumnType.getTimestampType(keyType), intervals, null);
    }

    /**
     * Parses into {@code out}, as sorted [lo, hi] pairs at the precision of a key of {@code keyType}, the intervals
     * text over the key spells, by the epoch rule of {@link #isEpochAllowed} and in the key's unit: NULL text spells
     * the NULL point.
     *
     * @param isStringLiteral whether the text is a string literal, see {@link #isEpochAllowed}
     * @throws SqlException at {@code position} for text that spells no interval
     */
    public static void parseIntervals(
            int keyType,
            CairoConfiguration configuration,
            @Nullable CharSequence text,
            boolean isStringLiteral,
            int position,
            LongList out,
            StringSink sink
    ) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(keyType));
        if (text == null) {
            IntervalUtils.parseTickExprAndIntersect(driver, configuration, null, out, position, sink);
            return;
        }
        final boolean isEpochAllowed = isEpochAllowed(keyType, isStringLiteral);
        if (keyType != ColumnType.DATE || !isEpochAllowed) {
            IntervalUtils.parseTickExpr(driver, configuration, text, 0, text.length(), position, out, sink, isEpochAllowed);
            return;
        }
        // a DATE key reads a number that spells no date or interval as epoch milliseconds
        final int size = out.size();
        try {
            IntervalUtils.parseTickExpr(driver, configuration, text, 0, text.length(), position, out, sink, false);
        } catch (SqlException e) {
            final long millis;
            try {
                millis = Numbers.parseLong(text);
            } catch (NumericException ignore) {
                throw e;
            }
            final long timestamp = driver.fromDate(millis);
            out.setPos(size);
            out.add(timestamp, timestamp);
        }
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
     * {@link #parseElement}, or null for a text with a date variable. Callers must not modify the list.
     */
    public @Nullable LongList getIntervals() {
        return intervals;
    }

    /**
     * The precision of the intervals: the timestamp type of the key, TIMESTAMP for a DATE key, see
     * {@link ColumnType#getTimestampType}.
     */
    public int getTimestampType() {
        return timestampType;
    }
}
