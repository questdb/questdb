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


package io.questdb.griffin.engine.functions;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Chars;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.str.StringSink;

/**
 * Declared by a factory whose {@code newInstance} can build a {@link MonotonicTimestampFunction}: answers, from a
 * bound call alone, what the function it would build for the call's arguments answers. A constant argument is a
 * {@link ConstantExpression}; any other argument is not constant, as for the built function.
 */
public interface MonotonicTimestampFunctionFactory {

    /**
     * The factory of a bound call that declares this interface, null for any other expression.
     */
    static MonotonicTimestampFunctionFactory of(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.getOverload() != null
                && call.getOverload().getFactory() instanceof MonotonicTimestampFunctionFactory factory ? factory : null;
    }

    /**
     * Whether the factory of the call declares that the function built for it keeps the order of its timestamp
     * argument, see {@link #preservesTimestampOrder}; false when the declaration cannot read a constant argument, as
     * {@link #recordOrderFacts} records it.
     */
    static boolean declaresTimestampOrder(FunctionExpression call, ConstantArguments arguments) {
        final MonotonicTimestampFunctionFactory factory = of(call);
        try {
            return factory != null && factory.getTimestampArgumentIndex(call, arguments) >= 0 && factory.preservesTimestampOrder(call, arguments);
        } catch (SqlException | CairoException | ImplicitCastException e) {
            return false;
        }
    }

    /**
     * Whether the function built for the call adds a constant to its timestamp argument, see {@link #getTimestampShift};
     * false when the call converts that argument, keeps no order, or the declaration cannot read a constant argument.
     */
    static boolean isTimestampShift(FunctionExpression call, ConstantArguments arguments) {
        final MonotonicTimestampFunctionFactory factory = of(call);
        final int index = call.getOrderArgumentIndex();
        try {
            return factory != null && index >= 0 && call.argumentAt(index).getDataType() == call.getDataType()
                    && factory.getTimestampShift(call, arguments) != Numbers.LONG_NULL;
        } catch (SqlException | CairoException | ImplicitCastException | ArithmeticException e) {
            return false;
        }
    }

    /**
     * Maps the range through the call as its factory declares, see {@link #mapTimestampRange}; false when the call has
     * no such factory or the declaration cannot read a constant argument.
     */
    static boolean mapsTimestampRange(FunctionExpression call, ConstantArguments arguments, Interval range) {
        final MonotonicTimestampFunctionFactory factory = of(call);
        try {
            return factory != null && factory.mapTimestampRange(call, arguments, range);
        } catch (SqlException | CairoException | ImplicitCastException | ArithmeticException e) {
            return false;
        }
    }

    /**
     * Whether the order facts recorded on the call, see {@link #recordOrderFacts}, are the ones its factory declares
     * for its arguments now.
     */
    static boolean isOrderFactsRecorded(FunctionExpression call, ConstantArguments arguments) {
        final int facts = declaredOrderFacts(call, arguments);
        return call.getTimestampArgumentIndex() == timestampIndex(facts) && call.isOrderIdentity() == isIdentity(facts)
                && call.getOrderArgumentIndex() == orderIndex(facts);
    }

    /**
     * Records on the call what its factory declares of its order over the arguments it has, see
     * {@link FunctionExpression#setOrderFacts}: the argument the built function reads its timestamp from, see
     * {@link #getTimestampArgumentIndex}, that argument again when the built function keeps its order, see
     * {@link #preservesTimestampOrder}, or is it, see {@link #isIdentity}, and whether it is. Every construction of a
     * call description records them, so {@link io.questdb.griffin.FunctionInstantiator} finds them as the factory
     * declares them. A declaration that cannot read a constant argument, such as a CHAR that spells no number, records
     * none: the construction or the evaluation of the call reports the error where the call is.
     */
    static FunctionExpression recordOrderFacts(FunctionExpression call, ConstantArguments arguments) {
        final int facts = declaredOrderFacts(call, arguments);
        call.setOrderFacts(timestampIndex(facts), orderIndex(facts), isIdentity(facts));
        return call;
    }

    /**
     * The order facts the factory of the call declares: the timestamp argument index plus one, shifted past a bit for
     * whether the built function keeps the order of that argument and a bit for whether it is that argument; zero for
     * none.
     */
    private static int declaredOrderFacts(FunctionExpression call, ConstantArguments arguments) {
        final MonotonicTimestampFunctionFactory factory = of(call);
        if (factory == null) {
            return 0;
        }
        try {
            final int timestampIndex = factory.getTimestampArgumentIndex(call, arguments);
            if (timestampIndex < 0) {
                return 0;
            }
            final boolean isIdentity = factory.isIdentity(call, arguments);
            final boolean isOrdered = isIdentity || factory.preservesTimestampOrder(call, arguments);
            return (timestampIndex + 1) << 2 | (isOrdered ? 2 : 0) | (isIdentity ? 1 : 0);
        } catch (SqlException | CairoException | ImplicitCastException e) {
            return 0;
        }
    }

    private static boolean isIdentity(int facts) {
        return (facts & 1) != 0;
    }

    private static int orderIndex(int facts) {
        return (facts & 2) != 0 ? timestampIndex(facts) : -1;
    }

    private static int timestampIndex(int facts) {
        return (facts >> 2) - 1;
    }

    /**
     * The index of the argument the built function reads its timestamp from, or -1 when the built function is not
     * a {@link MonotonicTimestampFunction}.
     */
    int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) throws SqlException;

    /**
     * The constant the built function adds to its timestamp argument; {@link Numbers#LONG_NULL} for a function that
     * does not add the same amount to every timestamp. Called only for a call whose order the factory declares.
     */
    default long getTimestampShift(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        return Numbers.LONG_NULL;
    }

    /**
     * The {@link MonotonicTimestampFunction#invertTimestampInterval} of the built function.
     *
     * @param isTimestampArgMonotonic whether the built function's timestamp argument is itself monotonic
     */
    int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException;

    /**
     * The {@link MonotonicTimestampFunction#preservesTimestampOrder} of the built function: whether its values never
     * decrease as its timestamp argument grows, nor overflow, while every other argument stays the same. Only a call
     * whose timestamp argument index is non-negative may preserve the order.
     */
    default boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        return false;
    }

    /**
     * Maps {@code range}, bounds of the values other than NULL that the call's timestamp argument takes, to bounds of
     * the values other than NULL the built function returns over them, and returns whether the built function keeps
     * the order of that argument over the range, see {@link #preservesTimestampOrder}: no value in the range makes it
     * decrease or overflow. Called only for a call whose order the factory declares. The built function returns NULL
     * for a NULL argument, the smallest value, so NULL keeps its place. The default shifts the range by the constant
     * that a function which converts nothing adds, see {@link #getTimestampShift}. For any other, it takes the declaration of
     * {@link #preservesTimestampOrder}, which holds for the values a table stores as its designated timestamp, zero to
     * {@link TimestampDriver#getMaxDesignatedTimestamp}, and bounds the result by nothing.
     */
    default boolean mapTimestampRange(FunctionExpression call, ConstantArguments arguments, Interval range) throws SqlException {
        final int argumentType = call.argumentAt(call.getOrderArgumentIndex()).getDataType();
        final long shift = argumentType == call.getDataType() ? getTimestampShift(call, arguments) : Numbers.LONG_NULL;
        if (shift != Numbers.LONG_NULL) {
            return mapShiftRange(range, shift);
        }
        if (!ColumnType.isTimestamp(argumentType) || range.getLo() < 0
                || range.getHi() > ColumnType.getTimestampDriver(argumentType).getMaxDesignatedTimestamp()) {
            return false;
        }
        range.of(Numbers.LONG_NULL + 1, Long.MAX_VALUE);
        return true;
    }

    /**
     * Maps {@code range} through a floor, see {@link #mapTimestampRange}: a floor never exceeds its argument, and
     * returns NULL where its value would fall below the smallest timestamp, so its values start at {@code lo}, the
     * floor of the smallest argument other than NULL when the caller knows it, else the smallest timestamp.
     */
    static void mapFloorRange(Interval range, long lo) {
        range.of(lo == Numbers.LONG_NULL || lo > range.getLo() ? Numbers.LONG_NULL + 1 : lo, range.getHi());
    }

    /**
     * A bound below the start of every bucket of {@code stride} {@code unit}s that holds a timestamp of at least
     * {@code lo}, whatever origin, offset and time zone align the buckets: a bucket starts less than its length before
     * the timestamps it holds, plus the change of the zone's UTC offset within the bucket, less than two days.
     */
    static long bucketLowerBound(TimestampDriver driver, long lo, long stride, char unit) {
        return TimeZoneRules.subClamped(lo, Numbers.saturatedAddNonNegative(driver.fromDays(2), driver.maxSamplerBucket(stride, unit)));
    }

    /**
     * Maps {@code range} through a floor into buckets of {@code stride} {@code unit}s on the grid of {@code origin},
     * {@link Numbers#LONG_NULL} for the calendar grid, see {@link #mapTimestampRange}. An explicit origin can raise
     * every input below it, even above the table's timestamp limit. A later shift must account for that value when
     * proving order across a UNION.
     */
    static void mapFloorWithOriginRange(Interval range, long origin, TimestampDriver driver, long stride, char unit) {
        range.of(bucketLowerBound(driver, range.getLo(), stride, unit), Math.max(range.getHi(), origin));
    }

    /**
     * Maps {@code range} through a call that adds {@code shift} to its argument, see {@link #mapTimestampRange}: false
     * when a value in the range would pass a bound of a LONG.
     */
    private static boolean mapShiftRange(Interval range, long shift) {
        final long lo = Math.addExact(range.getLo(), shift);
        final long hi = Math.addExact(range.getHi(), shift);
        if (lo == Numbers.LONG_NULL) {
            return false;
        }
        range.of(lo, hi);
        return true;
    }

    /**
     * Whether the built function is its timestamp argument itself rather than a function over it.
     */
    default boolean isIdentity(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        return false;
    }

    /**
     * Reads a constant argument through the constant function the generator builds for it, so the read converts the
     * value as the built function does. The binder folds every constant argument to a {@link ConstantExpression}.
     */
    final class ConstantArguments {
        private static final int MAX_CACHED_CONSTANTS = 64;
        private final ObjList<Function> functions = new ObjList<>();
        private final ObjectPool<ConstantExpression> values = new ObjectPool<>(ConstantExpression.FACTORY, 4);
        private final StringSink zone = new StringSink();
        private TimeZoneRules zoneRules;
        private int zoneTimestampType = ColumnType.UNDEFINED;

        /**
         * The constant function of the argument, kept for later reads of the same value.
         */
        public Function constant(BoundExpression argument) {
            if (!(argument instanceof ConstantExpression constant)) {
                throw new IllegalStateException("constant argument expected");
            }
            for (int i = 0, n = functions.size(); i < n; i++) {
                if (values.peekQuick(i).isSameValue(constant)) {
                    return functions.getQuick(i);
                }
            }
            if (functions.size() == MAX_CACHED_CONSTANTS) {
                values.clear();
                functions.clear();
            }
            final Function function = FunctionInstantiator.constantFunction(constant);
            values.next().of(constant, null);
            functions.add(function);
            return function;
        }

        /**
         * The {@link TimestampDriver#getTimezoneRules} of the zone, kept for the next read of the same zone.
         */
        public TimeZoneRules getTimezoneRules(TimestampDriver driver, CharSequence timezone) {
            if (zoneTimestampType != driver.getTimestampType() || !Chars.equals(zone, timezone)) {
                zoneRules = driver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, timezone);
                zoneTimestampType = driver.getTimestampType();
                zone.clear();
                zone.put(timezone);
            }
            return zoneRules;
        }
    }
}
