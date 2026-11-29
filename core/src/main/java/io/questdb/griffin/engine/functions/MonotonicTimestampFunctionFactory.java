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
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Chars;
import io.questdb.std.Interval;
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
     * The type the function built for {@code call} receives its argument {@code index} as, which the bound argument
     * does not record for runtime-constant text, by the decision the resolver wraps the text by, see
     * {@link FunctionResolver#receivedArgumentType}.
     */
    static int timestampArgumentType(FunctionExpression call, int index) {
        final BoundExpression argument = call.argumentAt(index);
        final int compared = call.getOverload().getFactory().getComparedTimestampIndex(index);
        final int comparedType = compared >= 0 && compared < call.getArgumentCount() ? call.argumentAt(compared).getDataType() : ColumnType.UNDEFINED;
        return FunctionResolver.receivedArgumentType(call.getOverload(), index, argument.getDataType(),
                (argument.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0, comparedType);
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
