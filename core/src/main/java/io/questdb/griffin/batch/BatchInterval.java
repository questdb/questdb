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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.date.AbstractDayIntervalWithTimezoneFunction;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;

import java.util.function.IntFunction;

final class BatchInterval implements IntervalKernel {
    private final Interval value = new Interval();
    private Interval fixed;
    private IntFunction<Interval> read;
    // the interval type of today(), tomorrow() and yesterday() follows the context the expression opens in
    private int type;

    private BatchInterval(int type) {
        this.type = type;
    }

    static BatchInterval compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchInterval result = new BatchInterval(call.getDataType());
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == ScalarLowering.Operation.INT_INTERVAL) {
            final FixedWidthKernel lo = owner.argument(call.argumentAt(0), ColumnType.INT, input);
            final FixedWidthKernel hi = call.getArgumentCount() == 1 ? null : owner.argument(call.argumentAt(1), ColumnType.INT, input);
            result.read = row -> result.value.of(Numbers.intToLong((int) lo.get(row)), hi == null ? Long.MAX_VALUE : Numbers.intToLong((int) hi.get(row)));
        } else if (operation == ScalarLowering.Operation.INTERVAL) {
            final var left = call.argumentAt(0);
            final var right = call.argumentAt(1);
            final FixedWidthKernel lo = owner.timestamp(left, input);
            final FixedWidthKernel hi = owner.timestamp(right, input);
            final int loType = ColumnType.getTimestampType(left.getDataType());
            final int hiType = ColumnType.getTimestampType(right.getDataType());
            final TimestampDriver driver = IntervalUtils.getTimestampDriverByIntervalType(call.getDataType());
            if (isFixed(left) && isFixed(right)) {
                final int pos = call.getPosition();
                owner.onOpen((source, context) -> {
                    final long l = driver.from(lo.get(0), loType);
                    final long h = driver.from(hi.get(0), hiType);
                    if (l != Numbers.LONG_NULL && h != Numbers.LONG_NULL && l > h) {
                        throw SqlException.$(pos, "invalid interval boundaries");
                    }
                    result.fixed = set(result.value, l, h);
                });
                result.read = row -> result.fixed;
            } else {
                result.read = row -> set(result.value, driver.from(lo.get(row), loType), driver.from(hi.get(row), hiType));
            }
        } else {
            final int shift = switch (operation) {
                case TODAY -> 0;
                case TOMORROW -> 1;
                case YESTERDAY -> -1;
                default -> throw new AssertionError(operation);
            };
            final TextKernel zone = call.getArgumentCount() == 0 ? null : owner.text(call.argumentAt(0), input);
            final boolean constant = zone == null || isFixed(call.argumentAt(0));
            owner.onOpen((source, context) -> {
                result.type = context.getIntervalFunctionType();
                final TimestampDriver driver = IntervalUtils.getTimestampDriverByIntervalType(result.type);
                final long now = context.getNow(driver.getTimestampType());
                if (constant) {
                    final Interval day = AbstractDayIntervalWithTimezoneFunction.calculateInterval(driver, now, shift, zone == null ? null : zone.string(0, false), result.value);
                    result.read = row -> day;
                } else {
                    result.read = row -> AbstractDayIntervalWithTimezoneFunction.calculateInterval(driver, now, shift, zone.string(row, false), result.value);
                }
            });
        }
        return result;
    }

    @Override
    public Interval interval(int row) {
        return read.apply(row);
    }

    /** The interval type of the values, which a function of the expression reports. */
    int type() {
        return type;
    }

    static boolean isFixed(BoundExpression expr) {
        return (expr.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
    }

    private static Interval set(Interval value, long lo, long hi) {
        if (lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
            return Interval.NULL;
        }
        if (lo > hi) {
            throw CairoException.nonCritical().put("invalid interval boundaries");
        }
        return value.of(lo, hi);
    }
}
