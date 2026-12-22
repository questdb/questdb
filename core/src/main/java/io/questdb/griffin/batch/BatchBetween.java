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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.BetweenTimestampCursorFunctionFactory.CursorBound;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

final class BatchBetween {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression left = call.argumentAt(0);
        final int leftType = left.getDataType();
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getImplicitTimestampType(leftType));
        final FixedWidthKernel value = owner.timestamp(left, input);
        final Endpoint lo = endpoint(call, 1, input, owner, driver, leftType);
        final Endpoint hi = endpoint(call, 2, input, owner, driver, leftType);
        final FixedWidthKernel result = row -> {
            final long ts = value.get(row);
            if (ts == Numbers.LONG_NULL) {
                return 0;
            }
            final long a = lo.ceil(row);
            if (a == Numbers.LONG_NULL) {
                return 0;
            }
            final long b = hi.ceil(row);
            return b != Numbers.LONG_NULL && Math.min(a, b) <= ts && ts <= Math.max(lo.floor(), hi.floor()) ? 1 : 0;
        };
        return lo.isFallible() || hi.isFallible() ? owner.fallible(result) : result;
    }

    private static Endpoint endpoint(FunctionExpression call, int index, OutputSchema input, BatchExpressionCompiler owner,
                                     TimestampDriver driver, int leftType) throws SqlException {
        final BoundExpression e = call.argumentAt(index);
        if (e.getDataType() == ColumnType.CURSOR) {
            return new CursorEndpoint(e, owner, driver);
        }
        if (BatchPrimitiveComparison.hasTemporalCeil(e)) {
            final int target = ColumnType.getImplicitTimestampType(leftType);
            final BatchPrimitiveComparison.TemporalSide side = BatchPrimitiveComparison.temporalSide(e, target, driver, input, owner);
            return new Endpoint() {
                private long currentFloor;

                @Override
                public long ceil(int row) {
                    currentFloor = side.floor(row);
                    return side.ceil();
                }

                @Override
                public long floor() {
                    return currentFloor;
                }

                @Override
                public boolean isFallible() {
                    return side.isFallible();
                }
            };
        }
        final boolean isFixed = (e.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0 && owner.isRowIndependent(e);
        if (ColumnType.isVarcharOrString(e.getDataType()) && ColumnType.isTimestamp(leftType) && isFixed) {
            return BatchPrimitiveComparison.Bounds.of(call, index, driver, owner);
        }
        final FixedWidthKernel source = owner.timestamp(e, input);
        final FixedWidthKernel value = isFixed && (e.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0 && !source.isConstant() ? owner.cache(source) : source;
        final int precision = ColumnType.getTimestampType(e.getDataType());
        return new Endpoint() {
            private long current;

            @Override
            public long ceil(int row) {
                current = value.get(row);
                return driver.ceilFrom(current, precision);
            }

            @Override
            public long floor() {
                return driver.floorFrom(current, precision);
            }
        };
    }

    interface Endpoint {
        long ceil(int row);

        long floor();

        default boolean isFallible() {
            return false;
        }
    }

    private static final class CursorEndpoint extends BatchScalarCursor implements Endpoint {
        private final CursorBound bound = new CursorBound();
        private final TimestampDriver driver;
        // the endpoint that holds the sub-query's value: this one, or the first driver's, which it shares
        private CursorEndpoint value;

        CursorEndpoint(BoundExpression right, BatchExpressionCompiler owner, TimestampDriver driver) {
            super(right, owner);
            this.driver = driver;
        }

        @Override
        public long ceil(int row) {
            ensureLoaded();
            return value.bound.getCeil();
        }

        @Override
        public long floor() {
            return value.bound.getFloor();
        }

        @Override
        protected void configure() {
            value = (CursorEndpoint) source();
        }

        @Override
        protected void read(@Nullable Record record) throws SqlException {
            bound.readValue(record, rightType, driver, position);
        }
    }
}
