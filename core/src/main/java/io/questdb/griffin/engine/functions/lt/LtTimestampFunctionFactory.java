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

package io.questdb.griffin.engine.functions.lt;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.ComparisonFunction;
import io.questdb.griffin.engine.functions.cast.CastDateToTimestampFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

public class LtTimestampFunctionFactory implements FunctionFactory {

    @Override
    public int getComparedTimestampIndex(int index) {
        return 1 - index;
    }

    /**
     * NULL is greater or less than, or equal to, NULL alone.
     */
    @Override
    public int getNegatedNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.negatedOrdering(argValues);
    }

    /**
     * No NULL is less or greater than another value.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.ordering(argValues);
    }

    @Override
    public String getSignature() {
        return "<(NN)";
    }

    /**
     * {@code ts < x} reads a finer {@code x} as the first value of {@code ts} not before it, {@code x < ts} as the last
     * value not after it.
     */
    @Override
    public TemporalReading getTemporalReading(int index) {
        return index == 1 ? TemporalReading.CEIL : TemporalReading.FLOOR;
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        Function left = args.getQuick(0);
        Function right = args.getQuick(1);
        final int timestampType = ColumnType.getHigherPrecisionTimestampType(
                ColumnType.getTimestampType(left.getType()),
                ColumnType.getTimestampType(right.getType())
        );
        assert ColumnType.isTimestamp(timestampType);
        left = CastDateToTimestampFunctionFactory.toNanosOperand(left, timestampType);
        right = CastDateToTimestampFunctionFactory.toNanosOperand(right, timestampType);
        final int leftType = ColumnType.getTimestampType(left.getType());
        final int rightType = ColumnType.getTimestampType(right.getType());
        if (leftType == rightType) {
            return new Func(left, right);
        } else if (leftType != timestampType) {
            return new LeftConvertFunc(left, right, ColumnType.getTimestampDriver(timestampType), leftType);
        } else {
            return new RightConvertFunc(left, right, ColumnType.getTimestampDriver(timestampType), rightType);
        }
    }

    private static class Func extends ComparisonFunction implements BinaryFunction {
        private final Function leftFunc;
        private final Function rightFunc;

        public Func(Function leftFunc, Function rightFunc) {
            this.leftFunc = leftFunc;
            this.rightFunc = rightFunc;
        }

        @Override
        public boolean getBool(Record rec) {
            return isComplemented ? !isMatch(rec) : isMatch(rec);
        }

        @Override
        public Function getLeft() {
            return leftFunc;
        }

        @Override
        public Function getRight() {
            return rightFunc;
        }

        @Override
        protected void toComparisonPlan(PlanSink sink) {
            sink.val(leftFunc);
            if (negated) {
                sink.val(">=");
            } else {
                sink.val('<');
            }
            sink.val(rightFunc);
        }

        private boolean isMatch(Record rec) {
            return Numbers.lessThan(
                    leftFunc.getTimestamp(rec),
                    rightFunc.getTimestamp(rec),
                    negated
            );
        }
    }

    private static class LeftConvertFunc extends ComparisonFunction implements BinaryFunction {
        private final Function leftFunc;
        private final Function rightFunc;
        protected TimestampDriver driver;
        protected int toTimestampType;

        public LeftConvertFunc(Function leftFunc, Function rightFunc, TimestampDriver driver, int toTimestampType) {
            this.leftFunc = leftFunc;
            this.rightFunc = rightFunc;
            this.driver = driver;
            this.toTimestampType = toTimestampType;
        }

        @Override
        public boolean getBool(Record rec) {
            return isComplemented ? !isMatch(rec) : isMatch(rec);
        }

        @Override
        public Function getLeft() {
            return leftFunc;
        }

        @Override
        public Function getRight() {
            return rightFunc;
        }

        @Override
        protected void toComparisonPlan(PlanSink sink) {
            sink.val(leftFunc);
            if (negated) {
                sink.val(">=");
            } else {
                sink.val('<');
            }
            sink.val(rightFunc);
        }

        private boolean isMatch(Record rec) {
            return Numbers.lessThan(
                    driver.from(leftFunc.getTimestamp(rec), toTimestampType),
                    rightFunc.getTimestamp(rec),
                    negated
            );
        }
    }

    private static class RightConvertFunc extends ComparisonFunction implements BinaryFunction {
        private final Function leftFunc;
        private final Function rightFunc;
        protected TimestampDriver driver;
        protected int toTimestampType;

        public RightConvertFunc(Function leftFunc, Function rightFunc, TimestampDriver driver, int toTimestampType) {
            this.leftFunc = leftFunc;
            this.rightFunc = rightFunc;
            this.driver = driver;
            this.toTimestampType = toTimestampType;
        }

        @Override
        public boolean getBool(Record rec) {
            return isComplemented ? !isMatch(rec) : isMatch(rec);
        }

        @Override
        public Function getLeft() {
            return leftFunc;
        }

        @Override
        public Function getRight() {
            return rightFunc;
        }

        @Override
        protected void toComparisonPlan(PlanSink sink) {
            sink.val(leftFunc);
            if (negated) {
                sink.val(">=");
            } else {
                sink.val('<');
            }
            sink.val(rightFunc);
        }

        private boolean isMatch(Record rec) {
            return Numbers.lessThan(
                    leftFunc.getTimestamp(rec),
                    driver.from(rightFunc.getTimestamp(rec), toTimestampType),
                    negated
            );
        }
    }
}
