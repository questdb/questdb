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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.IntervalFunction;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;


public class IntervalFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args.getQuick(0) instanceof ConstantExpression loConst && args.getQuick(1) instanceof ConstantExpression hiConst) {
            final int leftTimestampType = ColumnType.getTimestampType(loConst.getDataType());
            final int rightTimestampType = ColumnType.getTimestampType(hiConst.getDataType());
            final int timestampType = ColumnType.getImplicitTimestampType(loConst.getDataType(), hiConst.getDataType());
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final int intervalType = IntervalUtils.getIntervalType(timestampType);
            final long lo = toTimestamp(loConst, driver, leftTimestampType);
            final long hi = toTimestamp(hiConst, driver, rightTimestampType);
            if (lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
                return bindContext.nullConstant(intervalType, position);
            }
            if (lo > hi) {
                throw SqlException.position(position).put("invalid interval boundaries");
            }
            return bindContext.nextConstant().ofInterval(lo, hi, intervalType, position);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return IntervalUtils.getIntervalType(ColumnType.getImplicitTimestampType(argTypes.getQuick(0), argTypes.getQuick(1)));
    }

    @Override
    public Constness getConstness() {
        return Constness.ARGUMENTS;
    }

    @Override
    public String getSignature() {
        return "interval(NN)";
    }

    /**
     * The interval fails when its lower bound is above its upper bound, which binding and init check for constants.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return !args.getQuick(0).isConstantOrRuntimeConstant() || !args.getQuick(1).isConstantOrRuntimeConstant();
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function loFunc = args.getQuick(0);
        final Function hiFunc = args.getQuick(1);
        int leftTimestampType = ColumnType.getTimestampType(loFunc.getType());
        int rightTimestampType = ColumnType.getTimestampType(hiFunc.getType());
        int timestampType = ColumnType.getImplicitTimestampType(loFunc.getType(), hiFunc.getType());
        TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        int intervalType = IntervalUtils.getIntervalType(timestampType);
        if (loFunc.isConstant() && hiFunc.isConstant()) {
            long lo = driver.from(loFunc.getTimestamp(null), leftTimestampType);
            long hi = driver.from(hiFunc.getTimestamp(null), rightTimestampType);
            if (lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
                final Function result = driver.getIntervalConstantNull();
                Misc.freeObjList(args);
                return result;
            }
            if (lo > hi) {
                throw SqlException.position(position).put("invalid interval boundaries");
            }
            final Function result = IntervalConstant.newInstance(lo, hi, intervalType);
            Misc.freeObjList(args);
            return result;
        }
        if ((loFunc.isConstant() || loFunc.isRuntimeConstant())
                && (hiFunc.isConstant() || hiFunc.isRuntimeConstant())) {
            return new RuntimeConstFunc(position, loFunc, hiFunc, intervalType, driver, leftTimestampType, rightTimestampType);
        }
        if (leftTimestampType == rightTimestampType) {
            return new Func(loFunc, hiFunc, intervalType);
        } else if (leftTimestampType != timestampType) {
            return new LeftConvert(loFunc, hiFunc, intervalType, driver, leftTimestampType);
        } else {
            return new RightConvert(loFunc, hiFunc, intervalType, driver, rightTimestampType);
        }
    }

    private static long toTimestamp(ConstantExpression constant, TimestampDriver driver, int timestampType) {
        if (constant.isNull()) {
            return Numbers.LONG_NULL;
        }
        final long value = constant.getLongValue();
        return ColumnType.tagOf(constant.getDataType()) == ColumnType.DATE
                ? driver.fromDate(value)
                : driver.from(value, timestampType);
    }

    private static class Func extends IntervalFunction implements BinaryFunction, FunctionExtension {
        protected final Function hiFunc;
        protected final Interval interval = new Interval();
        protected final Function loFunc;

        public Func(Function loFunc, Function hiFunc, int timestampType) {
            super(timestampType);
            this.loFunc = loFunc;
            this.hiFunc = hiFunc;
        }

        @Override
        public FunctionExtension extendedOps() {
            return this;
        }

        @Override
        public int getArrayLength() {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull Interval getInterval(Record rec) {
            long l = loFunc.getTimestamp(rec);
            long r = hiFunc.getTimestamp(rec);
            if (l == Numbers.LONG_NULL || r == Numbers.LONG_NULL) {
                return Interval.NULL;
            }
            if (l > r) {
                throw CairoException.nonCritical().put("invalid interval boundaries");
            }
            return interval.of(l, r);
        }

        @Override
        public Function getLeft() {
            return loFunc;
        }

        @Override
        public String getName() {
            return "interval";
        }

        @Override
        public Record getRecord(Record rec) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Function getRight() {
            return hiFunc;
        }

        @Override
        public CharSequence getStrA(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getStrB(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getStrLen(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }
    }

    private static class LeftConvert extends Func {
        private final int leftFunctionType;
        private final TimestampDriver timestampDriver;

        public LeftConvert(Function loFunc, Function hiFunc, int timestampType, TimestampDriver timestampDriver, int leftFunctionType) {
            super(loFunc, hiFunc, timestampType);
            this.timestampDriver = timestampDriver;
            this.leftFunctionType = leftFunctionType;
        }

        @Override
        public @NotNull Interval getInterval(Record rec) {
            long l = timestampDriver.from(loFunc.getTimestamp(rec), leftFunctionType);
            long r = hiFunc.getTimestamp(rec);
            if (l == Numbers.LONG_NULL || r == Numbers.LONG_NULL) {
                return Interval.NULL;
            }
            if (l > r) {
                throw CairoException.nonCritical().put("invalid interval boundaries");
            }
            return interval.of(l, r);
        }
    }

    private static class RightConvert extends Func {
        private final int rightFunctionType;
        private final TimestampDriver timestampDriver;

        public RightConvert(Function loFunc, Function hiFunc, int timestampType, TimestampDriver timestampDriver, int rightFunctionType) {
            super(loFunc, hiFunc, timestampType);
            this.timestampDriver = timestampDriver;
            this.rightFunctionType = rightFunctionType;
        }

        @Override
        public @NotNull Interval getInterval(Record rec) {
            long l = loFunc.getTimestamp(rec);
            long r = timestampDriver.from(hiFunc.getTimestamp(rec), rightFunctionType);
            if (l == Numbers.LONG_NULL || r == Numbers.LONG_NULL) {
                return Interval.NULL;
            }
            if (l > r) {
                throw CairoException.nonCritical().put("invalid interval boundaries");
            }
            return interval.of(l, r);
        }
    }

    private static class RuntimeConstFunc extends IntervalFunction implements BinaryFunction, FunctionExtension {
        private final Function hiFunc;
        private final Interval interval = new Interval();
        private final int leftFunctionType;
        private final Function loFunc;
        private final int position;
        private final int rightFunctionType;
        private final TimestampDriver timestampDriver;

        public RuntimeConstFunc(
                int position,
                Function loFunc,
                Function hiFunc,
                int intervalType,
                TimestampDriver timestampDriver,
                int leftFunctionType,
                int rightFunctionType
        ) {
            super(intervalType);
            this.position = position;
            this.loFunc = loFunc;
            this.hiFunc = hiFunc;
            this.timestampDriver = timestampDriver;
            this.leftFunctionType = leftFunctionType;
            this.rightFunctionType = rightFunctionType;
        }

        @Override
        public FunctionExtension extendedOps() {
            return this;
        }

        @Override
        public int getArrayLength() {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull Interval getInterval(Record rec) {
            return interval;
        }

        @Override
        public Function getLeft() {
            return loFunc;
        }

        @Override
        public String getName() {
            return "interval";
        }

        @Override
        public Record getRecord(Record rec) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Function getRight() {
            return hiFunc;
        }

        @Override
        public CharSequence getStrA(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getStrB(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getStrLen(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            long lo = timestampDriver.from(loFunc.getTimestamp(null), leftFunctionType);
            long hi = timestampDriver.from(hiFunc.getTimestamp(null), rightFunctionType);
            if (lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
                interval.of(Interval.NULL.getLo(), Interval.NULL.getHi());
            } else if (lo > hi) {
                throw SqlException.position(position).put("invalid interval boundaries");
            } else {
                interval.of(lo, hi);
            }
        }

        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }
    }
}
