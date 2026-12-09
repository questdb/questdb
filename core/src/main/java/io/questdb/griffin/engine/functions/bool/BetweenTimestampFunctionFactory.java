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

package io.questdb.griffin.engine.functions.bool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.cast.CastDateToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class BetweenTimestampFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (args.getQuick(1) instanceof ConstantExpression fromExpr && args.getQuick(2) instanceof ConstantExpression toExpr
                && (fromExpr.isNull() || toExpr.isNull())) {
            return bindContext.nextConstant().ofBoolean(false, position);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    /**
     * Both bounds compare with the operand, the first argument.
     */
    @Override
    public int getComparedTimestampIndex(int index) {
        return index == 0 ? -1 : 0;
    }

    @Override
    public String getSignature() {
        return "between(NNN)";
    }

    /**
     * Both bounds read as bounds BETWEEN takes in either order.
     */
    @Override
    public TemporalReading getTemporalReading(int index) {
        return TemporalReading.SYMMETRIC;
    }

    @Override
    public boolean isConstructionDeferrable(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration) {
        final Function fromFn = args.getQuick(1);
        final Function toFn = args.getQuick(2);
        return !fromFn.isConstant() || !toFn.isConstant()
                || fromFn.getTimestamp(null) != Numbers.LONG_NULL && toFn.getTimestamp(null) != Numbers.LONG_NULL;
    }


    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        Function arg = args.getQuick(0);
        Function fromFn = args.getQuick(1);
        Function toFn = args.getQuick(2);
        final int argType = ColumnType.getTimestampType(arg.getType());
        if (!ColumnType.isTimestamp(argType)) {
            if (fromFn.isConstant() && toFn.isConstant()) {
                long fromFnTimestamp = fromFn.getTimestamp(null);
                long toFnTimestamp = toFn.getTimestamp(null);
                if (fromFnTimestamp == Numbers.LONG_NULL || toFnTimestamp == Numbers.LONG_NULL) {
                    CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
                    return BooleanConstant.FALSE;
                }
                Misc.free(fromFn);
                Misc.free(toFn);
                return new ConstFunc(arg, Math.min(fromFnTimestamp, toFnTimestamp), Math.max(fromFnTimestamp, toFnTimestamp));
            }
            return new VarBetweenFunction(arg, fromFn, toFn);
        }

        fromFn = CastDateToTimestampFunctionFactory.toNanosOperand(fromFn, argType);
        toFn = CastDateToTimestampFunctionFactory.toNanosOperand(toFn, argType);
        final int fromType = ColumnType.getTimestampType(fromFn.getType());
        final int toType = ColumnType.getTimestampType(toFn.getType());
        final TimestampDriver driver = ColumnType.getTimestampDriver(argType);

        if (fromFn.isConstant() && toFn.isConstant()) {
            final long fromTimestamp = fromFn.getTimestamp(null);
            final long toTimestamp = toFn.getTimestamp(null);
            if (fromTimestamp == Numbers.LONG_NULL || toTimestamp == Numbers.LONG_NULL) {
                CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
                return BooleanConstant.FALSE;
            }
            final long lo = Math.min(driver.ceilOf(fromFn, fromTimestamp, fromType), driver.ceilOf(toFn, toTimestamp, toType));
            final long hi = Math.max(driver.floorFrom(fromTimestamp, fromType), driver.floorFrom(toTimestamp, toType));
            Misc.free(fromFn);
            Misc.free(toFn);
            return new ConstFunc(arg, lo, hi);
        }
        // a bound read on every row reads its ceiling only when it has one, see Function.hasCeil
        if (isRowCeil(fromFn) || isRowCeil(toFn)) {
            return new RowCeilBoundFunction(arg, fromFn, toFn, driver, fromType, toType);
        }
        if (isFixed(fromFn) || isFixed(toFn)) {
            return new FixedBoundFunction(arg, fromFn, toFn, driver, fromType, toType);
        }
        if (fromType == argType && toType == argType) {
            return new VarBetweenFunction(arg, fromFn, toFn);
        }
        return new ConvertFunction(arg, fromFn, toFn, driver, fromType, toType);
    }

    // a bound the function reads once per cursor
    private static boolean isFixed(Function bound) {
        return bound.isConstant() || bound.isRuntimeConstant();
    }

    // a bound the function reads on every row together with its ceiling
    private static boolean isRowCeil(Function bound) {
        return !isFixed(bound) && bound.hasCeil();
    }

    private static class ConstFunc extends BooleanFunction implements UnaryFunction {
        private final long from;
        private final Function left;
        private final long to;

        public ConstFunc(Function left, long from, long to) {
            this.left = left;
            this.from = from;
            this.to = to;
        }

        @Override
        public Function getArg() {
            return left;
        }

        @Override
        public boolean getBool(Record rec) {
            long timestamp = left.getTimestamp(rec);
            if (timestamp == Numbers.LONG_NULL) return false;

            return from <= timestamp && timestamp <= to;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(left).val(" between ").val(from).val(" and ").val(to);
        }
    }

    /**
     * Compares with bounds it reads on every row at the argument's precision, of which at least one is of a finer
     * precision and none has a ceiling, see {@link Function#hasCeil}: it rounds each inward.
     */
    private static class ConvertFunction extends VarBetweenFunction {
        protected final TimestampDriver driver;
        protected final int fromType;
        protected final int toType;

        public ConvertFunction(Function left, Function from, Function to, TimestampDriver driver, int fromType, int toType) {
            super(left, from, to);
            this.driver = driver;
            this.fromType = fromType;
            this.toType = toType;
        }

        @Override
        public boolean getBool(Record rec) {
            final long value = arg.getTimestamp(rec);
            if (value == Numbers.LONG_NULL) {
                return false;
            }
            final long fromTs = from.getTimestamp(rec);
            if (fromTs == Numbers.LONG_NULL) {
                return false;
            }
            final long toTs = to.getTimestamp(rec);
            if (toTs == Numbers.LONG_NULL) {
                return false;
            }
            return Math.min(driver.ceilFrom(fromTs, fromType), driver.ceilFrom(toTs, toType)) <= value
                    && value <= Math.max(driver.floorFrom(fromTs, fromType), driver.floorFrom(toTs, toType));
        }
    }

    /**
     * Compares with bounds of which at least one is constant or runtime constant, which it reads once per cursor, from
     * its ceiling to its value, see {@link TimestampDriver#ceilOf}, so that runtime-constant text reads as a bound
     * BETWEEN takes in either order, and the other on every row as {@link ConvertFunction} reads it.
     */
    private static class FixedBoundFunction extends ConvertFunction {
        protected final boolean isFromFixed;
        protected final boolean isToFixed;
        protected long fromCeil;
        protected long fromFloor;
        protected long toCeil;
        protected long toFloor;

        public FixedBoundFunction(Function left, Function from, Function to, TimestampDriver driver, int fromType, int toType) {
            super(left, from, to, driver, fromType, toType);
            this.isFromFixed = isFixed(from);
            this.isToFixed = isFixed(to);
        }

        @Override
        public boolean getBool(Record rec) {
            final long value = arg.getTimestamp(rec);
            if (value == Numbers.LONG_NULL) {
                return false;
            }
            long lo = fromCeil;
            long hi = fromFloor;
            if (!isFromFixed) {
                final long fromTs = from.getTimestamp(rec);
                lo = driver.ceilFrom(fromTs, fromType);
                hi = driver.floorFrom(fromTs, fromType);
            }
            long toLo = toCeil;
            long toHi = toFloor;
            if (!isToFixed) {
                final long toTs = to.getTimestamp(rec);
                toLo = driver.ceilFrom(toTs, toType);
                toHi = driver.floorFrom(toTs, toType);
            }
            if (lo == Numbers.LONG_NULL || toLo == Numbers.LONG_NULL) {
                return false;
            }
            return Math.min(lo, toLo) <= value && value <= Math.max(hi, toHi);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            if (isFromFixed) {
                final long fromTs = from.getTimestamp(null);
                fromCeil = driver.ceilOf(from, fromTs, fromType);
                fromFloor = driver.floorFrom(fromTs, fromType);
            }
            if (isToFixed) {
                final long toTs = to.getTimestamp(null);
                toCeil = driver.ceilOf(to, toTs, toType);
                toFloor = driver.floorFrom(toTs, toType);
            }
        }
    }

    /**
     * {@link FixedBoundFunction} over a bound it reads on every row that has a ceiling: text a column holds, which reads
     * from its ceiling to its value as a bound BETWEEN takes in either order. Any bound may be fixed.
     */
    private static class RowCeilBoundFunction extends FixedBoundFunction {
        private final boolean isFromCeil;
        private final boolean isToCeil;

        public RowCeilBoundFunction(Function left, Function from, Function to, TimestampDriver driver, int fromType, int toType) {
            super(left, from, to, driver, fromType, toType);
            this.isFromCeil = from.hasCeil();
            this.isToCeil = to.hasCeil();
        }

        @Override
        public boolean getBool(Record rec) {
            final long value = arg.getTimestamp(rec);
            if (value == Numbers.LONG_NULL) {
                return false;
            }
            long lo = fromCeil;
            long hi = fromFloor;
            if (!isFromFixed) {
                final long fromTs = from.getTimestamp(rec);
                lo = isFromCeil ? driver.ceilOf(from, fromTs, fromType) : driver.ceilFrom(fromTs, fromType);
                hi = driver.floorFrom(fromTs, fromType);
            }
            long toLo = toCeil;
            long toHi = toFloor;
            if (!isToFixed) {
                final long toTs = to.getTimestamp(rec);
                toLo = isToCeil ? driver.ceilOf(to, toTs, toType) : driver.ceilFrom(toTs, toType);
                toHi = driver.floorFrom(toTs, toType);
            }
            if (lo == Numbers.LONG_NULL || toLo == Numbers.LONG_NULL) {
                return false;
            }
            return Math.min(lo, toLo) <= value && value <= Math.max(hi, toHi);
        }
    }

    /**
     * Compares with bounds it reads on every row as they are: bounds of an argument of no TIMESTAMP type, and bounds of
     * the argument's precision that have no ceiling.
     */
    private static class VarBetweenFunction extends BooleanFunction implements TernaryFunction {
        protected final Function arg;
        protected final Function from;
        protected final Function to;

        public VarBetweenFunction(Function left, Function from, Function to) {
            this.arg = left;
            this.from = from;
            this.to = to;
        }

        @Override
        public boolean getBool(Record rec) {
            long value = arg.getTimestamp(rec);
            if (value == Numbers.LONG_NULL) {
                return false;
            }

            long fromTs = from.getTimestamp(rec);
            if (fromTs == Numbers.LONG_NULL) {
                return false;
            }

            long toTs = to.getTimestamp(rec);
            if (toTs == Numbers.LONG_NULL) {
                return false;
            }

            return Math.min(fromTs, toTs) <= value && value <= Math.max(fromTs, toTs);
        }

        @Override
        public Function getCenter() {
            return arg;
        }

        @Override
        public Function getLeft() {
            return from;
        }

        @Override
        public Function getRight() {
            return to;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val(" between ").val(from).val(" and ").val(to);
        }
    }
}
