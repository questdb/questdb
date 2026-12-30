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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.ScalarCursorPredicate;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

/**
 * Implements {@code between(NCC)}: a TIMESTAMP BETWEEN two scalar sub-query bounds. Also hosts
 * the shared implementation for the mixed signatures {@code between(NCN)}
 * ({@link BetweenTimestampCursorLoFunctionFactory}) and {@code between(NNC)}
 * ({@link BetweenTimestampCursorHiFunctionFactory}).
 * <p>
 * The semantics mirror both {@code between(NNN)} ({@link BetweenTimestampFunctionFactory}) and
 * the designated-timestamp interval intrinsic ({@code RuntimeIntervalModel}): the sub-query
 * evaluates once per execution, must yield at most one row of a single
 * TIMESTAMP, STRING, VARCHAR or NULL column, a bound finer than the left operand's timestamp
 * precision rounds inward to it, a NULL bound (or empty sub-query) makes the predicate false, and
 * reversed bounds normalize via min/max.
 */
public class BetweenTimestampCursorFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        validateBoundDualCursor(args, argPositions);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "between(NCC)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return newDualCursorInstance(args, argPositions);
    }

    static Function newCursorHiInstance(ObjList<Function> args, IntList argPositions) throws SqlException {
        final Function arg = args.getQuick(0);
        final Function loFunc = args.getQuick(1);
        final Function hiFunc = args.getQuick(2);
        final int hiPos = argPositions.getQuick(2);
        final int hiColumnType = assertComparableCursorColumn(hiFunc.getRecordCursorFactory(), hiPos);
        final int argType = resolveLeftTimestampType(arg, argPositions.getQuick(0), hiColumnType, ColumnType.UNDEFINED);
        final TimestampDriver driver = ColumnType.getTimestampDriver(argType);
        final int loValueType = ColumnType.getTimestampType(loFunc.getType());
        // a constant or runtime-constant lower bound is invariant across rows: read it once per
        // execution during init() instead of re-evaluating it (getter + precision conversion +
        // min/max) per row, mirroring the ConstFunc specialization in between(NNN)
        if (loFunc.isConstant() || loFunc.isRuntimeConstant()) {
            return new CursorScalarFunc(arg, loFunc, hiFunc, driver, hiColumnType, hiPos, loValueType, true);
        }
        return new CursorRowFunc(arg, loFunc, hiFunc, driver, hiColumnType, hiPos, loValueType, true);
    }

    static Function newCursorLoInstance(ObjList<Function> args, IntList argPositions) throws SqlException {
        final Function arg = args.getQuick(0);
        final Function loFunc = args.getQuick(1);
        final Function hiFunc = args.getQuick(2);
        final int loPos = argPositions.getQuick(1);
        final int loColumnType = assertComparableCursorColumn(loFunc.getRecordCursorFactory(), loPos);
        final int argType = resolveLeftTimestampType(arg, argPositions.getQuick(0), loColumnType, ColumnType.UNDEFINED);
        final TimestampDriver driver = ColumnType.getTimestampDriver(argType);
        final int hiValueType = ColumnType.getTimestampType(hiFunc.getType());
        // a constant or runtime-constant upper bound is invariant across rows: read it once per
        // execution during init() instead of re-evaluating it (getter + precision conversion +
        // min/max) per row, mirroring the ConstFunc specialization in between(NNN)
        if (hiFunc.isConstant() || hiFunc.isRuntimeConstant()) {
            return new CursorScalarFunc(arg, loFunc, hiFunc, driver, loColumnType, loPos, hiValueType, false);
        }
        return new CursorRowFunc(arg, loFunc, hiFunc, driver, loColumnType, loPos, hiValueType, false);
    }

    static Function newDualCursorInstance(ObjList<Function> args, IntList argPositions) throws SqlException {
        final Function arg = args.getQuick(0);
        final Function loFunc = args.getQuick(1);
        final Function hiFunc = args.getQuick(2);
        final int loPos = argPositions.getQuick(1);
        final int hiPos = argPositions.getQuick(2);
        final int loColumnType = assertComparableCursorColumn(loFunc.getRecordCursorFactory(), loPos);
        final int hiColumnType = assertComparableCursorColumn(hiFunc.getRecordCursorFactory(), hiPos);
        final int argType = resolveLeftTimestampType(arg, argPositions.getQuick(0), loColumnType, hiColumnType);
        return new DualCursorFunc(
                arg,
                loFunc,
                hiFunc,
                ColumnType.getTimestampDriver(argType),
                loColumnType,
                hiColumnType,
                loPos,
                hiPos
        );
    }

    static void validateBoundCursorHi(ObjList<BoundExpression> args, IntList argPositions) throws SqlException {
        final OutputSchema hi = args.getQuick(2).getCursorOutput();
        if (hi != null) {
            final int hiColumnType = assertComparableBoundCursorColumn(hi, argPositions.getQuick(2));
            resolveLeftTimestampType(args.getQuick(0).getDataType(), argPositions.getQuick(0), hiColumnType, ColumnType.UNDEFINED);
        }
    }

    static void validateBoundCursorLo(ObjList<BoundExpression> args, IntList argPositions) throws SqlException {
        final OutputSchema lo = args.getQuick(1).getCursorOutput();
        if (lo != null) {
            final int loColumnType = assertComparableBoundCursorColumn(lo, argPositions.getQuick(1));
            resolveLeftTimestampType(args.getQuick(0).getDataType(), argPositions.getQuick(0), loColumnType, ColumnType.UNDEFINED);
        }
    }

    static void validateBoundDualCursor(ObjList<BoundExpression> args, IntList argPositions) throws SqlException {
        final OutputSchema lo = args.getQuick(1).getCursorOutput();
        final OutputSchema hi = args.getQuick(2).getCursorOutput();
        if (lo != null && hi != null) {
            final int loColumnType = assertComparableBoundCursorColumn(lo, argPositions.getQuick(1));
            final int hiColumnType = assertComparableBoundCursorColumn(hi, argPositions.getQuick(2));
            resolveLeftTimestampType(args.getQuick(0).getDataType(), argPositions.getQuick(0), loColumnType, hiColumnType);
        }
    }

    private static int assertComparableBoundCursorColumn(OutputSchema output, int position) throws SqlException {
        if (output.getColumnCount() != 1) {
            throw SqlException.$(position, "select must provide exactly one column");
        }
        final int columnType = output.getColumnType(0);
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.TIMESTAMP, ColumnType.NULL, ColumnType.STRING, ColumnType.VARCHAR -> columnType;
            default ->
                    throw SqlException.$(position, "cannot compare TIMESTAMP and ").put(ColumnType.nameOf(columnType));
        };
    }

    private static int assertComparableCursorColumn(RecordCursorFactory factory, int position) throws SqlException {
        final RecordMetadata metadata = ScalarSubQueryUtils.assertSingleColumn(factory, position);
        final int columnType = metadata.getColumnType(0);
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.TIMESTAMP, ColumnType.NULL, ColumnType.STRING, ColumnType.VARCHAR -> columnType;
            default ->
                    throw SqlException.$(position, "cannot compare TIMESTAMP and ").put(ColumnType.nameOf(columnType));
        };
    }

    private static int resolveLeftTimestampType(
            Function arg,
            int argPosition,
            int loCursorColumnType,
            int hiCursorColumnType
    ) throws SqlException {
        return resolveLeftTimestampType(arg.getType(), argPosition, loCursorColumnType, hiCursorColumnType);
    }

    private static int resolveLeftTimestampType(
            int argColType,
            int argPosition,
            int loCursorColumnType,
            int hiCursorColumnType
    ) throws SqlException {
        switch (ColumnType.tagOf(argColType)) {
            case ColumnType.TIMESTAMP:
                return ColumnType.getTimestampType(argColType);
            case ColumnType.NULL:
                // a NULL left operand always evaluates to false; borrow the precision of a
                // timestamp-typed cursor bound, same as the =(NC) factory does
                final boolean isLoTimestamp = ColumnType.isTimestamp(loCursorColumnType);
                final boolean isHiTimestamp = ColumnType.isTimestamp(hiCursorColumnType);
                if (isLoTimestamp && isHiTimestamp) {
                    return ColumnType.getHigherPrecisionTimestampType(loCursorColumnType, hiCursorColumnType);
                }
                if (isLoTimestamp) {
                    return loCursorColumnType;
                }
                if (isHiTimestamp) {
                    return hiCursorColumnType;
                }
                // fall through to the error
            default:
                throw SqlException.$(argPosition, "left operand must be a TIMESTAMP, found: ").put(ColumnType.nameOf(argColType));
        }
    }

    /**
     * A sub-query bound read once per execution: the single scalar value, rounded
     * up and down to the left operand's precision. An empty sub-query yields
     * {@link Numbers#LONG_NULL}, which makes the predicate false.
     */
    public static class CursorBound {
        private final ComparedInstant instant = new ComparedInstant();
        private long ceil = Numbers.LONG_NULL;
        private long floor = Numbers.LONG_NULL;

        public long getCeil() {
            return ceil;
        }

        public long getFloor() {
            return floor;
        }

        public void readValue(Record record, int columnType, TimestampDriver driver, int position) throws SqlException {
            if (record == null) {
                ceil = floor = Numbers.LONG_NULL;
                return;
            }
            switch (ColumnType.tagOf(columnType)) {
                case ColumnType.STRING -> {
                    final CharSequence str = record.getStrA(0);
                    try {
                        instant.ofText(driver, str);
                    } catch (NumericException e) {
                        throw SqlException.$(position, "the cursor selected invalid timestamp value: ").put(str);
                    }
                }
                case ColumnType.VARCHAR -> {
                    final Utf8Sequence str = record.getVarcharA(0);
                    try {
                        instant.ofText(driver, str);
                    } catch (NumericException e) {
                        throw SqlException.$(position, "the cursor selected invalid timestamp value: ").put(str);
                    }
                }
                default -> instant.of(record.getTimestamp(0), ColumnType.getTimestampType(columnType));
            }
            ceil = instant.getCeil(driver);
            floor = instant.getFloor(driver);
        }

        private void copyFrom(CursorBound that) {
            ceil = that.ceil;
            floor = that.floor;
        }
    }

    /**
     * A BETWEEN with one or two sub-query bounds, whose values an execution reads once, see
     * {@link ScalarCursorPredicate}.
     */
    private abstract static class AbstractCursorFunc extends BooleanFunction implements TernaryFunction, ScalarCursorPredicate {
        protected final Function arg;
        protected final TimestampDriver driver;
        protected final Function hiFunc;
        protected final Function loFunc;
        private boolean stateInherited = false;
        private boolean stateShared = false;

        protected AbstractCursorFunc(Function arg, Function loFunc, Function hiFunc, TimestampDriver driver) {
            this.arg = arg;
            this.loFunc = loFunc;
            this.hiFunc = hiFunc;
            this.driver = driver;
        }

        @Override
        public Function getCenter() {
            return arg;
        }

        @Override
        public Function getLeft() {
            return loFunc;
        }

        @Override
        public Function getRight() {
            return hiFunc;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            ScalarCursorPredicate.super.init(symbolTableSource, executionContext);
        }

        @Override
        public boolean isThreadSafe() {
            // a sub-query bound is a cached value, as is a bound that is constant in the execution
            return arg.isThreadSafe();
        }

        @Override
        public void offerStateTo(Function that) {
            if (getClass() == that.getClass()) {
                final AbstractCursorFunc thatF = (AbstractCursorFunc) that;
                donateValueTo(thatF);
                thatF.stateInherited = this.stateShared = true;
            }
            TernaryFunction.super.offerStateTo(that);
        }

        @Override
        public @Nullable RecordCursor openScalar(int index, SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (index == 0) {
                TernaryFunction.super.init(symbolTableSource, executionContext);
            }
            if (stateInherited) {
                return null;
            }
            stateShared = false;
            return cursorBound(index).getRecordCursorFactory().getCursor(executionContext);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val(" between ").val(loFunc).val(" and ").val(hiFunc);
            if (stateShared) {
                sink.val(" [state-shared]");
            }
        }

        /**
         * The function of sub-query bound {@code index}.
         */
        protected abstract Function cursorBound(int index);

        /**
         * Copies the values of the sub-query bounds into {@code that}, an instance of the same class.
         */
        protected abstract void donateValueTo(AbstractCursorFunc that);
    }

    /**
     * A BETWEEN with a sub-query bound and a bound that each row computes.
     */
    private static class CursorRowFunc extends AbstractCursorFunc {
        private final CursorBound cursorBound = new CursorBound();
        private final int cursorColumnType;
        private final int cursorPos;
        private final boolean isCursorHi;
        private final Function rowBound;
        private final int rowValueType;

        public CursorRowFunc(
                Function arg,
                Function loFunc,
                Function hiFunc,
                TimestampDriver driver,
                int cursorColumnType,
                int cursorPos,
                int rowValueType,
                boolean isCursorHi
        ) {
            super(arg, loFunc, hiFunc, driver);
            this.cursorColumnType = cursorColumnType;
            this.cursorPos = cursorPos;
            this.isCursorHi = isCursorHi;
            this.rowBound = isCursorHi ? loFunc : hiFunc;
            this.rowValueType = rowValueType;
            cursorBound(0).markShareableWithWorkers();
        }

        @Override
        public boolean getBool(Record rec) {
            if (cursorBound.ceil == Numbers.LONG_NULL) {
                return false;
            }
            final long value = arg.getTimestamp(rec);
            if (value == Numbers.LONG_NULL) {
                return false;
            }
            final long rowTs = rowBound.getTimestamp(rec);
            if (rowTs == Numbers.LONG_NULL) {
                return false;
            }
            return Math.min(driver.ceilFrom(rowTs, rowValueType), cursorBound.ceil) <= value
                    && value <= Math.max(driver.floorFrom(rowTs, rowValueType), cursorBound.floor);
        }

        @Override
        public int getScalarPosition(int index) {
            return cursorPos;
        }

        @Override
        public boolean isThreadSafe() {
            return super.isThreadSafe() && rowBound.isThreadSafe();
        }

        @Override
        public void readScalarValue(int index, @Nullable Record record) throws SqlException {
            cursorBound.readValue(record, cursorColumnType, driver, cursorPos);
        }

        @Override
        protected Function cursorBound(int index) {
            return isCursorHi ? hiFunc : loFunc;
        }

        @Override
        protected void donateValueTo(AbstractCursorFunc that) {
            ((CursorRowFunc) that).cursorBound.copyFrom(cursorBound);
        }
    }

    /**
     * A BETWEEN whose bounds have one value in an execution, which it normalizes to a range once.
     */
    private abstract static class AbstractRangeFunc extends AbstractCursorFunc {
        private long hiEpoch = Numbers.LONG_NULL;
        private long loEpoch = Numbers.LONG_NULL;

        protected AbstractRangeFunc(Function arg, Function loFunc, Function hiFunc, TimestampDriver driver) {
            super(arg, loFunc, hiFunc, driver);
        }

        @Override
        public boolean getBool(Record rec) {
            if (loEpoch == Numbers.LONG_NULL || hiEpoch == Numbers.LONG_NULL) {
                return false;
            }
            final long value = arg.getTimestamp(rec);
            if (value == Numbers.LONG_NULL) {
                return false;
            }
            return loEpoch <= value && value <= hiEpoch;
        }

        @Override
        protected void donateValueTo(AbstractCursorFunc that) {
            final AbstractRangeFunc thatF = (AbstractRangeFunc) that;
            thatF.loEpoch = loEpoch;
            thatF.hiEpoch = hiEpoch;
        }

        /**
         * Takes the bounds, each rounded up and down to the precision of the argument, in either order.
         */
        protected void ofBounds(long ceil1, long floor1, long ceil2, long floor2) {
            if (ceil1 == Numbers.LONG_NULL || ceil2 == Numbers.LONG_NULL) {
                loEpoch = hiEpoch = Numbers.LONG_NULL;
            } else {
                loEpoch = Math.min(ceil1, ceil2);
                hiEpoch = Math.max(floor1, floor2);
            }
        }
    }

    /**
     * A BETWEEN with a sub-query bound and a constant or runtime-constant bound.
     */
    private static class CursorScalarFunc extends AbstractRangeFunc {
        private final CursorBound cursorBound = new CursorBound();
        private final int cursorColumnType;
        private final int cursorPos;
        private final boolean isCursorHi;
        private final int scalarValueType;

        public CursorScalarFunc(
                Function arg,
                Function loFunc,
                Function hiFunc,
                TimestampDriver driver,
                int cursorColumnType,
                int cursorPos,
                int scalarValueType,
                boolean isCursorHi
        ) {
            super(arg, loFunc, hiFunc, driver);
            this.cursorColumnType = cursorColumnType;
            this.cursorPos = cursorPos;
            this.scalarValueType = scalarValueType;
            this.isCursorHi = isCursorHi;
            cursorBound(0).markShareableWithWorkers();
        }

        @Override
        public int getScalarPosition(int index) {
            return cursorPos;
        }

        @Override
        public void readScalarValue(int index, @Nullable Record record) throws SqlException {
            cursorBound.readValue(record, cursorColumnType, driver, cursorPos);
            // the other bound is (runtime-)constant, so a null record yields the per-execution value
            final long scalar = (isCursorHi ? loFunc : hiFunc).getTimestamp(null);
            if (scalar == Numbers.LONG_NULL) {
                ofBounds(scalar, scalar, scalar, scalar);
            } else {
                ofBounds(cursorBound.ceil, cursorBound.floor, driver.ceilFrom(scalar, scalarValueType), driver.floorFrom(scalar, scalarValueType));
            }
        }

        @Override
        protected Function cursorBound(int index) {
            return isCursorHi ? hiFunc : loFunc;
        }
    }

    private static class DualCursorFunc extends AbstractRangeFunc {
        private final CursorBound hiBound = new CursorBound();
        private final int hiColumnType;
        private final int hiPos;
        private final CursorBound loBound = new CursorBound();
        private final int loColumnType;
        private final int loPos;

        public DualCursorFunc(
                Function arg,
                Function loFunc,
                Function hiFunc,
                TimestampDriver driver,
                int loColumnType,
                int hiColumnType,
                int loPos,
                int hiPos
        ) {
            super(arg, loFunc, hiFunc, driver);
            this.loColumnType = loColumnType;
            this.hiColumnType = hiColumnType;
            this.loPos = loPos;
            this.hiPos = hiPos;
            loFunc.markShareableWithWorkers();
            hiFunc.markShareableWithWorkers();
        }

        @Override
        public int getScalarCount() {
            return 2;
        }

        @Override
        public int getScalarPosition(int index) {
            return index == 0 ? loPos : hiPos;
        }

        @Override
        public void readScalarValue(int index, @Nullable Record record) throws SqlException {
            if (index == 0) {
                loBound.readValue(record, loColumnType, driver, loPos);
            } else {
                hiBound.readValue(record, hiColumnType, driver, hiPos);
                ofBounds(loBound.ceil, loBound.floor, hiBound.ceil, hiBound.floor);
            }
        }

        @Override
        protected Function cursorBound(int index) {
            return index == 0 ? loFunc : hiFunc;
        }
    }
}
