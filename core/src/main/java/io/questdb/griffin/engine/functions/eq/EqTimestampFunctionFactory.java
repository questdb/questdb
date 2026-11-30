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

package io.questdb.griffin.engine.functions.eq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.cast.CastDateToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

public class EqTimestampFunctionFactory implements FunctionFactory {

    @Override
    public int getComparedTimestampIndex(int index) {
        return 1 - index;
    }

    @Override
    public String getSignature() {
        return "=(NN)";
    }

    /**
     * An operand equals the other only when the other spells its value.
     */
    @Override
    public TemporalReading getTemporalReading(int index) {
        return TemporalReading.EXACT;
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public boolean isConstructionDeferrable(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration) {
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
        int leftType = ColumnType.getTimestampType(left.getType());
        int rightType = ColumnType.getTimestampType(right.getType());

        // Equality is symmetric: normalize so the lower-precision (converting) side is
        // always on the left. That removes the need for mirrored Right* variants.
        if (leftType != rightType && timestampType == leftType) {
            Function tmpFn = left;
            left = right;
            right = tmpFn;
            int tmpType = leftType;
            leftType = rightType;
            rightType = tmpType;
        }

        // Fold to a BooleanConstant when both operands are fully known at factory time.
        // That shortcuts every future evaluation and also skips the per-row virtual
        // call into a constant function. The args are no longer referenced by the
        // returned function, so close them here per the factory contract (same as
        // FunctionResolver.functionToConstant does when folding).
        if (left.isConstant() && right.isConstant()) {
            long leftVal = left.getTimestamp(null);
            long leftCeil = left.getTimestampCeil(leftVal);
            final long rightVal = right.getTimestamp(null);
            final long rightCeil = right.getTimestampCeil(rightVal);
            if (leftType != rightType) {
                final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                leftVal = driver.from(leftVal, leftType);
                leftCeil = driver.from(leftCeil, leftType);
            }
            Misc.free(left);
            Misc.free(right);
            return BooleanConstant.of(isEqual(leftVal, leftCeil, rightVal, rightCeil));
        }

        if (leftType == rightType) {
            // No precision conversion needed. Normalize so the cached side is on the
            // left, then cache const and runtime-const sides to avoid repeating any
            // implicit STRING / SYMBOL to TIMESTAMP cast on every row. A runtime-constant
            // side reads as the values from its ceiling to its value, see Function.getTimestampCeil:
            // runtime-constant text an operand cannot hold equals none of them.
            if (!left.isConstant() && right.isConstant()) {
                Function tmpFn = left;
                left = right;
                right = tmpFn;
            } else if (!left.isConstant() && !left.isRuntimeConstant() && right.isRuntimeConstant()) {
                Function tmpFn = left;
                left = right;
                right = tmpFn;
            }
            if (left.isConstant()) {
                final long leftValue = left.getTimestamp(null);
                final long leftCeil = left.getTimestampCeil(leftValue);
                if (right.isRuntimeConstant()) {
                    return new LeftConstRightRunTimeConstFunc(left, right, leftValue, leftCeil);
                }
                return new LeftConstFunc(left, right, leftValue, leftCeil);
            }
            if (left.isRuntimeConstant()) {
                if (right.isRuntimeConstant()) {
                    return new MatchedBothRunTimeConstFunc(left, right);
                }
                return new MatchedLeftRunTimeConstFunc(left, right);
            }
            return new Func(left, right);
        }

        // Left has lower precision and needs conversion per row. Cache whichever side
        // is known ahead of time so the cast / precision conversion is not repeated.
        TimestampDriver targetDriver = ColumnType.getTimestampDriver(timestampType);
        if (left.isConstant()) {
            final long leftTimestamp = left.getTimestamp(null);
            final long leftValue = targetDriver.from(leftTimestamp, leftType);
            final long leftCeil = targetDriver.from(left.getTimestampCeil(leftTimestamp), leftType);
            if (right.isRuntimeConstant()) {
                return new LeftConstRightRunTimeConstFunc(left, right, leftValue, leftCeil);
            }
            return new LeftConstFunc(left, right, leftValue, leftCeil);
        }
        if (left.isRuntimeConstant()) {
            if (right.isConstant()) {
                return new LeftConvertLeftRunTimeConstRightConstFunc(left, right, targetDriver, leftType, right.getTimestamp(null));
            }
            if (right.isRuntimeConstant()) {
                return new LeftConvertBothRunTimeConstFunc(left, right, targetDriver, leftType);
            }
            return new LeftRunTimeConstFunc(left, right, targetDriver, leftType);
        }
        if (right.isConstant()) {
            return new LeftConvertRightConstFunc(left, right, targetDriver, leftType, right.getTimestamp(null));
        }
        if (right.isRuntimeConstant()) {
            return new LeftConvertRightRunTimeConstFunc(left, right, targetDriver, leftType);
        }
        return new LeftConvertFunc(left, right, targetDriver, leftType);
    }

    /**
     * Whether two values, each read as the values from its ceiling to its value, see
     * {@link Function#getTimestampCeil}, are equal: text that spells an instant no value of the operand's type holds
     * equals none of them.
     */
    private static boolean isEqual(long leftValue, long leftCeil, long rightValue, long rightCeil) {
        return Math.max(leftCeil, rightCeil) <= Math.min(leftValue, rightValue);
    }

    /**
     * Compares two values it reads on every row, each from its ceiling to its value, which text a column holds may
     * spell, see {@link #isEqual}.
     */
    private static class Func extends AbstractEqBinaryFunction {
        public Func(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            final long leftValue = left.getTimestamp(rec);
            final long rightValue = right.getTimestamp(rec);
            return negated != isEqual(leftValue, left.getTimestampCeil(leftValue), rightValue, right.getTimestampCeil(rightValue));
        }
    }

    private static class LeftConstFunc extends AbstractEqBinaryFunction {
        private final long ceil;
        private final long value;

        public LeftConstFunc(Function left, Function right, long value, long ceil) {
            super(left, right);
            this.value = value;
            this.ceil = ceil;
        }

        @Override
        public boolean getBool(Record rec) {
            final long rightValue = right.getTimestamp(rec);
            return negated != isEqual(value, ceil, rightValue, right.getTimestampCeil(rightValue));
        }
    }

    private static class LeftConstRightRunTimeConstFunc extends AbstractEqBinaryFunction {
        private final long leftCeil;
        private final long leftValue;
        private boolean isEqual;

        public LeftConstRightRunTimeConstFunc(Function left, Function right, long leftValue, long leftCeil) {
            super(left, right);
            this.leftValue = leftValue;
            this.leftCeil = leftCeil;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isEqual;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            final long rightValue = right.getTimestamp(null);
            isEqual = isEqual(leftValue, leftCeil, rightValue, right.getTimestampCeil(rightValue));
        }
    }

    private static class LeftConvertBothRunTimeConstFunc extends AbstractEqBinaryFunction {
        private final TimestampDriver driver;
        private final int fromTimestampType;
        private long leftValue;
        private long rightValue;

        public LeftConvertBothRunTimeConstFunc(Function left, Function right, TimestampDriver driver, int fromTimestampType) {
            super(left, right);
            this.driver = driver;
            this.fromTimestampType = fromTimestampType;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (leftValue == rightValue);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            leftValue = driver.from(left.getTimestamp(null), fromTimestampType);
            rightValue = right.getTimestamp(null);
        }
    }

    private static class LeftConvertFunc extends AbstractEqBinaryFunction {
        private final TimestampDriver driver;
        private final int fromTimestampType;

        public LeftConvertFunc(Function left, Function right, TimestampDriver driver, int fromTimestampType) {
            super(left, right);
            this.driver = driver;
            this.fromTimestampType = fromTimestampType;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (driver.from(left.getTimestamp(rec), fromTimestampType) == right.getTimestamp(rec));
        }
    }

    private static class LeftConvertLeftRunTimeConstRightConstFunc extends AbstractEqBinaryFunction {
        private final TimestampDriver driver;
        private final int fromTimestampType;
        private final long rightValue;
        private long leftValue;

        public LeftConvertLeftRunTimeConstRightConstFunc(Function left, Function right, TimestampDriver driver, int fromTimestampType, long rightValue) {
            super(left, right);
            this.driver = driver;
            this.fromTimestampType = fromTimestampType;
            this.rightValue = rightValue;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (leftValue == rightValue);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            leftValue = driver.from(left.getTimestamp(null), fromTimestampType);
        }
    }

    private static class LeftConvertRightConstFunc extends AbstractEqBinaryFunction {
        private final TimestampDriver driver;
        private final int fromTimestampType;
        private final long rightValue;

        public LeftConvertRightConstFunc(Function left, Function right, TimestampDriver driver, int fromTimestampType, long rightValue) {
            super(left, right);
            this.driver = driver;
            this.fromTimestampType = fromTimestampType;
            this.rightValue = rightValue;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (driver.from(left.getTimestamp(rec), fromTimestampType) == rightValue);
        }
    }

    private static class LeftConvertRightRunTimeConstFunc extends AbstractEqBinaryFunction {
        private final TimestampDriver driver;
        private final int fromTimestampType;
        private long rightValue;

        public LeftConvertRightRunTimeConstFunc(Function left, Function right, TimestampDriver driver, int fromTimestampType) {
            super(left, right);
            this.driver = driver;
            this.fromTimestampType = fromTimestampType;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (driver.from(left.getTimestamp(rec), fromTimestampType) == rightValue);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            rightValue = right.getTimestamp(null);
        }
    }

    private static class LeftRunTimeConstFunc extends AbstractEqBinaryFunction {
        private final TimestampDriver driver;
        private final int fromTimestampType;
        private long value;

        public LeftRunTimeConstFunc(Function left, Function right, TimestampDriver driver, int fromTimestampType) {
            super(left, right);
            this.driver = driver;
            this.fromTimestampType = fromTimestampType;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (value == right.getTimestamp(rec));
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            value = driver.from(left.getTimestamp(null), fromTimestampType);
        }
    }

    private static class MatchedBothRunTimeConstFunc extends AbstractEqBinaryFunction {
        private boolean isEqual;

        public MatchedBothRunTimeConstFunc(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isEqual;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            final long leftValue = left.getTimestamp(null);
            final long rightValue = right.getTimestamp(null);
            isEqual = Math.max(left.getTimestampCeil(leftValue), right.getTimestampCeil(rightValue)) <= Math.min(leftValue, rightValue);
        }
    }

    private static class MatchedLeftRunTimeConstFunc extends AbstractEqBinaryFunction {
        private long ceil;
        private long value;

        public MatchedLeftRunTimeConstFunc(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            final long operand = right.getTimestamp(rec);
            return negated != (ceil <= operand && operand <= value);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            value = left.getTimestamp(null);
            ceil = left.getTimestampCeil(value);
        }
    }
}
