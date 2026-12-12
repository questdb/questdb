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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

public class EqDateFunctionFactory implements FunctionFactory {
    @Override
    public int getComparedTimestampIndex(int index) {
        return 1 - index;
    }

    /**
     * NULL equals NULL and no other value.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.equality(argValues);
    }

    @Override
    public String getSignature() {
        return "=(MM)";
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
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        final Function left = args.getQuick(0);
        final Function right = args.getQuick(1);
        if (left.isRuntimeConstant() && right.isRuntimeConstant()) {
            return new BothRuntimeConstFunction(left, right);
        }
        // A side read on every row reads its ceiling only when it has one, see Function.hasCeil: an ordinary column
        // compares as a plain value.
        if (left.isRuntimeConstant() || right.isRuntimeConstant()) {
            final Function operand = left.isRuntimeConstant() ? right : left;
            return operand.hasCeil() ? new RuntimeConstSideCeilFunction(left, right) : new RuntimeConstSideFunction(left, right);
        }
        return left.hasCeil() || right.hasCeil() ? new CeilFunction(left, right) : new EqDateFunction(left, right);
    }

    /**
     * Compares two runtime constants once per cursor, each read as the dates from its ceiling to its value, see
     * {@link Function#getDateCeil}.
     */
    private static class BothRuntimeConstFunction extends AbstractEqBinaryFunction {
        private boolean isEqual;

        public BothRuntimeConstFunction(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isEqual;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            final long leftValue = left.getDate(null);
            final long rightValue = right.getDate(null);
            isEqual = Math.max(left.getDateCeil(leftValue), right.getDateCeil(rightValue)) <= Math.min(leftValue, rightValue);
        }
    }

    /**
     * Compares two dates it reads on every row, of which text a column holds may spell either, each as the dates from
     * its ceiling to its value, see {@link Function#getDateCeil}: text that spells an instant no DATE holds equals
     * none. It reads the ceiling only of a side that has one.
     */
    private static class CeilFunction extends AbstractEqBinaryFunction {
        private final boolean isLeftCeil;
        private final boolean isRightCeil;

        public CeilFunction(Function left, Function right) {
            super(left, right);
            this.isLeftCeil = left.hasCeil();
            this.isRightCeil = right.hasCeil();
        }

        @Override
        public boolean getBool(Record rec) {
            final long leftValue = left.getDate(rec);
            final long rightValue = right.getDate(rec);
            final long leftCeil = isLeftCeil ? left.getDateCeil(leftValue) : leftValue;
            final long rightCeil = isRightCeil ? right.getDateCeil(rightValue) : rightValue;
            return negated != (Math.max(leftCeil, rightCeil) <= Math.min(leftValue, rightValue));
        }
    }

    /**
     * Compares two dates it reads on every row, neither of which has a ceiling.
     */
    private static class EqDateFunction extends AbstractEqBinaryFunction {
        public EqDateFunction(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (left.getDate(rec) == right.getDate(rec));
        }
    }

    /**
     * {@link RuntimeConstSideFunction} over an operand that has a ceiling: text a column holds, which it reads on every
     * row as the dates from its ceiling to its value.
     */
    private static class RuntimeConstSideCeilFunction extends RuntimeConstSideFunction {
        public RuntimeConstSideCeilFunction(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            final long date = operand.getDate(rec);
            return negated != (Math.max(ceil, operand.getDateCeil(date)) <= Math.min(value, date));
        }
    }

    /**
     * Compares an operand that has no ceiling with a runtime constant, read once per cursor as the dates from its
     * ceiling to its value, see {@link Function#getDateCeil}: runtime-constant text the operand cannot hold equals none
     * of them.
     */
    private static class RuntimeConstSideFunction extends AbstractEqBinaryFunction {
        protected final Function operand;
        private final Function constant;
        protected long ceil;
        protected long value;

        public RuntimeConstSideFunction(Function left, Function right) {
            super(left, right);
            final boolean isLeftConstant = left.isRuntimeConstant();
            this.constant = isLeftConstant ? left : right;
            this.operand = isLeftConstant ? right : left;
        }

        @Override
        public boolean getBool(Record rec) {
            final long date = operand.getDate(rec);
            return negated != (ceil <= date && date <= value);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            value = constant.getDate(null);
            ceil = constant.getDateCeil(value);
        }
    }
}
