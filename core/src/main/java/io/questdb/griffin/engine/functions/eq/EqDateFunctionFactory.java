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
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

public class EqDateFunctionFactory implements FunctionFactory {
    @Override
    public int getComparedTimestampIndex(int index) {
        return 1 - index;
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
        if (left.isRuntimeConstant() || right.isRuntimeConstant()) {
            return new RuntimeConstSideFunction(left, right);
        }
        return new EqDateFunction(left, right);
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
     * Compares two dates it reads on every row, each as the dates from its ceiling to its value, see
     * {@link Function#getDateCeil}: text, which a column may hold, that spells an instant no DATE holds equals none.
     */
    private static class EqDateFunction extends AbstractEqBinaryFunction {
        public EqDateFunction(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            final long leftValue = left.getDate(rec);
            final long rightValue = right.getDate(rec);
            return negated != (Math.max(left.getDateCeil(leftValue), right.getDateCeil(rightValue)) <= Math.min(leftValue, rightValue));
        }
    }

    /**
     * Compares an operand with a runtime constant, read once per cursor as the dates from its ceiling to its value, see
     * {@link Function#getDateCeil}: runtime-constant text the operand cannot hold equals none of them.
     */
    private static class RuntimeConstSideFunction extends AbstractEqBinaryFunction {
        private final Function constant;
        private final Function operand;
        private long ceil;
        private long value;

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
