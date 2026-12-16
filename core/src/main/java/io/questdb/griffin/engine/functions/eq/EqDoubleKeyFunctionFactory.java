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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * Compares two FLOAT or two DOUBLE values the way a join key compares them: by their bits. The planner
 * compares two such columns with it when join keys imply that the columns are equal. NULL equals NULL,
 * while 0.0 and -0.0, or two values within the tolerance of {@code =}, differ. Two FLOAT values compare
 * by their own four bytes, as a FLOAT join key stores them: widening a signaling NaN to DOUBLE sets its
 * quiet bit, which would equate two FLOAT NaNs that differ in that bit alone.
 */
public class EqDoubleKeyFunctionFactory implements FunctionFactory {
    public static final String NAME = "__double_key_eq";

    /**
     * False when one argument alone is NULL; two NULLs may hold the bits of different NaNs.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        final int value = NullValue.equality(args, argValues, ColumnType.UNDEFINED);
        return value == NullValue.TRUE ? NullValue.UNKNOWN : value;
    }

    @Override
    public String getSignature() {
        return NAME + "(DD)";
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
        final Function left = args.getQuick(0);
        final Function right = args.getQuick(1);
        if (ColumnType.tagOf(left.getType()) == ColumnType.FLOAT && ColumnType.tagOf(right.getType()) == ColumnType.FLOAT) {
            return new FloatFunc(left, right);
        }
        return new Func(left, right);
    }

    private static class FloatFunc extends Func {

        public FloatFunc(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            return Float.floatToRawIntBits(left.getFloat(rec)) == Float.floatToRawIntBits(right.getFloat(rec));
        }
    }

    private static class Func extends BooleanFunction implements BinaryFunction {
        protected final Function left;
        protected final Function right;

        public Func(Function left, Function right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public boolean getBool(Record rec) {
            return Double.doubleToRawLongBits(left.getDouble(rec)) == Double.doubleToRawLongBits(right.getDouble(rec));
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Function getRight() {
            return right;
        }
    }
}
