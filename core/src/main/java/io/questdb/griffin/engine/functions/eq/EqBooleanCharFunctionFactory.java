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
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

public class EqBooleanCharFunctionFactory implements FunctionFactory {
    /**
     * The BOOLEAN equals the constant character read as true when it is t or T and as false otherwise, the character
     * zero and the NULL literal included.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        final BoundExpression right = args.getQuick(1);
        final short tag = ColumnType.tagOf(right.getDataType());
        if (!(right instanceof ConstantExpression constant) || (tag != ColumnType.CHAR && tag != ColumnType.NULL)) {
            return NullValue.UNKNOWN;
        }
        return NullValue.equality(argValues.getQuick(0), (constant.getChar() | 32) == 't' ? NullValue.TRUE : NullValue.FALSE);
    }

    @Override
    public String getSignature() {
        return "=(Ta)";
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

        final Function result = new EqBooleanCharFunctionFactory.Func(
                args.getQuick(0),
                (args.getQuick(1).getChar(null) | 32) == 't'
        );
        Misc.free(args.getQuick(1));
        return result;
    }

    private static class Func extends NegatableBooleanFunction implements UnaryFunction {
        private final Function left;
        private final boolean right;

        public Func(Function left, boolean right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public Function getArg() {
            return left;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (left.getBool(rec) == right);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(left);
            if (negated) {
                sink.val('!');
            }
            sink.val('=').val(right);
        }
    }
}
