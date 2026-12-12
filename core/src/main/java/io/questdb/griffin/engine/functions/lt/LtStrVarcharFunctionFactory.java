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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ComparisonFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;

public class LtStrVarcharFunctionFactory implements FunctionFactory {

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
        return "<(SØ)";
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
        final Function a = args.getQuick(0);
        final Function b = args.getQuick(1);
        if (a.isConstant() && !b.isConstant()) {
            Utf8Sequence constValue = a.getVarcharA(null);
            if (constValue == null) {
                // a is the STR-side null, arg=b is VARCHAR
                Misc.free(a);
                return new LtVarcharFunctionFactory.VarcharNullSideFunc(b, true);
            }
            Misc.free(a);
            return new ConstOnLeftFunc(constValue, b);
        }
        if (!a.isConstant() && b.isConstant()) {
            CharSequence constValue = b.getStrA(null);
            if (constValue == null) {
                // b is the VARCHAR-side null, arg=a is STR
                Misc.free(b);
                return new LtStrFunctionFactory.StrNullSideFunc(a, false);
            }
            Misc.free(b);
            return new LtStrFunctionFactory.ConstOnRightFunc(a, constValue);
        }
        // This implementation does not handle runtime constant for optimisations.
        // This is deemed to be unpopular function, so we don't need to optimise it.
        return new LtStrFunctionFactory.Func(a, b);
    }

    static class ConstOnLeftFunc extends ComparisonFunction implements UnaryFunction {
        private final Utf8Sequence constant;
        private final Function right;

        public ConstOnLeftFunc(Utf8Sequence constant, Function right) {
            this.constant = constant;
            this.right = right;
        }

        @Override
        public Function getArg() {
            return right;
        }

        @Override
        public boolean getBool(Record rec) {
            return isComplemented ? !isMatch(rec) : isMatch(rec);
        }

        @Override
        public String getName() {
            if (negated) {
                return ">=";
            } else {
                return "<";
            }
        }

        @Override
        protected void toComparisonPlan(PlanSink sink) {
            sink.val('\'').val(constant).val('\'');
            sink.val(getName());
            sink.val(right);
        }

        private boolean isMatch(Record rec) {
            return Utf8s.lessThan(
                    constant,
                    right.getVarcharB(rec),
                    negated
            );
        }
    }
}
