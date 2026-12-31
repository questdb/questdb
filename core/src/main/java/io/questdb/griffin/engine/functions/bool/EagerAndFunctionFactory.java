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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * An AND of two or more arguments that evaluates every argument also when one before it is false, so it fails when any
 * argument fails. The guard of a guarded filter joins the conjuncts that may fail with it, see
 * {@link GuardedFilterFunctionFactory}.
 * <p>
 * The cache does not register the factory, so SQL cannot call it, see {@link #DESCRIPTOR}.
 */
public final class EagerAndFunctionFactory implements FunctionFactory {
    public static final FunctionFactoryDescriptor DESCRIPTOR = GuardedFilterFunctionFactory.describe(new EagerAndFunctionFactory());

    private EagerAndFunctionFactory() {
    }

    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        int value = argValues.getQuick(0);
        for (int i = 1, n = argValues.size(); i < n; i++) {
            final int argValue = argValues.getQuick(i);
            if (argValue == NullValue.MAY_FAIL) {
                return NullValue.MAY_FAIL;
            }
            value = NullValue.and(value, argValue);
        }
        return value;
    }

    @Override
    public String getSignature() {
        return "eager_and(TT)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        return new EagerAndFunction(new ObjList<>(args));
    }

    private static final class EagerAndFunction extends BooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;

        private EagerAndFunction(ObjList<Function> args) {
            this.args = args;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            boolean isTrue = true;
            for (int i = 0, n = args.size(); i < n; i++) {
                isTrue &= args.getQuick(i).getBool(rec);
            }
            return isTrue;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val('(');
            for (int i = 0, n = args.size(); i < n; i++) {
                if (i > 0) {
                    sink.val(" and ");
                }
                sink.val(args.getQuick(i));
            }
            sink.val(')');
        }
    }
}
