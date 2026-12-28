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

package io.questdb.griffin.engine.functions.test;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * An audited scalar that returns its LONG argument and counts how often its legacy function is constructed. Its
 * operation, see {@link io.questdb.griffin.BuiltinFunctionLowerings}, is the cast of a LONG to a LONG, so a call the
 * batch engine lowers needs no legacy function.
 */
public class TestConstructionCounterFunctionFactory implements HostFunctionFactory {
    private static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();

    public static int constructions() {
        return CONSTRUCTIONS.get();
    }

    public static void reset() {
        CONSTRUCTIONS.set(0);
    }

    @Override
    public boolean canReadAhead() {
        return true;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.LONG;
    }

    @Override
    public String getSignature() {
        return "test_constructions(L)";
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        CONSTRUCTIONS.incrementAndGet();
        return new Func(args.getQuick(0));
    }

    private static class Func extends LongFunction implements UnaryFunction {
        private final Function arg;

        private Func(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            return arg.getLong(rec);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("test_constructions(").val(arg).val(')');
        }
    }
}
