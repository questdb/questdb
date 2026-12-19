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
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchExpressionCompiler;
import io.questdb.griffin.batch.BatchKernel;
import io.questdb.griffin.batch.BatchKernelFactory;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Dev-mode test function {@code test_rt_const_ts_counter(n)}: a runtime-constant, non-composite
 * TIMESTAMP leaf that freezes its constant argument's value at construction and counts every
 * {@link Function#getTimestamp(Record)} call. Because it is a leaf (implements no arg-marker
 * interface) the function parser neither folds it to a constant nor wraps it in a
 * {@link io.questdb.griffin.engine.functions.RuntimeConstFunction}, so it reaches a BETWEEN
 * factory unchanged and lets a test observe whether the non-cursor endpoint is read once per
 * execution or once per row. Outside dev mode it folds to its constant argument, so it is inert
 * in production.
 */
public class TestRuntimeConstTimestampCounterFactory implements BatchKernelFactory<BatchKernel> {
    public static final AtomicLong COUNTER = new AtomicLong();
    private static final String NAME = "test_rt_const_ts_counter";

    @Override
    public BatchKernel compileValue(BatchExpressionCompiler compiler, OutputSchema input, int position, ReadOnlyObjList<BoundExpression> arguments,
                                    boolean negated) throws SqlException {
        if (!compiler.getConfiguration().isDevModeEnabled()) {
            // newInstance returns the argument
            return compiler.argumentValue(arguments.getQuick(0), input);
        }
        return compiler.function(Function::getTimestamp);
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        return configuration.isDevModeEnabled() ? null : args.getQuick(0);
    }

    @Override
    public Constness getConstness() {
        return Constness.RUNTIME_CONSTANT;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getTimestampType(argTypes.getQuick(0));
    }

    @Override
    public String getSignature() {
        return NAME + "(n)";
    }

    @Override
    public boolean isRuntimeConstant() {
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
        final Function tsFunc = args.getQuick(0);
        if (!configuration.isDevModeEnabled()) {
            return tsFunc;
        }
        final int type = ColumnType.getTimestampType(tsFunc.getType());
        final long value = tsFunc.getTimestamp(null);
        return new Func(value, type);
    }

    private static class Func extends TimestampFunction {
        private final long value;

        private Func(long value, int timestampType) {
            super(timestampType);
            this.value = value;
        }

        @Override
        public long getTimestamp(Record rec) {
            COUNTER.incrementAndGet();
            return value;
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(NAME);
        }
    }
}
