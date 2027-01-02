/*******************************************************************************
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
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Dev-mode test function {@code test_close_counter(s)}: a runtime-constant STRING function that
 * returns its argument and counts {@link Function#close()} calls. Tests use it to pin exact-once
 * closure of functions whose ownership moves between factories and cursors - for example the
 * SAMPLE BY timezone/offset/from/to parameters, which accept runtime-constant expressions.
 * Outside dev mode it folds to its constant argument, so it is inert in production.
 */
public class TestCloseCounterFunctionFactory implements RecordFreeFunctionFactory {
    // close() invocations across all instances since the last reset
    private static final AtomicInteger CLOSE_CALLS = new AtomicInteger();
    private static final ObjList<String> CLOSED_VALUES = new ObjList<>();
    // instances created in dev mode since the last reset
    private static final AtomicInteger CREATED = new AtomicInteger();
    private static final ObjList<String> CREATED_VALUES = new ObjList<>();
    // instances whose close() ran more than once; exact-once ownership keeps this at zero
    private static final AtomicInteger MULTI_CLOSED = new AtomicInteger();

    public static int closeCalls() {
        return CLOSE_CALLS.get();
    }

    public static int closeCalls(CharSequence value) {
        synchronized (CLOSED_VALUES) {
            int count = 0;
            for (int i = 0, n = CLOSED_VALUES.size(); i < n; i++) {
                if (Chars.equals(value, CLOSED_VALUES.getQuick(i))) {
                    count++;
                }
            }
            return count;
        }
    }

    public static int created() {
        return CREATED.get();
    }

    public static int created(CharSequence value) {
        synchronized (CREATED_VALUES) {
            int count = 0;
            for (int i = 0, n = CREATED_VALUES.size(); i < n; i++) {
                if (Chars.equals(value, CREATED_VALUES.getQuick(i))) {
                    count++;
                }
            }
            return count;
        }
    }

    public static int multiClosed() {
        return MULTI_CLOSED.get();
    }

    public static void reset() {
        CLOSE_CALLS.set(0);
        synchronized (CLOSED_VALUES) {
            CLOSED_VALUES.clear();
        }
        CREATED.set(0);
        synchronized (CREATED_VALUES) {
            CREATED_VALUES.clear();
        }
        MULTI_CLOSED.set(0);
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
        return ColumnType.STRING;
    }

    @Override
    public String getSignature() {
        return "test_close_counter(s)";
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
        final Function arg = args.getQuick(0);
        if (!configuration.isDevModeEnabled()) {
            return arg;
        }
        CREATED.incrementAndGet();
        final String value = Chars.toString(arg.getStrA(null));
        synchronized (CREATED_VALUES) {
            CREATED_VALUES.add(value);
        }
        return new Func(value);
    }

    private static class Func extends StrFunction implements RecordFreeFunctionFactory.Text {
        private final String value;
        private int closeCount;

        Func(String value) {
            this.value = value;
        }

        @Override
        public void close() {
            CLOSE_CALLS.incrementAndGet();
            synchronized (CLOSED_VALUES) {
                CLOSED_VALUES.add(value);
            }
            if (++closeCount > 1) {
                MULTI_CLOSED.incrementAndGet();
            }
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return getText(false);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return getText(true);
        }

        @Override
        public CharSequence getText(boolean secondary) {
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
            sink.val("test_close_counter('").val(value).val("')");
        }
    }
}
