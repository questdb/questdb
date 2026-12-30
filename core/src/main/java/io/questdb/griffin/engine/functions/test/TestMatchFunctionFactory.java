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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

import java.util.concurrent.atomic.AtomicInteger;

public class TestMatchFunctionFactory implements RecordFreeFunctionFactory {

    private static final Counts BATCH = new Counts();
    private static final Counts LEGACY = new Counts();
    private static final String SIGNATURE = "test_match()";

    /**
     * Whether the engines used the functions as they should: legacy, and, where the engine axis ran it too, the batch
     * engine, which opens a function for each execution, never rewinds it, as a rewind of its cursor is a further
     * execution, and closes it once.
     */
    public static boolean assertAPI(SqlExecutionContext executionContext) {
        final boolean isBatch = executionContext.getQueryEngine() == QueryEngine.BATCH;
        final boolean isLegacyUntouched = LEGACY.created.get() == 0 && LEGACY.opened.get() == 0
                && LEGACY.closed.get() == 0 && LEGACY.rewound.get() == 0;
        final boolean isLegacyOk = isLegacyUntouched ? isBatch : isLegacyApiOk(executionContext);
        final boolean isBatchOk = BATCH.closed.get() == BATCH.created.get()
                && BATCH.opened.get() >= BATCH.created.get()
                && BATCH.rewound.get() == 0
                && (!isBatch || BATCH.created.get() > 0);
        return isLegacyOk && isBatchOk;
    }

    public static void clear() {
        BATCH.clear();
        LEGACY.clear();
    }

    public static int getCloseCount() {
        return LEGACY.closed.get() + BATCH.closed.get();
    }

    public static int getOpenCounter() {
        return LEGACY.opened.get() + BATCH.opened.get();
    }

    public static int getTopCounter() {
        return LEGACY.rewound.get() + BATCH.rewound.get();
    }

    public static boolean isClosed() {
        return getCloseCount() == 1;
    }

    private static boolean isLegacyApiOk(SqlExecutionContext executionContext) {
        final int closed = LEGACY.closed.get();
        return LEGACY.opened.get() > 0 && LEGACY.opened.get() >= closed && LEGACY.rewound.get() > 0
                // consider both single-threaded and parallel filter cases
                && (closed == 1 || closed == executionContext.getSharedQueryWorkerCount() + 1);
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        return new TestMatchFunction(sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? BATCH : LEGACY);
    }

    /**
     * What an engine did with the functions it created.
     */
    private static class Counts {
        final AtomicInteger closed = new AtomicInteger();
        final AtomicInteger created = new AtomicInteger();
        final AtomicInteger opened = new AtomicInteger();
        final AtomicInteger rewound = new AtomicInteger();

        void clear() {
            closed.set(0);
            created.set(0);
            opened.set(0);
            rewound.set(0);
        }
    }

    private static class TestMatchFunction extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
        private final Counts counts;

        TestMatchFunction(Counts counts) {
            this.counts = counts;
            counts.created.incrementAndGet();
        }

        @Override
        public void close() {
            counts.closed.incrementAndGet();
        }

        @Override
        public boolean getBool(Record rec) {
            return getBool();
        }

        @Override
        public boolean getBool() {
            return true;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext sqlExecutionContext) {
            counts.opened.incrementAndGet();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(SIGNATURE);
        }

        @Override
        public void toTop() {
            assert counts.opened.get() > 0;
            counts.rewound.incrementAndGet();
        }
    }
}
