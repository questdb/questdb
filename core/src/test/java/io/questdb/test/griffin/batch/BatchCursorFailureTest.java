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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.ExecutionState;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class BatchCursorFailureTest extends AbstractCairoTest {
    @Test
    public void testEvictionDuringFailedCursorOpen() throws Exception {
        checkEviction(true);
    }

    @Test
    public void testEvictionDuringFailedCursorRelease() throws Exception {
        checkEviction(false);
    }

    @Test
    public void testFailedExecutionStartReleasesRegistration() throws Exception {
        assertMemoryLeak(() -> {
            final IllegalStateException failure = new IllegalStateException("execution start");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select x from long_sequence(2)");
                 SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                     @Override
                     public ExecutionState getExecutionState() {
                         return ignored -> { throw failure; };
                     }
                 }) {
                context.with(sqlExecutionContext.getSecurityContext(), null);
                context.setQueryEngine(QueryEngine.BATCH);
                Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, () -> factory.getCursor(context)));
                final LongList ids = new LongList();
                engine.getQueryRegistry().getEntryIds(ids);
                try {
                    Assert.assertEquals(0, ids.size());
                    Assert.assertNull(context.getMemoryTracker());
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                } finally {
                    for (int i = 0; i < ids.size(); i++) {
                        engine.getQueryRegistry().unregister(ids.getQuick(i), context);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    @Test
    public void testPlanSplitFailedDiscardStillReleasesCompiledCode() throws Exception {
        // the plan's own execution fails to discard when the plan closes, and the plan still releases its reference
        // on the native code of its JIT filter
        assertMemoryLeak(() -> {
            final FaultFactory fault = new FaultFactory();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("cursor_fault", new ObjList<>(new FunctionFactoryDescriptor(fault)));
            execute("CREATE TABLE t AS (SELECT x id, (x % 100)::DOUBLE v FROM long_sequence(5_000))");
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JIT);
                final RecordCursorFactory factory = select("SELECT id, cursor_fault() f FROM t WHERE v > 97 AND id < 4_000");
                try {
                    Assert.assertTrue(factory.usesCompiledFilter());
                    Assert.assertEquals(idle + 1, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JIT));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(98, cursor.getRecord().getLong(0));
                    }
                    fault.owner = factory;
                } catch (Throwable th) {
                    Misc.free(factory, th);
                    throw th;
                }
                Assert.assertSame(fault.discard, Assert.assertThrows(IllegalStateException.class, factory::close));
                Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JIT));
            } finally {
                factories.remove("cursor_fault");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    private void checkEviction(boolean onOpen) throws Exception {
        assertMemoryLeak(() -> {
            final FaultFactory fault = new FaultFactory();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("cursor_fault", new ObjList<>(new FunctionFactoryDescriptor(fault)));
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select cursor_fault() from long_sequence(2)")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                fault.owner = factory;
                final IllegalStateException failure;
                if (onOpen) {
                    fault.failOpen = true;
                    failure = Assert.assertThrows(IllegalStateException.class, () -> factory.getCursor(sqlExecutionContext));
                } else {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        factory.close();
                        fault.failRelease = true;
                        failure = Assert.assertThrows(IllegalStateException.class, cursor::close);
                    }
                }
                Assert.assertSame(fault.primary, failure);
                Assert.assertArrayEquals(new Throwable[]{fault.discard}, failure.getSuppressed());
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            } finally {
                factories.remove("cursor_fault");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    private static final class FaultFactory implements RecordFreeFunctionFactory {
        private final IllegalStateException discard = new IllegalStateException("discard");
        private final IllegalStateException primary = new IllegalStateException("execution failure");
        private boolean failOpen;
        private boolean failRelease;
        private RecordCursorFactory owner;

        @Override
        public Constness getConstness() {
            return Constness.ROW;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.BOOLEAN;
        }

        @Override
        public String getSignature() {
            return "cursor_fault()";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            class Fault extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
                @Override
                public void close() {
                    if (owner != null) {
                        throw discard;
                    }
                }

                @Override
                public void cursorClosed() {
                    if (failRelease) {
                        throw primary;
                    }
                }

                @Override
                public boolean getBool() {
                    return true;
                }

                @Override
                public boolean getBool(Record rec) {
                    return true;
                }

                @Override
                public void init(SymbolTableSource source, SqlExecutionContext executionContext) {
                    if (failOpen) {
                        owner.close();
                        throw primary;
                    }
                }
            }
            return new Fault();
        }
    }
}
