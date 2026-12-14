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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.eq.EqSymFunctionFactory;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.json.SimdJsonResult;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class FilterCursorClosedDeflationTest extends AbstractCairoTest {

    @Test
    public void testAsyncJitFilterAtomInitFailureDeflatesBindVarsAndFilters() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException bindInitFailure = new RuntimeException("bindVar init failed");
            final TrackingFilter owner = new TrackingFilter();
            final TrackingFilter worker = new TrackingFilter();
            final TrackingFilter bind0 = new TrackingFilter();
            final TrackingFilter bind1 = new TrackingFilter();
            bind1.initFailure = bindInitFailure;
            final ObjList<Function> workers = new ObjList<>();
            workers.add(worker);
            final ObjList<Function> bindVars = new ObjList<>();
            bindVars.add(bind0);
            bindVars.add(bind1);
            final MemoryCARW bindVarMemory = Vm.getCARWInstance(1024, 1, MemoryTag.NATIVE_JIT);

            final AsyncJitFilteredRecordCursorFactory.AsyncJitFilterAtom atom =
                    new AsyncJitFilteredRecordCursorFactory.AsyncJitFilterAtom(
                            configuration,
                            owner,
                            new IntHashSet(),
                            workers,
                            null,
                            null,
                            bindVarMemory,
                            bindVars,
                            new IntList(),
                            false
                    );
            try {
                // Normal init -> clear deflates owner, worker, and every bindVar function.
                bind1.initFailure = null;
                atom.init(EMPTY_SYMBOL_TABLE_SOURCE, sqlExecutionContext);
                atom.clear();
                Assert.assertEquals(1, owner.cursorClosedCount);
                Assert.assertEquals(1, worker.cursorClosedCount);
                Assert.assertEquals(1, bind0.cursorClosedCount);
                Assert.assertEquals(1, bind1.cursorClosedCount);

                // Init failure in bindVarFunctions deflates filters AND bindVars.
                bind1.initFailure = bindInitFailure;
                try {
                    atom.init(EMPTY_SYMBOL_TABLE_SOURCE, sqlExecutionContext);
                    Assert.fail("Expected bindVar init failure");
                } catch (RuntimeException e) {
                    Assert.assertSame(bindInitFailure, e);
                }
                Assert.assertEquals(2, owner.cursorClosedCount);
                Assert.assertEquals(2, worker.cursorClosedCount);
                Assert.assertEquals(2, bind0.cursorClosedCount);
                Assert.assertEquals(2, bind1.cursorClosedCount);

                // Subsequent clear() is a no-op.
                atom.clear();
                Assert.assertEquals(2, owner.cursorClosedCount);
                Assert.assertEquals(2, bind0.cursorClosedCount);
            } finally {
                Misc.free(atom);
                Misc.free(owner);
                Misc.freeObjList(bindVars);
                Misc.free(bindVarMemory);
            }
        });
    }

    @Test
    public void testFilteredRecordCursorCloseFoldsFailuresAndDoubleCloseIsNoOp() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException baseCloseFailure = new RuntimeException("base close failed");
            final RuntimeException filterCloseFailure = new RuntimeException("filter cursorClosed failed");
            final AtomicInteger baseCloseCount = new AtomicInteger();
            final TrackingFilter filter = new TrackingFilter();
            filter.cursorClosedFailure = filterCloseFailure;

            final RecordCursorFactory baseFactory = new StubFactory(() -> new StubCursor() {
                @Override
                public void close() {
                    baseCloseCount.incrementAndGet();
                    throw baseCloseFailure;
                }
            });

            try (FilteredRecordCursorFactory factory = new FilteredRecordCursorFactory(baseFactory, filter)) {
                final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                try {
                    cursor.close();
                    Assert.fail("Expected base close failure");
                } catch (RuntimeException e) {
                    Assert.assertSame(baseCloseFailure, e);
                    Assert.assertArrayEquals(new Throwable[]{filterCloseFailure}, e.getSuppressed());
                }
                Assert.assertEquals(1, baseCloseCount.get());
                Assert.assertEquals(1, filter.cursorClosedCount);

                // Second close() must be a no-op (must not re-close base or re-call cursorClosed).
                cursor.close();
                Assert.assertEquals(1, baseCloseCount.get());
                Assert.assertEquals(1, filter.cursorClosedCount);
            }
        });
    }

    @Test
    public void testToTopDoesNotCallCursorClosed() throws Exception {
        assertMemoryLeak(() -> {
            final TrackingFilter filter = new TrackingFilter();
            final RecordCursorFactory baseFactory = new StubFactory(StubCursor::new);
            try (FilteredRecordCursorFactory factory = new FilteredRecordCursorFactory(baseFactory, filter)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.toTop();
                    cursor.toTop();
                    Assert.assertEquals(0, filter.cursorClosedCount);
                }
                Assert.assertEquals(1, filter.cursorClosedCount);
            }
        });
    }

    private static long countRows(RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        long rows = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                cursor.getRecord().getInt(0);
                rows++;
            }
        }
        return rows;
    }

    private static final SymbolTableSource EMPTY_SYMBOL_TABLE_SOURCE = new SymbolTableSource() {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }
    };

    private interface CursorSupplier {
        RecordCursor get();
    }

    private static class StubCursor implements RecordCursor {
        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return null;
        }

        @Override
        public Record getRecordB() {
            return null;
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public void toTop() {
        }
    }

    private static final class StubFactory extends AbstractRecordCursorFactory {
        private final CursorSupplier supplier;

        private StubFactory(CursorSupplier supplier) {
            super(new GenericRecordMetadata());
            this.supplier = supplier;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            return supplier.get();
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("stub");
        }
    }

    private static final class TrackingFilter extends BooleanFunction {
        int cursorClosedCount;
        RuntimeException cursorClosedFailure;
        RuntimeException initFailure;

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
            if (cursorClosedFailure != null) {
                throw cursorClosedFailure;
            }
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (initFailure != null) {
                throw initFailure;
            }
        }
    }
}
