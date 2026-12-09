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
    public void testAdaptiveSymbolPatternDeflatesJsonExtractResidual() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 8);
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try {
                final String pad = "p".repeat(128_000);
                final String hitJson = "{\"k\":\"hit\",\"p\":\"" + pad + "\"}";
                final String missJson = "{\"k\":\"miss\",\"p\":\"" + pad + "\"}";
                execute("CREATE TABLE sp (id INT, sym SYMBOL INDEX, j VARCHAR)");
                execute("INSERT INTO sp SELECT x::int, "
                        + "CASE WHEN x = 1 THEN 'rare_hit' ELSE 'common_' || (x % 5) END::symbol, "
                        + "CASE WHEN x % 8 = 1 THEN '" + hitJson + "' ELSE '" + missJson + "' END::varchar "
                        + "FROM long_sequence(256)");

                try (SqlCompiler compiler = engine.getSqlCompiler();
                     SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
                    BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                    ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);

                    // Selective pattern takes bitmap index route (FilteredRecordCursor);
                    // broad pattern takes parallel scan route (AsyncFilterAtom).
                    final String sql = "SELECT id FROM sp WHERE sym LIKE $1 AND json_extract(j, '$.k') = 'hit'";
                    bvs.setStr(0, "rare_%");
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    final long openParsersBefore = SimdJsonParser.getOpenCount();
                    final long openResultsBefore = SimdJsonResult.getOpenCount();
                    try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        // Run 1: selective index route
                        long parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                        long resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                        Assert.assertEquals(1L, countRows(factory, ctx));
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);

                        // Run 2: broad scan route (fallback to parallel AsyncFilterAtom)
                        bvs.setStr(0, "common_%");
                        parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                        resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                        Assert.assertEquals(31L, countRows(factory, ctx));
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);

                        // Run 3: back to selective index route
                        bvs.setStr(0, "rare_%");
                        parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                        resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                        Assert.assertEquals(1L, countRows(factory, ctx));
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testAmplifiedRightAndFullJoinDeflatesJsonExtractParallel() throws Exception {
        assertAmplifiedJoinDeflation(true);
    }

    @Test
    public void testAmplifiedRightAndFullJoinDeflatesJsonExtractSerial() throws Exception {
        assertAmplifiedJoinDeflation(false);
    }

    @Test
    public void testAsyncFilterAtomClearAfterCloseDoesNotResurrectEqSymMap() throws Exception {
        assertMemoryLeak(() -> {
            final long mapMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP);
            final EqSymFunctionFactory.Func ownerEq = new EqSymFunctionFactory.Func(
                    new SymbolColumn(0, true),
                    new SymbolColumn(1, true)
            );
            final EqSymFunctionFactory.Func workerEq = new EqSymFunctionFactory.Func(
                    new SymbolColumn(0, true),
                    new SymbolColumn(1, true)
            );
            final ObjList<Function> workerFilters = new ObjList<>();
            workerFilters.add(workerEq);
            final AsyncFilterAtom atom = new AsyncFilterAtom(
                    configuration,
                    ownerEq,
                    new IntHashSet(),
                    workerFilters,
                    new IntList(),
                    false
            );
            try {
                // Close atom (which closes workerEq) and ownerEq, then call clear().
                // clear() must not call cursorClosed() on already-closed filters, which would
                // resurrect DirectIntIntHashMap via restoreInitialCapacity().
                atom.close();
                ownerEq.close();
                atom.clear();
                Assert.assertEquals(mapMemBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP));
            } finally {
                Misc.free(atom);
                Misc.free(ownerEq);
            }
        });
    }

    @Test
    public void testAsyncFilterAtomInitFailureAndClearFailureFolding() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException worker1InitFailure = new RuntimeException("worker1 init failed");
            final TrackingFilter owner = new TrackingFilter();
            final TrackingFilter worker0 = new TrackingFilter();
            final TrackingFilter worker1 = new TrackingFilter();
            worker1.initFailure = worker1InitFailure;
            final TrackingFilter worker2 = new TrackingFilter();
            final ObjList<Function> workers = new ObjList<>();
            workers.add(worker0);
            workers.add(worker1);
            workers.add(worker2);

            final AsyncFilterAtom atom = new AsyncFilterAtom(
                    configuration,
                    owner,
                    new IntHashSet(),
                    workers,
                    new IntList(),
                    false
            );
            try {
                try {
                    atom.init(EMPTY_SYMBOL_TABLE_SOURCE, sqlExecutionContext);
                    Assert.fail("Expected init failure");
                } catch (RuntimeException e) {
                    Assert.assertSame(worker1InitFailure, e);
                }
                Assert.assertEquals(1, owner.cursorClosedCount);
                Assert.assertEquals(1, worker0.cursorClosedCount);
                Assert.assertEquals(1, worker1.cursorClosedCount);
                Assert.assertEquals(1, worker2.cursorClosedCount);
                Assert.assertNull(atom.getMemoryTracker());

                // Second clear() after failed init must be a no-op.
                atom.clear();
                Assert.assertEquals(1, owner.cursorClosedCount);
                Assert.assertEquals(1, worker0.cursorClosedCount);

                // Clear failure folding: every worker still gets cursorClosed().
                worker1.initFailure = null;
                atom.init(EMPTY_SYMBOL_TABLE_SOURCE, sqlExecutionContext);
                final RuntimeException ownerClearFailure = new RuntimeException("owner cursorClosed");
                final RuntimeException worker0ClearFailure = new RuntimeException("worker0 cursorClosed");
                owner.cursorClosedFailure = ownerClearFailure;
                worker0.cursorClosedFailure = worker0ClearFailure;
                try {
                    atom.clear();
                    Assert.fail("Expected clear failure");
                } catch (RuntimeException e) {
                    Assert.assertSame(ownerClearFailure, e);
                    Assert.assertArrayEquals(new Throwable[]{worker0ClearFailure}, e.getSuppressed());
                }
                Assert.assertEquals(2, owner.cursorClosedCount);
                Assert.assertEquals(2, worker0.cursorClosedCount);
                Assert.assertEquals(2, worker1.cursorClosedCount);
                Assert.assertEquals(2, worker2.cursorClosedCount);
            } finally {
                Misc.free(atom);
                Misc.free(owner);
            }
        });
    }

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
    public void testFilteredRecordCursorOfFailureDeflatesFilterWithoutDoubleClosingBase() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException initFailure = new RuntimeException("filter init failed");
            final RuntimeException cleanupFailure = new RuntimeException("filter cursorClosed failed");
            final AtomicInteger baseCloseCount = new AtomicInteger();
            final TrackingFilter filter = new TrackingFilter();
            filter.initFailure = initFailure;
            filter.cursorClosedFailure = cleanupFailure;

            final RecordCursorFactory baseFactory = new StubFactory(() -> new StubCursor() {
                @Override
                public void close() {
                    baseCloseCount.incrementAndGet();
                }
            });

            try (FilteredRecordCursorFactory factory = new FilteredRecordCursorFactory(baseFactory, filter)) {
                try {
                    factory.getCursor(sqlExecutionContext);
                    Assert.fail("Expected filter init failure");
                } catch (RuntimeException e) {
                    Assert.assertSame(initFailure, e);
                    Assert.assertArrayEquals(new Throwable[]{cleanupFailure}, e.getSuppressed());
                }
                Assert.assertEquals(1, baseCloseCount.get());
                Assert.assertEquals(1, filter.cursorClosedCount);

                // halfClose() after failed open must not double-close base or re-call cursorClosed.
                factory.halfClose();
                Assert.assertEquals(1, baseCloseCount.get());
                Assert.assertEquals(1, filter.cursorClosedCount);
            }
        });
    }

    @Test
    public void testHalfCloseDoesNotCallCursorClosedOnStolenFilter() throws Exception {
        assertMemoryLeak(() -> {
            final TrackingFilter serialFilter = new TrackingFilter();
            final RecordCursorFactory serialBase = new StubFactory(StubCursor::new);
            final FilteredRecordCursorFactory serialFactory = new FilteredRecordCursorFactory(serialBase, serialFilter);
            try {
                serialFactory.halfClose();
                Assert.assertEquals(0, serialFilter.cursorClosedCount);
            } finally {
                Misc.free(serialBase);
                Misc.free(serialFilter);
            }

            final TrackingFilter asyncFilter = new TrackingFilter();
            final TrackingFilter asyncWorker = new TrackingFilter();
            final ObjList<Function> asyncWorkers = new ObjList<>();
            asyncWorkers.add(asyncWorker);
            final RecordCursorFactory asyncBase = new StubFactory(StubCursor::new);
            final AsyncFilteredRecordCursorFactory asyncFactory = new AsyncFilteredRecordCursorFactory(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    asyncBase,
                    asyncFilter,
                    new IntHashSet(),
                    () -> null,
                    asyncWorkers,
                    ExpressionNode.FACTORY.newInstance(),
                    null,
                    0,
                    1,
                    false
            );
            try {
                asyncFactory.halfClose();
                Assert.assertEquals(0, asyncFilter.cursorClosedCount);
                Assert.assertEquals(0, asyncWorker.cursorClosedCount);
            } finally {
                Misc.free(asyncBase);
                Misc.free(asyncFilter);
            }

            final TrackingFilter jitFilter = new TrackingFilter();
            final TrackingFilter jitBind = new TrackingFilter();
            final ObjList<Function> jitBinds = new ObjList<>();
            jitBinds.add(jitBind);
            final CompiledFilter compiledFilter = new CompiledFilter();
            final CompiledCountOnlyFilter compiledCountOnly = new CompiledCountOnlyFilter();
            final RecordCursorFactory jitBase = new StubFactory(StubCursor::new);
            final AsyncJitFilteredRecordCursorFactory jitFactory = new AsyncJitFilteredRecordCursorFactory(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    jitBase,
                    jitBinds,
                    compiledFilter,
                    compiledCountOnly,
                    jitFilter,
                    new IntHashSet(),
                    () -> null,
                    null,
                    ExpressionNode.FACTORY.newInstance(),
                    null,
                    0,
                    1,
                    false
            );
            try {
                jitFactory.halfClose();
                Assert.assertEquals(0, jitFilter.cursorClosedCount);
                Assert.assertEquals(0, jitBind.cursorClosedCount);
            } finally {
                Misc.free(jitBase);
                Misc.free(jitFilter);
                Misc.free(compiledFilter);
                Misc.freeObjList(jitBinds);
            }
        });
    }

    @Test
    public void testRuntimeConstJsonExtractFilterDeflatesOnCursorClose() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 8);
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try {
                execute("CREATE TABLE jt AS (SELECT x::int id FROM long_sequence(128))");
                final String largeBindJson = "{\"n\":42,\"p\":\"" + "p".repeat(600_000) + "\"}";

                try (SqlCompiler compiler = engine.getSqlCompiler();
                     SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
                    ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                    ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                    bvs.setVarchar(0, new Utf8String(largeBindJson));

                    final String sql = "SELECT id FROM jt WHERE id = json_extract($1, '$.n')::int";
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    final long openParsersBefore = SimdJsonParser.getOpenCount();
                    final long openResultsBefore = SimdJsonResult.getOpenCount();
                    try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        for (int r = 0; r < 3; r++) {
                            final long parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                            final long resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                            Assert.assertEquals(1L, countRows(factory, ctx));
                            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                            assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);
                        }
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }
            } finally {
                pool.halt();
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

    private static void assertSimdJsonHandlesDeflated(
            long openParsersBefore,
            long openResultsBefore,
            long parserOpensBefore,
            long resultOpensBefore
    ) {
        Assert.assertTrue(
                "Expected at least one SimdJsonParser handle to be opened during execution",
                SimdJsonParser.getTotalOpenCount() > parserOpensBefore
        );
        Assert.assertTrue(
                "Expected at least one SimdJsonResult handle to be opened during execution",
                SimdJsonResult.getTotalOpenCount() > resultOpensBefore
        );
        Assert.assertEquals(
                "Expected 0 open SimdJsonParser handles after cursor close",
                openParsersBefore,
                SimdJsonParser.getOpenCount()
        );
        Assert.assertEquals(
                "Expected 0 open SimdJsonResult handles after cursor close",
                openResultsBefore,
                SimdJsonResult.getOpenCount()
        );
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

    private void assertAmplifiedJoinDeflation(boolean parallel) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, String.valueOf(parallel));
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 8);
        assertMemoryLeak(() -> {
            final int workers = parallel ? 4 : 1;
            final TestWorkerPool pool = parallel ? new TestWorkerPool(workers) : null;
            if (pool != null) {
                TestUtils.setupWorkerPool(pool, engine);
                pool.start();
            }
            try {
                final String pad = "p".repeat(600_000);
                final String hitJson = "{\"k\":\"hit\",\"n\":42,\"ts\":\"2024-01-01T00:00:00.000000Z\",\"p\":\"" + pad + "\"}";
                final String missJson = "{\"k\":\"miss\",\"n\":7,\"ts\":\"2024-01-02T00:00:00.000000Z\",\"p\":\"" + pad + "\"}";
                execute("CREATE TABLE a AS (SELECT x::int id, CASE WHEN x % 16 = 0 THEN '" + hitJson + "' ELSE '" + missJson + "' END::varchar j FROM long_sequence(128))");
                execute("CREATE TABLE b AS (SELECT x::int id FROM long_sequence(64))");
                execute("INSERT INTO b VALUES (999)");
                execute("CREATE TABLE c AS (SELECT x::int id FROM long_sequence(4))");
                execute("CREATE TABLE d AS (SELECT x::int id FROM long_sequence(64))");

                try (SqlCompiler compiler = engine.getSqlCompiler();
                     SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, workers)) {
                    BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                    ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);

                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT id FROM a WHERE json_extract(j, '$.k') = 'hit'",
                            null, null, null, 8L);
                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT a.id, b.id, c.id FROM a CROSS JOIN c RIGHT JOIN b ON a.id = b.id WHERE json_extract(a.j, '$.k') = 'hit'",
                            null, null, null, 16L);
                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT a.id, b.id, c.id FROM a CROSS JOIN c FULL JOIN b ON a.id = b.id WHERE json_extract(a.j, '$.k') = 'hit'",
                            null, null, null, 32L);
                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT a.id, b.id, c.id FROM a CROSS JOIN c RIGHT JOIN b ON a.id = b.id WHERE json_extract(a.j, '$.k') = $1",
                            "hit", null, null, 16L);
                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT a.id, b.id, c.id FROM a CROSS JOIN c FULL JOIN b ON a.id = b.id WHERE json_extract(a.j, '$.k') = $1",
                            "hit", null, null, 32L);
                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT a.id, b.id, c.id FROM a CROSS JOIN c RIGHT JOIN b ON a.id = b.id WHERE json_extract(a.j, '$.n')::long = $1",
                            null, 42L, null, 16L);
                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT a.id, b.id, c.id FROM a CROSS JOIN c RIGHT JOIN b ON a.id = b.id WHERE json_extract(a.j, '$.ts')::timestamp = $1",
                            null, null, 1704067200000000L, 16L);
                    assertQueryDeflates(compiler, ctx, bvs,
                            "SELECT a.id, b.id, c.id, d.id FROM a CROSS JOIN c RIGHT JOIN b ON a.id = b.id RIGHT JOIN d ON a.id = d.id WHERE json_extract(a.j, '$.k') = $1",
                            "hit", null, null, 16L);

                    // Verify ConditionalScanFilterRecordCursorFactory branch switching ($1: 'hit' -> NULL -> 'hit')
                    // stays accurate and deflates cleanly after every open.
                    bvs.clear();
                    bvs.setVarchar(0, new Utf8String("hit"));
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    final long openParsersBefore = SimdJsonParser.getOpenCount();
                    final long openResultsBefore = SimdJsonResult.getOpenCount();
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT a.id, b.id, c.id FROM a CROSS JOIN c RIGHT JOIN b ON a.id = b.id WHERE json_extract(a.j, '$.k') = $1",
                            ctx
                    ).getRecordCursorFactory()) {
                        long parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                        long resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                        Assert.assertEquals(16L, countRows(factory, ctx));
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);

                        // NULL bind passes probe (NULL = NULL), taking the unfiltered scan branch
                        // so the unmatched b row (id=999) survives NULL-extended.
                        bvs.setVarchar(0, null);
                        parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                        resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                        Assert.assertEquals(1L, countRows(factory, ctx));
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);

                        bvs.setVarchar(0, new Utf8String("hit"));
                        parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                        resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                        Assert.assertEquals(16L, countRows(factory, ctx));
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }
            } finally {
                if (pool != null) {
                    pool.halt();
                }
            }
        });
    }

    private static void assertQueryDeflates(
            SqlCompiler compiler,
            SqlExecutionContextImpl ctx,
            BindVariableServiceImpl bvs,
            String sql,
            String bindVarchar,
            Long bindLong,
            Long bindTs,
            long expectedRows
    ) throws Exception {
        bvs.clear();
        if (bindVarchar != null) {
            bvs.setVarchar(0, new Utf8String(bindVarchar));
        } else if (bindLong != null) {
            bvs.setLong(0, bindLong);
        } else if (bindTs != null) {
            bvs.setTimestamp(0, bindTs);
        }

        final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
        final long openParsersBefore = SimdJsonParser.getOpenCount();
        final long openResultsBefore = SimdJsonResult.getOpenCount();
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            for (int r = 0; r < 4; r++) {
                final long parserOpensBefore = SimdJsonParser.getTotalOpenCount();
                final long resultOpensBefore = SimdJsonResult.getTotalOpenCount();
                Assert.assertEquals(sql, expectedRows, countRows(factory, ctx));
                Assert.assertEquals(
                        "Idle factory should retain 0 NATIVE_DIRECT_UTF8_SINK bytes for: " + sql,
                        0L,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore
                );
                assertSimdJsonHandlesDeflated(openParsersBefore, openResultsBefore, parserOpensBefore, resultOpensBefore);
            }
        }
        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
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
