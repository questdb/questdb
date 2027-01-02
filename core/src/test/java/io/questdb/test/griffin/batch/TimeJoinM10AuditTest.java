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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.join.PhysicalHorizonJoin;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Integration tests covering M10 temporal join audit fixes: mixed-precision SPLICE outside the
 * 64-bit nanosecond range (C1), dictionaries-only right tables for filtered SPLICE and
 * EXCLUDE PREVAILING WINDOW JOIN (H5), SpliceInput.rowBound with null leftBuild (M5),
 * multi-table HORIZON JOIN shared HorizonSpec & partial enterStep unwind (M6, M8),
 * MARKOUT JOIN immediate stop on failed offset batch (M7), and aligned NULL_TIME handling
 * across SPLICE physical modes (L7).
 */
public class TimeJoinM10AuditTest extends AbstractCairoTest {

    @Test
    public void testFilteredSpliceAndExcludePrevailingWindowDictionariesOnly() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);

        final TestWorkerPool pool = new TestWorkerPool("m10-h5", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE l AS (
                            SELECT x::INT id, ('k' || (x % 7))::SYMBOL sym, (x * 2)::LONG v,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(3_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                engine.execute("""
                        CREATE TABLE r AS (
                            SELECT x::INT id, ('k' || (x % 7))::SYMBOL sym, (x * 3)::LONG v,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000 + 500_000)::TIMESTAMP ts
                            FROM long_sequence(3_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

                for (boolean isParquet : new boolean[]{false, true}) {
                    if (isParquet) {
                        engine.execute("ALTER TABLE l CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                        engine.execute("ALTER TABLE r CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    }
                    // H5: Filtered SPLICE JOIN (right side table with symbol + value filter -> dictionariesOnly).
                    final String spliceSql = """
                            SELECT l.id, l.sym, r.id rid, r.v
                            FROM l
                            SPLICE JOIN (r WHERE sym IN ('k1', 'k3', 'k5') AND v % 2 = 0) r ON (sym)""";
                    TestUtils.assertEquals("splice parquet=" + isParquet, expectedFilteredSplice(), runBatchSql(compiler, context, spliceSql));

                    // H5: Filtered WINDOW JOIN EXCLUDE PREVAILING (right side table -> dictionariesOnly).
                    final String windowSql = """
                            SELECT l.id, count(r.id) c, sum(r.v) s
                            FROM l
                            WINDOW JOIN (r WHERE sym IN ('k1', 'k3', 'k5') AND v % 2 = 0) r ON (sym)
                            RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING""";
                    TestUtils.assertEquals("window parquet=" + isParquet, expectedFilteredWindowJoin(), runBatchSql(compiler, context, windowSql));

                    // M5: table SPLICE subquery (leftTable != null, leftBuild == null, rightBuild != null).
                    final String tableSpliceSubq = """
                            SELECT l.id, l.sym, s.id sid, s.v
                            FROM l
                            SPLICE JOIN (SELECT id, sym, v + 1 v, ts FROM r WHERE id % 3 = 0) s ON (sym)""";
                    TestUtils.assertEquals("table-splice-subq parquet=" + isParquet, expectedTableSpliceSubq(), runBatchSql(compiler, context, tableSpliceSubq));
                }
            }, configuration, LOG));
        } finally {
            pool.halt();
        }
    }

    @Test
    public void testMarkoutStopsImmediatelyOnFailedOffsetBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT x id, ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // Batch 1 of offsets fails on row 10 while master fails on row 1; Markout Horizon Join
            // drains offsets first and must report the offset failure without executing master.
            final String sql = """
                    SELECT /*+ markout_horizon(t o) */ t.id, o.off, t.ts + o.off ht
                    FROM (m WHERE (id * 100_000)::DECIMAL(2, 0) > 0) t
                    CROSS JOIN (
                        SELECT x * 1_000 off
                        FROM long_sequence(6_000)
                        WHERE x < 10 OR (x * 100_000)::DECIMAL(2, 0) > 0
                    ) o
                    ORDER BY t.ts + o.off""";
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Markout Horizon Join");
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        Assert.assertNotNull(cursor.getRecord());
                    }
                    Assert.fail("expected offset conversion failure");
                } catch (CairoException | ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testMixedPrecisionSpliceOutsideNanosecondRange() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);

        final TestWorkerPool pool = new TestWorkerPool("m10-c1", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                // Part A: Microsecond timestamps spanning before 1677-09-21 (min i64 ns), inside [1677, 2262],
                // and after 2262-04-11 (max i64 ns) stored in a non-designated timestamp column `ev` (QuestDB
                // disallows designated timestamps before 1970-01-01, while non-designated TIMESTAMP columns and
                // post-2262 designated timestamps are both supported).
                engine.execute("CREATE TABLE t_us (id INT, k SYMBOL, dt TIMESTAMP, ev TIMESTAMP) TIMESTAMP(dt) PARTITION BY YEAR", context);
                engine.execute("""
                        INSERT INTO t_us VALUES
                            (1, 'a', '2020-01-01T00:00:00.000000Z', '1500-01-01T00:00:00.000000Z'),
                            (2, 'b', '2020-06-01T00:00:00.000000Z', '1500-06-01T00:00:00.000000Z'),
                            (3, 'a', '2021-01-01T00:00:00.000000Z', '1677-01-01T00:00:00.000000Z'),
                            (4, 'a', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                            (5, 'b', '2024-01-01T00:00:01.000000Z', '2024-01-01T00:00:01.000000Z'),
                            (6, 'a', '2024-01-01T00:00:02.000000Z', '2024-01-01T00:00:02.000000Z'),
                            (7, 'a', '2300-01-01T00:00:00.000000Z', '2300-01-01T00:00:00.000000Z'),
                            (8, 'b', '2400-01-01T00:00:00.000000Z', '2400-01-01T00:00:00.000000Z'),
                            (9, 'a', '2500-01-01T00:00:00.000000Z', '2500-01-01T00:00:00.000000Z')""", context);
                engine.execute("CREATE TABLE t_ns (id INT, k SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR", context);
                engine.execute("""
                        INSERT INTO t_ns VALUES
                            (10, 'a', '1970-01-01T00:00:00.000000500Z'),
                            (11, 'b', '2024-01-01T00:00:00.000000000Z'),
                            (12, 'a', '2024-01-01T00:00:00.000000000Z'),
                            (13, 'a', '2024-01-01T00:00:01.000000250Z'),
                            (14, 'b', '2200-01-01T00:00:00.000000750Z')""", context);

                // Independent expected rows for unkeyed (t_us TIMESTAMP(ev)) SPLICE JOIN t_ns (exact total order in i128 ns):
                // 1500-01-01 (1, null)
                // 1500-06-01 (2, null)
                // 1677-01-01 (3, null)
                // 1970-01-01.000000500 (3, 10)
                // 2024-01-01T00:00:00.000000 (4, 11), (4, 12)  [tie at exact microsecond!]
                // 2024-01-01T00:00:01.000000 (5, 12)
                // 2024-01-01T00:00:01.000000250 (5, 13)
                // 2024-01-01T00:00:02.000000 (6, 13)
                // 2200-01-01T00:00:00.000000750 (6, 14)
                // 2300-01-01 (7, 14)
                // 2400-01-01 (8, 14)
                // 2500-01-01 (9, 14)
                final String expectedUnkeyedUsNs = """
                        lid\trid
                        1\tnull
                        2\tnull
                        3\tnull
                        3\t10
                        4\t11
                        4\t12
                        5\t12
                        5\t13
                        6\t13
                        6\t14
                        7\t14
                        8\t14
                        9\t14
                        """;
                // Reverse direction: t_ns SPLICE JOIN (t_us TIMESTAMP(ev))
                final String expectedUnkeyedNsUs = """
                        lid\trid
                        null\t1
                        null\t2
                        null\t3
                        10\t3
                        11\t4
                        12\t4
                        12\t5
                        13\t5
                        13\t6
                        14\t6
                        14\t7
                        14\t8
                        14\t9
                        """;
                // Keyed ON (k):
                final String expectedKeyedUsNs = """
                        lid\trid
                        1\tnull
                        2\tnull
                        3\tnull
                        3\t10
                        2\t11
                        4\t12
                        5\t11
                        4\t13
                        6\t13
                        5\t14
                        7\t13
                        8\t14
                        9\t13
                        """;
                // Designated-timestamp post-2262 table SPLICE (rows 4..9 of t_us using designated `dt`):
                final String expectedPost2262Designated = """
                        lid\trid
                        null\t10
                        4\t11
                        4\t12
                        5\t12
                        5\t13
                        6\t13
                        6\t14
                        7\t14
                        8\t14
                        9\t14
                        """;

                for (boolean isParquet : new boolean[]{false, true}) {
                    if (isParquet) {
                        engine.execute("ALTER TABLE t_us CONVERT PARTITION TO PARQUET WHERE dt >= '2020-01-01'", context);
                        engine.execute("ALTER TABLE t_ns CONVERT PARTITION TO PARQUET WHERE ts >= '1970-01-01'", context);
                    }
                    // Table SPLICE Table (parallel & serial), plus Subquery SPLICE Subquery (SpliceStore).
                    final String[] unkeyedUsNsQueries = {
                            "SELECT l.id lid, r.id rid FROM (t_us TIMESTAMP(ev)) l SPLICE JOIN t_ns r",
                            "SELECT /*+ parallel(1) */ l.id lid, r.id rid FROM (t_us TIMESTAMP(ev)) l SPLICE JOIN t_ns r",
                            "SELECT l.id lid, r.id rid FROM ((SELECT id, k, ev FROM t_us WHERE id > 0) TIMESTAMP(ev)) l SPLICE JOIN (SELECT id, k, ts FROM t_ns WHERE id > 0) r",
                    };
                    for (String q : unkeyedUsNsQueries) {
                        TestUtils.assertEquals(q + " parquet=" + isParquet, expectedUnkeyedUsNs,
                                runBatchSql(compiler, context, q));
                    }
                    final String[] unkeyedNsUsQueries = {
                            "SELECT l.id lid, r.id rid FROM t_ns l SPLICE JOIN (t_us TIMESTAMP(ev)) r",
                            "SELECT /*+ parallel(1) */ l.id lid, r.id rid FROM t_ns l SPLICE JOIN (t_us TIMESTAMP(ev)) r",
                            "SELECT l.id lid, r.id rid FROM (SELECT id, k, ts FROM t_ns WHERE id > 0) l SPLICE JOIN ((SELECT id, k, ev FROM t_us WHERE id > 0) TIMESTAMP(ev)) r",
                    };
                    for (String q : unkeyedNsUsQueries) {
                        TestUtils.assertEquals(q + " parquet=" + isParquet, expectedUnkeyedNsUs,
                                runBatchSql(compiler, context, q));
                    }
                    final String[] keyedUsNsQueries = {
                            "SELECT l.id lid, r.id rid FROM (t_us TIMESTAMP(ev)) l SPLICE JOIN t_ns r ON (k)",
                            "SELECT /*+ parallel(1) */ l.id lid, r.id rid FROM (t_us TIMESTAMP(ev)) l SPLICE JOIN t_ns r ON (k)",
                            "SELECT l.id lid, r.id rid FROM ((SELECT id, k, ev FROM t_us WHERE id > 0) TIMESTAMP(ev)) l SPLICE JOIN (SELECT id, k, ts FROM t_ns WHERE id > 0) r ON (k)",
                    };
                    for (String q : keyedUsNsQueries) {
                        TestUtils.assertEquals(q + " parquet=" + isParquet, expectedKeyedUsNs,
                                runBatchSql(compiler, context, q));
                    }
                    // Also verify direct designated-timestamp table with post-2262 partitions.
                    TestUtils.assertEquals("designated post-2262 parquet=" + isParquet, expectedPost2262Designated,
                            runBatchSql(compiler, context, "SELECT l.id lid, r.id rid FROM (t_us WHERE id >= 4) l SPLICE JOIN t_ns r"));
                }

                // Multi-range stress: hundreds of rows before 1677 and after 2262 interleaved with in-range
                // TIMESTAMP_NS rows so TimeRanges creates multiple ranges with borders outside [1677, 2262].
                engine.execute("""
                        CREATE TABLE big_us AS (
                            SELECT x::INT id, ('k' || (x % 5))::SYMBOL k,
                                   ('2020-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP dt,
                                   CASE
                                       WHEN x <= 400 THEN ('1550-01-01'::TIMESTAMP + x * 86_400_000_000L)::TIMESTAMP
                                       WHEN x <= 800 THEN ('2024-01-01'::TIMESTAMP + (x - 400) * 1_000_000L)::TIMESTAMP
                                       ELSE ('2350-01-01'::TIMESTAMP + (x - 800) * 86_400_000_000L)::TIMESTAMP
                                   END ev
                            FROM long_sequence(1_200)
                        ) TIMESTAMP(dt) PARTITION BY DAY""", context);
                engine.execute("""
                        CREATE TABLE big_ns AS (
                            SELECT x::INT id, ('k' || (x % 5))::SYMBOL k,
                                   ('2024-01-01'::TIMESTAMP_NS + x * 1_000_000_000L + 250L)::TIMESTAMP_NS ts
                            FROM long_sequence(400)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                final String parallelSql = "SELECT l.id lid, r.id rid FROM (big_us TIMESTAMP(ev)) l SPLICE JOIN big_ns r ON (k)";
                final String serialSql = "SELECT /*+ parallel(1) */ l.id lid, r.id rid FROM (big_us TIMESTAMP(ev)) l SPLICE JOIN big_ns r ON (k)";
                final String storeSql = "SELECT l.id lid, r.id rid FROM ((SELECT id, k, ev FROM big_us WHERE id > 0) TIMESTAMP(ev)) l SPLICE JOIN (SELECT * FROM big_ns WHERE id > 0) r ON (k)";
                final String expectedBigMixed = expectedBigMixedSplice();
                TestUtils.assertEquals("serial big mixed", expectedBigMixed, runBatchSql(compiler, context, serialSql));
                TestUtils.assertEquals("parallel big mixed", expectedBigMixed, runBatchSql(compiler, context, parallelSql));
                TestUtils.assertEquals("store big mixed", expectedBigMixed, runBatchSql(compiler, context, storeSql));
            }, configuration, LOG));
        } finally {
            pool.halt();
        }
    }

    @Test
    public void testHorizonDriverDoubleClosePreservesSiblingSharedSpec() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata master = new GenericRecordMetadata();
            master.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            master.setTimestampIndex(0);
            final LongList offsets = new LongList();
            offsets.add(0L);
            final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
            final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
            final ExecutionScope scope = new ExecutionScope(2, null, instantiator, null, sqlExecutionContext, new ObjList<>(), new ObjList<>());
            final long specMemBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM);
            try (PhysicalHorizonJoin physical = new PhysicalHorizonJoin(master, 1, offsets, new ObjList<>())) {
                final BatchOperator driver0 = physical.newInstance(scope, 0);
                final BatchOperator driver1 = physical.newInstance(scope, 1);
                try {
                    final long afterBuild = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM);
                    Assert.assertTrue("expected shared HorizonSpec native allocation", afterBuild > specMemBaseline);

                    // Double-closing driver0 must decrement SharedSpec.refs only once, leaving sibling driver1's spec live.
                    driver0.close();
                    driver0.close();
                    Assert.assertEquals("double-close on driver0 must not destroy sibling's HorizonSpec",
                            afterBuild, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM));

                    // Sibling driver1 must still be able to open its native HorizonDriver against the live shared spec.
                    final SymbolTableSource emptySymbols = new SymbolTableSource() {
                        @Override
                        public SymbolTable getSymbolTable(int columnIndex) {
                            return null;
                        }

                        @Override
                        public SymbolTable newSymbolTable(int columnIndex) {
                            return null;
                        }
                    };
                    try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                        driver1.beginOpen(emptySymbols, 0, open);
                    }
                } finally {
                    driver1.close();
                    driver1.close();
                }
                Assert.assertEquals("shared HorizonSpec must be freed cleanly once last driver closes",
                        specMemBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM));
            }
        });
    }

    @Test
    public void testMultiTableHorizonSharedSpecAndOomRecovery() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);

        final TestWorkerPool pool = new TestWorkerPool("m10-m6-m8", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE m AS (
                            SELECT x::INT id, ('k' || (x % 9))::SYMBOL k,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                engine.execute("""
                        CREATE TABLE s1 AS (
                            SELECT x::INT id, ('k' || (x % 9))::SYMBOL k, (x * 5)::LONG v1,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000 + 200_000)::TIMESTAMP ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                engine.execute("""
                        CREATE TABLE s2 AS (
                            SELECT x::INT id, ('k' || (x % 9))::SYMBOL k, (x * 7)::LONG v2,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000 + 400_000)::TIMESTAMP ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

                final String sql = """
                        SELECT m.id, h.offset, s1.v1, s2.v2
                        FROM m
                        HORIZON JOIN s1 ON (k)
                        HORIZON JOIN s2 ON (k)
                        LIST (-5s, 0s, 5s) AS h""";
                final String expected = expectedMultiTableHorizon();

                final QueryEngine prev = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Repeated executions reuse the shared HorizonSpec cleanly across all 4 drivers.
                    for (int pass = 0; pass < 3; pass++) {
                        TestUtils.assertEquals("pass " + pass, expected, runFactory(factory, context));
                    }

                    // Tight memory limit OOM must unwind cleanly with zero tracker leak and allow recovery.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L * 1024);
                    try (
                            MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                            SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 4)
                    ) {
                        oomCtx.with(context.getSecurityContext(), null, null, -1, null);
                        oomCtx.setMemoryTracker(tracker);
                        oomCtx.setQueryEngine(QueryEngine.BATCH);
                        boolean isOom = false;
                        try {
                            runFactory(factory, oomCtx);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                            isOom = true;
                        }
                        Assert.assertTrue("expected OOM on tight limit", isOom);
                        Assert.assertEquals("tracker leaked after OOM", 0, tracker.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    TestUtils.assertEquals("recovery after OOM", expected, runFactory(factory, context));
                } finally {
                    context.setQueryEngine(prev);
                }
            }, configuration, LOG));
        } finally {
            pool.halt();
        }
    }

    @Test
    public void testSpliceNullTimestampAlignmentAcrossModes() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);

        final TestWorkerPool pool = new TestWorkerPool("m10-l7", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                // Tables with a nullable non-designated timestamp column `ev` containing leading NULLs
                // followed by ascending timestamps, spanning multiple frames so Range 0 vs Range 1+ runs.
                engine.execute("""
                        CREATE TABLE nl AS (
                            SELECT x::INT id, ('k' || (x % 3))::SYMBOL k,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts,
                                   CASE WHEN x <= 5 THEN NULL::TIMESTAMP ELSE ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP END ev
                            FROM long_sequence(600)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                engine.execute("""
                        CREATE TABLE nr AS (
                            SELECT x::INT id, ('k' || (x % 3))::SYMBOL k,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts,
                                   CASE WHEN x <= 4 THEN NULL::TIMESTAMP ELSE ('2024-01-01'::TIMESTAMP + x * 1_000_000 + 500_000)::TIMESTAMP END ev
                            FROM long_sequence(600)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                final String tableTable = "SELECT l.id lid, r.id rid FROM (nl TIMESTAMP(ev)) l SPLICE JOIN (nr TIMESTAMP(ev)) r ON (k)";
                final String serialSql = "SELECT /*+ parallel(1) */ l.id lid, r.id rid FROM (nl TIMESTAMP(ev)) l SPLICE JOIN (nr TIMESTAMP(ev)) r ON (k)";
                final String tableSubq = "SELECT l.id lid, r.id rid FROM (nl TIMESTAMP(ev)) l SPLICE JOIN ((SELECT id, k, ev FROM nr WHERE id > 0) TIMESTAMP(ev)) r ON (k)";
                final String subqTable = "SELECT l.id lid, r.id rid FROM ((SELECT id, k, ev FROM nl WHERE id > 0) TIMESTAMP(ev)) l SPLICE JOIN (nr TIMESTAMP(ev)) r ON (k)";
                final String subqSubq = "SELECT l.id lid, r.id rid FROM ((SELECT id, k, ev FROM nl WHERE id > 0) TIMESTAMP(ev)) l SPLICE JOIN ((SELECT id, k, ev FROM nr WHERE id > 0) TIMESTAMP(ev)) r ON (k)";

                final String expected = expectedSpliceNullAlignment();
                TestUtils.assertEquals("table-table", expected, runBatchSql(compiler, context, tableTable));
                TestUtils.assertEquals("serial", expected, runBatchSql(compiler, context, serialSql));
                TestUtils.assertEquals("table-subq", expected, runBatchSql(compiler, context, tableSubq));
                TestUtils.assertEquals("subq-table", expected, runBatchSql(compiler, context, subqTable));
                TestUtils.assertEquals("subq-subq", expected, runBatchSql(compiler, context, subqSubq));
            }, configuration, LOG));
        } finally {
            pool.halt();
        }
    }

    private static String expectedBigMixedSplice() {
        final StringBuilder sb = new StringBuilder("lid\trid\n");
        final int[] latestL = new int[5];
        final int[] latestR = new int[5];
        // Pre-1677 rows: big_us x=1..400 arrive before any big_ns row.
        for (int x = 1; x <= 400; x++) {
            final int k = x % 5;
            latestL[k] = x;
            sb.append(x).append("\tnull\n");
        }
        // In-range 2024 rows: big_us (400 + t) at t*1s, followed 250ns later by big_ns t.
        for (int t = 1; t <= 400; t++) {
            final int lx = 400 + t;
            final int lk = lx % 5;
            latestL[lk] = lx;
            sb.append(lx).append('\t');
            if (latestR[lk] == 0) {
                sb.append("null\n");
            } else {
                sb.append(latestR[lk]).append('\n');
            }
            final int rk = t % 5;
            latestR[rk] = t;
            sb.append(latestL[rk]).append('\t').append(t).append('\n');
        }
        // Post-2262 rows: big_us x=801..1200 arrive after all big_ns rows.
        for (int x = 801; x <= 1_200; x++) {
            final int k = x % 5;
            sb.append(x).append('\t').append(latestR[k]).append('\n');
        }
        return sb.toString();
    }

    private static String expectedFilteredSplice() {
        final StringBuilder sb = new StringBuilder("id\tsym\trid\tv\n");
        final int[] latestL = new int[7];
        final int[] latestR = new int[7];
        for (int x = 1; x <= 3_000; x++) {
            final int k = x % 7;
            latestL[k] = x;
            sb.append(x).append("\tk").append(k).append('\t');
            if (latestR[k] == 0) {
                sb.append("null\tnull\n");
            } else {
                sb.append(latestR[k]).append('\t').append(latestR[k] * 3L).append('\n');
            }
            if ((k == 1 || k == 3 || k == 5) && ((x * 3L) % 2L == 0)) {
                latestR[k] = x;
                sb.append(latestL[k]).append("\tk").append(k).append('\t')
                        .append(x).append('\t').append(x * 3L).append('\n');
            }
        }
        return sb.toString();
    }

    private static String expectedFilteredWindowJoin() {
        final StringBuilder sb = new StringBuilder("id\tc\ts\n");
        for (int x = 1; x <= 3_000; x++) {
            final int k = x % 7;
            final long tsL = x * 1_000_000L;
            long count = 0;
            long sum = 0;
            final int lo = Math.max(1, x - 6);
            final int hi = Math.min(3_000, x + 6);
            for (int rx = lo; rx <= hi; rx++) {
                final int rk = rx % 7;
                if (rk == k && (rk == 1 || rk == 3 || rk == 5) && ((rx * 3L) % 2L == 0)) {
                    final long tsR = rx * 1_000_000L + 500_000L;
                    if (tsR >= tsL - 5_000_000L && tsR <= tsL + 5_000_000L) {
                        count++;
                        sum += rx * 3L;
                    }
                }
            }
            sb.append(x).append('\t').append(count).append('\t');
            if (count == 0) {
                sb.append("null\n");
            } else {
                sb.append(sum).append('\n');
            }
        }
        return sb.toString();
    }

    private static String expectedMultiTableHorizon() {
        final StringBuilder sb = new StringBuilder("id\toffset\tv1\tv2\n");
        final long[] offsets = {-5_000_000L, 0L, 5_000_000L};
        for (int x = 1; x <= 2_000; x++) {
            final long tsM = x * 1_000_000L;
            final int k = x % 9;
            for (long off : offsets) {
                final long target = tsM + off;
                // Latest s1 row with same k (rx % 9 == k) and rx * 1_000_000 + 200_000 <= target
                final int s1 = latestMatchingBefore(target, 200_000L, k, 9, 2_000);
                // Latest s2 row with same k (rx % 9 == k) and rx * 1_000_000 + 400_000 <= target
                final int s2 = latestMatchingBefore(target, 400_000L, k, 9, 2_000);
                sb.append(x).append('\t').append(off).append('\t');
                if (s1 == 0) {
                    sb.append("null\t");
                } else {
                    sb.append(s1 * 5L).append('\t');
                }
                if (s2 == 0) {
                    sb.append("null\n");
                } else {
                    sb.append(s2 * 7L).append('\n');
                }
            }
        }
        return sb.toString();
    }

    private static String expectedSpliceNullAlignment() {
        final StringBuilder sb = new StringBuilder("lid\trid\n");
        // Leading NULL timestamps (nl rows 1..5, nr rows 1..4) form one equal-timestamp group:
        // right rows pair 1-to-1 with queued left rows of the same key (k = x % 3), then untaken left rows pair with latest right.
        sb.append("1\t1\n");
        sb.append("2\t2\n");
        sb.append("3\t3\n");
        sb.append("4\t4\n");
        sb.append("5\t2\n");
        final int[] latestL = {3, 4, 5}; // k0 -> 3, k1 -> 4, k2 -> 5
        final int[] latestR = {3, 4, 2}; // k0 -> 3, k1 -> 4, k2 -> 2
        // nr row 5 (ts = 5.5s, k = 2) arrives before nl row 6 (ts = 6.0s).
        latestR[2] = 5;
        sb.append(latestL[2]).append("\t5\n");
        for (int x = 6; x <= 600; x++) {
            final int k = x % 3;
            latestL[k] = x;
            sb.append(x).append('\t').append(latestR[k]).append('\n');
            latestR[k] = x;
            sb.append(latestL[k]).append('\t').append(x).append('\n');
        }
        return sb.toString();
    }

    private static String expectedTableSpliceSubq() {
        final StringBuilder sb = new StringBuilder("id\tsym\tsid\tv\n");
        final int[] latestL = new int[7];
        final int[] latestS = new int[7];
        for (int x = 1; x <= 3_000; x++) {
            final int k = x % 7;
            latestL[k] = x;
            sb.append(x).append("\tk").append(k).append('\t');
            if (latestS[k] == 0) {
                sb.append("null\tnull\n");
            } else {
                sb.append(latestS[k]).append('\t').append(latestS[k] * 3L + 1L).append('\n');
            }
            if (x % 3 == 0) {
                latestS[k] = x;
                sb.append(latestL[k]).append("\tk").append(k).append('\t')
                        .append(x).append('\t').append(x * 3L + 1L).append('\n');
            }
        }
        return sb.toString();
    }

    private static int latestMatchingBefore(long targetMicros, long slaveOffsetMicros, int keyMod, int mod, int maxId) {
        final long maxX = Math.min(maxId, Math.floorDiv(targetMicros - slaveOffsetMicros, 1_000_000L));
        if (maxX < 1) {
            return 0;
        }
        final int rem = Math.floorMod((int) maxX - keyMod, mod);
        final long best = maxX - rem;
        return best >= 1 ? (int) best : 0;
    }

    private static String runBatchSql(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return runFactory(factory, context);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String runFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink pass1 = new StringSink();
        final StringSink pass2 = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), pass1);
            cursor.toTop();
            CursorPrinter.println(cursor, factory.getMetadata(), pass2);
        }
        TestUtils.assertEquals("toTop mismatch", pass1, pass2);
        return pass1.toString();
    }
}
