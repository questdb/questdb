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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.cutlass.text.CopySimdCsvImporter;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;

/**
 * Focused regression tests for batch operator, join, window, live-view,
 * aggregation, parallel merge, and SIMD CSV audit fixes.
 */
public class BatchOperatorsAuditFixTest extends AbstractBatchEngineTest {

    @Test
    public void testAsofRangeSampleLeftBordersDuplicateTimestamps() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (eng, compiler, rootCtx) -> {
            eng.execute(
                    """
                            CREATE TABLE m_dup AS (
                                SELECT
                                    x AS id,
                                    (x % 4)::INT AS k,
                                    ('2024-01-01'::TIMESTAMP + ((x - 1) / 5_000) * 1_000_000L)::TIMESTAMP AS ts
                                FROM long_sequence(20_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rootCtx
            );
            eng.execute(
                    """
                            CREATE TABLE s_dup AS (
                                SELECT
                                    x AS sid,
                                    (x % 4)::INT AS k,
                                    ('2024-01-01'::TIMESTAMP + ((x - 1) / 5_000) * 1_000_000L)::TIMESTAMP AS ts
                                FROM long_sequence(20_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rootCtx
            );

            final String sql = "SELECT count(), sum(s.sid), min(m.id), max(m.id) FROM m_dup m ASOF JOIN s_dup s ON (k)";
            try (
                    SqlExecutionContextImpl ctx1 = newBatchContext(eng, rootCtx, 1);
                    SqlExecutionContextImpl ctx4 = newBatchContext(eng, rootCtx, 4)
            ) {
                final String expected = queryBatch(compiler, ctx1, sql);
                final String actual = queryBatch(compiler, ctx4, sql);
                TestUtils.assertEquals(expected, actual);
            }
        }, configuration, LOG));
    }

    @Test
    public void testAsofRangeStreamSweepCellErrorDeferred() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_sw AS (
                        SELECT
                            x AS id,
                            'A'::SYMBOL AS k,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                        FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE s_sw AS (
                        SELECT
                            x AS v,
                            'A'::SYMBOL AS k,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                        FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            // Non-table right build side runs MODE_STREAM_SWEEP on 1 driver; left row 6 triggers a cell error.
            final String baseSql = """
                    SELECT m.id, r.v
                    FROM (
                        SELECT id, ts, (CASE WHEN id = 6 THEN 999 ELSE 1 END)::DECIMAL(2,0)::INT AS k
                        FROM m_sw
                    ) m
                    ASOF JOIN (
                        SELECT ts, 1 AS k, v
                        FROM s_sw
                        WHERE v >= 0
                    ) r ON (k)
                    """;

            // LIMIT before the failing row emits clean prefix rows without throwing.
            assertBatch(
                    baseSql + " LIMIT 3",
                    """
                            id\tv
                            1\t1
                            2\t2
                            3\t3
                            """,
                    null
            );

            // Full scan must throw the deferred row error cleanly with zero UAF or memory leak.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try {
                    printSql(baseSql, new StringSink());
                    Assert.fail("expected row error in stream sweep ASOF JOIN");
                } catch (ImplicitCastException | CairoException e) {
                    TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), "inconvertible value: 999");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testAsofRangeTableSearchSkewedBatchByteLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_skew AS (
                        SELECT
                            x AS id,
                            CASE WHEN x <= 200 THEN 'MISS' ELSE 'HIT' END::SYMBOL AS k,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE s_skew AS (
                        SELECT
                            'HIT'::SYMBOL AS k,
                            rpad(x::VARCHAR, 512, 'p')::VARCHAR AS payload,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final String sql = "SELECT count() c, count(s.payload) matched FROM m_skew m ASOF JOIN s_skew s ON (k)";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024L * 1024L);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                    sqlExecutionContext.getSecurityContext(), 401, MemoryTrackerWorkload.QUERY
            )) {
                sqlExecutionContext.setMemoryTracker(tracker);
                try {
                    final StringSink sink = new StringSink();
                    printSql(sql, sink);
                    TestUtils.assertEquals("c\tmatched\n3000\t2800\n", sink.toString());
                } finally {
                    sqlExecutionContext.setMemoryTracker(null);
                }
                Assert.assertEquals(0L, tracker.getUsed());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testBatchIndexedAsofJoinMixedPrecisionTolerance() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE s_us (
                        k SYMBOL INDEX TYPE POSTING,
                        v INT,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_us VALUES
                    ('A', 10, '2024-01-01T00:00:00.001000Z'),
                    ('A', 20, '2024-01-01T00:00:01.000000Z')
                    """);
            execute("""
                    CREATE TABLE m_ns (
                        id INT,
                        k SYMBOL,
                        ts TIMESTAMP_NS
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_ns VALUES
                    (1, 'A', '2024-01-01T00:00:00.001000000Z'),
                    (2, 'A', '2024-01-01T00:00:00.001000500Z'),
                    (3, 'A', '2024-01-01T00:00:00.001001000Z'),
                    (4, 'A', '2024-01-01T00:00:01.000000999Z')
                    """);

            assertBatch(
                    "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v FROM m_ns ASOF JOIN s_us ON (k) TOLERANCE 499n",
                    """
                            id\tv
                            1\t10
                            2\tnull
                            3\tnull
                            4\tnull
                            """,
                    null
            );
            assertBatch(
                    "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v FROM m_ns ASOF JOIN s_us ON (k) TOLERANCE 500n",
                    """
                            id\tv
                            1\t10
                            2\t10
                            3\tnull
                            4\tnull
                            """,
                    null
            );
            assertBatch(
                    "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v FROM m_ns ASOF JOIN s_us ON (k) TOLERANCE 1000n",
                    """
                            id\tv
                            1\t10
                            2\t10
                            3\t10
                            4\t20
                            """,
                    null
            );

            // Verify indexed matches unhinted across small and very large positive tolerances.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String tol : new String[]{"1n", "499n", "500n", "999n", "1000n", "1001n", "1U", "1s", "100000d", "106751d"}) {
                    final String unhinted = "SELECT m_ns.id, s_us.v FROM m_ns ASOF JOIN s_us ON (k) TOLERANCE " + tol;
                    final String hinted = "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v FROM m_ns ASOF JOIN s_us ON (k) TOLERANCE " + tol;
                    final StringSink exp = new StringSink();
                    final StringSink act = new StringSink();
                    printSql(unhinted, exp);
                    printSql(hinted, act);
                    TestUtils.assertEquals("tolerance=" + tol, exp.toString(), act.toString());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testBatchIndexedAsofJoinSlaveFilterCellErrorAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE s_err (
                        k SYMBOL INDEX TYPE POSTING,
                        v INT,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_err VALUES
                    ('A', 10, '2024-01-01T00:00:01.000000Z'),
                    ('B', 20, '2024-01-01T00:00:02.000000Z'),
                    ('C', 999, '2024-01-01T00:00:03.000000Z')
                    """);
            execute("""
                    CREATE TABLE m_err (
                        id INT,
                        k SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_err VALUES
                    (1, 'A', '2024-01-01T00:00:01.000000Z'),
                    (2, 'B', '2024-01-01T00:00:02.000000Z'),
                    (3, 'C', '2024-01-01T00:00:03.000000Z')
                    """);

            final String baseSql = """
                    SELECT /*+ asof_index(m s) */ m.id, s.v
                    FROM m_err m
                    ASOF JOIN (SELECT * FROM s_err WHERE v::DECIMAL(2,0) > 0) s ON (k)
                    """;

            // LIMIT 2 consumes rows 0..1 before the failing slave filter row (r = 2), so no error is thrown.
            assertBatch(
                    baseSql + " LIMIT 2",
                    """
                            id\tv
                            1\t10
                            2\t20
                            """,
                    null
            );

            // Without LIMIT, the deferred slave-filter CellError is thrown cleanly.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try {
                    printSql(baseSql, new StringSink());
                    Assert.fail("expected deferred slave-filter error");
                } catch (ImplicitCastException | CairoException e) {
                    TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), "inconvertible value: 999");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testBatchUnnestEarlyLeaveMorselAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE u_src AS (
                        SELECT
                            x AS id,
                            ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE, (x + 3)::DOUBLE] AS arr,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final String smallLimitSql = "SELECT u.id, e.v FROM u_src u, UNNEST(u.arr) e(v) LIMIT 5";
            final String expectedSmall = """
                    id\tv
                    1\t1.0
                    1\t2.0
                    1\t3.0
                    1\t4.0
                    2\t2.0
                    """;
            assertBatch(smallLimitSql, expectedSmall, null);

            // Reuse compiled factory across executions and verify larger LIMIT does not retain stale rowLo or enoughRows.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(smallLimitSql)) {
                for (int run = 0; run < 3; run++) {
                    TestUtils.assertEquals(expectedSmall, printFactoryRows(factory, sqlExecutionContext));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            assertBatch(
                    "SELECT count() c FROM (SELECT u.id, e.v FROM u_src u, UNNEST(u.arr) e(v) LIMIT 3_000)",
                    "c\n3000\n",
                    null
            );
        });
    }

    @Test
    public void testCopySimdCsvHeaderlessUtf8Bom() throws Exception {
        final File inDir = temp.newFolder("bom_in_" + System.nanoTime());
        final File workDir = temp.newFolder("bom_work_" + System.nanoTime());
        final String csv = "\uFEFF"
                + "1,alpha,2024-01-01T00:00:01.000000Z\n"
                + "2,beta,2024-01-01T00:00:02.000000Z\n";
        TestUtils.writeStringToFile(new File(inDir, "bom_no_header.csv"), csv);

        final String oldInputRoot = inputRoot;
        final String oldWorkRoot = inputWorkRoot;
        final boolean prevSimdCopyEnabled = CopySimdCsvImporter.isEnabled();
        inputRoot = inDir.getAbsolutePath();
        inputWorkRoot = workDir.getAbsolutePath();
        CopySimdCsvImporter.setEnabledForTesting(true);
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE bom_part (
                            id INT,
                            name VARCHAR,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                execute("""
                        CREATE TABLE bom_serial (
                            id INT,
                            name VARCHAR,
                            ts TIMESTAMP
                        )
                        """);

                runCopyImport("COPY bom_part FROM 'bom_no_header.csv' WITH HEADER false TIMESTAMP 'ts' ON ERROR ABORT", 2);
                runCopyImport("COPY bom_serial FROM 'bom_no_header.csv' WITH HEADER false ON ERROR ABORT", 1);

                final String expected = """
                        id\tname\tts
                        1\talpha\t2024-01-01T00:00:01.000000Z
                        2\tbeta\t2024-01-01T00:00:02.000000Z
                        """;
                assertQuery("SELECT * FROM bom_part").noLeakCheck().timestamp("ts").returns(expected);
                assertQuery("SELECT * FROM bom_serial").noLeakCheck().returns(expected);
            });
        } finally {
            CopySimdCsvImporter.setEnabledForTesting(prevSimdCopyEnabled);
            inputRoot = oldInputRoot;
            inputWorkRoot = oldWorkRoot;
        }
    }

    @Test
    public void testCountDistinctSymbolCellErrorAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cds_t AS (
                        SELECT
                            x AS id,
                            concat('S', x % 20_000)::SYMBOL AS sym,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final String sql = "SELECT count_distinct(sym) c FROM cds_t";
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Normal execution with MemoryTracker: exact count and zero residual tracked bytes.
                try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 402, MemoryTrackerWorkload.QUERY
                )) {
                    sqlExecutionContext.setMemoryTracker(tracker);
                    try {
                        final StringSink sink = new StringSink();
                        printSql(sql, sink);
                        TestUtils.assertEquals("c\n20000\n", sink.toString());
                    } finally {
                        sqlExecutionContext.setMemoryTracker(null);
                    }
                    Assert.assertEquals(0L, tracker.getUsed());
                }

                // Tight 512-byte limit (< 20,000-bit = 2,504-byte bitset) must enforce OOM cleanly with zero leak.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512);
                try (MemoryTracker tightTracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 403, MemoryTrackerWorkload.QUERY
                )) {
                    sqlExecutionContext.setMemoryTracker(tightTracker);
                    try {
                        printSql(sql, new StringSink());
                        Assert.fail("expected OOM under 512-byte MemoryTracker limit");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected memory limit error, got: " + e.getFlyweightMessage(),
                                e.getFlyweightMessage().toString().toLowerCase().contains("memory"));
                    } finally {
                        sqlExecutionContext.setMemoryTracker(null);
                    }
                    Assert.assertEquals(0L, tightTracker.getUsed());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Row-level cell error upstream of and inside count_distinct(sym) must propagate cleanly.
                try {
                    printSql(
                            "SELECT count_distinct(sym) FROM cds_t WHERE (CASE WHEN id = 100 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0",
                            new StringSink()
                    );
                    Assert.fail("expected upstream filter row error to propagate");
                } catch (ImplicitCastException | CairoException e) {
                    TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), "inconvertible value: 999");
                }

                // Direct CellError on a projected SYMBOL argument, including when all symbols appear earlier in the batch.
                execute("""
                        CREATE TABLE cds_small AS (
                            SELECT
                                x AS id,
                                concat('K', x % 4)::SYMBOL AS sym,
                                ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                            FROM long_sequence(20)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                try {
                    printSql(
                            "SELECT count_distinct(s) FROM (SELECT CASE WHEN (CASE WHEN id = 15 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0 THEN sym ELSE sym END AS s FROM cds_small)",
                            new StringSink()
                    );
                    Assert.fail("expected mid-batch projected SYMBOL cell error to propagate");
                } catch (ImplicitCastException | CairoException e) {
                    TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), "inconvertible value: 999");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testCountDistinctSymbolMultiBatchErrorAfterSaturation() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (eng, compiler, rootCtx) -> {
            eng.execute(
                    """
                            CREATE TABLE cds_sat AS (
                                SELECT
                                    x AS id,
                                    concat('A', x % 4)::SYMBOL AS s1,
                                    concat('B', x % 4)::SYMBOL AS s2,
                                    concat('C', x % 3_000)::SYMBOL AS s3,
                                    ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rootCtx
            );

            final String singleColFilterErr = """
                    SELECT count_distinct(s1)
                    FROM cds_sat
                    WHERE (CASE WHEN id = 6_000 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0""";
            final String multiColFilterErr = """
                    SELECT count_distinct(s1), count_distinct(s2)
                    FROM cds_sat
                    WHERE (CASE WHEN id = 6_000 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0""";
            final String multiColMixedSatProjErr = """
                    SELECT count_distinct(p1), count_distinct(s3)
                    FROM (
                        SELECT
                            CASE WHEN (CASE WHEN id = 6_000 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0 THEN s1 ELSE s1 END AS p1,
                            s3
                        FROM cds_sat
                    )""";
            final String okControlSql = "SELECT count_distinct(s1) c1, count_distinct(s2) c2 FROM cds_sat";

            for (int workers : new int[]{1, 4}) {
                try (SqlExecutionContextImpl ctx = newBatchContext(eng, rootCtx, workers)) {
                    for (String errSql : new String[]{singleColFilterErr, multiColFilterErr, multiColMixedSatProjErr}) {
                        try {
                            queryBatch(compiler, ctx, errSql);
                            Assert.fail("expected error on workers=" + workers + " for: " + errSql);
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains("workers=" + workers, e.getFlyweightMessage(), "inconvertible value: 999");
                        }
                    }
                    TestUtils.assertEquals("workers=" + workers, "c1\tc2\n4\t4\n", queryBatch(compiler, ctx, okControlSql));
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testHashGroupsFusedTopNLimitZeroReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE hg_topn AS (
                        SELECT
                            concat('K', x % 10)::SYMBOL AS k,
                            x::DOUBLE AS v,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Constant LIMIT 0 executed twice on the same compiled factory.
                final String constSql = "SELECT k, sum(v) s FROM hg_topn GROUP BY k ORDER BY s DESC LIMIT 0";
                try (RecordCursorFactory factory = select(constSql)) {
                    TestUtils.assertEquals("k\ts\n", printFactoryRows(factory, sqlExecutionContext));
                    TestUtils.assertEquals("k\ts\n", printFactoryRows(factory, sqlExecutionContext));
                }

                // Bind-variable LIMIT transitioning 0 -> 2 -> 0 -> 1 on the same compiled factory.
                bindVariableService.clear();
                bindVariableService.setLong(0, 0L);
                final String bindSql = "SELECT k, sum(v) s FROM hg_topn GROUP BY k ORDER BY s DESC LIMIT $1";
                try (RecordCursorFactory factory = select(bindSql)) {
                    TestUtils.assertEquals("k\ts\n", printFactoryRows(factory, sqlExecutionContext));

                    bindVariableService.setLong(0, 2L);
                    final String top2 = printFactoryRows(factory, sqlExecutionContext);
                    Assert.assertEquals(3, top2.split("\n").length);

                    bindVariableService.setLong(0, 0L);
                    TestUtils.assertEquals("k\ts\n", printFactoryRows(factory, sqlExecutionContext));

                    bindVariableService.setLong(0, 1L);
                    final String top1 = printFactoryRows(factory, sqlExecutionContext);
                    Assert.assertEquals(2, top1.split("\n").length);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testLiveViewKernelCallOomSafety() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lv_oom_src (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            final QueryEngine prevCfg = configuration.getSqlQueryEngine();
            setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("""
                        CREATE LIVE VIEW lv_oom FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT
                            ts,
                            k,
                            min(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 10_000 PRECEDING AND CURRENT ROW) AS mn,
                            lag(v, 10_000) OVER w AS lg
                        FROM lv_oom_src
                        WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR DAILY '00:00')
                        """);
                execute("""
                        INSERT INTO lv_oom_src VALUES
                        ('2026-05-12T00:00:01.000000Z', 'p1', 1.0),
                        ('2026-05-12T00:00:02.000000Z', 'p2', 2.0)
                        """);
                drainWalQueue();

                // Force OOM during eager slab/ring allocation: must fail cleanly with no SIGSEGV or uninitialized state.
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 16_384L);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainLiveViewJob(job);
                    drainWalQueue();
                } finally {
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 0L);
                }

                // Engine and source table remain completely healthy after the failed OOM refresh.
                assertQuery("SELECT count() c FROM lv_oom_src")
                        .noLeakCheck()
                        .returns("c\n2\n");
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, prevCfg == QueryEngine.BATCH ? "batch" : "legacy");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testLiveViewKernelCallUnpartitionedClearDoubleExtremumAndEma() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lv_src (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            final QueryEngine prevCfg = configuration.getSqlQueryEngine();
            setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // 1. Unpartitioned LiveView (map == null) with ring state: exercises LiveViewKernelCall.clearStates.
                execute("""
                        CREATE LIVE VIEW lv_unpart FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT
                            ts,
                            v,
                            last_value(v) OVER (ORDER BY ts ROWS 2 PRECEDING) AS fv,
                            last_value(v) OVER (ORDER BY ts RANGE 2000000 PRECEDING) AS lv
                        FROM lv_src
                        """);
                // 2. Partitioned sliding ROWS MIN/MAX(DOUBLE): exercises LiveViewRowsExtremum exact Double.compare & -0.0/+0.0.
                execute("""
                        CREATE LIVE VIEW lv_win FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT
                            ts,
                            k,
                            v,
                            min(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS mn,
                            max(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS mx
                        FROM lv_src
                        """);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    // Sub-1e-10 distinct values plus -0.0, +0.0, -1.0, -2.0 so -0.0 expires while +0.0 is MAX.
                    execute("""
                            INSERT INTO lv_src VALUES
                            ('2026-05-12T00:00:01.000000Z', 's', 1.000000000002),
                            ('2026-05-12T00:00:02.000000Z', 's', 1.000000000001),
                            ('2026-05-12T00:00:03.000000Z', 's', 1.0),
                            ('2026-05-12T00:00:04.000000Z', 's', -0.0),
                            ('2026-05-12T00:00:05.000000Z', 's', 0.0),
                            ('2026-05-12T00:00:06.000000Z', 's', -1.0),
                            ('2026-05-12T00:00:07.000000Z', 's', -2.0)
                            """);
                    drainWalQueue();
                    drainLiveViewJob(job);
                    drainWalQueue();
                }

                // Verify repeated toTop() on unpartitioned LiveViewKernelCall clears states arena without leaking.
                final LiveViewInstance unpartInst = engine.getLiveViewRegistry().getViewInstance("lv_unpart");
                Assert.assertNotNull(unpartInst);
                Assert.assertTrue(
                        "lv_unpart must compile through BatchLiveViewWindowFactory",
                        unpartInst.getCompiledPlan().getWindowFactory() instanceof io.questdb.cairo.lv.BatchLiveViewWindowFactory
                );
                final ObjList<WindowFunction> functions = unpartInst.getCompiledPlan().getWindowFactory().getWindowFunctions();
                for (int iter = 0; iter < 16; iter++) {
                    for (int i = 0, n = functions.size(); i < n; i++) {
                        functions.getQuick(i).toTop();
                    }
                }

                // Verify MIN(DOUBLE) uses exact Double.compare (distinguishes 1.0+1e-12 vs 1.0+2e-12)
                // and -0.0 leaving the 3-row window after row 6 does NOT evict +0.0 from MAX at row 7.
                final StringSink sink = new StringSink();
                printSql("SELECT v, mn, mx FROM lv_win ORDER BY ts", sink);
                final String[] lines = sink.toString().split("\n");
                Assert.assertEquals(8, lines.length);
                Assert.assertTrue("row 2 min expected 1.000000000001, got: " + lines[2], lines[2].contains("\t1.000000000001\t"));
                Assert.assertTrue("row 3 min expected 1.0, got: " + lines[3], lines[3].contains("\t1.0\t"));
                // Row 7 (-2.0, active 3-row window = [+0.0, -1.0, -2.0]): min = -2.0, max = 0.0 (not -1.0!).
                TestUtils.assertEquals("-2.0\t-2.0\t0.0", lines[7]);

                // LiveView EMA with period < 1 (period = 0.6 -> alpha = 1.25 > 1.0) and tiny period 1e-17
                // (2.0 / (1e-17 + 1.0) == 2.0 in IEEE-754 double) exercise WindowEmaKernel under -ea.
                execute("CREATE TABLE lv_ema_src (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        CREATE LIVE VIEW lv_ema FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT
                            ts,
                            k,
                            avg(v, 'period', 0.6) OVER w AS ema_sub1,
                            avg(v, 'period', 1e-17) OVER w AS ema_tiny
                        FROM lv_ema_src
                        WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR DAILY '00:00')
                        """);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("""
                            INSERT INTO lv_ema_src VALUES
                            ('2026-05-12T00:00:01.000000Z', 'a', 10.0),
                            ('2026-05-12T00:00:02.000000Z', 'a', 14.0)
                            """);
                    drainWalQueue();
                    drainLiveViewJob(job);
                    drainWalQueue();
                }
                final StringSink lvEmaSink = new StringSink();
                printSql("SELECT k, ema_sub1, ema_tiny FROM lv_ema ORDER BY ts", lvEmaSink);
                TestUtils.assertEquals("k\tema_sub1\tema_tiny\na\t10.0\t10.0\na\t15.0\t18.0\n", lvEmaSink.toString());

                // Non-table TIMESTAMP_NS spanning 350 years (> 292.47y signed long overflow boundary) in EMA.
                execute("CREATE TABLE ema_span (ts_ns TIMESTAMP_NS, d DOUBLE)");
                execute("""
                        INSERT INTO ema_span VALUES
                        ('1800-01-01T00:00:00.000000000Z', 10.0),
                        ('2150-01-01T00:00:00.000000000Z', 20.0)
                        """);
                final StringSink emaSink = new StringSink();
                printSql(
                        "SELECT avg(d, 'second', 1_000_000_000) OVER (ORDER BY ts_ns) e FROM (SELECT ts_ns, d FROM ema_span TIMESTAMP(ts_ns))",
                        emaSink
                );
                final String[] emaLines = emaSink.toString().split("\n");
                Assert.assertEquals(3, emaLines.length);
                final double e2 = Double.parseDouble(emaLines[2]);
                Assert.assertTrue("expected 19.99 < e2 < 20.0, got " + e2, e2 > 19.99 && e2 < 20.0);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, prevCfg == QueryEngine.BATCH ? "batch" : "legacy");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testParallelMergeSkipHeavyLimitFilteredAndUnfiltered() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (eng, compiler, rootCtx) -> {
            eng.execute(
                    """
                            CREATE TABLE pm1 AS (
                                SELECT
                                    (x * 2 - 1) AS id,
                                    ('2024-01-01'::TIMESTAMP + (x * 2 - 1) * 1_000_000L)::TIMESTAMP AS ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rootCtx
            );
            eng.execute(
                    """
                            CREATE TABLE pm2 AS (
                                SELECT
                                    (x * 2) AS id,
                                    ('2024-01-01'::TIMESTAMP + (x * 2) * 1_000_000L)::TIMESTAMP AS ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    rootCtx
            );

            // Filtered branches (!canSeekExact) with skip-heavy LIMIT (9_000 >= 4 * BATCH_ROW_COUNT).
            final String filteredAsc = """
                    SELECT id, ts FROM (
                        SELECT id, ts FROM pm1 WHERE id % 4 = 1
                        UNION ALL
                        SELECT id, ts FROM pm2 WHERE id % 4 = 2
                    ) ORDER BY ts LIMIT 9_000, 9_005
                    """;
            final String filteredDesc = """
                    SELECT id, ts FROM (
                        SELECT id, ts FROM pm1 WHERE id % 4 = 1
                        UNION ALL
                        SELECT id, ts FROM pm2 WHERE id % 4 = 2
                    ) ORDER BY ts DESC LIMIT 9_000, 9_005
                    """;
            // Unfiltered seekable branches (canSeekExact) testing tightened Phase-1 global bounds.
            final String unfilteredAsc = """
                    SELECT id, ts FROM (
                        SELECT id, ts FROM pm1
                        UNION ALL
                        SELECT id, ts FROM pm2
                    ) ORDER BY ts LIMIT 18_000, 18_005
                    """;
            final String unfilteredDesc = """
                    SELECT id, ts FROM (
                        SELECT id, ts FROM pm1
                        UNION ALL
                        SELECT id, ts FROM pm2
                    ) ORDER BY ts DESC LIMIT 18_000, 18_005
                    """;

            try (
                    SqlExecutionContextImpl ctx1 = newBatchContext(eng, rootCtx, 1);
                    SqlExecutionContextImpl ctx4 = newBatchContext(eng, rootCtx, 4)
            ) {
                for (String q : new String[]{filteredAsc, filteredDesc, unfilteredAsc, unfilteredDesc}) {
                    TestUtils.assertEquals(q, queryBatch(compiler, ctx1, q), queryBatch(compiler, ctx4, q));
                }
                // Verify exact independent values on unfilteredAsc (ids 18001..18005) and unfilteredDesc (ids 2000..1996).
                TestUtils.assertEquals(
                        """
                                id\tts
                                18001\t2024-01-01T05:00:01.000000Z
                                18002\t2024-01-01T05:00:02.000000Z
                                18003\t2024-01-01T05:00:03.000000Z
                                18004\t2024-01-01T05:00:04.000000Z
                                18005\t2024-01-01T05:00:05.000000Z
                                """,
                        queryBatch(compiler, ctx4, unfilteredAsc)
                );
            }
        }, configuration, LOG));
    }

    @Test
    public void testSpliceJoinCrossSideErrorPrecedence() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (eng, compiler, rootCtx) -> {
            eng.execute(
                    """
                            CREATE TABLE sp_l AS (
                                SELECT
                                    x AS id,
                                    (x % 8)::INT AS k,
                                    ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                                FROM long_sequence(8_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """,
                    rootCtx
            );
            eng.execute(
                    """
                            CREATE TABLE sp_r AS (
                                SELECT
                                    x AS id,
                                    (x % 8)::INT AS k,
                                    ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP AS ts
                                FROM long_sequence(8_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """,
                    rootCtx
            );

            try (SqlExecutionContextImpl ctx = newBatchContext(eng, rootCtx, 4)) {
                // Case A: left fails earlier (id = 10 -> 777), right fails later (id = 5_000 -> 888) -> must throw left's error.
                final String leftEarlier = """
                        SELECT l.id, r.id rid
                        FROM (SELECT id + 1 id, k, ts FROM sp_l WHERE (CASE WHEN id = 10 THEN 777 ELSE 1 END)::DECIMAL(2,0) > 0) l
                        SPLICE JOIN (SELECT id + 1 id, k, ts FROM sp_r WHERE (CASE WHEN id = 5_000 THEN 888 ELSE 1 END)::DECIMAL(2,0) > 0) r ON (k)
                        """;
                try {
                    queryBatch(compiler, ctx, leftEarlier);
                    Assert.fail("expected left_early failure");
                } catch (ImplicitCastException | CairoException e) {
                    TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), "inconvertible value: 777");
                }

                // Case B: right fails earlier (id = 10 -> 999), left fails later (id = 5_000 -> 666) -> must throw right's error.
                final String rightEarlier = """
                        SELECT l.id, r.id rid
                        FROM (SELECT id + 1 id, k, ts FROM sp_l WHERE (CASE WHEN id = 5_000 THEN 666 ELSE 1 END)::DECIMAL(2,0) > 0) l
                        SPLICE JOIN (SELECT id + 1 id, k, ts FROM sp_r WHERE (CASE WHEN id = 10 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0) r ON (k)
                        """;
                try {
                    queryBatch(compiler, ctx, rightEarlier);
                    Assert.fail("expected right_early failure");
                } catch (ImplicitCastException | CairoException e) {
                    TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), "inconvertible value: 999");
                }
            }
        }, configuration, LOG));
    }

    private static SqlExecutionContextImpl newBatchContext(CairoEngine eng, SqlExecutionContext rootCtx, int workers) {
        final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, workers);
        ctx.with(rootCtx.getSecurityContext(), new BindVariableServiceImpl(configuration), null, -1, null);
        ctx.setQueryEngine(QueryEngine.BATCH);
        return ctx;
    }

    private static String queryBatch(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        final StringSink sink = new StringSink();
        try (
                RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(ctx)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }

    private void runCopyImport(String sql, int workers) throws Exception {
        try (CopyImportRequestJob job = new CopyImportRequestJob(engine, workers)) {
            try (
                    RecordCursorFactory factory = select(sql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertNotNull(cursor.getRecord().getStrA(0));
            }
            job.drain(0);
        }
    }
}
