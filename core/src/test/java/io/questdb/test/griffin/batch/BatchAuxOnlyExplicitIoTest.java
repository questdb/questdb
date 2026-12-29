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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies explicit-IO VARCHAR aux-only (.i) reads (skipping .d file open and reads) and fixed-width /
 * variable-size residual conjunction splitting for two-phase late materialization.
 */
@RunWith(Parameterized.class)
public class BatchAuxOnlyExplicitIoTest extends AbstractCairoTest {
    private final boolean isDirect;

    public BatchAuxOnlyExplicitIoTest(boolean isDirect) {
        this.isDirect = isDirect;
    }

    @Parameterized.Parameters(name = "direct={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{{false}, {true}});
    }

    @Before
    @Override
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, true);
    }

    @Test
    public void testAuxOnlyOperationsSkipDataFile() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger urlDataOpens = new AtomicInteger();
        final AtomicInteger urlAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("aux_ops", "url", isTracking, urlDataOpens, urlAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                    CREATE TABLE aux_ops (
                        ts TIMESTAMP,
                        counter_id INT,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """,
                    context
            );
            engine.execute(
                    """
                    INSERT INTO aux_ops
                    SELECT
                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 3000) * 86_400_000_000L + ((x - 1) % 3000) * 1_000_000L)::TIMESTAMP,
                        (x % 100)::INT,
                        CASE (x % 12)::INT
                            WHEN 0 THEN NULL
                            WHEN 1 THEN ''
                            WHEN 2 THEN 'abc'
                            WHEN 3 THEN '123456789'
                            WHEN 4 THEN '1234567890'
                            WHEN 5 THEN 'ééé'
                            WHEN 6 THEN 'ééééé'
                            WHEN 7 THEN '😀😀'
                            ELSE concat('https://example.com/long-path/', lpad(x::VARCHAR, 200, 'x'))
                        END
                    FROM long_sequence(9_000)
                    """,
                    context
            );

            final String[] auxOnlyQueries = {
                    "SELECT sum(length_bytes(url)), count() FROM aux_ops",
                    "SELECT counter_id, avg(length_bytes(url)), count() FROM aux_ops WHERE url <> '' GROUP BY counter_id ORDER BY counter_id",
                    "SELECT count(url), count() FROM aux_ops",
                    "SELECT counter_id, count(url) FROM aux_ops GROUP BY counter_id ORDER BY counter_id",
                    "SELECT count() FROM aux_ops WHERE url IS NULL",
                    "SELECT count() FROM aux_ops WHERE url IS NOT NULL",
                    "SELECT count() FROM aux_ops WHERE url = ''",
                    "SELECT count() FROM aux_ops WHERE url = 'abc'",
                    "SELECT count() FROM aux_ops WHERE url = '123456789'",
                    "SELECT count() FROM aux_ops WHERE url = 'ééé'",
                    "SELECT count() FROM aux_ops WHERE url = '😀😀'",
                    "SELECT count() FROM aux_ops WHERE url IN ('', 'abc', '123456789', NULL)",
                    "SELECT count() FROM aux_ops WHERE counter_id = 7 AND url IS NOT NULL",
                    "SELECT counter_id, length_bytes(url) AS len FROM aux_ops WHERE url <> '' ORDER BY ts DESC LIMIT 20"
            };

            for (String sql : auxOnlyQueries) {
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesLegacy(engine, compiler, context, sql, isTracking);
                Assert.assertEquals("expected url.d never opened for aux-only query: " + sql, 0, urlDataOpens.get());
                Assert.assertTrue("expected url.i opened for aux-only query: " + sql, urlAuxOpens.get() > 0);
            }

            // Re-run with tight query memory limit to exercise memory-bounded ColumnWindow paths.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            try {
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesLegacy(
                        engine,
                        compiler,
                        context,
                        "SELECT counter_id, avg(length_bytes(url)), count() FROM aux_ops WHERE url <> '' GROUP BY counter_id ORDER BY counter_id",
                        isTracking
                );
                Assert.assertEquals(0, urlDataOpens.get());
                Assert.assertTrue(urlAuxOpens.get() > 0);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }, configuration, LOG));
    }

    @Test
    public void testClickBenchQ28SkipsDataFileAndCutsReadBytes() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger urlDataOpens = new AtomicInteger();
        final AtomicInteger urlAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("hits_q28", "url", isTracking, urlDataOpens, urlAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                    CREATE TABLE hits_q28 (
                        ts TIMESTAMP,
                        counter_id INT,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """,
                    context
            );
            engine.execute(
                    """
                    INSERT INTO hits_q28
                    SELECT
                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 5000) * 86_400_000_000L + ((x - 1) % 5000) * 1_000_000L)::TIMESTAMP,
                        (x % 20)::INT,
                        CASE WHEN x % 25 = 0 THEN '' WHEN x % 25 = 1 THEN NULL ELSE lpad(x::VARCHAR, 512, 'u') END
                    FROM long_sequence(10_000)
                    """,
                    context
            );
            // Add a later partition after ALTER ADD COLUMN so column-top > 0 is exercised too.
            engine.execute("ALTER TABLE hits_q28 ADD COLUMN extra VARCHAR", context);
            engine.execute(
                    """
                    INSERT INTO hits_q28
                    SELECT
                        ('2024-01-03'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                        (x % 20)::INT,
                        lpad(x::VARCHAR, 512, 'w'),
                        lpad(x::VARCHAR, 256, 'e')
                    FROM long_sequence(2_000)
                    """,
                    context
            );

            final String q28 = """
                    SELECT counter_id, avg(length_bytes(url)) AS avg_len, count() AS c
                    FROM hits_q28
                    WHERE url <> ''
                    GROUP BY counter_id
                    HAVING count() > 100
                    ORDER BY avg_len DESC, counter_id ASC
                    LIMIT 10
                    """;

            urlDataOpens.set(0);
            urlAuxOpens.set(0);
            final PlanAnalysis evidence = assertMatchesLegacy(engine, compiler, context, q28, isTracking);
            Assert.assertEquals("Q28 must never open url.d", 0, urlDataOpens.get());
            Assert.assertTrue("Q28 must open url.i", urlAuxOpens.get() > 0);
            // 12_000 rows x ~512 B = ~6 MB in url.d; aux-only reads only counter_id (48 KB) + url.i (192 KB) = ~240 KB.
            final long readBytes = evidence.getMetric(PlanAnalysis.Metric.READ_BYTES);
            Assert.assertTrue("expected readBytes > 0", readBytes > 0);
            Assert.assertTrue("expected Q28 READ_BYTES (" + readBytes + ") to skip ~6 MB url.d", readBytes < 1_000_000L);
        }, configuration, LOG));
    }

    @Test
    public void testClickBenchQ37AndQ38SplitLateFilterSkipsUnmatchedData() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger urlDataOpens = new AtomicInteger();
        final AtomicInteger urlAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("hits_q37", "url", isTracking, urlDataOpens, urlAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                    CREATE TABLE hits_q37 (
                        ts TIMESTAMP,
                        counter_id INT,
                        event_date INT,
                        is_refresh SHORT,
                        is_link SHORT,
                        is_download SHORT,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """,
                    context
            );
            // 20_000 rows x 512 B = ~10 MB in url.d; only ~0.5% (100 rows) match counter_id = 62.
            engine.execute(
                    """
                    INSERT INTO hits_q37
                    SELECT
                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000_000L)::TIMESTAMP,
                        CASE WHEN x % 200 = 0 THEN 62 ELSE (x % 50)::INT END,
                        15,
                        0::SHORT,
                        1::SHORT,
                        0::SHORT,
                        CASE WHEN x % 1000 = 0 THEN NULL ELSE concat('https://site.test/p/', (x % 5)::VARCHAR, '/', lpad(x::VARCHAR, 500, 'a')) END
                    FROM long_sequence(20_000)
                    """,
                    context
            );

            final String q37 = """
                    SELECT url, count() AS page_views
                    FROM hits_q37
                    WHERE counter_id = 62
                      AND event_date >= 10
                      AND event_date <= 20
                      AND is_refresh = 0
                      AND is_link <> 0
                      AND is_download = 0
                      AND url IS NOT NULL
                    GROUP BY url
                    ORDER BY page_views DESC, url ASC
                    LIMIT 10
                    """;

            final PlanAnalysis ev37 = assertMatchesLegacy(engine, compiler, context, q37, isTracking);
            Assert.assertTrue("expected two-phase late windows on Q37", ev37.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            final long readBytes37 = ev37.getMetric(PlanAnalysis.Metric.READ_BYTES);
            // Full scan would read >10.5 MB (url.d alone is ~10.2 MB); split late filter skips >75% of url.d.
            Assert.assertTrue("expected Q37 READ_BYTES (" + readBytes37 + ") << 10 MB full scan", readBytes37 < 3_000_000L);

            // Reversed SQL predicate order (pure infallible conjuncts) must also split and skip unmatched data.
            final String q37Reversed = """
                    SELECT url, count() AS page_views
                    FROM hits_q37
                    WHERE url IS NOT NULL
                      AND counter_id = 62
                      AND event_date >= 10
                      AND event_date <= 20
                      AND is_refresh = 0
                      AND is_link <> 0
                      AND is_download = 0
                    GROUP BY url
                    ORDER BY page_views DESC, url ASC
                    LIMIT 10
                    """;

            final PlanAnalysis evRev = assertMatchesLegacy(engine, compiler, context, q37Reversed, isTracking);
            Assert.assertTrue("expected two-phase late windows on reversed Q37", evRev.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            Assert.assertTrue("expected reversed Q37 READ_BYTES << 10 MB", evRev.getMetric(PlanAnalysis.Metric.READ_BYTES) < 3_000_000L);

            // Fixed-width + LIKE conjunction also benefits from late split.
            final String qLike = """
                    SELECT url, count() AS c
                    FROM hits_q37
                    WHERE counter_id = 62 AND url LIKE '%/p/0/%'
                    GROUP BY url
                    ORDER BY c DESC, url ASC
                    """;
            final PlanAnalysis evLike = assertMatchesLegacy(engine, compiler, context, qLike, isTracking);
            Assert.assertTrue("expected two-phase late windows on fixed + LIKE", evLike.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            Assert.assertTrue("expected fixed + LIKE READ_BYTES << 10 MB", evLike.getMetric(PlanAnalysis.Metric.READ_BYTES) < 3_000_000L);
        }, configuration, LOG));
    }

    @Test
    public void testFallibleConjunctNotReorderedBeforeVarSizeFilter() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                    CREATE TABLE fallible_t (
                        ts TIMESTAMP,
                        x INT,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """,
                    context
            );
            // Row 1 has v = NULL and x = 0: evaluating `1 / x > 0` before `v IS NOT NULL` would throw!
            engine.execute(
                    """
                    INSERT INTO fallible_t VALUES
                        ('2024-01-01T00:00:00.000000Z', 0, NULL),
                        ('2024-01-01T00:00:01.000000Z', 1, 'hello_world_long_value')
                    """,
                    context
            );
            final String sql = "SELECT v FROM fallible_t WHERE v IS NOT NULL AND (1 / x) > 0";
            final AtomicBoolean ignored = new AtomicBoolean();
            assertMatchesLegacy(engine, compiler, context, sql, ignored);
        }, configuration, LOG));
    }

    @Test
    public void testNonAuxOnlyOperationsStillOpenDataFile() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger urlDataOpens = new AtomicInteger();
        final AtomicInteger urlAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("non_aux", "url", isTracking, urlDataOpens, urlAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                    CREATE TABLE non_aux (
                        ts TIMESTAMP,
                        counter_id INT,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """,
                    context
            );
            engine.execute(
                    """
                    INSERT INTO non_aux
                    SELECT
                        ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                        (x % 10)::INT,
                        CASE (x % 7)::INT
                            WHEN 0 THEN NULL
                            WHEN 1 THEN ''
                            WHEN 2 THEN '1234567890'
                            WHEN 3 THEN 'ééééé'
                            WHEN 4 THEN 'a'
                            WHEN 5 THEN '😀😀😀'
                            ELSE concat('https://example.com/', lpad(x::VARCHAR, 64, 'z'))
                        END
                    FROM long_sequence(2_500)
                    """,
                    context
            );

            final String[] dataNeededQueries = {
                    // 10-byte constant (exceeds 9-byte VARCHAR inline limit)
                    "SELECT count() FROM non_aux WHERE url = '1234567890'",
                    // 10 UTF-8 bytes multi-byte constant (5 chars, 10 bytes > 9)
                    "SELECT count() FROM non_aux WHERE url = 'ééééé'",
                    // 5-element IN list (exceeds Rust TextSet MAX_FEW = 4)
                    "SELECT count() FROM non_aux WHERE url IN ('a', 'b', 'c', 'd', 'e')",
                    // UTF-8 char length (non-ASCII rows need .d)
                    "SELECT sum(length(url)) FROM non_aux",
                    // Escapes segment as output column
                    "SELECT url FROM non_aux WHERE url <> '' LIMIT 10",
                    // Aggregate needing data bytes
                    "SELECT min(url), count(DISTINCT url) FROM non_aux",
                    // GROUP BY VARCHAR key
                    "SELECT url, count() FROM non_aux GROUP BY url ORDER BY 2 DESC, 1 ASC LIMIT 5",
                    // LIKE filter
                    "SELECT count() FROM non_aux WHERE url LIKE '%example%'"
            };

            for (String sql : dataNeededQueries) {
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesLegacy(engine, compiler, context, sql, isTracking);
                Assert.assertTrue("expected url.d opened for query: " + sql, urlDataOpens.get() > 0);
            }

            // Bind variable must NOT be marked aux-only (value length is unknown at plan time).
            urlDataOpens.set(0);
            context.getBindVariableService().clear();
            context.getBindVariableService().setVarchar(0, new Utf8String("1234567890"));
            assertMatchesLegacy(engine, compiler, context, "SELECT count() FROM non_aux WHERE url = $1", isTracking);
            Assert.assertTrue("expected url.d opened for bind variable equality", urlDataOpens.get() > 0);
        }, configuration, LOG));
    }

    @Test
    public void testSparseTwoPhaseLateReadWithAuxOnlyFilterColumn() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger urlDataOpens = new AtomicInteger();
        final AtomicInteger urlAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("aux_sparse", "url", isTracking, urlDataOpens, urlAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                    CREATE TABLE aux_sparse (
                        ts TIMESTAMP,
                        counter_id INT,
                        p1 LONG,
                        p2 LONG,
                        p3 LONG,
                        payload VARCHAR,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """,
                    context
            );
            // 5% of rows (<= 25% sparse threshold) survive with >9-byte non-inlined url values and wide payload (>= 16 B/row).
            engine.execute(
                    """
                    INSERT INTO aux_sparse
                    SELECT
                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 5000) * 86_400_000_000L + ((x - 1) % 5000) * 1_000_000L)::TIMESTAMP,
                        (x % 20)::INT,
                        x * 3,
                        x * 7,
                        x * 11,
                        lpad(x::VARCHAR, 256, 'p'),
                        CASE WHEN x % 20 = 0 THEN lpad(x::VARCHAR, 55, 'u') ELSE lpad(x::VARCHAR, 200, 'v') END
                    FROM long_sequence(10_000)
                    """,
                    context
            );

            // Filter is strictly on aux-only `url` with wide payload so LateFilterRows.mapFilterColumns(..., isSparse=true)
            // copies the aux-only VARCHAR filter column without dereferencing null dataAddress.
            final String sparseAggSql = """
                    SELECT sum(p1 + p2 + p3), sum(length_bytes(payload)), sum(length_bytes(url)), count(url)
                    FROM aux_sparse
                    WHERE length_bytes(url) = 55
                    """;
            urlDataOpens.set(0);
            urlAuxOpens.set(0);
            final PlanAnalysis evAgg = assertMatchesLegacy(engine, compiler, context, sparseAggSql, isTracking);
            Assert.assertEquals("sparse late filter must never open url.d", 0, urlDataOpens.get());
            Assert.assertTrue("sparse late filter must open url.i", urlAuxOpens.get() > 0);
            Assert.assertTrue("expected two-phase late windows", evAgg.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            Assert.assertTrue("expected sparse filter column copy", evAgg.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES) > 0);

            // Also verify backward scan with sparse aux-only filter column and wide payload.
            final String sparseDescSql = """
                    SELECT counter_id, p1, p2, p3, length_bytes(url) AS ulen
                    FROM aux_sparse
                    WHERE length_bytes(url) = 55
                    ORDER BY ts DESC
                    LIMIT 30
                    """;
            urlDataOpens.set(0);
            urlAuxOpens.set(0);
            assertMatchesLegacy(engine, compiler, context, sparseDescSql, isTracking);
            Assert.assertEquals("backward sparse late filter must never open url.d", 0, urlDataOpens.get());
            Assert.assertTrue("backward sparse late filter must open url.i", urlAuxOpens.get() > 0);
        }, configuration, LOG));
    }

    @Test
    public void testSingleDriverMorselOrderedSampleByAndGroupLimitSafety() throws Exception {
        for (int workers : new int[]{1, 4}) {
            final boolean prevParFilter = configuration.isSqlParallelFilterEnabled();
            final boolean prevParGroupBy = configuration.isSqlParallelGroupByEnabled();
            if (workers == 1) {
                node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, false);
                node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, false);
            }
            try {
                assertMemoryLeak(() -> TestUtils.execute(
                        new TestWorkerPool("aux-c2-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                        (engine, compiler, context) -> {
                            final String tbl = "aux_c2_" + workers;
                            engine.execute(
                                    "CREATE TABLE " + tbl + " ("
                                            + "ts TIMESTAMP, counter_id INT, d DOUBLE, url VARCHAR"
                                            + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                                    context
                            );
                            engine.execute(
                                    "INSERT INTO " + tbl + " "
                                            + "SELECT "
                                            + "('2024-01-01'::TIMESTAMP + ((x - 1) / 3000) * 86_400_000_000L + ((x - 1) % 3000) * 1_000_000L)::TIMESTAMP, "
                                            + "(x % 50)::INT, "
                                            + "(x % 97) * 0.125, "
                                            + "CASE (x % 4)::INT WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'abc' ELSE lpad(x::VARCHAR, 200, 'z') END "
                                            + "FROM long_sequence(6_000)",
                                    context
                            );

                            final AtomicBoolean ignored = new AtomicBoolean();
                            final String[] queries = {
                                    "SELECT count(url), sum(length_bytes(url)) FROM " + tbl,
                                    "SELECT count(url), sum(length_bytes(url)) FROM " + tbl + " WHERE counter_id = 7",
                                    "SELECT ksum(d), count(url), sum(length_bytes(url)) FROM " + tbl,
                                    "SELECT ksum(d), count(url), sum(length_bytes(url)) FROM " + tbl + " WHERE counter_id = 7",
                                    "SELECT ts, count(url), sum(length_bytes(url)) FROM " + tbl + " SAMPLE BY 1h ORDER BY ts",
                                    "SELECT ts, count(url), sum(length_bytes(url)) FROM " + tbl + " WHERE counter_id = 7 SAMPLE BY 1h FILL(0) ORDER BY ts",
                                    "SELECT length_bytes(url) AS lb FROM " + tbl + " GROUP BY length_bytes(url) ORDER BY lb LIMIT 5",
                                    "SELECT lb FROM (SELECT length_bytes(url) AS lb FROM " + tbl + " GROUP BY length_bytes(url) LIMIT 10) ORDER BY lb",
                                    "SELECT lb FROM (SELECT DISTINCT length_bytes(url) AS lb FROM " + tbl + " LIMIT 10) ORDER BY lb"
                            };
                            for (String sql : queries) {
                                assertMatchesLegacy(engine, compiler, context, sql, ignored);
                            }
                        },
                        configuration,
                        LOG
                ));
            } finally {
                node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, prevParFilter);
                node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, prevParGroupBy);
            }
        }
    }

    @Test
    public void testGroupingWithObservedSiblingAndCastColumns() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger urlDataOpens = new AtomicInteger();
        final AtomicInteger urlAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("aux_h1m1", "url", isTracking, urlDataOpens, urlAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                    CREATE TABLE aux_h1m1 (
                        ts TIMESTAMP,
                        counter_id INT,
                        num_str VARCHAR,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """,
                    context
            );
            engine.execute(
                    """
                    INSERT INTO aux_h1m1
                    SELECT
                        ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                        (x % 10)::INT,
                        (x % 50)::VARCHAR,
                        CASE (x % 5)::INT
                            WHEN 0 THEN NULL
                            WHEN 1 THEN ''
                            WHEN 2 THEN 'abc'
                            ELSE lpad(x::VARCHAR, 128, 'm')
                        END
                    FROM long_sequence(1_500)
                    """,
                    context
            );

            // H1: A sibling observed expression switches InputProjection to Java PreEvaluation;
            // computed aux-only VARCHAR aggregates/keys/filters must open url.d while bare COUNT(url) stays aux-only.
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            });
            try {
                final String[] observedNeedsData = {
                        "SELECT sum(CASE WHEN test_latched_counter() THEN 1 ELSE 0 END), sum(length_bytes(url)), count(url) FROM aux_h1m1",
                        "SELECT counter_id, sum(CASE WHEN test_latched_counter() THEN 1 ELSE 0 END), sum(length_bytes(url)) FROM aux_h1m1 GROUP BY counter_id ORDER BY counter_id",
                        "SELECT sum(length_bytes(url)) FILTER (WHERE test_latched_counter()), count(url) FROM aux_h1m1"
                };
                for (String sql : observedNeedsData) {
                    urlDataOpens.set(0);
                    assertMatchesLegacy(engine, compiler, context, sql, isTracking);
                    Assert.assertTrue("observed sibling must open url.d for computed VARCHAR arg: " + sql, urlDataOpens.get() > 0);
                }

                // Bare COUNT(url) bypasses InputProjection and stays aux-only even with an observed sibling.
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesLegacy(
                        engine,
                        compiler,
                        context,
                        "SELECT sum(CASE WHEN test_latched_counter() THEN 1 ELSE 0 END), count(url) FROM aux_h1m1",
                        isTracking
                );
                Assert.assertEquals("bare count(url) with observed sibling must skip url.d", 0, urlDataOpens.get());
                Assert.assertTrue("bare count(url) must open url.i", urlAuxOpens.get() > 0);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }

            // M1: Casting ColumnExpressions over VARCHAR must never be treated as aux-only pass-throughs.
            // Specifically, COUNT(url::INT) on non-numeric VARCHAR evaluates to 0 (not 1200 non-null aux entries) and opens url.d.
            final String[] castQueries = {
                    "SELECT count(url::INT) FROM aux_h1m1",
                    "SELECT count() FROM aux_h1m1 WHERE url::STRING = 'abc'",
                    "SELECT sum(length_bytes(url::STRING)) FROM aux_h1m1",
                    "SELECT u FROM (SELECT url::STRING AS u FROM aux_h1m1) WHERE u IS NOT NULL ORDER BY u LIMIT 10"
            };
            for (String sql : castQueries) {
                urlDataOpens.set(0);
                assertMatchesLegacy(engine, compiler, context, sql, isTracking);
                Assert.assertTrue("casting VARCHAR ColumnExpression must open url.d: " + sql, urlDataOpens.get() > 0);
            }

            // Valid cast COUNT(num_str::INT) must match LEGACY.
            final AtomicBoolean ignored = new AtomicBoolean();
            assertMatchesLegacy(engine, compiler, context, "SELECT count(num_str::INT) FROM aux_h1m1", ignored);
        }, configuration, LOG));
    }

    @Test
    public void testNormalInlinedPartitionAfterNonInlinedPreservesColumnBufferOffsets() throws Exception {
        // Regression for R1: normal (non-aux-only) all-inlined/empty/NULL VARCHAR windows have
        // dataAddress == 0 && dataSize == 0. Appending them after non-inlined batches in ColumnBuffer
        // must keep monotonic aux offsets intact through multi-batch accumulation, re-copy, and truncate().
        assertMemoryLeak(() -> {
            // 1. Direct ColumnBuffer multi-batch accumulation + re-copy + truncate() test.
            try (
                    ColumnBuffer nonInlined1 = new ColumnBuffer(ColumnType.VARCHAR, null, 8);
                    ColumnBuffer inlinedOnly = new ColumnBuffer(ColumnType.VARCHAR, null, 8);
                    ColumnBuffer nonInlined2 = new ColumnBuffer(ColumnType.VARCHAR, null, 8);
                    ColumnBuffer accumulated = new ColumnBuffer(ColumnType.VARCHAR, null, 16);
                    ColumnBuffer recopied = new ColumnBuffer(ColumnType.VARCHAR, null, 16)
            ) {
                final String long1a = "non_inlined_value_alpha_0123456789";
                final String long1b = "non_inlined_value_beta_9876543210";
                nonInlined1.appendVarchar(new Utf8String(long1a));
                nonInlined1.appendVarchar(new Utf8String(long1b));

                inlinedOnly.appendVarchar(new Utf8String("short"));
                inlinedOnly.appendVarchar(new Utf8String(""));
                inlinedOnly.appendVarchar(null);

                final String long2a = "non_inlined_value_gamma_abcdefghij";
                final String long2b = "non_inlined_value_delta_klmnopqrst";
                nonInlined2.appendVarchar(new Utf8String(long2a));
                nonInlined2.appendVarchar(new Utf8String(long2b));

                final ColumnView v1 = new ColumnView();
                nonInlined1.publish(v1, null);
                Assert.assertFalse(v1.isAuxOnlyVarchar());

                // Simulate a normal explicit-IO window of an all-inlined/empty/NULL partition:
                // dataAddress == 0 && dataSize == 0, but NOT marked aux-only.
                final ColumnView vInlinedZeroData = new ColumnView();
                inlinedOnly.publish(vInlinedZeroData, null);
                vInlinedZeroData.of(ColumnView.LAYOUT_VARCHAR, 0, 0, vInlinedZeroData.getAuxAddress(), vInlinedZeroData.getAuxSize(), null);
                vInlinedZeroData.mapIdentity(0);
                Assert.assertFalse("normal zero-data inlined view must not be marked aux-only", vInlinedZeroData.isAuxOnlyVarchar());

                final ColumnView v2 = new ColumnView();
                nonInlined2.publish(v2, null);

                accumulated.appendColumn(v1, 0, 2);
                accumulated.appendColumn(vInlinedZeroData, 0, 3);
                accumulated.appendColumn(v2, 0, 2);

                final ColumnView accView = new ColumnView();
                accumulated.publish(accView, null);
                Assert.assertFalse(accView.isAuxOnlyVarchar());

                // Re-copy accumulated view into a fresh buffer (exercises shiftCopyAuxVector across all 7 rows).
                recopied.appendColumn(accView, 0, 7);
                final ColumnView recView = new ColumnView();
                recopied.publish(recView, null);

                final String[] expected = {long1a, long1b, "short", "", null, long2a, long2b};
                final Utf8SplitString split = new Utf8SplitString();
                for (int r = 0; r < expected.length; r++) {
                    final Utf8Sequence actualAcc = accView.varchar(r, split);
                    Assert.assertEquals("accumulated row " + r, expected[r], actualAcc == null ? null : actualAcc.toString());
                    final Utf8Sequence actualRec = recView.varchar(r, split);
                    Assert.assertEquals("recopied row " + r, expected[r], actualRec == null ? null : actualRec.toString());
                }

                // Truncate back into the inlined middle and append another non-inlined row: offsets must stay monotonic.
                accumulated.truncate(4);
                final String long3 = "non_inlined_after_truncate_0123456789";
                accumulated.appendVarchar(new Utf8String(long3));
                accumulated.publish(accView, null);
                recopied.clear();
                recopied.appendColumn(accView, 0, 5);
                recopied.publish(recView, null);

                final String[] expectedAfterTruncate = {long1a, long1b, "short", "", long3};
                for (int r = 0; r < expectedAfterTruncate.length; r++) {
                    final Utf8Sequence actual = recView.varchar(r, split);
                    Assert.assertEquals("after truncate row " + r, expectedAfterTruncate[r], actual == null ? null : actual.toString());
                }
            }

            // 2. End-to-end explicit-IO SQL test across non-inlined -> all-inlined/NULL -> non-inlined partitions.
            TestUtils.execute(newPool(), (engine, compiler, context) -> {
                engine.execute(
                        """
                        CREATE TABLE normal_mixed_varchar (
                            ts TIMESTAMP,
                            k INT,
                            url VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """,
                        context
                );
                // Partition 1: non-inlined (>9 bytes)
                engine.execute(
                        """
                        INSERT INTO normal_mixed_varchar
                        SELECT ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                               (x % 17)::INT,
                               concat('p1_long_', lpad(x::VARCHAR, 48, 'a'))
                        FROM long_sequence(200)
                        """,
                        context
                );
                // Partition 2: strictly inlined (<=9 bytes), empty, and NULL -> empty .d file (dataAddress=0, dataSize=0)
                engine.execute(
                        """
                        INSERT INTO normal_mixed_varchar
                        SELECT ('2024-01-02'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                               (x % 17)::INT,
                               CASE (x % 3)::INT WHEN 0 THEN NULL WHEN 1 THEN '' ELSE concat('s', (x % 9)::VARCHAR) END
                        FROM long_sequence(200)
                        """,
                        context
                );
                // Partition 3: non-inlined (>9 bytes) again
                engine.execute(
                        """
                        INSERT INTO normal_mixed_varchar
                        SELECT ('2024-01-03'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                               (x % 17)::INT,
                               concat('p3_long_', lpad(x::VARCHAR, 48, 'b'))
                        FROM long_sequence(200)
                        """,
                        context
                );

                final AtomicBoolean ignored = new AtomicBoolean();
                final String[] queries = {
                        "SELECT k, ts, url FROM normal_mixed_varchar ORDER BY k DESC, ts ASC",
                        "SELECT a.ts, a.url AS u1, b.url AS u2 FROM normal_mixed_varchar a JOIN normal_mixed_varchar b ON a.ts = b.ts ORDER BY a.ts",
                        "SELECT url, count() AS c FROM normal_mixed_varchar GROUP BY url ORDER BY url"
                };
                for (String sql : queries) {
                    assertMatchesLegacy(engine, compiler, context, sql, ignored);
                }
            }, configuration, LOG);
        });
    }

    private static PlanAnalysis assertMatchesLegacy(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            AtomicBoolean isTracking
    ) throws Exception {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(cursor, factory.getMetadata(), expected, false, false);
            }

            context.setQueryEngine(QueryEngine.BATCH);
            isTracking.set(true);
            try (BatchMetrics batchMetrics = BatchMetrics.open()) {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
                } finally {
                    isTracking.set(false);
                }
                TestUtils.assertEquals(sql, expected, actual);
                return batchMetrics.metrics();
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static TestWorkerPool newPool() {
        return new TestWorkerPool("aux-only", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
    }

    private static FilesFacade trackingFilesFacade(
            String tableFragment,
            String colName,
            AtomicBoolean isTracking,
            AtomicInteger dataOpens,
            AtomicInteger auxOpens
    ) {
        final String dataSuffix = "/" + colName + ".d";
        final String auxSuffix = "/" + colName + ".i";
        return new TestFilesFacadeImpl() {
            @Override
            public long openRODirect(LPSZ name) {
                return track(name, super.openRODirect(name));
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return track(name, super.openRONoCache(name));
            }

            private long track(LPSZ name, long fd) {
                if (fd >= 0 && isTracking.get()) {
                    final CharSequence path = name.asAsciiCharSequence();
                    if (Chars.contains(path, tableFragment)) {
                        if (Chars.endsWith(path, dataSuffix)) {
                            dataOpens.incrementAndGet();
                        } else if (Chars.endsWith(path, auxSuffix)) {
                            auxOpens.incrementAndGet();
                        }
                    }
                }
                return fd;
            }
        };
    }
}
