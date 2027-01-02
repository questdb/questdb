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
import io.questdb.std.ObjList;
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

            final String[][] auxOnlyQueries = {
                    {"SELECT sum(length_bytes(url)), count() FROM aux_ops", "723750\t9000\n"},
                    {"SELECT counter_id, avg(length_bytes(url)), count() FROM aux_ops WHERE url <> '' GROUP BY counter_id ORDER BY counter_id", null},
                    {"SELECT count(url), count() FROM aux_ops", "8250\t9000\n"},
                    {"SELECT counter_id, count(url) FROM aux_ops GROUP BY counter_id ORDER BY counter_id", null},
                    {"SELECT count() FROM aux_ops WHERE url IS NULL", "750\n"},
                    {"SELECT count() FROM aux_ops WHERE url IS NOT NULL", "8250\n"},
                    {"SELECT count() FROM aux_ops WHERE url = ''", "750\n"},
                    {"SELECT count() FROM aux_ops WHERE url = 'abc'", "750\n"},
                    {"SELECT count() FROM aux_ops WHERE url = '123456789'", "750\n"},
                    {"SELECT count() FROM aux_ops WHERE url = 'ééé'", "750\n"},
                    {"SELECT count() FROM aux_ops WHERE url = '😀😀'", "750\n"},
                    {"SELECT count() FROM aux_ops WHERE url IN ('', 'abc', '123456789', NULL)", "3000\n"},
                    {"SELECT count() FROM aux_ops WHERE counter_id = 7 AND url IS NOT NULL", "90\n"},
                    {"SELECT counter_id, length_bytes(url) AS len FROM aux_ops WHERE url <> '' ORDER BY ts DESC LIMIT 20", null}
            };

            for (String[] tc : auxOnlyQueries) {
                final String sql = tc[0];
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesMmapBaseline(engine, compiler, context, sql, tc[1], isTracking);
                Assert.assertEquals("expected url.d never opened for aux-only query: " + sql, 0, urlDataOpens.get());
                Assert.assertTrue("expected url.i opened for aux-only query: " + sql, urlAuxOpens.get() > 0);
            }

            // Re-run with tight query memory limit to exercise memory-bounded ColumnWindow paths.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            try {
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesMmapBaseline(
                        engine,
                        compiler,
                        context,
                        "SELECT counter_id, avg(length_bytes(url)), count() FROM aux_ops WHERE url <> '' GROUP BY counter_id ORDER BY counter_id",
                        null,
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

            final String expectedQ28 = """
                    0\t512.0\t500
                    2\t512.0\t600
                    3\t512.0\t600
                    4\t512.0\t600
                    5\t512.0\t500
                    7\t512.0\t600
                    8\t512.0\t600
                    9\t512.0\t600
                    10\t512.0\t500
                    12\t512.0\t600
                    """;
            urlDataOpens.set(0);
            urlAuxOpens.set(0);
            final PlanAnalysis evidence = assertMatchesMmapBaseline(engine, compiler, context, q28, expectedQ28, isTracking);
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

            final PlanAnalysis ev37 = assertMatchesMmapBaseline(engine, compiler, context, q37, null, isTracking);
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

            final PlanAnalysis evRev = assertMatchesMmapBaseline(engine, compiler, context, q37Reversed, null, isTracking);
            Assert.assertTrue("expected two-phase late windows on reversed Q37", evRev.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            Assert.assertTrue("expected reversed Q37 READ_BYTES << 10 MB", evRev.getMetric(PlanAnalysis.Metric.READ_BYTES) < 3_000_000L);

            // Fixed-width + LIKE conjunction also benefits from late split (rows with x % 200 = 0 and x % 1000 != 0 match /p/0/).
            final String qLike = """
                    SELECT url, count() AS c
                    FROM hits_q37
                    WHERE counter_id = 62 AND url LIKE '%/p/0/%'
                    GROUP BY url
                    ORDER BY c DESC, url ASC
                    """;
            final ObjList<String> expectedLikeUrls = new ObjList<>();
            for (int x = 200; x <= 20_000; x += 200) {
                if (x % 1_000 != 0) {
                    final String xs = Integer.toString(x);
                    expectedLikeUrls.add("https://site.test/p/0/" + "a".repeat(500 - xs.length()) + xs);
                }
            }
            expectedLikeUrls.sort(String::compareTo);
            final StringSink expectedLike = new StringSink();
            for (int i = 0, n = expectedLikeUrls.size(); i < n; i++) {
                expectedLike.put(expectedLikeUrls.getQuick(i)).put("\t1\n");
            }
            final PlanAnalysis evLike = assertMatchesMmapBaseline(engine, compiler, context, qLike, expectedLike.toString(), isTracking);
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
            assertMatchesMmapBaseline(engine, compiler, context, sql, "hello_world_long_value\n", ignored);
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

            final String[][] dataNeededQueries = {
                    // 10-byte constant (exceeds 9-byte VARCHAR inline limit)
                    {"SELECT count() FROM non_aux WHERE url = '1234567890'", "357\n"},
                    // 10 UTF-8 bytes multi-byte constant (5 chars, 10 bytes > 9)
                    {"SELECT count() FROM non_aux WHERE url = 'ééééé'", "357\n"},
                    // 5-element IN list (exceeds Rust TextSet MAX_FEW = 4)
                    {"SELECT count() FROM non_aux WHERE url IN ('a', 'b', 'c', 'd', 'e')", "357\n"},
                    // UTF-8 char length (non-ASCII rows need .d)
                    {"SELECT sum(length(url)) FROM non_aux", null},
                    // Escapes segment as output column
                    {"SELECT url FROM non_aux WHERE url <> '' LIMIT 10", null},
                    // Aggregate needing data bytes
                    {"SELECT min(url), count(DISTINCT url) FROM non_aux", null},
                    // GROUP BY VARCHAR key
                    {"SELECT url, count() FROM non_aux GROUP BY url ORDER BY 2 DESC, 1 ASC LIMIT 5", null},
                    // LIKE filter
                    {"SELECT count() FROM non_aux WHERE url LIKE '%example%'", "357\n"}
            };

            for (String[] tc : dataNeededQueries) {
                final String sql = tc[0];
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesMmapBaseline(engine, compiler, context, sql, tc[1], isTracking);
                Assert.assertTrue("expected url.d opened for query: " + sql, urlDataOpens.get() > 0);
            }

            // Bind variable must NOT be marked aux-only (value length is unknown at plan time).
            urlDataOpens.set(0);
            context.getBindVariableService().clear();
            context.getBindVariableService().setVarchar(0, new Utf8String("1234567890"));
            assertMatchesMmapBaseline(engine, compiler, context, "SELECT count() FROM non_aux WHERE url = $1", "357\n", isTracking);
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
            final PlanAnalysis evAgg = assertMatchesMmapBaseline(engine, compiler, context, sparseAggSql, "52605000\t128000\t27500\t500\n", isTracking);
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
            final StringSink expectedDesc = new StringSink();
            for (int x = 10_000, taken = 0; taken < 30; x -= 20, taken++) {
                expectedDesc.put(x % 20).put('\t')
                        .put(x * 3L).put('\t')
                        .put(x * 7L).put('\t')
                        .put(x * 11L).put("\t55\n");
            }
            urlDataOpens.set(0);
            urlAuxOpens.set(0);
            assertMatchesMmapBaseline(engine, compiler, context, sparseDescSql, expectedDesc.toString(), isTracking);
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
                            final String[][] queries = {
                                    {"SELECT count(url), sum(length_bytes(url)) FROM " + tbl, "4500\t303000\n"},
                                    {"SELECT count(url), sum(length_bytes(url)) FROM " + tbl + " WHERE counter_id = 7", null},
                                    {"SELECT ksum(d), count(url), sum(length_bytes(url)) FROM " + tbl, null},
                                    {"SELECT ksum(d), count(url), sum(length_bytes(url)) FROM " + tbl + " WHERE counter_id = 7", null},
                                    {"SELECT ts, count(url), sum(length_bytes(url)) FROM " + tbl + " SAMPLE BY 1h ORDER BY ts", null},
                                    {"SELECT ts, count(url), sum(length_bytes(url)) FROM " + tbl + " WHERE counter_id = 7 SAMPLE BY 1h FILL(0) ORDER BY ts", null},
                                    {"SELECT length_bytes(url) AS lb FROM " + tbl + " GROUP BY length_bytes(url) ORDER BY lb LIMIT 5", "-1\n0\n3\n200\n"},
                                    {"SELECT lb FROM (SELECT length_bytes(url) AS lb FROM " + tbl + " GROUP BY length_bytes(url) LIMIT 10) ORDER BY lb", "-1\n0\n3\n200\n"},
                                    {"SELECT lb FROM (SELECT DISTINCT length_bytes(url) AS lb FROM " + tbl + " LIMIT 10) ORDER BY lb", "-1\n0\n3\n200\n"}
                            };
                            for (String[] tc : queries) {
                                assertMatchesMmapBaseline(engine, compiler, context, tc[0], tc[1], ignored);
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
                final String[][] observedNeedsData = {
                        {"SELECT sum(CASE WHEN test_latched_counter() THEN 1 ELSE 0 END), sum(length_bytes(url)), count(url) FROM aux_h1m1", "1500\t77400\t1200\n"},
                        {"SELECT counter_id, sum(CASE WHEN test_latched_counter() THEN 1 ELSE 0 END), sum(length_bytes(url)) FROM aux_h1m1 GROUP BY counter_id ORDER BY counter_id", null},
                        {"SELECT sum(length_bytes(url)) FILTER (WHERE test_latched_counter()), count(url) FROM aux_h1m1", "77400\t1200\n"}
                };
                for (String[] tc : observedNeedsData) {
                    final String sql = tc[0];
                    urlDataOpens.set(0);
                    assertMatchesMmapBaseline(engine, compiler, context, sql, tc[1], isTracking);
                    Assert.assertTrue("observed sibling must open url.d for computed VARCHAR arg: " + sql, urlDataOpens.get() > 0);
                }

                // Bare COUNT(url) bypasses InputProjection and stays aux-only even with an observed sibling.
                urlDataOpens.set(0);
                urlAuxOpens.set(0);
                assertMatchesMmapBaseline(
                        engine,
                        compiler,
                        context,
                        "SELECT sum(CASE WHEN test_latched_counter() THEN 1 ELSE 0 END), count(url) FROM aux_h1m1",
                        "1500\t1200\n",
                        isTracking
                );
                Assert.assertEquals("bare count(url) with observed sibling must skip url.d", 0, urlDataOpens.get());
                Assert.assertTrue("bare count(url) must open url.i", urlAuxOpens.get() > 0);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }

            // M1: Casting ColumnExpressions over VARCHAR must never be treated as aux-only pass-throughs.
            // Specifically, COUNT(url::INT) on non-numeric VARCHAR evaluates to 0 (not 1200 non-null aux entries) and opens url.d.
            final String[][] castQueries = {
                    {"SELECT count(url::INT) FROM aux_h1m1", "0\n"},
                    {"SELECT count() FROM aux_h1m1 WHERE url::STRING = 'abc'", "300\n"},
                    {"SELECT sum(length_bytes(url::STRING)) FROM aux_h1m1", "77400\n"},
                    {"SELECT u FROM (SELECT url::STRING AS u FROM aux_h1m1) WHERE u IS NOT NULL ORDER BY u LIMIT 10", null}
            };
            for (String[] tc : castQueries) {
                final String sql = tc[0];
                urlDataOpens.set(0);
                assertMatchesMmapBaseline(engine, compiler, context, sql, tc[1], isTracking);
                Assert.assertTrue("casting VARCHAR ColumnExpression must open url.d: " + sql, urlDataOpens.get() > 0);
            }

            // Valid cast COUNT(num_str::INT) must return 1500.
            final AtomicBoolean ignored = new AtomicBoolean();
            assertMatchesMmapBaseline(engine, compiler, context, "SELECT count(num_str::INT) FROM aux_h1m1", "1500\n", ignored);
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
                    assertMatchesMmapBaseline(engine, compiler, context, sql, null, ignored);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testFixedWidthMultiColumnLateSplitQ40AndQ41CutsReadBytes() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE hits_fixed (
                                ts TIMESTAMP,
                                counter_id INT,
                                is_refresh BYTE,
                                dont_count_hits BYTE,
                                trafic_source_id INT,
                                referer_hash LONG,
                                url_hash LONG,
                                win_w SHORT,
                                win_h SHORT
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // 200_000 rows:
            //   counter_id = 62 -> 1/23 (~4.3%), referer_hash/url_hash match -> 1/2003 (~0.05%),
            //   joint selectivity ~1/46069 (~4-5 rows total) so Phase-2 reads only a tiny fraction.
            //   Full scan for Q40 reads 33 B/row (~6.6 MB); Phase-1 (counter_id + referer_hash) = 12 B/row (~2.4 MB).
            //   Full scan for Q41 reads 26 B/row (~5.2 MB); Phase-1 (counter_id + url_hash) = 12 B/row (~2.4 MB).
            engine.execute(
                    """
                            INSERT INTO hits_fixed
                            SELECT
                                ('2013-07-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 50_000) * 86_400_000_000L + ((x - 1) % 50_000) * 1_000_000L)::TIMESTAMP,
                                CASE WHEN x % 23 = 0 THEN 62 ELSE (1 + (x % 1009))::INT END,
                                CASE WHEN x % 31 = 0 THEN 1::BYTE ELSE 0::BYTE END,
                                CASE WHEN x % 47 = 0 THEN 1::BYTE ELSE 0::BYTE END,
                                CASE WHEN x % 5 < 2 THEN (CASE WHEN x % 2 = 0 THEN -1 ELSE 6 END) ELSE (x % 10)::INT END,
                                CASE WHEN x % 2003 = 0 THEN 3594120000172545465L ELSE (x * 2654435761L + 17L) END,
                                CASE WHEN x % 2003 = 0 THEN 2868770270353813622L ELSE (x * 2246822519L + 31L) END,
                                (800 + ((x * 31) % 1200))::SHORT,
                                (600 + ((x * 37) % 600))::SHORT
                            FROM long_sequence(200_000)
                            """,
                    context
            );
            final AtomicBoolean ignored = new AtomicBoolean();
            final String q40 = """
                    SELECT url_hash, ts, count() AS page_views
                    FROM hits_fixed
                    WHERE counter_id = 62
                      AND ts >= '2013-07-01T00:00:00Z'
                      AND ts <= '2013-07-31T23:59:59Z'
                      AND is_refresh = 0
                      AND trafic_source_id IN (-1, 6)
                      AND referer_hash = 3594120000172545465L
                    GROUP BY url_hash, ts
                    ORDER BY page_views DESC, url_hash ASC, ts ASC
                    LIMIT 10
                    """;
            final PlanAnalysis ev40 = assertMatchesMmapBaseline(engine, compiler, context, q40, null, ignored);
            Assert.assertTrue("Q40 must use two-phase late windows", ev40.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            final long read40 = ev40.getMetric(PlanAnalysis.Metric.READ_BYTES);
            final long needed40 = ev40.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES);
            // 200K x 33B = 6.6 MB full vs ~2.4 MB Phase 1 (+ small alignment slack in direct_io).
            Assert.assertTrue("Q40 READ_BYTES (" + read40 + ") must cut >45% vs 6.6 MB full scan", read40 < 3_600_000L);
            Assert.assertTrue("Q40 NEEDED_READ_BYTES (" + needed40 + ") must cut >50% vs 6.6 MB full scan", needed40 < 3_000_000L);

            // Reversed SQL predicate order (pure infallible) must also split and cut read bytes.
            final String q40Reversed = """
                    SELECT url_hash, ts, count() AS page_views
                    FROM hits_fixed
                    WHERE is_refresh = 0
                      AND trafic_source_id IN (-1, 6)
                      AND referer_hash = 3594120000172545465L
                      AND counter_id = 62
                    GROUP BY url_hash, ts
                    ORDER BY page_views DESC, url_hash ASC, ts ASC
                    LIMIT 10
                    """;
            final PlanAnalysis ev40Rev = assertMatchesMmapBaseline(engine, compiler, context, q40Reversed, null, ignored);
            Assert.assertTrue("reversed Q40 must use late windows", ev40Rev.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            Assert.assertTrue("reversed Q40 READ_BYTES must cut >45%", ev40Rev.getMetric(PlanAnalysis.Metric.READ_BYTES) < 3_600_000L);

            final String q41 = """
                    SELECT win_w, win_h, count() AS page_views
                    FROM hits_fixed
                    WHERE counter_id = 62
                      AND ts >= '2013-07-01T00:00:00Z'
                      AND ts <= '2013-07-31T23:59:59Z'
                      AND is_refresh = 0
                      AND dont_count_hits = 0
                      AND url_hash = 2868770270353813622L
                    GROUP BY win_w, win_h
                    ORDER BY page_views DESC, win_w ASC, win_h ASC
                    LIMIT 10
                    """;
            final PlanAnalysis ev41 = assertMatchesMmapBaseline(engine, compiler, context, q41, null, ignored);
            Assert.assertTrue("Q41 must use two-phase late windows", ev41.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            final long read41 = ev41.getMetric(PlanAnalysis.Metric.READ_BYTES);
            final long needed41 = ev41.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES);
            // 200K x 26B = 5.2 MB full vs ~2.4 MB Phase 1.
            Assert.assertTrue("Q41 READ_BYTES (" + read41 + ") must cut >30% vs 5.2 MB full scan", read41 < 3_600_000L);
            Assert.assertTrue("Q41 NEEDED_READ_BYTES (" + needed41 + ") must cut >40% vs 5.2 MB full scan", needed41 < 3_000_000L);

            // Dense/unselective fixed-width filter must adaptively fall back to 1-phase without error.
            final String denseFixed = """
                    SELECT win_w, win_h, count() AS c
                    FROM hits_fixed
                    WHERE trafic_source_id IN (-1, 6, 0, 1, 2, 3, 4, 5, 7, 8, 9)
                      AND is_refresh = 0
                      AND counter_id <> -999
                    GROUP BY win_w, win_h
                    ORDER BY c DESC, win_w ASC, win_h ASC
                    LIMIT 10
                    """;
            assertMatchesMmapBaseline(engine, compiler, context, denseFixed, null, ignored);
        }, configuration, LOG));
    }

    @Test
    public void testMultiVarcharLateSplitQ21AndQ22WithPhase1AuxOnlyCutsReadBytes() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger spDataOpens = new AtomicInteger();
        final AtomicInteger spAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("hits_multi_v", "search_phrase", isTracking, spDataOpens, spAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE hits_multi_v (
                                ts TIMESTAMP,
                                user_id LONG,
                                title VARCHAR,
                                url VARCHAR,
                                search_phrase VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // 4 partitions x 10_000 rows = 40_000 rows.
            //   url.d ~= 40K x 520B ~= 20.8 MB; title.d ~= 40K x 80B ~= 3.2 MB; search_phrase.d ~= 4K x 120B ~= 0.5 MB.
            //   Partitions 0..2 have NULL search_phrase (clustered!), partition 3 has ~80% non-null search_phrase
            //   (testing both 2-phase skipping on sparse/clustered windows AND 1-phase fallback on dense windows!).
            //   title LIKE '%Google%' matches 1/500 rows (0.2%) across all partitions.
            engine.execute(
                    """
                            INSERT INTO hits_multi_v
                            SELECT
                                ('2013-07-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000_000L)::TIMESTAMP,
                                (x * 1315423911L) % 5003,
                                CASE WHEN x % 500 = 0 THEN concat('Google Headline ', (x % 17)::VARCHAR, ' ', lpad(x::VARCHAR, 60, 't'))
                                     ELSE concat('Regular Title ', (x % 31)::VARCHAR, ' ', lpad(x::VARCHAR, 60, 'r')) END,
                                CASE WHEN x % 1000 = 0 THEN concat('https://news.google.com/a/', (x % 13)::VARCHAR, '/', lpad(x::VARCHAR, 500, 'g'))
                                     WHEN x % 250 = 0 THEN concat('https://search-google-mirror.org/p/', (x % 13)::VARCHAR, '/', lpad(x::VARCHAR, 500, 'm'))
                                     ELSE concat('https://shop.example.org/item/', (x % 97)::VARCHAR, '/', lpad(x::VARCHAR, 500, 'u')) END,
                                CASE WHEN x <= 30_000 THEN (CASE WHEN x % 2000 = 0 THEN concat('rare_phrase_', (x % 7)::VARCHAR, '_', lpad(x::VARCHAR, 100, 's')) ELSE NULL END)
                                     WHEN x % 5 = 0 THEN NULL
                                     ELSE concat('dense_phrase_', (x % 29)::VARCHAR, '_', lpad(x::VARCHAR, 100, 's')) END
                            FROM long_sequence(40_000)
                            """,
                    context
            );
            // Add a later partition after ALTER ADD COLUMN to verify column-top > 0 with Phase-1 aux-only override.
            engine.execute("ALTER TABLE hits_multi_v ADD COLUMN extra VARCHAR", context);
            engine.execute(
                    """
                            INSERT INTO hits_multi_v
                            SELECT
                                ('2013-07-05T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x * 1315423911L) % 5003,
                                CASE WHEN x % 500 = 0 THEN concat('Google New ', lpad(x::VARCHAR, 60, 'n')) ELSE lpad(x::VARCHAR, 60, 'x') END,
                                concat('https://shop.example.org/new/', lpad(x::VARCHAR, 500, 'v')),
                                NULL,
                                lpad(x::VARCHAR, 100, 'e')
                            FROM long_sequence(5_000)
                            """,
                    context
            );

            // 1. Q22 (Case 2 split + Phase-1 aux-only on search_phrase):
            //    Phase 1 = search_phrase IS NOT NULL (aux-only!) AND title LIKE '%Google%'
            //    Phase 2 = url NOT LIKE '%.google.%' (+ payload search_phrase.d, user_id, url)
            final String q22 = """
                    SELECT search_phrase, min(url), min(title), count() AS c, count_distinct(user_id)
                    FROM hits_multi_v
                    WHERE title LIKE '%Google%'
                      AND url NOT LIKE '%.google.%'
                      AND search_phrase IS NOT NULL
                    GROUP BY search_phrase
                    ORDER BY c DESC, search_phrase ASC
                    LIMIT 10
                    """;
            final PlanAnalysis ev22 = assertMatchesMmapBaseline(engine, compiler, context, q22, null, isTracking);
            Assert.assertTrue("Q22 must use two-phase late windows", ev22.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            final long read22 = ev22.getMetric(PlanAnalysis.Metric.READ_BYTES);
            // Full scan reads >26 MB (url.d alone is ~23.4 MB); Phase 1 reads only title (~3.6 MB) + search_phrase.i (0.7 MB).
            Assert.assertTrue("Q22 READ_BYTES (" + read22 + ") must skip ~23 MB url.d", read22 < 10_000_000L);

            // Reversed Q22 predicate order (pure infallible) must produce identical split and savings.
            final String q22Rev = """
                    SELECT search_phrase, min(url), min(title), count() AS c, count_distinct(user_id)
                    FROM hits_multi_v
                    WHERE url NOT LIKE '%.google.%'
                      AND search_phrase IS NOT NULL
                      AND title LIKE '%Google%'
                    GROUP BY search_phrase
                    ORDER BY c DESC, search_phrase ASC
                    LIMIT 10
                    """;
            final PlanAnalysis ev22Rev = assertMatchesMmapBaseline(engine, compiler, context, q22Rev, null, isTracking);
            Assert.assertTrue("reversed Q22 must use late windows", ev22Rev.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            Assert.assertTrue("reversed Q22 READ_BYTES must skip url.d", ev22Rev.getMetric(PlanAnalysis.Metric.READ_BYTES) < 10_000_000L);

            // 2. Q21 with GROUP BY search_phrase (Case 3 split + Phase-1 aux-only on search_phrase):
            //    Skips url.d on the 4 sparse/empty partitions and falls back cleanly on the dense partition 3.
            final String q21Group = """
                    SELECT search_phrase, min(url), count() AS c
                    FROM hits_multi_v
                    WHERE url LIKE '%google%'
                      AND search_phrase IS NOT NULL
                    GROUP BY search_phrase
                    ORDER BY c DESC, search_phrase ASC
                    LIMIT 10
                    """;
            final PlanAnalysis ev21Group = assertMatchesMmapBaseline(engine, compiler, context, q21Group, null, isTracking);
            Assert.assertTrue("Q21 GROUP BY must use late windows on sparse partitions", ev21Group.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            // 35K of 45K rows have ~0% non-null search_phrase, saving >15 MB of url.d vs ~24 MB full scan.
            Assert.assertTrue("Q21 GROUP BY READ_BYTES (" + ev21Group.getMetric(PlanAnalysis.Metric.READ_BYTES) + ") must cut >50%",
                    ev21Group.getMetric(PlanAnalysis.Metric.READ_BYTES) < 12_000_000L);

            // 3. Q21 COUNT(*) (global aux-only search_phrase -> search_phrase.d NEVER opened!).
            spDataOpens.set(0);
            spAuxOpens.set(0);
            final String q21Count = """
                    SELECT count()
                    FROM hits_multi_v
                    WHERE url LIKE '%google%'
                      AND search_phrase IS NOT NULL
                    """;
            final PlanAnalysis ev21Count = assertMatchesMmapBaseline(engine, compiler, context, q21Count, "15\n", isTracking);
            Assert.assertEquals("Q21 COUNT(*) must never open search_phrase.d", 0, spDataOpens.get());
            Assert.assertTrue("Q21 COUNT(*) must open search_phrase.i", spAuxOpens.get() > 0);
            Assert.assertTrue("Q21 COUNT(*) must use late windows", ev21Count.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            Assert.assertTrue("Q21 COUNT(*) READ_BYTES must skip url.d on sparse partitions",
                    ev21Count.getMetric(PlanAnalysis.Metric.READ_BYTES) < 12_000_000L);

            // 4. Tight query memory limit exercises ColumnWindow.keepRest + 2-phase <-> 1-phase transitions
            //    with Phase-1 aux-only override (and verifies zero memory leak).
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try {
                assertMatchesMmapBaseline(engine, compiler, context, q21Group, null, isTracking);
                assertMatchesMmapBaseline(engine, compiler, context, q22, null, isTracking);
                // Backward scan over Phase-1 aux-only late split.
                final String q21Backward = """
                        SELECT ts, search_phrase, url
                        FROM hits_multi_v
                        WHERE url LIKE '%google%'
                          AND search_phrase IS NOT NULL
                        ORDER BY ts DESC
                        LIMIT 20
                        """;
                assertMatchesMmapBaseline(engine, compiler, context, q21Backward, null, isTracking);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }, configuration, LOG));
    }

    @Test
    public void testFallibleAndVolatileConjunctsNeverReorderedAcrossNewSplitTiers() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE guard_t (
                                ts TIMESTAMP,
                                a INT,
                                counter_id INT,
                                payload LONG,
                                title VARCHAR,
                                url VARCHAR,
                                search_phrase VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO guard_t VALUES
                                ('2024-01-01T00:00:00.000000Z', 0, 1,  100L, '',      'https://a.google.com/1', NULL),
                                ('2024-01-01T00:00:01.000000Z', 0, 62, 200L, 'ok',    'https://shop.example/2', 'query2'),
                                ('2024-01-01T00:00:02.000000Z', 2, 62, 300L, 'Google','https://shop.example/3', 'query3')
                            """,
                    context
            );
            final AtomicBoolean ignored = new AtomicBoolean();

            // Case 2 guard: `url NOT LIKE '%.google.%'` drops row 0 (`title = ''`), so
            // `(1::DECIMAL(5,0) / length_bytes(title)::DECIMAL(5,0)) > 0` must NOT be reordered ahead of `url NOT LIKE`.
            assertMatchesMmapBaseline(
                    engine,
                    compiler,
                    context,
                    "SELECT url, title FROM guard_t WHERE url NOT LIKE '%.google.%' AND (1::DECIMAL(5,0) / length_bytes(title)::DECIMAL(5,0)) > 0",
                    "",
                    ignored
            );

            // Case 3 guard: `url LIKE '%example%'` drops row 0 (`title = ''`, `search_phrase = NULL`), and fallible
            // division must not reorder across `search_phrase IS NOT NULL`.
            assertMatchesMmapBaseline(
                    engine,
                    compiler,
                    context,
                    "SELECT url, search_phrase FROM guard_t WHERE url LIKE '%example%' AND (1::DECIMAL(5,0) / length_bytes(title)::DECIMAL(5,0)) > 0 AND search_phrase IS NOT NULL",
                    "",
                    ignored
            );

            // Case 4 guard (all fixed-width scan): `a <> 0` drops rows 0 & 1 (`a = 0`) before decimal division by zero;
            // and leading `(1::DECIMAL(5,0) / a::DECIMAL(5,0)) > 0 AND counter_id = 62` MUST fail on row 0 (`a = 0, counter_id = 1`)
            // rather than reordering `counter_id = 62` ahead and masking the error!
            assertMatchesMmapBaseline(
                    engine,
                    compiler,
                    context,
                    "SELECT payload, counter_id FROM guard_t WHERE a <> 0 AND (1::DECIMAL(5,0) / a::DECIMAL(5,0)) > 0 AND counter_id = 62",
                    "",
                    ignored
            );
            final QueryEngine prev = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = compiler.compile(
                        "SELECT payload FROM guard_t WHERE (1::DECIMAL(5,0) / a::DECIMAL(5,0)) > 0 AND counter_id = 62",
                        context
                ).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(context)) {
                    while (c.hasNext()) {
                        // expected to fail on row 0 (a = 0) before counter_id = 62 drops it
                    }
                    Assert.fail("expected division by zero from leading fallible conjunct");
                } catch (Exception expected) {
                    TestUtils.assertContains(expected.getMessage(), "Division by zero");
                }
            } finally {
                context.setQueryEngine(prev);
            }

            // Volatile conjunct in Case 4 must not be reordered.
            assertMatchesMmapBaseline(
                    engine,
                    compiler,
                    context,
                    "SELECT payload FROM guard_t WHERE rnd_int(0, 1, 0) >= 0 AND counter_id = 62",
                    "200\n300\n",
                    ignored
            );

            // Observed conjunct in Case 2/3/4 must preserve exact call order and not reorder.
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            });
            try {
                final QueryEngine prev2 = context.getQueryEngine();
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory f = compiler.compile(
                            "SELECT payload FROM guard_t WHERE test_latched_counter() AND counter_id = 62",
                            context
                    ).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(context)) {
                        int rows = 0;
                        while (c.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(2, rows);
                        // All 3 rows evaluated by leading observed predicate before counter_id = 62.
                        Assert.assertEquals(3, TestLatchedCounterFunctionFactory.getCount());
                    }
                } finally {
                    context.setQueryEngine(prev2);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, configuration, LOG));
    }

    @Test
    public void testServerCallsAndCustomClockDoNotCrashAuxOnlyFilter() throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger titleDataOpens = new AtomicInteger();
        final AtomicInteger titleAuxOpens = new AtomicInteger();
        final FilesFacade ff = trackingFilesFacade("server_aux", "title", isTracking, titleDataOpens, titleAuxOpens);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE server_aux (
                                ts TIMESTAMP,
                                title VARCHAR,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // Include > 9-byte out-of-line VARCHAR rows so Java ServerColumns reading an aux-only
            // (dataAddr=0, dataLim=0) window would immediately throw "varchar is outside of file boundary".
            engine.execute(
                    """
                            INSERT INTO server_aux
                            SELECT
                                ('2024-01-01'::TIMESTAMP + ((x - 1) / 2_000) * 86_400_000_000L + ((x - 1) % 2_000) * 1_000_000L)::TIMESTAMP,
                                CASE (x % 6)::INT
                                    WHEN 0 THEN 'abc'
                                    WHEN 1 THEN NULL
                                    WHEN 2 THEN ''
                                    WHEN 3 THEN 'ééééé_out_of_line_utf8'
                                    ELSE concat('out_of_line_title_value_', lpad(x::VARCHAR, 48, 't'))
                                END,
                                concat('https://example.org/page/', lpad(x::VARCHAR, 128, 'u'))
                            FROM long_sequence(4_000)
                            """,
                    context
            );

            // 1. Server function call (`txid_current()`) routes the filter predicate to ServerColumns:
            //    both Phase-1 late-filter (`SELECT title, url`) and whole-scan (`SELECT count()`)
            //    must open title.d and match mmap baseline exactly.
            titleDataOpens.set(0);
            assertMatchesMmapBaseline(
                    engine,
                    compiler,
                    context,
                    "SELECT title, url FROM server_aux WHERE title = 'abc' AND txid_current() >= 0 ORDER BY url LIMIT 20",
                    null,
                    isTracking
            );
            Assert.assertTrue("expected title.d opened when predicate calls txid_current()", titleDataOpens.get() > 0);

            titleDataOpens.set(0);
            assertMatchesMmapBaseline(
                    engine,
                    compiler,
                    context,
                    "SELECT count() FROM server_aux WHERE title = 'abc' AND txid_current() >= 0",
                    "666\n",
                    isTracking
            );
            Assert.assertTrue("expected title.d opened for whole-scan txid_current() predicate", titleDataOpens.get() > 0);

            // 2. Volatile clock (`systimestamp()`) under a custom MicrosecondClock routes to ServerColumns:
            //    verify isSystemClock() is false so ServerColumns runs, and title.d is opened with zero leaks.
            final long[] clockTicks = {1_704_067_200_000_000L};
            testMicrosClock = () -> clockTicks[0] += 10L;
            try {
                Assert.assertFalse("expected custom MicrosecondClock in test context", context.isSystemClock());

                titleDataOpens.set(0);
                assertMatchesMmapBaseline(
                        engine,
                        compiler,
                        context,
                        "SELECT title, url FROM server_aux WHERE title = 'abc' AND systimestamp() > 0 ORDER BY url LIMIT 20",
                        null,
                        isTracking
                );
                Assert.assertTrue("expected title.d opened when predicate calls systimestamp()", titleDataOpens.get() > 0);

                titleDataOpens.set(0);
                assertMatchesMmapBaseline(
                        engine,
                        compiler,
                        context,
                        "SELECT count() FROM server_aux WHERE title = 'abc' AND systimestamp() > 0",
                        "666\n",
                        isTracking
                );
                Assert.assertTrue("expected title.d opened for whole-scan systimestamp() predicate", titleDataOpens.get() > 0);

                titleDataOpens.set(0);
                assertMatchesMmapBaseline(
                        engine,
                        compiler,
                        context,
                        "SELECT title, url FROM server_aux WHERE title = 'abc' AND sysdate() > 0 ORDER BY url LIMIT 20",
                        null,
                        isTracking
                );
                Assert.assertTrue("expected title.d opened when predicate calls sysdate()", titleDataOpens.get() > 0);
            } finally {
                testMicrosClock = defaultMicrosecondClock;
            }
        }, configuration, LOG));
    }

    private PlanAnalysis assertMatchesMmapBaseline(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String explicitExpected,
            AtomicBoolean isTracking
    ) throws Exception {
        final StringSink baseline = new StringSink();
        final StringSink actual = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        final String prevMode = configuration.getBatchReadMode().getName();
        final boolean prevLateMat = configuration.isBatchReadLateMaterializationEnabled();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "false");
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(cursor, factory.getMetadata(), baseline, false, false);
            }
            if (explicitExpected != null) {
                TestUtils.assertEquals("mmap baseline mismatch for " + sql, explicitExpected, baseline);
            }

            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, String.valueOf(prevLateMat));
            isTracking.set(true);
            try (BatchMetrics batchMetrics = BatchMetrics.open()) {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
                } finally {
                    isTracking.set(false);
                }
                TestUtils.assertEquals(sql, baseline, actual);
                return batchMetrics.metrics();
            }
        } finally {
            isTracking.set(false);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, String.valueOf(prevLateMat));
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
