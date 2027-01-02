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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Verifies two-phase sparse variable-size {@code .d} {@code pread} materialization on native {@code mmap} scans,
 * adaptive dense backoff (zero seesaw on sequential/dense scans), all variable-size column types and value edge
 * cases, WAL/column-top/mixed-partition/backward/LIMIT/parallel/join execution, and OOM/IO fault recovery.
 */
public class NativeMmapSparseLateReadTest extends AbstractCairoTest {

    @Before
    @Override
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, true);
    }

    @Test
    public void testAllVarSizeTypesAndValueEdgeCases() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("var_types");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE var_types (
                                ts TIMESTAMP,
                                id INT,
                                v VARCHAR,
                                s STRING,
                                b BINARY,
                                a DOUBLE[],
                                a2 DOUBLE[][]
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // 16_000 rows in one partition so every var-size .d file is well above 64 KiB,
            // with non-8-byte-aligned trailing VARCHAR bytes at EOF.
            engine.execute(
                    """
                            INSERT INTO var_types
                            SELECT
                                ('2024-02-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                CASE
                                    WHEN x = 16000 THEN 'eof_13bytes!!'
                                    WHEN x % 500 = 1 THEN NULL
                                    WHEN x % 500 = 2 THEN ''
                                    WHEN x % 500 = 3 THEN 'a'
                                    WHEN x % 500 = 4 THEN '123456789'
                                    WHEN x % 500 = 5 THEN '1234567890'
                                    WHEN x % 500 = 6 THEN 'ééé'
                                    WHEN x % 500 = 7 THEN '😀😀'
                                    WHEN x % 500 = 8 THEN concat('🚀🎉🔥🌟-utf8-', lpad(x::VARCHAR, 80, 'u'))
                                    WHEN x % 500 = 9 THEN concat('huge-', lpad(x::VARCHAR, 70_000, 'h'))
                                    ELSE concat('pad-v-', lpad(x::VARCHAR, 180, 'x'))
                                END,
                                CASE
                                    WHEN x % 500 = 1 THEN NULL
                                    WHEN x % 500 = 2 THEN ''
                                    WHEN x % 500 = 8 THEN concat('str-é🚀-', lpad(x::VARCHAR, 60, 's'))
                                    ELSE concat('pad-s-', lpad(x::VARCHAR, 120, 'y'))
                                END,
                                CASE
                                    WHEN x % 500 = 1 THEN NULL::BINARY
                                    WHEN x % 500 = 2 THEN rnd_bin(1, 1, 0)
                                    WHEN x % 500 = 9 THEN rnd_bin(4096, 4096, 0)
                                    ELSE rnd_bin(100, 120, 0)
                                END,
                                CASE
                                    WHEN x % 500 = 1 THEN NULL
                                    WHEN x % 500 = 2 THEN ARRAY[]::DOUBLE[]
                                    ELSE ARRAY[x::DOUBLE, (x + 0.5)::DOUBLE, (x * 2.0)::DOUBLE, -x::DOUBLE, 0.0]
                                END,
                                CASE
                                    WHEN x % 500 = 1 THEN NULL
                                    ELSE ARRAY[ARRAY[x::DOUBLE, 1.5], ARRAY[-2.5, (x + 1)::DOUBLE]]
                                END
                            FROM long_sequence(16_000)
                            """,
                    context
            );

            // Sparse hit covering out-of-line UTF-8, huge 70 KiB string, STRING, BINARY, 1D & 2D arrays, plus EOF row.
            spy.reset();
            final PrintedResult sparseAllOut = assertSparseMatchesBaseline(
                    compiler,
                    context,
                    "SELECT id, v, s, b, a, a2 FROM var_types WHERE id IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9) ORDER BY ts",
                    spy
            );
            Assert.assertEquals(320L, sparseAllOut.rows());
            TestUtils.assertContains(sparseAllOut.text(), "eof_13bytes!!");
            Assert.assertTrue("expected v.d pread", spy.dataReads("v") > 0);
            Assert.assertTrue("expected s.d pread", spy.dataReads("s") > 0);
            Assert.assertTrue("expected b.d pread", spy.dataReads("b") > 0);
            Assert.assertTrue("expected a.d pread", spy.dataReads("a") > 0);
            Assert.assertTrue("expected a2.d pread", spy.dataReads("a2") > 0);

            // Backward scan over sparse varlen columns + LIMIT.
            spy.reset();
            final PrintedResult backwardLimOut = assertSparseMatchesBaseline(
                    compiler,
                    context,
                    "SELECT id, v, s, b, a, a2 FROM var_types WHERE id = 8 ORDER BY ts DESC LIMIT 15",
                    spy
            );
            Assert.assertEquals(15L, backwardLimOut.rows());
            Assert.assertTrue("expected v.d pread on backward scan", spy.dataReads("v") > 0);
            Assert.assertTrue("expected s.d pread on backward scan", spy.dataReads("s") > 0);
            Assert.assertTrue("expected b.d pread on backward scan", spy.dataReads("b") > 0);
            Assert.assertTrue("expected a.d pread on backward scan", spy.dataReads("a") > 0);

            // Sparse hit where every surviving VARCHAR row is NULL or <= 9B inlined: zero v.d preads!
            final StringBuilder expectedInlined = new StringBuilder();
            for (int block = 0; block < 32; block++) {
                expectedInlined.append("1\t\n");
                expectedInlined.append("2\t\n");
                expectedInlined.append("3\ta\n");
                expectedInlined.append("4\t123456789\n");
                expectedInlined.append("6\tééé\n");
                expectedInlined.append("7\t😀😀\n");
            }
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, v FROM var_types WHERE id IN (1, 2, 3, 4, 6, 7) ORDER BY ts",
                    expectedInlined,
                    spy
            );
            Assert.assertEquals("all-null/inlined sparse VARCHAR must not pread v.d", 0, spy.dataReads("v"));

            // Verify GROUP BY and ORDER BY consuming materialized SparseStorage values.
            spy.reset();
            assertSparseMatchesBaseline(
                    compiler,
                    context,
                    "SELECT v, count(), avg(a[1]) FROM var_types WHERE id IN (1, 2, 5, 8, 9) GROUP BY v ORDER BY v",
                    spy
            );
            Assert.assertTrue("expected v.d pread under GROUP BY", spy.dataReads("v") > 0);
            Assert.assertTrue("expected a.d pread under GROUP BY", spy.dataReads("a") > 0);
        }, configuration, LOG));
    }

    @Test
    public void testColumnTopBackwardLimitPartitionByNoneAndWal() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("col_top");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            // 1. ALTER TABLE ADD COLUMN (columnTop > 0) across forward, backward, and LIMIT queries.
            engine.execute(
                    """
                            CREATE TABLE col_top (
                                ts TIMESTAMP,
                                id INT,
                                base_v VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO col_top
                            SELECT
                                ('2024-03-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 400)::INT,
                                concat('base-', lpad(x::VARCHAR, 180, 'b'))
                            FROM long_sequence(8_000)
                            """,
                    context
            );
            engine.execute("ALTER TABLE col_top ADD COLUMN added_v VARCHAR", context);
            engine.execute("ALTER TABLE col_top ADD COLUMN added_s STRING", context);
            engine.execute("ALTER TABLE col_top ADD COLUMN added_a DOUBLE[]", context);
            engine.execute(
                    """
                            INSERT INTO col_top
                            SELECT
                                ('2024-03-01'::TIMESTAMP + (8000 + x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 400)::INT,
                                concat('base2-', lpad(x::VARCHAR, 180, 'b')),
                                concat('added-v-', lpad(x::VARCHAR, 200, 'v')),
                                concat('added-s-', lpad(x::VARCHAR, 120, 's')),
                                ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE, (x + 3)::DOUBLE, (x + 4)::DOUBLE, (x + 5)::DOUBLE, (x + 6)::DOUBLE, (x + 7)::DOUBLE, (x + 8)::DOUBLE, (x + 9)::DOUBLE]
                            FROM long_sequence(12_000)
                            """,
                    context
            );

            final List<String> colTopRows = new ArrayList<>();
            for (long x = 17; x <= 8_000; x += 400) {
                colTopRows.add("17\tbase-" + lpad(x, 180, 'b') + "\t\t\tnull\n");
            }
            for (long x = 17; x <= 12_000; x += 400) {
                final StringBuilder arr = new StringBuilder("[");
                for (int i = 0; i < 10; i++) {
                    if (i > 0) {
                        arr.append(',');
                    }
                    arr.append((double) (x + i));
                }
                arr.append(']');
                colTopRows.add("17\tbase2-" + lpad(x, 180, 'b')
                        + "\tadded-v-" + lpad(x, 200, 'v')
                        + "\tadded-s-" + lpad(x, 120, 's')
                        + '\t' + arr + '\n');
            }
            final StringBuilder expectedColTopAsc = new StringBuilder();
            for (String row : colTopRows) {
                expectedColTopAsc.append(row);
            }
            final StringBuilder expectedColTopDesc = new StringBuilder();
            for (int i = colTopRows.size() - 1; i >= 0; i--) {
                expectedColTopDesc.append(colTopRows.get(i));
            }
            final StringBuilder expectedColTopLim5 = new StringBuilder();
            for (long x = 11_617; x >= 10_017; x -= 400) {
                expectedColTopLim5.append("17\tadded-v-").append(lpad(x, 200, 'v')).append('\n');
            }

            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, base_v, added_v, added_s, added_a FROM col_top WHERE id = 17 ORDER BY ts",
                    expectedColTopAsc,
                    spy
            );
            Assert.assertTrue("expected added_v.d pread after columnTop", spy.dataReads("added_v") > 0);
            Assert.assertTrue("expected added_s.d pread after columnTop", spy.dataReads("added_s") > 0);
            Assert.assertTrue("expected added_a.d pread after columnTop", spy.dataReads("added_a") > 0);

            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, base_v, added_v, added_s, added_a FROM col_top WHERE id = 17 ORDER BY ts DESC",
                    expectedColTopDesc,
                    spy
            );
            Assert.assertTrue("expected added_v.d pread on backward scan with columnTop", spy.dataReads("added_v") > 0);

            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, added_v FROM col_top WHERE id = 17 ORDER BY ts DESC LIMIT 5",
                    expectedColTopLim5,
                    spy
            );

            // 2. PARTITION BY NONE (unpartitioned, without designated timestamp).
            engine.execute(
                    """
                            CREATE TABLE col_top_none (
                                id INT,
                                url VARCHAR
                            )
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO col_top_none
                            SELECT
                                (x % 500)::INT,
                                concat('https://none.example/', lpad(x::VARCHAR, 200, 'n'))
                            FROM long_sequence(16_000)
                            """,
                    context
            );
            final StringBuilder expectedNone = new StringBuilder();
            for (long x = 23; x <= 16_000; x += 500) {
                expectedNone.append("23\thttps://none.example/").append(lpad(x, 200, 'n')).append('\n');
            }
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, url FROM col_top_none WHERE id = 23",
                    expectedNone,
                    spy
            );
            Assert.assertTrue("expected url.d pread on PARTITION BY NONE table", spy.dataReads("url") > 0);

            // 3. Mixed Native + Parquet partitions in the same table.
            engine.execute(
                    """
                            CREATE TABLE col_top_mixed (
                                ts TIMESTAMP,
                                id INT,
                                title VARCHAR,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO col_top_mixed
                            SELECT
                                ('2024-04-01'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                CASE WHEN x % 300 = 0 THEN concat('Google hit ', lpad(x::VARCHAR, 80, 't')) ELSE concat('other ', lpad(x::VARCHAR, 80, 't')) END,
                                CASE WHEN x % 600 = 0 THEN concat('https://maps.google.com/', lpad(x::VARCHAR, 200, 'u')) ELSE concat('https://example.org/', lpad(x::VARCHAR, 200, 'u')) END
                            FROM long_sequence(20_000)
                            """,
                    context
            );
            engine.execute("ALTER TABLE col_top_mixed CONVERT PARTITION TO PARQUET WHERE ts < '2024-04-02'", context);
            final StringBuilder expectedMixed = new StringBuilder();
            for (long x = 300; x <= 20_000; x += 600) {
                expectedMixed.append(x % 500).append("\tGoogle hit ").append(lpad(x, 80, 't'))
                        .append("\thttps://example.org/").append(lpad(x, 200, 'u')).append('\n');
            }
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, title, url FROM col_top_mixed WHERE title LIKE '%Google%' AND url NOT LIKE '%.google.%' ORDER BY ts",
                    expectedMixed,
                    spy
            );
            Assert.assertTrue("expected url.d pread on native partition of mixed table", spy.dataReads("url") > 0);
        }, configuration, LOG));

        // 4. WAL table with out-of-order writes.
        final SparseReadSpy walSpy = new SparseReadSpy("wal_sparse");
        assertMemoryLeak(walSpy, () -> {
            execute(
                    """
                            CREATE TABLE wal_sparse (
                                ts TIMESTAMP,
                                id INT,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO wal_sparse
                            SELECT
                                ('2024-05-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 400)::INT,
                                concat('https://wal.example/', lpad(x::VARCHAR, 200, 'w'))
                            FROM long_sequence(12_000)
                            """
            );
            // Out-of-order commit into the same partition
            execute(
                    """
                            INSERT INTO wal_sparse
                            SELECT
                                ('2024-05-01'::TIMESTAMP + (x - 1) * 1_500_000L + 500_000L)::TIMESTAMP,
                                (x % 400)::INT,
                                concat('https://wal-ooo.example/', lpad(x::VARCHAR, 200, 'o'))
                            FROM long_sequence(4_000)
                            """
            );
            drainWalQueue();

            final List<TimestampedRow> walRows = new ArrayList<>();
            for (long x = 11; x <= 12_000; x += 400) {
                walRows.add(new TimestampedRow((x - 1) * 1_000_000L, "11\thttps://wal.example/" + lpad(x, 200, 'w') + "\n"));
            }
            for (long x = 11; x <= 4_000; x += 400) {
                walRows.add(new TimestampedRow((x - 1) * 1_500_000L + 500_000L, "11\thttps://wal-ooo.example/" + lpad(x, 200, 'o') + "\n"));
            }
            walRows.sort(Comparator.comparingLong(TimestampedRow::ts));
            final StringBuilder expectedWal = new StringBuilder();
            for (TimestampedRow r : walRows) {
                expectedWal.append(r.line());
            }

            walSpy.reset();
            assertSparseMatchesExpected(
                    engine,
                    sqlExecutionContext,
                    "SELECT id, url FROM wal_sparse WHERE id = 11 ORDER BY ts",
                    expectedWal,
                    walSpy
            );
            Assert.assertTrue("expected url.d pread on WAL table", walSpy.dataReads("url") > 0);
        });
    }

    @Test
    public void testFailurePathsMemoryTrackerOomAndIoFaultInjection() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("fault_tbl");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE fault_tbl (
                                ts TIMESTAMP,
                                id INT,
                                title VARCHAR,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO fault_tbl
                            SELECT
                                ('2024-06-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                CASE WHEN x % 500 = 13 THEN concat('Google ', lpad(x::VARCHAR, 100, 't')) ELSE concat('other ', lpad(x::VARCHAR, 100, 't')) END,
                                concat('https://fault.example/', lpad(x::VARCHAR, 220, 'u'))
                            FROM long_sequence(16_000)
                            """,
                    context
            );

            final String sql = "SELECT id, url FROM fault_tbl WHERE id = 13 ORDER BY ts";
            final StringBuilder expectedBuf = new StringBuilder();
            for (long x = 13; x <= 16_000; x += 500) {
                expectedBuf.append("13\thttps://fault.example/").append(lpad(x, 220, 'u')).append('\n');
            }
            final String expected = expectedBuf.toString();

            // 1. Partial pread return (max 17 bytes per read call) must loop cleanly and match expected rows.
            spy.reset();
            spy.maxReadChunkBytes.set(17);
            try {
                final String actual = printTracked(compiler, context, sql, spy);
                TestUtils.assertEquals("partial pread chunking", expected, actual);
                Assert.assertTrue("expected many chunked preads on url.d", spy.dataReads("url") > 10);
            } finally {
                spy.maxReadChunkBytes.set(0);
            }

            // 2. openRONoCache failure (-1) must fall back cleanly to mmap with exact results.
            spy.reset();
            spy.failOpen.set(true);
            try {
                final String actual = printTracked(compiler, context, sql, spy);
                TestUtils.assertEquals("openRONoCache fallback", expected, actual);
                Assert.assertEquals("no pread when openRONoCache fails", 0, spy.dataReads("url"));
            } finally {
                spy.failOpen.set(false);
            }

            // 3. pread I/O error (-1) must throw CairoException, leak nothing, and leave table usable.
            spy.reset();
            spy.failReadResult.set(-1);
            try {
                try {
                    printTracked(compiler, context, sql, spy);
                    Assert.fail("expected CairoException on pread I/O error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not read sparse native column data");
                }
            } finally {
                spy.failReadResult.set(Integer.MIN_VALUE);
            }
            // Verify table & query still work cleanly after I/O failure
            spy.reset();
            TestUtils.assertEquals("post-io-error query", expected, printTracked(compiler, context, sql, spy));
            Assert.assertTrue("expected url.d pread after recovery", spy.dataReads("url") > 0);

            // 4. pread unexpected EOF (0) must throw CairoException, leak nothing, and leave table usable.
            spy.reset();
            spy.failReadResult.set(0);
            try {
                try {
                    printTracked(compiler, context, sql, spy);
                    Assert.fail("expected CairoException on pread EOF");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not read sparse native column data");
                }
            } finally {
                spy.failReadResult.set(Integer.MIN_VALUE);
            }
            spy.reset();
            TestUtils.assertEquals("post-eof-error query", expected, printTracked(compiler, context, sql, spy));

            // 4b. fadvise failure must close the newly opened fd cleanly (zero fd leak) and leave table usable.
            if (Files.POSIX_FADV_RANDOM >= 0) {
                spy.reset();
                spy.failFadvise.set(true);
                try {
                    try {
                        printTracked(compiler, context, sql, spy);
                        Assert.fail("expected injected fadvise failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "injected fadvise failure");
                    }
                } finally {
                    spy.failFadvise.set(false);
                }
                spy.reset();
                TestUtils.assertEquals("post-fadvise-error query", expected, printTracked(compiler, context, sql, spy));
                Assert.assertTrue("expected url.d pread after fadvise recovery", spy.dataReads("url") > 0);
            }

            // 5. Tight query memory limit sweep (graceful fallback to mmap or clean OOM without leaks),
            // including reusing a single compiled RecordCursorFactory across normal and memory-limited executions.
            final long origLimit = configuration.getQueryMemoryLimitBytes();
            int successes = 0;
            final QueryEngine prevEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory reused = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Execution 1: normal memory limit (opens and releases NativeSparsePayload pool)
                    spy.reset();
                    TestUtils.assertEquals("reused factory exec 1", expected, runFactoryTracked(reused, context, spy));
                    Assert.assertTrue("expected url.d pread on exec 1", spy.dataReads("url") > 0);
                    // Execution 2+: sweep tight memory limits on the SAME factory (re-opens pool with new tracker)
                    for (long limit = 1L << 10; limit <= 8L << 20; limit *= 2) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (SqlExecutionContext memCtx = TestUtils.createSqlExecutionCtx(engine)) {
                            memCtx.setQueryEngine(QueryEngine.BATCH);
                            memCtx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                            try {
                                final String actual = runFactoryTracked(reused, memCtx, spy);
                                TestUtils.assertEquals("memory limit " + limit, expected, actual);
                                successes++;
                            } catch (CairoException e) {
                                Assert.assertTrue("unexpected non-OOM error at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                            }
                        }
                    }
                    // Final execution after restoring memory limit: must still use sparse pread cleanly
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, origLimit);
                    spy.reset();
                    TestUtils.assertEquals("reused factory recovery", expected, runFactoryTracked(reused, context, spy));
                    Assert.assertTrue("expected url.d pread on recovery exec", spy.dataReads("url") > 0);
                }
            } finally {
                context.setQueryEngine(prevEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, origLimit);
            }
            Assert.assertTrue("expected at least one successful memory-limited run", successes > 0);

            // 6. Disabling batch late materialization disables sparse pread cleanly.
            node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, false);
            try {
                spy.reset();
                TestUtils.assertEquals("late mat disabled", expected, printTracked(compiler, context, sql, spy));
                Assert.assertEquals("expected zero preads when late materialization is disabled", 0, spy.dataReads("url"));
            } finally {
                node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, true);
            }
        }, configuration, LOG));
    }

    @Test
    public void testMultiVarcharSplitFilterUsesSparsePreadAndSkipsUnconsumedData() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("hits_sparse");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE hits_sparse (
                                ts TIMESTAMP,
                                counter_id INT,
                                search_phrase VARCHAR,
                                title VARCHAR,
                                url VARCHAR,
                                referer VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // 24_000 rows across 2 partitions (~12_000 rows/day):
            // - search_phrase non-empty on 50% of rows (~200B each -> > 1 MiB .d per partition)
            // - title LIKE '%Google%' on ~0.4% of rows (every 250th row)
            // - url ~220B each (~2.6 MiB .d per partition), half containing '.google.'
            // - referer ~200B each (~2.4 MiB .d per partition)
            engine.execute(
                    """
                            INSERT INTO hits_sparse
                            SELECT
                                ('2024-01-01'::TIMESTAMP + ((x - 1) / 12_000) * 86_400_000_000L + ((x - 1) % 12_000) * 1_000_000L)::TIMESTAMP,
                                (x % 100)::INT,
                                CASE WHEN x % 2 = 0 THEN concat('query-term-', lpad(x::VARCHAR, 180, 'q')) ELSE '' END,
                                CASE WHEN x % 250 = 0 THEN concat('Google News ', lpad(x::VARCHAR, 80, 't')) ELSE concat('Daily Article ', lpad(x::VARCHAR, 80, 't')) END,
                                CASE WHEN x % 500 = 0 THEN concat('https://news.google.com/p/', lpad(x::VARCHAR, 200, 'u')) ELSE concat('https://news.example.org/p/', lpad(x::VARCHAR, 200, 'u')) END,
                                concat('https://ref.example.org/r/', lpad(x::VARCHAR, 180, 'r'))
                            FROM long_sequence(24_000)
                            """,
                    context
            );

            // 1. ClickBench Q22 shape: COUNT(*) with aux-only + positive LIKE + negated NOT LIKE.
            // Stage 0 evaluates search_phrase <> '' (aux-only) AND title LIKE '%Google%' (mmap sequential).
            // Stage 1 evaluates url NOT LIKE '%.google.%' over sparse pread url.d; search_phrase.d is NEVER pread!
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT count() FROM hits_sparse WHERE title LIKE '%Google%' AND url NOT LIKE '%.google.%' AND search_phrase <> ''",
                    "48\n",
                    spy
            );
            Assert.assertTrue("expected url.d opened for sparse pread", spy.dataOpens("url") > 0);
            Assert.assertTrue("expected url.d pread calls", spy.dataReads("url") > 0);
            final long urlBytesRead = spy.dataBytesRead("url");
            // Total url.d across 24_000 rows is > 5 MiB; sparse pread of ~96 surviving rows must read < 512 KiB!
            Assert.assertTrue(
                    "expected sparse url.d pread bytes << full column size, got " + urlBytesRead,
                    urlBytesRead > 0 && urlBytesRead < (512L << 10)
            );
            Assert.assertEquals("unconsumed aux-only search_phrase.d must not be pread", 0, spy.dataOpens("search_phrase"));
            Assert.assertEquals("Stage-0 sequential title.d must stay on mmap", 0, spy.dataOpens("title"));

            // 2. Same filter projecting search_phrase, url, referer: all three use sparse pread!
            final StringBuilder expectedQ22Rows = new StringBuilder();
            for (long x = 250; x <= 24_000; x += 500) {
                expectedQ22Rows.append("query-term-").append(lpad(x, 180, 'q'))
                        .append("\thttps://news.example.org/p/").append(lpad(x, 200, 'u'))
                        .append("\thttps://ref.example.org/r/").append(lpad(x, 180, 'r')).append('\n');
            }
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT search_phrase, url, referer FROM hits_sparse WHERE title LIKE '%Google%' AND url NOT LIKE '%.google.%' AND search_phrase <> '' ORDER BY ts",
                    expectedQ22Rows,
                    spy
            );
            Assert.assertTrue("expected url.d sparse pread", spy.dataReads("url") > 0);
            Assert.assertTrue("expected referer.d sparse pread", spy.dataReads("referer") > 0);
            Assert.assertTrue("expected consumed aux-only search_phrase.d sparse pread", spy.dataReads("search_phrase") > 0);
            Assert.assertEquals("Stage-0 sequential title.d must stay on mmap", 0, spy.dataOpens("title"));

            // 3. Zero-hit sparse filter: neither Stage 1 nor payload .d files are ever opened or pread!
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT search_phrase, url, referer FROM hits_sparse WHERE title LIKE '%NeverExistsToken%' AND url NOT LIKE '%.google.%' AND search_phrase <> ''",
                    "",
                    spy
            );
            Assert.assertEquals("zero-hit filter must not open url.d", 0, spy.dataOpens("url"));
            Assert.assertEquals("zero-hit filter must not open referer.d", 0, spy.dataOpens("referer"));
            Assert.assertEquals("zero-hit filter must not open search_phrase.d", 0, spy.dataOpens("search_phrase"));

            // 4. Globally aux-only projections over selective filter must never pread .d!
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT count(url), sum(length_bytes(referer)) FROM hits_sparse WHERE counter_id = 7",
                    "240\t49440\n",
                    spy
            );
            Assert.assertEquals("aux-only count(url) must not pread url.d", 0, spy.dataOpens("url"));
            Assert.assertEquals("aux-only length_bytes(referer) must not pread referer.d", 0, spy.dataOpens("referer"));
        }, configuration, LOG));
    }

    @Test
    public void testParallelWorkersJoinDynamicFilterAndQueryReuse() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("reuse_tbl");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16_384);
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE reuse_tbl (
                                ts TIMESTAMP,
                                id INT,
                                k INT,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO reuse_tbl
                            SELECT
                                ('2024-07-01'::TIMESTAMP + ((x - 1) / 16_000) * 86_400_000_000L + ((x - 1) % 16_000) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                CASE WHEN x % 2 = 0 THEN 1 ELSE (x % 500)::INT END,
                                concat('https://reuse.example/', lpad(x::VARCHAR, 200, 'r'))
                            FROM long_sequence(48_000)
                            """,
                    context
            );
            engine.execute("CREATE TABLE dim_keys (k INT, label VARCHAR)", context);
            engine.execute("INSERT INTO dim_keys VALUES (17, 'seventeen'), (29, 'twenty-nine')", context);

            // 1. Compiled query reuse with changing bind variables: sparse -> dense -> sparse!
            final StringBuilder expectedBind17 = new StringBuilder();
            final StringBuilder expectedBind1 = new StringBuilder();
            final StringBuilder expectedBind29 = new StringBuilder();
            for (long x = 1; x <= 48_000; x++) {
                final int id = (int) (x % 500);
                final int k = (x % 2 == 0) ? 1 : id;
                if (k == 17) {
                    expectedBind17.append(id).append("\thttps://reuse.example/").append(lpad(x, 200, 'r')).append('\n');
                } else if (k == 1) {
                    expectedBind1.append(id).append("\thttps://reuse.example/").append(lpad(x, 200, 'r')).append('\n');
                } else if (k == 29) {
                    expectedBind29.append(id).append("\thttps://reuse.example/").append(lpad(x, 200, 'r')).append('\n');
                }
            }

            final String bindSql = "SELECT id, url FROM reuse_tbl WHERE k = $1 ORDER BY ts";
            final QueryEngine prevEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                    // Run 1: sparse (k = 17, ~0.1% rows) -> uses sparse pread
                    context.getBindVariableService().setInt(0, 17);
                    spy.reset();
                    final String actual1 = runFactoryTracked(factory, context, spy);
                    Assert.assertTrue("expected url.d pread on sparse bind value", spy.dataReads("url") > 0);
                    TestUtils.assertEquals("sparse bind 17", expectedBind17, actual1);

                    // Run 2: dense (k = 1, 50% rows) -> dense backoff, zero pread!
                    context.getBindVariableService().setInt(0, 1);
                    spy.reset();
                    final String actual2 = runFactoryTracked(factory, context, spy);
                    Assert.assertEquals("expected zero url.d pread on dense bind value", 0, spy.dataReads("url"));
                    TestUtils.assertEquals("dense bind 1", expectedBind1, actual2);

                    // Run 3: sparse again (k = 29) -> re-engages sparse pread!
                    context.getBindVariableService().setInt(0, 29);
                    spy.reset();
                    final String actual3 = runFactoryTracked(factory, context, spy);
                    Assert.assertTrue("expected url.d pread on second sparse bind value", spy.dataReads("url") > 0);
                    TestUtils.assertEquals("sparse bind 29", expectedBind29, actual3);

                    // Run 4: early cursor close after 1 row must not leak fds or native memory.
                    context.getBindVariableService().setInt(0, 17);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    }

                    // Run 5: reuse after TRUNCATE TABLE -> empty result, no crash or leak!
                    engine.execute("TRUNCATE TABLE reuse_tbl", context);
                    context.getBindVariableService().setInt(0, 17);
                    final String afterTruncate = runFactoryTracked(factory, context, spy);
                    TestUtils.assertEquals("", afterTruncate);
                }
            } finally {
                context.setQueryEngine(prevEngine);
            }

            // Re-populate and verify JOIN (exercises DynamicFilterOperator / joinFilter() on native mmap).
            engine.execute(
                    """
                            INSERT INTO reuse_tbl
                            SELECT
                                ('2024-07-01'::TIMESTAMP + ((x - 1) / 16_000) * 86_400_000_000L + ((x - 1) % 16_000) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                (x % 500)::INT,
                                concat('https://join.example/', lpad(x::VARCHAR, 200, 'j'))
                            FROM long_sequence(32_000)
                            """,
                    context
            );
            final StringBuilder expectedJoin = new StringBuilder();
            for (long x = 1; x <= 32_000; x++) {
                final int k = (int) (x % 500);
                if (k == 17) {
                    expectedJoin.append("17\tseventeen\thttps://join.example/").append(lpad(x, 200, 'j')).append('\n');
                } else if (k == 29) {
                    expectedJoin.append("29\ttwenty-nine\thttps://join.example/").append(lpad(x, 200, 'j')).append('\n');
                }
            }
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT r.id, d.label, r.url FROM reuse_tbl r JOIN dim_keys d ON r.k = d.k ORDER BY r.ts",
                    expectedJoin,
                    spy
            );
        }, configuration, LOG));
    }

    @Test
    public void testZeroSeesawDenseAndSequentialScansAvoidPread() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("seesaw_tbl");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32_768);
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE seesaw_tbl (
                                ts TIMESTAMP,
                                id INT,
                                part_flag INT,
                                url VARCHAR,
                                title VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // Partition 0 (day 1, 20_000 rows): part_flag = 1 on 90% of rows (DENSE).
            // Partition 1 (day 2, 20_000 rows): part_flag = 1 on 0.25% of rows (SPARSE, every 400th row).
            // Partition 2 (day 3, 20_000 rows): part_flag = 1 on 90% of rows (DENSE again).
            engine.execute(
                    """
                            INSERT INTO seesaw_tbl
                            SELECT
                                ('2024-08-01'::TIMESTAMP + ((x - 1) / 20_000) * 86_400_000_000L + ((x - 1) % 20_000) * 1_000_000L)::TIMESTAMP,
                                (x % 100)::INT,
                                CASE
                                    WHEN (x - 1) / 20_000 = 1 THEN CASE WHEN x % 400 = 0 THEN 1 ELSE 0 END
                                    ELSE CASE WHEN x % 10 = 0 THEN 0 ELSE 1 END
                                END,
                                concat('https://seesaw.example/', lpad(x::VARCHAR, 200, 'u')),
                                concat('Title ', lpad(x::VARCHAR, 100, 't'))
                            FROM long_sequence(60_000)
                            """,
                    context
            );

            // 1. Sequential full scan: ZERO preads!
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT count(), sum(length_bytes(url)) FROM seesaw_tbl",
                    "60000\t13380000\n",
                    spy
            );
            Assert.assertEquals("sequential scan must not open url.d", 0, spy.dataOpens("url"));
            Assert.assertEquals("sequential scan must not pread url.d", 0, spy.dataReads("url"));

            // 2. High-selectivity filter (90% kept): adaptive dense backoff -> ZERO preads!
            final long seesawBase = MicrosFormatUtils.parseTimestamp("2024-08-01T00:00:00.000000Z");
            final StringSink expectedDenseLim100 = new StringSink();
            int emitted = 0;
            for (long x = 1; x <= 60_000 && emitted < 100; x++) {
                if (x % 100 >= 10) {
                    MicrosFormatUtils.appendDateTimeUSec(expectedDenseLim100, seesawBase + (x - 1) * 1_000_000L);
                    expectedDenseLim100.put("\thttps://seesaw.example/").put(lpad(x, 200, 'u'))
                            .put("\tTitle ").put(lpad(x, 100, 't')).put('\n');
                    emitted++;
                }
            }
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT ts, url, title FROM seesaw_tbl WHERE id >= 10 ORDER BY ts LIMIT 100",
                    expectedDenseLim100,
                    spy
            );
            Assert.assertEquals("dense filter must not open url.d", 0, spy.dataOpens("url"));
            Assert.assertEquals("dense filter must not open title.d", 0, spy.dataOpens("title"));

            // 3. Clustered/dense-page filter (~10% rows, every 10th row -> stride ~2 KiB touches EVERY 4 KiB OS page):
            // OS-page sparsity gate must keep it on sequential mmap with ZERO preads!
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT count() FROM seesaw_tbl WHERE id % 10 = 0 AND url LIKE '%seesaw%'",
                    "6000\n",
                    spy
            );
            Assert.assertEquals("dense-page 10% filter must stay on mmap", 0, spy.dataReads("url"));

            // 4. Mixed selectivity across partitions (dense -> sparse -> dense):
            // Partition 0 backs off to mmap, Partition 1 re-probes and uses sparse pread, Partition 2 backs off again!
            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT count() FROM seesaw_tbl WHERE part_flag = 1 AND url LIKE '%seesaw%'",
                    "36050\n",
                    spy
            );
            Assert.assertTrue("expected sparse partition 1 to re-engage url.d pread", spy.dataReads("url") > 0);
            // Only Partition 1 (~50 rows) should be pread, so bytes read must be tiny (< 256 KiB vs ~12 MiB total).
            Assert.assertTrue(
                    "expected pread bytes bounded to sparse partition 1 only, got " + spy.dataBytesRead("url"),
                    spy.dataBytesRead("url") < (256L << 10)
            );
        }, configuration, LOG));
    }

    @Test
    public void testMultiWindowFdReuseBufferShrinkAndDeferredRowError() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("multi_win");
        node1.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        assertMemoryLeak(spy, () -> {
            execute(
                    """
                            CREATE TABLE multi_win (
                                ts TIMESTAMP,
                                id INT,
                                bad INT,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """
            );
            // 80_000 rows in a single partition spanning 4 consecutive native late windows on a single driver:
            // - Window 0 has a huge 100 KiB string so SparseStorage grows > SHRINK_MIN_BYTES (64 KiB)
            // - Windows 1..3 have small 200B strings so the same driver shrinks SparseStorage and reuses its cached fd
            // - Row 60_000 has bad = 99_999 (overflows DECIMAL(4, 0)) for mid-window deferred error testing
            execute(
                    """
                            INSERT INTO multi_win
                            SELECT
                                ('2024-09-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 1000)::INT,
                                CASE WHEN x = 60_000 THEN 99_999 ELSE 1 END::INT,
                                CASE
                                    WHEN x = 1000 THEN concat('https://huge.example/', lpad(x::VARCHAR, 100_000, 'h'))
                                    ELSE concat('https://multi.example/', lpad(x::VARCHAR, 200, 'm'))
                                END
                            FROM long_sequence(80_000)
                            """
            );

            // 1. Multi-window sparse scan in one partition on a single driver: fd opened exactly once
            // and reused across all windows, while reading << full 16 MiB url.d.
            final StringBuilder expectedMultiAll = new StringBuilder();
            final StringBuilder expectedPrefix = new StringBuilder();
            String minMultiUrl = null;
            String maxMultiUrl = null;
            int idx = 0;
            for (long x = 1_000; x <= 80_000; x += 1_000) {
                final String url = x == 1_000
                        ? "https://huge.example/" + lpad(x, 100_000, 'h')
                        : "https://multi.example/" + lpad(x, 200, 'm');
                expectedMultiAll.append("0\t").append(url.length()).append('\t').append(url).append('\n');
                if (idx < 50) {
                    expectedPrefix.append("0\t").append(url).append('\n');
                }
                if (minMultiUrl == null || url.compareTo(minMultiUrl) < 0) {
                    minMultiUrl = url;
                }
                if (maxMultiUrl == null || url.compareTo(maxMultiUrl) > 0) {
                    maxMultiUrl = url;
                }
                idx++;
            }

            spy.reset();
            assertSparseMatchesExpected(
                    engine,
                    sqlExecutionContext,
                    "SELECT id, length_bytes(url), url FROM multi_win WHERE id = 0 ORDER BY ts",
                    expectedMultiAll,
                    spy
            );
            Assert.assertEquals("expected single cached fd reused across all windows", 1, spy.dataOpens("url"));
            Assert.assertTrue("expected multiple sparse preads across windows", spy.dataReads("url") >= 20);
            Assert.assertTrue("expected pread bytes << 16 MiB url.d, got " + spy.dataBytesRead("url"),
                    spy.dataBytesRead("url") < (2L << 20));

            // 2. Mid-window deferred row error during native sparse late read: rows before 60_000 survive
            // (so a LIMIT 50 stopping before row 60_000 succeeds and matches the valid prefix), while a full
            // scan drains prior rows in the erroring window and surfaces ImplicitCastException with zero leaks.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String actualPrefix = printTracked(
                        compiler,
                        sqlExecutionContext,
                        "SELECT id, url FROM multi_win WHERE id = 0 AND bad::DECIMAL(4, 0) > 0 LIMIT 50",
                        spy
                );
                TestUtils.assertEquals("LIMIT 50 before deferred error row", expectedPrefix, actualPrefix);

                final String errSql = "SELECT id, url FROM multi_win WHERE id = 0 AND bad::DECIMAL(4, 0) > 0";
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    printTracked(compiler, sqlExecutionContext, errSql, spy);
                    Assert.fail("expected ImplicitCastException on row 60_000");
                } catch (Exception e) {
                    TestUtils.assertContains(e.getMessage(), "inconvertible value: 99999");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            // 3. Verify subquery / CTE context over sparse native late scans after error recovery.
            spy.reset();
            assertSparseMatchesExpected(
                    engine,
                    sqlExecutionContext,
                    """
                            WITH filtered AS (
                                SELECT ts, id, url FROM multi_win WHERE id = 0
                            )
                            SELECT count(), min(url), max(url) FROM filtered
                            """,
                    "80\t" + minMultiUrl + '\t' + maxMultiUrl + '\n',
                    spy
            );
            Assert.assertEquals("expected single cached fd inside CTE", 1, spy.dataOpens("url"));
            Assert.assertTrue("expected url.d pread inside CTE", spy.dataReads("url") > 0);
        });
    }

    @Test
    public void testSchemaEvolutionAndO3PartitionSplits() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("schema_o3");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE schema_o3 (
                                ts TIMESTAMP,
                                id INT,
                                v VARCHAR,
                                s STRING,
                                old_col VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // Insert initial 16_000 rows in partition 2024-01-01.
            engine.execute(
                    """
                            INSERT INTO schema_o3
                            SELECT
                                ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 4_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                concat('old_v_', lpad(x::VARCHAR, 180, 'a')),
                                concat('str_v1_', lpad(x::VARCHAR, 140, 'b')),
                                concat('orig_', lpad(x::VARCHAR, 180, 'c'))
                            FROM long_sequence(16_000)
                            """,
                    context
            );
            // Schema evolution: RENAME COLUMN, DROP + ADD COLUMN same name, ALTER COLUMN TYPE.
            engine.execute("ALTER TABLE schema_o3 RENAME COLUMN old_col TO renamed_col", context);
            engine.execute("ALTER TABLE schema_o3 DROP COLUMN v", context);
            engine.execute("ALTER TABLE schema_o3 ADD COLUMN v VARCHAR", context);
            engine.execute("ALTER TABLE schema_o3 ALTER COLUMN s TYPE VARCHAR", context);

            // Append new rows with populated evolved columns + O3 insert into middle of partition 2024-01-01
            // so partitionNameTxn > 0 and column txns are non-default.
            engine.execute(
                    """
                            INSERT INTO schema_o3
                            SELECT
                                ('2024-01-01T18:00:00.000000Z'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                concat('new_v_', lpad(x::VARCHAR, 200, 'n')),
                                concat('str_v2_', lpad(x::VARCHAR, 160, 'm')),
                                concat('renamed_new_', lpad(x::VARCHAR, 180, 'r'))
                            FROM long_sequence(8_000)
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO schema_o3
                            SELECT
                                ('2024-01-01T01:00:00.500000Z'::TIMESTAMP + x * 2_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                concat('o3_v_', lpad(x::VARCHAR, 200, 'o')),
                                concat('o3_s_', lpad(x::VARCHAR, 160, 'p')),
                                concat('o3_r_', lpad(x::VARCHAR, 180, 'q'))
                            FROM long_sequence(2_000)
                            """,
                    context
            );

            // Confirm O3 actually bumped partitionNameTxn > 0.
            final TableToken token = engine.verifyTableName("schema_o3");
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertTrue("expected O3 partitionNameTxn > 0", reader.getTxFile().getPartitionNameTxn(0) > 0);
            }

            final List<TimestampedRow> schemaRows = new ArrayList<>();
            for (long x = 7; x <= 16_000; x += 500) {
                schemaRows.add(new TimestampedRow(
                        x * 4_000_000L,
                        "7\t\tstr_v1_" + lpad(x, 140, 'b') + "\torig_" + lpad(x, 180, 'c') + "\n"
                ));
            }
            // After DROP COLUMN v + ADD COLUMN v, table column order is (ts, id, s, renamed_col, v),
            // so positional INSERT assigns (new_v_/o3_v_ -> s, str_v2_/o3_s_ -> renamed_col, renamed_new_/o3_r_ -> v).
            for (long x = 7; x <= 8_000; x += 500) {
                schemaRows.add(new TimestampedRow(
                        18L * 3_600_000_000L + x * 1_000_000L,
                        "7\trenamed_new_" + lpad(x, 180, 'r') + "\tnew_v_" + lpad(x, 200, 'n') + "\tstr_v2_" + lpad(x, 160, 'm') + "\n"
                ));
            }
            for (long x = 7; x <= 2_000; x += 500) {
                schemaRows.add(new TimestampedRow(
                        3_600_000_000L + 500_000L + x * 2_000_000L,
                        "7\to3_r_" + lpad(x, 180, 'q') + "\to3_v_" + lpad(x, 200, 'o') + "\to3_s_" + lpad(x, 160, 'p') + "\n"
                ));
            }
            schemaRows.sort(Comparator.comparingLong(TimestampedRow::ts));
            final StringBuilder expectedSchema = new StringBuilder();
            for (TimestampedRow r : schemaRows) {
                expectedSchema.append(r.line());
            }

            spy.reset();
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, v, s, renamed_col FROM schema_o3 WHERE id = 7 ORDER BY ts",
                    expectedSchema,
                    spy
            );
            Assert.assertTrue("expected sparse pread on re-added v.d", spy.dataReads("v") > 0);
            Assert.assertTrue("expected sparse pread on type-altered s.d", spy.dataReads("s") > 0);
            Assert.assertTrue("expected sparse pread on renamed_col.d", spy.dataReads("renamed_col") > 0);
        }, configuration, LOG));
    }

    @Test
    public void testInsertSelectAndCtasCompactionNoGapLeakage() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("compact_src");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE compact_src (
                                ts TIMESTAMP,
                                id INT,
                                v VARCHAR,
                                s STRING,
                                b BINARY,
                                a DOUBLE[]
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // Pairs of kept rows (id IN (1, 10)) are 9 rows (~2 KiB) apart, well inside COALESCE_GAP_BYTES (16 KiB),
            // so ExtentPlan coalesces the filtered-out rows containing SECRET_EXCLUDED_PAYLOAD_MARKER into the same
            // pread extent, while adjacent pairs are 390 rows (~95 KiB) apart so the column stays sparse.
            engine.execute(
                    """
                            INSERT INTO compact_src
                            SELECT
                                ('2024-05-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 400)::INT,
                                CASE
                                    WHEN x % 400 IN (1, 10) THEN concat('KEEP_V_', lpad(x::VARCHAR, 180, 'k'))
                                    ELSE concat('SECRET_EXCLUDED_PAYLOAD_MARKER_', lpad(x::VARCHAR, 200, 'x'))
                                END,
                                CASE
                                    WHEN x % 400 IN (1, 10) THEN concat('KEEP_S_', lpad(x::VARCHAR, 120, 's'))
                                    ELSE concat('SECRET_EXCLUDED_PAYLOAD_MARKER_', lpad(x::VARCHAR, 140, 'y'))
                                END,
                                CASE
                                    WHEN x % 400 IN (1, 10) THEN rnd_bin(90, 90, 0)
                                    ELSE rnd_bin(120, 120, 0)
                                END,
                                ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE, (x + 3)::DOUBLE, (x + 4)::DOUBLE,
                                      (x + 5)::DOUBLE, (x + 6)::DOUBLE, (x + 7)::DOUBLE, (x + 8)::DOUBLE, (x + 9)::DOUBLE]
                            FROM long_sequence(20_000)
                            """,
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE compact_dst_ins (
                                ts TIMESTAMP,
                                id INT,
                                v VARCHAR,
                                s STRING,
                                b BINARY,
                                a DOUBLE[]
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );

            final String selectSql = "SELECT ts, id, v, s, b, a FROM compact_src WHERE id IN (1, 10)";
            final String expected = printBatchBaseline(compiler, context, selectSql);
            final StringBuilder expectedDetCols = new StringBuilder();
            for (long x = 1; x <= 20_000; x++) {
                final int id = (int) (x % 400);
                if (id == 1 || id == 10) {
                    expectedDetCols.append(id).append("\tKEEP_V_").append(lpad(x, 180, 'k'))
                            .append("\tKEEP_S_").append(lpad(x, 120, 's')).append('\n');
                }
            }

            // 1. INSERT INTO ... SELECT via batch engine with sparse pread.
            final QueryEngine prev = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                spy.reset();
                spy.tracking.set(true);
                try {
                    engine.execute("INSERT INTO compact_dst_ins " + selectSql, context);
                } finally {
                    spy.tracking.set(false);
                }
                Assert.assertTrue("expected sparse pread on v.d during INSERT SELECT", spy.dataReads("v") > 0);
                Assert.assertTrue("expected sparse pread on s.d during INSERT SELECT", spy.dataReads("s") > 0);
                Assert.assertTrue("expected sparse pread on b.d during INSERT SELECT", spy.dataReads("b") > 0);
                Assert.assertTrue("expected sparse pread on a.d during INSERT SELECT", spy.dataReads("a") > 0);

                // 2. CREATE TABLE AS (...) via batch engine with sparse pread.
                spy.reset();
                spy.tracking.set(true);
                try {
                    engine.execute("CREATE TABLE compact_dst_ctas AS (" + selectSql + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                } finally {
                    spy.tracking.set(false);
                }
                Assert.assertTrue("expected sparse pread on v.d during CTAS", spy.dataReads("v") > 0);
            } finally {
                context.setQueryEngine(prev);
            }

            // Verify exact logical equality against non-late-mat baseline and independently derived deterministic columns.
            TestUtils.assertEquals("INSERT SELECT rows", expected, printBatch(compiler, context, "SELECT * FROM compact_dst_ins ORDER BY ts"));
            TestUtils.assertEquals("CTAS rows", expected, printBatch(compiler, context, "SELECT * FROM compact_dst_ctas ORDER BY ts"));
            TestUtils.assertEquals("INSERT SELECT deterministic columns", expectedDetCols, printBatch(compiler, context, "SELECT id, v, s FROM compact_dst_ins ORDER BY ts"));
            TestUtils.assertEquals("CTAS deterministic columns", expectedDetCols, printBatch(compiler, context, "SELECT id, v, s FROM compact_dst_ctas ORDER BY ts"));

            // Inspect destination logical .d data size (from TableReader's column mapping, excluding TableWriter's
            // 2 MiB file pre-allocation slack) AND scan the entire on-disk .d files for excluded-row leakage:
            // - exact compacted data vector size for 100 kept 187-byte VARCHAR rows (100 * 187 = 18_700 bytes, ZERO 16 KiB gaps!)
            // - exact compacted data vector size for 100 kept 127-char STRING rows (100 * (4 + 2 * 127) = 25_800 bytes)
            // - exact compacted data vector size for 100 kept 90-byte BINARY rows (100 * (8 + 90) = 9_800 bytes)
            // - zero occurrences of SECRET_EXCLUDED_PAYLOAD_MARKER anywhere in destination .d files.
            final long expectedVarcharDataBytes = 100L * ("KEEP_V_".length() + 180);
            final long expectedStringDataBytes = 100L * (4L + 2L * ("KEEP_S_".length() + 120));
            final long expectedBinaryDataBytes = 100L * (8L + 90L);
            for (String dstName : new String[]{"compact_dst_ins", "compact_dst_ctas"}) {
                final TableToken dstToken = engine.verifyTableName(dstName);
                try (TableReader reader = engine.getReader(dstToken); Path p = new Path()) {
                    reader.openPartition(0);
                    final int base = reader.getColumnBase(0);
                    final long partTs = reader.getPartitionTimestampByIndex(0);
                    final long partTxn = reader.getTxFile().getPartitionNameTxn(0);
                    for (String col : new String[]{"v", "s", "b"}) {
                        final int colIdx = reader.getMetadata().getColumnIndex(col);
                        final long logicalDataBytes = reader.getColumn(TableReader.getPrimaryColumnIndex(base, colIdx)).size();
                        final long colTxn = reader.getColumnFileTxn(partTs, colIdx);
                        p.of(configuration.getDbRoot()).concat(dstToken.getDirName());
                        TableUtils.setPathForNativePartition(p, reader.getMetadata().getTimestampType(), reader.getPartitionedBy(), partTs, partTxn);
                        TableUtils.dFile(p, col, colTxn);
                        final byte[] raw = java.nio.file.Files.readAllBytes(Paths.get(p.toString()));
                        switch (col) {
                            case "v" -> {
                                Assert.assertEquals(dstName + " v.d must be densely compacted with zero coalesced gaps",
                                        expectedVarcharDataBytes, logicalDataBytes);
                                final String ascii = new String(raw, StandardCharsets.ISO_8859_1);
                                Assert.assertFalse(dstName + " v.d must not leak filtered-out row bytes",
                                        ascii.contains("SECRET_EXCLUDED_PAYLOAD_MARKER"));
                            }
                            case "s" -> {
                                Assert.assertEquals(dstName + " s.d must be densely compacted with zero coalesced gaps",
                                        expectedStringDataBytes, logicalDataBytes);
                                final String utf16 = new String(raw, StandardCharsets.UTF_16LE);
                                Assert.assertFalse(dstName + " s.d must not leak filtered-out row bytes",
                                        utf16.contains("SECRET_EXCLUDED_PAYLOAD_MARKER"));
                            }
                            case "b" ->
                                    Assert.assertEquals(dstName + " b.d must be densely compacted with zero coalesced gaps",
                                            expectedBinaryDataBytes, logicalDataBytes);
                        }
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testReusedFactoryAcrossConvertPartitionToParquetWithInlinedConstant() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("cvt_pq");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE cvt_pq (
                                ts TIMESTAMP,
                                id INT,
                                v VARCHAR,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO cvt_pq
                            SELECT
                                ('2024-03-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                CASE WHEN x % 500 = 0 THEN 'short' ELSE concat('long_value_', lpad(x::VARCHAR, 180, 'v')) END,
                                concat('https://cvt.example/p0/', lpad(x::VARCHAR, 200, 'u'))
                            FROM long_sequence(16_000)
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO cvt_pq
                            SELECT
                                ('2024-03-02'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                CASE WHEN x % 500 = 0 THEN 'short' ELSE concat('long_value_', lpad(x::VARCHAR, 180, 'v')) END,
                                concat('https://cvt.example/p1/', lpad(x::VARCHAR, 200, 'w'))
                            FROM long_sequence(16_000)
                            """,
                    context
            );
            // Trailing active partition so both 2024-03-01 and 2024-03-02 are non-active and eligible for Parquet conversion.
            engine.execute("INSERT INTO cvt_pq VALUES ('2024-03-03'::TIMESTAMP, 1, 'tail', 'https://cvt.example/tail')", context);

            final String q1 = "SELECT id, url FROM cvt_pq WHERE ts < '2024-03-03' AND v = 'short' ORDER BY ts";
            final String q2 = "SELECT id, CASE WHEN v = 'short' THEN 'hit' ELSE 'miss' END, url FROM cvt_pq WHERE ts < '2024-03-03' AND v = 'short' ORDER BY ts";
            final StringBuilder expected1Buf = new StringBuilder();
            final StringBuilder expected2Buf = new StringBuilder();
            for (long x = 500; x <= 16_000; x += 500) {
                final String url = "https://cvt.example/p0/" + lpad(x, 200, 'u');
                expected1Buf.append("0\t").append(url).append('\n');
                expected2Buf.append("0\thit\t").append(url).append('\n');
            }
            for (long x = 500; x <= 16_000; x += 500) {
                final String url = "https://cvt.example/p1/" + lpad(x, 200, 'w');
                expected1Buf.append("0\t").append(url).append('\n');
                expected2Buf.append("0\thit\t").append(url).append('\n');
            }
            final String expected1 = expected1Buf.toString();
            final String expected2 = expected2Buf.toString();

            final QueryEngine prev = context.getQueryEngine();
            final boolean prevTolerated = context.isPartitionFormatChangeTolerated();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setPartitionFormatChangeTolerated(true);
                try (RecordCursorFactory f1 = compiler.compile(q1, context).getRecordCursorFactory();
                     RecordCursorFactory f2 = compiler.compile(q2, context).getRecordCursorFactory()) {
                    // 1. Native-only execution
                    spy.reset();
                    TestUtils.assertEquals("native q1", expected1, runFactoryTracked(f1, context, spy));
                    Assert.assertTrue("expected sparse url.d pread on native q1", spy.dataReads("url") > 0);
                    TestUtils.assertEquals("native q2", expected2, runFactoryTracked(f2, context, spy));

                    // 2. Convert partition 0 to Parquet, then reuse the SAME compiled factories (mixed Parquet + Native)
                    engine.execute("ALTER TABLE cvt_pq CONVERT PARTITION TO PARQUET WHERE ts >= '2024-03-01' AND ts < '2024-03-02'", context);
                    spy.reset();
                    TestUtils.assertEquals("mixed parquet+native q1", expected1, runFactoryTracked(f1, context, spy));
                    Assert.assertTrue("expected sparse url.d pread on remaining native partition", spy.dataReads("url") > 0);
                    TestUtils.assertEquals("mixed parquet+native q2", expected2, runFactoryTracked(f2, context, spy));

                    // 3. Convert partition 1 to Parquet too, then reuse the SAME compiled factories (all Parquet)
                    engine.execute("ALTER TABLE cvt_pq CONVERT PARTITION TO PARQUET WHERE ts >= '2024-03-02' AND ts < '2024-03-03'", context);
                    spy.reset();
                    TestUtils.assertEquals("all parquet q1", expected1, runFactoryTracked(f1, context, spy));
                    Assert.assertEquals("expected zero native preads once all partitions are Parquet", 0, spy.dataReads("url"));
                    TestUtils.assertEquals("all parquet q2", expected2, runFactoryTracked(f2, context, spy));
                }
            } finally {
                context.setPartitionFormatChangeTolerated(prevTolerated);
                context.setQueryEngine(prev);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDenseBackoffAndMixedParquetWithAuxOnlyVarcharIntoColumnBuffer() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("aux_mix");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE aux_mix (
                                ts TIMESTAMP,
                                id INT,
                                v VARCHAR,
                                tag VARCHAR,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            // Partition 0 (Native, SPARSE: ~1% match -> activates two-phase sparse native windows)
            engine.execute(
                    """
                            INSERT INTO aux_mix
                            SELECT
                                ('2024-04-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 20)::INT,
                                CASE WHEN x % 100 = 0 THEN concat('sparse_v_', lpad(x::VARCHAR, 120, 'a')) ELSE '' END,
                                CASE WHEN x % 100 = 0 THEN 'hit' ELSE concat('miss_', lpad(x::VARCHAR, 120, 't')) END,
                                concat('https://aux.example/p0/', lpad(x::VARCHAR, 200, 'u'))
                            FROM long_sequence(24_000)
                            """,
                    context
            );
            // Partition 1 (Native, DENSE: 90% match -> triggers adaptive dense backoff to single-phase mmap)
            engine.execute(
                    """
                            INSERT INTO aux_mix
                            SELECT
                                ('2024-04-02'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 20)::INT,
                                CASE WHEN x % 10 != 0 THEN concat('dense_v_', lpad(x::VARCHAR, 120, 'b')) ELSE '' END,
                                CASE WHEN x % 10 != 0 THEN 'hit' ELSE concat('miss_', lpad(x::VARCHAR, 120, 't')) END,
                                concat('https://aux.example/p1/', lpad(x::VARCHAR, 200, 'w'))
                            FROM long_sequence(24_000)
                            """,
                    context
            );
            // Partition 2 (Converted to PARQUET -> mixes Parquet + sparse native + dense backoff native)
            engine.execute(
                    """
                            INSERT INTO aux_mix
                            SELECT
                                ('2024-04-03'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 20)::INT,
                                CASE WHEN x % 50 = 0 THEN concat('pq_v_', lpad(x::VARCHAR, 120, 'c')) ELSE '' END,
                                CASE WHEN x % 50 = 0 THEN 'hit' ELSE concat('miss_', lpad(x::VARCHAR, 120, 't')) END,
                                concat('https://aux.example/p2/', lpad(x::VARCHAR, 200, 'z'))
                            FROM long_sequence(16_000)
                            """,
                    context
            );
            engine.execute("ALTER TABLE aux_mix CONVERT PARTITION TO PARQUET WHERE ts >= '2024-04-03'", context);

            // 1. v in scan.auxOnlyColumns() (aux-only across sparse native + dense backoff native + Parquet) -> ORDER BY (ColumnBuffer)
            spy.reset();
            assertSparseMatchesBaseline(
                    compiler,
                    context,
                    "SELECT length_bytes(v), url FROM aux_mix WHERE v <> '' ORDER BY url, ts LIMIT 500",
                    spy
            );
            Assert.assertEquals("v.d must never be pread when v is aux-only", 0, spy.dataReads("v"));

            // 2. v in scan.auxOnlyColumns() -> GROUP BY (exact independently computed group counts)
            final StringBuilder expectedAuxGroup = new StringBuilder();
            expectedAuxGroup.append("0\t125\t160\n");
            expectedAuxGroup.append("0\t129\t240\n");
            for (int id = 1; id <= 9; id++) {
                expectedAuxGroup.append(id).append("\t128\t1200\n");
            }
            expectedAuxGroup.append("10\t125\t160\n");
            for (int id = 11; id <= 19; id++) {
                expectedAuxGroup.append(id).append("\t128\t1200\n");
            }
            assertSparseMatchesExpected(
                    compiler,
                    context,
                    "SELECT id, length_bytes(v), count() FROM aux_mix WHERE v <> '' GROUP BY id, length_bytes(v) ORDER BY id, length_bytes(v)",
                    expectedAuxGroup,
                    spy
            );

            // 3. tag in filter.auxOnlyColumns (NOT scan.auxOnlyColumns, NOT consumed) -> ORDER BY (ColumnBuffer)
            // Must emit LAYOUT_ABSENT on sparse windows and LAYOUT_VARCHAR on dense morsels without mixing isAuxOnly.
            spy.reset();
            assertSparseMatchesBaseline(
                    compiler,
                    context,
                    "SELECT id, url FROM aux_mix WHERE tag = 'hit' ORDER BY url, ts LIMIT 500",
                    spy
            );
            Assert.assertEquals("unconsumed tag.d must never be pread", 0, spy.dataReads("tag"));

            // 4. v in filter.auxOnlyColumns (NOT scan.auxOnlyColumns, CONSUMED) -> ORDER BY (ColumnBuffer)
            spy.reset();
            assertSparseMatchesBaseline(
                    compiler,
                    context,
                    "SELECT id, v, url FROM aux_mix WHERE v <> '' ORDER BY url, ts LIMIT 500",
                    spy
            );
            Assert.assertTrue("expected sparse pread on url.d for sparse partition", spy.dataReads("url") > 0);
        }, configuration, LOG));
    }

    @Test
    public void testDynamicFilterMidFrameDisableOnNativeScan() throws Exception {
        final SparseReadSpy spy = new SparseReadSpy("df_fact");
        assertMemoryLeak(spy, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE df_fact (
                                ts TIMESTAMP,
                                id INT,
                                url VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute("CREATE TABLE df_dim (id INT, label VARCHAR)", context);
            engine.execute(
                    """
                            INSERT INTO df_fact
                            SELECT
                                ('2024-08-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                (x % 500)::INT,
                                concat('https://df.example/', lpad(x::VARCHAR, 220, 'd'))
                            FROM long_sequence(24_000)
                            """,
                    context
            );
            final String joinSql = "SELECT f.id, f.url, d.label FROM df_fact f JOIN df_dim d ON f.id = d.id ORDER BY f.ts";

            // 1. Dense build side (matches 90% of probe rows -> DynamicFilterOperator adaptive bypass mid-frame).
            engine.execute("INSERT INTO df_dim SELECT (x % 450)::INT, concat('lbl_', x) FROM long_sequence(450)", context);
            final StringBuilder expectedDenseDf = new StringBuilder();
            for (long x = 1; x <= 24_000; x++) {
                final int id = (int) (x % 500);
                if (id < 450) {
                    final int dimX = id == 0 ? 450 : id;
                    expectedDenseDf.append(id).append("\thttps://df.example/").append(lpad(x, 220, 'd'))
                            .append("\tlbl_").append(dimX).append('\n');
                }
            }
            assertSparseMatchesExpected(compiler, context, joinSql, expectedDenseDf, spy);

            // 2. Sparse build side + tight memory-limit sweep (exercises DynamicFilterOperator OOM -> reader.closeLateFilter() mid-frame).
            engine.execute("TRUNCATE TABLE df_dim", context);
            engine.execute("INSERT INTO df_dim VALUES (7, 'lucky'), (113, 'prime')", context);
            final StringBuilder expectedSparseBuf = new StringBuilder();
            for (long x = 1; x <= 24_000; x++) {
                final int id = (int) (x % 500);
                if (id == 7) {
                    expectedSparseBuf.append("7\thttps://df.example/").append(lpad(x, 220, 'd')).append("\tlucky\n");
                } else if (id == 113) {
                    expectedSparseBuf.append("113\thttps://df.example/").append(lpad(x, 220, 'd')).append("\tprime\n");
                }
            }
            final String expectedSparse = expectedSparseBuf.toString();
            spy.reset();
            TestUtils.assertEquals("sparse dynamic filter join", expectedSparse, printTracked(compiler, context, joinSql, spy));

            final long origLimit = configuration.getQueryMemoryLimitBytes();
            int okRuns = 0;
            try {
                for (long limit = 4L << 10; limit <= 8L << 20; limit *= 2) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try (SqlExecutionContext memCtx = TestUtils.createSqlExecutionCtx(engine)) {
                        memCtx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                        try {
                            final String actual = printBatch(compiler, memCtx, joinSql);
                            TestUtils.assertEquals("df memory limit " + limit, expectedSparse, actual);
                            okRuns++;
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected non-OOM error at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, origLimit);
            }
            Assert.assertTrue("expected successful memory-limited dynamic filter runs", okRuns > 0);

            // 3. Empty build side (hasEmptyFilter -> disableLateFilter()).
            engine.execute("TRUNCATE TABLE df_dim", context);
            assertSparseMatchesExpected(compiler, context, joinSql, "", spy);
        }, configuration, LOG));
    }

    private static String lpad(long value, int length, char pad) {
        final String s = Long.toString(value);
        return s.length() >= length ? s.substring(0, length) : String.valueOf(pad).repeat(length - s.length()) + s;
    }

    private static void assertSparseMatchesExpected(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            SparseReadSpy spy
    ) throws Exception {
        final String actual = printTracked(compiler, context, sql, spy);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void assertSparseMatchesExpected(
            CairoEngine engine,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            SparseReadSpy spy
    ) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            assertSparseMatchesExpected(compiler, context, sql, expected, spy);
        }
    }

    private static PrintedResult assertSparseMatchesBaseline(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            SparseReadSpy spy
    ) throws Exception {
        final PrintedResult baseline = printBatchBaselineResult(compiler, context, sql);
        final PrintedResult actual = printTrackedResult(compiler, context, sql, spy);
        Assert.assertEquals(sql, baseline.rows(), actual.rows());
        TestUtils.assertEquals(sql, baseline.text(), actual.text());
        return actual;
    }

    private static TestWorkerPool newPool() {
        return new TestWorkerPool("native-sparse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
    }

    private static PrintedResult printCursor(RecordCursor cursor, RecordMetadata metadata) {
        final StringSink sink = new StringSink();
        final Record record = cursor.getRecord();
        long rows = 0;
        while (cursor.hasNext()) {
            CursorPrinter.println(record, metadata, sink, false);
            rows++;
        }
        return new PrintedResult(sink.toString(), rows);
    }

    private static String printBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        return printBatchResult(compiler, context, sql).text();
    }

    private static PrintedResult printBatchResult(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                return printCursor(cursor, factory.getMetadata());
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String printBatchBaseline(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        return printBatchBaselineResult(compiler, context, sql).text();
    }

    private static PrintedResult printBatchBaselineResult(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, false);
        try {
            return printBatchResult(compiler, context, sql);
        } finally {
            node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, true);
        }
    }

    private static String printTracked(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            SparseReadSpy spy
    ) throws Exception {
        return printTrackedResult(compiler, context, sql, spy).text();
    }

    private static PrintedResult printTrackedResult(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            SparseReadSpy spy
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                return runFactoryTrackedResult(factory, context, spy);
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private record PrintedResult(String text, long rows) {
    }

    private record TimestampedRow(long ts, String line) {
    }

    private static String runFactoryTracked(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            SparseReadSpy spy
    ) throws Exception {
        return runFactoryTrackedResult(factory, context, spy).text();
    }

    private static PrintedResult runFactoryTrackedResult(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            SparseReadSpy spy
    ) throws Exception {
        spy.tracking.set(true);
        try (RecordCursor cursor = factory.getCursor(context)) {
            return printCursor(cursor, factory.getMetadata());
        } finally {
            spy.tracking.set(false);
        }
    }

    private static final class SparseReadSpy extends TestFilesFacadeImpl {
        final AtomicBoolean failFadvise = new AtomicBoolean();
        final AtomicBoolean failOpen = new AtomicBoolean();
        final AtomicInteger failReadResult = new AtomicInteger(Integer.MIN_VALUE);
        final AtomicLong maxReadChunkBytes = new AtomicLong();
        final AtomicBoolean tracking = new AtomicBoolean();
        private final Map<String, AtomicLong> bytesReadByCol = new ConcurrentHashMap<>();
        private final Map<Long, String> fdToCol = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> opensByCol = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> readsByCol = new ConcurrentHashMap<>();
        private final String tableFragment;

        private SparseReadSpy(String tableFragment) {
            this.tableFragment = tableFragment;
        }

        @Override
        public boolean close(long fd) {
            fdToCol.remove(fd);
            return super.close(fd);
        }

        @Override
        public void fadvise(long fd, long offset, long len, int advise) {
            if (fdToCol.containsKey(fd) && tracking.get() && failFadvise.get()) {
                throw CairoException.nonCritical().put("injected fadvise failure");
            }
            super.fadvise(fd, offset, len, advise);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            final String col = extractTrackedDataCol(name);
            if (col != null && tracking.get() && failOpen.get()) {
                return -1L;
            }
            final long fd = super.openRONoCache(name);
            if (fd >= 0 && col != null && tracking.get()) {
                fdToCol.put(fd, col);
                opensByCol.computeIfAbsent(col, k -> new AtomicInteger()).incrementAndGet();
            }
            return fd;
        }

        @Override
        public long read(long fd, long buf, long len, long offset) {
            final String col = fdToCol.get(fd);
            if (col != null && tracking.get()) {
                final int injected = failReadResult.get();
                if (injected != Integer.MIN_VALUE) {
                    return injected;
                }
                final long cap = maxReadChunkBytes.get();
                final long reqLen = cap > 0 ? Math.min(len, cap) : len;
                final long n = super.read(fd, buf, reqLen, offset);
                if (n > 0) {
                    readsByCol.computeIfAbsent(col, k -> new AtomicInteger()).incrementAndGet();
                    bytesReadByCol.computeIfAbsent(col, k -> new AtomicLong()).addAndGet(n);
                }
                return n;
            }
            return super.read(fd, buf, len, offset);
        }

        long dataBytesRead(String col) {
            final AtomicLong v = bytesReadByCol.get(col);
            return v != null ? v.get() : 0L;
        }

        int dataOpens(String col) {
            final AtomicInteger v = opensByCol.get(col);
            return v != null ? v.get() : 0;
        }

        int dataReads(String col) {
            final AtomicInteger v = readsByCol.get(col);
            return v != null ? v.get() : 0;
        }

        void reset() {
            opensByCol.clear();
            readsByCol.clear();
            bytesReadByCol.clear();
        }

        private String extractTrackedDataCol(LPSZ name) {
            final String path = name.asAsciiCharSequence().toString();
            if (!path.contains(tableFragment)) {
                return null;
            }
            final int slash = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
            final int start = slash + 1;
            // Match "<col>.d" or "<col>.d.<txn>"
            final int dotD = path.indexOf(".d", start);
            if (dotD <= start) {
                return null;
            }
            final int len = path.length();
            if (dotD + 2 == len || path.charAt(dotD + 2) == '.') {
                return path.substring(start, dotD);
            }
            return null;
        }
    }
}
