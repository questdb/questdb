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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive integration tests for SIMD-vectorized {@code read_csv()} across
 * {@code mmap}, {@code io}, and {@code direct_io} batch modes and the legacy
 * query engine.
 */
public class ReadCsvTest extends AbstractCairoTest {
    private static final String[] ALL_MODES = {"mmap", "io", "direct_io"};
    private static final String[] EXPLICIT_MODES = {"io", "direct_io"};

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testAbandonWhilePendingOpenHandsOffAndSettlesCleanly() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "handoff_csv.csv";
            final StringBuilder sb = new StringBuilder("id,val\n");
            for (int i = 1; i <= 500; i++) {
                sb.append(i).append(",row_").append(i).append('\n');
            }
            writeCsv(file, sb.toString());

            final CountDownLatch openEntered = new CountDownLatch(1);
            final CountDownLatch releaseOpen = new CountDownLatch(1);
            final AtomicBoolean gateOpen = new AtomicBoolean();
            final AtomicInteger handedOff = new AtomicInteger();
            final CountDownLatch settled = new CountDownLatch(1);

            final FilesFacade slowOpenFf = new TestFilesFacadeImpl() {
                private void maybeBlock(LPSZ name) {
                    if (gateOpen.get() && Utf8s.endsWithAscii(name, file)) {
                        openEntered.countDown();
                        try {
                            Assert.assertTrue("timed out waiting for releaseOpen", releaseOpen.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }

                @Override
                public long openRODirect(LPSZ name) {
                    maybeBlock(name);
                    return super.openRODirect(name);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    maybeBlock(name);
                    return super.openRONoCache(name);
                }
            };

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public ScanReadMode getBatchReadMode() {
                    return ScanReadMode.IO;
                }

                @Override
                public int getBatchReadWorkerCount() {
                    return 2;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return slowOpenFf;
                }

                @Override
                public CharSequence getSqlCopyInputRoot() {
                    return root;
                }

                @Override
                public ScanReadMode resolveBatchReadMode() {
                    return ScanReadMode.IO;
                }
            };

            try (
                    CairoEngine eng = new CairoEngine(cfg);
                    SqlCompiler compiler = eng.getSqlCompiler();
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
            ) {
                ctx.setQueryEngine(QueryEngine.BATCH);
                eng.getFileReadPool().setTaskReleaseObserver(new FileTask.ReleaseObserver() {
                    @Override
                    public void onHandOff(FileTask task) {
                        handedOff.incrementAndGet();
                    }

                    @Override
                    public void onSettled(FileTask task) {
                        settled.countDown();
                    }
                });
                final String sql = "SELECT count() c, sum(id) s FROM read_csv('" + file + "')";
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    gateOpen.set(true);
                    final AtomicBoolean sawPending = new AtomicBoolean();
                    final TaskWait.Sink sink = TaskWait::close;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        final TaskWait.Sink prevSink = TaskWait.enter(sink);
                        try {
                            cursor.hasNext();
                        } catch (QueryPendingException e) {
                            sawPending.set(true);
                        } finally {
                            TaskWait.enter(prevSink);
                            Assert.assertTrue("open task should enter worker", openEntered.await(10, TimeUnit.SECONDS));
                        }
                    }
                    Assert.assertTrue("expected QueryPendingException while async open ran", sawPending.get());
                    Assert.assertEquals("expected in-flight open task to be handed off", 1, handedOff.get());
                    releaseOpen.countDown();
                    Assert.assertTrue("handed-off open task must settle cleanly", settled.await(10, TimeUnit.SECONDS));

                    gateOpen.set(false);
                    final StringSink out = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), out);
                    }
                    TestUtils.assertEquals("c\ts\n500\t125250\n", out);
                } finally {
                    releaseOpen.countDown();
                    eng.getFileReadPool().setTaskReleaseObserver(null);
                }
            }
        });
    }

    @Test
    public void testAllTypesAndValueClassesParity() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "all_types.csv";
            final String schema = "b BOOLEAN, by BYTE, sh SHORT, ch CHAR, i INT, l LONG, f FLOAT, d DOUBLE, "
                    + "dt DATE, ts TIMESTAMP, ts_ns TIMESTAMP_NS, v VARCHAR, s STRING, u UUID, ip IPv4";
            final String csv = """
                    true,1,-32768,A,-2147483647,-9223372036854775807,-1.5,-0.0,1969-12-31,1969-12-31T23:59:59.999999Z,1969-12-31T23:59:59.999999999Z,short,str_1,11111111-2222-3333-4444-555555555555,10.0.0.1
                    false,0,0,Z,0,0,0.0,0.0,1970-01-01,2024-01-01 00:01:00,2024-01-01T00:01:00.000000001Z,"","",null,255.255.255.255
                    t,-128,32767,9,2147483647,9223372036854775807,3.4028235E38,1.7976931348623157E308,2099-02-28T12:34:56.789Z,2024-02-29 12:34:56.123456,2024-02-29T12:34:56.123456789Z,"utf8_🚀_日本語_escaped_""quote\"\"",utf8_🚀_日本語,ffffffff-ffff-ffff-ffff-ffffffffffff,0.0.0.0
                    f,127,42,,null,null,NaN,NaN,null,null,null,,,null,null
                    1,-1,-1,x,-1,-1,Infinity,-Infinity,2000-02-29,2024-01-01T02:00:00+02:00,2024-01-01T00:00:00.5Z,"hello, world",plain_s,00000000-0000-0000-0000-000000000001,192.168.1.42""";
            writeCsv(file, csv);

            final String expected = """
                    b\tby\tsh\tch\ti\tl\tf\td\tdt\tts\tts_ns\tv\ts\tu\tip
                    true\t1\t-32768\tA\t-2147483647\t-9223372036854775807\t-1.5\t-0.0\t1969-12-31T00:00:00.000Z\t1969-12-31T23:59:59.999999Z\t1969-12-31T23:59:59.999999999Z\tshort\tstr_1\t11111111-2222-3333-4444-555555555555\t10.0.0.1
                    false\t0\t0\tZ\t0\t0\t0.0\t0.0\t1970-01-01T00:00:00.000Z\t2024-01-01T00:01:00.000000Z\t2024-01-01T00:01:00.000000001Z\t\t\t\t255.255.255.255
                    true\t-128\t32767\t9\t2147483647\t9223372036854775807\t3.4028235E38\t1.7976931348623157E308\t2099-02-28T12:34:56.789Z\t2024-02-29T12:34:56.123456Z\t2024-02-29T12:34:56.123456789Z\tutf8_🚀_日本語_escaped_"quote"\tutf8_🚀_日本語\tffffffff-ffff-ffff-ffff-ffffffffffff\t
                    false\t127\t42\t\tnull\tnull\tnull\tnull\t\t\t\t\t\t\t
                    true\t-1\t-1\tx\t-1\t-1\tnull\tnull\t2000-02-29T00:00:00.000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.500000000Z\thello, world\tplain_s\t00000000-0000-0000-0000-000000000001\t192.168.1.42
                    """;
            final String sql = "SELECT * FROM read_csv('" + file + "', ',', false, '" + schema + "')";
            assertAllModesExact(sql, expected);

            // Verify IEEE-754 +Infinity / -Infinity bit patterns are preserved natively (CursorPrinter prints non-finite floats as null).
            try (RecordCursorFactory factory = select("SELECT f, d FROM read_csv('" + file + "', ',', false, '" + schema + "')")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int row = 0;
                    while (cursor.hasNext()) {
                        row++;
                        if (row == 5) {
                            Assert.assertEquals(Float.POSITIVE_INFINITY, cursor.getRecord().getFloat(0), 0.0f);
                            Assert.assertEquals(Double.NEGATIVE_INFINITY, cursor.getRecord().getDouble(1), 0.0);
                        }
                    }
                    Assert.assertEquals(5, row);
                }
            }

            // Distinguish quoted empty string "" (row 2) from unquoted NULL (row 4).
            assertAllModesExact(
                    "SELECT count() total, count(v) non_null_v, sum(CASE WHEN v = '' THEN 1 ELSE 0 END) empty_v FROM read_csv('"
                            + file + "', ',', false, '" + schema + "')",
                    "total\tnon_null_v\tempty_v\n5\t4\t1\n"
            );
        });
    }

    @Test
    public void testAutoDetectionOverloadsAndUtf8Bom() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Auto-detect comma + header + UTF-8 BOM + types
            final ByteArrayOutputStream bomCsv = new ByteArrayOutputStream();
            bomCsv.write(new byte[]{(byte) 0xEF, (byte) 0xBB, (byte) 0xBF});
            bomCsv.write("id,active,score,created,label\n1,true,10.5,2024-01-01 00:00:00,alpha\n2,false,20,2024-01-02 01:02:03.500,beta\n".getBytes(StandardCharsets.UTF_8));
            Files.write(java.nio.file.Path.of(root, "bom_auto.csv"), bomCsv.toByteArray());
            assertAllModesExact(
                    "SELECT id, active, score, created, label FROM read_csv('bom_auto.csv') ORDER BY id",
                    """
                            id\tactive\tscore\tcreated\tlabel
                            1\ttrue\t10.5\t2024-01-01T00:00:00.000000Z\talpha
                            2\tfalse\t20.0\t2024-01-02T01:02:03.500000Z\tbeta
                            """
            );

            // 2. Auto-detect pipe delimiter
            writeCsv("pipe.psv", "k|v\n10|x\n20|y\n");
            assertAllModesExact(
                    "SELECT k, v FROM read_csv('pipe.psv') ORDER BY k",
                    "k\tv\n10\tx\n20\ty\n"
            );

            // 3. Explicit 2-arg delimiter ('\t' real tab AND '\\t' 2-char escape)
            writeCsv("tab.tsv", "id\turl\n1\thttp://a\n2\thttp://b\n");
            assertAllModesExact(
                    "SELECT id, url FROM read_csv('tab.tsv', '\t') ORDER BY id",
                    "id\turl\n1\thttp://a\n2\thttp://b\n"
            );
            assertAllModesExact(
                    "SELECT id, url FROM read_csv('tab.tsv', '\\t') ORDER BY id",
                    "id\turl\n1\thttp://a\n2\thttp://b\n"
            );

            // 4. Explicit 3-arg (path, delim, hasHeader=false) on headerless CSV
            writeCsv("no_header.csv", "100;hello\n200;world\n");
            assertAllModesExact(
                    "SELECT f0, f1 FROM read_csv('no_header.csv', ';', false) ORDER BY f0",
                    "f0\tf1\n100\thello\n200\tworld\n"
            );

            // 5. Explicit 4-arg with quoted column name
            assertAllModesExact(
                    "SELECT \"My Id\", msg FROM read_csv('no_header.csv', ';', false, '\"My Id\" INT, msg VARCHAR') ORDER BY \"My Id\"",
                    "My Id\tmsg\n100\thello\n200\tworld\n"
            );
        });
    }

    @Test
    public void testCancellationAndMemoryTrackerOomZeroLeak() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "oom_cancel.csv";
            final StringBuilder sb = new StringBuilder("id,payload\n");
            for (int i = 0; i < 6_000; i++) {
                sb.append(i).append(",\"payload_escaped_\"\"value\"\"_for_arena_").append(i).append("_padding_text_0123456789\"\n");
            }
            writeCsv(file, sb.toString());

            // 1. Tight MemoryTracker OOM in both mmap and io modes -> fails cleanly with zero leaks!
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024);
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    printSql("SELECT id, payload FROM read_csv('" + file + "') ORDER BY payload", new StringSink());
                    Assert.fail("expected OOM under 4 KiB query memory limit in mode " + mode);
                } catch (CairoException e) {
                    Assert.assertTrue("expected out-of-memory error in mode " + mode + ": " + e.getFlyweightMessage(), e.isOutOfMemory());
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }

            // Verify engine remains healthy after OOM
            assertAllModesExact(
                    "SELECT count() c FROM read_csv('" + file + "')",
                    "c\n6000\n"
            );

            // 2. Circuit breaker cancellation mid-stream in batch and legacy modes
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final TripAtCheckCircuitBreaker breaker = new TripAtCheckCircuitBreaker(sqlExecutionContext.getCircuitBreaker(), 2);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 2)) {
                    ctx.with(breaker);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select("SELECT count() c, sum(id) s FROM read_csv('" + file + "')")) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                // consume until tripped
                            }
                        }
                    }
                    Assert.fail("expected cancellation in mode " + mode);
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancelled error: " + e.getFlyweightMessage(), e.isInterruption());
                }
            }
        });
    }

    @Test
    public void testClickBenchProjectionPushdownAndSqlContextsParity() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "clickbench_24.tsv";
            final String schema = "WatchID LONG, JavaEnable SHORT, EventTime TIMESTAMP, EventDate DATE, "
                    + "CounterID INT, ClientIP IPv4, RegionID INT, UserID LONG, CounterClass SHORT, OS SHORT, "
                    + "UserAgent SHORT, URL VARCHAR, Referer VARCHAR, IsRefresh BOOLEAN, RefererCategoryID SHORT, "
                    + "URLCategoryID SHORT, ResolutionWidth SHORT, ResolutionHeight SHORT, ResolutionDepth BYTE, "
                    + "FlashMajor BYTE, SearchPhrase VARCHAR, Title VARCHAR, Score DOUBLE, Ratio FLOAT";
            final StringBuilder sb = new StringBuilder(1 << 20);
            for (int r = 0; r < 5_500; r++) {
                sb.append(1_000_000_000L + r).append('\t')
                        .append(r % 2).append('\t')
                        .append("2013-07-").append(String.format("%02d %02d:%02d:%02d", 1 + (r % 28), r % 24, r % 60, (r * 3) % 60)).append('\t')
                        .append("2013-07-").append(String.format("%02d", 1 + (r % 28))).append('\t')
                        .append(100 + (r % 31)).append('\t')
                        .append("10.0.").append((r >> 8) & 255).append('.').append(r & 255).append('\t')
                        .append(r % 17).append('\t')
                        .append(500_000L + (r % 97)).append('\t')
                        .append(r % 5).append('\t')
                        .append(r % 7).append('\t')
                        .append(r % 11).append('\t')
                        .append("http://example.com/news/item/").append(r % 43).append("?row=").append(r).append('\t')
                        .append(r % 4 == 0 ? "" : "http://ref.example.org/q=" + (r % 19)).append('\t')
                        .append(r % 2 == 0 ? "true" : "false").append('\t')
                        .append(r % 100).append('\t')
                        .append(r % 200).append('\t')
                        .append(1920).append('\t')
                        .append(1080).append('\t')
                        .append(24).append('\t')
                        .append(11).append('\t')
                        .append(r % 3 == 0 ? "" : "search_phrase_" + (r % 29)).append('\t')
                        .append("title_").append(r % 13).append('\t')
                        .append(r * 0.25).append('\t')
                        .append(r * 0.5f).append('\n');
            }
            writeCsv(file, sb.toString());

            final String src = "read_csv('" + file + "', '\t', false, '" + schema + "')";

            // Dimension lookup table for JOIN tests
            execute("CREATE TABLE regions AS (SELECT (x - 1)::INT RegionID, ('region_' || (x - 1))::VARCHAR rname FROM long_sequence(17))");

            final String[] queries = {
                    // 0-column projection (pure SIMD row count!)
                    "SELECT count() c FROM " + src,
                    // 2-column projection pushdown out of 24 columns
                    "SELECT EventTime, URL FROM " + src + " WHERE WatchID < 1_000_000_020 ORDER BY WatchID",
                    // Reordered narrow projection + aggregation
                    "SELECT RegionID, count() c, sum(Score) ss, min(URL) mu FROM " + src + " GROUP BY RegionID ORDER BY RegionID",
                    // WHERE + ORDER BY + LIMIT lo, hi and negative LIMIT
                    "SELECT WatchID, SearchPhrase, Title FROM " + src + " WHERE SearchPhrase IS NOT NULL AND RegionID = 5 ORDER BY WatchID DESC LIMIT 5, 15",
                    "SELECT WatchID, CounterID FROM " + src + " ORDER BY WatchID LIMIT -10",
                    // CTE + Subquery
                    "WITH q AS (SELECT WatchID, RegionID, Score FROM " + src + " WHERE IsRefresh = true) SELECT RegionID, count() c, sum(Score) s FROM q GROUP BY RegionID ORDER BY RegionID",
                    // JOIN with read_csv on left side and right side
                    "SELECT r.rname, count() c FROM " + src + " h JOIN regions r ON h.RegionID = r.RegionID GROUP BY r.rname ORDER BY r.rname",
                    "SELECT r.rname, count() c FROM regions r JOIN " + src + " h ON r.RegionID = h.RegionID GROUP BY r.rname ORDER BY r.rname",
                    // Window function
                    "SELECT WatchID, RegionID, row_number() OVER (PARTITION BY RegionID ORDER BY WatchID) rn FROM " + src + " WHERE WatchID < 1_000_000_050 ORDER BY WatchID",
                    // Set operations
                    "SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_010 UNION ALL SELECT WatchID FROM " + src + " WHERE WatchID >= 1_000_005_490 ORDER BY WatchID",
                    "SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_020 INTERSECT SELECT WatchID FROM " + src + " WHERE WatchID >= 1_000_000_010 AND WatchID < 1_000_000_030 ORDER BY WatchID",
                    "SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_015 EXCEPT SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_010 ORDER BY WatchID",
            };

            for (String sql : queries) {
                assertAllModesParity(sql);
            }

            // CREATE TABLE AS and INSERT INTO SELECT from read_csv()
            execute("CREATE TABLE imported_csv AS (SELECT WatchID, EventTime, URL, Score FROM " + src + " WHERE WatchID < 1_000_000_500)");
            execute("INSERT INTO imported_csv SELECT WatchID, EventTime, URL, Score FROM " + src + " WHERE WatchID >= 1_000_000_500 AND WatchID < 1_000_001_000");
            assertQuery("SELECT count() c, min(WatchID) mn, max(WatchID) mx FROM imported_csv")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\tmn\tmx\n1000\t1000000000\t1000000999\n");

            // EXPLAIN plan contains read_csv
            final StringSink explainOut = new StringSink();
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                printSql("EXPLAIN SELECT EventTime, URL FROM " + src, explainOut);
                TestUtils.assertContains(explainOut, "read_csv");
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            // Repeated execution of the same compiled factory across explicit modes
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String mode : EXPLICIT_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    final String sql = "SELECT count() c, sum(WatchID) s FROM " + src + " WHERE RegionID = 3";
                    final StringSink ref = new StringSink();
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    printSql(sql, ref);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int run = 0; run < 3; run++) {
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                            TestUtils.assertEquals("run " + run + " mode=" + mode, ref, actual);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            // Bind variables
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final String bindSql = "SELECT count() c, sum(WatchID) s FROM " + src + " WHERE WatchID >= $1 AND WatchID < $2";
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                try {
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setLong(0, 1_000_001_000L);
                    sqlExecutionContext.getBindVariableService().setLong(1, 1_000_002_000L);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    printSql(bindSql, expected);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    printSql(bindSql, actual);
                    TestUtils.assertEquals(expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                    sqlExecutionContext.getBindVariableService().clear();
                }
            }
        });
    }

    @Test
    public void testExplicitIoNeverCallsMmap() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "zero_mmap.csv";
            final StringBuilder sb = new StringBuilder("id,name,val\n");
            for (int i = 0; i < 12_000; i++) {
                sb.append(i).append(",\"zero_copy_item_").append(i).append("_payload\",").append(i * 1.5).append('\n');
            }
            writeCsv(file, sb.toString());

            final AtomicInteger mmapCalls = new AtomicInteger();
            final FilesFacade countingFf = new TestFilesFacadeImpl() {
                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    mmapCalls.incrementAndGet();
                    return super.mmap(fd, len, offset, flags, memoryTag);
                }
            };

            for (String mode : EXPLICIT_MODES) {
                mmapCalls.set(0);
                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public ScanReadMode getBatchReadMode() {
                        return ScanReadMode.of(mode);
                    }

                    @Override
                    public int getBatchReadWorkerCount() {
                        return 2;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return countingFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return root;
                    }

                    @Override
                    public ScanReadMode resolveBatchReadMode() {
                        return ScanReadMode.of(mode);
                    }
                };
                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 4)
                ) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    // Reset after CairoEngine startup (TableNameRegistryStore mmaps tables.d.0).
                    mmapCalls.set(0);
                    final StringSink out = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT count() c, sum(id) s, min(name) mn, max(name) mx FROM read_csv('" + file + "')",
                            ctx
                    ).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), out);
                        }
                    }
                    Assert.assertEquals("explicit " + mode + " must never call mmap", 0, mmapCalls.get());
                    TestUtils.assertEquals(
                            "c\ts\tmn\tmx\n12000\t71994000\tzero_copy_item_0_payload\tzero_copy_item_9_payload\n",
                            out
                    );
                }
            }
        });
    }

    @Test
    public void testHostileMalformedAndEdgeCaseFiles() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Empty 0-byte file: auto-detect fails cleanly; explicit schema returns 0 rows.
            writeCsv("empty.csv", "");
            assertException("SELECT * FROM read_csv('empty.csv')", 23, "csv file is empty");
            assertAllModesExact(
                    "SELECT * FROM read_csv('empty.csv', ',', false, 'a INT, b VARCHAR')",
                    "a\tb\n"
            );

            // 2. Header-only file: returns 0 rows with column names.
            writeCsv("header_only.csv", "id,name,score\n");
            assertAllModesExact("SELECT * FROM read_csv('header_only.csv')", "id\tname\tscore\n");
            assertAllModesExact(
                    "SELECT * FROM read_csv('header_only.csv', ',', true, 'id INT, name VARCHAR, score DOUBLE')",
                    "id\tname\tscore\n"
            );

            // 3. Unterminated quote at EOF
            writeCsv("unterminated.csv", "a,b\n1,\"unclosed quote\n");
            assertExecutionFailsAllModes("SELECT * FROM read_csv('unterminated.csv', ',', true, 'a INT, b VARCHAR')", "unterminated quoted field");

            // 4. Wrong column count (too few & too many)
            writeCsv("too_few.csv", "a,b,c\n1,2,3\n4,5\n");
            assertExecutionFailsAllModes("SELECT * FROM read_csv('too_few.csv', ',', true, 'a INT, b INT, c INT')", "expected 3");

            writeCsv("too_many.csv", "a,b\n1,2\n3,4,5\n");
            assertExecutionFailsAllModes("SELECT * FROM read_csv('too_many.csv', ',', true, 'a INT, b INT')", "expected 2");

            // 5. Numeric overflow / QuestDB sentinel rejection (-2147483648 for INT, -9223372036854775808 for LONG)
            writeCsv("int_sentinel.csv", "v\n-2147483648\n");
            assertExecutionFailsAllModes("SELECT * FROM read_csv('int_sentinel.csv', ',', true, 'v INT')", "failed to parse CSV field as INT");

            writeCsv("long_sentinel.csv", "v\n-9223372036854775808\n");
            assertExecutionFailsAllModes("SELECT * FROM read_csv('long_sentinel.csv', ',', true, 'v LONG')", "failed to parse CSV field as LONG");

            // 6. Huge single line > 256 KiB chunk size (512 KiB single VARCHAR field across chunk split!)
            final StringBuilder huge = new StringBuilder(540_000);
            huge.append("1,");
            for (int i = 0; i < 524_288; i++) {
                huge.append((char) ('a' + (i % 26)));
            }
            huge.append("\n2,small\n");
            writeCsv("huge_line.csv", huge.toString());
            assertAllModesExact(
                    "SELECT id, length(big) len FROM read_csv('huge_line.csv', ',', false, 'id INT, big VARCHAR') ORDER BY id",
                    "id\tlen\n1\t524288\n2\t5\n"
            );

            // 7. Invalid UTF-8 bytes in VARCHAR (kept) vs STRING (rejected)
            Files.write(java.nio.file.Path.of(root, "bad_utf8.csv"), new byte[]{'1', ',', (byte) 0xFF, (byte) 0xFE, '\n'});
            assertAllModesExact(
                    "SELECT id, length_bytes(v) len FROM read_csv('bad_utf8.csv', ',', false, 'id INT, v VARCHAR')",
                    "id\tlen\n1\t2\n"
            );
            assertExecutionFailsAllModes(
                    "SELECT * FROM read_csv('bad_utf8.csv', ',', false, 'id INT, s STRING')",
                    "invalid UTF-8"
            );
        });
    }

    @Test
    public void testMultilineQuotedFieldsAcrossParallelChunksParity() throws Exception {
        assertMemoryLeak(() -> {
            // Generate > 1.2 MiB CSV containing embedded newlines inside quotes, escaped "",
            // CRLF and LF, 4-byte UTF-8, and records crossing 64-byte SIMD & 256 KiB chunk boundaries.
            final String file = "multiline_parallel.csv";
            final StringBuilder sb = new StringBuilder(1_400_000);
            sb.append("id,note,val\r\n");
            for (int i = 0; i < 12_000; i++) {
                if (i % 5 == 0) {
                    sb.append(i)
                            .append(",\"line_a_").append(i)
                            .append("\nline_b,with,commas\r\nand \"\"escaped\"\" 🚀 日本語_")
                            .append("x".repeat(i % 73))
                            .append("\",")
                            .append(i * 1.5)
                            .append("\r\n");
                } else if (i % 7 == 0) {
                    sb.append(i).append(",\"\",-0.5\n");
                } else if (i % 11 == 0) {
                    sb.append(i).append(",,\n");
                } else {
                    sb.append(i).append(",plain_note_").append(i).append('_').append("y".repeat(48)).append(',').append(i).append('\n');
                }
            }
            // Omit trailing newline on final row to exercise EOF without trailing '\n'.
            sb.append("12000,\"final_row\nwithout_trailing_nl\",42.25");
            writeCsv(file, sb.toString());

            final String schema = "id INT, note VARCHAR, val DOUBLE";
            final String src = "read_csv('" + file + "', ',', true, '" + schema + "')";

            assertAllModesParity("SELECT count() c, sum(id) sid, count(note) cn, sum(val) sv FROM " + src);
            assertAllModesParity("SELECT id, length(note) ln, val FROM " + src + " WHERE id % 500 = 0 OR id = 12000 ORDER BY id");
            assertAllModesParity("SELECT id, note FROM " + src + " WHERE id IN (0, 5, 7, 11, 6000, 12000) ORDER BY id");
        });
    }

    @Test
    public void testSecurityAndArgumentValidationErrors() throws Exception {
        assertMemoryLeak(() -> {
            writeCsv("ok.csv", "a,b\n1,2\n");

            // Path traversal rejected
            assertException("SELECT * FROM read_csv('../secret.csv')", 23, "relative path is not allowed");
            assertException("SELECT * FROM read_csv('sub/../../secret.csv')", 23, "relative path is not allowed");
            assertException("SELECT * FROM read_csv('..\\\\secret.csv')", 23, "relative path is not allowed");
            assertException("SELECT * FROM read_csv('')", 23, "csv file path is empty");
            assertException("SELECT * FROM read_csv('does_not_exist.csv')", 23, "error reading csv file");

            // Invalid delimiter errors point at arg 1
            assertException("SELECT * FROM read_csv('ok.csv', '')", 33, "csv delimiter cannot be empty");
            assertException("SELECT * FROM read_csv('ok.csv', 'ab')", 33, "csv delimiter must be a single ASCII character");
            assertException("SELECT * FROM read_csv('ok.csv', '\"')", 33, "csv delimiter cannot be newline, carriage return, or double quote");
            assertException("SELECT * FROM read_csv('ok.csv', '\n')", 33, "csv delimiter cannot be newline, carriage return, or double quote");

            // Invalid schema spec errors point at arg 3
            assertException("SELECT * FROM read_csv('ok.csv', ',', true, '')", 44, "csv schema specification cannot be empty");
            assertException("SELECT * FROM read_csv('ok.csv', ',', true, 'a INT, a LONG')", 44, "duplicate column name");
            assertException("SELECT * FROM read_csv('ok.csv', ',', true, 'a NOPE, b INT')", 44, "unsupported column type");
            assertException("SELECT * FROM read_csv('ok.csv', ',', true, 'a INT')", 44, "does not match file column count");
            assertException("SELECT * FROM read_csv('ok.csv', ',', true, 'a INT, b')", 44, "missing column type");

            // Blank sql.copy.input.root rejected
            final String savedRoot = inputRoot;
            inputRoot = null;
            try {
                assertException("SELECT * FROM read_csv('ok.csv')", 23, "sql.copy.input.root");
            } finally {
                inputRoot = savedRoot;
            }
        });
    }

    private void assertAllModesExact(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final StringSink legacyOut = new StringSink();
            printSql(sql, legacyOut);
            TestUtils.assertEquals("LEGACY: " + sql, expected, legacyOut);

            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final StringSink batchOut = new StringSink();
                printSql(sql, batchOut);
                TestUtils.assertEquals("BATCH(" + mode + "): " + sql, expected, batchOut);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertAllModesParity(String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final StringSink legacyOut = new StringSink();
            printSql(sql, legacyOut);

            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final StringSink batchOut = new StringSink();
                printSql(sql, batchOut);
                TestUtils.assertEquals("BATCH(" + mode + ") vs LEGACY: " + sql, legacyOut, batchOut);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertExecutionFailsAllModes(String sql, String expectedMsgSubstr) {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            // Legacy
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertExecutionFails(sql, expectedMsgSubstr, "LEGACY");

            // Batch across mmap / io / direct_io
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                assertExecutionFails(sql, expectedMsgSubstr, "BATCH(" + mode + ")");
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertExecutionFails(String sql, String expectedMsgSubstr, String label) {
        try {
            printSql(sql, new StringSink());
            Assert.fail("expected error in " + label + " for: " + sql);
        } catch (SqlException | CairoException e) {
            TestUtils.assertContains(label + ": " + e.getFlyweightMessage(), e.getFlyweightMessage(), expectedMsgSubstr);
        } catch (Exception e) {
            Assert.fail("unexpected exception type in " + label + ": " + e);
        }
    }

    private void writeCsv(String fileName, String content) throws Exception {
        Files.writeString(java.nio.file.Path.of(root, fileName), content, StandardCharsets.UTF_8);
    }
}
