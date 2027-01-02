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
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FilesFacade;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.TreeMap;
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

            final int clickBenchRows = 5_500;
            final StringSink q1Expected = new StringSink();
            q1Expected.put("EventTime\tURL\n");
            for (int r = 0; r < 20; r++) {
                q1Expected.put(String.format("2013-07-%02dT%02d:%02d:%02d.000000Z", 1 + (r % 28), r % 24, r % 60, (r * 3) % 60))
                        .put("\thttp://example.com/news/item/").put(r % 43).put("?row=").put(r).put('\n');
            }
            final long[] regCount = new long[17];
            final double[] regScore = new double[17];
            final String[] regMinUrl = new String[17];
            final long[] refreshCount = new long[17];
            final double[] refreshScore = new double[17];
            long reg3Count = 0;
            long reg3WatchSum = 0;
            for (int r = 0; r < clickBenchRows; r++) {
                final int reg = r % 17;
                final double score = r * 0.25;
                final String url = "http://example.com/news/item/" + (r % 43) + "?row=" + r;
                regCount[reg]++;
                regScore[reg] += score;
                if (regMinUrl[reg] == null || url.compareTo(regMinUrl[reg]) < 0) {
                    regMinUrl[reg] = url;
                }
                if (r % 2 == 0) {
                    refreshCount[reg]++;
                    refreshScore[reg] += score;
                }
                if (reg == 3) {
                    reg3Count++;
                    reg3WatchSum += 1_000_000_000L + r;
                }
            }
            final StringSink q2Expected = new StringSink();
            q2Expected.put("RegionID\tc\tss\tmu\n");
            final StringSink q5Expected = new StringSink();
            q5Expected.put("RegionID\tc\ts\n");
            final TreeMap<String, Long> regNameCounts = new TreeMap<>();
            for (int reg = 0; reg < 17; reg++) {
                q2Expected.put(reg).put('\t').put(regCount[reg]).put('\t').put(regScore[reg]).put('\t').put(regMinUrl[reg]).put('\n');
                q5Expected.put(reg).put('\t').put(refreshCount[reg]).put('\t').put(refreshScore[reg]).put('\n');
                regNameCounts.put("region_" + reg, regCount[reg]);
            }
            final StringSink q3Expected = new StringSink();
            q3Expected.put("WatchID\tSearchPhrase\tTitle\n");
            int q3Seen = 0;
            for (int r = clickBenchRows - 1; r >= 0; r--) {
                if (r % 3 != 0 && r % 17 == 5) {
                    if (q3Seen >= 5 && q3Seen < 15) {
                        q3Expected.put(1_000_000_000L + r)
                                .put("\tsearch_phrase_").put(r % 29)
                                .put("\ttitle_").put(r % 13).put('\n');
                    }
                    q3Seen++;
                }
            }
            final StringSink q4Expected = new StringSink();
            q4Expected.put("WatchID\tCounterID\n");
            for (int r = clickBenchRows - 10; r < clickBenchRows; r++) {
                q4Expected.put(1_000_000_000L + r).put('\t').put(100 + (r % 31)).put('\n');
            }
            final StringSink joinExpected = new StringSink();
            joinExpected.put("rname\tc\n");
            for (var entry : regNameCounts.entrySet()) {
                joinExpected.put(entry.getKey()).put('\t').put(entry.getValue()).put('\n');
            }
            final StringSink winExpected = new StringSink();
            winExpected.put("WatchID\tRegionID\trn\n");
            for (int r = 0; r < 50; r++) {
                winExpected.put(1_000_000_000L + r).put('\t').put(r % 17).put('\t').put((r / 17) + 1).put('\n');
            }
            final StringSink unionExpected = new StringSink();
            unionExpected.put("WatchID\n");
            for (int r = 0; r < 10; r++) {
                unionExpected.put(1_000_000_000L + r).put('\n');
            }
            for (int r = 5_490; r < clickBenchRows; r++) {
                unionExpected.put(1_000_000_000L + r).put('\n');
            }
            final StringSink intersectExpected = new StringSink();
            intersectExpected.put("WatchID\n");
            for (int r = 10; r < 20; r++) {
                intersectExpected.put(1_000_000_000L + r).put('\n');
            }
            final StringSink exceptExpected = new StringSink();
            exceptExpected.put("WatchID\n");
            for (int r = 10; r < 15; r++) {
                exceptExpected.put(1_000_000_000L + r).put('\n');
            }

            final String[][] queries = {
                    // 0-column projection (pure SIMD row count!)
                    {"SELECT count() c FROM " + src, "c\n5500\n"},
                    // 2-column projection pushdown out of 24 columns
                    {"SELECT EventTime, URL FROM " + src + " WHERE WatchID < 1_000_000_020 ORDER BY WatchID", q1Expected.toString()},
                    // Reordered narrow projection + aggregation
                    {"SELECT RegionID, count() c, sum(Score) ss, min(URL) mu FROM " + src + " GROUP BY RegionID ORDER BY RegionID", q2Expected.toString()},
                    // WHERE + ORDER BY + LIMIT lo, hi and negative LIMIT
                    {"SELECT WatchID, SearchPhrase, Title FROM " + src + " WHERE SearchPhrase IS NOT NULL AND RegionID = 5 ORDER BY WatchID DESC LIMIT 5, 15", q3Expected.toString()},
                    {"SELECT WatchID, CounterID FROM " + src + " ORDER BY WatchID LIMIT -10", q4Expected.toString()},
                    // CTE + Subquery
                    {"WITH q AS (SELECT WatchID, RegionID, Score FROM " + src + " WHERE IsRefresh = true) SELECT RegionID, count() c, sum(Score) s FROM q GROUP BY RegionID ORDER BY RegionID", q5Expected.toString()},
                    // JOIN with read_csv on left side and right side
                    {"SELECT r.rname, count() c FROM " + src + " h JOIN regions r ON h.RegionID = r.RegionID GROUP BY r.rname ORDER BY r.rname", joinExpected.toString()},
                    {"SELECT r.rname, count() c FROM regions r JOIN " + src + " h ON r.RegionID = h.RegionID GROUP BY r.rname ORDER BY r.rname", joinExpected.toString()},
                    // Window function
                    {"SELECT WatchID, RegionID, row_number() OVER (PARTITION BY RegionID ORDER BY WatchID) rn FROM " + src + " WHERE WatchID < 1_000_000_050 ORDER BY WatchID", winExpected.toString()},
                    // Set operations
                    {"SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_010 UNION ALL SELECT WatchID FROM " + src + " WHERE WatchID >= 1_000_005_490 ORDER BY WatchID", unionExpected.toString()},
                    {"SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_020 INTERSECT SELECT WatchID FROM " + src + " WHERE WatchID >= 1_000_000_010 AND WatchID < 1_000_000_030 ORDER BY WatchID", intersectExpected.toString()},
                    {"SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_015 EXCEPT SELECT WatchID FROM " + src + " WHERE WatchID < 1_000_000_010 ORDER BY WatchID", exceptExpected.toString()},
            };

            for (String[] tc : queries) {
                assertAllModesExact(tc[0], tc[1]);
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
            final String expectedReg3 = "c\ts\n" + reg3Count + "\t" + reg3WatchSum + "\n";
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String mode : EXPLICIT_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    final String sql = "SELECT count() c, sum(WatchID) s FROM " + src + " WHERE RegionID = 3";
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int run = 0; run < 3; run++) {
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                            TestUtils.assertEquals("run " + run + " mode=" + mode, expectedReg3, actual);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            // Bind variables: WatchID in [1_000_001_000, 1_000_002_000) -> 1000 rows
            final String expectedBind = "c\ts\n1000\t" + (500L * (1_000_001_000L + 1_000_001_999L)) + "\n";
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final String bindSql = "SELECT count() c, sum(WatchID) s FROM " + src + " WHERE WatchID >= $1 AND WatchID < $2";
                final StringSink actual = new StringSink();
                try {
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setLong(0, 1_000_001_000L);
                    sqlExecutionContext.getBindVariableService().setLong(1, 1_000_002_000L);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    printSql(bindSql, actual);
                    TestUtils.assertEquals(expectedBind, actual);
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

            long expectedSid = 0;
            long expectedCn = 0;
            double expectedSv = 0.0;
            final StringSink expectedMod500 = new StringSink();
            expectedMod500.put("id\tln\tval\n");
            final StringSink expectedSpot = new StringSink();
            expectedSpot.put("id\tnote\n");
            for (int i = 0; i < 12_000; i++) {
                expectedSid += i;
                final String note;
                final double val;
                if (i % 5 == 0) {
                    note = "line_a_" + i + "\nline_b,with,commas\r\nand \"escaped\" 🚀 日本語_" + "x".repeat(i % 73);
                    val = i * 1.5;
                    expectedCn++;
                    expectedSv += val;
                } else if (i % 7 == 0) {
                    note = "";
                    val = -0.5;
                    expectedCn++;
                    expectedSv += val;
                } else if (i % 11 == 0) {
                    note = null;
                    val = Double.NaN;
                } else {
                    note = "plain_note_" + i + "_" + "y".repeat(48);
                    val = i;
                    expectedCn++;
                    expectedSv += val;
                }
                if (i % 500 == 0) {
                    expectedMod500.put(i).put('\t').put(note.codePointCount(0, note.length())).put('\t').put(val).put('\n');
                }
                if (i == 0 || i == 5 || i == 7 || i == 11 || i == 6_000) {
                    expectedSpot.put(i).put('\t');
                    if (note != null) {
                        expectedSpot.put(note);
                    }
                    expectedSpot.put('\n');
                }
            }
            final String finalNote = "final_row\nwithout_trailing_nl";
            expectedSid += 12_000;
            expectedCn++;
            expectedSv += 42.25;
            expectedMod500.put(12_000).put('\t').put(finalNote.codePointCount(0, finalNote.length())).put('\t').put(42.25).put('\n');
            expectedSpot.put(12_000).put('\t').put(finalNote).put('\n');
            final StringSink expectedSummary = new StringSink();
            expectedSummary.put("c\tsid\tcn\tsv\n")
                    .put(12_001).put('\t').put(expectedSid).put('\t').put(expectedCn).put('\t').put(expectedSv).put('\n');

            assertAllModesExact("SELECT count() c, sum(id) sid, count(note) cn, sum(val) sv FROM " + src, expectedSummary.toString());
            assertAllModesExact("SELECT id, length(note) ln, val FROM " + src + " WHERE id % 500 = 0 OR id = 12000 ORDER BY id", expectedMod500.toString());
            assertAllModesExact("SELECT id, note FROM " + src + " WHERE id IN (0, 5, 7, 11, 6000, 12000) ORDER BY id", expectedSpot.toString());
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

    @Test
    public void testLegacyRepeatedExecutionToTopAndCancellation() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "legacy_reuse.csv";
            final StringBuilder sb = new StringBuilder("id,name,val\n");
            for (int i = 0; i < 6_000; i++) {
                sb.append(i).append(",row_").append(i).append(',').append(i * 2.5).append('\n');
            }
            writeCsv(file, sb.toString());

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                // C1: Repeated getCursor() calls on the SAME compiled LEGACY factory + toTop() 2-pass replay.
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final String sql = "SELECT count() c, sum(id) s, min(name) mn FROM read_csv('" + file + "')";
                final String expected = "c\ts\tmn\n6000\t17997000\trow_0\n";
                try (RecordCursorFactory factory = select(sql)) {
                    for (int run = 0; run < 3; run++) {
                        final StringSink pass1 = new StringSink();
                        final StringSink pass2 = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                            cursor.toTop();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        }
                        TestUtils.assertEquals("LEGACY run " + run + " pass1", expected, pass1);
                        TestUtils.assertEquals("LEGACY run " + run + " toTop pass2", expected, pass2);
                    }
                }

                // Direct ReadCsvRecordCursor repeated getCursor() + toTop() without aggregation wrapper.
                final String rawSql = "SELECT id, name FROM read_csv('" + file + "')";
                try (RecordCursorFactory factory = select(rawSql)) {
                    for (int run = 0; run < 2; run++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(6_000, count);
                            cursor.toTop();
                            count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(6_000, count);
                        }
                    }
                }

                // Two-pass assertQuery(.returns()) exercises rewind()/toTop() across LEGACY & BATCH(mmap/io/direct_io).
                final String smallFile = "rewind_small.csv";
                writeCsv(smallFile, "k,v\n1,alpha\n2,beta\n3,gamma\n");
                final String smallExpected = "k\tv\n1\talpha\n2\tbeta\n3\tgamma\n";
                assertQuery("SELECT k, v FROM read_csv('" + smallFile + "')")
                        .noRandomAccess()
                        .returns(smallExpected);
                assertQuery("SELECT k, v FROM read_csv('" + smallFile + "') ORDER BY k")
                        .returns(smallExpected);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    assertQuery("SELECT k, v FROM read_csv('" + smallFile + "')")
                            .noRandomAccess()
                            .returns(smallExpected);
                    assertQuery("SELECT k, v FROM read_csv('" + smallFile + "') ORDER BY k")
                            .noRandomAccess()
                            .returns(smallExpected);
                }

                // Legacy circuit-breaker cancellation mid-stream with zero leak.
                final TripAtCheckCircuitBreaker breaker = new TripAtCheckCircuitBreaker(sqlExecutionContext.getCircuitBreaker(), 2);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(breaker);
                    ctx.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory factory = select("SELECT id, name FROM read_csv('" + file + "')")) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                // consume until cancelled
                            }
                        }
                    }
                    Assert.fail("expected LEGACY cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancelled error: " + e.getFlyweightMessage(), e.isInterruption());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testExplicitIoCrossChunkUnterminatedQuoteAndOomAfterChunk0() throws Exception {
        assertMemoryLeak(() -> {
            // C2: >600 KiB CSV whose unterminated quote starts in chunk 0 and spans past chunk 1 (>256 KiB).
            final String untermFile = "cross_chunk_unterm.csv";
            final StringBuilder unterm = new StringBuilder(700_000);
            unterm.append("id,note\n");
            for (int i = 0; i < 4_000; i++) {
                unterm.append(i).append(",normal_row_payload_padding_0123456789_").append(i).append('\n');
            }
            unterm.append("9999,\"unterminated_quote_spanning_explicit_io_chunks_");
            for (int i = 0; i < 400_000; i++) {
                unterm.append((char) ('a' + (i % 26)));
            }
            writeCsv(untermFile, unterm.toString());

            assertExecutionFailsAllModes(
                    "SELECT count() c FROM read_csv('" + untermFile + "', ',', true, 'id INT, note VARCHAR')",
                    "unterminated quoted field"
            );

            // C3: ~1.2 MiB multi-chunk file with tight query memory limit that triggers OOM during explicit-IO prefetch.
            final String oomFile = "explicit_oom_chunks.csv";
            final StringBuilder big = new StringBuilder(1_300_000);
            big.append("id,payload\n");
            for (int i = 0; i < 20_000; i++) {
                big.append(i).append(",chunk_payload_data_0123456789abcdef_0123456789abcdef_").append(i).append('\n');
            }
            writeCsv(oomFile, big.toString());

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                // 320 KiB triggers OOM inside openExplicit() prefetch; 640 KiB lets openExplicit() succeed
                // with 2 prefetched chunks (~520 KiB), transfers chunk 0, then hits OOM in nextExplicitMorsel()
                // when submitPrefetch() allocates chunk 2 (C3).
                for (long limitBytes : new long[]{320L * 1024, 640L * 1024}) {
                    for (String mode : EXPLICIT_MODES) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                        try {
                            printSql("SELECT count() c, sum(id) s FROM read_csv('" + oomFile + "')", new StringSink());
                            Assert.fail("expected OOM in explicit mode " + mode + " at limit " + limitBytes);
                        } catch (CairoException e) {
                            Assert.assertTrue(
                                    "expected OOM in " + mode + " at limit " + limitBytes + ": " + e.getFlyweightMessage(),
                                    e.isOutOfMemory()
                            );
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }

                // M7: Positive query memory limit (64 MiB) reuses warm batch storages cleanly across batches.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
                try {
                    for (String mode : ALL_MODES) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        final StringSink out = new StringSink();
                        printSql("SELECT count() c, sum(id) s FROM read_csv('" + oomFile + "')", out);
                        TestUtils.assertEquals("warm reuse mode=" + mode, "c\ts\n20000\t199990000\n", out);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testBoundaryValuesSchemaValidationAndQuoteReconciliation() throws Exception {
        assertMemoryLeak(() -> {
            // H4: TIMESTAMP_NS boundary [1677-09-21T00:12:43.145224193Z (i64::MIN+1) .. i64::MAX].
            writeCsv(
                    "ts_ns_bounds.csv",
                    "1677-09-21T00:12:43.145224193Z\n1677-09-21T00:12:43.999999999Z\n2262-04-11T23:47:16.854775807Z\n"
            );
            assertAllModesExact(
                    "SELECT ts::LONG v FROM read_csv('ts_ns_bounds.csv', ',', false, 'ts TIMESTAMP_NS')",
                    "v\n-9223372036854775807\n-9223372036000000001\n9223372036854775807\n"
            );
            writeCsv("ts_ns_min_sentinel.csv", "1677-09-21T00:12:43.145224192Z\n");
            assertExecutionFailsAllModes(
                    "SELECT * FROM read_csv('ts_ns_min_sentinel.csv', ',', false, 'ts TIMESTAMP_NS')",
                    "failed to parse CSV field as TIMESTAMP_NS"
            );

            // M5: IPv4 signed i32::MIN (-2147483648 = 128.0.0.0) & unsigned u32 (2147483648..=4294967295);
            // CHAR "null" keyword -> NULL & 4-byte UTF-8 rejected.
            writeCsv("ipv4_char.csv", "-2147483648,null\n2147483648,NULL\n4294967295,A\n");
            assertAllModesExact(
                    "SELECT ip, ch FROM read_csv('ipv4_char.csv', ',', false, 'ip IPv4, ch CHAR')",
                    "ip\tch\n128.0.0.0\t\n128.0.0.0\t\n255.255.255.255\tA\n"
            );
            writeCsv("char_emoji.csv", "🚀\n");
            assertExecutionFailsAllModes(
                    "SELECT * FROM read_csv('char_emoji.csv', ',', false, 'ch CHAR')",
                    "failed to parse CSV field as CHAR"
            );

            // M5: Duplicate headers x,x,x -> x, x_1, x_2; non-finite words inf/nan sniff as VARCHAR.
            writeCsv("dup_nonfinite.csv", "id,x,x,x\n1,inf,infinity,nan\n2,-inf,NaN,Infinity\n");
            assertAllModesExact(
                    "SELECT id, x, x_1, x_2 FROM read_csv('dup_nonfinite.csv')",
                    "id\tx\tx_1\tx_2\n1\tinf\tinfinity\tnan\n2\t-inf\tNaN\tInfinity\n"
            );
            writeCsv("dup_only.csv", "x,x,x\ninf,infinity,nan\n-inf,NaN,Infinity\n");
            assertAllModesExact(
                    "SELECT x, x_1, x_2 FROM read_csv('dup_only.csv', ',', true)",
                    "x\tx_1\tx_2\ninf\tinfinity\tnan\n-inf\tNaN\tInfinity\n"
            );

            // M5 & R-L2: Messy sniffed headers & Unicode case collisions sanitized cleanly; exact headers asserted.
            writeCsv("messy_headers.csv", "price ($)/unit,a.b,a.b\n10,foo,bar\n");
            assertAllModesExact(
                    "SELECT * FROM read_csv('messy_headers.csv')",
                    "price _$__unit\ta_b\ta_b_1\n10\tfoo\tbar\n"
            );
            writeCsv("unicode_dup_headers.csv", "Ü,ü\n1,2\n");
            assertAllModesExact(
                    "SELECT * FROM read_csv('unicode_dup_headers.csv')",
                    "Ü\tü_1\n1\t2\n"
            );
            writeCsv("quoted_schema.csv", "1,hello\n");
            assertAllModesExact(
                    "SELECT \"my col\", val FROM read_csv('quoted_schema.csv', ',', false, '\"my col\" INT, val VARCHAR')",
                    "my col\tval\n1\thello\n"
            );
            assertException(
                    "SELECT * FROM read_csv('quoted_schema.csv', ',', false, 'a/b INT, val VARCHAR')",
                    56,
                    "invalid column name"
            );
            assertException(
                    "SELECT * FROM read_csv('quoted_schema.csv', ',', false, '\"bad\"\"quote\" INT, val VARCHAR')",
                    56,
                    "invalid column name"
            );

            // H5: Literal `"` inside unquoted TSV, quoted TSV, unquoted CSV, and huge-line (>300 KiB) TSV.
            writeCsv("tsv_literal_quote.tsv", "1\t5\" pipe\n2\tplain\n");
            assertAllModesExact(
                    "SELECT f0, f1 FROM read_csv('tsv_literal_quote.tsv', '\\t', false)",
                    "f0\tf1\n1\t5\" pipe\n2\tplain\n"
            );
            writeCsv("tsv_quoted.tsv", "1\t\"hello\tworld\"\n2\t\"a \"\"b\"\"\"\n");
            assertAllModesExact(
                    "SELECT f0, f1 FROM read_csv('tsv_quoted.tsv', '\\t', false)",
                    "f0\tf1\n1\thello\tworld\n2\ta \"b\"\n"
            );
            writeCsv("csv_literal_quote.csv", "id,info\n1,5\" pipe\n2,plain\n");
            assertAllModesExact(
                    "SELECT id, info FROM read_csv('csv_literal_quote.csv')",
                    "id\tinfo\n1\t5\" pipe\n2\tplain\n"
            );
            // R-H1: Unquoted TSV fields starting with literal `"` (trailing text or unclosed) across all modes.
            writeCsv("tsv_lead_quote_1.tsv", "1\t\"Breaking News\" at 10\n");
            assertAllModesExact(
                    "SELECT f0, f1 FROM read_csv('tsv_lead_quote_1.tsv', '\\t', false)",
                    "f0\tf1\n1\t\"Breaking News\" at 10\n"
            );
            writeCsv("tsv_lead_quote_2.tsv", "1\thello\n2\t\"Breaking News\" at 10\n");
            assertAllModesExact(
                    "SELECT f0, f1 FROM read_csv('tsv_lead_quote_2.tsv', '\\t', false) ORDER BY f0",
                    "f0\tf1\n1\thello\n2\t\"Breaking News\" at 10\n"
            );
            writeCsv("tsv_lead_quote_unclosed.tsv", "1\thello\n2\t\"unclosed quote in title\n3\tplain\n");
            assertAllModesExact(
                    "SELECT f0, f1 FROM read_csv('tsv_lead_quote_unclosed.tsv', '\\t', false) ORDER BY f0",
                    "f0\tf1\n1\thello\n2\t\"unclosed quote in title\n3\tplain\n"
            );

            // R-M1: Huge (>300 KiB) quoted TSV row with unquoted col 0 and embedded `\n` + `\t`.
            final StringBuilder hugeQuotedTsv = new StringBuilder(310_000);
            hugeQuotedTsv.append("1\t\"line1\nwith\ttab_");
            for (int i = 0; i < 300_000; i++) {
                hugeQuotedTsv.append('q');
            }
            hugeQuotedTsv.append("\"\n2\tshort\n");
            writeCsv("huge_quoted_tsv.tsv", hugeQuotedTsv.toString());
            assertAllModesExact(
                    "SELECT id, length(txt) len FROM read_csv('huge_quoted_tsv.tsv', '\\t', false, 'id INT, txt VARCHAR') ORDER BY id",
                    "id\tlen\n1\t300015\n2\t5\n"
            );

            // R2-H1: >275 KiB valid multi-line quoted TSV truncated mid-quoted-field (after embedded `\n`) at 256 KiB.
            final StringBuilder mlTsv256k = new StringBuilder(290_000);
            int mlRowCount = 0;
            // Emit valid quoted rows (each ~2.6 KiB, ~100 rows) until just before the 256 KiB sample cut (262,144 B).
            final String pad2k = "p".repeat(2500);
            while (mlTsv256k.length() < 260_000) {
                mlTsv256k.append(mlRowCount++).append("\t\"row_").append(mlRowCount)
                        .append("\nembedded_line_").append(pad2k).append("\"\n");
            }
            // This row's embedded `\n` sits BEFORE byte 262,144 while its closing `"` sits AFTER byte 262,144.
            mlTsv256k.append(mlRowCount++).append("\t\"straddle_before_256k\n")
                    .append("s".repeat(16_000)).append("\"\n");
            mlTsv256k.append(mlRowCount++).append("\t\"after_256k\nwith\ttab\"\n");
            writeCsv("multiline_quoted_256k_boundary.tsv", mlTsv256k.toString());
            final long expectedSum = (long) mlRowCount * (mlRowCount - 1) / 2;
            assertAllModesExact(
                    "SELECT count() c, sum(f0) s FROM read_csv('multiline_quoted_256k_boundary.tsv', '\\t', false)",
                    "c\ts\n" + mlRowCount + "\t" + expectedSum + "\n"
            );

            // R2-M1: Quoted TSV whose first row's closing `"\r` sits at exact byte 262,143 (with `\n` at byte 262,144).
            final StringBuilder crlfCutTsv = new StringBuilder(262_200);
            crlfCutTsv.append("1\t\"");
            final int payloadLen = 262_144 - 3 - 2; // bytes 0..2 = `1\t"`, byte 262142 = `"`, byte 262143 = `\r`, byte 262144 = `\n`
            for (int i = 0; i < payloadLen; i++) {
                crlfCutTsv.append('r');
            }
            crlfCutTsv.append("\"\r\n2\t\"short\trow\"\r\n");
            writeCsv("huge_quoted_tsv_crlf_256k_cut.tsv", crlfCutTsv.toString());
            assertAllModesExact(
                    "SELECT id, length(txt) len FROM read_csv('huge_quoted_tsv_crlf_256k_cut.tsv', '\\t', false, 'id INT, txt VARCHAR') ORDER BY id",
                    "id\tlen\n1\t" + payloadLen + "\n2\t9\n"
            );

            final StringBuilder hugeTsv = new StringBuilder(310_000);
            hugeTsv.append("1\t5\"_pipe_");
            for (int i = 0; i < 300_000; i++) {
                hugeTsv.append('z');
            }
            hugeTsv.append("\n2\tshort\n");
            writeCsv("huge_tsv_quote.tsv", hugeTsv.toString());
            assertAllModesExact(
                    "SELECT id, length(txt) len FROM read_csv('huge_tsv_quote.tsv', '\\t', false, 'id INT, txt VARCHAR') ORDER BY id",
                    "id\tlen\n1\t300008\n2\t5\n"
            );

            // M6: NULL schemaSpec rejected cleanly; BOM-only file behaves like 0-byte file.
            writeCsv("ok_m6.csv", "a,b\n1,2\n");
            assertException(
                    "SELECT * FROM read_csv('ok_m6.csv', ',', true, NULL)",
                    47,
                    "csv schema specification cannot be empty"
            );
            Files.write(java.nio.file.Path.of(root, "bom_only.csv"), new byte[]{(byte) 0xEF, (byte) 0xBB, (byte) 0xBF});
            assertException("SELECT * FROM read_csv('bom_only.csv')", 23, "csv file is empty");
            assertAllModesExact(
                    "SELECT * FROM read_csv('bom_only.csv', ',', false, 'a INT, b VARCHAR')",
                    "a\tb\n"
            );

            // L1 & D1: Trailing /.., \.., embedded NUL, and symlink escape outside sql.copy.input.root rejected.
            assertException("SELECT * FROM read_csv('sub/..')", 23, "relative path is not allowed");
            assertException("SELECT * FROM read_csv('sub\\\\..')", 23, "relative path is not allowed");
            assertException("SELECT * FROM read_csv('ok\0.csv')", 23, "invalid csv file path");

            final java.nio.file.Path outsideFile = Files.createTempFile("questdb-csv-outside-", ".csv");
            final java.nio.file.Path escapeLink = java.nio.file.Path.of(root, "escape_link.csv");
            try {
                Files.writeString(outsideFile, "secret\n42\n", StandardCharsets.UTF_8);
                Files.createSymbolicLink(escapeLink, outsideFile);
                assertException("SELECT * FROM read_csv('escape_link.csv')", 23, "relative path is not allowed");
            } finally {
                Files.deleteIfExists(escapeLink);
                Files.deleteIfExists(outsideFile);
            }

            // L3: Non-printable delimiter (\x01 SOH) escapes cleanly in EXPLAIN (FORMAT JSON).
            writeCsv("soh.dat", "1\u0001hello\n2\u0001world\n");
            final StringSink jsonExplain = new StringSink();
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                printSql("EXPLAIN (FORMAT JSON) SELECT * FROM read_csv('soh.dat', '\u0001', false, 'id INT, s VARCHAR')", jsonExplain);
                TestUtils.assertContains(jsonExplain, "read_csv");
                TestUtils.assertContains(jsonExplain, "\\\\x01");
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testAnalyticalSqlContextsAndRuntimeFilterJoin() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "events_ctx.csv";
            final StringBuilder sb = new StringBuilder("ts,sym,id,val\n");
            for (int i = 0; i < 4_000; i++) {
                final int sec = i % 60;
                final int min = (i / 60) % 60;
                final int hr = i / 3600;
                sb.append(String.format("2024-01-01T%02d:%02d:%02d.000000Z,sym_%d,%d,%.2f\n", hr, min, sec, i % 10, i, i * 0.5));
            }
            writeCsv(file, sb.toString());

            final String src = "read_csv('" + file + "', ',', true, 'ts TIMESTAMP, sym VARCHAR, id INT, val DOUBLE')";

            // Reference tables for ASOF JOIN and selective HASH JOIN (runtime filter producer -> read_csv consumer, M3).
            execute("CREATE TABLE probes (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO probes VALUES ('2024-01-01T00:00:10.500000Z', 1), ('2024-01-01T00:05:00.500000Z', 2), ('2024-01-01T00:30:00.500000Z', 3)");

            execute("CREATE TABLE filter_ids (id INT, label VARCHAR)");
            execute("INSERT INTO filter_ids VALUES (10, 'ten'), (500, 'five_hundred'), (2500, 'two_five')");

            execute("CREATE TABLE filter_syms (sym VARCHAR, weight INT)");
            execute("INSERT INTO filter_syms VALUES ('sym_2', 20), ('sym_7', 70)");

            final String[][] queries = {
                    // SAMPLE BY over read_csv()
                    {
                            "SELECT ts, count() c, sum(val) sv FROM (SELECT ts, val FROM " + src + " ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 10m ORDER BY ts",
                            """
                                    ts\tc\tsv
                                    2024-01-01T00:00:00.000000Z\t600\t89850.0
                                    2024-01-01T00:10:00.000000Z\t600\t269850.0
                                    2024-01-01T00:20:00.000000Z\t600\t449850.0
                                    2024-01-01T00:30:00.000000Z\t600\t629850.0
                                    2024-01-01T00:40:00.000000Z\t600\t809850.0
                                    2024-01-01T00:50:00.000000Z\t600\t989850.0
                                    2024-01-01T01:00:00.000000Z\t400\t759900.0
                                    """
                    },
                    // LATEST ON over read_csv()
                    {
                            "SELECT ts, sym, id, val FROM (SELECT ts, sym, id, val FROM " + src + " ORDER BY ts) TIMESTAMP(ts) LATEST ON ts PARTITION BY sym ORDER BY sym",
                            """
                                    ts\tsym\tid\tval
                                    2024-01-01T01:06:30.000000Z\tsym_0\t3990\t1995.0
                                    2024-01-01T01:06:31.000000Z\tsym_1\t3991\t1995.5
                                    2024-01-01T01:06:32.000000Z\tsym_2\t3992\t1996.0
                                    2024-01-01T01:06:33.000000Z\tsym_3\t3993\t1996.5
                                    2024-01-01T01:06:34.000000Z\tsym_4\t3994\t1997.0
                                    2024-01-01T01:06:35.000000Z\tsym_5\t3995\t1997.5
                                    2024-01-01T01:06:36.000000Z\tsym_6\t3996\t1998.0
                                    2024-01-01T01:06:37.000000Z\tsym_7\t3997\t1998.5
                                    2024-01-01T01:06:38.000000Z\tsym_8\t3998\t1999.0
                                    2024-01-01T01:06:39.000000Z\tsym_9\t3999\t1999.5
                                    """
                    },
                    // ASOF JOIN between native table and read_csv()
                    {
                            "SELECT p.k, e.id, e.sym FROM probes p ASOF JOIN ((SELECT ts, id, sym FROM " + src + " ORDER BY ts) TIMESTAMP(ts)) e ORDER BY p.k",
                            """
                                    k\tid\tsym
                                    1\t10\tsym_0
                                    2\t300\tsym_0
                                    3\t1800\tsym_0
                                    """
                    },
                    // M3: Selective HASH JOIN on INT key (runtime filter targets read_csv leaf)
                    {
                            "SELECT f.label, e.id, e.val FROM " + src + " e JOIN filter_ids f ON e.id = f.id ORDER BY e.id",
                            """
                                    label\tid\tval
                                    ten\t10\t5.0
                                    five_hundred\t500\t250.0
                                    two_five\t2500\t1250.0
                                    """
                    },
                    // M3: Selective HASH JOIN on VARCHAR key (runtime filter targets read_csv leaf where isParquetLeaf == false)
                    {
                            "SELECT f.sym, count() c, sum(f.weight) sw FROM " + src + " e JOIN filter_syms f ON e.sym = f.sym GROUP BY f.sym ORDER BY f.sym",
                            """
                                    sym\tc\tsw
                                    sym_2\t400\t8000
                                    sym_7\t400\t28000
                                    """
                    },
            };

            for (String[] tc : queries) {
                assertAllModesExact(tc[0], tc[1]);
            }

            // EXPLAIN (FORMAT JSON) + repeated prepared execution with changing bind variables across LEGACY & BATCH.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final StringSink jsonOut = new StringSink();
                printSql("EXPLAIN (FORMAT JSON) SELECT id, sym FROM " + src + " WHERE id = 42", jsonOut);
                TestUtils.assertContains(jsonOut, "\"read_csv\"");

                final String prepSql = "SELECT count() c, sum(id) s FROM " + src + " WHERE id >= $1 AND id < $2";
                for (QueryEngine engMode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(engMode);
                    for (String readMode : engMode == QueryEngine.LEGACY ? new String[]{"mmap"} : ALL_MODES) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                        try (RecordCursorFactory factory = select(prepSql)) {
                            for (int pass = 0; pass < 3; pass++) {
                                final int lo = pass * 500;
                                final int hi = lo + 250;
                                sqlExecutionContext.getBindVariableService().clear();
                                sqlExecutionContext.getBindVariableService().setInt(0, lo);
                                sqlExecutionContext.getBindVariableService().setInt(1, hi);
                                final StringSink actual = new StringSink();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                }
                                final long expectedSum = 250L * (lo + hi - 1) / 2L;
                                TestUtils.assertEquals(
                                        engMode + "/" + readMode + " pass " + pass,
                                        "c\ts\n250\t" + expectedSum + "\n",
                                        actual
                                );
                            }
                        } finally {
                            sqlExecutionContext.getBindVariableService().clear();
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testParallelCountAndQuotedWaveAndFullPrecisionDoubles() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder sb = new StringBuilder(1_600_000);
            sb.append("id,note,val\n");
            final String[] specialDoubles = {
                    "1.2345678901234567",
                    "-9.876543210987654",
                    "0.0000000000000000000000012345678901234567",
                    "3.141592653589793",
                    "1.7976931348623157e+308",
                    "2.2250738585072014e-308",
                    "5e-324",
                    "-0.0",
                    "0.0e-400",
                    "100000000000000000000.0"
            };
            final int totalRows = 16_000;
            for (int i = 0; i < totalRows; i++) {
                final String d = specialDoubles[i % specialDoubles.length];
                if (i % 97 == 0) {
                    // Multiline quoted field spanning across 256 KiB chunk boundaries.
                    sb.append(i).append(",\"lineA_").append(i).append("\nlineB_\"\"quoted\"\"_").append(i)
                            .append(" padding_0123456789abcdef0123456789abcdef\",").append(d).append('\n');
                } else {
                    sb.append(i).append(",\"plain_row_").append(i)
                            .append("_padding_0123456789abcdef0123456789abcdef\",").append(d).append('\n');
                }
            }
            writeCsv("p1_46_47_48.csv", sb.toString());
            writeCsv("p1_48_overflow.csv", "val\n1e500\n");
            writeCsv("p1_48_underflow.csv", "val\n1e-400\n");

            final String countSql = "SELECT count(*) FROM read_csv('p1_46_47_48.csv')";
            final String aggSql = "SELECT count(*), sum(id), min(val), max(val), count(val) FROM read_csv('p1_46_47_48.csv')";
            final String edgeSql = "SELECT id, val FROM read_csv('p1_46_47_48.csv') WHERE id < 10 ORDER BY id";

            // P1-46: EXPLAIN count(*) over read_csv must run in parallel, not serial "counts the rows the scan reports".
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + countSql, plan);
                Assert.assertFalse("read_csv count(*) must not force serial scan-size count: " + plan,
                        plan.toString().contains("counts the rows the scan reports"));
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            // P1-47 & P1-48: exact independently derived results across LEGACY and BATCH (mmap / io / direct_io), including multi-driver wave scan.
            double minVal = Double.POSITIVE_INFINITY;
            double maxVal = Double.NEGATIVE_INFINITY;
            final StringSink expectedEdge = new StringSink();
            expectedEdge.put("id\tval\n");
            for (int i = 0; i < specialDoubles.length; i++) {
                final double v = Double.parseDouble(specialDoubles[i]);
                if (v < minVal) {
                    minVal = v;
                }
                if (v > maxVal) {
                    maxVal = v;
                }
                expectedEdge.put(i).put('\t').put(v).put('\n');
            }
            final String expectedCount = "count\n" + totalRows + "\n";
            final long expectedIdSum = (long) totalRows * (totalRows - 1) / 2L;
            final StringSink expectedAggSink = new StringSink();
            expectedAggSink.put("count\tsum\tmin\tmax\tcount1\n")
                    .put(totalRows).put('\t').put(expectedIdSum).put('\t')
                    .put(minVal).put('\t').put(maxVal).put('\t').put(totalRows).put('\n');
            final String expectedAgg = expectedAggSink.toString();

            assertAllModesExact(countSql, expectedCount);
            assertAllModesExact(aggSql, expectedAgg);
            assertAllModesExact(edgeSql, expectedEdge.toString());

            // Multi-driver 4-worker pool exercises parallel mapped boundary wave scanning (readers.size() == 4),
            // including full scan, cursor.toTop(), and early-stop LIMIT on quoted multiline chunks.
            TestUtils.execute(
                    new TestWorkerPool("p1-47-csv-wave", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (poolEngine, poolCompiler, poolCtx) -> {
                        final QueryEngine pPrev = poolCtx.getQueryEngine();
                        poolCtx.setQueryEngine(QueryEngine.BATCH);
                        try {
                            try (RecordCursorFactory f = poolCompiler.compile(aggSql, poolCtx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(poolCtx)) {
                                final StringSink out1 = new StringSink();
                                CursorPrinter.println(c, f.getMetadata(), out1);
                                TestUtils.assertEquals("parallel wave agg pass 1", expectedAgg, out1);
                                c.toTop();
                                final StringSink out2 = new StringSink();
                                CursorPrinter.println(c, f.getMetadata(), out2);
                                TestUtils.assertEquals("parallel wave agg toTop", expectedAgg, out2);
                            }
                            try (RecordCursorFactory f = poolCompiler.compile(countSql, poolCtx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(poolCtx)) {
                                final StringSink out = new StringSink();
                                CursorPrinter.println(c, f.getMetadata(), out);
                                TestUtils.assertEquals("parallel wave count(*)", expectedCount, out);
                            }
                            try (RecordCursorFactory f = poolCompiler.compile("SELECT id FROM read_csv('p1_46_47_48.csv') LIMIT 5", poolCtx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(poolCtx)) {
                                int seen = 0;
                                while (c.hasNext()) {
                                    seen++;
                                }
                                Assert.assertEquals(5, seen);
                            }
                        } finally {
                            poolCtx.setQueryEngine(pPrev);
                        }
                    },
                    configuration,
                    LOG
            );

            // Overflow / underflow rejection parity for P1-48.
            assertExecutionFailsAllModes("SELECT * FROM read_csv('p1_48_overflow.csv', ',', true, 'val DOUBLE')", "failed to parse CSV field as DOUBLE");
            assertExecutionFailsAllModes("SELECT * FROM read_csv('p1_48_underflow.csv', ',', true, 'val DOUBLE')", "failed to parse CSV field as DOUBLE");
        });
    }

    @Test
    public void testReadCsvNeverCallsMmapAcrossAllEnginesAndModes() throws Exception {
        assertMemoryLeak(() -> {
            final String smallFile = "p0_16_small_no_mmap.csv";
            final StringBuilder small = new StringBuilder("id,label,val\n");
            long expectedSmallSum = 0;
            for (int i = 1; i <= 300; i++) {
                small.append(i).append(",\"item_").append(i).append(",x\",").append(i * 2).append('\n');
                expectedSmallSum += i;
            }
            writeCsv(smallFile, small.toString());

            // > 4 MiB file exercising multi-window streaming with multiline quotes, bare CR in quotes, and 4-byte UTF-8.
            final String largeFile = "p0_16_large_no_mmap.csv";
            final int largeRows = 52_000;
            final StringBuilder large = new StringBuilder(5_600_000);
            large.append("id,note,val\n");
            long expectedLargeSum = 0;
            for (int i = 0; i < largeRows; i++) {
                if (i % 500 == 0) {
                    large.append(i).append(",\"multi_line_").append(i)
                            .append("\nsecond_\"\"quoted\"\"_p\r_\uD83D\uDE80_payload_0123456789abcdef0123456789abcdef0123456789\",").append(i).append("\r\n");
                } else {
                    large.append(i).append(",\"row_payload_").append(i)
                            .append("_0123456789abcdef0123456789abcdef0123456789abcdef0123456789\",").append(i).append('\n');
                }
                expectedLargeSum += i;
            }
            writeCsv(largeFile, large.toString());
            Assert.assertTrue("large CSV must exceed 4 MiB sliding window",
                    Files.size(java.nio.file.Path.of(root, largeFile)) > (4L << 20));

            final AtomicBoolean isReadCsvActive = new AtomicBoolean();
            final FilesFacade forbidMmapFf = new TestFilesFacadeImpl() {
                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    if (isReadCsvActive.get()) {
                        throw new AssertionError("read_csv must never call mmap [fd=" + fd + ", len=" + len + "]");
                    }
                    return super.mmap(fd, len, offset, flags, memoryTag);
                }

                @Override
                public long mmapNoCache(long fd, long len, long offset, int flags, int memoryTag) {
                    if (isReadCsvActive.get()) {
                        throw new AssertionError("read_csv must never call mmapNoCache [fd=" + fd + ", len=" + len + "]");
                    }
                    return super.mmapNoCache(fd, len, offset, flags, memoryTag);
                }
            };

            final String expectedSmall = "c\ts\n300\t" + expectedSmallSum + "\n";
            final String expectedLarge = "c\ts\n" + largeRows + "\t" + expectedLargeSum + "\n";

            for (String mode : ALL_MODES) {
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
                        return forbidMmapFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return root;
                    }
                };
                isReadCsvActive.set(false);
                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 4)
                ) {
                    isReadCsvActive.set(true);
                    final QueryEngine[] engines = "mmap".equals(mode)
                            ? new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}
                            : new QueryEngine[]{QueryEngine.BATCH};
                    for (QueryEngine qe : engines) {
                        ctx.setQueryEngine(qe);
                        // Small file: auto-sniff, pass 1 + toTop()
                        assertNoMmapQuery(compiler, ctx, "SELECT count(*) c, sum(id) s FROM read_csv('" + smallFile + "')", expectedSmall, qe + "/" + mode + "/small");
                        // Large >4 MiB file: auto-sniff, explicit schema, WHERE, LIMIT, pass 1 + toTop()
                        assertNoMmapQuery(compiler, ctx, "SELECT count(*) c, sum(id) s FROM read_csv('" + largeFile + "')", expectedLarge, qe + "/" + mode + "/large");
                        assertNoMmapQuery(compiler, ctx, "SELECT count(*) c, sum(id) s FROM read_csv('" + largeFile + "', ',', true, 'id LONG, note VARCHAR, val LONG')", expectedLarge, qe + "/" + mode + "/large-explicit");
                        assertNoMmapQuery(compiler, ctx, "SELECT count(*) c FROM read_csv('" + largeFile + "') WHERE id >= 50000", "c\n2000\n", qe + "/" + mode + "/where");
                        assertNoMmapQuery(compiler, ctx, "SELECT id FROM read_csv('" + largeFile + "') LIMIT 3", "id\n0\n1\n2\n", qe + "/" + mode + "/limit");
                    }
                } finally {
                    isReadCsvActive.set(false);
                }
            }
        });
    }

    @Test
    public void testMalformedMidFieldQuoteRejectedAndColumnDedupClean() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Exact P0-14 small reproducer: stray mid-field quotes must error, never drop rows.
            writeCsv("p0_14_small.csv", "id,size\n1,\"a, b\"\n2,5\" pipe\n3,6\" pipe\n4,z\n");
            assertExecutionFailsAllModes("SELECT * FROM read_csv('p0_14_small.csv')", "malformed quoted field");

            // 2. Exact P0-14 large reproducer: stray quotes past 256-row sample must error, never drop rows.
            final StringBuilder lost = new StringBuilder(200_000);
            lost.append("id,size\n");
            lost.append("0,\"quoted, seed\"\n");
            for (int i = 1; i < 10_000; i++) {
                if (i == 300) {
                    lost.append(i).append(",5\" pipe\n");
                } else if (i == 9_990) {
                    lost.append(i).append(",6\" pipe\n");
                } else {
                    lost.append(i).append(",ok_").append(i).append('\n');
                }
            }
            writeCsv("p0_14_lost.csv", lost.toString());
            assertExecutionFailsAllModes("SELECT count(*) FROM read_csv('p0_14_lost.csv')", "malformed quoted field");

            // LIMIT before a malformed quote in a later batch (past BATCH_ROW_COUNT) must succeed cleanly.
            final StringBuilder lateBad = new StringBuilder(120_000);
            lateBad.append("id,size\n");
            lateBad.append("0,\"quoted, seed\"\n");
            for (int i = 1; i < 6_000; i++) {
                if (i == 5_000) {
                    lateBad.append(i).append(",5\" pipe\n");
                } else {
                    lateBad.append(i).append(",ok_").append(i).append('\n');
                }
            }
            writeCsv("p0_14_late_bad.csv", lateBad.toString());
            assertExecutionFailsAllModes("SELECT count(*) FROM read_csv('p0_14_late_bad.csv')", "malformed quoted field");
            assertAllModesExact(
                    "SELECT id, size FROM read_csv('p0_14_late_bad.csv') LIMIT 3",
                    "id\tsize\n0\tquoted, seed\n1\tok_1\n2\tok_2\n"
            );

            // 3. Cross-chunk (>4 MiB) stray mid-field quote opens non-RFC quote near chunk boundary without closing.
            final StringBuilder crossChunk = new StringBuilder(6_000_000);
            crossChunk.append("id,note\n");
            crossChunk.append("0,\"seed, quoted\"\n");
            for (int i = 1; i <= 60_000; i++) {
                if (i == 51_000) {
                    crossChunk.append(i).append(",5\" stray_cross_chunk_payload_0123456789abcdef0123456789abcdef0123456789abcdef\n");
                } else {
                    crossChunk.append(i).append(",plain_payload_").append(i)
                            .append("_0123456789abcdef0123456789abcdef0123456789abcdef0123456789\n");
                }
            }
            writeCsv("p0_14_cross_chunk.csv", crossChunk.toString());
            Assert.assertTrue(Files.size(java.nio.file.Path.of(root, "p0_14_cross_chunk.csv")) > (4L << 20));
            assertExecutionFailsAllModes("SELECT count(*) FROM read_csv('p0_14_cross_chunk.csv')", "malformed quoted field");

            // 4. Column sanitization + deduplication without Rust double-suffixing (`a_b`, `a_b_1`, `a_b_2`).
            writeCsv("dedup_cols.csv", "a.b,a_b,a.b\n1,2,3\n");
            assertAllModesExact(
                    "SELECT * FROM read_csv('dedup_cols.csv')",
                    "a_b\ta_b_1\ta_b_2\n1\t2\t3\n"
            );
        });
    }

    @Test
    public void testLateQuotedFieldsPastSniffWindowAndMixedQuoteFiles() throws Exception {
        assertMemoryLeak(() -> {
            // 1. TSV with >256 KiB of plain rows followed by multiline and escaped quoted fields:
            //    must reject cleanly instead of splitting the multiline field into extra rows.
            final StringBuilder tsvPad = new StringBuilder(360 * 1024);
            for (int i = 0; i < 20_000; i++) {
                tsvPad.append(i).append("\tplain_value_").append(i).append('\n');
            }
            writeCsv("late_multi.tsv", tsvPad + "20000\t\"a\n20001\tb\"\n20002\t\"He said \"\"hi\"\"\"\n");
            assertExecutionFailsAllModes(
                    "SELECT count(*) FROM read_csv('late_multi.tsv', '\\t', false)",
                    "unexpected quoted field"
            );

            // 2. TSV with >256 KiB of plain rows followed by a quoted field with an embedded tab.
            writeCsv("late_delim.tsv", tsvPad + "20000\t\"a\tb\"\n");
            assertExecutionFailsAllModes(
                    "SELECT count(*) FROM read_csv('late_delim.tsv', '\\t', false)",
                    "unexpected quoted field"
            );

            // 3. Comma CSV with >256 KiB of plain rows followed by multiline and escaped quoted fields:
            //    non-TSV defaults to quoted mode and parses all 20,002 rows accurately.
            final StringBuilder csvPad = new StringBuilder(360 * 1024);
            for (int i = 0; i < 20_000; i++) {
                csvPad.append(i).append(",plain_value_").append(i).append('\n');
            }
            writeCsv("late_multi.csv", csvPad + "20000,\"a\n20001,b\"\n20002,\"He said \"\"hi\"\"\"\n");
            assertAllModesExact(
                    "SELECT count(*) c FROM read_csv('late_multi.csv', ',', false)",
                    "c\n20002\n"
            );

            // 4. Comma CSV with an early stray quote (5" pipe) in the first 256 KiB and quoted fields past 256 KiB:
            //    must reject cleanly instead of splitting the late quoted record.
            final StringBuilder strayCsvPad = new StringBuilder(360 * 1024);
            strayCsvPad.append("0,5\" pipe\n");
            for (int i = 1; i < 20_000; i++) {
                strayCsvPad.append(i).append(",plain_value_").append(i).append('\n');
            }
            writeCsv("stray_late.csv", strayCsvPad + "20000,\"a\n20001,b\"\n20002,\"He said \"\"hi\"\"\"\n");
            assertExecutionFailsAllModes(
                    "SELECT count(*) FROM read_csv('stray_late.csv', ',', false)",
                    "unexpected quoted field"
            );

            // 5. TSV mixing an early stray quote and an in-sample structural multiline quoted field:
            //    sniffer must not drop quote mode and split the multiline row into extra rows.
            final StringBuilder tsvMixed = new StringBuilder();
            tsvMixed.append("0\t5\" pipe\n");
            for (int i = 1; i < 300; i++) {
                tsvMixed.append(i).append("\tplain_value_").append(i).append('\n');
            }
            tsvMixed.append("300\t\"a\n301\tb\"\n302\t\"He said \"\"hi\"\"\"\n");
            writeCsv("tsv_mixed_structural.tsv", tsvMixed.toString());
            assertExecutionFailsAllModes(
                    "SELECT count(*) FROM read_csv('tsv_mixed_structural.tsv', '\\t', false)",
                    "malformed quoted field"
            );

            // 6. TSV with first quoted field past row 256 (within 256 KiB sample) parses accurately.
            final StringBuilder midTsv = new StringBuilder();
            for (int i = 0; i < 300; i++) {
                midTsv.append(i).append("\tplain_value_").append(i).append('\n');
            }
            midTsv.append("300\t\"a\n301\tb\"\n302\t\"He said \"\"hi\"\"\"\n");
            writeCsv("mid_tsv.tsv", midTsv.toString());
            assertAllModesExact(
                    "SELECT count(*) c FROM read_csv('mid_tsv.tsv', '\\t', false)",
                    "c\n302\n"
            );
        });
    }

    @Test
    public void testLargeMultiWindowStreamingParallelOomAndCancellation() throws Exception {
        assertMemoryLeak(() -> {
            // > 5 MiB CSV with multiline quoted fields crossing the 4 MiB boundary, quoted bare CR,
            // escaped quotes, and 4-byte UTF-8.
            final String file = "p0_16_multi_window.csv";
            final int totalRows = 65_000;
            final StringBuilder sb = new StringBuilder(6_000_000);
            sb.append("id,note,v\n");
            long expectedSum = 0;
            for (int i = 0; i < totalRows; i++) {
                if (i == 0 || i % 401 == 0) {
                    sb.append(i).append(",\"line1_").append(i)
                            .append("\nline2_\"\"esc\"\"_p\r_\uD83D\uDE80_padding_0123456789abcdef0123456789abcdef0123456789\",").append(i * 3L).append('\n');
                } else {
                    sb.append(i).append(",\"body_").append(i)
                            .append("_padding_0123456789abcdef0123456789abcdef0123456789abcdef\",").append(i * 3L).append('\n');
                }
                expectedSum += i * 3L;
            }
            writeCsv(file, sb.toString());
            Assert.assertTrue("file must span multiple 4 MiB windows",
                    Files.size(java.nio.file.Path.of(root, file)) > (4L << 20));

            final String aggSql = "SELECT count(*) c, sum(v) s FROM read_csv('" + file + "')";
            final String expectedAgg = "c\ts\n" + totalRows + "\t" + expectedSum + "\n";

            // Parity across LEGACY and BATCH (mmap, io, direct_io) including cursor.toTop() two-pass replay.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final String[] modes = qe == QueryEngine.LEGACY ? new String[]{"mmap"} : ALL_MODES;
                    sqlExecutionContext.setQueryEngine(qe);
                    for (String mode : modes) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        try (RecordCursorFactory factory = select(aggSql);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final StringSink pass1 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                            TestUtils.assertEquals(qe + "/" + mode + " pass1", expectedAgg, pass1);
                            cursor.toTop();
                            final StringSink pass2 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                            TestUtils.assertEquals(qe + "/" + mode + " toTop", expectedAgg, pass2);
                        }
                    }
                }

                // Multi-driver 4-worker parallel CsvMorselScan over >4 MiB file (full scan + toTop + LIMIT).
                TestUtils.execute(
                        new TestWorkerPool("p0-16-csv-stream", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                        (poolEngine, poolCompiler, poolCtx) -> {
                            final QueryEngine pPrev = poolCtx.getQueryEngine();
                            poolCtx.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory f = poolCompiler.compile(aggSql, poolCtx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(poolCtx)) {
                                final StringSink out1 = new StringSink();
                                CursorPrinter.println(c, f.getMetadata(), out1);
                                TestUtils.assertEquals("4-worker pass1", expectedAgg, out1);
                                c.toTop();
                                final StringSink out2 = new StringSink();
                                CursorPrinter.println(c, f.getMetadata(), out2);
                                TestUtils.assertEquals("4-worker toTop", expectedAgg, out2);
                            } finally {
                                poolCtx.setQueryEngine(pPrev);
                            }
                        },
                        configuration,
                        LOG
                );

                // Tight MemoryTracker OOM in LEGACY and BATCH (mmap, io, direct_io) -> zero leaks.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
                try {
                    assertExecutionFailsAllModes(aggSql, "memory limit");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Mid-stream cancellation via TripAtCheckCircuitBreaker in LEGACY and BATCH -> zero leaks.
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final TripAtCheckCircuitBreaker breaker = new TripAtCheckCircuitBreaker(sqlExecutionContext.getCircuitBreaker(), 2);
                    try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1)) {
                        cancelCtx.with(breaker);
                        cancelCtx.setQueryEngine(qe);
                        try (RecordCursorFactory factory = select(aggSql);
                             RecordCursor cursor = factory.getCursor(cancelCtx)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord();
                            }
                            Assert.fail("expected cancellation in " + qe);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected cancelled error in " + qe + ": " + e.getFlyweightMessage(),
                                    e.isInterruption());
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testConcurrentTruncationOverwriteAndAtomicRenameSafety() throws Exception {
        final AtomicBoolean isTruncateNextChunk = new AtomicBoolean();
        final java.nio.file.Path truncPath = java.nio.file.Path.of(root, "p0_16_trunc.csv");
        final TestFilesFacadeImpl truncFf = new TestFilesFacadeImpl() {
            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (offset > 0 && isTruncateNextChunk.compareAndSet(true, false)) {
                    try (FileChannel ch = FileChannel.open(truncPath, StandardOpenOption.WRITE)) {
                        ch.truncate(1024);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
                return super.read(fd, buf, len, offset);
            }
        };

        // 1. Mid-scan truncation of a >4 MiB file must cleanly throw CairoException without SIGBUS or leaks.
        assertMemoryLeak(truncFf, () -> {
            final StringBuilder large = new StringBuilder(6_000_000);
            large.append("id,note\n");
            for (int i = 0; i < 65_000; i++) {
                large.append(i).append(",\"payload_row_").append(i)
                        .append("_0123456789abcdef0123456789abcdef0123456789abcdef0123456789\"\n");
            }
            final String largeContent = large.toString();
            writeCsv("p0_16_healthy.csv", "id,v\n1,10\n2,20\n");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final String[] modes = qe == QueryEngine.LEGACY ? new String[]{"mmap"} : ALL_MODES;
                    sqlExecutionContext.setQueryEngine(qe);
                    for (String mode : modes) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        writeCsv("p0_16_trunc.csv", largeContent);
                        Assert.assertTrue(Files.size(truncPath) > (4L << 20));
                        try (RecordCursorFactory factory = select("SELECT count(*) FROM read_csv('p0_16_trunc.csv')")) {
                            isTruncateNextChunk.set(true);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord();
                                }
                                Assert.fail("expected truncation error in " + qe + "/" + mode);
                            } catch (CairoException e) {
                                TestUtils.assertContains(qe + "/" + mode + ": " + e.getFlyweightMessage(),
                                        e.getFlyweightMessage(), "CSV file changed while it was read");
                            } finally {
                                isTruncateNextChunk.set(false);
                            }
                        }
                        // Engine must remain healthy after concurrent truncation error.
                        final StringSink ok = new StringSink();
                        printSql("SELECT sum(v) s FROM read_csv('p0_16_healthy.csv')", ok);
                        TestUtils.assertEquals("post-truncation health " + qe + "/" + mode, "s\n30\n", ok);
                    }
                }
            } finally {
                isTruncateNextChunk.set(false);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });

        // 2. Small-file in-place overwrite between first row and EOF, and Unix atomic rename safety.
        assertMemoryLeak(() -> {
            final StringBuilder small = new StringBuilder(80_000);
            small.append("id,v\n");
            for (int i = 0; i < 3_000; i++) {
                small.append(i).append(',').append(i * 10).append('\n');
            }
            final String smallContent = small.toString();

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final String[] modes = qe == QueryEngine.LEGACY ? new String[]{"mmap"} : ALL_MODES;
                    sqlExecutionContext.setQueryEngine(qe);
                    for (String mode : modes) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        writeCsv("p0_16_overwrite.csv", smallContent);
                        try (RecordCursorFactory factory = select("SELECT id, v FROM read_csv('p0_16_overwrite.csv')");
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            // Overwrite in place (truncating & changing size/mtime).
                            writeCsv("p0_16_overwrite.csv", "id,v\n99,990\n");
                            try {
                                while (cursor.hasNext()) {
                                    cursor.getRecord();
                                }
                                Assert.fail("expected in-place overwrite error in " + qe + "/" + mode);
                            } catch (CairoException e) {
                                TestUtils.assertContains(qe + "/" + mode + ": " + e.getFlyweightMessage(),
                                        e.getFlyweightMessage(), "CSV file changed while it was read");
                            }
                        }
                    }
                }

                // Atomic mv replacement on Unix: already-open descriptor must finish reading its
                // original unlinked inode cleanly, while a subsequent query sees the new file.
                if (!Os.isWindows()) {
                    final int origRows = 65_000;
                    final StringBuilder orig = new StringBuilder(6_000_000);
                    orig.append("id,note\n");
                    for (int i = 0; i < origRows; i++) {
                        orig.append(i).append(",\"orig_payload_").append(i)
                                .append("_0123456789abcdef0123456789abcdef0123456789abcdef0123456789\"\n");
                    }
                    final String origContent = orig.toString();
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        final String[] modes = qe == QueryEngine.LEGACY ? new String[]{"mmap"} : ALL_MODES;
                        sqlExecutionContext.setQueryEngine(qe);
                        for (String mode : modes) {
                            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                            writeCsv("p0_16_atomic.csv", origContent);
                            writeCsv("p0_16_atomic.csv.tmp", "id,note\n1,new_row\n2,new_row_2\n");
                            try (RecordCursorFactory factory = select("SELECT id, note FROM read_csv('p0_16_atomic.csv')");
                                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                int seen = 0;
                                Assert.assertTrue(cursor.hasNext());
                                seen++;
                                Files.move(
                                        java.nio.file.Path.of(root, "p0_16_atomic.csv.tmp"),
                                        java.nio.file.Path.of(root, "p0_16_atomic.csv"),
                                        StandardCopyOption.REPLACE_EXISTING,
                                        StandardCopyOption.ATOMIC_MOVE
                                );
                                while (cursor.hasNext()) {
                                    seen++;
                                }
                                Assert.assertEquals("atomic mv must preserve open-fd snapshot in " + qe + "/" + mode,
                                        origRows, seen);
                            }
                            final StringSink afterMv = new StringSink();
                            printSql("SELECT count(*) c FROM read_csv('p0_16_atomic.csv')", afterMv);
                            TestUtils.assertEquals("new query sees replaced file " + qe + "/" + mode, "c\n2\n", afterMv);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testCrossChunkHeaderValidationQuotedHeaderOnlyAndBomToTop() throws Exception {
        assertMemoryLeak(() -> {
            final int legacyWindow = 4 << 20;
            final int batchSmallChunk = 256 << 10;

            // 1. >4 MiB quoted header-only CSV ending in `\n` must succeed with 0 rows (pass 1 + toTop).
            {
                final String file = "l3_quoted_header_only_gt4m.csv";
                final byte[] data = new byte[legacyWindow + 64];
                data[0] = '"';
                data[1] = 'a';
                data[2] = '"';
                data[3] = ',';
                data[4] = '"';
                java.util.Arrays.fill(data, 5, data.length - 2, (byte) 'h');
                data[data.length - 2] = '"';
                data[data.length - 1] = '\n';
                Files.write(java.nio.file.Path.of(root, file), data);
                final String sql = "SELECT count(*) c FROM read_csv('" + file + "', ',', true, 'a INT, b VARCHAR')";
                assertAllModesWithToTop(sql, "c\n0\n");
            }

            // 2. Cross-chunk header boundary validation at BOTH 256 KiB (CsvMorselScan chunk 0/1)
            // and 4 MiB (ReadCsvRecordCursor window 0/1):
            //   (a) mid-field opening `"` at chunk 1 byte 0 -> rejected
            //   (b) trailing junk after closing `"` at end of chunk 0 -> rejected
            //   (c) `"\r` at end of chunk 0 + non-LF junk at chunk 1 byte 0 -> rejected
            //   (d) valid `"\r\n` split across exact chunk 0/1 boundary -> succeeds with exact rows
            final int[] boundaries = {batchSmallChunk, legacyWindow};
            for (int bIdx = 0; bIdx < boundaries.length; bIdx++) {
                final int boundary = boundaries[bIdx];
                final String tag = "b" + bIdx;

                // (a) Mid-field opening `"` at chunk 1 byte 0: `a,bbb...b` | `"c\n1,ok\n`
                final byte[] midSuffix = "\"c\n1,ok\n".getBytes(StandardCharsets.UTF_8);
                final byte[] midFile = new byte[boundary + midSuffix.length];
                midFile[0] = 'a';
                midFile[1] = ',';
                java.util.Arrays.fill(midFile, 2, boundary, (byte) 'b');
                System.arraycopy(midSuffix, 0, midFile, boundary, midSuffix.length);
                Files.write(java.nio.file.Path.of(root, "l3_hdr_mid_" + tag + ".csv"), midFile);
                assertExecutionFailsAllModes(
                        "SELECT * FROM read_csv('l3_hdr_mid_" + tag + ".csv', ',', true, 'a INT, b VARCHAR')",
                        "unterminated quoted field in CSV header"
                );

                // (b) Trailing junk after closing `"` at exact end of chunk 0: `"a","bbb...b"` | `junk\n1,ok\n`
                final byte[] junkSuffix = "junk\n1,ok\n".getBytes(StandardCharsets.UTF_8);
                final byte[] closeJunkFile = new byte[boundary + junkSuffix.length];
                closeJunkFile[0] = '"';
                closeJunkFile[1] = 'a';
                closeJunkFile[2] = '"';
                closeJunkFile[3] = ',';
                closeJunkFile[4] = '"';
                java.util.Arrays.fill(closeJunkFile, 5, boundary - 1, (byte) 'b');
                closeJunkFile[boundary - 1] = '"';
                System.arraycopy(junkSuffix, 0, closeJunkFile, boundary, junkSuffix.length);
                Files.write(java.nio.file.Path.of(root, "l3_hdr_close_junk_" + tag + ".csv"), closeJunkFile);
                assertExecutionFailsAllModes(
                        "SELECT * FROM read_csv('l3_hdr_close_junk_" + tag + ".csv', ',', true, 'a INT, b VARCHAR')",
                        "unterminated quoted field in CSV header"
                );

                // (c) `"\r` at exact end of chunk 0 + junk at chunk 1 byte 0: `"a","bbb...b"\r` | `junk\n1,ok\n`
                final byte[] crJunkFile = new byte[boundary + junkSuffix.length];
                crJunkFile[0] = '"';
                crJunkFile[1] = 'a';
                crJunkFile[2] = '"';
                crJunkFile[3] = ',';
                crJunkFile[4] = '"';
                java.util.Arrays.fill(crJunkFile, 5, boundary - 2, (byte) 'b');
                crJunkFile[boundary - 2] = '"';
                crJunkFile[boundary - 1] = '\r';
                System.arraycopy(junkSuffix, 0, crJunkFile, boundary, junkSuffix.length);
                Files.write(java.nio.file.Path.of(root, "l3_hdr_cr_junk_" + tag + ".csv"), crJunkFile);
                assertExecutionFailsAllModes(
                        "SELECT * FROM read_csv('l3_hdr_cr_junk_" + tag + ".csv', ',', true, 'a INT, b VARCHAR')",
                        "unterminated quoted field in CSV header"
                );

                // (d) Valid `"\r\n` split across exact chunk 0/1 boundary: `"a","bbb...b"\r` | `\n1,ok\n2,done\n`
                final byte[] validCrSuffix = "\n1,ok\n2,done\n".getBytes(StandardCharsets.UTF_8);
                final byte[] validCrFile = new byte[boundary + validCrSuffix.length];
                validCrFile[0] = '"';
                validCrFile[1] = 'a';
                validCrFile[2] = '"';
                validCrFile[3] = ',';
                validCrFile[4] = '"';
                java.util.Arrays.fill(validCrFile, 5, boundary - 2, (byte) 'b');
                validCrFile[boundary - 2] = '"';
                validCrFile[boundary - 1] = '\r';
                System.arraycopy(validCrSuffix, 0, validCrFile, boundary, validCrSuffix.length);
                Files.write(java.nio.file.Path.of(root, "l3_hdr_cr_ok_" + tag + ".csv"), validCrFile);
                assertAllModesWithToTop(
                        "SELECT * FROM read_csv('l3_hdr_cr_ok_" + tag + ".csv', ',', true, 'a INT, b VARCHAR')",
                        "a\tb\n1\tok\n2\tdone\n"
                );
            }

            // 3. >4 MiB UTF-8 BOM CSV (with header and headerless) + cursor.toTop() across LEGACY and BATCH.
            final int bomRows = 65_000;
            final StringBuilder bomBody = new StringBuilder(6_000_000);
            long expectedBomSum = 0;
            for (int i = 0; i < bomRows; i++) {
                bomBody.append(i).append(",\"bom_payload_").append(i)
                        .append("_0123456789abcdef0123456789abcdef0123456789abcdef0123456789\"\n");
                expectedBomSum += i;
            }
            final byte[] utf8Bom = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};
            final byte[] bodyBytes = bomBody.toString().getBytes(StandardCharsets.UTF_8);
            final byte[] hdrBytes = "id,note\n".getBytes(StandardCharsets.UTF_8);

            final ByteArrayOutputStream bomWithHdr = new ByteArrayOutputStream(3 + hdrBytes.length + bodyBytes.length);
            bomWithHdr.write(utf8Bom);
            bomWithHdr.write(hdrBytes);
            bomWithHdr.write(bodyBytes);
            Files.write(java.nio.file.Path.of(root, "l3_bom_hdr_gt4m.csv"), bomWithHdr.toByteArray());
            Assert.assertTrue(Files.size(java.nio.file.Path.of(root, "l3_bom_hdr_gt4m.csv")) > legacyWindow);
            assertAllModesWithToTop(
                    "SELECT count(*) c, sum(id) s FROM read_csv('l3_bom_hdr_gt4m.csv')",
                    "c\ts\n" + bomRows + "\t" + expectedBomSum + "\n"
            );

            final ByteArrayOutputStream bomNoHdr = new ByteArrayOutputStream(3 + bodyBytes.length);
            bomNoHdr.write(utf8Bom);
            bomNoHdr.write(bodyBytes);
            Files.write(java.nio.file.Path.of(root, "l3_bom_nohdr_gt4m.csv"), bomNoHdr.toByteArray());
            Assert.assertTrue(Files.size(java.nio.file.Path.of(root, "l3_bom_nohdr_gt4m.csv")) > legacyWindow);
            assertAllModesWithToTop(
                    "SELECT count(*) c, sum(id) s FROM read_csv('l3_bom_nohdr_gt4m.csv', ',', false, 'id LONG, note VARCHAR')",
                    "c\ts\n" + bomRows + "\t" + expectedBomSum + "\n"
            );
        });
    }

    private void assertAllModesWithToTop(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final String[] modes = qe == QueryEngine.LEGACY ? new String[]{"mmap"} : ALL_MODES;
                sqlExecutionContext.setQueryEngine(qe);
                for (String mode : modes) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    try (RecordCursorFactory factory = select(sql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink pass1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                        TestUtils.assertEquals(qe + "/" + mode + " pass1: " + sql, expected, pass1);
                        cursor.toTop();
                        final StringSink pass2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        TestUtils.assertEquals(qe + "/" + mode + " toTop: " + sql, expected, pass2);
                    }
                }
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static void assertNoMmapQuery(
            SqlCompiler compiler,
            SqlExecutionContextImpl ctx,
            String sql,
            String expected,
            String label
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(ctx)) {
            final StringSink out1 = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), out1);
            TestUtils.assertEquals(label + " pass1", expected, out1);
            cursor.toTop();
            final StringSink out2 = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), out2);
            TestUtils.assertEquals(label + " toTop", expected, out2);
        }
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
