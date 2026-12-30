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

package io.questdb.test.cutlass.http.line;

import io.questdb.Bootstrap;
import io.questdb.DefaultBootstrapConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerMain;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.line.array.DoubleArray;
import io.questdb.client.cutlass.line.array.LongArray;
import io.questdb.client.cutlass.line.http.AbstractLineHttpSender;
import io.questdb.client.cutlass.line.http.LineHttpSenderV2;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Numbers;
import io.questdb.client.std.NumericException;
import io.questdb.client.std.str.DirectUtf8Sink;
import io.questdb.cutlass.line.tcp.LineTcpParser;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatCompiler;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

import java.lang.reflect.Array;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.PropertyKey.DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE;
import static io.questdb.PropertyKey.LINE_HTTP_ENABLED;
import static io.questdb.client.Sender.*;
import static io.questdb.std.datetime.DateLocaleFactory.EN_LOCALE;
import static io.questdb.test.AbstractCairoTest.parseFloorPartialTimestamp;
import static org.junit.Assert.assertEquals;

public class LineHttpSenderTest extends AbstractBootstrapTest {
    // the floor 11:00 that a refresh committed holds the 11:20 row of createLiftableView()'s view
    private static final String LIFTABLE_REFUSAL_MESSAGE = "backfill row falls in or past the managed zone of materialized view [view=v, "
            + "maxRowTs=2024-09-10T11:20:00.000000Z, rowBucket=[2024-09-10T11:00:00.000000Z, 2024-09-10T12:00:00.000000Z), "
            + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
    // the rows of createLiftableView()'s view once a refresh moved its boundary past 11:20, with the 11:20 backfill
    private static final String LIFTED_VIEW_ROWS = """
            sym\tprice\tts
            a\t1.0\t2024-09-10T09:00:00.000000Z
            b\t9.0\t2024-09-10T11:20:00.000000Z
            a\t3.0\t2024-09-10T12:00:00.000000Z
            a\t4.0\t2024-09-10T14:00:00.000000Z
            """;
    // the rows of createViewWithoutLimit()'s view, with the 08:00 backfill that lands once the view's limit applied
    private static final String PENDING_LIMIT_LANDED_VIEW_ROWS = """
            sym\tprice\tts
            b\t7.0\t2024-09-10T08:00:00.000000Z
            a\t1.0\t2024-09-10T09:00:00.000000Z
            a\t2.0\t2024-09-10T12:00:00.000000Z
            """;
    // a view without REFRESH LIMIT that gains one once its WAL applies an ALTER: a retry after the apply can pass
    private static final String PENDING_LIMIT_MESSAGE = "cannot modify materialized view until its REFRESH LIMIT applies [view=v]";
    // base max 12:00 and REFRESH LIMIT 1 HOUR put the view's boundary bucket floor at 11:00
    private static final String MANAGED_ZONE_MESSAGE = "backfill row falls in or past the managed zone of materialized view [view=v, "
            + "maxRowTs=2024-09-10T12:45:00.000000Z, rowBucket=[2024-09-10T12:00:00.000000Z, 2024-09-10T13:00:00.000000Z), "
            + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";

    public static <T> T createDoubleArray(int... shape) {
        int[] indices = new int[shape.length];
        return buildNestedArray(ArrayDataType.DOUBLE, shape, 0, indices);
    }

    public static <T> T createLongArray(int... shape) {
        int[] indices = new int[shape.length];
        return buildNestedArray(ArrayDataType.LONG, shape, 0, indices);
    }

    public void assertSql(CairoEngine engine, CharSequence sql, CharSequence expectedResult) throws SqlException {
        StringSink sink = Misc.getThreadLocalSink();
        engine.print(sql, sink);
        if (!Chars.equals(sink, expectedResult)) {
            Assert.assertEquals(expectedResult, sink);
        }
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testAddressWithNoPort() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            int fragmentation = 300 + rnd.nextInt(100);
            LOG.info().$("=== fragmentation=").$(fragmentation).$();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), String.valueOf(fragmentation),
                    PropertyKey.HTTP_BIND_TO.getEnvVarName(), "0.0.0.0:9000"
            )) {
                int httpPort = serverMain.getHttpServerPort();
                Assert.assertEquals(9000, httpPort); // sanity check

                int totalCount = 100;
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost").build()) {
                    for (int i = 0; i < totalCount; i++) {
                        sender.table("tab")
                                .symbol("tag1", "value" + i % 10)
                                .timestampColumn("tcol4", 10, ChronoUnit.HOURS)
                                .atNow();
                    }
                    sender.flush();
                }
                serverMain.awaitTable("tab");
                serverMain.assertSql("select count() from tab", "count\n" +
                        totalCount + "\n");
            }
        });
    }

    @Test
    public void testIlpHttpBackfillIntoMatViewRespectsRefreshLimitGate() throws Exception {
        // Integration coverage for the ILP-over-HTTP ingestion gate
        // (LineHttpTudCache.getOrCreateTable + engine.isBackfillableMatView):
        // a frozen-zone backfill into a mat view with REFRESH LIMIT set is accepted
        // end-to-end (gate opens, commit-time validator accepts, row applies), while
        // a mat view without REFRESH LIMIT is rejected.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
                serverMain.execute("insert into base_price values('gbpusd', 1.0, '2024-09-10T12:00')");
                serverMain.awaitTxn("base_price", 1);
                serverMain.execute("create materialized view price_1h refresh manual deferred as " +
                        "select sym, last(price) price, ts from base_price sample by 1h");
                serverMain.execute("alter materialized view price_1h set refresh limit 1 hour");
                serverMain.execute("create materialized view price_nolimit refresh manual deferred as " +
                        "select sym, last(price) price, ts from base_price sample by 1h");

                // Wait for SET REFRESH LIMIT to apply so the ingestion gate observes the
                // limit (number-independent ground-truth poll on the gate's own predicate).
                final TableToken viewToken = engine.verifyTableName("price_1h");
                long deadline = System.currentTimeMillis() + 30_000;
                while (!engine.isBackfillableMatView(viewToken) && System.currentTimeMillis() < deadline) {
                    Os.sleep(5);
                }
                Assert.assertTrue("SET REFRESH LIMIT did not apply in time", engine.isBackfillableMatView(viewToken));

                int port = serverMain.getHttpServerPort();

                // Frozen-zone backfill (09:00; base max 12:00, limit 1h -> boundary 11:00)
                // must be ACCEPTED: the ILP HTTP gate opens for the backfillable mat view.
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + port).build()) {
                    sender.table("price_1h")
                            .symbol("sym", "gbpusd")
                            .doubleColumn("price", 9.99)
                            .at(parseFloorPartialTimestamp("2024-09-10T09:00"), ChronoUnit.MICROS);
                    sender.flush();
                }
                // Poll until the backfilled row applies (apply is async on the worker pool).
                deadline = System.currentTimeMillis() + 30_000;
                AssertionError lastError = null;
                while (System.currentTimeMillis() < deadline) {
                    try {
                        serverMain.assertSql(
                                "select sym, price, ts from price_1h",
                                "sym\tprice\tts\n" +
                                        "gbpusd\t9.99\t2024-09-10T09:00:00.000000Z\n"
                        );
                        lastError = null;
                        break;
                    } catch (AssertionError e) {
                        lastError = e;
                        Os.sleep(20);
                    }
                }
                if (lastError != null) {
                    throw lastError;
                }

                // A mat view WITHOUT REFRESH LIMIT is not backfillable: the ILP HTTP gate
                // rejects, surfacing the "cannot modify materialized view" error.
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + port).build()) {
                    sender.table("price_nolimit")
                            .symbol("sym", "gbpusd")
                            .doubleColumn("price", 1.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T09:00"), ChronoUnit.MICROS);
                    sender.flush();
                    Assert.fail("expected ILP rejection for a non-backfillable mat view");
                } catch (LineSenderException e) {
                    TestUtils.assertContains(e.getMessage(), "materialized view");
                }
            }
        });
    }

    @Test
    public void testIlpHttpBackfillBoundaryRows() throws Exception {
        // The bucket-whole rule on the 1h grid: base max 12:00 and REFRESH LIMIT 1 HOUR put the boundary bucket floor
        // at 11:00. A row at 10:59:59.999999 sits in the bucket that ends at 11:00 and lands; a row at 11:00 sits in
        // the bucket that ends at 12:00, and the request is refused with a status the sender retries, since
        // refreshes, base rows and the clock move the boundary on.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                createBackfillableView(serverMain, "TIMESTAMP");
                final int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + port).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 3.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T10:59:59.999999"), ChronoUnit.MICROS);
                    sender.flush();
                }
                assertIlpHttpManagedZoneRefusal(
                        serverMain,
                        "v",
                        "backfill row falls in or past the managed zone of materialized view [view=v, maxRowTs=2024-09-10T11:00:00.000000Z, "
                                + "rowBucket=[2024-09-10T11:00:00.000000Z, 2024-09-10T12:00:00.000000Z), boundaryBucketFloor=2024-09-10T11:00:00.000000Z]",
                        sender -> sender.table("v").symbol("sym", "a").doubleColumn("price", 4.0)
                                .at(parseFloorPartialTimestamp("2024-09-10T11:00"), ChronoUnit.MICROS)
                );
                awaitViewRows(serverMain, """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t3.0\t2024-09-10T10:59:59.999999Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testIlpHttpBackfillBoundaryRowsNanos() throws Exception {
        // As testIlpHttpBackfillBoundaryRows, on a nanosecond base and view: the last nanosecond of the 10:00 bucket
        // lands, the first of the 11:00 bucket is refused.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                createBackfillableView(serverMain, "TIMESTAMP_NS");
                final int port = serverMain.getHttpServerPort();
                final long elevenNanos = NanosTimestampDriver.floor("2024-09-10T11:00");
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + port).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 3.0).at(elevenNanos - 1, ChronoUnit.NANOS);
                    sender.flush();
                }
                assertIlpHttpManagedZoneRefusal(
                        serverMain,
                        "v",
                        "backfill row falls in or past the managed zone of materialized view [view=v, maxRowTs=2024-09-10T11:00:00.000000000Z, "
                                + "rowBucket=[2024-09-10T11:00:00.000000000Z, 2024-09-10T12:00:00.000000000Z), boundaryBucketFloor=2024-09-10T11:00:00.000000000Z]",
                        sender -> sender.table("v").symbol("sym", "a").doubleColumn("price", 4.0).at(elevenNanos, ChronoUnit.NANOS)
                );
                awaitViewRows(serverMain, """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000000Z
                        a\t3.0\t2024-09-10T10:59:59.999999999Z
                        a\t2.0\t2024-09-10T12:00:00.000000000Z
                        """);
            }
        });
    }

    @Test
    public void testIlpHttpBackfillRefusalLiftedByRefreshLandsOnRetry() throws Exception {
        // A managed-zone row is refused until a refresh moves the boundary past it: the request is refused with a
        // status the sender retries, logged at error level, not critical, and nothing of it commits. The sender keeps
        // the rows of the failed flush, and its next flush, after the refresh, lands the row once.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createLiftableView(serverMain);
                final long viewSeqTxn = seqTxn(engine, "v");
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 9.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T11:20"), ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the managed-zone row must be refused");
                    } catch (LineSenderException e) {
                        assertManagedZoneRefusalRetryable(e, "v", LIFTABLE_REFUSAL_MESSAGE);
                    }
                    capture.drain();
                    Assert.assertEquals(1, capture.countLoggedRE(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not commit \\[table=v, "));
                    Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    refreshViewIncremental(serverMain, 3);
                    sender.flush();
                }
                awaitViewRows(serverMain, LIFTED_VIEW_ROWS);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpBackfillRefusalLiftedWhileRetrying() throws Exception {
        // The sender retries a refused managed-zone row until its retry timeout: a refresh that moves the boundary
        // past the row while the sender retries lets a retry land the row once, and the flush returns without an
        // error.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                createLiftableView(serverMain);
                capture.start();
                final AtomicReference<Throwable> flushFailure = new AtomicReference<>();
                final CountDownLatch flushed = new CountDownLatch(1);
                final Thread flushThread = new Thread(() -> {
                    try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
                        sender.table("v").symbol("sym", "b").doubleColumn("price", 9.0)
                                .at(parseFloorPartialTimestamp("2024-09-10T11:20"), ChronoUnit.MICROS);
                        sender.flush();
                    } catch (Throwable th) {
                        flushFailure.set(th);
                    } finally {
                        flushed.countDown();
                    }
                });
                flushThread.start();
                try {
                    // the first attempt is refused
                    capture.waitForRegex(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not commit \\[table=v, ");
                    refreshViewIncremental(serverMain, 3);
                    Assert.assertTrue("the flush did not return in time", flushed.await(30, TimeUnit.SECONDS));
                } finally {
                    flushThread.join();
                }
                if (flushFailure.get() != null) {
                    throw new AssertionError("the flush must land once the refresh moved the boundary", flushFailure.get());
                }
                capture.drain();
                Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
                awaitViewRows(serverMain, LIFTED_VIEW_ROWS);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpBackfillLandsWhenRefreshLimitAppliesWhileRetrying() throws Exception {
        // The sender retries a request that the view refused while its SET REFRESH LIMIT waits in the view's WAL, until
        // its retry timeout: RESUME WAL lets the ALTER apply while the sender retries, a retry lands the row once, and
        // the flush returns without an error.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                createViewWithoutLimit(serverMain);
                serverMain.execute("ALTER MATERIALIZED VIEW v SUSPEND WAL");
                serverMain.execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
                capture.start();
                final AtomicReference<Throwable> flushFailure = new AtomicReference<>();
                final CountDownLatch flushed = new CountDownLatch(1);
                final Thread flushThread = new Thread(() -> {
                    try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
                        sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0)
                                .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                        sender.flush();
                    } catch (Throwable th) {
                        flushFailure.set(th);
                    } finally {
                        flushed.countDown();
                    }
                });
                flushThread.start();
                try {
                    // the first attempt is refused
                    capture.waitForRegex(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not process line data 4 \\[table=v, ");
                    serverMain.execute("ALTER MATERIALIZED VIEW v RESUME WAL");
                    Assert.assertTrue("the flush did not return in time", flushed.await(30, TimeUnit.SECONDS));
                } finally {
                    flushThread.join();
                }
                if (flushFailure.get() != null) {
                    throw new AssertionError("the flush must land once the view's limit applied", flushFailure.get());
                }
                capture.drain();
                Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
                awaitViewRows(serverMain, PENDING_LIMIT_LANDED_VIEW_ROWS);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpBackfillServerTimestampRefused() throws Exception {
        // A view row without a timestamp takes the server's time, which lies past every floor of the frozen zone by at
        // least the REFRESH LIMIT, at every retry: the line is refused as a client error, which the sender does not
        // send again, and the view keeps its rows. The refresh that lifts a client-timestamped row past the boundary
        // leaves the row without a timestamp refused.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createLiftableView(serverMain);
                final long refusedViewSeqTxn = seqTxn(engine, "v");
                assertIlpHttpServerTimestampRefusal(serverMain);
                Assert.assertEquals(refusedViewSeqTxn, seqTxn(engine, "v"));

                refreshViewIncremental(serverMain, 3);
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 9.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T11:20"), ChronoUnit.MICROS);
                    sender.flush();
                }
                awaitViewRows(serverMain, LIFTED_VIEW_ROWS);
                final long viewSeqTxn = seqTxn(engine, "v");
                assertIlpHttpServerTimestampRefusal(serverMain);
                Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
                awaitViewRows(serverMain, LIFTED_VIEW_ROWS);
            }
        });
    }

    @Test
    public void testIlpHttpBackfillWhileRefreshLimitPendingIsRetriable() throws Exception {
        // ALTER ... SET REFRESH LIMIT returns once the view's WAL holds the ALTER, and the limit takes effect when the WAL
        // applies it, which SUSPEND WAL holds off here. A request with a view row in between is refused with a status the
        // sender would retry, logged at error level, not critical, and nothing of it commits. The sender keeps the rows
        // of the failed flush, and its next flush, once RESUME WAL let the ALTER apply, lands the row once.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithoutLimit(serverMain);
                final TableToken viewToken = engine.verifyTableName("v");
                serverMain.execute("ALTER MATERIALIZED VIEW v SUSPEND WAL");
                serverMain.execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
                Assert.assertFalse(engine.isBackfillableMatView(viewToken));
                final long viewSeqTxn = seqTxn(engine, "v");
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the view row must be refused while the view's limit waits in its WAL");
                    } catch (LineSenderException e) {
                        Assert.assertTrue(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "write error: v, errno: -1, error: " + PENDING_LIMIT_MESSAGE + " [http-status=503, id: ");
                        TestUtils.assertContains(e.getMessage(), ", code: retry operation, line: 1]");
                    }
                    capture.drain();
                    Assert.assertEquals(1, capture.countLoggedRE(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not process line data 4 \\[table=v, "));
                    Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    serverMain.execute("ALTER MATERIALIZED VIEW v RESUME WAL");
                    final long deadline = System.currentTimeMillis() + 60_000;
                    while (!engine.isBackfillableMatView(viewToken)) {
                        Assert.assertTrue("SET REFRESH LIMIT did not apply in time", System.currentTimeMillis() < deadline);
                        Os.sleep(5);
                    }
                    sender.flush();
                }
                awaitViewRows(serverMain, PENDING_LIMIT_LANDED_VIEW_ROWS);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpBackfillTimestampFieldIsNotServerTimestamp() throws Exception {
        // A view line without a line timestamp that names the view's designated timestamp column in a field takes the
        // field's timestamp, sent here in nanoseconds to a view in microseconds: a frozen-zone row lands, and a
        // managed-zone row is refused with the status the sender retries, not as a row without a timestamp.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                createBackfillableView(serverMain, "TIMESTAMP");
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0)
                            .timestampColumn("ts", NanosTimestampDriver.floor("2024-09-10T08:00"), ChronoUnit.NANOS)
                            .atNow();
                    sender.flush();
                }
                assertIlpHttpManagedZoneRefusal(
                        serverMain,
                        "v",
                        MANAGED_ZONE_MESSAGE,
                        sender -> sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0)
                                .timestampColumn("ts", NanosTimestampDriver.floor("2024-09-10T12:45"), ChronoUnit.NANOS)
                                .atNow()
                );
                awaitViewRows(serverMain, """
                        sym\tprice\tts
                        a\t7.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testIlpHttpCommitFailureWithoutMarkerIsServerError() throws Exception {
        // A refusal that repeats at every retry, which carries the schema-mismatch marker, answers 400, and a refusal
        // that a later retry can pass, which carries the managed-zone marker, 503. Any other commit failure, such as a
        // storage fault, stays a server error the sender may retry: 500, logged as critical.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTable("t");
                final TableToken token = engine.verifyTableName("t");
                // the pool hands this tenant to the request's writer of t, and gives a plain table's writer no validator
                try (WalWriter writer = engine.getWalWriter(token)) {
                    writer.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                        throw CairoException.nonCritical().put("simulated storage fault [table=t]");
                    });
                }
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the commit must fail");
                    } catch (LineSenderException e) {
                        Assert.assertTrue(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: t, errno: -1, "
                                + "error: simulated storage fault [table=t] [http-status=500, id: ");
                        TestUtils.assertContains(e.getMessage(), ", code: internal error]");
                    }
                    sender.reset();
                }
                capture.drain();
                Assert.assertEquals(1, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not commit \\[table=t, "));
                try (WalWriter writer = engine.getWalWriter(token)) {
                    writer.setPreCommitValidator(null);
                }
                Assert.assertEquals(0, seqTxn(engine, "t"));
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpLineRefusalWithoutMarkerIsServerError() throws Exception {
        // A line whose table lookup fails with a refusal that carries no marker stays a server error the sender may
        // retry: a table suspended with cairo.wal.apply.suspended.write.denied refuses its WAL writer, 500, logged at
        // error level, since a suspended table is no server fault. Only the refusal of a view whose REFRESH LIMIT waits
        // in its WAL answers 503 at this stage.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTable("t");
                final TableToken token = engine.verifyTableName("t");
                serverMain.execute("ALTER TABLE t SUSPEND WAL");
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the suspended table must refuse the line");
                    } catch (LineSenderException e) {
                        Assert.assertTrue(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "write error: t, errno: ");
                        TestUtils.assertContains(e.getMessage(), ", error: table is suspended [dirName=" + token.getDirName()
                                + ", tableName=t] [http-status=500, id: ");
                        TestUtils.assertContains(e.getMessage(), ", code: internal error, line: 1]");
                    }
                    sender.reset();
                }
                capture.drain();
                Assert.assertEquals(1, capture.countLoggedRE(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not process line data 4 \\[table=t, "));
                Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
                Assert.assertEquals(0, seqTxn(engine, "t"));
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpManagedZoneBackfillCommitsNoOtherTable() throws Exception {
        assertIlpHttpManagedZoneBackfillCommitsNoOtherTable(false);
    }

    @Test
    public void testIlpHttpManagedZoneBackfillCommitsNoOtherTableViewRowFirst() throws Exception {
        assertIlpHttpManagedZoneBackfillCommitsNoOtherTable(true);
    }

    @Test
    public void testIlpHttpManagedZoneBackfillCommitsNoOtherView() throws Exception {
        // Views of different bucket sizes put one row in different zones. Base max 12:00 and REFRESH LIMIT 1 HOUR put
        // the boundary bucket floor of the 1h view v at 11:00 and that of the 1d view v_1d at 2024-09-10T00:00, so a
        // row at 08:00 is frozen in v and in the managed zone of v_1d. A request with such a row for each view and a
        // plain table's row between them is refused before any of its tables commits, the frozen row of v included,
        // with the status the sender retries: a retry cannot commit the plain table's row twice.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, "TIMESTAMP");
                createRefreshLimitedView(serverMain, "v_1d", "1d");
                final long tSeqTxn = seqTxn(engine, "t");
                final long dayViewSeqTxn = seqTxn(engine, "v_1d");
                final long rowTs = parseFloorPartialTimestamp("2024-09-10T08:00");
                assertIlpHttpManagedZoneRefusal(
                        serverMain,
                        "v_1d",
                        "backfill row falls in or past the managed zone of materialized view [view=v_1d, maxRowTs=2024-09-10T08:00:00.000000Z, "
                                + "rowBucket=[2024-09-10T00:00:00.000000Z, 2024-09-11T00:00:00.000000Z), boundaryBucketFloor=2024-09-10T00:00:00.000000Z]",
                        sender -> {
                            sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0).at(rowTs, ChronoUnit.MICROS);
                            sender.table("t").longColumn("x", 1).at(rowTs, ChronoUnit.MICROS);
                            sender.table("v_1d").symbol("sym", "a").doubleColumn("price", 7.0).at(rowTs, ChronoUnit.MICROS);
                        }
                );
                Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                Assert.assertEquals(dayViewSeqTxn, seqTxn(engine, "v_1d"));
                serverMain.assertSql("select count() from t", "count\n0\n");
                serverMain.assertSql("select sym, price, ts from v_1d", """
                        sym\tprice\tts
                        a\t2.0\t2024-09-10T00:00:00.000000Z
                        """);
                awaitViewRows(serverMain, """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testIlpHttpManagedZoneRefusalRetriedUntilTimeout() throws Exception {
        // A managed-zone row over a base that does not move is refused at every retry: the sender retries the request
        // until its retry timeout, then fails the flush as one it may retry later. Each attempt is refused before any
        // table of the request commits, and logged at error level, not critical.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, "TIMESTAMP");
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(300)
                        .build()
                ) {
                    sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0).at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the managed-zone row must be refused");
                    } catch (LineSenderException e) {
                        assertManagedZoneRefusalRetryable(e, "v", MANAGED_ZONE_MESSAGE);
                    }
                    sender.reset();
                }
                capture.drain();
                final int attempts = capture.countLoggedRE(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not commit \\[table=v, ");
                Assert.assertTrue("the sender must retry the request [attempts=" + attempts + ']', attempts >= 2);
                Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
                Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
                serverMain.assertSql("select count() from t", "count\n0\n");
                awaitViewRows(serverMain, """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpManagedZoneRetryCommitsRequestOnce() throws Exception {
        // An ILP/HTTP request commits nothing before its view rows pass the check ahead of its first commit, even past
        // a table's maxUncommittedRows, which governs the table's WAL apply, not the request: a refused request leaves
        // no row behind. The sender keeps the rows of the failed flush, and its next flush, once a refresh moved the
        // boundary past the view row, stores each of them once.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createLiftableView(serverMain);
                serverMain.execute("ALTER TABLE t SET PARAM maxUncommittedRows = 2");
                serverMain.awaitTxn("t", 1);
                serverMain.assertSql("select maxUncommittedRows from tables() where table_name = 't'", "maxUncommittedRows\n2\n");
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                final long rowTs = parseFloorPartialTimestamp("2024-09-10T00:00");
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("t").longColumn("x", 1).at(rowTs, ChronoUnit.MICROS);
                    sender.table("t").longColumn("x", 2).at(rowTs + 1, ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 9.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T11:20"), ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the managed-zone row must be refused");
                    } catch (LineSenderException e) {
                        assertManagedZoneRefusalRetryable(e, "v", LIFTABLE_REFUSAL_MESSAGE);
                    }
                    Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
                    serverMain.assertSql("select count() from t", "count\n0\n");

                    refreshViewIncremental(serverMain, 3);
                    sender.flush();
                }
                Assert.assertEquals(tSeqTxn + 1, seqTxn(engine, "t"));
                serverMain.awaitTxn("t", tSeqTxn + 1);
                serverMain.assertSql("select x, ts from t", """
                        x\tts
                        1\t2024-09-10T00:00:00.000000Z
                        2\t2024-09-10T00:00:00.000001Z
                        """);
                awaitViewRows(serverMain, LIFTED_VIEW_ROWS);
            }
        });
    }

    @Test
    public void testIlpHttpViewRefusedAtCommitAfterEarlyCheckIsRetried() throws Exception {
        // The frozen zone can shrink between the check that runs before a request's first commit and the view's own
        // commit, as when a refresh starts in between and publishes its running floor. The tables ahead of the view
        // then commit, and the commit's refusal reaches the sender as a status it retries: the retry commits those
        // tables again, the at-least-once cost of a retry, and the view's row once the check passes. A validator on
        // the view's writer that refuses only the first commit forces that order.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, "TIMESTAMP");
                final TableToken viewToken = engine.verifyTableName("v");
                final AtomicInteger userCommitChecks = new AtomicInteger();
                final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
                // the pool hands this tenant to the next writer of the view, the request's
                try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
                    viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                        if (txnType == WalTxnType.DATA && dedupMode == WalUtils.WAL_DEDUP_MODE_DEFAULT
                                && userCommitChecks.incrementAndGet() == 2) {
                            throw CairoException.managedZoneRefusal().put("frozen zone moved [view=v]");
                        }
                        validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
                    });
                }
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
                    sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                    sender.flush();
                }
                capture.drain();
                Assert.assertEquals(1, capture.countLoggedRE(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not commit \\[table=v, "));
                Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
                // each attempt checks the view's rows ahead of the first commit and at the view's commit
                Assert.assertEquals(4, userCommitChecks.get());
                Assert.assertEquals(tSeqTxn + 2, seqTxn(engine, "t"));
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                serverMain.awaitTxn("t", tSeqTxn + 2);
                serverMain.assertSql("select x, ts from t", """
                        x\tts
                        1\t2024-09-10T00:00:00.000000Z
                        1\t2024-09-10T00:00:00.000000Z
                        """);
                awaitViewRows(serverMain, """
                        sym\tprice\tts
                        a\t7.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testAppendErrors() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.execute("create table ex_tbl(b byte, s short, f float, d double, str string, sym symbol, u uuid, tss timestamp, " +
                        "i int, l long, ip ipv4, g geohash(4c), ts timestamp) timestamp(ts) partition by DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    sender.table("ex_tbl")
                            .stringColumn("u", "foo")
                            .at(1233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl, column: u; cast error from protocol type: STRING to column type: UUID"
                    );
                    sender.reset();

                    sender.table("ex_tbl")
                            .doubleColumn("b", 1234)
                            .at(1233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl, column: b; cast error from protocol type: FLOAT to column type: BYTE"
                    );
                    sender.reset();

                    sender.table("ex_tbl")
                            .longColumn("b", 1024)
                            .at(1233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl, column: b; line protocol value: 1024 is out bounds of column type: BYTE"
                    );
                    sender.reset();

                    sender.table("ex_tbl")
                            .doubleColumn("i", 1024.2)
                            .at(1233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl, column: i; cast error from protocol type: FLOAT to column type: INT"
                    );
                    sender.reset();

                    sender.table("ex_tbl")
                            .doubleColumn("str", 1024.2)
                            .at(1233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl, column: str; cast error from protocol type: FLOAT to column type: STRING"
                    );
                }
            }
        });
    }

    @Test
    public void testArrayClear() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                try (DoubleArray array = new DoubleArray(2, 2)) {
                    // Partially fill array
                    array.append(1.0).append(2.0);

                    // Clear should reset append position
                    array.clear();

                    // Now fill from beginning
                    array.append(10.0).append(20.0).append(30.0).append(40.0);

                    String tableName = "clear_test";
                    int port = serverMain.getHttpServerPort();
                    try (
                            Sender sender = Sender.builder(Sender.Transport.HTTP)
                                    .address("localhost:" + port)
                                    .build()
                    ) {
                        sender.table(tableName)
                                .doubleArray("arr", array)
                                .at(parseFloorPartialTimestamp("2023-02-22"), ChronoUnit.MICROS);
                        sender.flush();
                    }

                    serverMain.awaitTxn(tableName, 1);

                    // Verify clear() worked - should contain [10,20,30,40] not [1,2,30,40]
                    serverMain.assertSql("SELECT arr FROM " + tableName,
                            """
                                    arr
                                    [[10.0,20.0],[30.0,40.0]]
                                    """);
                }
            }
        });
    }

    @Test
    public void testArrayConstructorValidation() {
        // Test negative dimensions in constructor
        try {
            new DoubleArray(-1, 5).close();
            Assert.fail("Should throw LineSenderException for negative dimension");
        } catch (LineSenderException e) {
            Assert.assertTrue(e.getMessage().contains("dimension length must not be negative"));
        }

        // Test empty shape
        try {
            new DoubleArray().close();
            Assert.fail("Should throw LineSenderException for empty shape");
        } catch (LineSenderException e) {
            Assert.assertTrue(e.getMessage().contains("Shape must have at least one dimension"));
        }

        // Test dimension exceeding DIM_MAX_LEN
        int maxDim = (1 << 28) - 1; // ArrayView.DIM_MAX_LEN
        try {
            new DoubleArray(maxDim + 1).close();
            Assert.fail("Should throw LineSenderException for dimension exceeding max length");
        } catch (LineSenderException e) {
            Assert.assertTrue(e.getMessage().contains("dimension length out of range"));
        }

        // Test too many dimensions (more than 32)
        int[] tooManyDims = new int[33];
        for (int i = 0; i < 33; i++) {
            tooManyDims[i] = 2;
        }
        try {
            new DoubleArray(tooManyDims).close();
            Assert.fail("Should throw LineSenderException for too many dimensions");
        } catch (LineSenderException e) {
            Assert.assertTrue(e.getMessage().contains("Maximum supported dimensionality is 32D"));
        }
    }

    @Test
    public void testArrayReshape2D() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                try (DoubleArray array = new DoubleArray(1, 12)) {
                    // fill with initial data
                    for (int i = 0; i < 12; i++) {
                        array.append(i + 1.0);
                    }

                    // reshape using the 2D method overload
                    array.reshape(3, 4);

                    String tableName = "reshape_2d_test";
                    int port = serverMain.getHttpServerPort();
                    try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                            .address("localhost:" + port)
                            .build()) {

                        sender.table(tableName)
                                .doubleArray("arr", array)
                                .at(parseFloorPartialTimestamp("2023-02-22"), ChronoUnit.MICROS);
                        sender.flush();
                    }

                    serverMain.awaitTxn(tableName, 1);

                    serverMain.assertSql("SELECT arr FROM " + tableName,
                            """
                                    arr
                                    [[1.0,2.0,3.0,4.0],[5.0,6.0,7.0,8.0],[9.0,10.0,11.0,12.0]]
                                    """);
                }
            }
        });
    }

    @Test
    public void testArrayReshape2DErrors() {
        try (DoubleArray array = new DoubleArray(2, 2)) {
            array.close();
            try {
                array.reshape(2, 3);
                Assert.fail("Should throw LineSenderException when reshaping closed array");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Cannot reshape a closed array"));
            }
        }

        try (DoubleArray array = new DoubleArray(2, 2)) {
            try {
                array.reshape(-1, 3);
                Assert.fail("Should throw LineSenderException for negative dimension");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array dimensions must not be negative"));
            }

            try {
                array.reshape(3, -2);
                Assert.fail("Should throw LineSenderException for negative dimension");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array dimensions must not be negative"));
            }
        }
    }

    @Test
    public void testArrayReshape3D() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                try (DoubleArray array = new DoubleArray(24)) {
                    for (int i = 0; i < 24; i++) {
                        array.append(i + 1.0);
                    }

                    // reshape using the 3D method overload
                    array.reshape(2, 3, 4);

                    String tableName = "reshape_3d_test";
                    int port = serverMain.getHttpServerPort();
                    try (
                            Sender sender = Sender.builder(Sender.Transport.HTTP)
                                    .address("localhost:" + port)
                                    .build()
                    ) {
                        sender.table(tableName)
                                .doubleArray("arr", array)
                                .at(parseFloorPartialTimestamp("2023-02-22"), ChronoUnit.MICROS);
                        sender.flush();
                    }

                    serverMain.awaitTxn(tableName, 1);

                    serverMain.assertSql("SELECT arr FROM " + tableName,
                            """
                                    arr
                                    [[[1.0,2.0,3.0,4.0],[5.0,6.0,7.0,8.0],[9.0,10.0,11.0,12.0]],[[13.0,14.0,15.0,16.0],[17.0,18.0,19.0,20.0],[21.0,22.0,23.0,24.0]]]
                                    """);
                }
            }
        });
    }

    @Test
    public void testArrayReshape3DErrors() {
        try (DoubleArray array = new DoubleArray(2, 2, 2)) {
            array.close();
            try {
                array.reshape(2, 3, 4);
                Assert.fail("Should throw LineSenderException when reshaping closed array");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Cannot reshape a closed array"));
            }
        }

        try (DoubleArray array = new DoubleArray(2, 2, 2)) {
            try {
                array.reshape(-1, 3, 4);
                Assert.fail("Should throw LineSenderException for negative dimension");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array dimensions must not be negative"));
            }

            try {
                array.reshape(2, -3, 4);
                Assert.fail("Should throw LineSenderException for negative dimension");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array dimensions must not be negative"));
            }

            try {
                array.reshape(2, 3, -4);
                Assert.fail("Should throw LineSenderException for negative dimension");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array dimensions must not be negative"));
            }
        }
    }

    @Test
    public void testArrayReshapeDimensionLimits() {
        try (DoubleArray array = new DoubleArray(2, 2)) {
            // Test dimension exceeding DIM_MAX_LEN for reshape(int)
            int maxDim = (1 << 28) - 1; // ArrayView.DIM_MAX_LEN
            try {
                array.reshape(maxDim + 1);
                Assert.fail("Should throw LineSenderException for dimension exceeding max length");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array size out of range"));
            }

            // Test dimension exceeding DIM_MAX_LEN for reshape(int, int)
            try {
                array.reshape(100, maxDim + 1);
                Assert.fail("Should throw LineSenderException for dimension exceeding max length");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array dimensions out of range"));
            }

            // Test dimension exceeding DIM_MAX_LEN for reshape(int, int, int)
            try {
                array.reshape(10, 10, maxDim + 1);
                Assert.fail("Should throw LineSenderException for dimension exceeding max length");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array dimensions out of range"));
            }

            // Test empty shape for varargs reshape
            try {
                //noinspection RedundantArrayCreation
                array.reshape(new int[0]);
                Assert.fail("Should throw LineSenderException for empty shape");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Shape must have at least one dimension"));
            }

            // Test too many dimensions
            int[] tooManyDims = new int[33];
            for (int i = 0; i < 33; i++) {
                tooManyDims[i] = 2;
            }
            try {
                array.reshape(tooManyDims);
                Assert.fail("Should throw LineSenderException for too many dimensions");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Maximum supported dimensionality is 32D"));
            }
        }
    }

    @Test
    public void testArrayReshapeErrors() {
        try (DoubleArray array = new DoubleArray(2, 2)) {
            array.close();
            try {
                array.reshape(4);
                Assert.fail("Should throw LineSenderException when reshaping closed array");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Cannot reshape a closed array"));
            }
        }

        try (DoubleArray array = new DoubleArray(2, 2)) {
            try {
                array.reshape(-1);
                Assert.fail("Should throw LineSenderException for negative dimension");
            } catch (LineSenderException e) {
                Assert.assertTrue(e.getMessage().contains("Array size must not be negative"));
            }
        }
    }

    @Test
    public void testArrayReshapeSingleDimension() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                try (DoubleArray array = new DoubleArray(3, 3, 3)) {
                    // Fill with initial data
                    for (int i = 0; i < 27; i++) {
                        array.append(i + 1.0);
                    }

                    // Reshape to single dimension
                    array.reshape(27);

                    String tableName = "reshape_1d_test";
                    int port = serverMain.getHttpServerPort();
                    try (
                            Sender sender = Sender.builder(Sender.Transport.HTTP)
                                    .address("localhost:" + port)
                                    .build()
                    ) {
                        sender.table(tableName)
                                .doubleArray("arr", array)
                                .at(parseFloorPartialTimestamp("2023-02-22"), ChronoUnit.MICROS);
                        sender.flush();
                    }

                    serverMain.awaitTxn(tableName, 1);

                    // Verify 1D array data (27 elements)
                    serverMain.assertSql("SELECT arr FROM " + tableName,
                            """
                                    arr
                                    [1.0,2.0,3.0,4.0,5.0,6.0,7.0,8.0,9.0,10.0,11.0,12.0,13.0,14.0,15.0,16.0,17.0,18.0,19.0,20.0,21.0,22.0,23.0,24.0,25.0,26.0,27.0]
                                    """);
                }
            }
        });
    }

    @Test
    public void testArrayReshapeVarargs() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                try (DoubleArray array = new DoubleArray(2, 3)) {
                    array.append(1.0).append(2.0).append(3.0)
                            .append(4.0).append(5.0).append(6.0);

                    // reshape to 1D
                    array.reshape(6);

                    String tableName = "reshape_test";
                    int port = serverMain.getHttpServerPort();
                    try (
                            Sender sender = Sender.builder(Sender.Transport.HTTP)
                                    .address("localhost:" + port)
                                    .build()
                    ) {
                        sender.table(tableName)
                                .doubleArray("arr", array)
                                .at(parseFloorPartialTimestamp("2023-02-22"), ChronoUnit.MICROS);
                        sender.flush();
                    }

                    serverMain.awaitTxn(tableName, 1);

                    serverMain.assertSql("SELECT arr FROM " + tableName,
                            """
                                    arr
                                    [1.0,2.0,3.0,4.0,5.0,6.0]
                                    """);

                    // Reshape to 3D and refill
                    array.reshape(1, 2, 3);
                    array.clear(); // Reset position
                    array.append(7.0).append(8.0).append(9.0)
                            .append(10.0).append(11.0).append(12.0);

                    String tableName2 = "reshape_test2";
                    try (
                            Sender sender = Sender.builder(Sender.Transport.HTTP)
                                    .address("localhost:" + port)
                                    .build()
                    ) {
                        sender.table(tableName2)
                                .doubleArray("arr", array)
                                .at(parseFloorPartialTimestamp("2023-02-23"), ChronoUnit.MICROS);
                        sender.flush();
                    }

                    serverMain.awaitTxn(tableName2, 1);

                    // Verify 3D array data
                    serverMain.assertSql("SELECT arr FROM " + tableName2,
                            """
                                    arr
                                    [[[7.0,8.0,9.0],[10.0,11.0,12.0]]]
                                    """);
                }
            }
        });
    }

    @Test
    public void testArrayReshapeWithNDim() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                try (DoubleArray array = new DoubleArray(4, 4)) {
                    // Fill with initial data
                    for (int i = 0; i < 16; i++) {
                        array.append(i + 1.0);
                    }

                    int[] shape = {2, 8};
                    array.reshape(shape);

                    String tableName = "reshape_ndim_test";
                    int port = serverMain.getHttpServerPort();
                    try (
                            Sender sender = Sender.builder(Sender.Transport.HTTP)
                                    .address("localhost:" + port)
                                    .build()
                    ) {
                        sender.table(tableName)
                                .doubleArray("arr", array)
                                .at(parseFloorPartialTimestamp("2023-02-22"), ChronoUnit.MICROS);
                        sender.flush();
                    }

                    serverMain.awaitTxn(tableName, 1);

                    // Verify 2D array data (2x8 shape)
                    serverMain.assertSql("SELECT arr FROM " + tableName,
                            """
                                    arr
                                    [[1.0,2.0,3.0,4.0,5.0,6.0,7.0,8.0],[9.0,10.0,11.0,12.0,13.0,14.0,15.0,16.0]]
                                    """);
                }
            }
        });
    }

    @Test
    public void testAutoCreationArrayType() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "arr_auto_creation_test";
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we'll flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    double[] arr = createDoubleArray(1);
                    sender.table(tableName)
                            .doubleArray("arr", arr)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                    serverMain.awaitTxn(tableName, 1);
                    serverMain.assertSql(
                            "show create table " + tableName,
                            """
                                    ddl
                                    CREATE TABLE 'arr_auto_creation_test' (\s
                                    \tarr DOUBLE[],
                                    \ttimestamp TIMESTAMP
                                    ) timestamp(timestamp) PARTITION BY DAY;
                                    """);
                }
            }
        });
    }

    @Test
    public void testAutoDetectMaxNameLen() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .maxNameLength(20)
                        .build()
                ) {
                    sender.table("table_with_long________________________________name")
                            .longColumn("column_with_long________________________________name", 1)
                            .at(100000L, ChronoUnit.MICROS);
                }
                serverMain.awaitTable("table_with_long________________________________name");
                serverMain.assertSql("select * from 'table_with_long________________________________name'",
                        """
                                column_with_long________________________________name\ttimestamp
                                1\t1970-01-01T00:00:00.100000Z
                                """);
            }
        });
    }

    @Test
    public void testAutoFlush() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            int fragmentation = 300 + rnd.nextInt(100);
            LOG.info().$("=== fragmentation=").$(fragmentation).$();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), String.valueOf(fragmentation)
            )) {
                int httpPort = serverMain.getHttpServerPort();

                int totalCount = 50_000;
                int autoFlushRows = 1000;
                try (AbstractLineHttpSender sender = new LineHttpSenderV2("localhost", httpPort, io.questdb.client.DefaultHttpClientConfiguration.INSTANCE, null, autoFlushRows, null, null, null, 127, 0, 1_000, 0, Long.MAX_VALUE)) {
                    for (int i = 0; i < totalCount; i++) {
                        if (i != 0 && i % autoFlushRows == 0) {
                            serverMain.awaitTable("table with space");
                            serverMain.assertSql("select count() from 'table with space'", "count\n" +
                                    i + "\n");
                        }
                        sender.table("table with space")
                                .symbol("tag1", "value" + i % 10)
                                .timestampColumn("tcol4", 10, ChronoUnit.HOURS)
                                .atNow();
                    }
                    serverMain.awaitTable("table with space");
                    serverMain.assertSql("select count() from 'table with space'", "count\n" +
                            totalCount + "\n");
                }
            }
        });
    }

    @Test
    public void testCanSendLong256ViaString() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.start();
                serverMain.execute("create table foo (ts TIMESTAMP, d LONG256) timestamp(ts) partition by day wal;");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    sender.table("foo")
                            .stringColumn("d", "0xAB")
                            .at(1233456L, ChronoUnit.NANOS);
                    sender.flush();

                    serverMain.awaitTxn("foo", 1);
                    serverMain.assertSql("foo;",
                            """
                                    ts\td
                                    1970-01-01T00:00:00.001233Z\t0xab
                                    """);

                    sender.table("foo")
                            .stringColumn("d", "0xABC")
                            .at(1233456L, ChronoUnit.NANOS);

                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: foo, column: d; cast error from protocol type: STRING to column type: LONG256"
                    );
                }
            }
        });
    }

    @Test
    public void testCancelRow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "h2o_feet";
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .autoFlushIntervalMillis(Integer.MAX_VALUE) // flush manually...
                        .protocolVersion(PROTOCOL_VERSION_V1)
                        .build()) {

                    sender.cancelRow(); // this should be no-op

                    // this row should be inserted
                    sender.table(tableName)
                            .symbol("async", "true")
                            .doubleColumn("water_level", 3)
                            .at(Instant.parse("2024-09-09T14:38:26.361110Z"));

                    // this one is cancelled
                    sender.table(tableName)
                            .symbol("async", "true")
                            .doubleColumn("water_level", 1);
                    sender.cancelRow();

                    // and this one should be inserted again
                    sender.table(tableName)
                            .symbol("async", "true")
                            .doubleColumn("water_level", 2)
                            .at(Instant.parse("2024-09-09T14:28:26.361110Z"));

                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("SELECT * FROM h2o_feet",
                        """
                                async\twater_level\ttimestamp
                                true\t2.0\t2024-09-09T14:28:26.361110Z
                                true\t3.0\t2024-09-09T14:38:26.361110Z
                                """);
            }
        });
    }

    @Test
    public void testConcurrentRenameWhileProcessingLargeBatch() throws Exception {
        // This test verifies that when a table is renamed WHILE the server is processing
        // a large batch (mid-request), the server correctly detects the rename and rejects
        // the entire batch with a retryable 503 error. No partial data should be committed.
        TestUtils.assertMemoryLeak(() -> {
            String tableName = "concurrent_data";
            String renamedTableName = "concurrent_data_old";
            int batchSize = 500_000;

            // Latch to detect when the server starts processing the large batch.
            // We set WAL segment rollover row count to 1, so after the init flush
            // commits (1 row), the WalWriter schedules a segment roll. When the
            // large batch's first row triggers newRow(), it rolls to a new segment,
            // opening new column files via ff.openRW(). We intercept that to know
            // the server has started processing and then trigger the rename.
            //
            // We also need to pause the batch on the first matching openRW until
            // the rename has committed its structural change to the sequencer.
            // Otherwise the batch's sequencer.nextTxn (commit) can win the race
            // against the rename's sequencer.nextStructureTxn -- both serialize
            // through the same sequencer WRITE lock, and the test depends on the
            // rename arriving first so the batch commit sees a token mismatch and
            // is rejected via TableReferenceOutOfDateException -> 503.
            //
            // The RENAME runs synchronously on the test thread and also opens
            // matching wal*/0 column files (its own structural-change segment).
            // If the intercept allowed the test thread in, the test thread could
            // win the race for the first match and park itself in execute(),
            // letting the batch commit unhindered. Exclude the test thread so
            // only the batch's HTTP worker can be parked.
            CountDownLatch walSegmentRolled = new CountDownLatch(1);
            CountDownLatch renameRegistered = new CountDownLatch(1);
            AtomicBoolean trackOpens = new AtomicBoolean(false);
            AtomicBoolean batchPausedOnce = new AtomicBoolean(false);
            final Thread testThread = Thread.currentThread();
            AtomicBoolean renameRegisteredTimedOut = new AtomicBoolean(false);

            FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    long fd = super.openRW(name, opts);
                    // Skip the test thread entirely: it runs the RENAME, and we must never park
                    // it. If allowed in, the test thread's own openRW for wal*/0 column files
                    // could win the parker CAS and deadlock the rename for 60 seconds.
                    if (trackOpens.get()
                            && Thread.currentThread() != testThread
                            && Utf8s.containsAscii(name, tableName)
                            && Utf8s.containsAscii(name, "wal")
                            && Utf8s.endsWithAscii(name, ".d")) {
                        // Decide who parks BEFORE counting down walSegmentRolled. If we counted
                        // down first and then got preempted, the main thread could wake, issue
                        // the RENAME, and a second matching openRW could win the CAS before
                        // this one reaches it -- letting the batch commit unhindered.
                        boolean parker = batchPausedOnce.compareAndSet(false, true);
                        walSegmentRolled.countDown();
                        if (parker) {
                            try {
                                if (!renameRegistered.await(60, TimeUnit.SECONDS)) {
                                    renameRegisteredTimedOut.set(true);
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }
                    return fd;
                }
            };

            Map<String, String> env = new HashMap<>(System.getenv());
            env.put(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "false");
            // Force segment roll after the init flush so that the large batch
            // triggers openRW for new segment column files.
            env.put(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT.getEnvVarName(), "1");

            Bootstrap bootstrap = new Bootstrap(new DefaultBootstrapConfiguration() {
                @Override
                public Map<String, String> getEnv() {
                    return env;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }
            }, Bootstrap.getServerMainArgs(root));

            try (final TestServerMain serverMain = new TestServerMain(bootstrap)) {
                serverMain.start();

                // Create the initial table
                serverMain.execute("CREATE TABLE " + tableName + " (" +
                        "sensor symbol, " +
                        "temperature double, " +
                        "ts timestamp" +
                        ") TIMESTAMP(ts) PARTITION BY DAY WAL");

                int port = serverMain.getHttpServerPort();

                AtomicReference<Throwable> senderError = new AtomicReference<>();

                // Sender thread: builds and sends a large batch with auto-flush disabled
                Thread senderThread = new Thread(() -> {
                    try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                            .address("localhost:" + port)
                            .disableAutoFlush()
                            .retryTimeoutMillis(0)
                            .build()
                    ) {
                        // First flush to populate the TUD cache and trigger segment rollover
                        sender.table(tableName)
                                .symbol("sensor", "init")
                                .doubleColumn("temperature", 0.0)
                                .at(1L, ChronoUnit.NANOS);
                        sender.flush();

                        // Enable tracking after init flush so we only detect the large batch
                        trackOpens.set(true);

                        // Build a large batch entirely in memory (no auto-flush)
                        for (int i = 0; i < batchSize; i++) {
                            sender.table(tableName)
                                    .symbol("sensor", "sensor_" + (i % 100))
                                    .doubleColumn("temperature", 20.0 + (i % 30))
                                    .at(1_000_000_000L + i, ChronoUnit.NANOS);
                        }

                        // Send the entire batch
                        sender.flush();

                        // If we get here without error, the test should fail
                        senderError.set(new AssertionError("Expected LineSenderException due to table rename"));
                    } catch (LineSenderException e) {
                        // Expected: server returns 503 when table rename is detected
                        if (!e.getMessage().contains("retry") && !e.getMessage().contains("503")
                                && !e.getMessage().contains("Service Unavailable")) {
                            senderError.set(new AssertionError("Unexpected error: " + e.getMessage(), e));
                        }
                        // Success - we got the expected error
                    } catch (Throwable e) {
                        senderError.set(e);
                    }
                });

                senderThread.start();

                // Wait until the server starts processing the large batch (segment roll
                // triggers openRW for new column files). This guarantees the WalWriter
                // has started appending rows with the old table token.
                Assert.assertTrue("Timed out waiting for WAL segment roll",
                        walSegmentRolled.await(60, TimeUnit.SECONDS));

                // Rename the table while the server is processing the large batch.
                // The batch's first column-file openRW is parked, so this RENAME
                // is guaranteed to register its structural change on the sequencer
                // before the batch can call sequencer.nextTxn at commit time.
                serverMain.execute("RENAME TABLE " + tableName + " TO " + renamedTableName);

                // Unblock the batch now that the rename's structural change is on
                // the sequencer. The batch's commit will see the new table token
                // and the sequencer will throw TableReferenceOutOfDateException.
                renameRegistered.countDown();

                // Create a new table with the original name
                serverMain.execute("CREATE TABLE " + tableName + " (" +
                        "sensor symbol, " +
                        "temperature double, " +
                        "ts timestamp" +
                        ") TIMESTAMP(ts) PARTITION BY DAY WAL");

                // Wait for sender thread to complete
                senderThread.join(60_000);
                Assert.assertFalse("Sender thread timed out", senderThread.isAlive());
                Assert.assertFalse("Batch timed out waiting for the rename to register", renameRegisteredTimedOut.get());

                // Check for errors
                Throwable error = senderError.get();
                if (error != null) {
                    if (error instanceof Exception) {
                        throw (Exception) error;
                    }
                    throw new RuntimeException(error);
                }

                // Wait for WAL to apply
                serverMain.awaitTable(renamedTableName);

                // The renamed table should only have the initial row (1 row)
                // The large batch should have been rolled back entirely
                serverMain.assertSql("SELECT count() FROM " + renamedTableName, "count\n1\n");

                // The new table should be empty (large batch was rejected)
                serverMain.assertSql("SELECT count() FROM " + tableName, "count\n0\n");

                // Now retry with a new sender - should succeed
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    for (int i = 0; i < 10; i++) {
                        sender.table(tableName)
                                .symbol("sensor", "retry_sensor")
                                .doubleColumn("temperature", 25.0)
                                .at(2_000_000_000L + i, ChronoUnit.NANOS);
                    }
                    sender.flush();
                }

                // Wait for WAL to apply
                serverMain.awaitTable(tableName);

                // Verify the retry succeeded
                serverMain.assertSql("SELECT count() FROM " + tableName, "count\n10\n");
            }
        });
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedInstantV1() throws Exception {
        testCreateTimestampColumns(NanosTimestampDriver.floor("2025-11-20T10:55:24.123123123Z"), null, PROTOCOL_VERSION_V1,
                new int[]{ColumnType.TIMESTAMP, ColumnType.TIMESTAMP, ColumnType.TIMESTAMP},
                "1.111\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.123123Z");
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedInstantV2() throws Exception {
        testCreateTimestampColumns(NanosTimestampDriver.floor("2025-11-20T10:55:24.123123123Z"), null, PROTOCOL_VERSION_V2,
                new int[]{ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_NANO},
                "1.111\t2025-11-19T10:55:24.123456789Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456799Z\t2025-11-20T10:55:24.123123123Z");
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedMicrosV1() throws Exception {
        testCreateTimestampColumns(MicrosTimestampDriver.floor("2025-11-20T10:55:24.123456Z"), ChronoUnit.MICROS, PROTOCOL_VERSION_V1,
                new int[]{ColumnType.TIMESTAMP, ColumnType.TIMESTAMP, ColumnType.TIMESTAMP},
                "1.111\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.123456Z");
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedMicrosV2() throws Exception {
        testCreateTimestampColumns(MicrosTimestampDriver.floor("2025-11-20T10:55:24.123456Z"), ChronoUnit.MICROS, PROTOCOL_VERSION_V2,
                new int[]{ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP},
                "1.111\t2025-11-19T10:55:24.123456789Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456799Z\t2025-11-20T10:55:24.123456Z");
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedMillisV1() throws Exception {
        testCreateTimestampColumns(MicrosTimestampDriver.floor("2025-11-20T10:55:24.123456Z") / 1000, ChronoUnit.MILLIS, PROTOCOL_VERSION_V1,
                new int[]{ColumnType.TIMESTAMP, ColumnType.TIMESTAMP, ColumnType.TIMESTAMP},
                "1.111\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.123000Z");
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedMillisV2() throws Exception {
        testCreateTimestampColumns(MicrosTimestampDriver.floor("2025-11-20T10:55:24.123456Z") / 1000, ChronoUnit.MILLIS, PROTOCOL_VERSION_V2,
                new int[]{ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP},
                "1.111\t2025-11-19T10:55:24.123456789Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456799Z\t2025-11-20T10:55:24.123000Z");
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedNanosV1() throws Exception {
        testCreateTimestampColumns(NanosTimestampDriver.floor("2025-11-20T10:55:24.123456789Z"), ChronoUnit.NANOS, PROTOCOL_VERSION_V1,
                new int[]{ColumnType.TIMESTAMP, ColumnType.TIMESTAMP, ColumnType.TIMESTAMP},
                "1.111\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.123456Z");
    }

    @Test
    public void testCreateTimestampColumnsWithDesignatedNanosV2() throws Exception {
        testCreateTimestampColumns(NanosTimestampDriver.floor("2025-11-20T10:55:24.123456789Z"), ChronoUnit.NANOS, PROTOCOL_VERSION_V2,
                new int[]{ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_NANO},
                "1.111\t2025-11-19T10:55:24.123456789Z\t2025-11-19T10:55:24.123456Z\t2025-11-19T10:55:24.123000Z\t2025-11-19T10:55:24.123456799Z\t2025-11-20T10:55:24.123456789Z");
    }

    @Test
    public void testDdlListenerOnTableCreated() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain questdb = startWithEnvVariables()) {
                final AtomicBoolean failed = new AtomicBoolean();
                final CairoEngine engine = questdb.getEngine();
                engine.setDdlListener(new DefaultDdlListener() {
                    @Override
                    public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                        try {
                            // assert that this is the expected table name and id
                            final int tableId = (int) engine.getTableIdGenerator().getCurrentId();
                            Assert.assertEquals("tab", tableToken.getTableName());
                            Assert.assertEquals(tableId, tableToken.getTableId());

                            // assert that the table is not available to others for reading yet
                            Assert.assertNull(engine.getTableTokenIfExists("tab"));

                            // assert that others competing to create the same table, cannot lock the table name
                            Assert.assertNull(engine.lockTableName("tab", tableId, false, false, true));
                        } catch (Throwable th) {
                            th.printStackTrace(System.out);
                            failed.set(true);
                        }
                    }
                });

                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + questdb.getHttpServerPort())
                        .build()
                ) {
                    sender.table("tab").longColumn("col", 1).atNow();
                } catch (Throwable e) {
                    e.printStackTrace(System.out);
                    Assert.fail("Failed to ingest data, check log for exception");
                }

                if (failed.get()) {
                    Assert.fail("Failed in DDL listener, check log for exception");
                }
            }
        });
    }

    @Test
    public void testDdlListenerRefusesNewColumn() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain questdb = startWithEnvVariables()) {
                questdb.execute("CREATE TABLE tab (a LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final AtomicInteger refusals = new AtomicInteger();
                questdb.getEngine().setDdlListener(new DefaultDdlListener() {
                    @Override
                    public void checkColumnAllowed(TableToken tableToken, short command, CharSequence columnName, int columnType) {
                        refusals.incrementAndGet();
                        throw CairoException.schemaMismatch().put("column refused [columnName=").put(columnName).put(']');
                    }
                });
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + questdb.getHttpServerPort())
                        .build()
                ) {
                    sender.table("tab").longColumn("a", 1).longColumn("b", 2).atNow();
                    flushAndAssertError(sender, "http-status=400", "column refused [columnName=b]");
                    sender.reset();
                }
                // The refusal is final, so the client doesn't send the rows again.
                Assert.assertEquals(1, refusals.get());
            }
        });
    }

    @Test
    public void testDecimalDefaultValuesWal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                serverMain.execute("""
                        CREATE TABLE decimal_test (
                            dec8 DECIMAL(2, 0),
                            dec16 DECIMAL(4, 1),
                            dec32 DECIMAL(8, 2),
                            dec64 DECIMAL(16, 4),
                            dec128 DECIMAL(34, 8),
                            dec256 DECIMAL(64, 16),
                            value INT,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);
                serverMain.awaitTxn("decimal_test", 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("decimal_test")
                            .longColumn("value", 1)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }

                serverMain.awaitTxn("decimal_test", 1);
                serverMain.assertSql("decimal_test",
                        """
                                dec8\tdec16\tdec32\tdec64\tdec128\tdec256\tvalue\tts
                                \t\t\t\t\t\t1\t1970-01-02T03:46:40.000000Z
                                """);
            }
        });
    }

    @Test
    public void testDesignatedTimestampFieldWithoutUnitIsRejectedPerMessage() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                serverMain.execute("CREATE TABLE ts_no_unit (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        // an internal error is retryable, a per-message rejection is not;
                        // disabling retries keeps the assertion on the first response
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    // longColumn() sends the designated timestamp as an integer field, so it carries no unit
                    sender.table("ts_no_unit")
                            .longColumn("x", 1)
                            .longColumn("ts", MicrosTimestampDriver.floor("2024-01-03 00:00:00.000000"))
                            .atNow();
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "unsupported timestamp unit"
                    );
                    sender.reset();

                    // the rejection is per message: the table writer survives it and the next row lands
                    sender.table("ts_no_unit")
                            .longColumn("x", 2)
                            .timestampColumn("ts", MicrosTimestampDriver.floor("2024-01-01 00:00:00.000000"), ChronoUnit.MICROS)
                            .atNow();
                    sender.flush();
                }

                serverMain.awaitTable("ts_no_unit");
                serverMain.assertSql("SELECT x, ts FROM ts_no_unit", """
                        x\tts
                        2\t2024-01-01T00:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testEmptyArraysMultiDimensional() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "1024"
            )) {
                String tableName = "empty_arrays_test";
                serverMain.execute("CREATE TABLE " + tableName +
                        " (a1 double[], a2 double[][], a3 double[][][], ts TIMESTAMP)" +
                        " TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    // Test various empty array shapes
                    double[] empty1D = createDoubleArray(0);
                    double[][] empty2D = createDoubleArray(0, 0);
                    double[][][] empty3D = createDoubleArray(0, 0, 0);

                    sender.table(tableName)
                            .doubleArray("a1", empty1D)
                            .doubleArray("a2", empty2D)
                            .doubleArray("a3", empty3D)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();

                    // Test 2D array with first dimension non-zero but second dimension zero
                    double[][] partial2D = createDoubleArray(3, 0);
                    sender.table(tableName)
                            .doubleArray("a1", empty1D)
                            .doubleArray("a2", partial2D)
                            .doubleArray("a3", empty3D)
                            .at(200000000000L, ChronoUnit.MICROS);
                    sender.flush();

                    // Test 3D array with various zero dimensions
                    double[][][] partial3D_1 = createDoubleArray(2, 0, 0);
                    sender.table(tableName)
                            .doubleArray("a1", empty1D)
                            .doubleArray("a2", empty2D)
                            .doubleArray("a3", partial3D_1)
                            .at(300000000000L, ChronoUnit.MICROS);
                    double[][][] partial3D_2 = createDoubleArray(2, 3, 0);
                    sender.table(tableName)
                            .doubleArray("a1", empty1D)
                            .doubleArray("a2", empty2D)
                            .doubleArray("a3", partial3D_2)
                            .at(400000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                serverMain.awaitTxn(tableName, 3);
                serverMain.assertSql("select * from " + tableName,
                        """
                                a1\ta2\ta3\tts
                                []\t[]\t[]\t1970-01-02T03:46:40.000000Z
                                []\t[]\t[]\t1970-01-03T07:33:20.000000Z
                                []\t[]\t[]\t1970-01-04T11:20:00.000000Z
                                []\t[]\t[]\t1970-01-05T15:06:40.000000Z
                                """);
            }
        });
    }

    @Test
    public void testEmptyDoubleArray() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                String tableName = "arr_double_test";
                serverMain.execute("CREATE TABLE " + tableName + " (a1 double[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    double[] arr1d = createDoubleArray(0);

                    sender.table(tableName)
                            .doubleArray("a1", arr1d)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName,
                        """
                                a1\tts
                                []\t1970-01-02T03:46:40.000000Z
                                """);
            }
        });
    }

    @Test
    public void testEsotericArrayShapes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "1024"
            )) {
                String tableName = "esoteric_arrays_test";
                serverMain.execute("CREATE TABLE " + tableName + " (a1 double[][][], a2 double[][][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    // Test esoteric shape [1][0][1] - should be treated as [1][0][0]
                    double[][][] esoteric1 = new double[1][0][1];

                    // Test shape [2][0][5] - should be treated as [2][0][0]
                    double[][][] esoteric2 = new double[2][0][5];

                    sender.table(tableName)
                            .doubleArray("a1", esoteric1)
                            .doubleArray("a2", esoteric2)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();

                    // Test mixed zero/non-zero dimensions
                    double[][][] mixed1 = createDoubleArray(1, 0, 0);
                    double[][][] mixed2 = createDoubleArray(3, 0, 0);

                    sender.table(tableName)
                            .doubleArray("a1", mixed1)
                            .doubleArray("a2", mixed2)
                            .at(200000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                serverMain.awaitTxn(tableName, 2);
                serverMain.assertSql("select * from " + tableName,
                        """
                                a1\ta2\tts
                                []\t[]\t1970-01-02T03:46:40.000000Z
                                []\t[]\t1970-01-03T07:33:20.000000Z
                                """);
            }
        });
    }

    @Test
    public void testFlushAfterTimeout() throws Exception {
        // this is a regression test
        // there was a bug that flushes due to interval did not increase row count
        // bug scenario:
        // 1. flush to empty the local buffer
        // 2. period of inactivity
        // 3. insert a new row. this should trigger a flush due to interval flush. but it did not increase the row count so it stayed 0
        // 4. the flush() saw rowCount = 0 so it acted as noop
        // 5. every subsequent insert would trigger a flush due to interval (since the previous flush() was a noop and did not reset the timer)  but rowCount would stay 0
        // 6. nothing would be flushed and rows would keep accumulating in the buffer
        // 6. eventually the HTTP buffer would grow up to the limit and throw an exception

        // this test is to make sure that the scenario above does not happen
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                int httpPort = serverMain.getHttpServerPort();

                String confString = "http::addr=localhost:" + httpPort + ";auto_flush_rows=1;auto_flush_interval=1;";
                try (Sender sender = Sender.fromConfig(confString)) {

                    // insert a row to trigger row-based flush and reset the interval timer
                    sender.table("table")
                            .symbol("tag1", "value")
                            .timestampColumn("tcol4", 10, ChronoUnit.HOURS)
                            .atNow();

                    // wait a bit so the next insert triggers interval flush
                    Os.sleep(100);

                    // insert more rows
                    for (int i = 0; i < 9; i++) {
                        sender.table("table")
                                .symbol("tag1", "value")
                                .timestampColumn("tcol4", 10, ChronoUnit.HOURS)
                                .atNow();
                    }

                    serverMain.awaitTable("table");
                    serverMain.assertSql("select count() from 'table'", """
                            count
                            10
                            """);
                }
            }
        });
    }

    @Test
    public void testHttpWithDrop() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                int httpPort = serverMain.getHttpServerPort();

                int totalCount = 100;
                int autoFlushRows = 1000;
                String tableName = "accounts";

                try (AbstractLineHttpSender sender = new LineHttpSenderV2("localhost", httpPort, DefaultHttpClientConfiguration.INSTANCE, null, autoFlushRows, null, null, null, 127, 0, 1_000, 0, Long.MAX_VALUE)) {
                    for (int i = 0; i < totalCount; i++) {
                        // Add new symbol column with each second row
                        sender.table(tableName)
                                .symbol("balance" + i / 2, String.valueOf(i))
                                .atNow();

                        sender.flush();
                    }
                }

                for (int i = 0; i < 10; i++) {
                    serverMain.execute("drop table " + tableName);
                    assertSql(serverMain.getEngine(), "SELECT count() from tables() where table_name='" + tableName + "'", "count\n0\n");
                    serverMain.execute("create table " + tableName + " (" +
                            "balance1 symbol capacity 16, " +
                            "balance10 symbol capacity 16, " +
                            "timestamp timestamp)" +
                            " timestamp(timestamp) partition by DAY WAL " +
                            " dedup upsert keys (balance1, balance10, timestamp)");
                    assertSql(serverMain.getEngine(), "SELECT count() FROM (table_columns('Accounts')) WHERE upsertKey=true AND ( column = 'timestamp' )", """
                            count
                            1
                            """);
                    Os.sleep(10);
                }
            }
        });
    }

    @Test
    public void testIlpWithHttpContextPath() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048",
                    PropertyKey.HTTP_CONTEXT_WEB_CONSOLE.getEnvVarName(), "context1"
            )) {
                String tableName = "h2o_feet";
                int count = 9250;

                sendIlp(tableName, count, serverMain);

                serverMain.awaitTxn(tableName, 2);
                serverMain.assertSql("SELECT count() FROM h2o_feet", "count\n" + count + "\n");
                serverMain.assertSql("SELECT sum(water_level) FROM h2o_feet", "sum\n" + (count * (count - 1) / 2) + "\n");
            }
        });
    }

    @Test
    public void testInsertBinaryToOtherColumns() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "binary_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x SYMBOL, y varchar, a1 DOUBLE," +
                        " ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .protocolVersion(PROTOCOL_VERSION_V2)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    // insert binary double to symbol column
                    sender.table(tableName)
                            .stringColumn("y", "ystr")
                            .doubleColumn("x", 9991.0)
                            .doubleColumn("a1", 1)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                    serverMain.awaitTxn(tableName, 1);
                    serverMain.assertSql("select * from " + tableName,
                            """
                                    x\ty\ta1\tts
                                    9991.0\tystr\t1.0\t1970-01-02T03:46:40.000000Z
                                    """);

                    // insert binary double to string column
                    try {
                        sender.table(tableName)
                                .symbol("x", "x1")
                                .doubleColumn("y", 9999.0)
                                .doubleColumn("a1", 1)
                                .at(100000000000L, ChronoUnit.MICROS);
                        sender.flush();
                        Assert.fail();
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), " cast error from protocol type: FLOAT to column type: VARCHAR");
                    }
                    sender.reset();

                    // insert string column to double
                    try {
                        sender.table(tableName)
                                .symbol("x", "x1")
                                .stringColumn("y", "ystr")
                                .stringColumn("a1", "11.u")
                                .at(100000000000L, ChronoUnit.MICROS);
                        sender.flush();
                        Assert.fail();
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), " cast error from protocol type: STRING to column type: DOUBLE");
                    }
                    sender.reset();

                    // insert array column to double
                    try {
                        sender.table(tableName)
                                .symbol("x", "x1")
                                .stringColumn("y", "ystr")
                                .doubleArray("a1", new double[]{1.0, 2.0})
                                .at(100000000000L, ChronoUnit.MICROS);
                        sender.flush();
                        Assert.fail();
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), " cast error from protocol type: ARRAY to column type: DOUBLE");
                    }
                }

                // send text double to symbol column
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .protocolVersion(PROTOCOL_VERSION_V1)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table(tableName)
                            .stringColumn("y", "ystr")
                            .doubleColumn("x", 9999.0)
                            .doubleColumn("a1", 1)
                            .at(100000000001L, ChronoUnit.MICROS);

                    try (DirectUtf8Sink sink = new DirectUtf8Sink(128)) {
                        for (int i = 0; i < 10; i++) {
                            sink.clear();
                            double v = 10000 + i;
                            sink.put(tableName).put(' ').put("x=");
                            if (i % 2 == 0) {
                                Numbers.append(sink, v);
                            } else {
                                putDouble(sink, v);
                            }
                            double a2 = 2 + i;
                            sink.put(",y=\"ystr\",a1=");
                            if (i % 2 != 0) {
                                Numbers.append(sink, a2);
                            } else {
                                putDouble(sink, a2);
                            }
                            long ts = 100000000002000L + i * 1000;
                            sink.put(" ").put(ts).put('\n');
                            ((AbstractLineHttpSender) sender).putRawMessage(sink);
                        }
                    }

                    sender.flush();
                    serverMain.awaitTxn(tableName, 2);

                    serverMain.assertSql("select * from " + tableName,
                            """
                                    x\ty\ta1\tts
                                    9991.0\tystr\t1.0\t1970-01-02T03:46:40.000000Z
                                    9999.0\tystr\t1.0\t1970-01-02T03:46:40.000001Z
                                    10000.0\tystr\t2.0\t1970-01-02T03:46:40.000002Z
                                    10001.0\tystr\t3.0\t1970-01-02T03:46:40.000003Z
                                    10002.0\tystr\t4.0\t1970-01-02T03:46:40.000004Z
                                    10003.0\tystr\t5.0\t1970-01-02T03:46:40.000005Z
                                    10004.0\tystr\t6.0\t1970-01-02T03:46:40.000006Z
                                    10005.0\tystr\t7.0\t1970-01-02T03:46:40.000007Z
                                    10006.0\tystr\t8.0\t1970-01-02T03:46:40.000008Z
                                    10007.0\tystr\t9.0\t1970-01-02T03:46:40.000009Z
                                    10008.0\tystr\t10.0\t1970-01-02T03:46:40.000010Z
                                    10009.0\tystr\t11.0\t1970-01-02T03:46:40.000011Z
                                    """);
                }
            }
        });
    }

    @Test
    public void testInsertDecimalCreateColumnAutomatically() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                String tableName = "decimal_test";
                serverMain.execute("CREATE TABLE " + tableName + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table(tableName)
                            .decimalColumn("a", Decimal256.fromLong(12345, 2))
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "decimal columns cannot be created automatically"
                    );
                }
            }
        });
    }

    @Test
    public void testInsertDecimalCreateTableAutomatically() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("decimal_test")
                            .decimalColumn("a", Decimal256.fromLong(12345, 2))
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "decimal columns must be created manually: a"
                    );
                }
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatBasic() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "decimal_text_test";
                serverMain.execute("CREATE TABLE " + tableName + " (price DECIMAL(10, 2), quantity DECIMAL(15, 4), " +
                        "rate DECIMAL(8, 5), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Basic positive decimal
                    sender.table(tableName)
                            .decimalColumn("price", "123.45")
                            .decimalColumn("quantity", "100.0000")
                            .decimalColumn("rate", "0.12345")
                            .at(100000000000L, ChronoUnit.MICROS);

                    // Negative decimal
                    sender.table(tableName)
                            .decimalColumn("price", "-45.67")
                            .decimalColumn("quantity", "-10.5000")
                            .decimalColumn("rate", "-0.00001")
                            .at(100000000001L, ChronoUnit.MICROS);

                    // Small values
                    sender.table(tableName)
                            .decimalColumn("price", "0.01")
                            .decimalColumn("quantity", "0.0001")
                            .decimalColumn("rate", "0.00000")
                            .at(100000000002L, ChronoUnit.MICROS);

                    // Integer strings (no decimal point)
                    sender.table(tableName)
                            .decimalColumn("price", "999")
                            .decimalColumn("quantity", "42")
                            .decimalColumn("rate", "1")
                            .at(100000000003L, ChronoUnit.MICROS);

                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName, """
                        price\tquantity\trate\tts
                        123.45\t100.0000\t0.12345\t1970-01-02T03:46:40.000000Z
                        -45.67\t-10.5000\t-0.00001\t1970-01-02T03:46:40.000001Z
                        0.01\t0.0001\t0.00000\t1970-01-02T03:46:40.000002Z
                        999.00\t42.0000\t1.00000\t1970-01-02T03:46:40.000003Z
                        """);
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatEdgeCases() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "decimal_edge_test";
                serverMain.execute("CREATE TABLE " + tableName + " (value DECIMAL(20, 10), " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Explicit positive sign
                    sender.table(tableName)
                            .decimalColumn("value", "+123.456")
                            .at(100000000000L, ChronoUnit.MICROS);

                    // Leading zeros
                    sender.table(tableName)
                            .decimalColumn("value", "000123.450000")
                            .at(100000000001L, ChronoUnit.MICROS);

                    // Very small value
                    sender.table(tableName)
                            .decimalColumn("value", "0.0000000001")
                            .at(100000000002L, ChronoUnit.MICROS);

                    // Zero with decimal point
                    sender.table(tableName)
                            .decimalColumn("value", "0.0")
                            .at(100000000003L, ChronoUnit.MICROS);

                    // Just zero
                    sender.table(tableName)
                            .decimalColumn("value", "0")
                            .at(100000000004L, ChronoUnit.MICROS);

                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName, """
                        value\tts
                        123.4560000000\t1970-01-02T03:46:40.000000Z
                        123.4500000000\t1970-01-02T03:46:40.000001Z
                        0.0000000001\t1970-01-02T03:46:40.000002Z
                        0.0000000000\t1970-01-02T03:46:40.000003Z
                        0.0000000000\t1970-01-02T03:46:40.000004Z
                        """);
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatEquivalence() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "decimal_equiv_test";
                serverMain.execute("CREATE TABLE " + tableName + " (text_format DECIMAL(10, 3), binary_format DECIMAL(10, 3), " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Test various values sent via both text and binary formats
                    sender.table(tableName)
                            .decimalColumn("text_format", "123.450")
                            .decimalColumn("binary_format", Decimal256.fromLong(123450, 3))
                            .at(100000000000L, ChronoUnit.MICROS);

                    sender.table(tableName)
                            .decimalColumn("text_format", "-45.670")
                            .decimalColumn("binary_format", Decimal256.fromLong(-45670, 3))
                            .at(100000000001L, ChronoUnit.MICROS);

                    sender.table(tableName)
                            .decimalColumn("text_format", "0.001")
                            .decimalColumn("binary_format", Decimal256.fromLong(1, 3))
                            .at(100000000002L, ChronoUnit.MICROS);

                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);
                // Both columns should have identical values
                serverMain.assertSql("select * from " + tableName, """
                        text_format\tbinary_format\tts
                        123.450\t123.450\t1970-01-02T03:46:40.000000Z
                        -45.670\t-45.670\t1970-01-02T03:46:40.000001Z
                        0.001\t0.001\t1970-01-02T03:46:40.000002Z
                        """);
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatInvalidChars() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Test invalid characters
                    try {
                        sender.table("test").decimalColumn("value", "abc");
                        Assert.fail("Letters should throw exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "Failed to parse sent decimal value");
                    }
                    sender.reset();

                    // Test multiple dots
                    try {
                        sender.table("test").decimalColumn("value", "12.34.56");
                        Assert.fail("Multiple dots should throw exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "Failed to parse sent decimal value");
                    }
                    sender.reset();

                    // Test multiple signs
                    try {
                        sender.table("test").decimalColumn("value", "+-123");
                        Assert.fail("Multiple signs should throw exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "Failed to parse sent decimal value");
                    }
                    sender.reset();

                    // Test special characters
                    try {
                        sender.table("test").decimalColumn("value", "12$34");
                        Assert.fail("Special characters should throw exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "Failed to parse sent decimal value");
                    }
                }
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatInvalidEmpty() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    try {
                        sender.table("test").decimalColumn("value", "");
                        Assert.fail("Empty string should throw exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "Failed to parse sent decimal value");
                    }
                }
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatInvalidExponent() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Test invalid exponent
                    try {
                        sender.table("test").decimalColumn("value", "1.23eABC");
                        Assert.fail("Invalid exponent should throw exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "Failed to parse sent decimal value");
                    }
                    sender.reset();

                    // Test incomplete exponent
                    try {
                        sender.table("test").decimalColumn("value", "1.23e");
                        Assert.fail("Incomplete exponent should throw exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "Failed to parse sent decimal value");
                    }
                }
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatPrecisionOverflow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "decimal_overflow_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x DECIMAL(6, 3), " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Value that exceeds column precision (6 digits total, 3 after decimal)
                    // 1000.000 has 7 digits precision, should be rejected
                    sender.table(tableName)
                            .decimalColumn("x", "1000.000")
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "is out bounds of column type: DECIMAL(6,3)");

                    sender.reset();
                    // Another value that exceeds precision
                    sender.table(tableName)
                            .decimalColumn("x", "12345.678")
                            .at(100000000001L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "is out bounds of column type: DECIMAL(6,3)");
                }
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatScientificNotation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "decimal_scientific_test";
                serverMain.execute("CREATE TABLE " + tableName + " (large DECIMAL(15, 2), small DECIMAL(20, 15), " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Scientific notation with positive exponent
                    sender.table(tableName)
                            .decimalColumn("large", "1.23e5")
                            .decimalColumn("small", "1.23e-10")
                            .at(100000000000L, ChronoUnit.MICROS);

                    // Scientific notation with uppercase E
                    sender.table(tableName)
                            .decimalColumn("large", "4.56E3")
                            .decimalColumn("small", "4.56E-8")
                            .at(100000000001L, ChronoUnit.MICROS);

                    // Negative value with scientific notation
                    sender.table(tableName)
                            .decimalColumn("large", "-9.99e2")
                            .decimalColumn("small", "-1.5e-12")
                            .at(100000000002L, ChronoUnit.MICROS);

                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName, """
                        large\tsmall\tts
                        123000.00\t0.000000000123000\t1970-01-02T03:46:40.000000Z
                        4560.00\t0.000000045600000\t1970-01-02T03:46:40.000001Z
                        -999.00\t-0.000000000001500\t1970-01-02T03:46:40.000002Z
                        """);
            }
        });
    }

    @Test
    public void testInsertDecimalTextFormatTrailingZeros() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "decimal_trailing_test";
                serverMain.execute("CREATE TABLE " + tableName + " (value1 DECIMAL(10, 3), value2 DECIMAL(12, 5), " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    // Trailing zeros should be preserved in scale
                    sender.table(tableName)
                            .decimalColumn("value1", "100.000")
                            .decimalColumn("value2", "50.00000")
                            .at(100000000000L, ChronoUnit.MICROS);

                    sender.table(tableName)
                            .decimalColumn("value1", "1.200")
                            .decimalColumn("value2", "0.12300")
                            .at(100000000001L, ChronoUnit.MICROS);

                    sender.table(tableName)
                            .decimalColumn("value1", "0.100")
                            .decimalColumn("value2", "0.00100")
                            .at(100000000002L, ChronoUnit.MICROS);

                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName, """
                        value1\tvalue2\tts
                        100.000\t50.00000\t1970-01-02T03:46:40.000000Z
                        1.200\t0.12300\t1970-01-02T03:46:40.000001Z
                        0.100\t0.00100\t1970-01-02T03:46:40.000002Z
                        """);
            }
        });
    }

    @Test
    public void testInsertDecimals() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                String tableName = "simple_decimal_test";
                serverMain.execute("CREATE TABLE " + tableName + " (a DECIMAL(9, 0), b DECIMAL(9, 3), " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();

                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()
                ) {
                    sender.table(tableName)
                            .decimalColumn("a", Decimal256.fromLong(12345, 0))
                            .decimalColumn("b", Decimal256.fromLong(12345, 2))
                            .at(100000000000L, ChronoUnit.MICROS);

                    // Decimal without rescale
                    sender.table(tableName)
                            .decimalColumn("a", Decimal256.NULL_VALUE)
                            .decimalColumn("b", Decimal256.fromLong(123456, 3))
                            .at(100000000001L, ChronoUnit.MICROS);

                    // Integers -> Decimal
                    sender.table(tableName)
                            .longColumn("a", 42)
                            .longColumn("b", 42)
                            .at(100000000002L, ChronoUnit.MICROS);

                    // Strings -> Decimal without rescale
                    sender.table(tableName)
                            .stringColumn("a", "42")
                            .stringColumn("b", "42.123")
                            .at(100000000003L, ChronoUnit.MICROS);

                    // Strings -> Decimal with rescale
                    sender.table(tableName)
                            .stringColumn("a", "42.0")
                            .stringColumn("b", "42.1")
                            .at(100000000004L, ChronoUnit.MICROS);

                    // Doubles -> Decimal
                    sender.table(tableName)
                            .doubleColumn("a", 42d)
                            .doubleColumn("b", 42.1d)
                            .at(100000000005L, ChronoUnit.MICROS);

                    // NaN/Inf Doubles -> Decimal
                    sender.table(tableName)
                            .doubleColumn("a", Double.NaN)
                            .doubleColumn("b", Double.POSITIVE_INFINITY)
                            .at(100000000006L, ChronoUnit.MICROS);
                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName, """
                        a\tb\tts
                        12345\t123.450\t1970-01-02T03:46:40.000000Z
                        \t123.456\t1970-01-02T03:46:40.000001Z
                        42\t42.000\t1970-01-02T03:46:40.000002Z
                        42\t42.123\t1970-01-02T03:46:40.000003Z
                        42\t42.100\t1970-01-02T03:46:40.000004Z
                        42\t42.100\t1970-01-02T03:46:40.000005Z
                        \t\t1970-01-02T03:46:40.000006Z
                        """);
            }
        });
    }

    @Test
    public void testInsertDoubleArray() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                String tableName = "arr_double_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x SYMBOL, y SYMBOL, l1 LONG, " +
                        "a1 DOUBLE[][][], a2 DOUBLE[][][], a3 DOUBLE[][][], a4 DOUBLE[][][], " +
                        "b1 DOUBLE[], b2 DOUBLE[][], b3 DOUBLE[][][], " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build();
                     DoubleArray a1 = new DoubleArray(2, 2, 2);
                     DoubleArray a2 = new DoubleArray(2, 2, 2).set(99.0, 0, 1, 0).set(100.0, 1, 1, 1);
                     DoubleArray a3 = new DoubleArray(2, 2, 2).setAll(101);
                     DoubleArray a4 = new DoubleArray(100_000_000, 100_000_000, 0).setAll(0)
                ) {
                    // array.append() appends in a circular fashion, wrapping around to start from the end.
                    // We deliberately append two more than the length of the array, to test this behavior.
                    // The intended use is to fill it up exactly, then for the next row just continue
                    // filling up with new data.
                    for (int i = 0; i < 10; i++) {
                        a1.append(i);
                    }
                    double[] arr1d = createDoubleArray(5);
                    double[][] arr2d = createDoubleArray(2, 3);
                    double[][][] arr3d = createDoubleArray(1, 2, 3);

                    sender.table(tableName)
                            .symbol("x", "42i")
                            .symbol("y", "[6f1.0,2.5,3.0,4.5,5.0]")  // ensuring no array parsing for symbol
                            .longColumn("l1", 23452345)
                            .doubleArray("a1", a1)
                            .doubleArray("a2", a2)
                            .doubleArray("a3", a3)
                            .doubleArray("a4", a4)
                            .doubleArray("b1", arr1d)
                            .doubleArray("b2", arr2d)
                            .doubleArray("b3", arr3d)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName, """
                        x\ty\tl1\ta1\ta2\ta3\ta4\tb1\tb2\tb3\tts
                        42i\t[6f1.0,2.5,3.0,4.5,5.0]\t23452345\t\
                        [[[8.0,9.0],[2.0,3.0]],[[4.0,5.0],[6.0,7.0]]]\t\
                        [[[0.0,0.0],[99.0,0.0]],[[0.0,0.0],[0.0,100.0]]]\t\
                        [[[101.0,101.0],[101.0,101.0]],[[101.0,101.0],[101.0,101.0]]]\t\
                        []\t\
                        [1.0,2.0,3.0,4.0,5.0]\t\
                        [[1.0,2.0,3.0],[2.0,4.0,6.0]]\t\
                        [[[1.0,2.0,3.0],[2.0,4.0,6.0]]]\t\
                        1970-01-02T03:46:40.000000Z
                        """);
            }
        });
    }

    @Test
    public void testInsertInvalidArrayDims() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "arr_exception_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x SYMBOL, a1 DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .protocolVersion(PROTOCOL_VERSION_V2)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table(tableName)
                            .symbol("x", "42i")
                            .doubleArray("a1", (double[][]) createDoubleArray(2, 2))
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "ast error from protocol type: DOUBLE[][] to column type: DOUBLE[]");
                }

            }
        });
    }

    @Test
    public void testInsertInvalidDecimals() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "decimal_exception_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x DECIMAL(6, 3), y DECIMAL(76, 73), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();

                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        .retryTimeoutMillis(0)
                        .protocolVersion(PROTOCOL_VERSION_V3)
                        .build()) {
                    // Integers out of bound (with scaling, 1234 becomes 1234.000 which have a precision of 7).
                    sender.table(tableName)
                            .longColumn("x", 1234)
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "line protocol value: 1234 is out bounds of column type: DECIMAL(6,3)");

                    sender.reset();
                    // Integers overbound during the rescale process.
                    sender.table(tableName)
                            .longColumn("y", 12345)
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "line protocol value: 12345 is out bounds of column type: DECIMAL(76,73)");

                    sender.reset();
                    // Floating points with a scale greater than expected.
                    sender.table(tableName)
                            .doubleColumn("x", 1.2345d)
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "value error: converting 1.2345 to DECIMAL(6,3) will result in loss of precision");

                    sender.reset();
                    // Floating points with a precision greater than expected.
                    sender.table(tableName)
                            .doubleColumn("x", 12345.678d)
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "value error: converting 12345.678 to DECIMAL(6,3) will result in loss of precision");

                    sender.reset();
                    // String that is not a valid decimal.
                    sender.table(tableName)
                            .stringColumn("x", "abc")
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "value error: abc cannot be converted to column type: DECIMAL(6,3)");

                    sender.reset();
                    // String that has a too big precision.
                    sender.table(tableName)
                            .stringColumn("x", "1E8")
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "value error: 1E8 cannot be converted to column type: DECIMAL(6,3)");

                    sender.reset();
                    // Decimal with a too big precision.
                    sender.table(tableName)
                            .decimalColumn("x", Decimal256.fromLong(12345678, 3))
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "12345.678 is out bounds of column type: DECIMAL(6,3)");

                    sender.reset();
                    // Decimal with a too big precision when scaled.
                    sender.table(tableName)
                            .decimalColumn("y", Decimal256.fromLong(12345, 0))
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "12345 is out bounds of column type: DECIMAL(76,73)");

                    sender.reset();
                    // Decimal mustn't lose precision when scaled.
                    sender.table(tableName)
                            .decimalColumn("x", Decimal256.fromLong(123456, 4))
                            .at(100000000000L, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "converting 12.3456 to DECIMAL(6,3) will result in loss of precision");
                }
            }
        });
    }

    @Test
    public void testInsertLargeArray() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "arr_large_test";
                serverMain.execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, arr DOUBLE[])" +
                        " TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we'll flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    double[] arr = createDoubleArray(10_000_000);
                    sender.table(tableName)
                            .doubleArray("arr", arr)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);

                serverMain.assertSql(
                        "SELECT ts, arr[1] arr0, arr[10_000] arr4, arr[1_000_000] arr6, arr[10_000_000] arr7" +
                                " FROM " + tableName,
                        """
                                ts\tarr0\tarr4\tarr6\tarr7
                                1970-01-02T03:46:40.000000Z\t1.0\t10000.0\t1000000.0\t1.0E7
                                """);
            }
        });
    }

    @Test
    @Ignore("as of now only double arrays are supported")
    public void testInsertLongArray() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                String tableName = "arr_long_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x SYMBOL, y SYMBOL, l1 LONG, " +
                        "a1 LONG[][][], a2 LONG[][][], a3 LONG[][][], a4 LONG[][][], " +
                        "b1 LONG[], b2 LONG[][], b3 LONG[][][], " +
                        "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build();
                     LongArray a1 = new LongArray(2, 2, 2);
                     LongArray a2 = new LongArray(2, 2, 2).set(99L, 0, 1, 0).set(100L, 1, 1, 1);
                     LongArray a3 = new LongArray(2, 2, 2).setAll(101);
                     LongArray a4 = new LongArray(100_000_000, 100_000_000, 0)
                ) {
                    // array.append() appends in a circular fashion, wrapping around to start from the end.
                    // We deliberately append two more than the length of the array, to test this behavior.
                    // The intended use is to fill it up exactly, then for the next row just continue
                    // filling up with new data.
                    for (int i = 0; i < 10; i++) {
                        a1.append(i);
                    }

                    long[] arr1d = createLongArray(5);
                    long[][] arr2d = createLongArray(2, 3);
                    long[][][] arr3d = createLongArray(1, 2, 3);
                    sender.table(tableName)
                            .symbol("x", "42i")
                            .symbol("y", "[6f1.0,2.5,3.0,4.5,5.0]")  // ensuring no array parsing for symbol
                            .longColumn("l1", 23452345)
                            .longArray("a1", a1)
                            .longArray("a2", a2)
                            .longArray("a3", a3)
                            .longArray("a4", a4)
                            .longArray("b1", arr1d)
                            .longArray("b2", arr2d)
                            .longArray("b3", arr3d)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);

                serverMain.assertSql("select * from " + tableName, """
                        x\ty\tl1\ta1\ta2\ta3\ta4\tb1\tb2\tb3\tts
                        42i\t[6f1.0,2.5,3.0,4.5,5.0]\t23452345\t\
                        [[[8,9],[2,3]],[[4,5],[6,7]]]\t\
                        [[[0,0],[99,0]],[[0,0],[0,100]]]\t\
                        [[[101,101],[101,101]],[[101,101],[101,101]]]\t\
                        []\t\
                        [1,2,3,4,5]\t\
                        [[1,2,3],[2,4,6]]\t\
                        [[[1,2,3],[2,4,6]]]\t\
                        1970-01-02T03:46:40.000000Z
                        """);
            }
        });
    }

    @Test
    public void testInsertNullArray() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "arr_nullable_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x SYMBOL, l1 LONG, a1 DOUBLE[], " +
                        "a2 DOUBLE[][], a3 DOUBLE[][][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .protocolVersion(PROTOCOL_VERSION_V2)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table(tableName)
                            .symbol("x", "42i")
                            .longColumn("l1", 123098948)
                            .doubleArray("a1", (double[]) null)
                            .doubleArray("a2", (double[][]) null)
                            .doubleArray("a3", (double[][][]) null)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }

                serverMain.awaitTxn(tableName, 1);

                serverMain.assertSql("select * from " + tableName,
                        """
                                x\tl1\ta1\ta2\ta3\tts
                                42i\t123098948\tnull\tnull\tnull\t1970-01-02T03:46:40.000000Z
                                """);
            }
        });
    }

    @Test
    public void testInsertSimpleDouble() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "512"
            )) {
                String tableName = "simple_double_test";
                serverMain.execute("CREATE TABLE " + tableName + " (x SYMBOL, y SYMBOL, l1 LONG, " +
                        "a double, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTxn(tableName, 0);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table(tableName)
                            .symbol("x", "42i")
                            .symbol("y", "[6f1.0,2.5,3.0,4.5,5.0]")
                            .longColumn("l1", 23452345)
                            .doubleColumn("a", 1.0)
                            .at(100000000000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("select * from " + tableName, """
                        x\ty\tl1\ta\tts
                        42i\t[6f1.0,2.5,3.0,4.5,5.0]\t23452345\t1.0\t1970-01-02T03:46:40.000000Z
                        """);
            }
        });
    }

    @Test
    public void testInsertWithIlpHttp() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "h2o_feet";
                int count = 9250;

                sendIlp(tableName, count, serverMain);

                serverMain.awaitTxn(tableName, 2);
                serverMain.assertSql("SELECT count() FROM h2o_feet", "count\n" + count + "\n");
                serverMain.assertSql("SELECT sum(water_level) FROM h2o_feet", "sum\n" + (count * (count - 1) / 2) + "\n");
            }
        });
    }

    @Test
    public void testInsertWithIlpHttpServerKeepAliveOff() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048",
                    PropertyKey.HTTP_SERVER_KEEP_ALIVE.getEnvVarName(), "false"
            )) {
                String tableName = "h2o_feet";
                int count = 9250;

                sendIlp(tableName, count, serverMain);

                serverMain.awaitTxn(tableName, 2);
                serverMain.assertSql("SELECT count() FROM h2o_feet", "count\n" + count + "\n");
                serverMain.assertSql("SELECT sum(water_level) FROM h2o_feet", "sum\n" + (count * (count - 1) / 2) + "\n");
            }
        });
    }

    @Test
    public void testInsertWithIlpHttp_varcharColumn() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                String tableName = "h2o_feet";
                serverMain.execute("create table " + tableName + " (async symbol, location symbol, level varchar, water_level long, ts timestamp) timestamp(ts) partition by DAY WAL");

                int count = 10;

                String fullString = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                        .build()
                ) {
                    for (int i = 0; i < count; i++) {
                        sender.table(tableName)
                                .symbol("async", "true")
                                .symbol("location", "santa_monica")
                                .stringColumn("level", fullString.substring(0, i % 10 + 10))
                                .longColumn("water_level", i)
                                .atNow();
                    }
                    sender.flush();
                }
                StringBuilder expectedString = new StringBuilder("level\n");
                for (int i = 0; i < count; i++) {
                    expectedString.append(fullString, 0, i % 10 + 10).append('\n');
                }

                serverMain.awaitTxn(tableName, 1);
                serverMain.assertSql("SELECT level FROM h2o_feet", expectedString.toString());
            }
        });
    }

    @Test
    public void testLargeBatchWriteToNewTableAfterRename() throws Exception {
        // This test verifies that when a table is renamed after the ILP cache
        // is populated (via an initial flush), subsequent large batch flushes
        // on the same connection write to the new table.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                String tableName = "batch_data";
                String renamedTableName = "batch_data_old";
                int batchSize = 100_000;

                // Create the initial table
                serverMain.execute("CREATE TABLE " + tableName + " (" +
                        "sensor symbol, " +
                        "temperature double, " +
                        "ts timestamp" +
                        ") TIMESTAMP(ts) PARTITION BY DAY WAL");

                int port = serverMain.getHttpServerPort();

                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .retryTimeoutMillis(0) // Disable automatic retries
                        .build()
                ) {
                    // First flush to populate the cache
                    sender.table(tableName)
                            .symbol("sensor", "init")
                            .doubleColumn("temperature", 0.0)
                            .at(1L, ChronoUnit.NANOS);
                    sender.flush();

                    // Wait for initial data to be committed
                    serverMain.awaitTable(tableName);
                    serverMain.assertSql("SELECT count() FROM " + tableName, "count\n1\n");

                    // Now rename the table
                    serverMain.execute("RENAME TABLE " + tableName + " TO " + renamedTableName);

                    // Create a new table with the original name
                    serverMain.execute("CREATE TABLE " + tableName + " (" +
                            "sensor symbol, " +
                            "temperature double, " +
                            "ts timestamp" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL");

                    // Build a large batch and flush. The error can occur either during
                    // batch building (auto-flush when buffer fills) or during explicit flush.
                    for (int i = 0; i < batchSize; i++) {
                        sender.table(tableName)
                                .symbol("sensor", "sensor_" + (i % 100))
                                .doubleColumn("temperature", 20.0 + (i % 30))
                                .at(1000000000L + i, ChronoUnit.NANOS);
                    }
                    sender.flush();
                }

                // The renamed table should only have the initial row (1 row)
                // The large batch should have been rejected entirely
                serverMain.assertSql("SELECT count() FROM " + renamedTableName, "count\n1\n");

                // Wait for WAL to apply
                serverMain.awaitTable(tableName);

                // Verify the retry succeeded with all rows
                serverMain.assertSql("SELECT count() FROM " + tableName, "count\n" + batchSize + "\n");
            }
        });
    }

    @Test
    public void testLineHttpDisabled() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    LINE_HTTP_ENABLED.getEnvVarName(), "false"
            )) {
                int httpPort = serverMain.getHttpServerPort();

                int totalCount = 1_000;
                try (AbstractLineHttpSender sender = new LineHttpSenderV2("localhost", httpPort, DefaultHttpClientConfiguration.INSTANCE, null, 100_000, null, null, null, 127, 0, 1_000, 0, Long.MAX_VALUE)) {
                    for (int i = 0; i < totalCount; i++) {
                        sender.table("table")
                                .longColumn("lcol1", i)
                                .atNow();
                    }
                    try {
                        sender.flush();
                        Assert.fail("Expected exception");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "http-status=405");
                        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: HTTP endpoint does not support ILP.");
                    }
                }
            }
        });
    }

    @Test
    public void testMicroDesignatedTimestampOutOfRangeIsRejectedPerMessage() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.execute("CREATE TABLE tab (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        // an internal error is retryable, a per-message rejection is not;
                        // disabling retries keeps the assertion on the first response
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    // 10000-01-01 is past the 9999-12-31 ceiling of a micros designated timestamp, yet far
                    // below the nanos ceiling, so a guard keyed on CommonUtils.MAX_TIMESTAMP alone lets it
                    // through to the writer
                    long outOfRange = Micros.YEAR_10000;

                    // the designated timestamp arrives as the line timestamp
                    sender.table("tab")
                            .longColumn("x", 1)
                            .at(outOfRange, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "designated timestamp beyond 9999-12-31 is not allowed"
                    );
                    sender.reset();

                    // the designated timestamp arrives as a named field, not as the line timestamp
                    sender.table("tab")
                            .longColumn("x", 2)
                            .timestampColumn("ts", outOfRange, ChronoUnit.MICROS)
                            .atNow();
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "designated timestamp beyond 9999-12-31 is not allowed"
                    );
                    sender.reset();

                    // the rejection is per message: the table writer survives it and the next row lands
                    long inRange = MicrosTimestampDriver.floor("2024-01-01 00:00:00.000000");
                    sender.table("tab")
                            .longColumn("x", 3)
                            .at(inRange, ChronoUnit.MICROS);
                    sender.flush();
                }

                serverMain.awaitTable("tab");
                serverMain.assertSql("SELECT ts, x FROM tab", """
                        ts\tx
                        2024-01-01T00:00:00.000000Z\t3
                        """);
            }
        });
    }

    @Test
    public void testNegativeDesignatedTimestampDoesNotRetry() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .retryTimeoutMillis(Integer.MAX_VALUE) // high-enoung value so the test times out if retry is attempted
                        .build()
                ) {
                    sender.table("tab")
                            .longColumn("l", 1) // filler
                            .at(-1, ChronoUnit.MICROS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "error in line 1: table: tab, timestamp: -1; designated timestamp before 1970-01-01 is not allowed"
                    );
                }
            }
        });
    }

    @Test
    public void testRestrictedCreateColumnsError() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048",
                    PropertyKey.LINE_AUTO_CREATE_NEW_COLUMNS.getEnvVarName(), "false"
            )) {
                serverMain.execute("create table ex_tbl(b byte, s short, f float, d double, str string, sym symbol, tss timestamp, " +
                        "i int, l long, ip ipv4, g geohash(4c), ts timestamp) timestamp(ts) partition by DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    sender.table("ex_tbl")
                            .symbol("a3", "3")
                            .at(1222233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl, column: a3 does not exist, creating new columns is disabled"
                    );
                    sender.reset();

                    sender.table("ex_tbl2")
                            .doubleColumn("d", 2)
                            .at(1222233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl2; table does not exist, cannot create table, creating new columns is disabled"
                    );
                }
            }
        });
    }

    @Test
    public void testRestrictedCreateTableError() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048",
                    PropertyKey.LINE_AUTO_CREATE_NEW_COLUMNS.getEnvVarName(), "false",
                    PropertyKey.LINE_AUTO_CREATE_NEW_TABLES.getEnvVarName(), "false"
            )) {
                serverMain.execute("create table ex_tbl(b byte, s short, f float, d double, str string, sym symbol, tss timestamp, " +
                        "i int, l long, ip ipv4, g geohash(4c), ts timestamp) timestamp(ts) partition by DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    sender.table("ex_tbl")
                            .symbol("a3", "2")
                            .at(1222233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl, column: a3 does not exist, creating new columns is disabled"
                    );
                    sender.reset();

                    sender.table("ex_tbl2")
                            .doubleColumn("d", 2)
                            .at(1222233456L, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "error in line 1: table: ex_tbl2; table does not exist, creating new tables is disabled"
                    );
                }
            }
        });
    }

    @Test
    public void testSenderWritesToCorrectTableAfterDropAndRecreate() throws Exception {
        // A WAL drop keeps the dropped token in the registry under its directory name until the
        // table is purged, so the connection's cached writer must not be taken for the live table.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                String tableName = "sensor_data";
                String ddl = "CREATE TABLE " + tableName + " (sensor SYMBOL, temperature DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL";
                serverMain.execute(ddl);

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table(tableName).symbol("sensor", "temp_1").doubleColumn("temperature", 25.5).at(1000000000L, ChronoUnit.NANOS);
                    sender.flush();
                    serverMain.awaitTable(tableName);
                    serverMain.assertSql("SELECT sensor FROM " + tableName, "sensor\ntemp_1\n");

                    // the same connection writes to the re-created table
                    serverMain.execute("DROP TABLE " + tableName);
                    serverMain.execute(ddl);
                    sender.table(tableName).symbol("sensor", "temp_2").doubleColumn("temperature", 30.0).at(2000000000L, ChronoUnit.NANOS);
                    sender.flush();
                    serverMain.awaitTable(tableName);
                    serverMain.assertSql("SELECT sensor FROM " + tableName, "sensor\ntemp_2\n");

                    // the same connection auto-creates a dropped table
                    serverMain.execute("DROP TABLE " + tableName);
                    sender.table(tableName).symbol("sensor", "temp_3").doubleColumn("temperature", 35.0).at(3000000000L, ChronoUnit.NANOS);
                    sender.flush();
                    serverMain.awaitTable(tableName);
                    serverMain.assertSql("SELECT sensor FROM " + tableName, "sensor\ntemp_3\n");
                }
            }
        });
    }

    /**
     * Verifies that after renaming a table and creating a new table with the original name,
     * an existing Sender instance correctly writes to the NEW table (not the renamed one).
     * <p>
     * The LineHttpTudCache validates cached TableTokens on each lookup and invalidates
     * stale entries, allowing the sender to discover and use the new table.
     * <p>
     * Scenario:
     * 1. Create table "sensor_data"
     * 2. Sender starts sending to "sensor_data" (caches TableToken with id=X)
     * 3. Rename "sensor_data" to "sensor_data_old"
     * 4. Create new "sensor_data" table (gets new TableToken with id=Y)
     * 5. Same Sender sends to "sensor_data"
     * 6. Cache detects stale token, invalidates it, and resolves new table
     * 7. Data correctly goes to new "sensor_data" table
     */
    @Test
    public void testSenderWritesToCorrectTableAfterRenameAndRecreate() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                String tableName = "sensor_data";
                String renamedTableName = "sensor_data_old";

                // Create the initial table
                serverMain.execute("CREATE TABLE " + tableName + " (" +
                        "sensor symbol, " +
                        "temperature double, " +
                        "ts timestamp" +
                        ") TIMESTAMP(ts) PARTITION BY DAY WAL");

                int port = serverMain.getHttpServerPort();
                // Use a single sender instance to test persistent connection behavior.
                // When a rename happens while a connection is active, the server should
                // detect the stale cache and return a retryable error (HTTP 503).
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .retryTimeoutMillis(0) // Disable automatic retries
                        .build()
                ) {
                    // Send initial data - this caches the TableToken in LineHttpTudCache
                    sender.table(tableName)
                            .symbol("sensor", "temp_1")
                            .doubleColumn("temperature", 25.5)
                            .at(1000000000L, ChronoUnit.NANOS);
                    sender.flush();

                    serverMain.awaitTable(tableName);
                    serverMain.assertSql("SELECT count() FROM " + tableName, "count\n1\n");

                    // Rename the table - this increments the generation counter
                    serverMain.execute("RENAME TABLE " + tableName + " TO " + renamedTableName);

                    // Create a new table with the original name - gets a NEW TableToken
                    serverMain.execute("CREATE TABLE " + tableName + " (" +
                            "sensor symbol, " +
                            "temperature double, " +
                            "ts timestamp" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL");

                    // Now send more data with the SAME sender instance (same HTTP connection).
                    // The server should detect that the generation counter changed and return 503.
                    sender.table(tableName)
                            .symbol("sensor", "temp_2")
                            .doubleColumn("temperature", 30.0)
                            .at(2000000000L, ChronoUnit.NANOS);
                    sender.flush();
                }

                // Wait for WAL to apply
                serverMain.awaitTable(tableName);
                serverMain.awaitTable(renamedTableName);

                // The renamed table should only have 1 row (the original data)
                serverMain.assertSql("SELECT count() FROM " + renamedTableName, "count\n1\n");

                // The new table should have 1 row (the retry succeeded)
                serverMain.assertSql("SELECT count() FROM " + tableName, "count\n1\n");
            }
        });
    }

    @Test
    public void testSmallMaxNameLen() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                    .address("localhost:1123")
                    .retryTimeoutMillis(Integer.MAX_VALUE)
                    .maxNameLength(20)
                    .protocolVersion(PROTOCOL_VERSION_V2)
                    .build()
            ) {
                try {
                    sender.table("table_with_long______________________name");
                    Assert.fail("Expected exception");
                } catch (LineSenderException e) {
                    TestUtils.assertContains(e.getMessage(), "table name is too long: [name = table_with_long______________________name, maxNameLength=20]");
                }

                try {
                    sender.table("table")
                            .doubleColumn("column_with_long______________________name", 1.0);
                    Assert.fail("Expected exception");
                } catch (LineSenderException e) {
                    TestUtils.assertContains(e.getMessage(), "column name is too long: [name = column_with_long______________________name, maxNameLength=20]");
                }
            }
        });
    }

    @Test
    public void testSmoke() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            int fragmentation = 300 + rnd.nextInt(100);
            LOG.info().$("=== fragmentation=").$(fragmentation).$();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), String.valueOf(fragmentation)
            )) {
                int httpPort = serverMain.getHttpServerPort();

                int totalCount = 100_000;
                try (AbstractLineHttpSender sender = new LineHttpSenderV2("localhost", httpPort, DefaultHttpClientConfiguration.INSTANCE, null, 100_000, null, null, null, 127, 0, 1_000, 0, Long.MAX_VALUE)) {
                    for (int i = 0; i < totalCount; i++) {
                        sender.table("table with space")
                                .symbol("tag1", "value" + i % 10)
                                .symbol("tag2", "value " + i % 10)
                                .stringColumn("scol1", "value" + i)
                                .stringColumn("scol2", "value" + i)
                                .longColumn("lcol 1", i)
                                .longColumn("lcol2", i)
                                .doubleColumn("dcol1", i)
                                .doubleColumn("dcol2", i)
                                .boolColumn("bcol1", i % 2 == 0)
                                .boolColumn("bcol2", i % 2 == 0)
                                .timestampColumn("tcol1", Instant.now())
                                .timestampColumn("tcol2", Instant.now())
                                .timestampColumn("tcol3", 1, ChronoUnit.HOURS)
                                .timestampColumn("tcol4", 10, ChronoUnit.HOURS)
                                .atNow();
                    }
                    sender.flush();
                }
                serverMain.awaitTable("table with space");
                serverMain.assertSql("select count() from 'table with space'", "count\n" +
                        totalCount + "\n");
            }
        });
    }

    @Test
    public void testTimestampFieldWithUnsupportedBinaryUnitIsRejectedPerMessage() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                serverMain.execute("CREATE TABLE ts_bad_unit (ts2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .autoFlushRows(Integer.MAX_VALUE)
                        // an internal error is retryable, a per-message rejection is not;
                        // disabling retries keeps the assertion on the first response
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    // a binary timestamp entity carries its unit as a raw wire byte, so a non-conforming
                    // producer can send a unit no timestamp driver knows. The pinned client never emits
                    // one, hence the hand-built message.
                    try (DirectUtf8Sink sink = new DirectUtf8Sink(64)) {
                        sink.put("ts_bad_unit ts2==");
                        sink.putAny(LineTcpParser.ENTITY_TYPE_TIMESTAMP);
                        sink.putAny(CommonUtils.TIMESTAMP_UNIT_UNSET);
                        for (int i = 0; i < Long.BYTES; i++) {
                            sink.putAny((byte) 0);
                        }
                        sink.put(' ').put(MicrosTimestampDriver.floor("2024-01-03 00:00:00.000000")).put("t\n");
                        ((AbstractLineHttpSender) sender).putRawMessage(sink);
                    }
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "unsupported timestamp unit"
                    );
                    sender.reset();

                    // the rejection is per message: the table writer survives it and the next row lands
                    sender.table("ts_bad_unit")
                            .timestampColumn("ts2", MicrosTimestampDriver.floor("2024-01-02 00:00:00.000000"), ChronoUnit.MICROS)
                            .at(MicrosTimestampDriver.floor("2024-01-01 00:00:00.000000"), ChronoUnit.MICROS);
                    sender.flush();
                }

                serverMain.awaitTable("ts_bad_unit");
                serverMain.assertSql("SELECT ts2, ts FROM ts_bad_unit", """
                        ts2\tts
                        2024-01-02T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testTimestampIngestMicrosV1() throws Exception {
        testTimestampIngest("TIMESTAMP", PROTOCOL_VERSION_V1, """
                        ts\tdts
                        2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834000Z
                        2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834000Z
                        2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834000Z
                        2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                        2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                        2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834129Z
                        2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                        2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                        2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834129Z
                        2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                        """,
                null
        );
    }

    @Test
    public void testTimestampIngestMicrosV2() throws Exception {
        testTimestampIngest("TIMESTAMP", PROTOCOL_VERSION_V2, """
                ts\tdts
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834000Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834000Z
                2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834000Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                """, """
                ts\tdts
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834000Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834000Z
                2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834000Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123000Z\t2025-11-20T10:55:24.834129Z
                2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.834129Z
                2300-11-19T10:55:24.123456Z\t2300-11-20T10:55:24.834129Z
                2797-10-26T19:46:29.123456Z\t2797-10-26T19:46:30.123457Z
                """
        );
    }

    @Test
    public void testTimestampIngestNanosV1() throws Exception {
        testTimestampIngest("TIMESTAMP_NS", PROTOCOL_VERSION_V1, """
                        ts\tdts
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834000000Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834000000Z
                        2025-11-19T10:55:24.123000000Z	2025-11-20T10:55:24.834000000Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834129000Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834129000Z
                        2025-11-19T10:55:24.123000000Z	2025-11-20T10:55:24.834129000Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834129082Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834129082Z
                        2025-11-19T10:55:24.123000000Z	2025-11-20T10:55:24.834129082Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834129092Z
                        """,
                null
        );
    }

    @Test
    public void testTimestampIngestNanosV2() throws Exception {
        testTimestampIngest("TIMESTAMP_NS", PROTOCOL_VERSION_V2, """
                        ts\tdts
                        2025-11-19T10:55:24.123456789Z	2025-11-20T10:55:24.834000000Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834000000Z
                        2025-11-19T10:55:24.123000000Z	2025-11-20T10:55:24.834000000Z
                        2025-11-19T10:55:24.123456789Z	2025-11-20T10:55:24.834129000Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834129000Z
                        2025-11-19T10:55:24.123000000Z	2025-11-20T10:55:24.834129000Z
                        2025-11-19T10:55:24.123456789Z	2025-11-20T10:55:24.834129082Z
                        2025-11-19T10:55:24.123456000Z	2025-11-20T10:55:24.834129082Z
                        2025-11-19T10:55:24.123000000Z	2025-11-20T10:55:24.834129082Z
                        2025-11-19T10:55:24.123456799Z	2025-11-20T10:55:24.834129092Z
                        """,
                null
        );
    }

    @Test
    public void testTimestampNSAutoCreateTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                final String tab_ns = "tab_ns";
                final String tab_us = "tab_us";
                final int port = serverMain.getHttpServerPort();

                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    long ts_ns = NanosTimestampDriver.floor("2025-11-19T10:55:24.834129081Z");
                    long dts_ns = NanosTimestampDriver.floor("2025-11-20T10:55:24.834129082Z");
                    sender.table(tab_ns)
                            .timestampColumn("ts", ts_ns, ChronoUnit.NANOS)
                            .at(dts_ns, ChronoUnit.NANOS);
                    sender.flush();
                    serverMain.awaitTable(tab_ns);
                    serverMain.assertSql(tab_ns, """
                            ts\ttimestamp
                            2025-11-19T10:55:24.834129081Z\t2025-11-20T10:55:24.834129082Z
                            """);

                    long ts_us = MicrosTimestampDriver.floor("2025-11-19T10:55:24.123456Z");
                    long dts_us = MicrosTimestampDriver.floor("2025-11-20T10:55:24.234567Z");
                    sender.table(tab_us)
                            .timestampColumn("ts", ts_us, ChronoUnit.MICROS)
                            .at(dts_us, ChronoUnit.MICROS);
                    sender.flush();
                    serverMain.awaitTable(tab_us);
                    serverMain.assertSql(tab_us, """
                            ts\ttimestamp
                            2025-11-19T10:55:24.123456Z\t2025-11-20T10:55:24.234567Z
                            """);
                }

                final CairoEngine engine = serverMain.getEngine();

                final TableToken tt_ns = engine.verifyTableName(tab_ns);
                try (TableMetadata metadata = engine.getTableMetadata(tt_ns)) {
                    Assert.assertEquals(ColumnType.TIMESTAMP_NANO, metadata.getColumnType("ts"));
                    Assert.assertEquals(ColumnType.TIMESTAMP_NANO, metadata.getColumnType("timestamp"));
                }

                final TableToken tt_us = engine.verifyTableName(tab_us);
                try (TableMetadata metadata = engine.getTableMetadata(tt_us)) {
                    Assert.assertEquals(ColumnType.TIMESTAMP, metadata.getColumnType("ts"));
                    Assert.assertEquals(ColumnType.TIMESTAMP, metadata.getColumnType("timestamp"));
                }
            }
        });
    }

    @Test
    public void testTimestampNSOverflow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.execute("create table tab (ts timestamp_ns, ts2 timestamp_ns) timestamp(ts) partition by DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    long max = NanosTimestampDriver.floor("2262-01-31 23:59:59.999999999");
                    sender.table("tab")
                            .timestampColumn("ts2", max, ChronoUnit.NANOS)
                            .at(max, ChronoUnit.NANOS);
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "designated timestamp_ns before 1970-01-01 and beyond 2261-12-31 23:59:59.999999999 is not allowed"
                    );
                }
            }
        });
    }

    @Test
    public void testTimestampNSOverflowInDesignatedTimestampField() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.execute("CREATE TABLE tab (ts TIMESTAMP_NS, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        // an internal error is retryable, a per-message rejection is not;
                        // disabling retries keeps the assertion on the first response
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    // the designated timestamp arrives as a named field, not as the line timestamp
                    long overflow = NanosTimestampDriver.floor("2262-01-31 23:59:59.999999999");
                    sender.table("tab")
                            .longColumn("x", 1)
                            .timestampColumn("ts", overflow, ChronoUnit.NANOS)
                            .atNow();
                    flushAndAssertError(
                            sender,
                            "Could not flush buffer",
                            "http-status=400",
                            "designated timestamp_ns before 1970-01-01 and beyond 2261-12-31 23:59:59.999999999 is not allowed"
                    );
                    sender.reset();

                    // the rejection is per message: the table writer survives it and the next row lands
                    long inRange = NanosTimestampDriver.floor("2024-01-01 00:00:00.000000000");
                    sender.table("tab")
                            .longColumn("x", 2)
                            .timestampColumn("ts", inRange, ChronoUnit.NANOS)
                            .atNow();
                    sender.flush();
                }

                serverMain.awaitTable("tab");
                serverMain.assertSql("SELECT ts, x FROM tab", """
                        ts\tx
                        2024-01-01T00:00:00.000000000Z\t2
                        """);
            }
        });
    }

    @Test
    public void testTimestampNSUpperBounds() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.execute("create table tab (ts timestamp_ns, ts2 timestamp_ns) timestamp(ts) partition by DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {
                    long max = CommonUtils.MAX_TIMESTAMP;
                    sender.table("tab")
                            .timestampColumn("ts2", max, ChronoUnit.NANOS)
                            .at(max, ChronoUnit.NANOS);
                    sender.flush();
                    serverMain.awaitTable("tab");
                    serverMain.assertSql("SELECT * FROM tab", """
                            ts\tts2
                            2261-12-31T23:59:59.999999999Z\t2261-12-31T23:59:59.999999999Z
                            """);

                    Instant nonDsInstant = Instant.ofEpochSecond(max / 1_000_000_000, max % 1_000_000_000);
                    Instant dsInstant = Instant.ofEpochSecond(max / 1_000_000_000, max % 1_000_000_000);
                    sender.table("tab")
                            .timestampColumn("ts2", nonDsInstant)
                            .at(dsInstant);
                    sender.flush();

                    serverMain.awaitTable("tab");
                    serverMain.assertSql("SELECT * FROM tab", """
                            ts\tts2
                            2261-12-31T23:59:59.999999999Z\t2261-12-31T23:59:59.999999999Z
                            2261-12-31T23:59:59.999999999Z\t2261-12-31T23:59:59.999999999Z
                            """);
                }
            }
        });
    }

    @Test
    public void testTimestampUpperBounds() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            MicrosFormatCompiler timestampFormatCompiler = new MicrosFormatCompiler();

            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.execute("create table tab (ts timestamp, ts2 timestamp) timestamp(ts) partition by DAY WAL");

                int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .build()
                ) {

                    DateFormat format = timestampFormatCompiler.compile("yyyy-MM-dd HH:mm:ss.SSSUUU");
                    // technically, we the storage layer supports dates up to 294247-01-10T04:00:54.775807Z
                    // but DateFormat does reliably support only 4 digit years. thus we use 9999-12-31T23:59:59.999Z
                    // is the maximum date that can be reliably worked with.
                    long nonDsTs = format.parse("9999-12-31 23:59:59.999999", EN_LOCALE);
                    long dsTs = format.parse("9999-12-31 23:59:59.999999", EN_LOCALE);

                    // first try with ChronoUnit
                    sender.table("tab")
                            .timestampColumn("ts2", nonDsTs, ChronoUnit.MICROS)
                            .at(dsTs, ChronoUnit.MICROS);
                    sender.flush();
                    serverMain.awaitTable("tab");
                    serverMain.assertSql("SELECT * FROM tab", """
                            ts\tts2
                            9999-12-31T23:59:59.999999Z\t9999-12-31T23:59:59.999999Z
                            """);


                    // now try with the Instant overloads of `at()` and `timestampColumn()`
                    Instant nonDsInstant = Instant.ofEpochSecond(nonDsTs / 1_000_000, (nonDsTs % 1_000_000) * 1_000);
                    Instant dsInstant = Instant.ofEpochSecond(dsTs / 1_000_000, (nonDsTs % 1_000_000) * 1_000);
                    sender.table("tab")
                            .timestampColumn("ts2", nonDsInstant)
                            .at(dsInstant);
                    sender.flush();

                    serverMain.awaitTable("tab");
                    serverMain.assertSql("SELECT * FROM tab", """
                            ts\tts2
                            9999-12-31T23:59:59.999999Z\t9999-12-31T23:59:59.999999Z
                            9999-12-31T23:59:59.999999Z\t9999-12-31T23:59:59.999999Z
                            """);
                }
            }
        });
    }

    // Flushes the rows the sender writes from a sender that does not retry: the request is refused with a status the
    // sender would retry, logged at error level, not critical, and nothing of it commits.
    private static void assertIlpHttpManagedZoneRefusal(
            TestServerMain serverMain,
            String lastTableName,
            String expectedMessagePart,
            java.util.function.Consumer<Sender> writeRows
    ) {
        final CairoEngine engine = serverMain.getEngine();
        final long viewSeqTxn = seqTxn(engine, "v");
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                    .address("localhost:" + serverMain.getHttpServerPort())
                    .retryTimeoutMillis(0)
                    .build()
            ) {
                writeRows.accept(sender);
                try {
                    sender.flush();
                    Assert.fail("the managed-zone row must be refused");
                } catch (LineSenderException e) {
                    Assert.assertTrue(e.isRetryable());
                    TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: " + lastTableName + ", errno: -1, error: ");
                    TestUtils.assertContains(e.getMessage(), expectedMessagePart);
                    TestUtils.assertContains(e.getMessage(), "; backfill bucket end must be at-or-before the boundary bucket floor [http-status=503, id: ");
                    TestUtils.assertContains(e.getMessage(), ", code: retry operation]");
                }
                sender.reset();
            }
            capture.drain();
            Assert.assertEquals(1, capture.countLoggedRE(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not commit \\[table=" + lastTableName + ", "));
            Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));
        } finally {
            capture.stop();
        }
        Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
    }

    // Flushes a view row without a timestamp: the line is refused as a client error, which the sender does not retry.
    private static void assertIlpHttpServerTimestampRefusal(TestServerMain serverMain) {
        try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
            sender.table("v").symbol("sym", "c").doubleColumn("price", 8.0).atNow();
            try {
                sender.flush();
                Assert.fail("the view row without a timestamp must be refused");
            } catch (LineSenderException e) {
                Assert.assertFalse(e.isRetryable());
                TestUtils.assertContains(e.getMessage(), "error in line 1: table: v; backfill row without a designated timestamp takes the server's time, "
                        + "which falls in or past the managed zone of the materialized view [http-status=400, id: ");
                TestUtils.assertContains(e.getMessage(), ", code: invalid, line: 1]");
            }
            sender.reset();
        }
    }

    // The failure of a flush whose request the view's managed-zone check refused, which the sender may retry: a
    // refresh, base rows or the clock can move the boundary past the rows.
    private static void assertManagedZoneRefusalRetryable(LineSenderException e, String lastTableName, String expectedMessage) {
        Assert.assertTrue(e.isRetryable());
        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: " + lastTableName + ", errno: -1, error: "
                + expectedMessage + " [http-status=503, id: ");
        TestUtils.assertContains(e.getMessage(), ", code: retry operation]");
    }

    // Waits until the view refreshed up to the base txn, holds no latch and its WAL applied.
    private static void awaitViewRefreshed(CairoEngine engine, long baseTxn) {
        final TableToken viewToken = engine.verifyTableName("v");
        final long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            final SeqTxnTracker viewTxnTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            if (viewState != null && viewState.getLastRefreshBaseTxn() >= baseTxn && !viewState.isLocked()
                    && viewTxnTracker.getWriterTxn() >= viewTxnTracker.getSeqTxn()) {
                return;
            }
            Os.sleep(10);
        }
        Assert.fail("the view did not refresh in time [baseTxn=" + baseTxn + ']');
    }

    // Waits for the view's WAL to apply, then asserts its rows.
    private static void awaitViewRows(TestServerMain serverMain, String expected) {
        final CairoEngine engine = serverMain.getEngine();
        final TableToken viewToken = engine.verifyTableName("v");
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
        final long deadline = System.currentTimeMillis() + 60_000;
        while (tracker.getWriterTxn() < tracker.getSeqTxn() && System.currentTimeMillis() < deadline) {
            Os.sleep(10);
        }
        Assert.assertEquals("the view's WAL did not apply in time", tracker.getSeqTxn(), tracker.getWriterTxn());
        serverMain.assertSql("select sym, price, ts from v", expected);
    }

    @SuppressWarnings("unchecked")
    private static <T> T buildNestedArray(ArrayDataType dataType, int[] shape, int currentDim, int[] indices) {
        if (currentDim == shape.length - 1) {
            Object arr = dataType.createArray(shape[currentDim]);
            for (int i = 0; i < Array.getLength(arr); i++) {
                indices[currentDim] = i;
                dataType.setElement(arr, i, indices);
            }
            return (T) arr;
        } else {
            Class<?> componentType = dataType.getComponentType(shape.length - currentDim - 1);
            Object arr = Array.newInstance(componentType, shape[currentDim]);
            for (int i = 0; i < shape[currentDim]; i++) {
                indices[currentDim] = i;
                Object subArr = buildNestedArray(dataType, shape, currentDim + 1, indices);
                Array.set(arr, i, subArr);
            }
            return (T) arr;
        }
    }

    // A WAL base table with rows at 09:10 and 12:00 on 2024-09-10 and a view v of its 1h buckets with REFRESH LIMIT
    // 1 HOUR: base max 12:00 puts the boundary bucket floor at 11:00. Plain WAL tables t and t2 take other rows.
    private static void createBackfillableView(TestServerMain serverMain, String timestampType) {
        serverMain.execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        serverMain.execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
        serverMain.awaitTxn("base_price", 1);
        createRefreshLimitedView(serverMain, "v", "1h");
        serverMain.execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        serverMain.execute("CREATE TABLE t2 (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        serverMain.awaitTable("t");
        serverMain.awaitTable("t2");
    }

    // A view v of base_price's 1h buckets, REFRESH MANUAL with REFRESH LIMIT 1 HOUR. A refresh at base max 12:30
    // commits the boundary bucket floor 11:00; a base row at 14:30, base_price's txn 3, then moves the view's own floor
    // to 13:00, but the committed floor holds until refreshViewIncremental() commits 13:00, and refuses a row at 11:20
    // meanwhile. Plain WAL table t takes other rows.
    private static void createLiftableView(TestServerMain serverMain) {
        final CairoEngine engine = serverMain.getEngine();
        serverMain.execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        serverMain.execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
        serverMain.awaitTxn("base_price", 1);
        serverMain.execute("CREATE MATERIALIZED VIEW v REFRESH MANUAL AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
        awaitViewRefreshed(engine, 1);
        serverMain.execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
        final TableToken viewToken = engine.verifyTableName("v");
        final long deadline = System.currentTimeMillis() + 60_000;
        while (!engine.isBackfillableMatView(viewToken)) {
            Assert.assertTrue("SET REFRESH LIMIT did not apply in time", System.currentTimeMillis() < deadline);
            Os.sleep(5);
        }
        serverMain.execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-10T12:30')");
        serverMain.awaitTxn("base_price", 2);
        refreshViewIncremental(serverMain, 2);
        serverMain.execute("INSERT INTO base_price VALUES ('a', 4.0, '2024-09-10T14:30')");
        serverMain.awaitTxn("base_price", 3);
        serverMain.assertSql("select backfill_max_ts from materialized_views() where view_name = 'v'", "backfill_max_ts\n2024-09-10T11:00:00.000000Z\n");
        serverMain.execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        serverMain.awaitTable("t");
    }

    // A WAL base table with rows at 09:10 and 12:00 on 2024-09-10 and a view v of its 1h buckets without REFRESH LIMIT,
    // refreshed: once a limit of 1 HOUR applies, base max 12:00 puts the boundary bucket floor at 11:00.
    private static void createViewWithoutLimit(TestServerMain serverMain) {
        serverMain.execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        serverMain.execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
        serverMain.awaitTxn("base_price", 1);
        serverMain.execute("CREATE MATERIALIZED VIEW v AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
        awaitViewRefreshed(serverMain.getEngine(), 1);
    }

    // Creates a view of base_price's buckets of the given size and, once its first refresh applied, gives it REFRESH
    // LIMIT 1 HOUR.
    private static void createRefreshLimitedView(TestServerMain serverMain, String viewName, String sampleBy) {
        final CairoEngine engine = serverMain.getEngine();
        serverMain.execute("CREATE MATERIALIZED VIEW " + viewName + " AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY " + sampleBy + ")");
        final TableToken viewToken = engine.verifyTableName(viewName);
        final long deadline = System.currentTimeMillis() + 60_000;
        boolean isLimitSet = false;
        while (System.currentTimeMillis() < deadline) {
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            final SeqTxnTracker viewTxnTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            if (viewState != null && viewState.getLastRefreshBaseTxn() >= 1 && viewTxnTracker.getWriterTxn() >= viewTxnTracker.getSeqTxn()) {
                if (isLimitSet) {
                    if (engine.isBackfillableMatView(viewToken)) {
                        break;
                    }
                } else {
                    serverMain.execute("ALTER MATERIALIZED VIEW " + viewName + " SET REFRESH LIMIT 1 HOUR");
                    isLimitSet = true;
                }
            }
            Os.sleep(10);
        }
        Assert.assertTrue("the view did not refresh and take its REFRESH LIMIT in time", isLimitSet && engine.isBackfillableMatView(viewToken));
    }

    private static void flushAndAssertError(Sender sender, String... errors) {
        try {
            sender.flush();
            Assert.fail("Expected exception");
        } catch (LineSenderException e) {
            for (String error : errors) {
                TestUtils.assertContains(e.getMessage(), error);
            }
        }
    }

    private static void putDouble(DirectUtf8Sink sink, double value) {
        sink.put('=');
        sink.putAny((byte) 16);
        long raw = Double.doubleToRawLongBits(value);
        sink.putAny((byte) (raw & 0xFF));
        sink.putAny((byte) ((raw >> 8) & 0xFF));
        sink.putAny((byte) ((raw >> 16) & 0xFF));
        sink.putAny((byte) ((raw >> 24) & 0xFF));
        sink.putAny((byte) ((raw >> 32) & 0xFF));
        sink.putAny((byte) ((raw >> 40) & 0xFF));
        sink.putAny((byte) ((raw >> 48) & 0xFF));
        sink.putAny((byte) ((raw >> 56) & 0xFF));
    }

    // Refreshes view v and waits until it refreshed up to the base txn and its WAL applied.
    private static void refreshViewIncremental(TestServerMain serverMain, long baseTxn) {
        serverMain.execute("REFRESH MATERIALIZED VIEW v INCREMENTAL");
        awaitViewRefreshed(serverMain.getEngine(), baseTxn);
    }

    private static void sendIlp(String tableName, int count, ServerMain serverMain) throws NumericException {
        long timestamp = MicrosTimestampDriver.floor("2023-11-27T18:53:24.834Z");
        int i = 0;

        int port = serverMain.getHttpServerPort();
        try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                .address("localhost:" + port)
                .autoFlushRows(Integer.MAX_VALUE) // we want to flush manually
                .autoFlushIntervalMillis(Integer.MAX_VALUE) // flush manually...
                .build()
        ) {
            if (count / 2 > 0) {
                String tableNameUpper = tableName.toUpperCase();
                for (; i < count / 2; i++) {
                    String tn = i % 2 == 0 ? tableName : tableNameUpper;
                    sender.table(tn)
                            .symbol("async", "true")
                            .symbol("location", "santa_monica")
                            .stringColumn("level", "below 3 feet asd fasd fasfd asdf asdf asdfasdf asdf asdfasdfas dfads".substring(0, i % 68))
                            .longColumn("water_level", i)
                            .at(timestamp, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            for (; i < count; i++) {
                String tableNameUpper = tableName.toUpperCase();
                String tn = i % 2 == 0 ? tableName : tableNameUpper;
                sender.table(tn)
                        .symbol("async", "true")
                        .symbol("location", "santa_monica")
                        .stringColumn("level", "below 3 feet asd fasd fasfd asdf asdf asdfasdf asdf asdfasdfas dfads".substring(0, i % 68))
                        .longColumn("water_level", i)
                        .at(timestamp, ChronoUnit.MICROS);
            }
            sender.flush();
        }
    }

    private static long seqTxn(CairoEngine engine, String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName));
    }

    private void assertIlpHttpManagedZoneBackfillCommitsNoOtherTable(boolean isViewRowFirst) throws Exception {
        // One flush writes rows of two plain tables and a view row in the view's managed zone. The request is refused
        // before any of its tables commits, with a status the sender retries, so a retry cannot commit the plain
        // tables' rows twice: they get no row. A sender that does not retry fails the flush and keeps the rows, and
        // flushing them again gets the same refusal. The sender's next rows land once.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, "TIMESTAMP");
                final long tSeqTxn = seqTxn(engine, "t");
                final long t2SeqTxn = seqTxn(engine, "t2");
                final long viewSeqTxn = seqTxn(engine, "v");
                final long rowTs = parseFloorPartialTimestamp("2024-09-10T00:00");
                final LogCapture capture = new LogCapture();
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    if (isViewRowFirst) {
                        sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0).at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                    }
                    sender.table("t").longColumn("x", 1).at(rowTs, ChronoUnit.MICROS);
                    sender.table("t2").longColumn("x", 1).at(rowTs, ChronoUnit.MICROS);
                    if (!isViewRowFirst) {
                        sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0).at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                    }
                    // the error names the request's last table
                    final String lastTableName = isViewRowFirst ? "t2" : "v";
                    for (int flush = 0; flush < 2; flush++) {
                        try {
                            sender.flush();
                            Assert.fail("the managed-zone row must be refused [flush=" + flush + ']');
                        } catch (LineSenderException e) {
                            assertManagedZoneRefusalRetryable(e, lastTableName, MANAGED_ZONE_MESSAGE);
                        }
                        Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                        Assert.assertEquals(t2SeqTxn, seqTxn(engine, "t2"));
                        Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
                    }
                    capture.drain();
                    // one attempt per flush, logged at error level, not critical
                    Assert.assertEquals(2, capture.countLoggedRE(" E i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState \\[\\d+] could not commit \\[table=" + lastTableName + ", "));
                    Assert.assertEquals(0, capture.countLoggedRE(" C i\\.q\\.c\\.h\\.p\\.LineHttpProcessorState "));

                    sender.reset();
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                    sender.table("t").longColumn("x", 2).at(rowTs, ChronoUnit.MICROS);
                    sender.flush();
                } finally {
                    capture.stop();
                }
                Assert.assertEquals(tSeqTxn + 1, seqTxn(engine, "t"));
                Assert.assertEquals(t2SeqTxn, seqTxn(engine, "t2"));
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                serverMain.awaitTxn("t", tSeqTxn + 1);
                serverMain.assertSql("select x, ts from t", """
                        x\tts
                        2\t2024-09-10T00:00:00.000000Z
                        """);
                serverMain.assertSql("select count() from t2", "count\n0\n");
                awaitViewRows(serverMain, """
                        sym\tprice\tts
                        a\t7.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            }
        });
    }

    private void testCreateTimestampColumns(long timestamp, ChronoUnit unit, int protocolVersion, int[] expectedColumnTypes, String expected) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                final int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .retryTimeoutMillis(0)
                        .protocolVersion(protocolVersion)
                        .build()
                ) {
                    long ts_ns = NanosTimestampDriver.floor("2025-11-19T10:55:24.123456789Z");
                    long ts_us = MicrosTimestampDriver.floor("2025-11-19T10:55:24.123456Z");
                    long ts_ms = MicrosTimestampDriver.floor("2025-11-19T10:55:24.123Z") / 1000;
                    Instant ts_instant = Instant.ofEpochSecond(ts_ns / 1_000_000_000, ts_ns % 1_000_000_000 + 10);

                    if (unit != null) {
                        sender.table("tab1")
                                .doubleColumn("col1", 1.111)
                                .timestampColumn("ts_ns", ts_ns, ChronoUnit.NANOS)
                                .timestampColumn("ts_us", ts_us, ChronoUnit.MICROS)
                                .timestampColumn("ts_ms", ts_ms, ChronoUnit.MILLIS)
                                .timestampColumn("ts_instant", ts_instant)
                                .at(timestamp, unit);
                    } else {
                        sender.table("tab1")
                                .doubleColumn("col1", 1.111)
                                .timestampColumn("ts_ns", ts_ns, ChronoUnit.NANOS)
                                .timestampColumn("ts_us", ts_us, ChronoUnit.MICROS)
                                .timestampColumn("ts_ms", ts_ms, ChronoUnit.MILLIS)
                                .timestampColumn("ts_instant", ts_instant)
                                .at(Instant.ofEpochSecond(timestamp / 1_000_000_000, timestamp % 1_000_000_000));
                    }

                    sender.flush();

                    serverMain.awaitTable("tab1");
                    serverMain.assertSql("tab1", "col1\tts_ns\tts_us\tts_ms\tts_instant\ttimestamp\n" + expected + "\n");

                    final CairoEngine engine = serverMain.getEngine();
                    final TableToken tt = engine.verifyTableName("tab1");
                    try (TableMetadata metadata = serverMain.getEngine().getTableMetadata(tt)) {
                        assertEquals(6, metadata.getColumnCount());
                        assertEquals(ColumnType.DOUBLE, metadata.getColumnType(0));
                        assertEquals(expectedColumnTypes[0], metadata.getColumnType(1));
                        assertEquals(ColumnType.TIMESTAMP, metadata.getColumnType(2));
                        assertEquals(ColumnType.TIMESTAMP, metadata.getColumnType(3));
                        assertEquals(expectedColumnTypes[1], metadata.getColumnType(4));
                        assertEquals(expectedColumnTypes[2], metadata.getColumnType(5));
                    }
                }
            }
        });
    }

    private void testTimestampIngest(String timestampType, int protocolVersion, String expected1, String expected2) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECEIVE_BUFFER_SIZE.getEnvVarName(), "2048"
            )) {
                serverMain.execute("create table tab (ts " + timestampType + ", dts " + timestampType + ") timestamp(dts) partition by DAY WAL");

                final int port = serverMain.getHttpServerPort();
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + port)
                        .retryTimeoutMillis(0)
                        .protocolVersion(protocolVersion)
                        .build()
                ) {
                    long ts_ns = NanosTimestampDriver.floor("2025-11-19T10:55:24.123456789Z");
                    long dts_ns = NanosTimestampDriver.floor("2025-11-20T10:55:24.834129082Z");
                    long ts_us = MicrosTimestampDriver.floor("2025-11-19T10:55:24.123456Z");
                    long dts_us = MicrosTimestampDriver.floor("2025-11-20T10:55:24.834129Z");
                    long ts_ms = MicrosTimestampDriver.floor("2025-11-19T10:55:24.123Z") / 1000;
                    long dts_ms = MicrosTimestampDriver.floor("2025-11-20T10:55:24.834Z") / 1000;
                    Instant tsInstant_ns = Instant.ofEpochSecond(ts_ns / 1_000_000_000, ts_ns % 1_000_000_000 + 10);
                    Instant dtsInstant_ns = Instant.ofEpochSecond(dts_ns / 1_000_000_000, dts_ns % 1_000_000_000 + 10);

                    sender.table("tab")
                            .timestampColumn("ts", ts_ns, ChronoUnit.NANOS)
                            .at(dts_ns, ChronoUnit.NANOS);
                    sender.table("tab")
                            .timestampColumn("ts", ts_us, ChronoUnit.MICROS)
                            .at(dts_ns, ChronoUnit.NANOS);
                    sender.table("tab")
                            .timestampColumn("ts", ts_ms, ChronoUnit.MILLIS)
                            .at(dts_ns, ChronoUnit.NANOS);

                    sender.table("tab")
                            .timestampColumn("ts", ts_ns, ChronoUnit.NANOS)
                            .at(dts_us, ChronoUnit.MICROS);
                    sender.table("tab")
                            .timestampColumn("ts", ts_us, ChronoUnit.MICROS)
                            .at(dts_us, ChronoUnit.MICROS);
                    sender.table("tab")
                            .timestampColumn("ts", ts_ms, ChronoUnit.MILLIS)
                            .at(dts_us, ChronoUnit.MICROS);

                    sender.table("tab")
                            .timestampColumn("ts", ts_ns, ChronoUnit.NANOS)
                            .at(dts_ms, ChronoUnit.MILLIS);
                    sender.table("tab")
                            .timestampColumn("ts", ts_us, ChronoUnit.MICROS)
                            .at(dts_ms, ChronoUnit.MILLIS);
                    sender.table("tab")
                            .timestampColumn("ts", ts_ms, ChronoUnit.MILLIS)
                            .at(dts_ms, ChronoUnit.MILLIS);

                    sender.table("tab")
                            .timestampColumn("ts", tsInstant_ns)
                            .at(dtsInstant_ns);

                    sender.flush();

                    serverMain.awaitTable("tab");
                    serverMain.assertSql("tab", expected1);

                    try {
                        long ts_tooLargeForNanos_us = MicrosTimestampDriver.floor("2300-11-19T10:55:24.123456Z");
                        long dts_tooLargeForNanos_us = MicrosTimestampDriver.floor("2300-11-20T10:55:24.834129Z");

                        sender.table("tab")
                                .timestampColumn("ts", ts_tooLargeForNanos_us, ChronoUnit.MICROS)
                                .at(dts_tooLargeForNanos_us, ChronoUnit.MICROS);

                        sender.flush();
                        if (expected2 == null) {
                            Assert.fail("Exception expected");
                        }
                    } catch (LineSenderException | ArithmeticException e) {
                        if (expected2 == null) {
                            // V1 overflows client-side (ArithmeticException from Math.multiplyExact),
                            // V2 sends micros as-is and the server rejects the nanos overflow (LineSenderException)
                            if (e instanceof LineSenderException) {
                                TestUtils.assertContains(e.getMessage(), "long overflow");
                            }
                        } else {
                            throw e;
                        }
                    }

                    sender.reset();
                    try {
                        Instant tsInstant_tooLargeForNanos_us = Instant.ofEpochSecond(26123456789L, 123456789L);
                        Instant dtsInstant_tooLargeForNanos_us = Instant.ofEpochSecond(26123456790L, 123457890L);

                        sender.table("tab")
                                .timestampColumn("ts", tsInstant_tooLargeForNanos_us)
                                .at(dtsInstant_tooLargeForNanos_us);

                        sender.flush();
                        if (expected2 == null) {
                            Assert.fail("Exception expected");
                        }
                    } catch (LineSenderException | ArithmeticException e) {
                        if (expected2 == null) {
                            if (e instanceof LineSenderException) {
                                TestUtils.assertContains(e.getMessage(), "long overflow");
                            }
                        } else {
                            throw e;
                        }
                    }

                    serverMain.awaitTable("tab");
                    serverMain.assertSql("tab", expected2 == null ? expected1 : expected2);
                }
            }
        });
    }

    private enum ArrayDataType {
        DOUBLE(double.class) {
            @Override
            public Object createArray(int length) {
                return new double[length];
            }

            @Override
            public void setElement(Object array, int index, int[] indices) {
                double[] arr = (double[]) array;
                double product = 1.0;
                for (int idx : indices) {
                    product *= (idx + 1);
                }
                arr[index] = product;
            }
        },
        LONG(long.class) {
            @Override
            public Object createArray(int length) {
                return new long[length];
            }

            @Override
            public void setElement(Object array, int index, int[] indices) {
                long[] arr = (long[]) array;
                long product = 1L;
                for (int idx : indices) {
                    product *= (idx + 1);
                }
                arr[index] = product;
            }
        };

        private final Class<?> baseType;
        private final Class<?>[] componentTypes = new Class<?>[17]; // 支持最多16维

        ArrayDataType(Class<?> baseType) {
            this.baseType = baseType;
            initComponentTypes();
        }

        public abstract Object createArray(int length);

        public Class<?> getComponentType(int dimsRemaining) {
            if (dimsRemaining < 0 || dimsRemaining > 16) {
                throw new RuntimeException("Array dimension too large");
            }
            return componentTypes[dimsRemaining];
        }

        public abstract void setElement(Object array, int index, int[] indices);

        private void initComponentTypes() {
            componentTypes[0] = baseType;
            for (int dim = 1; dim <= 16; dim++) {
                componentTypes[dim] = Array.newInstance(componentTypes[dim - 1], 0).getClass();
            }
        }
    }
}
