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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.std.Files;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class MatViewReaderPoolRetryTest extends AbstractCairoTest {
    @BeforeClass
    public static void setUpStatic() throws Exception {
        // Two readers per table make real pool exhaustion cheap and deterministic.
        setProperty(PropertyKey.CAIRO_READER_POOL_MAX_SEGMENTS, 1);
        setProperty(PropertyKey.DEBUG_CAIRO_POOL_SEGMENT_SIZE, 2);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testBackfillCheckOpensNoViewFileWithoutReadOnlyPartition() throws Exception {
        // The refresh that built the view found no read-only partition, so the check of a backfill commit has none to
        // look for: it opens neither the view's _meta nor its _txn, however many rows the backfill has, and also while
        // queries hold every pooled reader of the view. See MatViewSealedZoneTest for a view with a read-only
        // partition.
        final String[] viewDir = new String[1];
        final AtomicInteger metaOpens = new AtomicInteger();
        final AtomicInteger txnOpens = new AtomicInteger();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (viewDir[0] != null) {
                    if (Utf8s.endsWithAscii(name, viewDir[0] + Files.SEPARATOR + TableUtils.META_FILE_NAME)) {
                        metaOpens.incrementAndGet();
                    } else if (Utf8s.endsWithAscii(name, viewDir[0] + Files.SEPARATOR + TableUtils.TXN_FILE_NAME)) {
                        txnOpens.incrementAndGet();
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            setCurrentMicros(1_704_499_200_000_000L); // 2024-01-06
            try {
                createBaseTable();
                createBackfillableView("mv", "");
                final TableToken viewToken = engine.verifyTableName("mv");
                // Leaves a WAL writer that has checked no backfill yet in the view's pool: a new one opens the view's
                // _txn.
                engine.getWalWriter(viewToken).close();
                viewDir[0] = viewToken.getDirName();
                for (int rowCount : new int[]{1, 10_000}) {
                    final String insertSql = "INSERT INTO mv SELECT timestamp_sequence('2023-12-02', 1_000_000L), 'x', x::DOUBLE FROM long_sequence(" + rowCount + ")";
                    long viewTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                    try (
                            TableReader ignored1 = engine.getReader(viewToken);
                            TableReader ignored2 = engine.getReader(viewToken)
                    ) {
                        // leaves out what the pool opened for its second reader
                        metaOpens.set(0);
                        txnOpens.set(0);
                        execute(insertSql);
                    }
                    Assert.assertEquals(viewTxn + 1, engine.getTableSequencerAPI().lastTxn(viewToken));
                    Assert.assertEquals(0, metaOpens.getAndSet(0));
                    Assert.assertEquals(0, txnOpens.getAndSet(0));

                    viewTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                    execute(insertSql);
                    Assert.assertEquals(viewTxn + 1, engine.getTableSequencerAPI().lastTxn(viewToken));
                    Assert.assertEquals(0, metaOpens.getAndSet(0));
                    Assert.assertEquals(0, txnOpens.getAndSet(0));
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBackfillLandsWhenViewReaderPoolIsExhausted() throws Exception {
        // Queries hold every pooled reader of the view. The backfill check needs none of them: each commit of a
        // backfill lands once, and rows past the view's frozen zone get their own refusal. The refresh that built the
        // first view found no read-only partition, so the check does not ask for a reader. The other view has not been
        // refreshed yet, so the first check asks for one, and reads the view's files instead.
        assertMemoryLeak(() -> {
            setCurrentMicros(1_704_499_200_000_000L); // 2024-01-06
            try {
                createBaseTable();
                createBackfillableView("mv", "");
                createBackfillableView("mv_deferred", "REFRESH MANUAL DEFERRED");
                for (String view : new String[]{"mv", "mv_deferred"}) {
                    final TableToken viewToken = engine.verifyTableName(view);
                    final long viewTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                    try (
                            TableReader reader = engine.getReader(viewToken);
                            TableReader ignored = engine.getReader(viewToken)
                    ) {
                        Assert.assertEquals("mv".equals(view) ? 3 : 0, reader.getPartitionCount());
                        Assert.assertEquals(2, engine.getBusyReaderCount());
                        execute("INSERT INTO " + view + " VALUES ('2023-12-01T00:00:00.000000Z', 'x', 1.0)");
                        // one commit per row, with a TIMESTAMP and with a STRING for the designated timestamp
                        execute("INSERT BATCH 1 INTO " + view + " SELECT timestamp_sequence('2023-12-02', 3_600_000_000L), 'y', x::DOUBLE FROM long_sequence(3)");
                        execute("INSERT BATCH 1 INTO " + view + " SELECT '2023-12-03T0' || x || ':00:00.000000Z', 'z', x::DOUBLE FROM long_sequence(2)");
                        assertExceptionNoLeakCheck(
                                "INSERT INTO " + view + " VALUES ('2024-01-05T00:00:00.000000Z', 'x', 1.0)",
                                0,
                                "backfill row falls in or past the managed zone of materialized view [view=" + view
                                        + ", maxRowTs=2024-01-05T00:00:00.000000Z, rowBucket=[2024-01-05T00:00:00.000000Z, 2024-01-05T01:00:00.000000Z), "
                                        + "boundaryBucketFloor=2024-01-04T00:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor"
                        );
                        Assert.assertEquals(2, engine.getBusyReaderCount());
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(viewTxn + 6, engine.getTableSequencerAPI().lastTxn(viewToken));
                    drainWalQueue();
                    assertQuery(view + " WHERE sym != 'a'").noLeakCheck().timestamp("ts").returns("""
                            ts\tsym\tprice
                            2023-12-01T00:00:00.000000Z\tx\t1.0
                            2023-12-02T00:00:00.000000Z\ty\t1.0
                            2023-12-02T01:00:00.000000Z\ty\t2.0
                            2023-12-02T02:00:00.000000Z\ty\t3.0
                            2023-12-03T01:00:00.000000Z\tz\t1.0
                            2023-12-03T02:00:00.000000Z\tz\t2.0
                            """);
                }
                assertQuery("SELECT view_name, view_status, invalidation_reason FROM materialized_views() ORDER BY view_name")
                        .noLeakCheck()
                        .returns("""
                                view_name\tview_status\tinvalidation_reason
                                mv\tvalid\t
                                mv_deferred\tvalid\t
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBaseReaderPoolExhaustion() throws Exception {
        assertReaderPoolExhaustionRetries("base_price", true);
    }

    @Test
    public void testJoinReaderPoolExhaustionDuringCompilation() throws Exception {
        assertReaderPoolExhaustionRetries("symbols", false);
    }

    @Test
    public void testJoinReaderPoolExhaustionDuringExecution() throws Exception {
        assertReaderPoolExhaustionRetries("symbols", true);
    }

    @Test
    public void testPartitionClipCommitsEachGapWhenViewReaderPoolIsExhausted() throws Exception {
        // A refresh reads the view's rows to tell the base partition gaps it can commit across, here 2024-01-02 and
        // 2024-01-04, which never held rows. With the view's reader pool full, a user RANGE commits each gap
        // separately instead, as for gaps that hold view rows, and completes without an error. With a reader free,
        // the same RANGE commits across both gaps.
        assertMemoryLeak(() -> {
            final long now = 1_704_499_200_000_000L; // 2024-01-06
            setCurrentMicros(now);
            try {
                execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE MATERIALIZED VIEW mv REFRESH MANUAL AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
                execute("""
                        INSERT INTO base VALUES
                        ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                        ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                        ('e', 5.0, '2024-01-05T00:10:00.000000Z')
                        """);
                drainWalQueue();
                execute("REFRESH MATERIALIZED VIEW mv INCREMENTAL");
                drainWalAndMatViewQueues();

                final TableToken viewToken = engine.verifyTableName("mv");
                final String range = "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-06T00:00:00.000000Z'";
                long viewTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                try (
                        TableReader ignored1 = engine.getReader(viewToken);
                        TableReader ignored2 = engine.getReader(viewToken)
                ) {
                    execute(range);
                    drainMatViewQueue(engine);
                }
                // a commit for each of the base's three days
                Assert.assertEquals(viewTxn + 3, engine.getTableSequencerAPI().lastTxn(viewToken));
                drainWalQueue();
                final String expectedRows = """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-05T00:00:00.000000Z\te\t5.0
                        """;
                assertQuery("mv").noLeakCheck().timestamp("ts").expectSize().returns(expectedRows);

                viewTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                execute(range);
                drainWalAndMatViewQueues();
                Assert.assertEquals(viewTxn + 1, engine.getTableSequencerAPI().lastTxn(viewToken));
                assertQuery("mv").noLeakCheck().timestamp("ts").expectSize().returns(expectedRows);
                assertQuery("SELECT view_status, invalidation_reason, last_refresh_error FROM materialized_views()")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("view_status\tinvalidation_reason\tlast_refresh_error\nvalid\t\t\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testSetExpireSurvivesViewReaderPoolExhaustionDuringApply() throws Exception {
        // WAL apply re-compiles a stored SET EXPIRE. A full reader pool on the view during that apply
        // must not cost the view the policy the statement already reported as set.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 1.0, '2020-01-01T00:00:00Z'), ('a', 2.0, '2020-01-01T01:00:00Z')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();

            // The statement-time check runs while the view's readers are free, and accepts the policy.
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)");
            final TableToken viewToken = engine.verifyTableName("mv");
            try (
                    TableReader ignored1 = engine.getReader(viewToken);
                    TableReader ignored2 = engine.getReader(viewToken)
            ) {
                drainWalQueue();
            }
            // A busy pool may leave the transaction for a later pass, which this drain runs. A discarded
            // SET EXPIRE stays discarded, so the assertions below tell the two apart.
            drainWalQueue();

            Assert.assertFalse("mv must not be suspended", engine.getTableSequencerAPI().isSuspended(viewToken));
            try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
                Assert.assertNotNull("mv must carry the policy", metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testSqlCompilationPreservesPoolExhaustionError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbols (sym SYMBOL)");
            final TableToken token = engine.verifyTableName("symbols");
            try (
                    TableReader ignored1 = engine.getReader(token);
                    TableReader ignored2 = engine.getReader(token);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                try (RecordCursorFactory ignored = compiler.compile("SELECT * FROM symbols", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.fail("expected reader pool exhaustion");
                } catch (SqlException e) {
                    // Ordinary SQL callers must still see the same exception, position, code and text.
                    Assert.assertEquals(SqlException.class, e.getClass());
                    Assert.assertEquals(14, e.getPosition());
                    Assert.assertEquals(0, e.getErrorCode());
                    TestUtils.assertEquals("[-1]: table busy [reason=pool size exceeded]", e.getFlyweightMessage());
                    Assert.assertTrue(e.isTableBusy());
                }
            }
            assertQuery("SELECT * FROM symbols").noLeakCheck().expectSize().returns("sym\n");
        });
    }

    private void assertReaderPoolExhaustionRetries(String busyTableName, boolean isFactoryCached) throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT, 1000);
        assertMemoryLeak(() -> {
            final long now = 1_700_000_000_000_000L;
            setCurrentMicros(now);
            try {
                execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE symbols (sym SYMBOL)");
                execute("INSERT INTO symbols VALUES ('a')");
                execute("INSERT INTO base_price VALUES ('a', 1.0, '2020-01-01T00:00:00Z')");
                drainWalQueue();
                execute("""
                        CREATE MATERIALIZED VIEW price_1h WITH BASE base_price AS (
                            SELECT b.ts, avg(b.price) AS avg_price
                            FROM base_price b JOIN symbols s ON (sym)
                            SAMPLE BY 1h
                        ) PARTITION BY DAY
                        """);

                if (isFactoryCached) {
                    drainWalAndMatViewQueues();
                    execute("INSERT INTO base_price VALUES ('a', 2.0, '2020-01-01T01:00:00Z')");
                    drainWalQueue();
                }

                final TableToken viewToken = engine.verifyTableName("price_1h");
                final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
                final long lastRefreshBaseTxn = viewState.getLastRefreshBaseTxn();
                final TableToken busyToken = engine.verifyTableName(busyTableName);
                final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
                try (
                        TableReader ignored1 = engine.getReader(busyToken);
                        TableReader ignored2 = engine.getReader(busyToken)
                ) {
                    drainWalAndMatViewQueues();
                    assertRetrying(viewState, lastRefreshBaseTxn, 1);

                    // Retry while the pool is still full: this must remain a transient failure.
                    setCurrentMicros(now + 1_000_000L);
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues();
                    assertRetrying(viewState, lastRefreshBaseTxn, 2);
                }

                // No new base commit or manual REFRESH: releasing the readers is enough to recover.
                setCurrentMicros(now + 2_000_000L);
                drainMatViewTimerQueue(timerJob);
                drainWalAndMatViewQueues();
                Assert.assertEquals(0, viewState.getRefreshRetryCount());
                assertQuery("SELECT view_status, invalidation_reason FROM materialized_views()")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("view_status\tinvalidation_reason\nvalid\t\n");
                assertQuery("SELECT ts, avg_price FROM price_1h")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(isFactoryCached ? """
                                ts\tavg_price
                                2020-01-01T00:00:00.000000Z\t1.0
                                2020-01-01T01:00:00.000000Z\t2.0
                                """ : """
                                ts\tavg_price
                                2020-01-01T00:00:00.000000Z\t1.0
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    // A materialized view over the table of createBaseTable() that takes backfills up to 2024-01-04, a day before the
    // newest base row.
    private static void createBackfillableView(String viewName, String refreshClause) throws Exception {
        execute("CREATE MATERIALIZED VIEW " + viewName + " " + refreshClause + " AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW " + viewName + " SET REFRESH LIMIT 1 DAY");
        drainWalAndMatViewQueues();
    }

    private static void createBaseTable() throws Exception {
        execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                ('a', 3.0, '2024-01-03T00:10:00.000000Z'),
                ('a', 5.0, '2024-01-05T00:10:00.000000Z')
                """);
        drainWalQueue();
    }

    private void assertRetrying(MatViewState viewState, long lastRefreshBaseTxn, int attempts) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views()")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\nretrying\t\n");
        Assert.assertEquals(lastRefreshBaseTxn, viewState.getLastRefreshBaseTxn());
        Assert.assertEquals(attempts, viewState.getRefreshRetryCount());
    }
}
