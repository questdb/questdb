/*******************************************************************************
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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.RowExpiryCleanupJob;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.ExpiryReadPolicy;
import io.questdb.griffin.ExpiryValidationResult;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.log.LogFactory;
import io.questdb.mp.Job;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Verifies the EXPIRE ROWS row-expiry clause on MATERIALIZED VIEWs:
 * <ul>
 *     <li>{@code CREATE MATERIALIZED VIEW ... EXPIRE ROWS WHEN <pred> [CLEANUP EVERY <dur>]}</li>
 *     <li>{@code ALTER MATERIALIZED VIEW ... SET EXPIRE ROWS WHEN <pred> [CLEANUP EVERY <dur>]}</li>
 *     <li>{@code ALTER MATERIALIZED VIEW ... DROP EXPIRE}</li>
 * </ul>
 * Mat views are WAL tables, so the _meta persistence and the read-time row-expiry filter are shared
 * with plain tables; the filter is materialized-view-only ({@code isMatView()}), excluding plain tables
 * and plain views alike.
 * These tests confirm the grammar/threading and that querying a policied mat view hides expired rows.
 * A view can carry a TTL alongside the policy, and the order is fixed: TTL removes rows from the view first
 * (whole partitions, on the view's own commit), and the keep-filter computes its result from the rows that
 * stay, so a KEEP HIGHEST view with a TTL reports the highest value of the retained window and that value
 * can go down as the window moves (the {@code testTtl*} tests).
 * EXPIRE ROWS is allowed on an aggregating (SAMPLE BY) view too, advisory only: reads stay correct via the
 * read filter, but physical reclamation is best-effort since a later refresh can regenerate reclaimed rows
 * ({@link #testCreateAggregatingMatViewWithExpireAllowed()}).
 * The sweep never touches the active partition, so a view holding all its rows in one partition reclaims
 * nothing ({@link #testSinglePartitionViewReclaimsNothing()}), and an "expire recent" policy (ts > T),
 * whose expired rows are the newest ones, keeps one partition of expired-but-hidden rows on disk for as
 * long as it is written to ({@link #testExpireNewPolicyLeavesTheActivePartitionOnDisk()}). A partition
 * already compacted is swept again once a write lands back in it
 * ({@link #testBackfillReclaimsAPartitionAgain()}).
 */
public class MatViewExpireRowsTest extends AbstractCairoTest {
    private static final String PRICE_1H_SQL = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h";

    @Before
    public void setUp() {
        super.setUp();
        // Mat views are gated behind dev mode, exactly as MatViewTest enables them.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
    }

    @Test
    public void testCachedPlanCompiledDuringDropExpireUsesCurrentPolicy() throws Exception {
        assertCachedPlanCompiledDuringPolicyChange(
                " EXPIRE ROWS WHEN v < 2.0",
                """
                        k\tv
                        B\t2.0
                        C\t3.0
                        """,
                "ALTER MATERIALIZED VIEW mv DROP EXPIRE",
                """
                        k\tv
                        A\t1.0
                        B\t2.0
                        C\t3.0
                        """
        );
    }

    @Test
    public void testCachedPlanCompiledDuringFirstSetExpireUsesCurrentPolicy() throws Exception {
        assertCachedPlanCompiledDuringPolicyChange(
                "",
                """
                        k\tv
                        A\t1.0
                        B\t2.0
                        C\t3.0
                        """,
                "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 2.0",
                """
                        k\tv
                        B\t2.0
                        C\t3.0
                        """
        );
    }

    @Test
    public void testCachedPlanCompiledDuringReplacementSetExpireUsesCurrentPolicy() throws Exception {
        assertCachedPlanCompiledDuringPolicyChange(
                " EXPIRE ROWS WHEN v < 2.0",
                """
                        k\tv
                        B\t2.0
                        C\t3.0
                        """,
                "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 3.0",
                """
                        k\tv
                        C\t3.0
                        """
        );
    }

    @Test
    public void testCachedPlanCompiledInExpirePublicationWindowHidesExpiredRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();

            // Before any policy, every row is visible. This also warms the metadata cache.
            assertQuery("SELECT k, v FROM mv ORDER BY k").expectSize().noLeakCheck().returns("""
                    k\tv
                    A\t1.0
                    B\t2.0
                    C\t3.0
                    """);

            final AtomicReference<Throwable> applyError = new AtomicReference<>();
            final AtomicReference<Throwable> compileError = new AtomicReference<>();
            final AtomicReference<RecordCursorFactory> compiledFactory = new AtomicReference<>();

            final CountDownLatch swapBarrierReached = new CountDownLatch(1);
            final CountDownLatch resumeSwap = new CountDownLatch(1);
            final CountDownLatch readerGateReached = new CountDownLatch(1);
            final CountDownLatch resumeReaderOpen = new CountDownLatch(1);
            final CountDownLatch publishBarrierReached = new CountDownLatch(1);
            final CountDownLatch resumePublish = new CountDownLatch(1);

            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 2.0");

            // The WAL-apply writer marks the change as pending, then pauses (a) just before the _meta/_txn
            // swap and (b) just after the swap but before the policy epoch counter ticks the second time.
            TableWriter.setExpiryMetaSwapBarrier(() -> {
                swapBarrierReached.countDown();
                awaitOrThrow(resumeSwap, "resume the _meta/_txn swap");
            });
            TableWriter.setExpiryPolicyPublishBarrier(() -> {
                publishBarrierReached.countDown();
                awaitOrThrow(resumePublish, "resume the policy epoch publish");
            });

            // This context makes the compiler wait at the point where it opens the mv reader, so the parse
            // reads the old (no-policy) metadata before the swap and the reader opens the new metadata after it.
            final SqlExecutionContextImpl gatedCtx = new SqlExecutionContextImpl(engine, 1) {
                private boolean gateArmed = true;

                @Override
                public TableReader getReader(TableToken tableToken) {
                    if (gateArmed && "mv".contentEquals(tableToken.getTableName())) {
                        gateArmed = false;
                        readerGateReached.countDown();
                        awaitOrThrow(resumeReaderOpen, "resume the mv reader open");
                    }
                    return getCairoEngine().getReader(tableToken, getReaderPoolSupervisor());
                }
            };
            gatedCtx.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null);

            final Thread applyThread = new Thread(() -> {
                try {
                    drainWalQueue();
                } catch (Throwable th) {
                    applyError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "expire-apply");

            final Thread compileThread = new Thread(() -> {
                try {
                    compiledFactory.set(select("SELECT k, v FROM mv ORDER BY k", gatedCtx));
                } catch (Throwable th) {
                    compileError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "expire-compile");

            try {
                applyThread.start();
                assertTrue("writer did not reach the pre-swap barrier", swapBarrierReached.await(30, TimeUnit.SECONDS));
                // The change is pending and the counter has ticked once, but the on-disk metadata is still the
                // old no-policy version.

                compileThread.start();
                assertTrue("compiler did not reach the mv reader gate", readerGateReached.await(30, TimeUnit.SECONDS));
                // Parse read the old no-policy metadata, so the plan so far has no keep-filter.

                resumeSwap.countDown();
                assertTrue("writer did not reach the pre-publish barrier", publishBarrierReached.await(30, TimeUnit.SECONDS));
                // The on-disk metadata now has the policy, but the policy epoch counter has not ticked the
                // second time yet.

                resumeReaderOpen.countDown();
                compileThread.join(TimeUnit.SECONDS.toMillis(30));
                assertFalse("compile did not finish", compileThread.isAlive());
                if (compileError.get() != null) {
                    throw new AssertionError("compile failed", compileError.get());
                }

                resumePublish.countDown();
                applyThread.join(TimeUnit.SECONDS.toMillis(30));
                assertFalse("WAL apply did not finish", applyThread.isAlive());
                if (applyError.get() != null) {
                    throw new AssertionError("WAL apply failed", applyError.get());
                }
                drainWalAndMatViewQueues();

                // The cached plan must apply the new policy: row A (v < 2.0) has expired and must not appear.
                try (RecordCursorFactory factory = compiledFactory.getAndSet(null)) {
                    assertNotNull("compiler produced no factory", factory);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("""
                                k\tv
                                B\t2.0
                                C\t3.0
                                """, cursor, factory.getMetadata(), true);
                    }
                }
            } finally {
                resumeSwap.countDown();
                resumeReaderOpen.countDown();
                resumePublish.countDown();
                TableWriter.setExpiryMetaSwapBarrier(null);
                TableWriter.setExpiryPolicyPublishBarrier(null);
                applyThread.join(TimeUnit.SECONDS.toMillis(30));
                compileThread.join(TimeUnit.SECONDS.toMillis(30));
                Misc.free(compiledFactory.get());
                Misc.free(gatedCtx);
            }
        });
    }

    @Test
    public void testIncrementalRefreshAfterPolicyChangeAndNotBetweenQuery() throws Exception {
        // An EXPIRE ROWS policy change on one view discards every view's cached refresh query, so
        // the next incremental refresh of each view compiles its query again, here on pooled
        // compilers that have analyzed a NOT BETWEEN on the designated timestamp. Each refresh must
        // read only its refresh range, otherwise it writes rows outside the replace range and the
        // view turns invalid.
        assertMemoryLeak(() -> {
            createBasePriceWithRows();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + PRICE_1H_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW other AS (SELECT * FROM base_price)");
            drainWalAndMatViewQueues();
            assertQuery("price_1h ORDER BY sym, ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);

            // Enough runs for the compiler pool to hand the query to each of its compilers.
            for (int i = 0; i < 30; i++) {
                assertQuery("SELECT count() FROM base_price WHERE ts NOT BETWEEN '2024-09-10T12:00' AND '2024-09-10T12:59'")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
            }
            // The policy expires none of the 2024 rows.
            execute("ALTER MATERIALIZED VIEW other SET EXPIRE ROWS WHEN ts < '2000-01-01'");
            execute("INSERT INTO base_price VALUES ('jpyusd', 103.27, '2024-09-10T14:05')");
            drainWalAndMatViewQueues();

            assertQuery("SELECT view_name, view_status, invalidation_reason FROM materialized_views() ORDER BY view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            other\tvalid\t
                            price_1h\tvalid\t
                            """);
            assertQuery("price_1h ORDER BY sym, ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.27\t2024-09-10T14:00:00.000000Z
                    """);
            assertSqlCursors(PRICE_1H_SQL + " ORDER BY sym, ts", "price_1h ORDER BY sym, ts");
            assertQuery("other ORDER BY sym, ts").noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.32\t2024-09-10T12:01:00.000000Z
                    gbpusd\t1.323\t2024-09-10T12:02:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:02:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:02:00.000000Z
                    jpyusd\t103.27\t2024-09-10T14:05:00.000000Z
                    """);
            assertSqlCursors("base_price ORDER BY sym, ts", "other ORDER BY sym, ts");
        });
    }

    @Test
    public void testInsertSelectCompiledDuringDropExpireUsesCurrentPolicy() throws Exception {
        assertInsertSelectCompiledDuringPolicyChange(
                " EXPIRE ROWS WHEN v < 2.0",
                "ALTER MATERIALIZED VIEW mv DROP EXPIRE",
                """
                        k\tv
                        A\t1.0
                        B\t2.0
                        C\t3.0
                        """
        );
    }

    @Test
    public void testInsertSelectCompiledDuringFirstSetExpireUsesCurrentPolicy() throws Exception {
        assertInsertSelectCompiledDuringPolicyChange(
                "",
                "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 2.0",
                """
                        k\tv
                        B\t2.0
                        C\t3.0
                        """
        );
    }

    @Test
    public void testInsertSelectCompiledDuringReplacementSetExpireUsesCurrentPolicy() throws Exception {
        assertInsertSelectCompiledDuringPolicyChange(
                " EXPIRE ROWS WHEN v < 2.0",
                "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 3.0",
                """
                        k\tv
                        C\t3.0
                        """
        );
    }

    @Test
    public void testAlterViewCompiledDuringDropExpireUsesCurrentDependencies() throws Exception {
        assertViewCompiledDuringPolicyChange(
                " EXPIRE ROWS WHEN v < 2.0",
                "CREATE VIEW v1 AS (SELECT k FROM mv)",
                "ALTER MATERIALIZED VIEW mv DROP EXPIRE",
                "ALTER VIEW v1 AS (SELECT k FROM mv)",
                "k\nA\nB\nC\n",
                null,
                "v"
        );
    }

    @Test
    public void testCreateOrReplaceViewCompiledDuringReplacementSetExpireUsesCurrentDependencies() throws Exception {
        assertViewCompiledDuringPolicyChange(
                " EXPIRE ROWS WHEN v < 2.0",
                "CREATE VIEW v1 AS (SELECT k FROM mv)",
                "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN ts < '2024-01-03'",
                "CREATE OR REPLACE VIEW v1 AS (SELECT k FROM mv)",
                "k\nC\n",
                "ts",
                "v"
        );
    }

    @Test
    public void testCreateViewCompiledDuringFirstSetExpireUsesCurrentDependencies() throws Exception {
        assertViewCompiledDuringPolicyChange(
                "",
                null,
                "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 2.0",
                "CREATE VIEW v1 AS (SELECT k FROM mv)",
                "k\nB\nC\n",
                "v",
                "ts"
        );
    }

    @Test
    public void testCachedPlanInvalidatedAcrossSetAndDropExpire() throws Exception {
        // A cached/prepared SELECT factory compiled before a policy exists must not keep returning expired
        // rows after SET EXPIRE: the metadata-version bump invalidates it, so the next execution throws
        // TableReferenceOutOfDateException and the caller recompiles with the read filter applied. DROP EXPIRE
        // invalidates it again, restoring the unfiltered plan. Mirrors the pgwire/http prepared-statement cache
        // recompile-on-stale contract across policy transitions.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')""");
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();

            try (RecordCursorFactory factory = select("select k, v from mv order by k")) {
                // Before any policy: the cached plan sees every row.
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("k\tv\nA\t1.0\nB\t2.0\nC\t3.0\n", cursor, factory.getMetadata(), true);
                }

                // SET a policy: the metadata version bumps, so the cached plan is now stale and must not run.
                execute("alter materialized view mv set expire rows when v < 2.0");
                drainWalAndMatViewQueues();
                try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                    org.junit.Assert.fail("cached plan must be invalidated by SET EXPIRE");
                } catch (TableReferenceOutOfDateException expected) {
                    // expected -- the caller must recompile
                }
            }

            // A recompiled read applies the filter: v < 2.0 is expired, so A is hidden; B and C remain.
            assertQuery("select k, v from mv order by k").noLeakCheck().returns("k\tv\nB\t2.0\nC\t3.0\n");

            // DROP the policy: the cached plan is invalidated again; a recompiled read is unfiltered.
            execute("alter materialized view mv drop expire");
            drainWalAndMatViewQueues();
            assertQuery("select k, v from mv order by k").sizeMayVary().noLeakCheck().returns("k\tv\nA\t1.0\nB\t2.0\nC\t3.0\n");
        });
    }

    @Test
    public void testCleanupAfterRestartKeepsWalPendingRowCount() throws Exception {
        // After a restart, the first job to initialise a table's txn tracker must also set the pending-row
        // floor, or applying the pre-restart backlog subtracts rows that were never counted. Here the
        // cleanup job initialises the tracker before the startup scan does, so the count went to -2.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) partition by day expire rows when ts < '2024-01-01'");
            execute("insert into base values ('A', 1.0, '2024-01-02T00:00:00.000000Z'), ('B', 2.0, '2024-01-03T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            // The refresh commits two more rows to the view's WAL, which nothing applies before the restart.
            execute("insert into base values ('C', 3.0, '2024-01-04T00:00:00.000000Z'), ('D', 4.0, '2024-01-05T00:00:00.000000Z')");
            drainWalQueue();
            drainMatViewQueue(engine);
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                final TableToken token = restarted.verifyTableName("mv");
                assertFalse(restarted.getTableSequencerAPI().isTxnTrackerInitialised(token));
                final String predicate;
                try (TableMetadata metadata = restarted.getTableMetadata(token)) {
                    predicate = metadata.getExpiryPredicate();
                }
                try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(restarted)) {
                    assertFalse(job.cleanupTable(token, predicate));
                }
                // The backlog defers the sweep, but only after the job has initialised the tracker.
                assertTrue(restarted.getTableSequencerAPI().isTxnTrackerInitialised(token));

                drainWalQueue(restarted);
                assertQuery("select table_row_count, wal_pending_row_count from tables() where table_name = 'mv'")
                        .withEngine(restarted)
                        .withContext(restartedContext)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                table_row_count\twal_pending_row_count
                                4\t0
                                """);
            }
        });
    }

    @Test
    public void testCountReflectsKeepLatestReadFilter() throws Exception {
        // All rows land in one (active) partition that cleanup never touches, so a superseded row stays on
        // disk. count() must still reflect the read filter (one latest row per key), not the raw row count.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +   // superseded (non-active partition)
                    "('A', 2.0, '2024-01-02T00:00:00.000000Z')," +   // superseded (non-active partition)
                    "('B', 3.0, '2024-01-01T00:00:00.000000Z')," +   // superseded (non-active partition)
                    "('A', 4.0, '2024-01-03T00:00:00.000000Z')," +   // latest A (active partition)
                    "('B', 5.0, '2024-01-02T00:00:00.000000Z')");    // latest B (non-active partition)
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows keep latest partition by k");
            drainWalAndMatViewQueues();
            // NO cleanup: all 5 rows are physically present across 3 partitions. The read filter must still
            // show exactly the latest row per key, and count() must agree.
            assertQuery("select k, v from mv order by k").expectSize().noLeakCheck().returns("k\tv\nA\t4.0\nB\t5.0\n");
            assertQuery("select count() c from mv").noRandomAccess().expectSize().noLeakCheck().returns("c\n2\n");
            assertQuery("select count(distinct k) c from mv").noRandomAccess().expectSize().noLeakCheck().returns("c\n2\n");
        });
    }

    @Test
    public void testExpireScalarCustomCleanupCompactsAndWipes() throws Exception {
        // A non-time (custom) scalar predicate has no bounds fast-path, so cleanup classifies via the count
        // scan: a fully-expired partition is wiped, a partial one compacted.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +   // v<2 -> expired (d1 partial)
                    "('B', 5.0, '2024-01-01T00:00:00.000000Z')," +   // kept
                    "('C', 1.5, '2024-01-02T00:00:00.000000Z')," +   // v<2 -> d2 fully expired
                    "('D', 9.0, '2024-01-03T00:00:00.000000Z')");    // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();

            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\t5.0
                    D\t9.0
                    """);
        });
    }

    @Test
    public void testExpireScalarCleanupKeepsNullPredicateRow() throws Exception {
        // A row whose scalar predicate operand is NULL is KEPT here: QuestDB comparisons are two-valued,
        // so "v < 2.0" is FALSE for a NULL v, not TRUE. Physical cleanup must not delete it: the partial
        // partition compacts but retains the NULL row. The cleanup reads the view through its keep-filter,
        // so this guards the NULL handling of its survivor scan. A predicate that IS true
        // on a NULL operand expires the row instead -- see
        // testExpireScalarNullRowsFollowPredicateTruthValue.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +   // v<2 -> expired (d1 partial)
                    "('C', null, '2024-01-01T00:00:00.000000Z')," +  // NULL -> kept (d1)
                    "('B', 1.5, '2024-01-02T00:00:00.000000Z')," +   // v<2 -> d2 fully expired
                    "('D', 9.0, '2024-01-03T00:00:00.000000Z')");    // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();

            // d1 partial (A expired, C null kept) -> 1 row; d2 fully expired -> wiped; active d3 kept.
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    C\tnull
                    D\t9.0
                    """);
        });
    }

    @Test
    public void testExpireScalarCleanupKeepsRowsEqualityDoesNotMatch() throws Exception {
        // The sweep must evaluate an equality with the same comparison a read uses. None of these
        // predicates matches a row: the FLOAT 0.1 widens to a DOUBLE that differs from the literal 0.1 by
        // more than the comparison tolerance, 257 is no BYTE value, and 2147483648 is no INT value (its
        // 32-bit truncation is the INT NULL sentinel). The read filter shows every row, so the sweep must
        // leave every row on disk.
        assertMemoryLeak(() -> {
            execute("create table base (f float, b byte, i int, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    (0.1, 1, null, '2024-01-01T00:00:00.000000Z'),
                    (0.2, 2, 2, '2024-01-01T01:00:00.000000Z'),
                    (0.1, 1, null, '2024-01-02T00:00:00.000000Z'),
                    (0.3, 3, 3, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            final String expected = """
                    f\tb\ti\tts
                    0.1\t1\tnull\t2024-01-01T00:00:00.000000Z
                    0.2\t2\t2\t2024-01-01T01:00:00.000000Z
                    0.1\t1\tnull\t2024-01-02T00:00:00.000000Z
                    0.3\t3\t3\t2024-01-03T00:00:00.000000Z
                    """;
            for (String predicate : new String[]{"f = 0.1", "0.1 = f", "b = 257", "i = 2147483648"}) {
                execute("create materialized view mv as (select * from base) expire rows when " + predicate);
                drainWalAndMatViewQueues();
                assertQuery("select f, b, i, ts from mv order by ts").timestamp("ts").noLeakCheck().returns(expected);

                assertFalse(predicate, sweepExpiredRows("mv"));
                assertQuery("select count() p, sum(numRows) r from table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");
                assertQuery("select f, b, i, ts from mv order by ts").timestamp("ts").noLeakCheck().returns(expected);

                execute("drop materialized view mv");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testExpireScalarCleanupHourlyPartitionsCompactAndWipe() throws Exception {
        // Physical reclamation on PARTITION BY HOUR: partition floors and bounds are hourly, so the sweep
        // must wipe a fully-expired hour, compact a partial hour to its survivors, and leave a kept row
        // sitting exactly on the next hour's floor untouched by the previous hour's range.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by hour wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-05T00:15:00.000000Z')," +  // v<2 -> h00 fully expired -> wiped
                    "('B', 1.5, '2024-01-05T01:20:00.000000Z')," +  // v<2 -> expired (h01 partial)
                    "('C', 5.0, '2024-01-05T01:40:00.000000Z')," +  // kept (h01 survivor)
                    "('D', 6.0, '2024-01-05T02:00:00.000000Z')," +  // kept; exactly on the h02 floor
                    "('E', 9.0, '2024-01-05T03:00:00.000000Z')");   // active partition
            drainWalAndMatViewQueues();
            // The passthrough view mirrors the base's HOUR partitioning.
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n4\t5\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            final boolean reclaimed;
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                reclaimed = job.cleanupTable(token, predicate);
            }
            assertTrue("hourly sweep must reclaim", reclaimed);
            drainWalAndMatViewQueues();

            // h00 wiped; h01 compacted to C; the h02 boundary row and the active h03 stay untouched.
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t3\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    C\t5.0
                    D\t6.0
                    E\t9.0
                    """);
        });
    }

    @Test
    public void testExpireScalarCleanupNanoTimestampCompactsAndWipes() throws Exception {
        // A TIMESTAMP_NS designated timestamp has no partition-bounds fast path, so cleanup classifies via
        // the survivor count scan. The scan's partition-range bind variables must carry the column's native
        // unit (nanos): a partial partition compacts to its survivors, a fully-expired one is wiped.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp_ns) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000000Z')," +   // v<2 -> expired (d1 partial)
                    "('B', 5.0, '2024-01-01T00:00:00.000000000Z')," +   // kept
                    "('C', 1.5, '2024-01-02T00:00:00.000000000Z')," +   // v<2 -> d2 fully expired
                    "('D', 9.0, '2024-01-03T00:00:00.000000000Z')");    // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();

            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\t5.0
                    D\t9.0
                    """);
        });
    }

    @Test
    public void testExpireScalarCleanupNanoTimestampKeepsLiveRows() throws Exception {
        // Cleanup on a TIMESTAMP_NS view must never remove live rows. Nothing satisfies v < 0 here, so a
        // sweep must leave every partition intact. The survivor scan's partition-range bind variables carry
        // nano floors typed as nanos; a unit mismatch there mis-scales the scan interval, and an interval
        // that misses the partition's rows counts zero survivors and wipes the whole (fully live) partition
        // via an empty REPLACE_RANGE.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp_ns) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000000Z')," +
                    "('B', 5.0, '2024-01-02T00:00:00.000000000Z')," +
                    "('C', 9.0, '2024-01-03T00:00:00.000000000Z')");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 0.0");
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t3\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();

            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t3\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    A\t1.0
                    B\t5.0
                    C\t9.0
                    """);
        });
    }

    @Test
    public void testExpireScalarCleanupNanoTimestampLogsPartitionsInNanos() throws Exception {
        // Cleanup logs each partition it compacts or wipes by its floor, which a TIMESTAMP_NS table holds in
        // nanos. The log line formats the floor with the table's timestamp driver, so it names the partition's
        // actual day. A guaranteed logger keeps a full log ring from dropping these INFO lines.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp_ns) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000000Z')," +   // v<2 -> expired (d1 partial)
                    "('B', 5.0, '2024-01-01T00:00:00.000000000Z')," +   // kept
                    "('C', 1.5, '2024-01-02T00:00:00.000000000Z')," +   // v<2 -> d2 fully expired
                    "('D', 9.0, '2024-01-03T00:00:00.000000000Z')");    // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            final LogCapture capture = new LogCapture();
            LogFactory.enableGuaranteedLogging(RowExpiryCleanupJob.class);
            capture.start();
            try {
                try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                    job.cleanupTable(token, predicate);
                }
                capture.drain();
                capture.assertLoggedRE("compacted expired-rows partition \\[table=mv, partitionTs=2024-01-01T00:00:00\\.000000000Z]");
                capture.assertLoggedRE("reclaimed fully-expired partition \\[table=mv, partitionTs=2024-01-02T00:00:00\\.000000000Z]");
            } finally {
                capture.stop();
                LogFactory.disableGuaranteedLogging(RowExpiryCleanupJob.class);
            }
            drainWalAndMatViewQueues();
        });
    }

    @Test
    public void testExpireScalarCleanupReclaimsOldPartition() throws Exception {
        // The physical cleanup reclaims on a mat view via REPLACE_RANGE (DROP PARTITION via SQL is rejected
        // for mat views). Here a wholly-below-threshold partition is wiped.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts < '2024-01-02T00:00:00.000000Z'");
            drainWalAndMatViewQueues();

            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();

            // 01-01 lies wholly below the threshold -> reclaimed; 01-02 (active-protected check aside) and
            // 01-03 retained. The read filter already hid A; now its storage is gone too.
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\t2.0
                    C\t3.0
                    """);
        });
    }

    @Test
    public void testExpireScalarKeepsNullPredicateRows() throws Exception {
        // A row whose predicate is not TRUE (here a NULL v under "v < 2.0", which QuestDB evaluates as
        // FALSE) is KEPT, not expired: the read filter is NOT (pred), which is TRUE for it. This
        // holds for this predicate, not for every predicate over a NULL operand -- see
        // testExpireScalarNullRowsFollowPredicateTruthValue.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-05T00:00:00.000000Z')," +   // v < 2 -> expired
                    "('B', 5.0, '2024-01-06T00:00:00.000000Z')," +   // v >= 2 -> kept
                    "('C', null, '2024-01-07T00:00:00.000000Z')");   // v NULL -> kept (UNKNOWN predicate)
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\t5.0
                    C\tnull
                    """);
        });
    }

    @Test
    public void testExpireScalarNullRowsFollowPredicateTruthValue() throws Exception {
        // A row expires exactly when its predicate is TRUE. QuestDB comparisons are two-valued -- a
        // comparison with a NULL operand is FALSE, not UNKNOWN -- so whether a NULL row survives is a
        // property of the predicate, not of the policy: "v < 2.0" is FALSE for a NULL v and keeps the row,
        // while "NOT (v >= 2.0)", "v != 5.0" and "NOT (sym = 'BBB')" are TRUE for it and expire it. Two
        // spellings that read as the same rule therefore differ on NULL rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('AAA', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('BBB', 5.0, '2024-01-06T00:00:00.000000Z'),
                    (NULL, NULL, '2024-01-07T00:00:00.000000Z'),
                    ('CCC', 0.5, '2024-01-08T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv_lt AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            execute("CREATE MATERIALIZED VIEW mv_not AS (SELECT * FROM base) EXPIRE ROWS WHEN NOT (v >= 2.0)");
            execute("CREATE MATERIALIZED VIEW mv_ne AS (SELECT * FROM base) EXPIRE ROWS WHEN v != 5.0");
            execute("CREATE MATERIALIZED VIEW mv_not_sym AS (SELECT * FROM base) EXPIRE ROWS WHEN NOT (sym = 'BBB')");
            drainWalAndMatViewQueues();

            // "v < 2.0" is FALSE for the NULL v, so that row is kept.
            assertQuery("SELECT sym, v FROM mv_lt ORDER BY ts").noLeakCheck().returns("""
                    sym\tv
                    BBB\t5.0
                    \tnull
                    """);
            // "NULL >= 2.0" is FALSE, so the NOT is TRUE and the NULL row expires.
            assertQuery("SELECT sym, v FROM mv_not ORDER BY ts").noLeakCheck().returns("""
                    sym\tv
                    BBB\t5.0
                    """);
            // "NULL != 5.0" is TRUE, so the NULL row expires here too.
            assertQuery("SELECT sym, v FROM mv_ne ORDER BY ts").noLeakCheck().returns("""
                    sym\tv
                    BBB\t5.0
                    """);
            // Same for a negated SYMBOL equality: "NULL = 'BBB'" is FALSE, so the NOT is TRUE.
            assertQuery("SELECT sym, v FROM mv_not_sym ORDER BY ts").noLeakCheck().returns("""
                    sym\tv
                    BBB\t5.0
                    """);

            // The cleanup sweep computes the same keep-filter, so it physically removes the NULL row the
            // negated predicate expires: the 2024-01-05 and 2024-01-07 partitions go, 2024-01-06 stays, and
            // the active 2024-01-08 partition is left for a later sweep.
            final TableToken token = engine.verifyTableName("mv_not");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv_not')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
        });
    }

    @Test
    public void testInconvertibleTextInPolicyReadsAsNull() throws Exception {
        // A read applies the policy as NOT (<policy>), so a row value the policy cannot convert to a timestamp failed
        // every read of the view. The value reads as NULL instead: the policy does not hold for its row, which stays
        // visible as a row with a NULL value does, and the row whose value matches still expires.
        assertMemoryLeak(() -> {
            for (String timestampType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                execute("CREATE TABLE base (ts " + timestampType + ", sym SYMBOL, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE MATERIALIZED VIEW v_sym AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN sym");
                execute("CREATE MATERIALIZED VIEW v_str AS (SELECT * FROM base) EXPIRE ROWS WHEN ts = s");
                // IN reads the text of a row as "=" does, alone after IN as in a list: the epoch number of the row's
                // instant in the unit of its timestamp, and its PostgreSQL date with a zone name, expire their rows
                execute("CREATE MATERIALIZED VIEW v_in_str AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN s");
                execute("CREATE MATERIALIZED VIEW v_in_list AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN (s, '1999')");
                final String epoch = timestampType.equals("TIMESTAMP") ? "1704189600000000" : "1704189600000000000";
                execute("""
                        INSERT INTO base VALUES
                        ('2024-01-01T08:00:00.000000Z', '2024-01-01T08:00:00.000000Z', '2024-01-01T08:00:00.000000Z'),
                        ('2024-01-02T10:00:00.000000Z', '#', '#'),
                        ('2024-01-02T11:00:00.000000Z', '2024-01-02 06:00:00EST', '2024-01-02 06:00:00EST'),
                        ('2024-01-03T10:00:00.000000Z', 'not a timestamp', 'not a timestamp')
                        """.replace("#", epoch));
                drainWalAndMatViewQueues();
                final String fraction = timestampType.equals("TIMESTAMP") ? "000000" : "000000000";
                final String expected = "ts\tsym\ts\n2024-01-03T10:00:00." + fraction + "Z\tnot a timestamp\tnot a timestamp\n";
                assertQuery("SELECT * FROM v_sym").timestamp("ts").noLeakCheck().returns(expected);
                assertQuery("SELECT * FROM v_str").timestamp("ts").noLeakCheck().returns(expected);
                assertQuery("SELECT * FROM v_in_str").timestamp("ts").noLeakCheck().returns(expected);
                assertQuery("SELECT * FROM v_in_list").timestamp("ts").noLeakCheck().returns(expected);
                // the plan shows the policy as a query states it, the conversion of its text being transparent, and
                // the bound tree records the conversion of the text the comparison reads, at the column's type
                assertQuery("SELECT * FROM v_str").noLeakCheck().withBatchPlanContaining("Table Scan", "v_str", "filter: ts != timestamp_text_exact(s,").assertsPlanContaining("filter: ts!=s\n");
                assertQuery("SELECT * FROM v_str").noLeakCheck().assertsLogicalPlan("""
                        Project
                          columns: [ts, sym, s]
                          Filter
                            predicate: ts != timestamp_text_exact(s, #)
                            Scan
                              table: v_str
                              columns: [ts, sym, s]
                        """.replace("#", timestampType));
                assertQuery("SELECT ts FROM base").timestamp("ts").expectSize().noLeakCheck().returns(
                        "ts\n2024-01-01T08:00:00." + fraction + "Z\n2024-01-02T10:00:00." + fraction + "Z\n2024-01-02T11:00:00." + fraction
                                + "Z\n2024-01-03T10:00:00." + fraction + "Z\n");
                // outside a policy the same predicates still fail on the value
                final String inSymbol = "SELECT * FROM base WHERE ts IN sym";
                assertExceptionNoLeakCheck(inSymbol, inSymbol.indexOf("sym"), "inconvertible value: `not a timestamp` [SYMBOL -> " + timestampType + "]");
                assertExceptionNoLeakCheck("SELECT * FROM base WHERE ts = s", 30, "inconvertible value: `not a timestamp` [STRING -> " + timestampType + "]");
                execute("DROP MATERIALIZED VIEW v_sym");
                execute("DROP MATERIALIZED VIEW v_str");
                execute("DROP MATERIALIZED VIEW v_in_str");
                execute("DROP MATERIALIZED VIEW v_in_list");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testInconvertibleTextInPolicyReadsAsNullForEveryColumnType() throws Exception {
        // A policy converts each value as the same predicate converts it in a query, by the same parse, and reads only
        // a value the query fails on as NULL: the view keeps or hides the row of such a value as it keeps or hides the
        // row of NULL text. Row 0 holds NULL text; the other rows hold text a query reads in forms other than a
        // timestamp literal, numbers at and beyond the bounds of each type, text of one and of more characters, and
        // text a query rejects. The verdict of each row comes from the predicate evaluated in a query over that row.
        assertMemoryLeak(() -> {
            final String[] texts = {
                    "2024-01-01T00:00:00.000000Z",
                    "1704067200000000000",
                    "1704067200000000",
                    "1704067200000",
                    "2024-01-01 Z",
                    "2024-01-01 EST",
                    "2024-01-01 +01:00",
                    "2024-01-01 03:00:00.123+0100",
                    "3000-01-01T00:00:00Z",
                    "3000-01-01 00:00:00+00",
                    "2024-01-01 03:00:00 UTC",
                    "127",
                    "128",
                    "-128",
                    "-129",
                    "32767",
                    "32768",
                    "2147483647",
                    "2147483648",
                    "-2147483647",
                    "-2147483648",
                    "9223372036854775807",
                    "9223372036854775808",
                    "1_000",
                    "1.5",
                    "1.25",
                    "1.255",
                    "-0.0",
                    "1e39",
                    "123456789012345678901234567890",
                    "",
                    "a",
                    "d",
                    "ab",
                    "\u00e9",
                    "\ud83d\ude00",
                    "not a value"
            };
            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP, k INT, b BYTE, sh SHORT, ch CHAR, i INT, l LONG, f FLOAT, v DOUBLE, d DATE, t TIMESTAMP,
                        tn TIMESTAMP_NS, s STRING, vc VARCHAR, sym SYMBOL
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            final StringSink insert = new StringSink();
            insert.put("INSERT INTO base VALUES ");
            for (int k = 0; k <= texts.length; k++) {
                final String text = k == 0 ? "NULL" : '\'' + texts[k - 1] + '\'';
                insert.put(k == 0 ? "" : ", ").put("(").put(k).put("::timestamp, ").put(k)
                        .put(", 127, 32767, 'a', 2147483647, 9223372036854775807, 1.5, 1.5, '2024-01-01T00:00:00.000Z', ")
                        .put("'2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', ")
                        .put(text).put(", ").put(text).put(", ").put(text).put(')');
            }
            execute(insert);
            drainWalAndMatViewQueues();
            final ObjList<String> policies = new ObjList<>();
            for (String column : new String[]{"b", "sh", "ch", "i", "l", "f", "v", "d", "t", "tn"}) {
                for (String text : new String[]{"s", "vc", "sym"}) {
                    for (String operator : new String[]{"=", "<", "!="}) {
                        policies.add(column + ' ' + operator + ' ' + text);
                    }
                }
            }
            for (String text : new String[]{"s", "vc"}) {
                policies.add("dateadd(" + text + ", 1, t) > t");
                policies.add(text + "::decimal(10, 2) > 1");
                policies.add(text + "::decimal(30, 2) < 2");
                policies.add(text + "::decimal(60, 2) != 1");
            }
            for (int i = 0, n = policies.size(); i < n; i++) {
                final String policy = policies.getQuick(i);
                try {
                    execute("CREATE MATERIALIZED VIEW mv" + i + " AS (SELECT * FROM base) EXPIRE ROWS WHEN " + policy);
                } catch (SqlException e) {
                    // a policy refuses only a predicate that a query refuses as well
                    TestUtils.assertContains(e.getFlyweightMessage(), "there is no matching operator");
                    assertExceptionNoLeakCheck("SELECT k FROM base WHERE " + policy, -1, "there is no matching operator");
                    policies.setQuick(i, null);
                }
            }
            drainWalAndMatViewQueues();
            final StringSink expected = new StringSink();
            int rejected = 0;
            for (int i = 0, n = policies.size(); i < n; i++) {
                final String policy = policies.getQuick(i);
                if (policy == null) {
                    continue;
                }
                final boolean isNullKept = isKeptByQuery(policy, 0);
                expected.clear();
                expected.put("k\n");
                for (int k = 0; k <= texts.length; k++) {
                    boolean isKept;
                    try {
                        isKept = isKeptByQuery(policy, k);
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                        isKept = isNullKept;
                        rejected++;
                    }
                    if (isKept) {
                        expected.put(k).put('\n');
                    }
                }
                assertQuery("SELECT k FROM mv" + i + " ORDER BY k").noLeakCheck().returns(expected);
                // the plan shows the filter of a read as a query states it, the conversion being transparent
                assertEquals(policy, filterOf("EXPLAIN SELECT * FROM base WHERE NOT (" + policy + ")"), filterOf("EXPLAIN SELECT * FROM mv" + i));
            }
            assertTrue(rejected > 0);
            // an empty symbol reads as the CHAR 0, as empty text and NULL do, rather than failing the query
            assertQuery("SELECT k, ch < sym lt, sym < ch gt FROM base WHERE sym = '' OR sym IS NULL ORDER BY k").noLeakCheck().returns("""
                    k\tlt\tgt
                    0\tfalse\tfalse
                    31\tfalse\tfalse
                    """);
        });
    }

    @Test
    public void testInconvertibleTextInPolicyReadsAsNullForEveryTemporalAndTextType() throws Exception {
        // Each predicate reads as its SQL says, with a text value that does not convert, empty text included, reading
        // as NULL: rows 1 to 3 hold timestamp text, row 4 NULL, rows 5 and 6 text that spells no timestamp, row 6 in
        // a partition of its own. "!=" holds for NULL and so expires the NULL row and both rows whose text does not
        // convert, and in an OR the other operand still expires the row of such a value.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP, k INT, t_ts TIMESTAMP, t_ns TIMESTAMP_NS, t_d DATE, x_s STRING, x_vc VARCHAR, x_sym SYMBOL
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z',
                        '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z'),
                    ('2024-01-01T01:00:00.000000Z', 2, '2024-01-01T09:00:00.000Z', '2024-01-01T09:00:00.000Z', '2024-01-01T09:00:00.000Z',
                        '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z'),
                    ('2024-01-02T00:00:00.000000Z', 3, '2024-01-01T07:00:00.000Z', '2024-01-01T07:00:00.000Z', '2024-01-01T07:00:00.000Z',
                        '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z'),
                    ('2024-01-02T01:00:00.000000Z', 4, '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z',
                        NULL, NULL, NULL),
                    ('2024-01-03T00:00:00.000000Z', 5, '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z',
                        'not a timestamp', 'not a timestamp', 'not a timestamp'),
                    ('2024-01-04T00:00:00.000000Z', 6, '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z', '2024-01-01T08:00:00.000Z',
                        '', '', '')
                    """);
            drainWalAndMatViewQueues();
            final String[][] predicates = {
                    {"$t = $x", "2,3,4,5,6"},
                    {"$t != $x", "1"},
                    {"$t < $x", "1,2,4,5,6"},
                    {"$t BETWEEN $x AND '2025-01-01'", "3,4,5,6"},
                    {"$t IN $x", "2,3,4,5,6"},
                    {"$t IN ($x, $x)", "2,3,4,5,6"},
                    {"$t = $x OR k = 2", "3,4,5,6"},
                    {"$t = $x OR k = 5", "2,3,4,6"}
            };
            final String[] temporalColumns = {"t_ts", "t_ns", "t_d"};
            final String[][] textColumns = {{"x_s", "STRING"}, {"x_vc", "VARCHAR"}, {"x_sym", "SYMBOL"}};
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (String temporal : temporalColumns) {
                    for (String[] text : textColumns) {
                        for (int i = 0; i < predicates.length; i++) {
                            final String predicate = predicates[i][0].replace("$t", temporal).replace("$x", text[0]);
                            execute("CREATE MATERIALIZED VIEW mv" + i + " AS (SELECT * FROM base) EXPIRE ROWS WHEN " + predicate);
                        }
                        drainWalAndMatViewQueues();
                        for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                            sqlExecutionContext.setJitMode(mode);
                            for (int i = 0; i < predicates.length; i++) {
                                final String predicate = predicates[i][0].replace("$t", temporal).replace("$x", text[0]);
                                assertQuery("SELECT k FROM mv" + i + " ORDER BY k").noLeakCheck()
                                        .returns("k\n" + predicates[i][1].replace(",", "\n") + "\n");
                                if (predicates[i][0].equals("$t IN $x") && !text[1].equals("SYMBOL")) {
                                    // a single STRING or VARCHAR value is an interval search, which matches no row
                                    // for text that spells no interval, in a policy or not
                                    assertQuery("SELECT k FROM base WHERE " + predicate).noLeakCheck().returns("k\n1\n");
                                } else {
                                    assertExceptionNoLeakCheck("SELECT k FROM base WHERE " + predicate, -1, "inconvertible value: `not a timestamp` [" + text[1] + " -> ");
                                }
                            }
                        }
                        sqlExecutionContext.setJitMode(jitMode);
                        for (int i = 0; i < predicates.length; i++) {
                            execute("DROP MATERIALIZED VIEW mv" + i);
                        }
                        drainWalAndMatViewQueues();
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testInconvertibleTextInPolicyAfterAlterSetExpire() throws Exception {
        // A policy set on a view that already holds a value the policy cannot convert binds without reading a row,
        // and every read after it keeps that row visible.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T08:00:00.000000Z', '2024-01-01T08:00:00.000000Z', '2024-01-01T08:00:00.000000Z'),
                    ('2024-01-03T10:00:00.000000Z', 'not a timestamp', 'not a timestamp')
                    """);
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN ts IN sym OR ts = s");
            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM mv").timestamp("ts").noLeakCheck().returns("""
                    ts\tsym\ts
                    2024-01-03T10:00:00.000000Z\tnot a timestamp\tnot a timestamp
                    """);
        });
    }

    @Test
    public void testInconvertibleTextInPolicyIsSweptAsReadsHideIt() throws Exception {
        // The cleanup sweep reads the view through its policy, as every read does, so it deletes exactly the rows a
        // read hides. A value that does not convert reads as NULL in both: "=" keeps its row, so the sweep compacts
        // its partition around it, and "!=" hides it, as it hides a NULL value's row, so the sweep deletes it. E holds
        // the epoch number of its timestamp in the column's microseconds, and F a PostgreSQL date form, which text and a
        // symbol compared with a TIMESTAMP read, so "=" expires them and "!=" never deletes them. G spells a timestamp
        // beyond TIMESTAMP_NS, which converts as text and as a symbol, but equals the timestamp of G in neither. Neither
        // sweep fails on a value.
        assertMemoryLeak(() -> {
            for (String text : new String[]{"s", "vc", "sym"}) {
                for (String[] policy : new String[][]{
                        {"ts = " + text, "B\nG\nD\n", "name\tnumRows\n2024-01-01\t2\n2024-01-03\t1\n"},
                        {"ts != " + text, "A\nE\nF\nC\n", "name\tnumRows\n2024-01-01\t3\n2024-01-02\t1\n2024-01-03\t1\n"}
                }) {
                    execute("CREATE TABLE base (k SYMBOL, ts TIMESTAMP, s STRING, vc VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("""
                            INSERT INTO base VALUES
                            ('A', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                            ('B', '2024-01-01T01:00:00.000000Z', 'not a timestamp', 'not a timestamp', 'not a timestamp'),
                            ('E', '2024-01-01T02:00:00.000000Z', '1704074400000000', '1704074400000000', '1704074400000000'),
                            ('F', '2024-01-01T05:00:00.000000Z', '2024-01-01 EST', '2024-01-01 EST', '2024-01-01 EST'),
                            ('G', '2024-01-01T06:00:00.000000Z', '3000-01-01T00:00:00Z', '3000-01-01T00:00:00Z', '3000-01-01T00:00:00Z'),
                            ('C', '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z'),
                            ('D', '2024-01-03T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z')
                            """);
                    drainWalAndMatViewQueues();
                    execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN " + policy[0]);
                    drainWalAndMatViewQueues();
                    final String expected = "k\n" + policy[1];
                    assertQuery("SELECT k FROM mv ORDER BY ts").noLeakCheck().returns(expected);
                    // a query over the rows whose values convert reads them as the policy does
                    assertQuery("SELECT k FROM base WHERE k != 'B' AND NOT (" + policy[0] + ") ORDER BY ts").noLeakCheck()
                            .returns(expected.replace("B\n", ""));
                    final LogCapture capture = new LogCapture();
                    capture.start();
                    try {
                        assertTrue(policy[0], sweepExpiredRows("mv"));
                        capture.drain();
                        capture.assertNotLogged("row-expiry partition cleanup failed");
                    } finally {
                        capture.stop();
                    }
                    // every non-active partition holds only the rows a read shows; the sweep leaves the active one alone
                    assertQuery("SELECT name, numRows FROM table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns(policy[2]);
                    assertQuery("SELECT k FROM mv ORDER BY ts").noLeakCheck().returns(expected);
                    execute("DROP MATERIALIZED VIEW mv");
                    execute("DROP TABLE base");
                    drainWalAndMatViewQueues();
                }
            }
        });
    }

    @Test
    public void testInconvertibleTextInPolicyMatchesRowModel() throws Exception {
        // One value that does not convert among many, and a partition that holds only such values, reach the views
        // through WAL refreshes of several transactions. A row expires exactly when its text spells its own
        // timestamp, which the model below knows from what it generates.
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            execute("CREATE TABLE base (ts TIMESTAMP, k INT, s STRING, vc VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW v_s AS (SELECT * FROM base) EXPIRE ROWS WHEN ts = s");
            execute("CREATE MATERIALIZED VIEW v_vc AS (SELECT * FROM base) EXPIRE ROWS WHEN vc = ts");
            execute("CREATE MATERIALIZED VIEW v_sym AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN sym");
            final long start = MicrosTimestampDriver.floor("2024-01-01");
            final int batchCount = 5;
            final int rowsPerBatch = 400;
            final int badRow = rnd.nextInt(batchCount * rowsPerBatch);
            final StringSink expected = new StringSink();
            expected.put("k\n");
            final StringSink insert = new StringSink();
            final StringSink text = new StringSink();
            int k = 0;
            for (int batch = 0; batch <= batchCount; batch++) {
                insert.clear();
                insert.put("INSERT INTO base VALUES ");
                // the last batch fills a partition of its own with text that spells no timestamp
                final boolean isBadBatch = batch == batchCount;
                for (int row = 0; row < rowsPerBatch; row++, k++) {
                    final long ts = isBadBatch
                            ? start + 30 * Micros.DAY_MICROS + row * Micros.SECOND_MICROS
                            : start + k * (Micros.DAY_MICROS / 100);
                    text.clear();
                    final boolean isExpired;
                    if (isBadBatch || k == badRow) {
                        text.put("'not a timestamp ").put(k).put('\'');
                        isExpired = false;
                    } else {
                        switch (rnd.nextInt(3)) {
                            case 0 -> {
                                text.put('\'');
                                MicrosFormatUtils.appendDateTimeUSec(text, ts);
                                text.put('\'');
                                isExpired = true;
                            }
                            case 1 -> {
                                text.put('\'');
                                MicrosFormatUtils.appendDateTimeUSec(text, ts + 1);
                                text.put('\'');
                                isExpired = false;
                            }
                            default -> {
                                text.put("NULL");
                                isExpired = false;
                            }
                        }
                    }
                    if (row > 0) {
                        insert.put(", ");
                    }
                    insert.put("('");
                    MicrosFormatUtils.appendDateTimeUSec(insert, ts);
                    insert.put("', ").put(k).put(", ").put(text).put(", ").put(text).put(", ").put(text).put(')');
                    if (!isExpired) {
                        expected.put(k).put('\n');
                    }
                }
                execute(insert);
                drainWalAndMatViewQueues();
            }
            for (String view : new String[]{"v_s", "v_vc", "v_sym"}) {
                assertQuery("SELECT k FROM " + view + " ORDER BY k").noLeakCheck().returns(expected);
            }
        });
    }

    @Test
    public void testInconvertibleTextInPolicyReadsAsNullAfterRestart() throws Exception {
        // The policy loads from the view's metadata on a fresh engine, and reads there read the value as NULL too.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW v_sym AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN sym");
            execute("CREATE MATERIALIZED VIEW v_str AS (SELECT * FROM base) EXPIRE ROWS WHEN ts = s");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T08:00:00.000000Z', '2024-01-01T08:00:00.000000Z', '2024-01-01T08:00:00.000000Z'),
                    ('2024-01-03T10:00:00.000000Z', 'not a timestamp', 'not a timestamp')
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                for (String view : new String[]{"v_sym", "v_str"}) {
                    assertQuery("SELECT * FROM " + view)
                            .withEngine(restarted)
                            .withContext(restartedContext)
                            .timestamp("ts")
                            .noLeakCheck()
                            .returns("""
                                    ts\tsym\ts
                                    2024-01-03T10:00:00.000000Z\tnot a timestamp\tnot a timestamp
                                    """);
                }
            }
        });
    }

    @Test
    public void testInconvertibleTextInPolicyReadsAsNullInEveryRead() throws Exception {
        // Every query over the view applies the policy, so each sees the row of the value that does not convert, and
        // a window policy reads it as NULL in its keep query too. Row 1 expires, row 2 holds text that spells no
        // timestamp, row 3 NULL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k INT, sym SYMBOL, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T08:00:00.000000Z', 1, '2024-01-01T08:00:00.000000Z', '2024-01-01T08:00:00.000000Z'),
                    ('2024-01-03T10:00:00.000000Z', 2, 'not a timestamp', 'not a timestamp'),
                    ('2024-01-04T10:00:00.000000Z', 3, NULL, NULL)
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN sym");
            execute("CREATE MATERIALIZED VIEW mw AS (SELECT * FROM base) EXPIRE ROWS WHEN ts = s AND ts < max(ts) OVER ()");
            execute("CREATE VIEW pv AS (SELECT * FROM mv)");
            drainWalAndMatViewQueues();
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String view : new String[]{"mv", "mw", "pv"}) {
                        assertQuery("SELECT k FROM " + view + " ORDER BY k").noLeakCheck().returns("k\n2\n3\n");
                    }
                    assertQuery("SELECT k FROM mv WHERE s IS NOT NULL").noLeakCheck().returns("k\n2\n");
                    assertQuery("SELECT count() FROM mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n2\n");
                    assertQuery("SELECT ts, count() FROM mv SAMPLE BY 1d").timestamp("ts").noRandomAccess().noLeakCheck().returns("""
                            ts\tcount
                            2024-01-03T00:00:00.000000Z\t1
                            2024-01-04T00:00:00.000000Z\t1
                            """);
                    assertQuery("SELECT b.k, mv.k k1 FROM base b LEFT JOIN mv ON b.ts = mv.ts ORDER BY b.k").noLeakCheck().returns("""
                            k\tk1
                            1\tnull
                            2\t2
                            3\t3
                            """);
                    assertQuery("SELECT mv.k, b.k k1 FROM mv JOIN base b ON mv.ts = b.ts ORDER BY mv.k").noLeakCheck().returns("""
                            k\tk1
                            2\t2
                            3\t3
                            """);
                    assertQuery("WITH w AS (SELECT k, ts FROM mv) SELECT k FROM w ORDER BY ts DESC LIMIT -1").expectSize().noLeakCheck().returns("k\n2\n");
                    assertQuery("SELECT k FROM mv LATEST ON ts PARTITION BY s ORDER BY k").expectSize().noLeakCheck().returns("k\n2\n3\n");
                    assertQuery("SELECT k FROM mv UNION ALL SELECT k FROM mw ORDER BY k").noLeakCheck().returns("k\n2\n2\n3\n3\n");
                    assertQuery("SELECT k FROM (SELECT * FROM mv WHERE k > 0) ORDER BY k").noLeakCheck().returns("k\n2\n3\n");
                }
                // the plan shows the policy as it states it
                printSql("EXPLAIN SELECT * FROM mv");
                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                    TestUtils.assertContains(sink, "filter: ts NOT IN (sym)");
                } else {
                    TestUtils.assertContains(sink, "filter: not (ts in [sym])");
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testInconvertibleTextInPolicyReadsAsNullInOtherConversions() throws Exception {
        // Numeric text, a cast the policy states, a function over text and runtime-constant text convert as a query
        // converts them, and text a query fails on reads as NULL. A cast that reads such text as NULL in any query, as
        // to TIMESTAMP, keeps doing so, and one that fails outside a policy, as to DECIMAL, reads it as NULL in the
        // policy. Runtime-constant text converts by the rule of its place, as in a query: a comparison with a
        // TIMESTAMP reads '2026' as the year, and a function's TIMESTAMP parameter as an epoch number. Row 1 holds
        // values that convert, row 2 NULL, row 3 values that do not convert.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k INT, v DOUBLE, i INT, s STRING, vc VARCHAR, sym SYMBOL, d DATE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 1.0, 1, '2', '2', '2024-01-01T00:00:00.000000Z', '2024-01-01'),
                    ('2024-01-02T00:00:00.000000Z', 2, 1.0, 1, NULL, NULL, NULL, NULL),
                    ('2024-01-03T00:00:00.000000Z', 3, 1.0, 1, 'abc', 'abc', 'abc', '2024-01-03')
                    """);
            drainWalAndMatViewQueues();
            final String[][] policies = {
                    {"v < s", "2\n3\n"},
                    {"i < vc", "2\n3\n"},
                    {"v < sym::double OR ts = sym", "2\n3\n"},
                    {"s::decimal(10, 2) > 1", "2\n3\n"},
                    {"s::decimal(30, 2) > 1", "2\n3\n"},
                    {"s::decimal(60, 2) > 1", "2\n3\n"},
                    {"vc::decimal(10, 2) > 1", "2\n3\n"},
                    {"vc::decimal(30, 2) > 1", "2\n3\n"},
                    {"vc::decimal(60, 2) > 1", "2\n3\n"},
                    {"sym = '2024-01-01T00:00:00.000000Z'::timestamp OR k < 0", "2\n3\n"},
                    {"sym = now() OR k < 0", "1\n2\n3\n"},
                    {"sym::timestamp < '2025-01-01'", "2\n3\n"},
                    {"dateadd('d', 1, sym) > ts", "2\n3\n"},
                    {"ts = concat(sym, '')", "2\n3\n"},
                    {"ts = sym OR k = 3", "2\n"},
                    // runtime-constant text that spells no timestamp reads as NULL too, and no row expires
                    {"ts < to_str(now(), 'dd/MM/yyyy')", "1\n2\n3\n"},
                    {"i < to_str(now(), 'yyyy')", ""},
                    {"ts < to_str(now(), 'yyyy')", ""},
                    // a comparison with a DATE reads '2026' as the year too, and rejected text as NULL
                    {"d < to_str(now(), 'yyyy')", "2\n"},
                    {"d < to_str(now(), 'dd/MM/yyyy')", "1\n2\n3\n"},
                    {"d BETWEEN to_str(now(), 'yyyy') AND '2025'", "1\n2\n3\n"},
                    // and epoch milliseconds and a PostgreSQL date with a zone name as DATE text always has
                    {"d < left('1704153600000' || to_str(now(), 'yyyy'), 13)", "2\n3\n"},
                    {"d < left('1704153600000' || to_str(now(), 'yyyy'), 13)::varchar", "2\n3\n"},
                    {"d < (now()::long / 1000)::string", "2\n"},
                    {"d < left('2024-01-02 UTC' || to_str(now(), 'yyyy'), 14)", "2\n3\n"},
                    {"d < left('2024.5' || to_str(now(), 'yyyy'), 6)", "1\n2\n3\n"},
                    {"d = left('2024-W01' || to_str(now(), 'yyyy'), 8)", "2\n3\n"},
                    {"d < '1704153600000'", "2\n3\n"},
                    {"d < '2024-01-02 UTC'", "2\n3\n"},
                    {"d = '2024-W01'", "2\n3\n"},
                    {"dateadd('d', 1, to_str(now(), 'yyyy')) > ts", "1\n2\n3\n"},
                    {"ts IN to_str(now(), 'dd/MM/yyyy')", "1\n2\n3\n"},
                    {"ts IN to_str(now(), 'yyyy')", "1\n2\n3\n"},
                    {"ts IN (to_str(now(), 'dd/MM/yyyy'), '2024-01-01T00:00:00.000000Z')", "2\n3\n"},
                    {"ts IN (to_str(now(), 'dd/MM/yyyy')::varchar, '2024-01-01T00:00:00.000000Z')", "2\n3\n"},
                    {"ts IN (to_str(now(), 'yyyy-MM-dd'), '2024-01-01T00:00:00.000000Z')", "2\n3\n"},
                    {"ts IN (to_str(now(), 'yyyy-MM-dd')::varchar, '2024-01-01T00:00:00.000000Z')", "2\n3\n"},
                    {"ts IN ('2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z')", "3\n"},
                    {"ts IN now()", "1\n2\n3\n"}
            };
            for (int i = 0; i < policies.length; i++) {
                execute("CREATE MATERIALIZED VIEW mv" + i + " AS (SELECT * FROM base) EXPIRE ROWS WHEN " + policies[i][0]);
            }
            drainWalAndMatViewQueues();
            for (int i = 0; i < policies.length; i++) {
                assertQuery("SELECT k FROM mv" + i + " ORDER BY k").noLeakCheck().returns("k\n" + policies[i][1]);
            }
            assertExceptionNoLeakCheck("SELECT k FROM base WHERE v < s", 0, "inconvertible value: `abc` [STRING -> DOUBLE]");
            for (String text : new String[]{"s", "vc"}) {
                for (int precision : new int[]{10, 30, 60}) {
                    assertExceptionNoLeakCheck("SELECT k FROM base WHERE " + text + "::decimal(" + precision + ", 2) > 1", 25,
                            "inconvertible value: `abc` [" + (text.equals("s") ? "STRING" : "VARCHAR") + " -> DECIMAL(" + precision + ",2)]");
                }
            }
            assertQuery("SELECT k FROM base WHERE sym::timestamp < '2025-01-01'").noLeakCheck().returns("k\n1\n");
            assertQuery("SELECT k FROM base WHERE ts < to_str(now(), 'yyyy') ORDER BY k").noLeakCheck().returns("k\n1\n2\n3\n");
            assertQuery("SELECT k FROM base WHERE d < to_str(now(), 'yyyy') ORDER BY k").noLeakCheck().returns("k\n1\n3\n");
            final String dateText = "SELECT k FROM base WHERE d < to_str(now(), 'dd/MM/yyyy')";
            assertExceptionNoLeakCheck(dateText, dateText.indexOf("to_str"), "inconvertible value: `");
            assertQuery("SELECT k FROM base WHERE d < left('1704153600000' || to_str(now(), 'yyyy'), 13)").noLeakCheck().returns("k\n1\n");
            assertQuery("SELECT k FROM base WHERE d < left('2024-01-02 UTC' || to_str(now(), 'yyyy'), 14)").noLeakCheck().returns("k\n1\n");
            final String rejectedDateText = "SELECT k FROM base WHERE d < left('2024.5' || to_str(now(), 'yyyy'), 6)";
            assertExceptionNoLeakCheck(rejectedDateText, rejectedDateText.indexOf("left"), "inconvertible value: `2024.5` [STRING -> DATE]");
            assertQuery("SELECT k FROM base WHERE dateadd('d', 1, to_str(now(), 'yyyy')) > ts").noLeakCheck().returns("k\n");
            final String inText = "SELECT k FROM base WHERE ts IN to_str(now(), 'dd/MM/yyyy')";
            assertExceptionNoLeakCheck(inText, inText.indexOf("to_str"), "Invalid date");
            final String inList = "SELECT k FROM base WHERE ts IN (to_str(now(), 'dd/MM/yyyy'), '2024-01-01T00:00:00.000000Z')";
            assertExceptionNoLeakCheck(inList, inList.indexOf("to_str"), "inconvertible value: `");
            // the same lists over a key the scan cannot search by intervals fail in the filter
            final String inKeyText = "SELECT k FROM base WHERE dateadd('s', 0, ts) IN to_str(now(), 'dd/MM/yyyy')";
            assertExceptionNoLeakCheck(inKeyText, inKeyText.indexOf("to_str"), "Invalid date");
            for (String text : new String[]{"to_str(now(), 'yyyy-MM-dd')", "to_str(now(), 'yyyy-MM-dd')::varchar"}) {
                assertQuery("SELECT k FROM base WHERE dateadd('s', 0, ts) IN (" + text + ", '2024-01-01T00:00:00.000000Z')").noLeakCheck().returns("k\n1\n");
            }
            for (String text : new String[]{"to_str(now(), 'dd/MM/yyyy')", "to_str(now(), 'dd/MM/yyyy')::varchar"}) {
                final String inKeyList = "SELECT k FROM base WHERE dateadd('s', 0, ts) IN (" + text + ", '2024-01-01T00:00:00.000000Z')";
                // the error points at the element, which a cast spells at its operator
                final int position = text.contains("::") ? inKeyList.indexOf("::") : inKeyList.indexOf("to_str");
                assertExceptionNoLeakCheck(inKeyList, position, "inconvertible value: `");
            }
        });
    }

    @Test
    public void testExpireScalarCleanupIsIdempotent() throws Exception {
        // A second cleanup sweep over already-compacted data must be a no-op (no REPLACE, partitions
        // unchanged): otherwise it would re-churn the WAL and re-replicate deletions on every sweep.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +   // expired (d1 partial)
                    "('B', 5.0, '2024-01-01T00:00:00.000000Z')," +   // kept
                    "('C', 1.5, '2024-01-02T00:00:00.000000Z')," +   // d2 fully expired
                    "('D', 9.0, '2024-01-03T00:00:00.000000Z')");    // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            final boolean first;
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                first = job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();
            assertTrue("first sweep should reclaim", first);
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");

            // Second sweep: nothing expired remains -> no work, partitions unchanged.
            final boolean second;
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                second = job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();
            assertFalse("second sweep must be a no-op", second);
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
        });
    }

    @Test
    public void testExpireScalarLessEqualThresholdCleanup() throws Exception {
        // "<=" exercises the inclusive bounds fast-path: a partition whose nextFloor <= T is wiped without a
        // scan (01-01), and a boundary partition whose rows are exactly == T is expired too (01-02).
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts <= '2024-01-02T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();

            // 01-01 (nextFloor <= T) wiped by bounds; 01-02 (ts == T, ts <= T) expired by the scan; 01-03 is
            // the active partition and is retained. Only C remains.
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n1\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("sym\tv\nC\t3.0\n");
        });
    }

    @Test
    public void testAlterMatViewDropExpire() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('AAA', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('BBB', 5.0, '2024-01-09T12:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            // Passthrough view, no policy yet.
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();

            // Set a policy: hide v < 2 -> only BBB visible.
            execute("alter materialized view mv set expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    BBB\t5.0
                    """);

            // Drop the policy: all rows visible again.
            execute("alter materialized view mv drop expire");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                assertNull(metadata.getExpiryPredicate());
                assertEquals(0, metadata.getExpiryCleanupIntervalMicros());
            }
            assertQuery("select sym, v from mv order by sym").expectSize().noLeakCheck().returns("""
                    sym\tv
                    AAA\t1.0
                    BBB\t5.0
                    """);
        });
    }

    @Test
    public void testShowCreateMatViewWithExpire() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN v < 2.0 CLEANUP EVERY 30m");
            drainWalAndMatViewQueues();
            sink.clear();
            printSql("SHOW CREATE MATERIALIZED VIEW mv", sink);
            final String ddl = sink.toString();
            org.junit.Assert.assertTrue("expected EXPIRE clause in: " + ddl, ddl.contains("EXPIRE ROWS WHEN v < 2.0"));
            org.junit.Assert.assertTrue("expected CLEANUP EVERY in: " + ddl, ddl.contains("CLEANUP EVERY 30m"));
        });
    }

    @Test
    public void testAlterMatViewSetExpire() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('AAA', 1.0, '2024-01-05T00:00:00.000000Z')," + // v < 2 -> hidden
                    "('BBB', 2.5, '2024-01-09T12:00:00.000000Z')," + // v >= 2 -> visible
                    "('CCC', 0.5, '2024-01-09T18:00:00.000000Z')");  // v < 2 -> hidden
            drainWalAndMatViewQueues();

            // Passthrough view with no policy at creation.
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();

            execute("alter materialized view mv set expire rows when v < 2.0 cleanup every 30m");
            drainWalAndMatViewQueues();

            // Metadata predicate + cleanup interval are persisted.
            final TableToken token = engine.verifyTableName("mv");
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                assertEquals("v < 2.0", metadata.getExpiryPredicate());
                assertEquals(30 * 60_000_000L, metadata.getExpiryCleanupIntervalMicros());
            }

            // The read-time filter (reading the policy from the metadata cache) hides v<2 rows.
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    BBB\t2.5
                    """);
        });
    }

    @Test
    public void testAlterMatViewSetExpireCheckGivesUpWhenReadStaysStale() throws Exception {
        // The retry is bounded: when the view's version changes before every cursor open, the ALTER fails
        // after maxRecompileAttempts retries and the current policy stays in force.
        assertMemoryLeak(() -> {
            createPolicedViewBase();
            final String sql = "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)";
            final AtomicInteger checkBorrows = new AtomicInteger();
            try {
                alterMatViewWithStaleCheck(sql, Integer.MAX_VALUE, checkBorrows);
                Assert.fail("the check must give up");
            } catch (SqlException e) {
                assertEquals(sql.indexOf("v < max"), e.getPosition());
                TestUtils.assertEquals(
                        "too many cached query plan cannot be used because table schema has changed [table=mv]",
                        e.getFlyweightMessage()
                );
            }
            assertEquals("two borrows per attempt", 2 * (configuration.getMaxSqlRecompileAttempts() + 1), checkBorrows.get());
            drainWalAndMatViewQueues();
            assertQuery("SELECT k, v FROM mv ORDER BY k").noLeakCheck().returns("k\tv\nB\t9.0\n");
        });
    }

    @Test
    public void testAlterMatViewSetExpireCheckRetriesStaleRead() throws Exception {
        // A change to the view that applies between the check's code generation and its cursor open, such as
        // ADD INDEX or another SET EXPIRE, fails the open with TableReferenceOutOfDateException. The check
        // runs again against the view's new version, and the ALTER succeeds.
        assertMemoryLeak(() -> {
            createPolicedViewBase();
            final AtomicInteger checkBorrows = new AtomicInteger();
            alterMatViewWithStaleCheck(
                    "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)",
                    1,
                    checkBorrows
            );
            assertEquals("a stale attempt, then a clean one", 4, checkBorrows.get());
            drainWalAndMatViewQueues();
            // Each key holds a single row, its own maximum, so the window policy keeps A, which the replaced
            // policy hid.
            assertQuery("SELECT k, v FROM mv ORDER BY k").noLeakCheck().returns("k\tv\nA\t1.0\nB\t9.0\n");
        });
    }

    @Test
    public void testCreateMatViewRetryBuildsTheSameViewAsOnePass() throws Exception {
        // Each pass of the CREATE loop writes column metadata, indexes, partitioning and the stored SQL into
        // the same create operation, so a retry must build exactly the view a single pass builds.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (
                        k SYMBOL INDEX TYPE POSTING INCLUDE (v), j SYMBOL INDEX, v DOUBLE, ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 'x', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('b', 'y', 2.0, '2024-01-02T00:00:00.000000Z')""");
            drainWalQueue();
            final String[] definitions = {
                    "AS (SELECT * FROM base)",
                    "AS (SELECT * FROM base) PARTITION BY MONTH",
                    "AS (SELECT * FROM base), INDEX (k)",
                    "AS (SELECT k, v, ts FROM base) PARTITION BY DAY",
                    "AS (SELECT ts, k, sum(v) s FROM base SAMPLE BY 1h)",
                    "AS (SELECT ts, k, count() AS count, pi() AS pi FROM base SAMPLE BY 1h)",
            };
            for (int i = 0; i < definitions.length; i++) {
                final int onePassBorrows = createMatView("CREATE MATERIALIZED VIEW once" + i + " " + definitions[i], false);
                final int retriedBorrows = createMatView("CREATE MATERIALIZED VIEW retried" + i + " " + definitions[i], true);
                assertTrue(definitions[i] + ": the CREATE must run a second pass", retriedBorrows > onePassBorrows);
                drainWalAndMatViewQueues();
                assertSameMatView(definitions[i], "once" + i, "retried" + i);
            }
        });
    }

    @Test
    public void testCreateMatViewRetryKeepsInheritedCoveringIndex() throws Exception {
        // A passthrough view inherits the base table's covering index, INCLUDE list and all. The CREATE
        // declares no index, so a retry must not read the index the first pass inherited as a declared one:
        // a declared index carries no INCLUDE list.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (
                        k SYMBOL INDEX TYPE POSTING INCLUDE (v), v DOUBLE, ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:00:00.000000Z')""");
            drainWalQueue();
            final int onePassBorrows = createMatView("CREATE MATERIALIZED VIEW once AS (SELECT * FROM base)", false);
            final int retriedBorrows = createMatView("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)", true);
            assertTrue("the CREATE must run a second pass", retriedBorrows > onePassBorrows);
            drainWalAndMatViewQueues();
            assertQuery("SELECT \"column\", indexed, indexType, indexInclude FROM table_columns('mv')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\tindexed\tindexType\tindexInclude
                            k\ttrue\tPOSTING\tv,ts
                            v\tfalse\t\t
                            ts\tfalse\t\t
                            """);
            assertQuery("SELECT k, v, ts FROM mv").noLeakCheck().timestamp("ts").expectSize().returns("""
                    k\tv\tts
                    a\t1.0\t2024-01-01T00:00:00.000000Z
                    b\t2.0\t2024-01-02T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testCreatePassthroughMatViewMirrorsHourlyBasePartitioning() throws Exception {
        // A passthrough view with no explicit PARTITION BY mirrors the base table's partitioning (here HOUR),
        // so refresh REPLACE_RANGE and expiry DROP/REPLACE align to base partitions. Exercises the non-DAY
        // passthrough chunk-interval path.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by hour wal");
            execute("insert into base values ('AAA', 1.0, '2024-01-05T00:30:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                assertEquals(PartitionBy.HOUR, metadata.getPartitionBy());
                assertEquals("v < 2.0", metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testCreatePassthroughMatViewWithExpire() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('AAA', 1.0, '2024-01-05T00:00:00.000000Z')," + // v < 2 -> hidden
                    "('BBB', 2.5, '2024-01-09T12:00:00.000000Z')," + // v >= 2 -> visible
                    "('CCC', 0.5, '2024-01-09T18:00:00.000000Z')");  // v < 2 -> hidden
            drainWalAndMatViewQueues();

            // Passthrough (no SAMPLE BY) view that carries the policy from creation.
            execute("create materialized view mv2 as (select * from base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            // Predicate persisted; CLEANUP EVERY omitted -> default 1 hour.
            final TableToken token = engine.verifyTableName("mv2");
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                assertEquals("v < 2.0", metadata.getExpiryPredicate());
                assertEquals(3_600_000_000L, metadata.getExpiryCleanupIntervalMicros());
            }

            // Rows with v < 2 are hidden by the read-time filter.
            assertQuery("select sym, v from mv2 order by sym").noLeakCheck().returns("""
                    sym\tv
                    BBB\t2.5
                    """);
        });
    }

    @Test
    public void testCreateMatViewInvalidPredicateRejected() throws Exception {
        // An invalid EXPIRE predicate must be rejected at CREATE MATERIALIZED VIEW (not accepted and then
        // bricking every read of the view). The view must not be left behind.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) EXPIRE ROWS WHEN no_such_col < now()",
                    69,
                    "invalid EXPIRE ROWS predicate: Invalid column: no_such_col"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testCreateMatViewNonBooleanPredicateRejected() throws Exception {
        // EXPIRE ROWS WHEN requires a boolean expression; a bare numeric column is rejected at CREATE and
        // the view is not left behind.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) EXPIRE ROWS WHEN v",
                    69,
                    "invalid EXPIRE ROWS predicate: expected a boolean expression"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testCreateAfterReadingBetweenPolicyView() throws Exception {
        // A read of a view with an EXPIRE ROWS WHEN ts BETWEEN ... policy filters its rows with a
        // NOT BETWEEN on the designated timestamp, compiled on a pooled compiler. The initial
        // refresh of a view created afterwards must still read its refresh range.
        assertMemoryLeak(() -> {
            createBasePriceWithRows();
            execute("CREATE MATERIALIZED VIEW policied AS (SELECT * FROM base_price) " +
                    "EXPIRE ROWS WHEN ts BETWEEN '2024-09-10T12:00' AND '2024-09-10T12:59'");
            drainWalAndMatViewQueues();
            // Enough reads for the compiler pool to hand the query to each of its compilers. The
            // policy hides the three 12:xx rows.
            for (int i = 0; i < 30; i++) {
                assertQuery("SELECT count() FROM policied").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");
            }

            execute("CREATE MATERIALIZED VIEW price_1h AS (" + PRICE_1H_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();

            assertQuery("price_1h ORDER BY sym, ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
            assertSqlCursors(PRICE_1H_SQL + " ORDER BY sym, ts", "price_1h ORDER BY sym, ts");
            assertQuery("SELECT view_name, view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1h\tvalid\t
                            """);
        });
    }

    @Test
    public void testCreateAggregatingMatViewWithExpireAllowed() throws Exception {
        // EXPIRE ROWS on an aggregating (SAMPLE BY) view is allowed but advisory: the cleanup job's physical
        // reclamation is best-effort since a later refresh can regenerate reclaimed rows from surviving base
        // rows, but reads stay correct regardless (the read filter is authoritative), so CREATE succeeds.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, price double, ts timestamp) timestamp(ts) partition by day wal");
            execute(
                    "create materialized view mv as (" +
                            "select sym, last(price) price, ts from base sample by 1h" +
                            ") partition by day EXPIRE ROWS WHEN ts < dateadd('d', -1, now())"
            );
            drainWalAndMatViewQueues();
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                org.junit.Assert.assertNotNull(metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testAlterAggregatingMatViewSetExpireAllowed() throws Exception {
        // The same advisory-not-rejected rule applies to ALTER ... SET EXPIRE: an existing aggregating
        // (SAMPLE BY) view may have a policy attached after the fact.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, price double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view agg as (select sym, last(price) price, ts from base sample by 1h) partition by day");
            drainWalAndMatViewQueues();
            execute("alter materialized view agg set expire rows when ts < dateadd('d', -1, now())");
            drainWalAndMatViewQueues();
            // The view must be left with the policy attached.
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("agg"))) {
                org.junit.Assert.assertNotNull(metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testCreateTableLikeMatViewDoesNotInheritExpire() throws Exception {
        // CREATE TABLE (LIKE <mat view with EXPIRE ROWS>) must NOT copy the policy onto the new PLAIN table:
        // EXPIRE is mat-view-only, and a policy on a plain table would silently hide + physically delete rows.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            // Sanity: the source view does carry the policy.
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                assertEquals("v < 2.0", metadata.getExpiryPredicate());
            }

            execute("create table cloned (like mv)");
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("cloned"))) {
                org.junit.Assert.assertNull(metadata.getExpiryPredicate());
                assertEquals(0L, metadata.getExpiryCleanupIntervalMicros());
            }

            // A v < 2 row in the clone must remain visible -- the leaked read filter would have hidden it.
            execute("insert into cloned values ('AAA', 1.0, '2024-01-05T00:00:00.000000Z')");
            drainWalQueue();
            assertQuery("select sym, v from cloned").expectSize().noLeakCheck().returns("sym\tv\nAAA\t1.0\n");
        });
    }

    @Test
    public void testCreateKeepColumnCollisionRejected() throws Exception {
        // The window/keep-by read filter projects a synthetic boolean column __qdb_re_keep. A view that already
        // exposes that name (here inherited from the base via select *) would make every read ambiguous, so the
        // policy is rejected at CREATE.
        assertMemoryLeak(() -> {
            execute("create table base (__qdb_re_keep int, v double, k symbol, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows keep highest on v partition by k",
                    64,
                    "cannot be used on a view with a column named '__qdb_re_keep'"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testAlterKeepColumnCollisionRejected() throws Exception {
        // Same __qdb_re_keep collision guard on the ALTER ... SET EXPIRE path (error points at the keep clause).
        assertMemoryLeak(() -> {
            execute("create table base (__qdb_re_keep int, v double, k symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows keep highest on v partition by k",
                    43,
                    "cannot be used on a view with a column named '__qdb_re_keep'"
            );
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                org.junit.Assert.assertNull(metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testReadFilterCompilesToJitAndKeepsNullRows() throws Exception {
        // A read of a value-policied view filters on NOT (<predicate>), and the parser marks the query
        // block so the optimiser leaves that NOT as written. Two things follow. Rows whose operand is NULL
        // stay visible, because "v < 2.0" is FALSE for a NULL v and the NOT of that is TRUE -- the inverted
        // "v >= 2.0" would have hidden them. And the filter is one the JIT compiler can turn into machine
        // code, which a CASE wrap of the same rule is not, so the caller's own filter keeps its JIT
        // compilation instead of dropping to the interpreted path.
        assertMemoryLeak(() -> {
            createValuePolicyView();

            for (String sql : new String[]{"select * from mv", "select * from mv where v > -100.0"}) {
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertEquals(sql, sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH, factory.usesCompiledFilter());
                }
            }
            printSql("explain select * from mv");
            TestUtils.assertContains(sink, sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? "NOT v < 2.0" : "not (");

            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\tnull
                    C\t9.0
                    """);
        });
    }

    @Test
    public void testReadFilterCorrectForNonMonotonicFuturePredicate() throws Exception {
        // ts > now() is NON-MONOTONIC: a future-dated row is hidden now but must REAPPEAR once now() advances
        // past its timestamp. The read filter recomputes now() on every read, so it stays correct regardless.
        // (Physical cleanup is documented as unsafe for such predicates -- this locks in the read-side invariant
        // that the row is only hidden, never logically gone.)
        assertMemoryLeak(() -> {
            setCurrentMicros(1_704_844_800_000_000L); // 2024-01-10T00:00:00Z
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) expire rows when ts > now()");
            execute("insert into base values " +
                    "('PAST', '2024-01-05T00:00:00.000000Z')," +   // < now -> kept
                    "('FUTURE', '2024-01-20T00:00:00.000000Z')");  // > now -> hidden
            drainWalAndMatViewQueues();

            // At 2024-01-10 only the past row is visible.
            assertQuery("select sym from mv order by ts").noLeakCheck().returns("sym\nPAST\n");

            // Advance now() beyond the future row's ts: it reappears (it was only hidden, never deleted).
            setCurrentMicros(1_706_140_800_000_000L); // 2024-01-25T00:00:00Z
            assertQuery("select sym from mv order by ts").noLeakCheck().returns("sym\nPAST\nFUTURE\n");
        });
    }

    @Test
    public void testReadFilterKeepsNotAcrossQueryShapes() throws Exception {
        // The mark travels on the query block the parser builds, and several rewrites run over that block
        // before the optimiser reaches the NOT. If any of them dropped the mark the filter would silently
        // become "v >= 2.0" and the NULL row would disappear, so each shape asserts the plan AND the rows.
        assertMemoryLeak(() -> {
            createValuePolicyView();

            final String twoRows = """
                    sym\tv
                    B\tnull
                    C\t9.0
                    """;
            assertKeepFilterSurvives("select sym, v from mv order by sym", twoRows);
            assertKeepFilterSurvives("select sym, v from (select * from mv) order by sym", twoRows);
            assertKeepFilterSurvives("with c as (select * from mv) select sym, v from c order by sym", twoRows);
            assertKeepFilterSurvives("declare @unused := 1 select sym, v from mv order by sym", twoRows);
            assertKeepFilterSurvives("select a.sym, a.v from mv a join mv b on a.sym = b.sym order by a.sym", """
                    sym\tv
                    B\tnull
                    C\t9.0
                    """);
            assertKeepFilterSurvives("select sym, v from mv union all select sym, v from mv order by sym", """
                    sym\tv
                    B\tnull
                    B\tnull
                    C\t9.0
                    C\t9.0
                    """);
            assertKeepFilterSurvives("select ts, count() c from mv sample by 1d order by ts", "ts", """
                    ts\tc
                    2024-01-02T00:00:00.000000Z\t1
                    2024-01-03T00:00:00.000000Z\t1
                    """);
        });
    }

    @Test
    public void testReadFilterMarkDoesNotSpreadToCallerNot() throws Exception {
        // A comparison and its negation differ on a NULL operand, so a NOT the caller writes stays a NOT, on the
        // view as on a plain table. v < 100.0 is false for B's NULL v, so NOT (v < 100.0) keeps B.
        assertMemoryLeak(() -> {
            createValuePolicyView();

            printSql("explain select sym, v from mv where not (v < 100.0)");
            TestUtils.assertContains(sink, sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? "NOT v < 100.0" : "not (v<100.0)");

            final String nullRow = "sym\tv\nB\tnull\n";
            assertQuery("select sym, v from mv where not (v < 100.0)").noLeakCheck().returns(nullRow);
            assertQuery("select sym, v from base where not (v < 100.0)").noLeakCheck().returns(nullRow);
        });
    }

    @Test
    public void testCreateWithNullThresholdRejected() throws Exception {
        // A threshold that evaluates to NULL expires nothing: ts < NULL is never TRUE. That is always a
        // mistake, and one the author cannot see, so DDL refuses the policy instead of storing a view that
        // silently never reclaims. Three spellings of the same NULL: the explicit cast, LONG arithmetic that
        // overflows onto Long.MIN_VALUE, and INT arithmetic that overflows onto Integer.MIN_VALUE three
        // orders of magnitude sooner.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            for (String threshold : new String[]{
                    "cast(null as timestamp)",
                    "4611686018427387904 * 2",
                    "1073741824 * 2",
                    "2147483647 + 1",
                    "0.0/0.0"
            }) {
                assertExceptionNoLeakCheck(
                        "create materialized view mv as (select * from base) expire rows when ts < " + threshold,
                        69,
                        "the threshold is NULL, so no row can ever expire"
                );
            }
        });
    }

    @Test
    public void testBareNoArgFunctionCallsFollowPassthroughFlag() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp) timestamp(ts) partition by day");
            final MatViewRefreshSqlExecutionContext refreshCtx = new MatViewRefreshSqlExecutionContext(engine, 0);
            try (TableReader baseReader = getReader("base")) {
                refreshCtx.of(baseReader, baseReader.getTableToken(), true);
                Assert.assertFalse(
                        "a passthrough view's refresh reads a bare name as a column",
                        refreshCtx.allowBareNoArgFunctionCalls()
                );

                refreshCtx.of(baseReader, baseReader.getTableToken(), false);
                Assert.assertTrue(
                        "an aggregating view's refresh reads a bare name that matches no column as a call",
                        refreshCtx.allowBareNoArgFunctionCalls()
                );

                refreshCtx.of(baseReader, baseReader.getTableToken(), true);
                refreshCtx.clearReader();
                Assert.assertTrue(
                        "clearReader() drops the passthrough flag of the previous view",
                        refreshCtx.allowBareNoArgFunctionCalls()
                );
            }
        });
    }

    @Test
    public void testCreateWithCharThresholdRejected() throws Exception {
        // A one-character literal binds as CHAR, and a read compares the timestamp with it as timestamp text,
        // which no single character but a digit is, an epoch number, so such a policy would fail every read of the
        // view with "Invalid date".
        // DDL binds the policy as a read does, so it refuses it at CREATE and at ALTER with the read's error, with
        // the timestamp on either side.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            final String[][] policies = {{"ts < 'a'", "a"}, {"'a' > ts", "a"}, {"ts >= 'x'", "x"}, {"ts < 'Z'", "Z"}};
            for (String[] policy : policies) {
                assertExceptionNoLeakCheck(
                        "create materialized view mv as (select * from base) expire rows when " + policy[0],
                        69,
                        "invalid EXPIRE ROWS predicate: Invalid date [str='" + policy[1] + "']"
                );
            }
            execute("create materialized view mv as (select * from base) expire rows when ts < '2024'");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when ts < 'a'",
                    48,
                    "invalid EXPIRE ROWS predicate: Invalid date [str='a']"
            );
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\nts < '2024'\n");
            execute("alter materialized view mv set expire rows when ts < '5'");
            drainWalAndMatViewQueues();
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\nts < '5'\n");
        });
    }

    @Test
    public void testPolicyEveryReadOfWhichFailsRejected() throws Exception {
        // A read binds the keep filter with temporal checks that a bind of the bare predicate does not run: timestamp
        // text outside the TIMESTAMP_NS range, and text no timestamp reads. DDL compiles that read, so it refuses such
        // a policy at CREATE and at ALTER, with the error the read would raise.
        assertMemoryLeak(() -> {
            execute("create table base (v double, ts2 timestamp, tsn timestamp_ns, ts timestamp_ns) timestamp(ts) partition by day wal");
            final String[][] policies = {
                    {"ts > '2300-01-01'", "inconvertible value: 10413792000000000 [TIMESTAMP -> TIMESTAMP_NS]"},
                    {"ts < '1600-01-01'", "inconvertible value: -11676096000000000 [TIMESTAMP -> TIMESTAMP_NS]"},
                    {"tsn > '2300-01-01'", "inconvertible value: 10413792000000000 [TIMESTAMP -> TIMESTAMP_NS]"},
                    {"ts2 in '1583077401000000x'", "Invalid date: 1583077401000000x"},
                    {"tsn in '1583077401000000x'", "Invalid date: 1583077401000000x"},
                    {"ts2 < 'Z'", "Invalid date [str='Z']"},
                    {"'Z' > ts2", "Invalid date [str='Z']"},
                    {"v > 0 and ts < 'Z'", "Invalid date [str='Z']"},
                    {"ts != 'a'", "invalid timestamp"},
                    {"ts = 'a'", "invalid timestamp"},
                    {"ts2 = 'a'", "invalid timestamp"}
            };
            for (String[] policy : policies) {
                assertExceptionNoLeakCheck(
                        "create materialized view mv as (select * from base) expire rows when " + policy[0],
                        69,
                        "invalid EXPIRE ROWS predicate: " + policy[1]
                );
            }
            execute("create materialized view mv as (select * from base) expire rows when ts < '2200-01-01'");
            drainWalAndMatViewQueues();
            for (String[] policy : policies) {
                assertExceptionNoLeakCheck(
                        "alter materialized view mv set expire rows when " + policy[0],
                        48,
                        "invalid EXPIRE ROWS predicate: " + policy[1]
                );
            }
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\nts < '2200-01-01'\n");
        });
    }

    @Test
    public void testReadNamesStoredPolicyThatFailsToBind() throws Exception {
        // WAL apply replays a SET EXPIRE without compiling a read of the view, so a policy an older version accepted
        // reaches the reads as it was stored. The test replays it as the apply job does: it compiles the statement in
        // a WAL apply context and applies the operation to the view's writer. A read reports the policy as the view's,
        // at the view's name in the statement, and DROP EXPIRE makes the view readable again.
        assertMemoryLeak(() -> {
            execute("create table base (v double, ts timestamp_ns) timestamp(ts) partition by day wal");
            execute("insert into base values (1, '2024-01-01'), (2, '2024-01-02')");
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            replaySetExpireAsWalApply("ts > '2300-01-01'");
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\nts > '2300-01-01'\n");
            final String error = "invalid EXPIRE ROWS policy of 'mv': inconvertible value: 10413792000000000 [TIMESTAMP -> TIMESTAMP_NS]";
            assertExceptionNoLeakCheck("select * from mv", 14, error);
            assertExceptionNoLeakCheck("select count() from base join mv on base.v = mv.v", 30, error);
            execute("alter materialized view mv drop expire");
            drainWalAndMatViewQueues();
            assertQuery("select v from mv")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n1.0\n2.0\n");
        });
    }

    @Test
    public void testNegationCancellingOverNullRejected() throws Exception {
        // A read binds the keep-filter, NOT (<predicate>) with the negation pushed down, so an odd count of NOT over
        // NULL cancels to a bare NULL at the root of the filter, which is no boolean expression, while the predicate
        // binds on its own as one. DDL binds the keep-filter through the read path itself, so it refuses such a
        // policy at CREATE and at ALTER with the read's error. A stored one fails every read of the view, which the
        // replay of a SET EXPIRE shows. An even count leaves a negation over NULL, which reads NULL as false, and an
        // operand of AND or OR, which takes NULL as false; both bind.
        assertMemoryLeak(() -> {
            execute("create table base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values (1.0, '2024-01-01'), (2.0, '2024-01-02')");
            drainWalQueue();
            final String error = "invalid EXPIRE ROWS predicate: boolean expression expected";
            final String[] rejected = {"NOT null", "not (null)", "NOT NOT NOT null", "NOT ((null))"};
            for (String policy : rejected) {
                assertExceptionNoLeakCheck("create materialized view mv as (select * from base) expire rows when " + policy, 69, error);
                assertNull(engine.getTableTokenIfExists("mv"));
            }
            // NULL reads as false, so NOT NOT NULL expires no row, and NOT NULL as true expires every row it meets. A
            // keep-filter that folds to TRUE leaves the scan of the view, whose size is known.
            final String[][] accepted = {
                    {"NOT NOT null", "v\n1.0\n2.0\n", "sized"},
                    {"v > 1.5 and not null", "v\n1.0\n", "unsized"},
                    {"v > 1.5 or not null", "v\n", "unsized"},
                    {"v > 1.5 or null", "v\n1.0\n", "unsized"}
            };
            for (String[] policy : accepted) {
                execute("create materialized view mv as (select * from base) expire rows when " + policy[0]);
                drainWalAndMatViewQueues();
                if ("sized".equals(policy[2])) {
                    assertQuery("select v from mv").noLeakCheck().expectSize().returns(policy[1]);
                } else {
                    assertQuery("select v from mv").noLeakCheck().returns(policy[1]);
                }
                execute("drop materialized view mv");
                drainWalAndMatViewQueues();
            }
            execute("create materialized view mv as (select * from base) expire rows when v > 1.5");
            drainWalAndMatViewQueues();
            for (String policy : rejected) {
                assertExceptionNoLeakCheck("alter materialized view mv set expire rows when " + policy, 48, error);
            }
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\nv > 1.5\n");
            assertQuery("select v from mv").noLeakCheck().returns("v\n1.0\n");
            replaySetExpireAsWalApply("NOT null");
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\nNOT null\n");
            assertExceptionNoLeakCheck("select v from mv", 14, "invalid EXPIRE ROWS policy of 'mv': boolean expression expected");
            assertExceptionNoLeakCheck("select count() from mv", 20, "invalid EXPIRE ROWS policy of 'mv': boolean expression expected");
        });
    }

    @Test
    public void testRootAggregateClassifiedByBoundOverload() throws Exception {
        // Every read and the sweep embed the predicate as an argument, where an aggregate is illegal, so DDL refuses
        // an aggregate root with the policy's own rule. The overload the root binds to decides it, not the name of
        // the call: array_elem_max over one array is the aggregate, over two the element-wise scalar, which is no
        // boolean expression, and binds where a boolean wraps it. An aggregate nested in an argument fails as in any
        // expression. A window function makes the policy a window policy, which binds as one.
        assertMemoryLeak(() -> {
            execute("create table base (flag boolean, v double, a double[], ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values (true, 1.0, ARRAY[1.0], '2024-01-01'), (false, 2.0, ARRAY[-1.0], '2024-01-02')");
            drainWalQueue();
            final String[][] rejected = {
                    {"bool_and(flag)", "invalid EXPIRE ROWS predicate: aggregate functions are not supported"},
                    {"(bool_and(flag))", "invalid EXPIRE ROWS predicate: aggregate functions are not supported"},
                    {"count()", "invalid EXPIRE ROWS predicate: aggregate functions are not supported"},
                    {"array_elem_max(a)", "invalid EXPIRE ROWS predicate: aggregate functions are not supported"},
                    {"array_elem_max(a, a)", "invalid EXPIRE ROWS predicate: expected a boolean expression"},
                    {"not bool_and(flag)", "invalid EXPIRE ROWS predicate: Aggregate function cannot be passed as an argument"},
                    {"max(v) > 1.0", "invalid EXPIRE ROWS predicate: Aggregate function cannot be passed as an argument"},
                    {"bool_or(flag) over ()", "invalid EXPIRE ROWS policy: non-window function called in window context"}
            };
            for (String[] policy : rejected) {
                assertExceptionNoLeakCheck("create materialized view mv as (select * from base) expire rows when " + policy[0], 69, policy[1]);
                assertNull(engine.getTableTokenIfExists("mv"));
            }
            execute("create materialized view mv as (select * from base) expire rows when array_elem_max(a, a)[1] > 0");
            drainWalAndMatViewQueues();
            assertQuery("select v from mv").noLeakCheck().returns("v\n2.0\n");
            for (String[] policy : rejected) {
                assertExceptionNoLeakCheck("alter materialized view mv set expire rows when " + policy[0], 48, policy[1]);
            }
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\narray_elem_max(a, a)[1] > 0\n");
        });
    }

    @Test
    public void testPredicateWithNoExpressionRejected() throws Exception {
        // Text that holds no expression binds to nothing, which is no boolean expression. The grammar refuses an empty
        // WHEN before validation, so only a caller of the compiler API reaches this.
        assertMemoryLeak(() -> {
            execute("create table x (v double, ts timestamp) timestamp(ts) partition by day");
            try (
                    TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("x"));
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                for (String text : new String[]{"", "   ", "/* no expression */"}) {
                    try {
                        compiler.validateExpiryPolicy(sqlExecutionContext, null, metadata, text, 7);
                        Assert.fail("expected a rejection of '" + text + "'");
                    } catch (SqlException e) {
                        assertEquals(7, e.getPosition());
                        TestUtils.assertEquals("invalid EXPIRE ROWS predicate: expected a boolean expression", e.getFlyweightMessage());
                    }
                }
            }
        });
    }

    @Test
    public void testClassificationWithoutDesignatedTimestampProvesNoThreshold() throws Exception {
        // Only a comparison with the designated timestamp proves that a clock threshold advances. Over metadata with
        // no designated timestamp, which only a caller of the compiler API passes, the same comparison on a TIMESTAMP
        // column reads the clock and proves nothing, while a clock-free predicate stays monotonic.
        assertMemoryLeak(() -> {
            execute("create table x (v double, t timestamp)");
            try (
                    TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("x"));
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final ExpiryValidationResult clockThreshold = compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "t < dateadd('d', -1, now())", 0);
                assertTrue(clockThreshold.hasClock());
                assertFalse(clockThreshold.isDeterministic());
                assertFalse(clockThreshold.isMonotonic());
                final ExpiryValidationResult clockFree = compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "v < 0", 0);
                assertFalse(clockFree.hasClock());
                assertTrue(clockFree.isMonotonic());
            }
        });
    }

    @Test
    public void testCreateValidatesPolicyOverViewTimestamp() throws Exception {
        // The TIMESTAMP clause of a view can designate a column its SELECT does not, here a copy of the SAMPLE BY bucket,
        // as the view's timestamp has to bucket the base table's designated timestamp. CREATE validates and classifies
        // the policy over the metadata the view is created with, as the cleanup job and materialized_views() do, so
        // a threshold on the view's designated timestamp counts as one at CREATE too: no advisory says the policy
        // keeps its rows on disk while materialized_views() reports that cleanup reclaims them, and a NULL threshold
        // fails as it does at ALTER.
        assertMemoryLeak(() -> {
            execute("create table base (v double, ts2 timestamp, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select ts, ts mx, sum(v) s from base sample by 1h) timestamp(mx) "
                            + "expire rows when mx < cast(null as timestamp)",
                    114,
                    "invalid EXPIRE ROWS predicate: the threshold is NULL, so no row can ever expire"
            );
            assertNull(engine.getTableTokenIfExists("mv"));
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                execute("create materialized view mv as (select ts, ts mx, sum(v) s from base sample by 1h) timestamp(mx) "
                        + "expire rows when mx < dateadd('d', -1, now())");
                capture.drain();
                capture.assertLogged("EXPIRE ROWS on an aggregating (non-passthrough) materialized view");
                capture.assertNotLogged("EXPIRE ROWS policy hides rows without reclaiming disk");
            } finally {
                capture.stop();
            }
            assertQuery("select expire_enforcement from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_enforcement\nFILTER_AND_RECLAIM\n");
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when mx < cast(null as timestamp)",
                    48,
                    "invalid EXPIRE ROWS predicate: the threshold is NULL, so no row can ever expire"
            );
        });
    }

    @Test
    public void testSinglePartitionViewReclaimsNothing() throws Exception {
        // Active-partition protection bails out below two partitions, so a view whose data all sits in one
        // partition never reclaims - under an ordinary "expire old" policy, on the shape a low-volume view
        // naturally has. The expired row is hidden from every read the whole time; only its disk is kept.
        //
        // The second half is the control: the same row becomes reclaimable the moment a second partition
        // exists, so what blocks the first sweep is the partition count and not the row's expiry status.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values ('A', '2024-01-05T00:00:00.000000Z'), ('B', '2024-01-05T18:00:00.000000Z')");
            drainWalQueue();
            execute("create materialized view mv as (select * from base) expire rows when ts < '2024-01-05T12:00:00.000000Z'");
            drainWalAndMatViewQueues();

            assertQuery("select sym from mv").noLeakCheck().returns("sym\nB\n");
            assertQuery("select expire_enforcement from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_enforcement\nFILTER_AND_RECLAIM\n");

            assertFalse("a single-partition view has no reclaimable partition", sweepExpiredRows("mv"));
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t2
                    """);

            execute("insert into base values ('C', '2024-01-06T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertTrue("a second partition makes the first one reclaimable", sweepExpiredRows("mv"));
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t1
                    2024-01-06\t1
                    """);
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nB\nC\n");
        });
    }

    @Test
    public void testBackfillReclaimsAPartitionAgain() throws Exception {
        // A sweep does not keep deleting from a partition it has already compacted: repeating it reports no
        // work, because the survivor count comes back equal to the row count and the partition classifies as
        // SKIP. That second sweep does still scan the partition. The job can skip the scan too, from the
        // sweep after that, using its per-partition content generation - but not here, since
        // sweepExpiredRows builds a fresh job each time and that cache lives on the job instance.
        //
        // A write that lands back inside an already-compacted range does make it eligible again. The refresh
        // that carries the write replaces only the timestamp range the write touched, so the rows the
        // earlier sweep deleted stay deleted: the partition holds the survivor plus the new row. The next
        // sweep compacts the new expired row away. Reclamation is therefore proportional to the writes a
        // partition receives, not once-and-done, and reads are correct at every step.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD1', '2024-01-05T00:00:00.000000Z'),
                    ('KEEP', '2024-01-05T18:00:00.000000Z'),
                    ('ACTIVE', '2024-01-06T00:00:00.000000Z')""");
            drainWalQueue();
            execute("create materialized view mv as (select * from base) expire rows when ts < '2024-01-05T12:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t2
                    2024-01-06\t1
                    """);

            assertTrue("the first sweep compacts the expired row away", sweepExpiredRows("mv"));
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t1
                    2024-01-06\t1
                    """);

            assertFalse("an unchanged partition is not swept again", sweepExpiredRows("mv"));
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t1
                    2024-01-06\t1
                    """);

            execute("insert into base values ('OLD2', '2024-01-05T06:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t2
                    2024-01-06\t1
                    """);

            assertTrue("the backfilled partition is reclaimable again", sweepExpiredRows("mv"));
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t1
                    2024-01-06\t1
                    """);
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nACTIVE\nKEEP\n");
        });
    }

    @Test
    public void testExpireOldLeavesActivePartitionRowsOnDisk() throws Exception {
        // Active-partition protection is not confined to exotic policies. An ordinary "expire old" policy
        // whose threshold falls inside the active partition - the state any clock-based retention window is
        // in for most of each partition period - reclaims the fully-expired older partition and leaves the
        // expired rows in the active one alone. They clear when the next partition takes over.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', '2024-01-05T00:00:00.000000Z'),
                    ('MID', '2024-01-06T00:00:00.000000Z'),
                    ('NEW', '2024-01-06T18:00:00.000000Z')""");
            drainWalQueue();
            execute("create materialized view mv as (select * from base) expire rows when ts < '2024-01-06T12:00:00.000000Z'");
            drainWalAndMatViewQueues();

            // OLD and MID have both expired; only NEW is visible.
            assertQuery("select sym from mv").noLeakCheck().returns("sym\nNEW\n");
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t1
                    2024-01-06\t2
                    """);

            assertTrue("the fully-expired older partition is reclaimable", sweepExpiredRows("mv"));
            // 2024-01-05 is gone, but MID still occupies the active partition.
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-06\t2
                    """);
            assertQuery("select sym from mv").noLeakCheck().returns("sym\nNEW\n");
        });
    }

    @Test
    public void testExpireNewPolicyLeavesTheActivePartitionOnDisk() throws Exception {
        // An "expire recent" policy (ts > T) is a supported shape: reads hide the expired rows and the
        // catalogue reports FILTER_AND_RECLAIM, because a constant threshold makes the policy monotonic.
        // Reclamation still never touches the active (newest) partition - RowExpiryCleanupJob enumerates
        // partitions up to partitionCount - 1 and bails out entirely below two partitions, so the writer
        // never has a sweep deleting under it.
        //
        // Every policy leaves on disk whatever the active partition has expired
        // ({@code testExpireOldLeavesActivePartitionRowsOnDisk} covers the ordinary one); this shape is the
        // extreme of it. An expire-old policy leaves only the rows between its threshold and the partition's
        // newest row, and that clears when the next partition takes over. Here the whole active partition is
        // expired, so disk trails the visible set by a full partition for as long as the view is written to.
        //
        // This is not a churn loop: once a partition has nothing left to expire a sweep finds every row in
        // it is a survivor and leaves it alone, and a partition is reclaimed a second time only when new
        // rows land in it ({@code testBackfillReclaimsAPartitionAgain}). The read filter is authoritative
        // the whole time, so no query ever sees an expired row.
        //
        // The assertions below pin the protection as it behaves today. A change that makes the sweep safe
        // on the active partition is free to update them; it is not a regression.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', '2024-01-05T00:00:00.000000Z'),
                    ('NEW', '2024-01-06T00:00:00.000000Z')""");
            drainWalQueue();
            execute("create materialized view mv as (select * from base) expire rows when ts > '2024-01-05T12:00:00.000000Z'");
            drainWalAndMatViewQueues();

            // The reversed orientation prunes too: NOT (ts > T) reads as the interval ts <= T.
            assertQuery("select sym from mv")
                    .noLeakCheck()
                    .withPlanContaining("Interval forward scan")
                    .withBatchPlanContaining("Interval Scan", "mv")
                    .returns("sym\nOLD\n");
            assertQuery("select expire_enforcement from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_enforcement\nFILTER_AND_RECLAIM\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }

            // 2024-01-06 is expired but active, so this sweep reclaims nothing.
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t1
                    2024-01-06\t1
                    """);
            assertQuery("select sym from mv").noLeakCheck().returns("sym\nOLD\n");

            // A newer partition takes over as active, so the previous one becomes reclaimable.
            execute("insert into base values ('NEWER', '2024-01-07T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            }
            drainWalAndMatViewQueues();
            assertPartitions("mv", """
                    name\tnumRows
                    2024-01-05\t1
                    2024-01-07\t1
                    """);
            // 2024-01-07 is expired and still on disk; no read ever shows it.
            assertQuery("select sym from mv").noLeakCheck().returns("sym\nOLD\n");
        });
    }

    @Test
    public void testNullThresholdRejectedInEveryOrientation() throws Exception {
        // A NULL threshold expires nothing whichever way the comparison points, so the rejection spans all four
        // ordering operators with the timestamp on either side.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            for (String predicate : new String[]{
                    "ts < 4611686018427387904 * 2",
                    "ts <= 4611686018427387904 * 2",
                    "ts > 4611686018427387904 * 2",
                    "ts >= 4611686018427387904 * 2",
                    "4611686018427387904 * 2 < ts",
                    "4611686018427387904 * 2 <= ts",
                    "4611686018427387904 * 2 > ts",
                    "4611686018427387904 * 2 >= ts"
            }) {
                assertExceptionNoLeakCheck(
                        "create materialized view mv as (select * from base) expire rows when " + predicate,
                        69,
                        "the threshold is NULL, so no row can ever expire"
                );
            }
        });
    }

    @Test
    public void testAlterToNullThresholdRejected() throws Exception {
        // ALTER routes through the same validation as CREATE, so an existing policy cannot be replaced by a
        // NULL one either. The view keeps the policy it had.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) expire rows when ts < dateadd('h', -1, now())");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when ts < 4611686018427387904 * 2",
                    48,
                    "the threshold is NULL, so no row can ever expire"
            );
            assertQuery("select expire_clause from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\nts < dateadd('h', -1, now())\n");
        });
    }

    @Test
    public void testConstantArithmeticThresholdPrunesPartitions() throws Exception {
        // A duration written as a product is a compile-time constant, so NOT (ts < T) reads as the interval
        // ts >= T. Without that, this policy would read through a full scan.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) expire rows when ts < 24*3600*1000000");
            drainWalAndMatViewQueues();
            printSql("explain select * from mv");
            assertExpiryIntervalScan();
        });
    }

    @Test
    public void testFloatingPointTimestampThresholdKeepsFilter() throws Exception {
        // NOT (ts < T) reads as an interval only when T is a timestamp bound. A DOUBLE threshold is not one, so
        // such a policy compares ts with the DOUBLE row by row, the same way the cleanup sweep does, also when
        // the DOUBLE is a constant expression. An integer threshold still prunes. 1.5e15 microseconds is
        // 2017-07-14T02:40:00Z, the timestamp of row B.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', '2017-01-01T00:00:00.000000Z'),
                    ('B', '2017-07-14T02:40:00.000000Z'),
                    ('C', '2018-01-01T00:00:00.000000Z'),
                    ('D', '2018-01-02T00:00:00.000000Z')""");
            drainWalQueue();
            // A query's own filter may not compare the timestamp with a DOUBLE; only a policy does.
            assertExceptionNoLeakCheck("select sym from base where ts < 1.5 * 1e15", 36, "Invalid date");
            final String[][] cases = {
                    // predicate, visible rows, rows on disk after a sweep, whether the read prunes
                    {"ts < 1500000000000000", "B\nC\nD\n", "3", "true"},
                    {"ts < 1.5e15", "B\nC\nD\n", "3", "false"},
                    {"1.5e15 > ts", "B\nC\nD\n", "3", "false"},
                    {"ts < 1.5 * 1e15", "B\nC\nD\n", "3", "false"},
                    {"ts < 1.5e15::double", "B\nC\nD\n", "3", "false"},
                    {"ts <= 1.5e15", "C\nD\n", "2", "false"},
                    {"ts > -1.5", "", "1", "false"}
            };
            for (String[] c : cases) {
                final String predicate = c[0];
                execute("create materialized view mv as (select * from base) expire rows when " + predicate);
                drainWalAndMatViewQueues();
                printSql("explain select * from mv");
                if (Boolean.parseBoolean(c[3])) {
                    assertExpiryIntervalScan();
                } else {
                    TestUtils.assertContains(sink, sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? "filter: NOT " : "not (");
                }
                final String expected = "sym\n" + c[1];
                assertQuery("select sym from mv order by sym").noLeakCheck().returns(expected);

                // The sweep removes only rows the read hides; the newest partition is never touched.
                sweepExpiredRows("mv");
                drainWalAndMatViewQueues();
                assertQuery("select sym from mv order by sym").noLeakCheck().returns(expected);
                assertQuery("select sum(numRows) r from table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("r\n" + c[2] + "\n");

                execute("drop materialized view mv");
                drainWalAndMatViewQueues();
            }

            // A double negation cancels, so the keep-filter reads as the bare comparison, which is still the policy's.
            execute("create materialized view mv as (select * from base) expire rows when NOT (ts >= 1.5e15)");
            drainWalAndMatViewQueues();
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nB\nC\nD\n");
            // The policy compares with a DOUBLE, while a filter of the read over the same scan still may not.
            final String ownFilter = "select sym from mv where ts > 1.5";
            assertExceptionNoLeakCheck(ownFilter, ownFilter.indexOf("1.5"), "Invalid date");
        });
    }

    @Test
    public void testClockArithmeticThresholdPrunesPartitions() throws Exception {
        // now() - c is a runtime constant: its value comes from the clock at cursor open, so the DDL check
        // cannot evaluate it. The designated timestamp is never NULL, so the negated comparison reads as an
        // interval from that value at cursor open, as dateadd does.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) expire rows when ts < now() - 3_600_000_000L");
            drainWalAndMatViewQueues();
            printSql("explain select * from mv");
            assertExpiryIntervalScan();
        });
    }

    @Test
    public void testClockThresholdNullAtReadKeepsEveryRow() throws Exception {
        // A row expires only when the predicate is TRUE, and a comparison with NULL is FALSE, so a threshold that is
        // NULL when the cursor opens keeps every row.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values ('A', '2024-01-01T00:00:00.000000Z'), ('B', '2024-01-02T00:00:00.000000Z')");
            drainWalQueue();
            execute("create materialized view mv as (select * from base) expire rows when ts < now() + null::long");
            drainWalAndMatViewQueues();
            assertQuery("select sym, ts from mv").noLeakCheck().timestamp("ts").returns("""
                    sym\tts
                    A\t2024-01-01T00:00:00.000000Z
                    B\t2024-01-02T00:00:00.000000Z
                    """);
            assertQuery("select count() from mv").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        });
    }

    @Test
    public void testSampleByOverKeepAndWindowPolicyStaysInCursor() throws Exception {
        // These policies read through a query of their own, so the read is a sub-query to the SAMPLE BY. KEEP LATEST
        // leaves A's NULL row and B's 5.0; KEEP HIGHEST also leaves A's 3.0, since a NULL compares false to the highest.
        assertMemoryLeak(() -> {
            createSampleByPolicyFixture(TestTimestampType.MICRO);
            execute("CREATE MATERIALIZED VIEW kl AS (SELECT * FROM base) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("CREATE MATERIALIZED VIEW kh AS (SELECT * FROM base) EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY k");
            execute("CREATE MATERIALIZED VIEW wn AS (SELECT * FROM base) EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)");
            drainWalAndMatViewQueues();
            assertSampleByCursor("kl", """
                    ts\tc
                    2024-01-03T00:00:00.000000Z\t1
                    2024-01-04T00:00:00.000000Z\t1
                    """);
            final String highest = """
                    ts\tc
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-03T00:00:00.000000Z\t1
                    2024-01-04T00:00:00.000000Z\t1
                    """;
            assertSampleByCursor("kh", highest);
            assertSampleByCursor("wn", highest);
        });
    }

    @Test
    public void testSampleByOverScalarPolicyAnswersAsWhereOverBase() throws Exception {
        // The view runs the SAMPLE BY cursor, the reference the GROUP BY over the bucket of a plain table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base SELECT
                        ('k' || (x % 3))::SYMBOL,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::DOUBLE END,
                        timestamp_sequence('2024-01-01', 3_600_000_000L)
                    FROM long_sequence(2_000)""");
            execute("CREATE TABLE other (k SYMBOL, w DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO other SELECT
                        ('k' || (x % 3))::SYMBOL,
                        x::DOUBLE,
                        timestamp_sequence('2024-01-01', 86_400_000_000L)
                    FROM long_sequence(30)""");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            final String range = "FROM '2024-01-10' TO '2024-02-20'";
            final String[] shapes = {
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d",
                    "SELECT ts, k, sum(v) s, min(v) lo, max(v) hi FROM @read SAMPLE BY 3h ORDER BY ts, k",
                    "SELECT ts, first(v) f, last(v) l FROM @read SAMPLE BY 1d",
                    "SELECT ts, sum(v) s FROM @read SAMPLE BY 1h FILL(NULL)",
                    "SELECT ts, sum(v) s FROM @read SAMPLE BY 1h FILL(PREV)",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1h FILL(0)",
                    "SELECT ts, k, sum(v) s FROM @read SAMPLE BY 1d FILL(PREV) ORDER BY ts, k",
                    "SELECT ts, sum(v) s FROM @read SAMPLE BY 1d " + range,
                    "SELECT ts, sum(v) s FROM @read SAMPLE BY 1d " + range + " FILL(NULL)",
                    "SELECT ts, k, sum(v) s FROM @read SAMPLE BY 1d " + range + " FILL(0) ORDER BY ts, k",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '01:00'",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, sum(v) s FROM @read SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d ORDER BY ts DESC LIMIT 2",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d LIMIT 3",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d LIMIT -3",
                    "SELECT ts, count() c FROM @read LATEST ON ts PARTITION BY k SAMPLE BY 1d",
                    "SELECT ts, count() c FROM @read LATEST ON ts PARTITION BY k SAMPLE BY 1d FILL(0)",
                    "SELECT ts, count() c FROM @read LATEST ON ts PARTITION BY k SAMPLE BY 1d " + range,
                    "SELECT ts, count() c FROM @read LATEST ON ts PARTITION BY k SAMPLE BY 1d " + range + " FILL(0)",
                    "SELECT * FROM (SELECT ts, count() c FROM @read SAMPLE BY 1d) WHERE ts >= '2024-02-01'",
                    "SELECT * FROM (SELECT ts, k, count() c FROM @read SAMPLE BY 1d) WHERE k = 'k1' ORDER BY ts",
                    "SELECT * FROM (SELECT ts, count() c FROM @read SAMPLE BY 1d) ASOF JOIN other",
                    "WITH c AS (SELECT ts, count() c FROM @read SAMPLE BY 1d) SELECT a.ts, a.c, b.c FROM c a JOIN c b ON (ts)",
                    "SELECT ts, count() c FROM @read SAMPLE BY 1d UNION ALL SELECT ts, count() c FROM @read SAMPLE BY 2d",
                    "SELECT count() FROM (SELECT ts, count() c FROM @read SAMPLE BY 1d)",
            };
            for (String shape : shapes) {
                assertSqlCursors(shape.replace("@read", "base WHERE NOT (v < 2.0)"), shape.replace("@read", "mv"));
            }
            assertSqlCursors(
                    "SELECT ts, count() c FROM base LATEST BY k WHERE NOT (v < 2.0) SAMPLE BY 1d",
                    "SELECT ts, count() c FROM mv LATEST BY k SAMPLE BY 1d"
            );
            assertSqlCursors(
                    "SELECT ts, count() c FROM base WHERE NOT (v < 2.0) AND k = 'k1' SAMPLE BY 1d",
                    "SELECT ts, count() c FROM mv WHERE k = 'k1' SAMPLE BY 1d"
            );
            assertSqlCursors(
                    "SELECT x.ts, count() c FROM base x JOIN other y ON (k) WHERE NOT (x.v < 2.0) SAMPLE BY 1d",
                    "SELECT x.ts, count() c FROM mv x JOIN other y ON (k) SAMPLE BY 1d"
            );
            assertSqlCursors(
                    "SELECT x.ts, count() c FROM base x ASOF JOIN other y ON (k) WHERE NOT (x.v < 2.0) SAMPLE BY 1d",
                    "SELECT x.ts, count() c FROM mv x ASOF JOIN other y ON (k) SAMPLE BY 1d"
            );
        });
    }

    @Test
    public void testSampleByOverScalarPolicyBucketsOnLatestOnColumn() throws Exception {
        // LATEST ON names a timestamp the read does not designate, so the SAMPLE BY buckets on that column. The policy
        // hides A's row with the highest ts2, so A's latest row is the one at 2024-01-05.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z', '2024-01-05T00:00:00.000000Z'),
                    ('A', -1.0, '2024-01-02T00:00:00.000000Z', '2024-01-07T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-03T00:00:00.000000Z', '2024-01-06T00:00:00.000000Z')""");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 0");
            drainWalAndMatViewQueues();
            assertQuery("SELECT ts2, count() c FROM mv LATEST ON ts2 PARTITION BY k SAMPLE BY 1d")
                    .noLeakCheck().timestamp("ts2").expectSize()
                    .returns("""
                            ts2\tc
                            2024-01-05T00:00:00.000000Z\t1
                            2024-01-06T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testSampleByOverScalarPolicyFiltersBeforeLatestOn() throws Exception {
        // The policy hides B's newest row, so B's latest row is its older -1.0: a LATEST ON that read past the filter
        // would put B in the 2024-01-03 bucket.
        assertMemoryLeak(() -> {
            createSampleByPolicyFixture(TestTimestampType.MICRO);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v > 4");
            drainWalAndMatViewQueues();
            final String buckets = """
                    ts\tc
                    2024-01-02T00:00:00.000000Z\t1
                    2024-01-04T00:00:00.000000Z\t1
                    """;
            // LATEST ON yields the same rows on every evaluation, so the SAMPLE BY streams its buckets
            assertQuery("SELECT ts, count() c FROM mv LATEST ON ts PARTITION BY k SAMPLE BY 1d")
                    .noLeakCheck().timestamp("ts").noRandomAccess()
                    .withPlanContaining("filter: not (4<v)")
                    .withBatchPlanContaining("Stream Group By", "Latest By", "filter: NOT v > 4")
                    .returns(buckets);
            assertQuery("SELECT ts, count() c FROM mv LATEST BY k SAMPLE BY 1d")
                    .noLeakCheck().timestamp("ts").noRandomAccess()
                    .returns(buckets);
            assertQuery("SELECT ts, count() c FROM mv LATEST ON ts PARTITION BY k SAMPLE BY 1d FILL(0)")
                    .noLeakCheck().timestamp("ts").noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-03T00:00:00.000000Z\t0
                            2024-01-04T00:00:00.000000Z\t1
                            """);
            // The range applies below the LATEST ON, so A's latest row before TO is its 3.0.
            assertQuery("SELECT ts, count() c FROM mv LATEST ON ts PARTITION BY k SAMPLE BY 1d FROM '2024-01-01' TO '2024-01-03'")
                    .noLeakCheck().timestamp("ts").noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            """);
            assertQuery("SELECT ts, count() c FROM mv LATEST ON ts PARTITION BY k SAMPLE BY 1d FROM '2024-01-01' TO '2024-01-06' FILL(0)")
                    .noLeakCheck().timestamp("ts").noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t0
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-03T00:00:00.000000Z\t0
                            2024-01-04T00:00:00.000000Z\t1
                            2024-01-05T00:00:00.000000Z\t0
                            """);
        });
    }

    @Test
    public void testSampleByOverScalarPolicyHidingEveryRow() throws Exception {
        assertMemoryLeak(() -> {
            createSampleByPolicyFixture(TestTimestampType.MICRO);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 100 OR v IS NULL");
            drainWalAndMatViewQueues();
            assertSampleByCursor("mv", "ts\tc\n");
            assertQuery("SELECT ts, count() c FROM mv SAMPLE BY 1d FROM '2024-01-01' TO '2024-01-03' FILL(0)")
                    .noLeakCheck().timestamp("ts").noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t0
                            2024-01-02T00:00:00.000000Z\t0
                            """);
        });
    }

    @Test
    public void testSampleByOverScalarPolicyStreams() throws Exception {
        // The SAMPLE BY cursor emits a bucket as it closes, so a LIMIT reads only the rows of the buckets it returns and
        // a keyed read holds the keys of one bucket. WHEN v < 0 hides B's -1.0 and keeps A's NULL; WHEN ts < ... hides
        // both rows of the first day.
        assertMemoryLeak(() -> {
            final int previousJitMode = sqlExecutionContext.getJitMode();
            try {
                for (TestTimestampType timestampType : TestTimestampType.values()) {
                    createSampleByPolicyFixture(timestampType);
                    execute("CREATE MATERIALIZED VIEW val AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 0");
                    execute("CREATE MATERIALIZED VIEW tim AS (SELECT * FROM base) EXPIRE ROWS WHEN ts < '2024-01-02T00:00:00.000000Z'");
                    drainWalAndMatViewQueues();
                    final String midnight = "T00:00:00.000000" + getTimestampSuffix(timestampType.getTypeName()) + "\t";
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        assertSampleByCursor("val", "ts\tc\n"
                                + "2024-01-01" + midnight + "2\n"
                                + "2024-01-03" + midnight + "1\n"
                                + "2024-01-04" + midnight + "1\n");
                        assertSampleByCursor("tim", "ts\tc\n"
                                + "2024-01-02" + midnight + "1\n"
                                + "2024-01-03" + midnight + "1\n"
                                + "2024-01-04" + midnight + "1\n");
                        assertQuery("SELECT ts, count() c FROM val SAMPLE BY 1d LIMIT 2")
                                .noLeakCheck().timestamp("ts").noRandomAccess()
                                .withPlanContaining("Limit value: 2")
                                .withPlanContaining("Sample By")
                                .withBatchPlanContaining("Limit", "limit: 2", "Sample By", "Table Scan")
                                .returns("ts\tc\n"
                                        + "2024-01-01" + midnight + "2\n"
                                        + "2024-01-03" + midnight + "1\n");
                        assertQuery("SELECT * FROM (SELECT ts, count() c FROM tim SAMPLE BY 1d) LIMIT 2")
                                .noLeakCheck().timestamp("ts").noRandomAccess()
                                .withPlanContaining("Limit value: 2")
                                .withPlanContaining("Sample By")
                                .withBatchPlanContaining("Limit", "limit: 2", "Sample By", "Interval Scan")
                                .returns("ts\tc\n"
                                        + "2024-01-02" + midnight + "1\n"
                                        + "2024-01-03" + midnight + "1\n");
                        assertQuery("SELECT ts, k, count() c FROM val SAMPLE BY 1d")
                                .noLeakCheck().timestamp("ts").noRandomAccess()
                                .withPlanContaining("Sample By")
                                .withBatchPlanContaining("Sample By", "Table Scan")
                                .returns("ts\tk\tc\n"
                                        + "2024-01-01" + midnight + "A\t2\n"
                                        + "2024-01-03" + midnight + "B\t1\n"
                                        + "2024-01-04" + midnight + "A\t1\n");
                        assertQuery("SELECT ts, count() c FROM val SAMPLE BY 1d FROM '2024-01-01' TO '2024-01-06' FILL(0)")
                                .noLeakCheck().timestamp("ts").noRandomAccess()
                                .withPlanContaining("Sample By")
                                .withBatchPlanContaining("Fill", "Sample By", "Interval Scan")
                                .returns("ts\tc\n"
                                        + "2024-01-01" + midnight + "2\n"
                                        + "2024-01-02" + midnight + "0\n"
                                        + "2024-01-03" + midnight + "1\n"
                                        + "2024-01-04" + midnight + "1\n"
                                        + "2024-01-05" + midnight + "0\n");
                        assertQuery("SELECT ts, count() c FROM tim SAMPLE BY 1d FROM '2024-01-01' TO '2024-01-06' FILL(0)")
                                .noLeakCheck().timestamp("ts").noRandomAccess()
                                .withPlanContaining("Sample By")
                                .withBatchPlanContaining("Fill", "Sample By", "Interval Scan")
                                .returns("ts\tc\n"
                                        + "2024-01-01" + midnight + "0\n"
                                        + "2024-01-02" + midnight + "1\n"
                                        + "2024-01-03" + midnight + "1\n"
                                        + "2024-01-04" + midnight + "1\n"
                                        + "2024-01-05" + midnight + "0\n");
                    }
                    execute("DROP MATERIALIZED VIEW val");
                    execute("DROP MATERIALIZED VIEW tim");
                    execute("DROP TABLE base");
                    drainWalAndMatViewQueues();
                }
            } finally {
                sqlExecutionContext.setJitMode(previousJitMode);
            }
        });
    }

    @Test
    public void testSampleByOverTableFunctionKeepsItsPlan() throws Exception {
        assertQuery("SELECT generate_series, count() c FROM generate_series('2024-01-01', '2024-01-03', '1d') SAMPLE BY 1d")
                .withPlanContaining("GroupBy vectorized: false")
                .timestamp("generate_series")
                .expectSize()
                .withBatchPlanContaining("Group By", "Function Scan", "generate_series")
                .returns("""
                        generate_series\tc
                        2024-01-01T00:00:00.000000Z\t1
                        2024-01-02T00:00:00.000000Z\t1
                        2024-01-03T00:00:00.000000Z\t1
                        """);
    }

    @Test
    public void testDeprecatedLatestByOverPolicyFeedsSampleBy() throws Exception {
        // A scalar policy reads the table directly, so LATEST BY publishes the designated timestamp a SAMPLE BY above
        // it needs. A KEEP policy reads through LatestBy light, which publishes none.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 3.0, '2024-01-02T00:00:00.000000Z'),
                    ('B', -1.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalQueue();
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            final String sql = "select ts, count() c from (select * from mv latest by k) sample by 1d";
            // Each policy expires only the B row, which leaves the newest A row as the one latest row.
            for (String policy : new String[]{"when v < 0", "when ts > '2024-01-02T12:00:00.000000Z'"}) {
                execute("alter materialized view mv set expire rows " + policy);
                drainWalQueue();
                assertQuery(sql).noLeakCheck().noRandomAccess().timestamp("ts")
                        .returns("ts\tc\n2024-01-02T00:00:00.000000Z\t1\n");
            }
            execute("alter materialized view mv set expire rows keep highest on v partition by k");
            drainWalQueue();
            assertExceptionNoLeakCheck(sql, sql.indexOf("select *"), "TIMESTAMP column is required but not provided");
        });
    }

    @Test
    public void testDeclareCannotSteerKeepFilter() throws Exception {
        // Column names may legally start with '@', so a stored predicate like "ts < @c" reads a column
        // named '@c'. The keep-filter parses with no declarations in scope, so a read that declares that
        // same name is filtered by the policy DDL validated rather than by one of its own making. The
        // policy here expires a row whose ts falls below its own '@c', and a declaration that would push
        // that threshold back to the epoch - exposing the expired row - leaves the visible set alone.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, \"@c\" timestamp, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', '2025-01-01T00:00:00.000000Z', '2024-01-05T00:00:00.000000Z'),
                    ('NEW', '2020-01-01T00:00:00.000000Z', '2024-01-06T00:00:00.000000Z')""");
            drainWalQueue();
            execute("create materialized view mv as (select * from base) expire rows when ts < @c");
            drainWalAndMatViewQueues();

            // OLD's ts is below its own threshold, so it has expired; NEW's is above.
            assertQuery("select sym from mv").noLeakCheck().returns("sym\nNEW\n");

            assertQuery("declare @c := '1970-01-01T00:00:00.000000Z'::timestamp select sym from mv order by sym")
                    .noLeakCheck()
                    .returns("sym\nNEW\n");

            // Constant arithmetic folding to the NULL timestamp cannot hide the surviving row either.
            assertQuery("declare @c := 4611686018427387904 * 2 select sym from mv order by sym")
                    .noLeakCheck()
                    .returns("sym\nNEW\n");

            // A declaration the caller uses in its own predicate still substitutes normally.
            assertQuery("declare @s := 'NEW' select sym from mv where sym = @s")
                    .noLeakCheck()
                    .returns("sym\nNEW\n");
        });
    }

    @Test
    public void testRetentionWindowWithNegativeStridePrunesPartitions() throws Exception {
        // A retention window is written with a negative dateadd stride, and the view must keep the partition
        // pruning this policy shape exists for.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv_window as (select * from base) expire rows when ts < dateadd('h', -1, now())");
            drainWalAndMatViewQueues();

            printSql("explain select * from mv_window");
            assertExpiryIntervalScan();
        });
    }

    @Test
    public void testApplyTimeGuardIgnoresExpireOnPlainTable() throws Exception {
        // Defense-in-depth (apply/write side): setMetaExpiry must NOT persist a policy onto a non-mat-view,
        // even if a malformed/forged alter reaches the writer (the SQL compiler already rejects this; here we
        // bypass it by calling the writer directly). It logs + skips rather than throwing -- a throw on WAL
        // apply would suspend the table.
        assertMemoryLeak(() -> {
            execute("create table t (a int, ts timestamp) timestamp(ts) partition by day bypass wal");
            final TableToken token = engine.verifyTableName("t");
            try (TableWriter writer = getWriter("t")) {
                writer.setMetaExpiry("a < 2", 3_600_000_000L);
            }
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                org.junit.Assert.assertNull("policy must not persist on a plain table", metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testCreateDistinctViewWithExpireRejected() throws Exception {
        // A DISTINCT defining query deduplicates base rows, so it is NOT a 1:1 passthrough and must not carry
        // EXPIRE ROWS (physical cleanup could delete a row the view still needs). isPassthrough rejects it
        // via the group-by model that DISTINCT lowers to, before EXPIRE is evaluated.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mvds as (select distinct sym, v, ts from base) EXPIRE ROWS WHEN v < 2.0",
                    34,
                    "TIMESTAMP column is not present in select list"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mvds"));
        });
    }

    @Test
    public void testCreateDistinctViewWithTimestampWrapperRejected() throws Exception {
        // Regression: a DISTINCT sub-query wrapped so a timestamp(ts) designation survives to the top must
        // still be rejected. isSqlDistinctGroupByRewriteEnabled() rewrites DISTINCT into an implicit
        // SELECT_MODEL_GROUP_BY whose getGroupBy() list is empty and whose isDistinct() flag is cleared, so
        // isPassthrough must reject the group-by MODEL, not just an explicit GROUP BY clause; otherwise this
        // DISTINCT-derived (non-1:1) view would be created as a passthrough and receive EXPIRE ROWS physical
        // cleanup.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mvdw as (select * from (select distinct sym, v, ts from base) timestamp(ts)) EXPIRE ROWS WHEN v < 2.0",
                    34,
                    "TIMESTAMP column is not present in select list"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mvdw"));
        });
    }

    @Test
    public void testCreateGroupByViewWithExpireRejected() throws Exception {
        // A GROUP BY nested under the defining query collapses base rows, so it is NOT a 1:1 passthrough. The
        // nested-chain passthrough check must reject it: the top-level isNotPlainSelectModel() check does not
        // see a GROUP BY that lowered onto a nested model, so without the nested-chain GROUP BY arm the view
        // would be created as a passthrough and EXPIRE ROWS physical cleanup would run on a derived view. The
        // outer timestamp(ts) keeps a designated timestamp so the earlier "requires designated timestamp"
        // check does not mask the passthrough classification. Regression guard for the nested GROUP BY arm.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mvgb as (select * from (select sym, v, ts from base group by sym, v, ts) timestamp(ts)) EXPIRE ROWS WHEN v < 2.0",
                    34,
                    "TIMESTAMP column is not present in select list"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mvgb"));
        });
    }

    @Test
    public void testCreateLatestOnViewWithExpireRejected() throws Exception {
        // A LATEST ON defining query is NOT a 1:1 passthrough -- its rows are a per-key reduction of the base
        // -- so it must not be classified as a passthrough mat view, otherwise EXPIRE ROWS' physical cleanup
        // would delete rows from a derived view. (LATEST ON lowers onto a NESTED model, which the prior
        // top-model-only passthrough check missed.) It is rejected as a non-passthrough/non-aggregating mat
        // view before EXPIRE is evaluated. Regression guard for the passthrough-classification fix.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mvlo as (select * from base latest on ts partition by sym) EXPIRE ROWS WHEN v < 2.0",
                    34,
                    "TIMESTAMP column is not present in select list"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mvlo"));
        });
    }

    @Test
    public void testCreateUnionViewWithExpireRejected() throws Exception {
        // A UNION nested under the defining query is NOT a 1:1 passthrough (it can multiply rows). The
        // nested-chain passthrough check must reject it: the top-level isNotPlainSelectModel() check does not
        // see a UNION that lowered onto a nested model, so without the nested-chain UNION arm the view would
        // be created as a passthrough and EXPIRE ROWS physical cleanup would run on a derived view. The outer
        // timestamp(ts) keeps a designated timestamp so the earlier "requires designated timestamp" check does
        // not mask the passthrough classification. Regression guard for the nested UNION arm of isPassthrough.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mvun as (select * from (select * from base union all select * from base) timestamp(ts)) EXPIRE ROWS WHEN v < 2.0",
                    34,
                    "TIMESTAMP column is not present in select list"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mvun"));
        });
    }

    @Test
    public void testMatViewExpirePersistsAfterReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN v < 2.0 cleanup every 15m");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");

            // Drop pooled readers/writers and re-read the policy from disk (_meta).
            engine.releaseInactive();
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                assertEquals("v < 2.0", metadata.getExpiryPredicate());
                assertEquals(15 * 60_000_000L, metadata.getExpiryCleanupIntervalMicros());
            }
        });
    }

    @Test
    public void testPoliciedMatViewInJoinHidesExpiredRows() throws Exception {
        // A policied mat view referenced inside a JOIN must still have the read filter applied on its side,
        // so expired view rows are hidden from the join result.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('AAA', 1.0, '2024-01-05T00:00:00.000000Z')," + // v<2 -> expired in mv
                    "('BBB', 5.0, '2024-01-06T00:00:00.000000Z')");  // v>=2 -> live in mv
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            execute("create table dim (sym symbol, label string)");
            execute("""
                    insert into dim values
                    ('AAA', 'a'),
                    ('BBB', 'b')""");

            // Only BBB survives in mv (v>=2), so the join yields only BBB even though dim has AAA.
            assertQuery("select mv.sym, mv.v, dim.label from mv join dim on mv.sym = dim.sym order by mv.sym").noLeakCheck().returns("""
                    sym\tv\tlabel
                    BBB\t5.0\tb
                    """);
        });
    }

    @Test
    public void testTimeFrameJoinOverPoliciedViewNamesTheView() throws Exception {
        // WINDOW JOIN and HORIZON JOIN need time frames from their right-hand side. A policy that is not a
        // cutoff on the designated timestamp reads the view through a row filter, which has none. HORIZON
        // JOIN takes a plain per-row filter off its right-hand side and applies it while it looks up the
        // prevailing row, so a value WHEN policy keeps it working. WINDOW JOIN takes no filter, and a KEEP or
        // window WHEN policy decides each row against the other rows, so its read has no per-row filter to take.
        // Those joins are refused with an error that names the view the caller wrote: WINDOW JOIN's names the
        // missing cutoff, HORIZON JOIN's the KEEP or window policy. A timestamp cutoff, clock arithmetic
        // included, reads as an interval scan and keeps both joins working.
        assertMemoryLeak(() -> {
            execute("create table prices (ts timestamp, sym symbol, price double) timestamp(ts) partition by day wal");
            execute("create table trades (ts timestamp, sym symbol, qty double) timestamp(ts) partition by day");
            execute("""
                    insert into prices values
                    ('2019-12-31T23:59:30.000000Z', 'A', 5.0),
                    ('2024-01-01T00:00:00.000000Z', 'A', -1.0),
                    ('2024-01-01T00:00:30.000000Z', 'A', 10.0),
                    ('2024-02-10T00:00:00.000000Z', 'A', 20.0),
                    ('2024-02-10T00:00:30.000000Z', 'B', 30.0),
                    ('2024-02-10T00:00:40.000000Z', 'B', -2.0)""");
            execute("""
                    insert into trades values
                    ('2020-01-01T00:00:00.000000Z', 'A', 1.0),
                    ('2024-01-01T00:00:10.000000Z', 'A', 2.0),
                    ('2024-02-10T00:00:10.000000Z', 'A', 3.0),
                    ('2024-02-10T00:00:50.000000Z', 'B', 4.0)""");
            drainWalAndMatViewQueues();
            execute("create materialized view pmv as (select * from prices)");
            drainWalAndMatViewQueues();

            final String windowJoin = "select t.sym, t.ts, sum(p.price) wp from trades t window join pmv p on (t.sym = p.sym) " +
                    "range between 1 minute preceding and 1 minute following order by t.ts, t.sym";
            final String horizonJoin = "select avg(p.price) from trades as t horizon join pmv as p on (t.sym = p.sym) " +
                    "range from 0s to 0s step 1s as h";
            final String multiHorizonJoin = "select avg(b.price) ab, avg(p.price) ap from trades as t " +
                    "horizon join prices as b on (t.sym = b.sym) horizon join pmv as p on (t.sym = p.sym) list (0) as h";
            final String horizonJoinOnFilter = "select avg(p.price) from trades as t horizon join pmv as p " +
                    "on (t.sym = p.sym and p.price < 8) range from 0s to 0s step 1s as h";
            final String multiHorizonJoinOnFilter = "select avg(b.price) ab, avg(p.price) ap from trades as t " +
                    "horizon join prices as b on (t.sym = b.sym) horizon join pmv as p on (t.sym = p.sym and p.price < 8) list (0) as h";
            final String cutoffReason = " cannot be materialized view 'pmv' because its EXPIRE ROWS policy is not a cutoff on the designated timestamp";
            final String structuralReason = " cannot be materialized view 'pmv' because its EXPIRE ROWS policy uses KEEP or a window function";

            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;

            // The expired -1.0 and -2.0 prices never prevail, so the four trades see 5.0, 5.0, 20.0 and 30.0.
            execute("alter materialized view pmv set expire rows when price < 0");
            drainWalAndMatViewQueues();
            if (isBatch) {
                // Batch collects any right-hand side input, so WINDOW JOIN enforces the value policy directly.
                assertQuery(windowJoin).noLeakCheck().timestamp("ts").returns("""
                        sym\tts\twp
                        A\t2020-01-01T00:00:00.000000Z\t5.0
                        A\t2024-01-01T00:00:10.000000Z\t15.0
                        A\t2024-02-10T00:00:10.000000Z\t30.0
                        B\t2024-02-10T00:00:50.000000Z\t30.0
                        """);
            } else {
                assertExceptionNoLeakCheck(windowJoin, windowJoin.indexOf("pmv"), "right side of window join" + cutoffReason);
            }
            assertQuery(horizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("""
                    avg
                    15.0
                    """);
            assertQuery(multiHorizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("""
                    ab\tap
                    5.5\t15.0
                    """);
            // An ON predicate on the view's columns applies on top of the keep-filter: the expired -1.0 and -2.0
            // prices pass price < 8 but stay hidden, so the three A trades see 5.0 and the B trade finds no price.
            assertQuery(horizonJoinOnFilter).noLeakCheck().noRandomAccess().expectSize().returns("""
                    avg
                    5.0
                    """);
            assertQuery(multiHorizonJoinOnFilter).noLeakCheck().noRandomAccess().expectSize().returns("""
                    ab\tap
                    5.5\t5.0
                    """);

            // now() - c reads as an interval from the clock at cursor open. An hour before
            // the clock keeps only the 2024-02-10 prices: the first two trades find no price, and the last two
            // see 20.0 and -2.0.
            setCurrentMicros(MicrosTimestampDriver.floor("2024-02-10T00:01:00.000000Z"));
            execute("alter materialized view pmv set expire rows when ts < now() - 3_600_000_000L");
            drainWalAndMatViewQueues();
            assertQuery(windowJoin).noLeakCheck().timestamp("ts").returns("""
                    sym\tts\twp
                    A\t2020-01-01T00:00:00.000000Z\tnull
                    A\t2024-01-01T00:00:10.000000Z\tnull
                    A\t2024-02-10T00:00:10.000000Z\t20.0
                    B\t2024-02-10T00:00:50.000000Z\t28.0
                    """);
            assertQuery(horizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("""
                    avg
                    9.0
                    """);
            assertQuery(multiHorizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("""
                    ab\tap
                    5.5\t9.0
                    """);

            final String[] structuralPolicies = {
                    "keep latest on ts partition by sym",
                    "keep highest on price partition by sym",
                    "when price < max(price) over (partition by sym)"
            };
            final String[] batchStructuralWindowRows = {
                    """
                            sym\tts\twp
                            A\t2020-01-01T00:00:00.000000Z\tnull
                            A\t2024-01-01T00:00:10.000000Z\tnull
                            A\t2024-02-10T00:00:10.000000Z\t20.0
                            B\t2024-02-10T00:00:50.000000Z\t-2.0
                            """,
                    """
                            sym\tts\twp
                            A\t2020-01-01T00:00:00.000000Z\tnull
                            A\t2024-01-01T00:00:10.000000Z\tnull
                            A\t2024-02-10T00:00:10.000000Z\t20.0
                            B\t2024-02-10T00:00:50.000000Z\t30.0
                            """,
                    """
                            sym\tts\twp
                            A\t2020-01-01T00:00:00.000000Z\tnull
                            A\t2024-01-01T00:00:10.000000Z\tnull
                            A\t2024-02-10T00:00:10.000000Z\t20.0
                            B\t2024-02-10T00:00:50.000000Z\t30.0
                            """
            };
            final String[] batchStructuralHorizonAvg = {"9.0", "25.0", "25.0"};
            for (int i = 0; i < structuralPolicies.length; i++) {
                execute("alter materialized view pmv set expire rows " + structuralPolicies[i]);
                drainWalAndMatViewQueues();
                if (isBatch) {
                    assertQuery(windowJoin).noLeakCheck().timestamp("ts").returns(batchStructuralWindowRows[i]);
                    assertQuery(horizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("avg\n" + batchStructuralHorizonAvg[i] + "\n");
                    assertQuery(multiHorizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("ab\tap\n5.5\t" + batchStructuralHorizonAvg[i] + "\n");
                } else {
                    assertExceptionNoLeakCheck(windowJoin, windowJoin.indexOf("pmv"), "right side of window join" + cutoffReason);
                    assertExceptionNoLeakCheck(horizonJoin, horizonJoin.indexOf("pmv"), "right-hand side of HORIZON JOIN" + structuralReason);
                    assertExceptionNoLeakCheck(multiHorizonJoin, multiHorizonJoin.indexOf("pmv"), "right-hand side of HORIZON JOIN" + structuralReason);
                }
            }

            execute("alter materialized view pmv set expire rows when ts < '2020-01-01'");
            drainWalAndMatViewQueues();
            // The 2019 price is expired, so the first trade's window finds nothing.
            assertQuery(windowJoin).noLeakCheck().timestamp("ts").returns("""
                    sym\tts\twp
                    A\t2020-01-01T00:00:00.000000Z\tnull
                    A\t2024-01-01T00:00:10.000000Z\t9.0
                    A\t2024-02-10T00:00:10.000000Z\t30.0
                    B\t2024-02-10T00:00:50.000000Z\t28.0
                    """);
            assertQuery(horizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("""
                    avg
                    5.666666666666667
                    """);
            assertQuery(multiHorizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("""
                    ab\tap
                    5.5\t5.666666666666667
                    """);

            // A filtered sub-query the caller wrote keeps the generic error on legacy; batch executes it directly.
            final String subQueryJoin = "select t.sym, sum(p.price) wp from trades t window join (select * from pmv where price > 0) p " +
                    "on (t.sym = p.sym) range between 1 minute preceding and 1 minute following";
            if (isBatch) {
                assertQuery(subQueryJoin).noLeakCheck().returns("""
                        sym\twp
                        A\tnull
                        A\t10.0
                        A\t30.0
                        B\t30.0
                        """);
            } else {
                assertExceptionNoLeakCheck(subQueryJoin, subQueryJoin.indexOf("window join"), "right side of window join must be a table, not sub-query");
            }
        });
    }

    @Test
    public void testCreateExpireRowsUnbalancedOpenParenRejected() throws Exception {
        // An open paren that is never closed must be detected, not silently swallow the trailing
        // CLEANUP clause into the predicate text (which would also drop the custom cleanup interval).
        // The error is reported at the start of the predicate.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) EXPIRE ROWS WHEN (x > 1 CLEANUP EVERY 1h",
                    69,
                    "unbalanced parentheses in EXPIRE ROWS predicate"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testCreateExpireRowsUnbalancedCloseParenRejected() throws Exception {
        // A ')' with no matching '(' (depth would go negative) must be flagged at the offending ')'.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) EXPIRE ROWS WHEN x > 1) AND y",
                    74,
                    "unbalanced parentheses in EXPIRE ROWS predicate"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testCreateExpireRowsBalancedParensWithCleanupParses() throws Exception {
        // Regression guard: a fully-balanced parenthesised predicate followed by CLEANUP EVERY must
        // still parse, with CLEANUP terminating the predicate (not swallowed) and the custom interval kept.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN (v < 2.0) CLEANUP EVERY 30m");
            sink.clear();
            printSql("SHOW CREATE MATERIALIZED VIEW mv", sink);
            final String ddl = sink.toString();
            org.junit.Assert.assertTrue("expected balanced predicate in: " + ddl, ddl.contains("EXPIRE ROWS WHEN (v < 2.0)") || ddl.contains("EXPIRE ROWS WHEN v < 2.0"));
            org.junit.Assert.assertTrue("expected custom CLEANUP interval in: " + ddl, ddl.contains("CLEANUP EVERY 30m"));
        });
    }

    @Test
    public void testCreateExpireRowsColumnNamedCleanupParses() throws Exception {
        // NIT: a column reference literally named "cleanup" must be treated as predicate content, not as
        // the CLEANUP clause boundary. CLEANUP is a boundary only when immediately followed by EVERY.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, cleanup double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN cleanup > 5");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                predicate = m.getExpiryPredicate();
            }
            org.junit.Assert.assertNotNull(predicate);
            org.junit.Assert.assertTrue("predicate should reference the cleanup column: " + predicate, predicate.contains("cleanup"));
        });
    }

    @Test
    public void testExpireRowsClauseEndsAtTheGrammarsOwnPairs() throws Exception {
        // CLEANUP and DEDUP are legal column names, and each ends an EXPIRE ROWS clause only in a pair
        // the grammar continues with: CLEANUP EVERY, DEDUP UPSERT or DEDUP SKIP. One rule decides that for the WHEN
        // capture and for the KEEP key list, so such a column reads the same way in every mode, and CREATE
        // agrees with ALTER about where a clause ends.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (cleanup SYMBOL, dedup INT, v DOUBLE, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1, 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 9, 2.0, '2024-01-02T00:00:00.000000Z')""");
            execute("""
                    CREATE MATERIALIZED VIEW mv_when AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN dedup > 5""");
            execute("""
                    CREATE MATERIALIZED VIEW mv_when_every AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN dedup > 5 CLEANUP EVERY 30m""");
            execute("""
                    CREATE MATERIALIZED VIEW mv_keep AS (SELECT * FROM base)
                    EXPIRE ROWS KEEP LATEST PARTITION BY cleanup""");
            execute("""
                    CREATE MATERIALIZED VIEW mv_keep_every AS (SELECT * FROM base)
                    EXPIRE ROWS KEEP LATEST PARTITION BY cleanup CLEANUP EVERY 30m""");
            execute("CREATE MATERIALIZED VIEW mv_alter AS (SELECT * FROM base)");
            execute("ALTER MATERIALIZED VIEW mv_alter SET EXPIRE ROWS WHEN dedup > 5");
            drainWalAndMatViewQueues();

            assertQuery("""
                    SELECT view_name, expire_clause, expire_cleanup_every FROM materialized_views()
                    ORDER BY view_name""")
                    .noLeakCheck().returns("""
                            view_name\texpire_clause\texpire_cleanup_every
                            mv_alter\tdedup > 5\t1h
                            mv_keep\tKEEP LATEST PARTITION BY cleanup\t1h
                            mv_keep_every\tKEEP LATEST PARTITION BY cleanup\t30m
                            mv_when\tdedup > 5\t1h
                            mv_when_every\tdedup > 5\t30m
                            """);

            // the policy the boundary words are part of is the policy that runs
            assertQuery("SELECT dedup FROM mv_when ORDER BY dedup")
                    .noLeakCheck().returns("dedup\n1\n");
            assertQuery("SELECT count() c FROM mv_keep")
                    .noRandomAccess().expectSize().noLeakCheck().returns("c\n1\n");
        });
    }

    @Test
    public void testExpireRowsClauseTailErrorPointsAtTheTailToken() throws Exception {
        // DEDUP UPSERT, DEDUP SKIP and WITH start the tail of CREATE TABLE, so each ends an EXPIRE ROWS body in
        // every mode. A materialized view takes neither clause, so its tail rejects the first tail token, at
        // that token: DEDUP is a boundary only before UPSERT or SKIP, and the parser reads that next token
        // to tell, but must not report the error there.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, cleanup BOOLEAN, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String[] clauses = {
                    "WHEN v > 5",
                    // the token after cleanup is not EVERY, so the parser reads that token again, from the
                    // tokens it put back, before it decides about it
                    "WHEN cleanup",
                    "WHEN v > 5 /* comment */",
                    "KEEP LATEST PARTITION BY k",
                    "KEEP HIGHEST ON v PARTITION BY k"
            };
            // the tail, and the token the error names
            final String[][] tails = {
                    {"DEDUP UPSERT KEYS(ts)", "DEDUP"},
                    {"DEDUP SKIP KEYS(ts)", "DEDUP"},
                    {"dedup skip keys(ts)", "dedup"},
                    {"DEDUPLICATE UPSERT KEYS(ts)", "DEDUPLICATE"},
                    {"DEDUP /* comment */ SKIP KEYS(ts)", "DEDUP"},
                    {"WITH maxUncommittedRows = 10", "WITH"}
            };
            for (String clause : clauses) {
                for (String[] tail : tails) {
                    final String head = "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS " + clause + ' ';
                    final String sql = head + tail[0];
                    assertExceptionNoLeakCheck(sql, head.length(), "unexpected token [" + tail[1] + ']');
                    Assert.assertNull(sql, engine.getTableTokenIfExists("mv"));
                }
            }
        });
    }

    @Test
    public void testExpireRowsClauseHandsTheBoundaryTokenToTheTail() throws Exception {
        // The clause body ends at IN VOLUME, and the tail parses that IN VOLUME itself, so the capture has
        // to hand back the boundary token and not the one it read past it. Every mode's body reaches the
        // same tail, so all three spellings are checked. The volume is not configured, so the statement
        // fails either way; what the assertion pins is which half of the clause the parser is looking at.
        // Windows rejects IN VOLUME itself, at the VOLUME keyword, as it does without an EXPIRE ROWS clause.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String[] clauses = {
                    "KEEP LATEST PARTITION BY k",
                    "KEEP HIGHEST ON v PARTITION BY k",
                    "WHEN v < 2.0"
            };
            for (String clause : clauses) {
                final String sql = "CREATE MATERIALIZED VIEW mvv AS (SELECT * FROM base) EXPIRE ROWS "
                        + clause + " IN VOLUME 'vol1'";
                if (Os.isWindows()) {
                    assertExceptionNoLeakCheck(sql, sql.indexOf("VOLUME"), "'in volume' is not supported on Windows");
                } else {
                    assertExceptionNoLeakCheck(sql, sql.indexOf("'vol1'"), "volume alias is not allowed [alias=vol1]");
                }
            }
        });
    }

    @Test
    public void testCreateExpireRowsNonParenSelectRejected() throws Exception {
        // #4 (decision: not supported): EXPIRE ROWS is only reachable when the SELECT is parenthesised.
        // In the non-paren AS form the SELECT parser greedily consumes EXPIRE as a table alias for "base"
        // and then reports the following token (ROWS) as unexpected. The statement is still rejected (the
        // view is not created); supporting the bare form would require the DML parser to stop at EXPIRE.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as select * from base EXPIRE ROWS WHEN v < 2.0",
                    57,
                    "unexpected token [ROWS]"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testAlterMatViewDropExpireUnexpectedTokenRejected() throws Exception {
        // DROP EXPIRE [ROWS] accepts nothing else after it; a trailing token is a clear syntax error, not
        // silently ignored (which could mask a typo intended as a different clause).
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv drop expire foo",
                    39,
                    "unexpected token [foo] while trying to drop row-expiry policy"
            );
            // The policy is untouched.
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                org.junit.Assert.assertNotNull(metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testAlterMatViewDropNonExpireRejected() throws Exception {
        // ALTER MATERIALIZED VIEW ... DROP is only valid as DROP EXPIRE; any other continuation (or none)
        // must report "'expire' expected".
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv drop ttl",
                    32,
                    "'expire' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view mv drop",
                    31,
                    "'expire' expected"
            );
        });
    }

    @Test
    public void testAlterMatViewSetExpireInvalidPredicateRejected() throws Exception {
        // ALTER ... SET EXPIRE validates the predicate by probing it against the (existing) view; an unknown
        // column surfaces as "invalid EXPIRE ROWS predicate" and the policy is not applied.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when no_such < 2.0",
                    48,
                    "invalid EXPIRE ROWS predicate: Invalid column: no_such"
            );
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                org.junit.Assert.assertNull(metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testAlterMatViewSetExpireNonBooleanPredicateRejected() throws Exception {
        // EXPIRE ROWS WHEN requires a boolean expression; a bare numeric column is rejected at ALTER and
        // the view keeps no policy.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when v",
                    48,
                    "invalid EXPIRE ROWS predicate: expected a boolean expression"
            );
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                org.junit.Assert.assertNull(metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testPassthroughFlagMissingFromDefinitionFileReadsFalse() throws Exception {
        // Builds before passthrough views end the _mv extra block before the flag, so the flag must read as false.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();

            final TableToken mvToken = engine.verifyTableName("mv");
            final MatViewDefinition definition = engine.getDependentViewGraph().getViewDefinition(mvToken);
            assertNotNull(definition);
            engine.releaseInactive();

            try (BlockFileReader reader = new BlockFileReader(configuration); Path path = new Path()) {
                path.of(configuration.getDbRoot());
                final int rootLen = path.size();
                final MatViewDefinition withFlag = new MatViewDefinition();
                MatViewDefinition.readFrom(engine, withFlag, reader, path, rootLen, mvToken);
                assertTrue(withFlag.isPassthrough());

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.trimTo(rootLen).concat(mvToken).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
                    AppendableBlock block = writer.append();
                    MatViewDefinition.append(definition, block);
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_MSG_TYPE);
                    block = writer.append();
                    block.putInt(definition.getRefreshLimitHoursOrMonths());
                    block.putInt(definition.getTimerInterval());
                    block.putChar(definition.getTimerUnit());
                    block.putLong(definition.getTimerStartUs());
                    block.putStr(definition.getTimerTimeZone());
                    block.putInt(definition.getPeriodLength());
                    block.putChar(definition.getPeriodLengthUnit());
                    block.putInt(definition.getPeriodDelay());
                    block.putChar(definition.getPeriodDelayUnit());
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_EXTRA_MSG_TYPE);
                    // A block the reader never reaches follows. Its length, 8 + 249 = 0x101, starts with the byte
                    // 0x01, which a read past the extra block's payload would take for a true flag.
                    block = writer.append();
                    for (int i = 0; i < 249; i++) {
                        block.putByte((byte) 0);
                    }
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_EXTRA_MSG_TYPE + 1);
                    writer.commit();
                }

                final MatViewDefinition withoutFlag = new MatViewDefinition();
                MatViewDefinition.readFrom(engine, withoutFlag, reader, path, rootLen, mvToken);
                assertFalse(withoutFlag.isPassthrough());
                assertEquals(definition.getMatViewSql(), withoutFlag.getMatViewSql());
            }
        });
    }

    @Test
    public void testPassthroughFlagPersistedInDefinitionFile() throws Exception {
        // The passthrough flag drives refresh REPLACE_RANGE chunking and the SET EXPIRE advisory for
        // aggregating views, so it must survive a definition reload: assert it via the live graph and by
        // re-reading the _mv definition file from disk after cached objects are released.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            execute("create materialized view agg as (select sym, last(v) v, ts from base sample by 1h) partition by day");
            drainWalAndMatViewQueues();

            final TableToken mvToken = engine.verifyTableName("mv");
            final TableToken aggToken = engine.verifyTableName("agg");
            assertTrue(engine.getDependentViewGraph().getViewDefinition(mvToken).isPassthrough());
            assertFalse(engine.getDependentViewGraph().getViewDefinition(aggToken).isPassthrough());

            engine.releaseInactive();

            try (BlockFileReader reader = new BlockFileReader(configuration); Path path = new Path()) {
                path.of(configuration.getDbRoot());
                final int rootLen = path.size();
                final MatViewDefinition reloadedMv = new MatViewDefinition();
                MatViewDefinition.readFrom(engine, reloadedMv, reader, path, rootLen, mvToken);
                assertTrue("passthrough flag must survive the _mv definition round-trip", reloadedMv.isPassthrough());
                final MatViewDefinition reloadedAgg = new MatViewDefinition();
                MatViewDefinition.readFrom(engine, reloadedAgg, reader, path, rootLen, aggToken);
                assertFalse(reloadedAgg.isPassthrough());
            }

            // The live graph still serves the flag after the release.
            assertTrue(engine.getDependentViewGraph().getViewDefinition(mvToken).isPassthrough());
        });
    }

    @Test
    public void testAlterMatViewSetExpireTrailingTokenRejected() throws Exception {
        // A well-formed clause followed by a stray token (after CLEANUP EVERY here) is a syntax error, so a
        // typo cannot silently persist a truncated policy.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when v < 2.0 cleanup every 1h foo",
                    73,
                    "unexpected token [foo] while trying to set row-expiry policy"
            );
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                org.junit.Assert.assertNull(metadata.getExpiryPredicate());
            }
        });
    }

    @Test
    public void testAlterTableDropExpireRejected() throws Exception {
        // EXPIRE ROWS is materialized-view-only, so ALTER TABLE ... DROP EXPIRE on a plain table must give the
        // specific message rather than a generic one.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "alter table base drop expire",
                    22,
                    "EXPIRE ROWS is only supported on materialized views"
            );
        });
    }

    @Test
    public void testAlterTableSetExpireRejected() throws Exception {
        // Same for ALTER TABLE ... SET EXPIRE on a plain table.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "alter table base set expire rows when v < 2.0",
                    21,
                    "EXPIRE ROWS is only supported on materialized views"
            );
        });
    }

    @Test
    public void testCleanupIntervalTooLargeRejected() throws Exception {
        // A CLEANUP EVERY multiple that overflows when converted to micros must fail cleanly at parse time
        // rather than persisting a garbage (possibly negative) cadence.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 cleanup every 999999999w",
                    91,
                    "cleanup interval is too large"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testCleanupIntervalUnsupportedUnitRejected() throws Exception {
        // CLEANUP EVERY accepts s/m/h/d/w; a month/year unit is a valid stride unit elsewhere but not a
        // cleanup cadence, so it is rejected with the specific message.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 cleanup every 1y",
                    91,
                    "unsupported cleanup interval unit, expected s/m/h/d/w"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testCleanupJobRunSeriallyReclaimsOldPartition() throws Exception {
        // Drive the background job via run() (the discovery sweep) rather than calling cleanupTable directly:
        // runSerially() must find the policied view through the metadata cache and reclaim its wholly-expired
        // non-active partition.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts < '2024-01-02T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            // Read the view so it is hydrated into the metadata cache the discovery sweep scans.
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                assertTrue("discovery sweep should reclaim", job.run(Job.RUNNING_STATUS));
            }
            drainWalAndMatViewQueues();

            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\t2.0
                    C\t3.0
                    """);
        });
    }

    @Test
    public void testEmptyWhenPredicateRejected() throws Exception {
        // WHEN with no predicate text before the next boundary (CLEANUP here) is a syntax error.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when cleanup every 1h",
                    69,
                    "EXPIRE ROWS WHEN predicate is empty"
            );
            org.junit.Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testTtlAndExpireRowsShowCreateRoundTrips() throws Exception {
        // SHOW CREATE renders TTL before EXPIRE ROWS, the order the grammar accepts, so its output re-creates
        // a view that carries both.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) partition by day ttl 3 days expire rows keep 1 highest on v partition by k");
            drainWalAndMatViewQueues();

            sink.clear();
            printSql("show create materialized view mv", sink);
            final String ddl = sink.toString();
            final int ttlPos = ddl.indexOf("TTL 3 DAYS");
            final int expirePos = ddl.indexOf("EXPIRE ROWS KEEP 1 HIGHEST ON v PARTITION BY k");
            assertTrue("expected TTL clause in: " + ddl, ttlPos > -1);
            assertTrue("expected EXPIRE clause in: " + ddl, expirePos > -1);
            assertTrue("TTL must precede EXPIRE ROWS in: " + ddl, ttlPos < expirePos);

            execute(replayShowCreate(ddl, "mv2"));
            drainWalAndMatViewQueues();
            assertTtlKept("mv2", 3);
            assertExpiryPolicy("mv2", "KEEP 1 HIGHEST ON v PARTITION BY k", "1h");
        });
    }

    @Test
    public void testOverflowingThresholdFollowsEngineArithmetic() throws Exception {
        // dateadd() wraps when the offset overflows (questdb/questdb#7980), and a policy applies the
        // wrapped value just as a SELECT or DROP PARTITION WHERE does: 200M days back from 2024-01-01
        // is 38996-08-24, so every row expires. A clock-based threshold is not proven to advance, so
        // cleanup leaves the rows on disk. A constant one is deterministic, so cleanup deletes them.
        assertMemoryLeak(() -> {
            currentMicros = MicrosTimestampDriver.floor("2024-01-05T12:00:00.000000Z");
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')""");
            execute("create materialized view mv as (select * from base) partition by day");
            drainWalAndMatViewQueues();
            assertQuery("select dateadd('d', -200000000, '2024-01-01'::timestamp) t")
                    .expectSize().noLeakCheck().returns("t\n38996-08-24T08:01:49.551616Z\n");

            execute("alter materialized view mv set expire rows when ts < dateadd('d', -200000000, now())");
            drainWalAndMatViewQueues();
            assertQuery("select count() from mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n0\n");
            assertQuery("select expire_enforcement from materialized_views() where view_name = 'mv'")
                    .noRandomAccess().noLeakCheck().returns("expire_enforcement\nFILTER_ONLY\n");
            runCleanup("mv");
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t3\n");

            execute("alter materialized view mv set expire rows when ts < dateadd('d', -200000000, '2024-01-01'::timestamp)");
            drainWalAndMatViewQueues();
            assertQuery("select count() from mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n0\n");
            assertQuery("select expire_enforcement from materialized_views() where view_name = 'mv'")
                    .noRandomAccess().noLeakCheck().returns("expire_enforcement\nFILTER_AND_RECLAIM\n");
            runCleanup("mv");
            // Cleanup never sweeps the active partition, so only 01-03 keeps its row.
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n1\t1\n");
        });
    }

    @Test
    public void testTtlAndScalarPredicateComposeUnderCleanup() throws Exception {
        // Both deletions run against the same view: TTL drops the 01-01 partition, the monotonic WHEN
        // predicate hides everything before 01-04 and cleanup reclaims the 01-03 partition holding it.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) partition by day ttl 3 days expire rows when ts < '2024-01-04T00:00:00.000000Z'");
            drainWalAndMatViewQueues();

            currentMicros = MicrosTimestampDriver.floor("2024-01-05T12:00:00.000000Z");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-03T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-04T00:00:00.000000Z'),
                    ('D', 4.0, '2024-01-05T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            // TTL evicted 01-01; 01-03 is still on disk, hidden by the read filter.
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t3\n");
            assertQuery("select k, v from mv order by k").noLeakCheck().returns("""
                    k\tv
                    C\t3.0
                    D\t4.0
                    """);

            runCleanup("mv");

            // Cleanup reclaims 01-03 and does not resurrect the TTL-evicted 01-01: same rows, less disk.
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
            assertQuery("select k, v from mv order by k").noLeakCheck().returns("""
                    k\tv
                    C\t3.0
                    D\t4.0
                    """);
        });
    }

    @Test
    public void testTtlNarrowsKeepHighestWindow() throws Exception {
        // The reported maximum is the maximum of the TTL window, so it can go down as the window moves.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) partition by day ttl 3 days expire rows keep 1 highest on v partition by k");
            drainWalAndMatViewQueues();

            currentMicros = MicrosTimestampDriver.floor("2024-01-03T12:00:00.000000Z");
            execute("""
                    insert into base values
                    ('A', 9.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 5.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            // Both days are inside the TTL window: the highest value of the view is the 01-01 row.
            assertQuery("select k, v, ts from mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t9.0\t2024-01-01T00:00:00.000000Z
                    """);

            currentMicros = MicrosTimestampDriver.floor("2024-01-05T12:00:00.000000Z");
            execute("insert into base values ('A', 3.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();

            // 01-01 falls out of the TTL window and the view's answer drops to the highest of what stays.
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            assertQuery("select k, v, ts from mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t5.0\t2024-01-03T00:00:00.000000Z
                    """);

            // The base table keeps every row: the narrowing is the view's, and only the view's.
            assertQuery("select k, v, ts from base order by ts").timestamp("ts").expectSize().noLeakCheck().returns("""
                    k\tv\tts
                    A\t9.0\t2024-01-01T00:00:00.000000Z
                    A\t5.0\t2024-01-03T00:00:00.000000Z
                    A\t3.0\t2024-01-05T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testTtlNarrowsKeepLatestWindow() throws Exception {
        // TTL can remove every row of a key, and the key then leaves the "current state per key" view.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) partition by day ttl 2 days expire rows keep latest partition by k");
            drainWalAndMatViewQueues();

            currentMicros = MicrosTimestampDriver.floor("2024-01-02T12:00:00.000000Z");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 3.0, '2024-01-02T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            assertQuery("select k, v, ts from mv order by k").expectSize().noLeakCheck().returns("""
                    k\tv\tts
                    A\t1.0\t2024-01-01T00:00:00.000000Z
                    B\t3.0\t2024-01-02T00:00:00.000000Z
                    """);

            currentMicros = MicrosTimestampDriver.floor("2024-01-04T12:00:00.000000Z");
            execute("insert into base values ('B', 4.0, '2024-01-04T00:00:00.000000Z')");
            drainWalAndMatViewQueues();

            // 01-01 falls out of the TTL window: A had no newer row, so A is gone; B's latest moves on.
            assertQuery("select k, v, ts from mv order by k").expectSize().noLeakCheck().returns("""
                    k\tv\tts
                    B\t4.0\t2024-01-04T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testTtlPreservedByAlterSetExpire() throws Exception {
        // SET EXPIRE rewrites _meta; the TTL stored alongside the policy must survive it, and still evict.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) partition by day ttl 3 days");
            drainWalAndMatViewQueues();

            execute("alter materialized view mv set expire rows keep 1 highest on v partition by k");
            drainWalAndMatViewQueues();

            currentMicros = MicrosTimestampDriver.floor("2024-01-03T12:00:00.000000Z");
            execute("""
                    insert into base values
                    ('A', 9.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 5.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            assertQuery("select k, v, ts from mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t9.0\t2024-01-01T00:00:00.000000Z
                    """);

            currentMicros = MicrosTimestampDriver.floor("2024-01-05T12:00:00.000000Z");
            execute("insert into base values ('A', 3.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();

            assertTtlKept("mv", 3);
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            assertQuery("select k, v, ts from mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t5.0\t2024-01-03T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testTtlSetByAlterPreservesExpirePolicy() throws Exception {
        // SET TTL rewrites _meta too; the EXPIRE ROWS policy encoded there must survive it.
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select * from base) partition by day expire rows keep 1 highest on v partition by k cleanup every 30m");
            drainWalAndMatViewQueues();

            currentMicros = MicrosTimestampDriver.floor("2024-01-03T12:00:00.000000Z");
            execute("""
                    insert into base values
                    ('A', 9.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 5.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            execute("alter materialized view mv set ttl 3 days");
            drainWalAndMatViewQueues();
            assertExpiryPolicy("mv", "KEEP 1 HIGHEST ON v PARTITION BY k", "30m");

            // The new TTL takes effect on the view's next commit, which the next refresh brings.
            currentMicros = MicrosTimestampDriver.floor("2024-01-05T12:00:00.000000Z");
            execute("insert into base values ('A', 3.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();

            assertTtlKept("mv", 3);
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            assertQuery("select k, v, ts from mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t5.0\t2024-01-03T00:00:00.000000Z
                    """);
        });
    }

    private void assertPartitions(String view, String expected) throws Exception {
        assertQuery("select name, numRows from table_partitions('" + view + "') order by name")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    private boolean sweepExpiredRows(String view) {
        final TableToken token = engine.verifyTableName(view);
        final String predicate;
        try (TableMetadata m = engine.getTableMetadata(token)) {
            predicate = m.getExpiryPredicate();
        }
        final boolean isWorkDone;
        try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
            isWorkDone = job.cleanupTable(token, predicate);
        }
        drainWalAndMatViewQueues();
        return isWorkDone;
    }

    private void assertExpiryIntervalScan() {
        final boolean batch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
        TestUtils.assertContains(sink, batch ? "Interval Scan" : "Interval forward scan");
        TestUtils.assertNotContains(sink, batch ? "filter:" : "not (");
    }

    private void assertCachedPlanCompiledDuringPolicyChange(
            String initialExpiryClause,
            String initialExpected,
            String policyChangeSql,
            String expected
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)" + initialExpiryClause);
            drainWalAndMatViewQueues();

            // Warm the cache and prove the policy state from which the ALTER starts.
            if (initialExpiryClause.isEmpty()) {
                assertQuery("SELECT k, v FROM mv ORDER BY k").expectSize().noLeakCheck().returns(initialExpected);
            } else {
                assertQuery("SELECT k, v FROM mv ORDER BY k").noLeakCheck().returns(initialExpected);
            }

            final AtomicReference<Throwable> applyError = new AtomicReference<>();
            final CountDownLatch metadataVersionPublished = new CountDownLatch(1);
            final CountDownLatch resumeCacheHydration = new CountDownLatch(1);
            execute(policyChangeSql);
            TableWriter.setMetadataVersionPublishedBarrier(() -> {
                metadataVersionPublished.countDown();
                try {
                    if (!resumeCacheHydration.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting to resume metadata-cache hydration");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            final Thread applyThread = new Thread(() -> {
                try {
                    drainWalQueue();
                } catch (Throwable th) {
                    applyError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "expire-policy-apply");

            try {
                applyThread.start();
                assertTrue(
                        "ALTER did not publish its metadata version",
                        metadataVersionPublished.await(30, TimeUnit.SECONDS)
                );
                // _meta/_txn now expose V+1 while MetadataCache still contains the previous policy. The factory
                // must not combine that stale policy with V+1 and remain valid after hydration publishes the
                // current policy.
                try (RecordCursorFactory factory = select("SELECT k, v FROM mv ORDER BY k")) {
                    resumeCacheHydration.countDown();
                    applyThread.join(30_000);
                    assertFalse("WAL apply did not finish", applyThread.isAlive());
                    if (applyError.get() != null) {
                        throw new AssertionError("WAL apply failed", applyError.get());
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor(expected, cursor, factory.getMetadata(), true);
                    }
                }
            } finally {
                resumeCacheHydration.countDown();
                TableWriter.setMetadataVersionPublishedBarrier(null);
                applyThread.join(30_000);
            }
        });
    }

    private void assertExpiryPolicy(String viewName, String expectedClause, String expectedCleanupEvery) throws Exception {
        assertQuery("select expire_clause, expire_cleanup_every from tables() where table_name = '" + viewName + "'")
                .noRandomAccess().noLeakCheck().returns("expire_clause\texpire_cleanup_every\n" + expectedClause + "\t" + expectedCleanupEvery + "\n");
    }

    private void assertInsertSelectCompiledDuringPolicyChange(
            String initialExpiryClause,
            String policyChangeSql,
            String expected
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)" + initialExpiryClause);
            execute("CREATE TABLE sink (k SYMBOL, v DOUBLE)");
            drainWalAndMatViewQueues();

            // Warm the cache so the INSERT model captures the current (pre-transition) policy first.
            if (initialExpiryClause.isEmpty()) {
                assertQuery("SELECT k, v FROM mv ORDER BY k").expectSize().noLeakCheck().returns(
                        "k\tv\nA\t1.0\nB\t2.0\nC\t3.0\n"
                );
            } else {
                assertQuery("SELECT k, v FROM mv ORDER BY k").noLeakCheck().returns(
                        "k\tv\nB\t2.0\nC\t3.0\n"
                );
            }

            final AtomicInteger factoryGenerationAttempts = new AtomicInteger();
            final AtomicReference<Throwable> applyError = new AtomicReference<>();
            final CountDownLatch insertModelCompiled = new CountDownLatch(1);
            final CountDownLatch metadataVersionPublished = new CountDownLatch(1);
            final CountDownLatch resumeCacheHydration = new CountDownLatch(1);
            execute(policyChangeSql);
            TableWriter.setMetadataVersionPublishedBarrier(() -> {
                metadataVersionPublished.countDown();
                try {
                    if (!resumeCacheHydration.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting to resume metadata-cache hydration");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });
            SqlCompilerImpl.setInsertSelectFactoryGenerationBarrier(() -> {
                if (factoryGenerationAttempts.getAndIncrement() == 0) {
                    insertModelCompiled.countDown();
                    try {
                        if (!metadataVersionPublished.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting for metadata-version publication");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            });

            final Thread applyThread = new Thread(() -> {
                try {
                    if (!insertModelCompiled.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting for INSERT SELECT model compilation");
                    }
                    drainWalQueue();
                } catch (Throwable th) {
                    applyError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "expire-policy-insert-select-apply");

            try {
                applyThread.start();
                try (
                        SqlCompiler sqlCompiler = engine.getSqlCompiler();
                        InsertOperation insertOperation = sqlCompiler.compile(
                                "INSERT INTO sink SELECT k, v FROM mv ORDER BY k",
                                sqlExecutionContext
                        ).popInsertOperation()
                ) {
                    resumeCacheHydration.countDown();
                    applyThread.join(30_000);
                    assertFalse("WAL apply did not finish", applyThread.isAlive());
                    if (applyError.get() != null) {
                        throw new AssertionError("WAL apply failed", applyError.get());
                    }
                    try (OperationFuture future = insertOperation.execute(sqlExecutionContext)) {
                        future.await();
                    }
                }
                assertEquals("INSERT SELECT must retry after the policy epoch changes", 2, factoryGenerationAttempts.get());
                assertQuery("SELECT k, v FROM sink ORDER BY k").expectSize().noLeakCheck().returns(expected);
            } finally {
                insertModelCompiled.countDown();
                resumeCacheHydration.countDown();
                SqlCompilerImpl.setInsertSelectFactoryGenerationBarrier(null);
                TableWriter.setMetadataVersionPublishedBarrier(null);
                applyThread.join(30_000);
            }
        });
    }

    @Test
    public void testPolicyEncodingEscapesSeparatorInColumnNames() throws Exception {
        Assume.assumeFalse("0x1E and 0x1F are not valid Windows filename characters", Os.isWindows());
        // A quoted identifier accepts every character a file name accepts, including the 0x1F that the
        // policy encoding uses to separate its fields and the 0x1E it escapes with. The encoding escapes
        // those two inside each field, so a column named with either survives the round-trip through
        // _meta. Without the escape the stored policy splits at the embedded character and the view fails
        // to compile with "Invalid column".
        final String keepCol = "v" + (char) 0x1F + "w";  // separator inside a bounded field
        final String escCol = "u" + (char) 0x1E + "Sx";  // the escape char followed by the separator's code
        final String tsCol = "t" + (char) 0x1F + "s";    // separator in the KEEP LATEST "ON <ts>" field
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, \"" + keepCol + "\" DOUBLE, \"" + escCol + "\" DOUBLE, \""
                    + tsCol + "\" TIMESTAMP) TIMESTAMP(\"" + tsCol + "\") PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, 5.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 9.0, 2.0, '2024-01-02T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            // KEEP HIGHEST over a value column whose name carries the separator.
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS KEEP HIGHEST ON \""
                    + keepCol + "\" PARTITION BY k");
            drainWalAndMatViewQueues();
            assertExpireClause("KEEP HIGHEST ON \"" + keepCol + "\" PARTITION BY k");
            assertQuery("SELECT k, \"" + keepCol + "\" FROM mv")
                    .noLeakCheck().returns("k\t" + keepCol + "\nA\t9.0\n");

            // KEEP LOWEST over a column whose name is the escape char followed by the separator's code:
            // decoding it must not turn that pair back into a separator.
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS KEEP LOWEST ON \"" + escCol + "\" PARTITION BY k");
            drainWalAndMatViewQueues();
            assertExpireClause("KEEP LOWEST ON \"" + escCol + "\" PARTITION BY k");
            assertQuery("SELECT k, \"" + escCol + "\" FROM mv")
                    .noLeakCheck().returns("k\t" + escCol + "\nA\t2.0\n");

            // KEEP LATEST ON <ts>, where the designated timestamp carries the separator.
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS KEEP LATEST ON \"" + tsCol + "\" PARTITION BY k");
            drainWalAndMatViewQueues();
            assertExpireClause("KEEP LATEST ON \"" + tsCol + "\" PARTITION BY k");
            assertQuery("SELECT k, \"" + keepCol + "\" FROM mv")
                    .noLeakCheck().expectSize().returns("k\t" + keepCol + "\nA\t9.0\n");

            // SHOW CREATE re-renders the clause, so the policy round-trips through the grammar as well.
            printSql("SHOW CREATE MATERIALIZED VIEW mv");
            TestUtils.assertContains(sink, "EXPIRE ROWS KEEP LATEST ON \"" + tsCol + "\" PARTITION BY k");
        });
    }

    @Test
    public void testViewCompileFinishesOnceThePolicyEpochSettles() throws Exception {
        // Every compile loop re-runs its model when the row-expiry policy epoch moves under it. That the
        // loop then FINISHES is the half no test pinned: the concurrency fuzz accepts "too many row-expiry
        // policy changes" as an outcome, so a retry that could never succeed would still pass it. Here the
        // barrier advances the epoch on exactly the first maxRecompileAttempts attempts - the whole budget -
        // and the attempt after that must compile.
        assertMemoryLeak(() -> {
            final int maxAttempts = configuration.getMaxSqlRecompileAttempts();
            createPolicedViewBase();

            final AtomicInteger attempts = new AtomicInteger();
            SqlCompilerImpl.setViewFactoryGenerationBarrier(() -> {
                if (attempts.getAndIncrement() < maxAttempts) {
                    engine.getMetadataCache().publishExpiryPolicyUpdate();
                }
            });
            try {
                execute("CREATE VIEW v1 AS SELECT k, v FROM mv");
            } finally {
                SqlCompilerImpl.setViewFactoryGenerationBarrier(null);
            }
            assertEquals("the compile must spend the whole budget and then finish", maxAttempts + 1, attempts.get());
            assertNotNull(engine.getTableTokenIfExists("v1"));
            assertQuery("SELECT k, v FROM v1 ORDER BY k").noLeakCheck().returns("k\tv\nB\t9.0\n");

            // ALTER VIEW compiles its SELECT in the same loop
            attempts.set(0);
            SqlCompilerImpl.setViewFactoryGenerationBarrier(() -> {
                if (attempts.getAndIncrement() < maxAttempts) {
                    engine.getMetadataCache().publishExpiryPolicyUpdate();
                }
            });
            try {
                execute("ALTER VIEW v1 AS SELECT v, k FROM mv");
            } finally {
                SqlCompilerImpl.setViewFactoryGenerationBarrier(null);
            }
            assertEquals("ALTER VIEW must spend the whole budget and then finish", maxAttempts + 1, attempts.get());
            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM v1").noLeakCheck().returns("v\tk\n9.0\tB\n");
        });
    }

    @Test
    public void testViewCompileGivesUpWhenThePolicyEpochNeverSettles() throws Exception {
        // The other half of the same contract: the retry is bounded. Churn that never stops ends in a plain
        // error after the budget rather than looping forever, and leaves no view behind.
        assertMemoryLeak(() -> {
            final int maxAttempts = configuration.getMaxSqlRecompileAttempts();
            createPolicedViewBase();

            final AtomicInteger attempts = new AtomicInteger();
            SqlCompilerImpl.setViewFactoryGenerationBarrier(() -> {
                attempts.getAndIncrement();
                engine.getMetadataCache().publishExpiryPolicyUpdate();
            });
            try {
                execute("CREATE VIEW v1 AS SELECT k, v FROM mv");
                Assert.fail("expected the retry budget to run out");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "too many row-expiry policy changes during view compilation");
            } finally {
                SqlCompilerImpl.setViewFactoryGenerationBarrier(null);
            }
            assertEquals("the loop must stop after the budget, not spin", maxAttempts + 1, attempts.get());
            assertNull(engine.getTableTokenIfExists("v1"));

            // nor does ALTER VIEW, which keeps the definition the view has
            execute("CREATE VIEW v1 AS SELECT k, v FROM mv");
            attempts.set(0);
            SqlCompilerImpl.setViewFactoryGenerationBarrier(() -> {
                attempts.getAndIncrement();
                engine.getMetadataCache().publishExpiryPolicyUpdate();
            });
            try {
                execute("ALTER VIEW v1 AS SELECT v, k FROM mv");
                Assert.fail("expected the retry budget of ALTER VIEW to run out");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "too many row-expiry policy changes during view compilation");
            } finally {
                SqlCompilerImpl.setViewFactoryGenerationBarrier(null);
            }
            assertEquals("ALTER VIEW must stop after the budget, not spin", maxAttempts + 1, attempts.get());
            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM v1").noLeakCheck().returns("k\tv\nB\t9.0\n");
        });
    }

    @Test
    public void testAlterViewCompiledAgainWhenThePolicyEpochMovesAsTheViewIsRecorded() throws Exception {
        // A policy change that lands as ALTER VIEW checks its permission, after the compile, makes ALTER VIEW compile
        // the SELECT once more and record the view again, under the policy in force.
        assertMemoryLeak(() -> {
            createPolicedViewBase();
            execute("CREATE VIEW v1 AS SELECT k, v FROM mv");
            drainWalAndMatViewQueues();
            final AtomicInteger generationCount = new AtomicInteger();
            final AtomicInteger alterCheckCount = new AtomicInteger();
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeAlterView(TableToken tableToken) {
                    if (alterCheckCount.getAndIncrement() == 0) {
                        engine.getMetadataCache().publishExpiryPolicyUpdate();
                    }
                }
            };
            SqlCompilerImpl.setViewFactoryGenerationBarrier(generationCount::incrementAndGet);
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext)) {
                execute("ALTER VIEW v1 AS SELECT v, k FROM mv", context);
            } finally {
                SqlCompilerImpl.setViewFactoryGenerationBarrier(null);
            }
            assertEquals(2, generationCount.get());
            assertEquals(2, alterCheckCount.get());
            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM v1").noLeakCheck().returns("v\tk\n9.0\tB\n");
        });
    }

    @Test
    public void testViewDefinitionCompiledAgainReportsErrorsAtTheirPositionInTheStatement() throws Exception {
        // The compile of the SELECT that CREATE VIEW runs again, when the policy epoch moves as it records the view,
        // checks the views the SELECT expanded and reports an error at its position in the statement, as the first
        // compile and ALTER VIEW do. The barrier alters iv as that compile generates its plan, which finds iv out of
        // date, so the compile runs again and finds no column v in iv.
        assertMemoryLeak(() -> {
            createPolicedViewBase();
            execute("CREATE VIEW iv AS (SELECT k, v FROM mv)");
            drainWalAndMatViewQueues();
            final AtomicInteger generationCount = new AtomicInteger();
            final AtomicBoolean isPublished = new AtomicBoolean();
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeViewCreate() {
                    if (isPublished.compareAndSet(false, true)) {
                        engine.getMetadataCache().publishExpiryPolicyUpdate();
                    }
                }
            };
            SqlCompilerImpl.setViewFactoryGenerationBarrier(() -> {
                if (generationCount.incrementAndGet() == 2) {
                    try {
                        execute("ALTER VIEW iv AS (SELECT k FROM mv)");
                    } catch (SqlException e) {
                        throw new AssertionError(e);
                    }
                }
            });
            final String ddl = "CREATE VIEW v1 AS SELECT k, v FROM iv";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext)) {
                execute(ddl, context);
                Assert.fail("expected the compile after the epoch moved to find no column v in iv");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: v");
                assertEquals(ddl.indexOf(", v") + 2, e.getPosition());
            } finally {
                SqlCompilerImpl.setViewFactoryGenerationBarrier(null);
            }
            Assert.assertTrue(isPublished.get());
            // the two compiles of CREATE VIEW, and that of ALTER VIEW
            assertEquals(3, generationCount.get());
        });
    }

    @Test
    public void testViewDefinitionCompiledAgainWhenThePolicyEpochMovesAsTheViewIsRecorded() throws Exception {
        // A policy change that lands after the compile, while CREATE VIEW records the view, makes CREATE VIEW compile
        // the SELECT once more for the definition the view keeps, under the policy in force: that compile reads mv
        // again, and the view reads what the policy keeps. Each compile of the SELECT borrows two readers of mv:
        // binding acquires the table, and PlanTables.refresh() reads its facts again before generation. The JIT
        // compiler serializes the filter that applies the policy without opening a cursor of the scan.
        assertMemoryLeak(() -> {
            createPolicedViewBase();
            assertEquals(2, createViewReadingMv("CREATE VIEW v0 AS SELECT k, v FROM mv", false));
            assertEquals(4, createViewReadingMv("CREATE VIEW v1 AS SELECT k, v FROM mv", true));
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet columns = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v1")).getDependencies().get("mv");
            assertEquals(2, columns.size());
            Assert.assertTrue(columns.contains("k") && columns.contains("v"));
            assertQuery("SELECT k, v FROM v1 ORDER BY k").noLeakCheck().returns("k\tv\nB\t9.0\n");
        });
    }

    @Test
    public void testViewExecutionModelRecordsCreateViewDependencies() throws Exception {
        // A view definition stored outside CREATE VIEW - the dependent-view refresh after a policy change,
        // and Enterprise's in-place replacement of a system view - must grant the view the authority CREATE
        // VIEW grants. Each shape below records something that only one of the parsed and optimised models
        // shows: the "*" wildcard, the column a policy's read filter adds, and columns an aliased join
        // reads inside a CTE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t (k SYMBOL, x INT, status SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();
            final String[] viewSqls = {
                    "SELECT * FROM t",
                    "SELECT k FROM mv",
                    """
                    WITH
                      latest AS (
                        SELECT ts, k, status FROM (
                          SELECT e.ts, l.k, e.status FROM t e JOIN mv l ON (k)
                        ) LATEST ON ts PARTITION BY k
                      )
                    SELECT k FROM latest WHERE status = 'A'
                    """
            };
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            for (int i = 0; i < viewSqls.length; i++) {
                final String viewName = "v" + i;
                execute("CREATE VIEW " + viewName + " AS (" + viewSqls[i] + ")");
                final TableToken viewToken = engine.verifyTableName(viewName);
                final String created = sortedDependencies(engine.getViewGraph().getViewDefinition(viewToken).getDependencies());
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final ExecutionModel model = compiler.generateViewExecutionModel(viewSqls[i], sqlExecutionContext, dependencies);
                    Misc.free(SqlUtil.generateFactory(compiler, model, sqlExecutionContext));
                }
                assertEquals(viewSqls[i], created, sortedDependencies(dependencies));
            }
            // The "*" of v0 lets the view cover columns added to t later, and lends every column of t, so t
            // lists no other column. v1 and v2 read mv through the policy's synthetic
            // "SELECT * FROM mv WHERE ...", which adds the policy column v. That wildcard sits under a SELECT
            // list that names the columns it keeps, so the views read only those of mv, and no "*".
            assertDependencies("v0", "{t=[*]}");
            assertDependencies("v1", "{mv=[k, v]}");
            assertDependencies("v2", "{mv=[k, v], t=[k, status, ts]}");
        });
    }

    private void assertExpireClause(String expected) throws Exception {
        assertQuery("SELECT expire_clause FROM materialized_views() WHERE view_name = 'mv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("expire_clause\n" + expected + "\n");
    }

    // Asserts that the keep-filter reached the plan as the NOT a read binds, never as the inverted
    // comparison, and that the query returns the rows the un-inverted filter keeps.
    private void assertKeepFilterSurvives(String sql, String expected) throws Exception {
        assertKeepFilterSurvives(sql, null, expected);
    }

    // timestampColumn names the result's designated timestamp, or is null when the result carries none.
    private void assertKeepFilterSurvives(String sql, String timestampColumn, String expected) throws Exception {
        printSql("explain " + sql);
        final String plan = sink.toString();
        // BATCH prints uppercase NOT and spaced comparisons (v >= 2.0), whereas LEGACY prints not (...) and v>=2.0.
        final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
        TestUtils.assertContains(plan, isBatch ? "NOT " : "not (");
        Assert.assertFalse(plan, plan.contains(isBatch ? "v >= 2.0" : "v>=2.0"));
        if (timestampColumn != null) {
            assertQuery(sql).timestamp(timestampColumn).noRandomAccess().noLeakCheck().returns(expected);
        } else {
            assertQuery(sql).noLeakCheck().returns(expected);
        }
    }

    // Compiles and runs an ALTER ... SET EXPIRE ROWS, counting in checkBorrows the readers the policy check
    // borrows for the view. Each attempt of the check borrows one to generate the probe's factory and one to
    // open its cursor. The first staleOpens cursor opens fail with TableReferenceOutOfDateException, as they do
    // when a change to the view applies between the two. The ALTER goes through compile() rather than
    // engine.execute(), which retries that exception on its own and would hide a check that does not.
    private static void alterMatViewWithStaleCheck(String sql, int staleOpens, AtomicInteger checkBorrows) throws Exception {
        try (
                SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                    @Override
                    public TableReader getReader(TableToken tableToken, long version) {
                        // Only the check reads the view without its policy, so the token matches only inside it.
                        if (tableToken.equals(getExpiryRawReadTable())) {
                            final int borrow = checkBorrows.incrementAndGet();
                            if (borrow % 2 == 0 && borrow / 2 <= staleOpens) {
                                throw TableReferenceOutOfDateException.of(tableToken.getTableName());
                            }
                        }
                        return super.getReader(tableToken, version);
                    }
                }.with(AllowAllSecurityContext.INSTANCE);
                SqlCompiler compiler = engine.getSqlCompiler()
        ) {
            try (OperationFuture future = compiler.compile(sql, context).execute(context, null, false)) {
                future.await();
            }
        }
    }

    // Runs a CREATE VIEW and returns how many readers of mv it borrowed. With isPolicyChanged, the view's creation
    // publishes a row-expiry policy change as the statement records the view, after it compiled the view's query, as a
    // concurrent SET EXPIRE on another view does.
    private static int createViewReadingMv(String ddl, boolean isPolicyChanged) throws Exception {
        final AtomicInteger readerBorrows = new AtomicInteger();
        final AtomicBoolean isPublished = new AtomicBoolean(!isPolicyChanged);
        final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
            @Override
            public void authorizeViewCreate() {
                if (isPublished.compareAndSet(false, true)) {
                    engine.getMetadataCache().publishExpiryPolicyUpdate();
                }
            }
        };
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
            @Override
            public TableReader getReader(TableToken tableToken, long version) {
                onBorrow(tableToken);
                return super.getReader(tableToken, version);
            }

            @Override
            public TableReader getReader(TableToken tableToken) {
                onBorrow(tableToken);
                return super.getReader(tableToken);
            }

            private void onBorrow(TableToken tableToken) {
                if (tableToken.getTableName().equals("mv")) {
                    readerBorrows.incrementAndGet();
                }
            }
        }.with(securityContext)) {
            execute(ddl, context);
        }
        Assert.assertTrue(isPublished.get());
        return readerBorrows.get();
    }

    // Runs a CREATE MATERIALIZED VIEW and returns how many base table readers it borrowed while compiling the
    // view's query. With isRetryForced, the first such borrow publishes a row-expiry policy change, as a
    // concurrent SET EXPIRE on another view does, so the CREATE compiles the query again on a second pass and
    // borrows more readers than a CREATE that runs once.
    private static int createMatView(String ddl, boolean isRetryForced) throws Exception {
        final AtomicInteger readerBorrows = new AtomicInteger();
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
            @Override
            public TableReader getReader(TableToken tableToken, long version) {
                onBorrow(tableToken);
                return super.getReader(tableToken, version);
            }

            @Override
            public TableReader getReader(TableToken tableToken) {
                onBorrow(tableToken);
                return super.getReader(tableToken);
            }

            private void onBorrow(TableToken tableToken) {
                // REJECT mode is on only while the CREATE compiles the view's query.
                if (getExpiryReadPolicy() == ExpiryReadPolicy.REJECT
                        && !tableToken.isMatView()
                        && readerBorrows.getAndIncrement() == 0
                        && isRetryForced) {
                    engine.getMetadataCache().publishExpiryPolicyUpdate();
                }
            }
        }.with(AllowAllSecurityContext.INSTANCE)) {
            execute(ddl, context);
        }
        return readerBorrows.get();
    }

    // Base table for the NOT BETWEEN refresh tests: three rows in the 12:00 hour and one at 13:02.
    private static void createBasePriceWithRows() throws Exception {
        execute("CREATE TABLE base_price (sym VARCHAR, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base_price VALUES
                ('gbpusd', 1.320, '2024-09-10T12:01'),
                ('gbpusd', 1.323, '2024-09-10T12:02'),
                ('jpyusd', 103.21, '2024-09-10T12:02'),
                ('gbpusd', 1.321, '2024-09-10T13:02')""");
        drainWalAndMatViewQueues();
    }

    // Base table plus a policied passthrough mat view "mv" whose keep-set is the single row B/9.0.
    private void createPolicedViewBase() throws Exception {
        execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                ('B', 9.0, '2024-01-02T00:00:00.000000Z')""");
        drainWalAndMatViewQueues();
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 5.0");
        drainWalAndMatViewQueues();
        assertQuery("SELECT k, v FROM mv ORDER BY k").noLeakCheck().returns("k\tv\nB\t9.0\n");
    }

    // Base table plus a policied passthrough mat view "mv" over a value column that holds a NULL: row A
    // expires, row B has a NULL v and is kept, row C is kept.
    private void assertSampleByCursor(String view, String expected) throws Exception {
        assertQuery("SELECT ts, count() c FROM " + view + " SAMPLE BY 1d")
                .noLeakCheck().timestamp("ts").noRandomAccess()
                .withPlanContaining("Sample By")
                .withBatchPlanContaining("Sample By")
                .returns(expected);
    }

    private static void createSampleByPolicyFixture(TestTimestampType timestampType) throws Exception {
        execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                ('A', 3.0, '2024-01-01T12:00:00.000000Z'),
                ('B', -1.0, '2024-01-02T00:00:00.000000Z'),
                ('B', 5.0, '2024-01-03T00:00:00.000000Z'),
                ('A', null, '2024-01-04T00:00:00.000000Z')""");
        drainWalQueue();
    }

    private void createValuePolicyView() throws Exception {
        execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                ('B', null, '2024-01-02T00:00:00.000000Z'),
                ('C', 9.0, '2024-01-03T00:00:00.000000Z')""");
        drainWalAndMatViewQueues();
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
        drainWalAndMatViewQueues();
    }

    /**
     * The filter line of a plan.
     */
    private static String filterOf(String explain) throws SqlException {
        printSql(explain);
        final String plan = sink.toString();
        final int start = plan.indexOf("filter: ");
        assertTrue(plan, start >= 0);
        return plan.substring(start, plan.indexOf('\n', start));
    }

    /**
     * Whether a query keeps row {@code k} of {@code base}, as a view whose policy is the predicate keeps it. The
     * query evaluates the predicate in its projection, so over that row alone.
     */
    private static boolean isKeptByQuery(String predicate, int k) throws SqlException {
        try (
                RecordCursorFactory factory = select("SELECT NOT (" + predicate + ") FROM base WHERE k = " + k);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            assertTrue(cursor.hasNext());
            final boolean isKept = cursor.getRecord().getBool(0);
            assertFalse(cursor.hasNext());
            return isKept;
        }
    }

    // Asserts that a view is everything a CREATE pass decides about the expected view, but for the view's own name:
    // the DDL, every column's type and index (type, capacity, INCLUDE list), partitioning, the stored SQL and the
    // rows. The expected view's output, with its name changed, is the oracle.
    private void assertSameMatView(String definition, String expectedViewName, String viewName) throws Exception {
        final String[] catalogueQueries = {
                "SHOW CREATE MATERIALIZED VIEW %s",
                "SELECT * FROM table_columns('%s')",
                "SELECT partitionBy, designatedTimestamp FROM tables() WHERE table_name = '%s'",
                "SELECT view_sql FROM materialized_views() WHERE view_name = '%s'",
        };
        try {
            for (String query : catalogueQueries) {
                printSql(query.formatted(expectedViewName));
                assertQuery(query.formatted(viewName))
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(sink.toString().replace(expectedViewName, viewName));
            }
            printSql("SELECT * FROM " + expectedViewName);
            assertQuery("SELECT * FROM " + viewName).noLeakCheck().timestamp("ts").expectSize().returns(sink.toString());
        } catch (AssertionError e) {
            throw new AssertionError(definition, e);
        }
    }

    private void assertTtlKept(String viewName, int expectedDays) {
        try (TableMetadata m = engine.getTableMetadata(engine.verifyTableName(viewName))) {
            assertEquals(expectedDays * 24, m.getTtlHoursOrMonths());
        }
    }

    private void assertViewCompiledDuringPolicyChange(
            String initialExpiryClause,
            String initialViewSql,
            String policyChangeSql,
            String viewSql,
            String expected,
            String expectedPolicyColumn,
            String stalePolicyColumn
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)" + initialExpiryClause);
            drainWalAndMatViewQueues();
            if (initialViewSql != null) {
                execute(initialViewSql);
                drainWalAndViewQueues();
            }

            if (initialExpiryClause.isEmpty()) {
                assertQuery("SELECT k FROM mv ORDER BY k").expectSize().noLeakCheck().returns("k\nA\nB\nC\n");
            } else {
                assertQuery("SELECT k FROM mv ORDER BY k").noLeakCheck().returns("k\nB\nC\n");
            }

            final AtomicInteger factoryGenerationAttempts = new AtomicInteger();
            final AtomicReference<Throwable> applyError = new AtomicReference<>();
            final CountDownLatch metadataVersionPublished = new CountDownLatch(1);
            final CountDownLatch resumeCacheHydration = new CountDownLatch(1);
            final CountDownLatch viewModelCompiled = new CountDownLatch(1);
            execute(policyChangeSql);
            TableWriter.setMetadataVersionPublishedBarrier(() -> {
                metadataVersionPublished.countDown();
                try {
                    if (!resumeCacheHydration.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting to resume metadata-cache hydration");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });
            SqlCompilerImpl.setViewFactoryGenerationBarrier(() -> {
                if (factoryGenerationAttempts.getAndIncrement() == 0) {
                    viewModelCompiled.countDown();
                    try {
                        if (!metadataVersionPublished.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting for metadata-version publication");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            });

            final Thread applyThread = new Thread(() -> {
                try {
                    if (!viewModelCompiled.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting for view model compilation");
                    }
                    drainWalQueue();
                } catch (Throwable th) {
                    applyError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "expire-policy-view-apply");

            try {
                applyThread.start();
                execute(viewSql);
                resumeCacheHydration.countDown();
                applyThread.join(30_000);
                assertFalse("WAL apply did not finish", applyThread.isAlive());
                if (applyError.get() != null) {
                    throw new AssertionError("WAL apply failed", applyError.get());
                }
                assertEquals("view compilation must retry after the policy epoch changes", 2, factoryGenerationAttempts.get());
                final TableToken viewToken = engine.getTableTokenIfExists("v1");
                assertNotNull(viewToken);
                final ViewDefinition viewDefinition = engine.getViewGraph().getViewDefinition(viewToken);
                assertNotNull(viewDefinition);
                final LowerCaseCharSequenceHashSet columns = viewDefinition.getDependencies().get("mv");
                assertNotNull(columns);
                assertTrue(columns.contains("k"));
                if (expectedPolicyColumn != null) {
                    assertTrue(columns.contains(expectedPolicyColumn));
                }
                assertFalse(columns.contains(stalePolicyColumn));
                if (expectedPolicyColumn == null) {
                    assertQuery("SELECT * FROM v1 ORDER BY k").expectSize().noLeakCheck().returns(expected);
                } else {
                    assertQuery("SELECT * FROM v1 ORDER BY k").noLeakCheck().returns(expected);
                }
            } finally {
                viewModelCompiled.countDown();
                resumeCacheHydration.countDown();
                SqlCompilerImpl.setViewFactoryGenerationBarrier(null);
                TableWriter.setMetadataVersionPublishedBarrier(null);
                applyThread.join(30_000);
            }
        });
    }

    private static void assertDependencies(String viewName, String expected) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        assertEquals(viewName, expected, sortedDependencies(engine.getViewGraph().getViewDefinition(viewToken).getDependencies()));
    }

    private static String sortedDependencies(LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies) {
        final TreeMap<String, TreeSet<String>> sorted = new TreeMap<>();
        final ObjList<CharSequence> tables = dependencies.keys();
        for (int i = 0, n = tables.size(); i < n; i++) {
            final TreeSet<String> columns = new TreeSet<>();
            final LowerCaseCharSequenceHashSet columnSet = dependencies.get(tables.getQuick(i));
            for (int j = 0, m = columnSet.getKeyCount(); j < m; j++) {
                final CharSequence column = columnSet.getKey(j);
                if (column != null) {
                    columns.add(column.toString());
                }
            }
            sorted.put(tables.getQuick(i).toString(), columns);
        }
        return sorted.toString();
    }

    private void runCleanup(String viewName) throws Exception {
        final TableToken token = engine.verifyTableName(viewName);
        final String predicate;
        try (TableMetadata m = engine.getTableMetadata(token)) {
            predicate = m.getExpiryPredicate();
        }
        try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
            job.cleanupTable(token, predicate);
        }
        drainWalAndMatViewQueues();
    }

    // A scalar EXPIRE ROWS policy binds as a filter over the scan, so a LATEST ON over the read is a direct
    // read of the table, with its designated timestamp and its timestamp ordering - so SAMPLE BY and ASOF JOIN
    // above the LATEST ON compile and read correctly. LatestByLightRecordCursorFactory would emit one row per
    // partition key in map-insertion order and publish no designated timestamp.
    // The key here is deliberately NOT indexed: the direct read must not depend on an index for this.
    @Test
    public void testScalarPoliciedViewCarriesDesignatedTimestampThroughLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 7.0, '2024-01-02T00:00:00.000000Z'),
                    ('B', 9.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            // v = 1.0 is expired, so the latest kept row per key is A -> 7.0 @ 01-02, B -> 9.0 @ 01-03.
            assertQuery("select k, v, ts from mv latest on ts partition by k order by k")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            k\tv\tts
                            A\t7.0\t2024-01-02T00:00:00.000000Z
                            B\t9.0\t2024-01-03T00:00:00.000000Z
                            """);

            // SAMPLE BY above the LATEST ON needs the designated timestamp.
            assertQuery("select ts, count() c from (select * from mv latest on ts partition by k) sample by 1d")
                    .noRandomAccess()
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns("""
                            ts\tc
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-03T00:00:00.000000Z\t1
                            """);

            // ASOF JOIN above the LATEST ON needs it too.
            execute("create table probe (k symbol, p double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into probe values ('A', 100.0, '2024-01-05T00:00:00.000000Z'),('B', 200.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("select p.k, p.p, l.v from probe p asof join (select * from mv latest on ts partition by k) l on (k) order by p.k")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            k\tp\tv
                            A\t100.0\t7.0
                            B\t200.0\t9.0
                            """);
        });
    }

    // Known limitation. The relative and window policies read through a LATEST ON of their own or a projection
    // over a window function, so a LATEST ON above them reads a derived cursor through LatestBy light, which carries no designated timestamp. Reading
    // such a view directly works; only a timestamp-requiring operator ABOVE a LATEST ON of it is refused.
    // Refusing is the correct outcome while the base is unordered - advertising a timestamp over
    // key-ordered rows would give silently wrong SAMPLE BY buckets. Update this test if those reads
    // change to publish a timestamp.
    @Test
    public void testRelativePoliciedViewRejectsTimestampOperatorAboveLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base2 (k symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base2 values ('A', 1.0, '2024-01-01T00:00:00.000000Z'),('A', 3.0, '2024-01-02T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("create materialized view mv2 as (select * from base2) EXPIRE ROWS KEEP HIGHEST ON v partition by k");
            drainWalAndMatViewQueues();

            // Reading the view, and a SAMPLE BY directly over it, both work.
            assertQuery("select k, v from mv2").noLeakCheck().returns("k\tv\nA\t3.0\n");
            assertQuery("select ts, count() c from mv2 sample by 1d")
                    .noRandomAccess().timestamp("ts").noLeakCheck()
                    .returns("ts\tc\n2024-01-02T00:00:00.000000Z\t1\n");

            // SAMPLE BY above a LATEST ON of it is refused, because LatestBy light has no timestamp.
            assertExceptionNoLeakCheck(
                    "select ts, count() from (select * from mv2 latest on ts partition by k) sample by 1d",
                    25,
                    "TIMESTAMP column is required but not provided"
            );
        });
    }

    private static void awaitOrThrow(CountDownLatch latch, String what) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting to " + what);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    // Turns SHOW CREATE MATERIALIZED VIEW output into an executable statement for another view name.
    private static String replayShowCreate(String showCreateOutput, String newName) {
        final int start = showCreateOutput.indexOf("CREATE MATERIALIZED VIEW");
        assertTrue("no CREATE statement in: " + showCreateOutput, start > -1);
        return showCreateOutput.substring(start).replace("'mv'", "'" + newName + "'");
    }

    // Replays SET EXPIRE ROWS WHEN <predicate> on view mv as the WAL apply job does: it compiles the statement in a
    // WAL apply context, which validates nothing, and applies the operation to the view's writer.
    private static void replaySetExpireAsWalApply(String predicate) throws Exception {
        try (
                SqlExecutionContextImpl walApplyContext = new SqlExecutionContextImpl(engine, 1) {
                    @Override
                    public boolean isWalApplication() {
                        return true;
                    }
                }.with(AllowAllSecurityContext.INSTANCE);
                SqlCompiler compiler = engine.getSqlCompiler();
                AlterOperation alter = compiler.compile("alter materialized view mv set expire rows when " + predicate, walApplyContext)
                        .getAlterOperation();
                TableWriter writer = getWriter("mv")
        ) {
            alter.withContext(walApplyContext);
            writer.apply(alter, true);
        }
    }
}
