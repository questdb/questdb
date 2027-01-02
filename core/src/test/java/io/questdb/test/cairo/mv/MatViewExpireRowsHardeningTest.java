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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.MetadataCacheWriter;
import io.questdb.cairo.RowExpiryCleanupJob;
import io.questdb.cairo.RowExpiryUtil;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewRefreshTask;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.pool.AbstractMultiTenantPool;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.ExpiryPolicyVersionChangedException;
import io.questdb.griffin.ExpiryReadPolicy;
import io.questdb.griffin.ExpiryValidationResult;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.ops.CreateMatViewOperation;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Hardening tests for the EXPIRE ROWS feature, covering the level-3-review fixes:
 * <ul>
 *     <li><b>Monotonicity gate</b> — physical cleanup is SKIPPED for a non-monotonic policy (e.g.
 *         {@code ts > now()}, which un-expires rows as time advances), so it can never physically delete a
 *         row a later read would show. The read filter stays authoritative for visibility. Clock-free and
 *         {@code ts < now()}-style (monotonic) policies still reclaim.</li>
 *     <li><b>Materialization guard</b> — materialized and live view compilation rejects a source materialized
 *         view with an active policy, while {@code SET EXPIRE} remains dependency-independent and later
 *         refreshes invalidate canonically.</li>
 *     <li><b>DROP EXPIRE [ROWS]</b> — both spellings are accepted.</li>
 *     <li><b>Read vs cleanup boundary agreement</b> — for {@code ts < now()} the row exactly at the frozen
 *         {@code now()} boundary is kept by both the read filter and the cleanup classifier.</li>
 * </ul>
 */
public class MatViewExpireRowsHardeningTest extends AbstractCairoTest {

    private static final long DEC_25 = 1_703_462_400_000_000L; // 2023-12-25T00:00:00Z
    private static final long FEB_10 = 1_707_523_200_000_000L; // 2024-02-10T00:00:00Z
    private static final long JAN_10 = 1_704_844_800_000_000L; // 2024-01-10T00:00:00Z
    private static final long JAN_15_01 = 1_705_280_400_000_000L; // 2024-01-15T01:00:00Z
    private static final long JAN_15_07 = 1_705_302_000_000_000L; // 2024-01-15T07:00:00Z
    private static final long JAN_25 = 1_706_140_800_000_000L; // 2024-01-25T00:00:00Z
    private static final long MAR_01 = 1_709_251_200_000_000L; // 2024-03-01T00:00:00Z

    // Some tests put a hook function into a policy that has to reclaim. Hook functions are not on the
    // row-only list, so without these registrations their policies would only filter.
    @BeforeClass
    public static void registerHookFunctions() {
        SqlCompilerImpl.addExpiryRowOnlyFunctionForTesting("alloc_tracked");
        SqlCompilerImpl.addExpiryRowOnlyFunctionForTesting("test_fault");
        SqlCompilerImpl.addExpiryRowOnlyFunctionForTesting("test_latched_counter");
    }

    @AfterClass
    public static void unregisterHookFunctions() {
        SqlCompilerImpl.removeExpiryRowOnlyFunctionForTesting("alloc_tracked");
        SqlCompilerImpl.removeExpiryRowOnlyFunctionForTesting("test_fault");
        SqlCompilerImpl.removeExpiryRowOnlyFunctionForTesting("test_latched_counter");
    }

    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
    }

    @After
    @Override
    public void tearDown() throws Exception {
        // The sequencer barrier seam self-clears only when a fenced commit consumes it; a test that returns
        // before its conditional commit would otherwise leave it armed for the next test on the shared engine.
        if (engine != null) {
            engine.getTableSequencerAPI().setTestNextTxnIfLastTxnBarrier(null);
        }
        super.tearDown();
    }

    @Test
    public void testClockAndRandomThresholdCleanupSkipped() throws Exception {
        assertMemoryLeak(() -> {
            // A pre-epoch clock makes `now() - now()*2` a positive post-epoch threshold. This decreasing
            // transform is not monotonic: cleanup must classify it non-monotonic and reclaim nothing, since
            // treating it as monotonic would physically drop the first two partitions.
            setCurrentMicros(-864_000_000_000L); // 1969-12-22, threshold of decreasing transform = 1970-01-11
            execute("CREATE TABLE base (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1.0, '1970-01-02T00:00:00.000000Z'),
                    (2.0, '1970-01-05T00:00:00.000000Z'),
                    (3.0, '1970-02-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            assertMixedClockCleanupSkipped("mv_direct", "ts < now() + rnd_long()");
            assertMixedClockCleanupSkipped("mv_nested", "ts < dateadd('u', rnd_int(), now())");
            assertMixedClockCleanupSkipped("mv_decreasing", "ts < now() - (now()::long * 2)");
            assertMixedClockCleanupSkipped("mv_nested_decreasing", "ts < (now() - (now()::long * 2)) - 1_000_000L");
        });
    }

    @Test
    public void testCleanupUsesPolicyDeadlinesAndAuthoritativeSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("CREATE TABLE base (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES (1.0, '2024-01-01T00:00:00.000000Z'),
                    (2.0, '2024-01-02T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN v < 0 CLEANUP EVERY 1h""");
            drainWalAndMatViewQueues();
            engine.getMetadataCache().hydrateAllTables();

            final TableToken token = engine.verifyTableName("mv");
            Assert.assertTrue(engine.getMetadataCache().mayTableHaveExpiryPolicy(token));
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.runNow());
                Assert.assertEquals(1, job.getPolicyDiscoveryCount());
                Assert.assertFalse(job.runNow());
                Assert.assertEquals("unchanged policy version and future deadline avoid discovery",
                        1, job.getPolicyDiscoveryCount());

                execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
                drainWalAndMatViewQueues();
                Assert.assertFalse(engine.getMetadataCache().mayTableHaveExpiryPolicy(token));
                Assert.assertFalse(engine.getMetadataCache().mayHaveExpiryPolicy());
                Assert.assertFalse(job.runNow());
                Assert.assertEquals("policy publication invalidates the deadline immediately",
                        1, job.getPolicyDiscoveryCount());
            }
        });
    }

    @Test
    public void testClearCacheKeepsExpiryGateOpenUntilRehydration() throws Exception {
        // clearCache() empties the expiry-policy snapshot AND resets fullyHydrated, so the global and
        // per-table expiry gates fall back to their conservative "open while not fully hydrated" answer
        // until the cache re-hydrates. Regression guard: were the fullyHydrated reset dropped, an
        // already-hydrated cache would keep fullyHydrated == true while the snapshot is empty, so
        // mayHaveExpiryPolicy() would read !true || 0 > 0 == false -- every read would then skip the
        // expiry filter and expose expired rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2");
            drainWalAndMatViewQueues();

            // Fully hydrate so the policy is in the snapshot and fullyHydrated latches true.
            engine.getMetadataCache().hydrateAllTables();
            final TableToken token = engine.verifyTableName("mv");
            Assert.assertTrue(engine.getMetadataCache().mayHaveExpiryPolicy());
            Assert.assertTrue(engine.getMetadataCache().mayTableHaveExpiryPolicy(token));

            // Clear the cache WITHOUT re-hydrating: the snapshot is now empty, but the gates must stay open
            // because the cache is no longer fully hydrated.
            try (MetadataCacheWriter w = engine.getMetadataCache().writeLock()) {
                w.clearCache();
            }
            Assert.assertTrue("cleared cache must not close the global expiry gate",
                    engine.getMetadataCache().mayHaveExpiryPolicy());
            Assert.assertTrue("cleared cache must not close the per-table expiry gate",
                    engine.getMetadataCache().mayTableHaveExpiryPolicy(token));

            // The read filter still hides the expired row (v = 1 < 2 -> A gone; B kept).
            assertQuery("SELECT sym, v FROM mv ORDER BY sym").noLeakCheck().returns("sym\tv\nB\t2.0\n");
        });
    }

    @Test
    public void testClearCacheMetadataPoolExhaustionFailsExpiryRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            try (MetadataCacheWriter writer = engine.getMetadataCache().writeLock()) {
                writer.clearCache();
            }
            Assert.assertTrue(engine.getMetadataCache().mayTableHaveExpiryPolicy(token));
            Assert.assertFalse(engine.getMetadataCache().isExpiryPolicyUpdatePending(token));

            final ObjList<TableMetadata> heldMetadata = new ObjList<>();
            final PoolListener previousListener = engine.getPoolListener();
            final AtomicInteger exhaustionCount = new AtomicInteger();
            try {
                final int capacity = engine.getConfiguration().getMetadataPoolCapacity()
                        * engine.getConfiguration().getPoolSegmentSize();
                for (int i = 0; i < capacity; i++) {
                    heldMetadata.add(engine.getTableMetadata(token));
                }
                engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_TABLE_METADATA
                            && token.equals(tableToken)
                            && event == PoolListener.EV_FULL) {
                        exhaustionCount.incrementAndGet();
                        // The current borrow still throws; subsequent compilation steps can borrow again.
                        Misc.freeObjList(heldMetadata);
                    }
                });

                final EntryUnavailableException error = Assert.assertThrows(EntryUnavailableException.class, () -> {
                    try (RecordCursorFactory ignored = select("SELECT sym, v FROM mv ORDER BY sym")) {
                        Assert.fail("query compiled despite an unreadable expiry policy");
                    }
                });
                Assert.assertEquals(AbstractMultiTenantPool.POOL_SIZE, error.getReason());
                Assert.assertEquals(1, exhaustionCount.get());
                assertQuery("SELECT sym, v FROM mv ORDER BY sym").noLeakCheck().returns("sym\tv\nB\t2.0\n");
                Assert.assertEquals(1, exhaustionCount.get());
            } finally {
                engine.setPoolListener(previousListener);
                Misc.freeObjList(heldMetadata);
            }
        });
    }

    @Test
    public void testComposedDateVariableCleanupSkippedAndRowsSurvive() throws Exception {
        // concat('$', 'yesterday') hides the date variable from the scan of string constants, but the IN
        // still expands it, so the expired rows change every day. Deleting yesterday's rows would lose them
        // for good once the day moves on and they are visible again.
        assertMemoryLeak(() -> {
            setCurrentMicros(1_704_196_800_000_000L); // 2024-01-02T12:00:00Z
            execute("CREATE TABLE base (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1.0, '2024-01-01T01:00:00.000000Z'),
                    (2.0, '2024-01-01T02:00:00.000000Z'),
                    (3.0, '2024-01-02T01:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN concat('$', 'yesterday')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT v FROM mv").noLeakCheck().returns("v\n3.0\n");

            Assert.assertFalse("a policy that reads the clock must skip physical cleanup", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(3);

            setCurrentMicros(1_704_283_200_000_000L); // 2024-01-03T12:00:00Z
            assertQuery("SELECT v FROM mv").noLeakCheck().returns("v\n1.0\n2.0\n");
        });
    }

    @Test
    public void testExplainCreateOverPoliciedViewRejected() throws Exception {
        // EXPLAIN binds the query the statement would materialize, so it fails as the statement does.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_policied AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();
            final String matView = "EXPLAIN CREATE MATERIALIZED VIEW mv_chained AS (SELECT * FROM mv_policied)";
            assertExceptionNoLeakCheck(matView, matView.indexOf("mv_policied"),
                    "cannot materialize view 'mv_chained': source materialized view 'mv_policied' has an active EXPIRE ROWS policy");
            final String liveView = "EXPLAIN CREATE LIVE VIEW lv_blocked FLUSH EVERY 1s START FROM NOW AS "
                    + "SELECT ts, v, count(*) OVER (PARTITION BY sym ORDER BY ts "
                    + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM mv_policied";
            assertExceptionNoLeakCheck(liveView, liveView.indexOf("mv_policied"),
                    "cannot materialize view 'lv_blocked': source materialized view 'mv_policied' has an active EXPIRE ROWS policy");
        });
    }

    @Test
    public void testExpiryPolicyMarkSurvivesCommitFailureAfterMetaSwap() throws Exception {
        // rewriteAndSwapMetadata renames the new _meta into place, and every reader that opens the table's
        // metadata from then on sees the new policy. The _txn/_todo commit that follows can still fail (a
        // full disk, say). On that failure the pending mark has to stay: it is what makes a compile read the
        // authoritative metadata instead of the cache entry, which still holds the previous policy. Dropping
        // the mark would leave reads on the old policy with nothing to signal the mismatch.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table stranded_mv_base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table stranded_lv_base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values ('A', 1.0, '2024-01-01T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            Assert.assertFalse(
                    "precondition: the first policy must be fully published",
                    engine.getMetadataCache().isExpiryPolicyUpdatePending(token)
            );

            // Fail the commit that runs right after the swap, on this attempt and on every retry, so the
            // policy stays published-but-uncommitted for the rest of the test.
            final Runnable[] failCommit = new Runnable[1];
            failCommit[0] = () -> {
                TableWriter.setExpiryMetaCommitBarrier(failCommit[0]);
                throw CairoException.critical(0).put("commit failed after the meta swap");
            };
            try {
                TableWriter.setExpiryMetaCommitBarrier(failCommit[0]);
                execute("alter materialized view mv set expire rows when v < 3.0");
                drainWalAndMatViewQueues();

                Assert.assertTrue(
                        "the pending mark must survive a failure after the policy is published",
                        engine.getMetadataCache().isExpiryPolicyUpdatePending(token)
                );

                execute("create materialized view stranded_unrelated_mv as (select * from stranded_mv_base)");
                execute("create live view stranded_unrelated_lv flush every 1s start from now as "
                        + "select ts, v, count(*) over (partition by sym order by ts "
                        + "rows between 1_000_000 preceding and current row) as rn from stranded_lv_base");
                Assert.assertNotNull(engine.getTableTokenIfExists("stranded_unrelated_mv"));
                Assert.assertNotNull(engine.getTableTokenIfExists("stranded_unrelated_lv"));

                boolean affectedCreateDeferred = false;
                try {
                    execute("create materialized view stranded_affected_mv as (select * from mv)");
                } catch (SqlException e) {
                    affectedCreateDeferred = true;
                    TestUtils.assertContains(e.getFlyweightMessage(), "too many row-expiry policy changes during materialized view compilation");
                }
                Assert.assertTrue("CREATE over the stranded source must exhaust bounded drift retries",
                        affectedCreateDeferred);
                Assert.assertNull(engine.getTableTokenIfExists("stranded_affected_mv"));
            } finally {
                TableWriter.setExpiryMetaCommitBarrier(null);
            }
        });
    }

    @Test
    public void testClockFreeValuePredicateReclaims() throws Exception {
        // Positive control for the monotonicity gate: a CLOCK-FREE value predicate is monotonic (mat-view
        // rows are immutable, so the predicate's per-row value never changes), so cleanup reclaims a
        // wholly-expired non-active partition.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," + // v > 100 -> false -> kept? no: expire WHEN v>100, so v=1 kept
                    "('B', 500.0, '2024-01-02T00:00:00.000000Z')," + // v > 100 -> expired (whole 01-02 partition)
                    "('C', 3.0, '2024-01-03T00:00:00.000000Z')");    // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v > 100");
            drainWalAndMatViewQueues();
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            final boolean worked = runCleanup("mv");
            drainWalAndMatViewQueues();

            Assert.assertTrue("clock-free monotonic policy must reclaim", worked);
            // 01-02 wholly expired -> reclaimed; 01-01 (kept v=1) and 01-03 (active) remain.
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("sym\tv\nA\t1.0\nC\t3.0\n");
        });
    }

    @Test
    public void testExpiryFilterAcrossCteNestedAndUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', null, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2");
            drainWalAndMatViewQueues();

            assertQuery("WITH x AS (SELECT sym FROM mv) SELECT * FROM x UNION ALL SELECT * FROM x ORDER BY sym")
                    .noLeakCheck().returns("sym\nB\nB\nC\nC\n");
            // Every reference to mv -- outer and inner -- must apply the read filter. Without it, the inner
            // subquery readmits the expired row A into the IN set and the result becomes A,B,C.
            assertQuery("SELECT sym FROM mv WHERE sym IN (SELECT sym FROM mv) ORDER BY sym")
                    .noLeakCheck().returns("sym\nB\nC\n");
            // Both UNION arms must filter: without the filter, v < 5 exposes A (v = 1) alongside B.
            assertQuery("SELECT sym FROM mv WHERE v < 5 UNION ALL SELECT sym FROM mv WHERE v IS NULL ORDER BY sym")
                    .noLeakCheck().returns("sym\nB\nC\n");

        });
    }

    @Test
    public void testNoRowidMarkerKeepsRowIdsOfValuePolicyRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES ('A', '2024-01-01T00:00:01.000000Z'), ('B', '2024-01-05T00:00:01.000000Z')");
            execute("CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO prices VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', -1.0, '2024-01-02T00:00:00.000000Z'),
                    ('B', 3.0, '2024-01-03T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-04T00:00:00.000000Z')""");
            execute("CREATE MATERIALIZED VIEW pmv AS (SELECT * FROM prices) EXPIRE ROWS WHEN price < 0");
            drainWalAndMatViewQueues();
            final String horizonJoin = "SELECT avg(p.price) x FROM trades t HORIZON JOIN '*!*pmv' p ON (t.sym = p.sym) RANGE FROM 0s TO 0s STEP 1s AS h";
            // A's trade prevails on 1.0 and B's on 5.0.
            assertQuery(horizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("x\n3.0\n");

            execute("ALTER MATERIALIZED VIEW pmv SET EXPIRE ROWS WHEN ts < '2024-01-01T12:00:00.000000Z'");
            drainWalAndMatViewQueues();
            // The cutoff hides 1.0, the only price A's trade could prevail on.
            assertQuery(horizonJoin).noLeakCheck().noRandomAccess().expectSize().returns("x\n5.0\n");
            // The ten days around each trade hold A's -1.0, and B's 3.0 and 5.0.
            assertQuery("SELECT t.sym, avg(p.price) x FROM trades t WINDOW JOIN '*!*pmv' p ON (t.sym = p.sym) RANGE BETWEEN 10 DAY PRECEDING AND 10 DAY FOLLOWING")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sym\tx
                            A\t-1.0
                            B\t4.0
                            """);
            assertQuery("SELECT * FROM '*!*pmv'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            sym\tprice\tts
                            A\t-1.0\t2024-01-02T00:00:00.000000Z
                            B\t3.0\t2024-01-03T00:00:00.000000Z
                            B\t5.0\t2024-01-04T00:00:00.000000Z
                            """);
            for (String join : new String[]{"SPLICE", "ASOF", "LT"}) {
                final String sql = "SELECT t.sym, t.ts, p.price FROM trades t " + join + " JOIN %s p ON (sym)";
                assertSqlCursors(sql.replace("%s", "pmv"), sql.replace("%s", "'*!*pmv'"));
            }
        });
    }

    @Test
    public void testNoRowidMarkerSpellingReadsThroughPolicy() throws Exception {
        // The no-rowid marker prefix names the same table as the bare name, so a read spelled with it applies
        // the policy, and a materialized or live view cannot read a policied view through it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 3.0, '2024-01-02T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-03T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-04T00:00:00.000000Z'),
                    ('C', 4.0, '2024-01-05T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv_scalar AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2");
            execute("CREATE MATERIALIZED VIEW mv_latest AS (SELECT * FROM base) EXPIRE ROWS KEEP LATEST PARTITION BY sym");
            execute("CREATE MATERIALIZED VIEW mv_window AS (SELECT * FROM base) EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY sym)");
            drainWalAndMatViewQueues();

            assertMarkerSpellingsReturn("mv_scalar", false, """
                    sym\tv
                    A\t3.0
                    B\t2.0
                    B\t5.0
                    C\t4.0
                    """);
            final String latestRows = """
                    sym\tv
                    A\t3.0
                    B\t5.0
                    C\t4.0
                    """;
            assertMarkerSpellingsReturn("mv_latest", true, latestRows);
            assertMarkerSpellingsReturn("mv_window", false, latestRows);

            // A self-reference spelled with the marker reads the view without the policy, like the bare name.
            // Only A has a raw row below 2, so the policy expires A's non-max row and keeps all of B.
            execute("ALTER MATERIALIZED VIEW mv_window SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY sym) AND sym IN (SELECT sym FROM '*!*mv_window' WHERE v < 2)");
            drainWalAndMatViewQueues();
            assertMarkerSpellingsReturn("mv_window", false, """
                    sym\tv
                    A\t3.0
                    B\t2.0
                    B\t5.0
                    C\t4.0
                    """);

            execute("CREATE VIEW v_marker AS (SELECT sym, v, ts FROM '*!*mv_scalar')");
            assertQuery("SELECT sym, v FROM v_marker ORDER BY ts").noLeakCheck().returns("""
                    sym\tv
                    A\t3.0
                    B\t2.0
                    B\t5.0
                    C\t4.0
                    """);

            final String createMatView = "CREATE MATERIALIZED VIEW mv_chained AS (SELECT * FROM '*!*mv_scalar')";
            assertExceptionNoLeakCheck(
                    createMatView,
                    createMatView.indexOf("'*!*"),
                    "cannot materialize view 'mv_chained': source materialized view 'mv_scalar' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv_chained"));

            final String createLiveView = "CREATE LIVE VIEW lv_blocked FLUSH EVERY 1s START FROM NOW AS "
                    + "SELECT ts, v, count(*) OVER (PARTITION BY sym ORDER BY ts "
                    + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM '*!*mv_scalar'";
            assertExceptionNoLeakCheck(
                    createLiveView,
                    createLiveView.indexOf("'*!*"),
                    "cannot materialize view 'lv_blocked': source materialized view 'mv_scalar' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("lv_blocked"));
        });
    }

    @Test
    public void testExpiryPredicatePositionAcrossPlanners() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String sql = "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN   v < 2";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isLegacy : new boolean[]{true, false}) {
                    setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, Boolean.toString(isLegacy));
                    try (CreateMatViewOperation op = (CreateMatViewOperation) compiler.compile(sql, sqlExecutionContext).getOperation()) {
                        Assert.assertEquals(sql.indexOf(isLegacy ? "mv" : "v < 2"), op.getCreateTableOperation().getExpiryPredicatePosition());
                    }
                }
            }
        });
    }

    @Test
    public void testExpiryTimestampThresholdAcceptsOnlyDropOldShapes() throws Exception {
        // expiryTimestampThreshold feeds the partition-bounds fast path, which drops whole partitions
        // below T. It must return a threshold ONLY for "expire everything below T" shapes (ts < T, T > ts)
        // and LONG_NULL for the opposite "keep old, expire recent" shapes (ts > T, T < ts) -- otherwise the
        // fast path would drop the KEPT partitions (data loss). It also requires a typed TIMESTAMP threshold:
        // a bare string literal is not a timestamp constant, so it takes the (always-correct) survivor scan.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("x");
            final long day2 = 86_400_000_000L; // 1970-01-02T00:00:00.000000Z
            try (
                    TableMetadata metadata = engine.getTableMetadata(token);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                // Drop-old shapes: threshold accepted (micros of T).
                Assert.assertEquals(day2, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts < '1970-01-02T00:00:00.000000Z'::timestamp", "ts"));
                Assert.assertEquals(day2, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts <= '1970-01-02T00:00:00.000000Z'::timestamp", "ts"));
                Assert.assertEquals(day2, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "'1970-01-02T00:00:00.000000Z'::timestamp > ts", "ts"));
                Assert.assertEquals(day2, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "'1970-01-02T00:00:00.000000Z'::timestamp >= ts", "ts"));

                // Keep-old shapes: MUST be rejected (LONG_NULL). Accepting these would make the bounds fast
                // path drop the partitions below T, which are exactly the rows the policy keeps.
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts > '1970-01-02T00:00:00.000000Z'::timestamp", "ts"));
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts >= '1970-01-02T00:00:00.000000Z'::timestamp", "ts"));
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "'1970-01-02T00:00:00.000000Z'::timestamp < ts", "ts"));

                // A bare (untyped) string literal is not a TIMESTAMP constant: no fast path, survivor scan.
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts < '1970-01-02T00:00:00.000000Z'", "ts"));

                // A threshold that references a column is not a constant bound.
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts < ts", "ts"));
                // Nor is one that reads a bind variable: the sweep evaluates the stored text with no statement of its
                // own, so whatever value the context holds is no bound of the policy.
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, day2);
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts < $1", "ts"));
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, metadata, "ts < $1 + 1", "ts"));
            }
        });
    }

    @Test
    public void testExpiryTimestampThresholdRescalesToDesignatedTimestampUnit() throws Exception {
        // The bounds fast path compares T against a partition floor, and a floor uses the unit of the
        // designated timestamp column, so expiryTimestampThreshold returns T in that unit. Every
        // now()-based threshold is in micros. Without the conversion, a TIMESTAMP_NS view gets no fast path,
        // and each sweep scans each non-active partition.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE y (v DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            final long day2Micros = 86_400_000_000L;     // 1970-01-02T00:00:00Z
            final long day2Nanos = 86_400_000_000_000L;
            // Large enough that a conversion to nanos overflows a long.
            final String hugeT = "ts < 9223372036854776::timestamp";
            try (
                    TableMetadata microsMeta = engine.getTableMetadata(engine.verifyTableName("x"));
                    TableMetadata nanosMeta = engine.getTableMetadata(engine.verifyTableName("y"));
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                Assert.assertEquals(day2Micros, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, microsMeta, "ts < '1970-01-02T00:00:00.000000Z'::timestamp", "ts"));

                // The method converts a micros T for a nanos column, so T matches the nanos floors.
                Assert.assertEquals(day2Nanos, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, nanosMeta, "ts < '1970-01-02T00:00:00.000000Z'::timestamp", "ts"));

                // A T that is already in the unit of the column does not change.
                Assert.assertEquals(day2Nanos, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, nanosMeta, "ts < '1970-01-02T00:00:00.000000Z'::timestamp_ns", "ts"));

                // The same T is a valid threshold for a micros column ...
                Assert.assertEquals(9_223_372_036_854_776L, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, microsMeta, hugeT, "ts"));
                // ... but the conversion to nanos overflows, so the nanos view uses the scan.
                Assert.assertEquals(Numbers.LONG_NULL, compiler.expiryTimestampThreshold(
                        sqlExecutionContext, nanosMeta, hugeT, "ts"));
            }
        });
    }

    @Test
    public void testExpiryValidationReturnsReusableClassification() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (v DOUBLE, ts TIMESTAMP, owner VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("x");
            try (
                    TableMetadata metadata = engine.getTableMetadata(token);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final ExpiryValidationResult clockFree = compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "v < 0", 0);
                Assert.assertFalse(clockFree.hasClock());
                Assert.assertTrue(clockFree.isDeterministic());
                Assert.assertTrue(clockFree.isMonotonic());
                Assert.assertEquals(1, clockFree.getReferencedColumnIndexes().size());
                Assert.assertEquals(metadata.getColumnIndexQuiet("v"), clockFree.getReferencedColumnIndexes().getQuick(0));

                final ExpiryValidationResult advancingThreshold = compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < now()", 0);
                Assert.assertTrue(advancingThreshold.hasClock());
                Assert.assertFalse(advancingThreshold.isDeterministic());
                Assert.assertTrue(advancingThreshold.isMonotonic());
                Assert.assertEquals(metadata.getTimestampIndex(), advancingThreshold.getReferencedColumnIndexes().getQuick(0));

                final ExpiryValidationResult reversingThreshold = compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts > now()", 0);
                Assert.assertTrue(reversingThreshold.hasClock());
                Assert.assertFalse(reversingThreshold.isMonotonic());

                Assert.assertFalse(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < now() + rnd_long()", 0).isMonotonic());
                Assert.assertFalse(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < dateadd('u', rnd_int(), now())", 0).isMonotonic());
                Assert.assertFalse(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < now() - (now()::long * 2)", 0).isMonotonic());
                Assert.assertFalse(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < (now() - (now()::long * 2)) - 1_000_000L", 0).isMonotonic());

                // Look-back offsets on a bare clock are proven advancing: the canonical retention
                // predicates reclaim disk. Look-forward offsets, calendar units (a variable shift),
                // and non-constant offsets stay unproven.
                Assert.assertTrue(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < now() - 1_000_000L", 0).isMonotonic());
                Assert.assertTrue(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < dateadd('d', -1, now())", 0).isMonotonic());
                Assert.assertTrue(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < dateadd('h', -36, now())", 0).isMonotonic());
                Assert.assertFalse(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < dateadd('u', 1, now())", 0).isMonotonic());
                Assert.assertFalse(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < dateadd('M', -1, now())", 0).isMonotonic());
                Assert.assertFalse(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "ts < now() + 1_000_000L", 0).isMonotonic());

                // A date variable in an interval string reads the clock, although the function that
                // evaluates it reports neither isNonDeterministic() nor isRuntimeConstant().
                assertExpiryClassification(compiler, metadata, "ts IN '$now - 1h..$now'", true, false, false);
                assertExpiryClassification(compiler, metadata, "ts NOT IN '$now - 30d..$now'", true, false, false);
                assertExpiryClassification(compiler, metadata, "ts IN '$today'", true, false, false);
                assertExpiryClassification(compiler, metadata, "ts IN '$yesterday'", true, false, false);
                assertExpiryClassification(compiler, metadata, "v > 0 AND ts IN '$now - 1h..$now'", true, false, false);
                // A session value gives the cleanup, which runs as the root principal, a different
                // verdict from a reader in another session.
                assertExpiryClassification(compiler, metadata, "owner != current_user()", false, false, false);
                assertExpiryClassification(compiler, metadata, "owner != session_user()", false, false, false);
                // A string literal that looks like a date variable counts as a clock read.
                assertExpiryClassification(compiler, metadata, "owner = '$now'", true, false, false);
                // No threshold comes from one side of an AND.
                assertExpiryClassification(compiler, metadata, "ts < dateadd('d', -30, now()) AND owner != current_user()", true, false, false);
                // Ordinary strings, and a '$' that starts no date variable, leave the predicate row-only.
                assertExpiryClassification(compiler, metadata, "ts IN '2024-01'", false, true, true);
                assertExpiryClassification(compiler, metadata, "owner = 'US$'", false, true, true);
            }

            // The proof works on the AST: only the table's columns, constants and listed pure operators
            // and functions count as row-only. A session value inside an IN list or a regex pattern hides
            // from the bound function tree, so it has to fail the proof here.
            execute("CREATE TABLE z (owner SYMBOL, s STRING, vc VARCHAR, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("z"));
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                assertExpiryClassification(compiler, metadata, "owner IN ('a', 'b')", false, true, true);
                assertExpiryClassification(compiler, metadata, "owner NOT IN ('a', 'b') AND ts BETWEEN '2024-01-01' AND '2024-01-02'", false, true, true);
                assertExpiryClassification(compiler, metadata, "abs(v) > 5 OR s ~ 'ab.*'", false, true, true);
                assertExpiryClassification(compiler, metadata, "coalesce(v, 0) < 1 AND lower(vc) LIKE 'x%'", false, true, true);

                assertExpiryClassification(compiler, metadata, "owner IN (current_user(), 'nobody')", false, false, false);
                assertExpiryClassification(compiler, metadata, "owner NOT IN (current_user(), 'shared')", false, false, false);
                assertExpiryClassification(compiler, metadata, "owner IN (session_user(), 'nobody')", false, false, false);
                assertExpiryClassification(compiler, metadata, "owner ~ current_user()", false, false, false);
                assertExpiryClassification(compiler, metadata, "s ~ current_user()", false, false, false);
                assertExpiryClassification(compiler, metadata, "vc ~ current_user()", false, false, false);
                assertExpiryClassification(compiler, metadata, "regexp_replace(s, current_user(), '') = ''", false, false, false);
                assertExpiryClassification(compiler, metadata, "v < rnd_double()", false, false, false);
                // An IN over the timestamp expands date variables in its string values at runtime, so only
                // constant values are proven: a date variable assembled by concat() or read from a column
                // has to fail the proof.
                assertExpiryClassification(compiler, metadata, "owner IN ('a')", false, true, true);
                assertExpiryClassification(compiler, metadata, "ts IN concat('$', 'today')", false, false, false);
                assertExpiryClassification(compiler, metadata, "ts IN s", false, false, false);
                assertExpiryClassification(compiler, metadata, "ts IN vc", false, false, false);
                assertExpiryClassification(compiler, metadata, "owner IN (lower('A'), 'b')", false, false, false);
                // A pure function that is not on the list is not proven either: the policy only filters.
                assertExpiryClassification(compiler, metadata, "sqrt(v) > 2", false, false, false);
            }

            // A subquery predicate is never treated as safe for physical cleanup: the expression parse
            // rejects it up front (it runs without a query model), and isExpiryCleanupReclaiming maps
            // the rejection to non-monotonic, so the cleanup job skips such a policy. The classifier
            // also checks for QUERY nodes itself, covering a subquery that ever got past the parse.
            execute("CREATE TABLE blk (s SYMBOL)");
            execute("CREATE TABLE y (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("y"));
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                try {
                    compiler.validateExpiryPolicy(
                            sqlExecutionContext, null, metadata, "s IN (SELECT s FROM blk)", 0);
                    Assert.fail("subquery predicate must be rejected");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query is not allowed here");
                }
                Assert.assertFalse("subquery predicate must never classify monotonic", compiler.isExpiryCleanupReclaiming(
                        sqlExecutionContext, metadata, "s IN (SELECT s FROM blk)"));
            }

            execute("CREATE TABLE xns (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("xns"));
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                Assert.assertTrue(compiler.validateExpiryPolicy(
                        sqlExecutionContext, null, metadata, "now() > ts", 0).isMonotonic());
                Assert.assertTrue(compiler.isExpiryCleanupReclaiming(
                        sqlExecutionContext, metadata, "now() > ts"));
            }
        });
    }

    @Test
    public void testDropExpireRowsAndDropExpireBothWork() throws Exception {
        // DROP EXPIRE and DROP EXPIRE ROWS are both accepted (symmetry with SET EXPIRE ROWS).
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            Assert.assertNotNull(expiryPredicate("mv"));

            execute("alter materialized view mv drop expire rows");
            drainWalAndMatViewQueues();
            Assert.assertNull("DROP EXPIRE ROWS must clear the policy", expiryPredicate("mv"));

            // Re-add, then DROP EXPIRE (no ROWS) must also clear it.
            execute("alter materialized view mv set expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            Assert.assertNotNull(expiryPredicate("mv"));
            execute("alter materialized view mv drop expire");
            drainWalAndMatViewQueues();
            Assert.assertNull("DROP EXPIRE must clear the policy", expiryPredicate("mv"));
        });
    }

    @Test
    public void testStructuralCleanupDefersWithoutWalMutation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT 'A', x, dateadd('d', x::int, '2024-01-01'::timestamp) FROM long_sequence(4)");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY k CLEANUP EVERY 1s""");
            drainWalAndMatViewQueues();
            final TableToken token = engine.verifyTableName("mv");
            final String predicate = RowExpiryUtil.encodeKeepBy(1, true, "v", "k");

            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(token, predicate));
            }
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck().returns("p\tr\n4\t4\n");

            // Repeated sweeps remain no-ops and never mutate WAL state.
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(token, predicate));
            }
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck().returns("p\tr\n4\t4\n");
        });
    }

    @Test
    public void testReplaceFailureMidCopyRollsBackWithoutLeakingRows() throws Exception {
        // The per-partition catch in cleanupTable0 frees the WAL writer when a REPLACE fails mid-append, so
        // the half-appended survivors roll back on close and cannot ride along in the NEXT partition's
        // REPLACE_RANGE commit (which would resurrect them outside the deleted range). The failure is
        // injected deterministically with the dev-mode test_fault() function as the predicate's FIRST
        // conjunct (AND short-circuits, so leading with it makes the per-row evaluation count exact):
        // armed to throw on the evaluation of d1's SECOND survivor, AFTER the first survivor was already
        // appended to the writer. The parallel filter is disabled so the predicate evaluates row by row
        // inside the copy loop; the async path reduces a whole page frame before the copier consumes it,
        // which would fire the fault before any row was appended. d1's sweep fails half-appended; d2 must
        // then compact cleanly on a fresh writer with no d1 row leaking into its commit, and a later sweep
        // compacts d1.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "false");
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', -1.0, '2024-01-01T00:00:00.000000Z')," +  // expired (d1)
                    "('B', 5.0, '2024-01-01T01:00:00.000000Z')," +   // kept (d1 survivor #1: appended, then rolled back)
                    "('C', 6.0, '2024-01-01T02:00:00.000000Z')," +   // kept (d1 survivor #2: the throwing evaluation)
                    "('D', -2.0, '2024-01-02T00:00:00.000000Z')," +  // expired (d2)
                    "('E', 7.0, '2024-01-02T01:00:00.000000Z')," +   // kept (d2 survivor)
                    "('F', 9.0, '2024-01-03T00:00:00.000000Z')");    // kept (active partition)
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when test_fault() and v < 0");
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t6\n");

            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }

            // Per-row evaluations in the sweep, in order: d1 count scan (A, B, C = 3 calls), then d1's
            // survivor SELECT (A, B, C); arming past 5 calls lands the throw on C - d1's second survivor -
            // with B already appended to the REPLACE writer.
            // armToFailAfter resets the global trigger counter, so the absolute count below is exact.
            TestFaultFunctionFactory.armToFailAfter(5);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                job.cleanupTable(token, predicate);
            } finally {
                TestFaultFunctionFactory.disarm();
            }
            Assert.assertEquals("the injected fault must have fired exactly once",
                    1, TestFaultFunctionFactory.faultsTriggered());
            drainWalAndMatViewQueues();

            // d1's REPLACE failed mid-append and rolled back (3 rows intact); d2 compacted to its survivor
            // on a fresh writer; no half-appended d1 row leaked into d2's commit (B appears exactly once).
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t5\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\t5.0
                    C\t6.0
                    E\t7.0
                    F\t9.0
                    """);

            // A later sweep (fault disarmed) compacts d1 as well; the visible set is unchanged.
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(token, predicate));
            }
            drainWalAndMatViewQueues();
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");
            assertQuery("select sym, v from mv order by sym").noLeakCheck().returns("""
                    sym\tv
                    B\t5.0
                    C\t6.0
                    E\t7.0
                    F\t9.0
                    """);
        });
    }

    @Test
    public void testScalarCleanupMemoryLimitBreachDefersWithBackoffAndRecovers() throws Exception {
        // Real memory-tracker coverage on the scalar destructive path: cleanupTable0 binds the sweep's
        // execution context to a MAT_VIEW_REFRESH-workload tracker before compiling the survivor queries.
        // The survivor scan of a small native partition reaches no tracker-wired allocator on its own, so
        // the predicate carries the dev-mode alloc_tracked(l) function - the designated way to drive a
        // per-workload breach from SQL (see WorkloadMemoryTrackerTest). With the limit at 1 byte the
        // survivor-query compile charges the tracker and throws, the per-partition catch marks the sweep
        // failed, and nothing is reclaimed. The job's scheduler then applies the failure backoff (no
        // re-discovery until it elapses). Raising the limit and letting the backoff elapse resumes
        // reclamation: the fully-expired partition is wiped and the partial one compacts to its survivors.
        // The 1h cadence makes the recovery retry at +1s reachable only through the 1s failure backoff, so
        // the test fails if the backoff scheduling disappears.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES " +
                    "('A', -1.0, '2024-01-01T00:00:00.000000Z')," +  // expired (v < 0); 01-01 partial -> REPLACE
                    "('B', 8.0, '2024-01-01T00:00:00.000000Z')," +   // kept survivor in 01-01
                    "('A', -5.0, '2024-01-02T00:00:00.000000Z')," +  // expired; 01-02 fully expired -> DROP
                    "('A', 9.0, '2024-01-03T00:00:00.000000Z')");    // kept (active partition)
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN v < 0 AND alloc_tracked(1024) = 42 CLEANUP EVERY 1h""");
            drainWalAndMatViewQueues();
            engine.getMetadataCache().hydrateAllTables();

            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 1L);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                // The survivor query trips the 1-byte budget: the sweep fails, reclaims nothing.
                Assert.assertFalse("breached sweep must not reclaim", job.runNow());
                assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");

                // Failure backoff: until it elapses, the scheduler does not even re-discover policies.
                final long discoveryCountAfterFailure = job.getPolicyDiscoveryCount();
                setCurrentMicros(JAN_10 + 500_000L); // inside the 1s backoff
                Assert.assertFalse(job.runNow());
                Assert.assertEquals(
                        "sweep must defer within the failure backoff window",
                        discoveryCountAfterFailure, job.getPolicyDiscoveryCount()
                );
                assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");

                // Raised limit + elapsed backoff: reclamation resumes and completes.
                setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 256L * 1024 * 1024);
                setCurrentMicros(JAN_10 + 1_000_000L); // backoff elapsed
                Assert.assertTrue("recovered sweep must reclaim", job.runNow());
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
            assertQuery("SELECT k, v FROM mv ORDER BY k").noLeakCheck().returns("k\tv\nA\t9.0\nB\t8.0\n");
        });
    }

    @Test
    public void testStructuralCleanupRemainsDeferredAfterMemoryLimitChange() throws Exception {
        // A structural (KEEP HIGHEST) policy exits cleanupTable0 before the memory tracker is even
        // acquired, so the limit set here is inert by design: this test pins that structural cleanup
        // stays deferred REGARDLESS of the memory budget, not the tracker itself. The tracker's
        // breach/backoff/recovery behavior is covered by
        // testScalarCleanupMemoryLimitBreachDefersWithBackoffAndRecovers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +   // expired (A max=9)
                    "('B', 8.0, '2024-01-01T00:00:00.000000Z')," +   // B max -> survives in d1
                    "('A', 5.0, '2024-01-02T00:00:00.000000Z')," +   // expired (A max=9)
                    "('A', 9.0, '2024-01-03T00:00:00.000000Z')");    // A max (active partition)
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY k CLEANUP EVERY 1s""");
            drainWalAndMatViewQueues();
            final TableToken token = engine.verifyTableName("mv");
            final String predicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                predicate = m.getExpiryPredicate();
            }

            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 1L);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(token, predicate));
            }
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");

            // Structural cleanup remains disabled independently of the available query-memory budget.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 256L * 1024 * 1024);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(token, predicate));
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t4\n");
            assertQuery("SELECT k, v FROM mv ORDER BY k").noLeakCheck().returns("k\tv\nA\t9.0\nB\t8.0\n");
        });
    }

    @Test
    public void testExpireEnforcementMatchesCleanupBehaviour() throws Exception {
        // materialized_views().expire_enforcement must report what the cleanup job really does with each
        // policy mode, so both are asserted in one pass: the label on its own agrees with any implementation.
        // The clock sits before every row, so "ts > now()" expires all four of them - a cleanup that treated
        // the mode as reclaiming would empty the view, and its FILTER_ONLY verdict is what keeps them.
        record Policy(String clause, String enforcement, String partitionsAndRows, boolean isReclaiming) {
        }
        final Policy[] policies = {
                new Policy("", "", "4\t4", false),
                new Policy("EXPIRE ROWS WHEN ts < '2024-01-03T00:00:00.000000Z'", "FILTER_AND_RECLAIM", "2\t2", true),
                new Policy("EXPIRE ROWS WHEN ts > now()", "FILTER_ONLY", "4\t4", false),
                new Policy("EXPIRE ROWS KEEP LATEST PARTITION BY k", "FILTER_ONLY", "4\t4", false),
                new Policy("EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY k", "FILTER_ONLY", "4\t4", false),
                new Policy("EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)", "FILTER_ONLY", "4\t4", false),
                // Every row lies after the clock, so all four are expired at sweep time and come back into
                // view once the clock passes them. Reclaiming would wipe the three non-active partitions.
                new Policy("EXPIRE ROWS WHEN ts NOT IN '$now - 30d..$now'", "FILTER_ONLY", "4\t4", false),
                // The cleanup runs as admin, so it sees every row expired, while a reader named A or B
                // sees their own rows. Reclaiming would wipe the three non-active partitions.
                new Policy("EXPIRE ROWS WHEN k != current_user()", "FILTER_ONLY", "4\t4", false),
                new Policy("EXPIRE ROWS WHEN ts IN '$today'", "FILTER_ONLY", "4\t4", false),
        };
        assertMemoryLeak(() -> {
            setCurrentMicros(DEC_25);
            for (Policy policy : policies) {
                execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO base VALUES
                        ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('A', 2.0, '2024-01-02T00:00:00.000000Z'),
                        ('B', 3.0, '2024-01-03T00:00:00.000000Z'),
                        ('B', 4.0, '2024-01-04T00:00:00.000000Z')""");
                drainWalAndMatViewQueues();
                execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) " + policy.clause());
                drainWalAndMatViewQueues();

                assertQuery("SELECT expire_enforcement FROM materialized_views() WHERE view_name = 'mv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("expire_enforcement\n" + policy.enforcement() + "\n");

                Assert.assertEquals(
                        "cleanup must free disk exactly for a FILTER_AND_RECLAIM policy [clause=" + policy.clause() + ']',
                        policy.isReclaiming(),
                        runCleanup("mv")
                );
                drainWalAndMatViewQueues();
                assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("p\tr\n" + policy.partitionsAndRows() + "\n");

                execute("DROP MATERIALIZED VIEW mv");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testNonMonotonicFuturePredicateCleanupSkippedAndRowsSurvive() throws Exception {
        // A non-monotonic policy "ts > now()" expires FUTURE rows; as now() advances past them they un-expire.
        // Cleanup must NOT physically delete them (the gate skips reclamation), so when now() advances they
        // reappear. The read filter stays authoritative throughout.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-05T00:00:00.000000Z')," + // past  -> ts > now() false -> kept
                    "('B', 2.0, '2024-01-15T00:00:00.000000Z')," + // future-> ts > now() true  -> expired (non-active)
                    "('C', 3.0, '2024-01-20T00:00:00.000000Z')");  // future-> expired (active partition)
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts > now()");
            drainWalAndMatViewQueues();

            // Three logical partitions; read filter shows only the non-expired past row.
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nA\n");

            // Cleanup must be a NO-OP: the policy is non-monotonic, so reclamation is skipped.
            final boolean worked = runCleanup("mv");
            drainWalAndMatViewQueues();
            Assert.assertFalse("non-monotonic policy must skip physical cleanup", worked);
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nA\n");

            // Advance the clock past all rows: every row now satisfies ts <= now() -> all kept and VISIBLE.
            // This only holds because cleanup did not delete the future rows while they were expired.
            setCurrentMicros(JAN_25);
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nA\nB\nC\n");
        });
    }

    @Test
    public void testDateVariablePredicateCleanupSkippedAndRowsSurvive() throws Exception {
        // "ts IN '$now - 1h..$now'" reads the clock through a date variable: it hides the most recent hour
        // and shows those rows again once the clock moves past them. Cleanup must not delete them while
        // they are hidden.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10 + 45_000_000_000L); // 2024-01-10T12:30:00Z
            execute("CREATE TABLE base (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1, '2024-01-10T10:00:00.000000Z'),
                    (2, '2024-01-10T11:10:00.000000Z'),
                    (3, '2024-01-10T11:40:00.000000Z'),
                    (4, '2024-01-10T11:50:00.000000Z'),
                    (5, '2024-01-10T12:10:00.000000Z'),
                    (6, '2024-01-10T12:20:00.000000Z'),
                    (7, '2024-01-10T13:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY HOUR EXPIRE ROWS WHEN ts IN '$now - 1h..$now'");
            drainWalAndMatViewQueues();

            // The rows between 11:30 and 12:30 are hidden.
            assertQuery("SELECT count() FROM mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n3\n");

            Assert.assertFalse("a clock-dependent policy must skip physical cleanup", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(7);

            setCurrentMicros(JAN_10 + 63_000_000_000L); // 2024-01-10T17:30:00Z
            assertQuery("SELECT count() FROM mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n7\n");
        });
    }

    @Test
    public void testExpirePolicyAndViewOverMaxDateVariableIntervalsAfterRestart() throws Exception {
        // A policy and a view that hold a date-variable tick literal compile it on every read. Both
        // were stored while the interval cap allowed the date variables of the literal: two days x
        // 513 minutes two minutes apart, 1,026 intervals. Once the cap drops to its default of 1,024,
        // every read fails at the literal in the text that it parses, and leaks nothing, while a view
        // of a repeated date variable within the cap reads on, and dropping the policy and the view
        // leaves the table readable.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 2_048);
        assertMemoryLeak(() -> {
            setCurrentMicros(Micros.toMicros(2024, 1, 8, 1, 0));
            // the even minutes from 00:00 to 17:04 of 2024-01-07 and of $today, the Monday 2024-01-08
            final String tick = "'[$today,$yesterday]T[" + minutesOfDay(513, 2) + "]'";
            // the minutes from 00:00 to 17:03 of $today
            final String repeatedTick = "'[$today,$today]T[" + minutesOfDay(1_024, 1) + "]'";
            execute("CREATE TABLE base (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1, '2024-01-06T00:00:00.000000Z'),
                    (2, '2024-01-07T00:02:00.000000Z'),
                    (3, '2024-01-07T00:03:00.000000Z'),
                    (4, '2024-01-08T09:00:00.000000Z'),
                    (5, '2024-01-08T17:04:00.000000Z'),
                    (6, '2024-01-08T17:06:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN " + tick);
            execute("CREATE VIEW v AS (SELECT * FROM base WHERE ts IN " + tick + ')');
            execute("CREATE VIEW w AS (SELECT * FROM base WHERE ts IN " + repeatedTick + ')');
            drainWalAndMatViewQueues();
            drainViewQueue();
            // The policy hides the rows that the view shows.
            assertQuery("SELECT v FROM mv").noLeakCheck().returns("v\n1\n3\n6\n");
            assertQuery("SELECT v FROM v").noLeakCheck().returns("v\n2\n4\n5\n");
            assertQuery("SELECT v FROM w").noLeakCheck().returns("v\n4\n");
            final String viewSql = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v")).getViewSql();

            setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 1_024);
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                final String overCapError = "Bracket expansion produces too many intervals (max 1024)";
                final TableToken token = restarted.verifyTableName("mv");
                final String predicate;
                try (TableMetadata metadata = restarted.getTableMetadata(token)) {
                    predicate = metadata.getExpiryPredicate();
                }
                // A read of mv binds the policy into its scan and fails at the reference to mv, and a read of v
                // parses the stored body of the view.
                final String mvRead = "SELECT v FROM mv";
                TestUtils.assertException(restarted, restartedContext, mvRead, overCapError, mvRead.indexOf("mv"), sink);
                TestUtils.assertException(restarted, restartedContext, "SELECT v FROM v", overCapError, viewSql.indexOf("'["), sink);
                // the cleanup skips a policy that reads the clock, and the cap error does not escape it
                try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(restarted)) {
                    Assert.assertFalse(job.cleanupTable(token, predicate));
                }
                // The list of w stores its repeated date variable once, so it stays within the cap. The
                // context reads the clock of the test, the Monday 2024-01-08, as a statement does on entry.
                restartedContext.initNow();
                assertQuery("SELECT v FROM w").withEngine(restarted).withContext(restartedContext).noLeakCheck().returns("v\n4\n");
            }
            // The engine of the test owns the table registry, which the DDL writes. Without the policy
            // and the view, the table reads every row again.
            execute("DROP VIEW v");
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            Assert.assertNull(engine.getTableTokenIfExists("v"));
            assertQuery("SELECT v FROM mv").noLeakCheck().expectSize().returns("v\n1\n2\n3\n4\n5\n6\n");
        });
    }

    @Test
    public void testExpirePolicyAndViewOverMaxIntervalsAfterRestart() throws Exception {
        // A policy and a view that hold a date-variable tick literal compile it on every read. Both
        // were stored while the interval cap allowed the static intervals of the literal, 1,025 hours
        // from 09:00, one a day from 2024-01-01. Once the cap drops to its default of 1,024, every read
        // fails at the literal in the text that it parses, and leaks nothing, while dropping the
        // policy and the view leaves the table readable.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 2_048);
        assertMemoryLeak(() -> {
            setCurrentMicros(Micros.toMicros(2024, 1, 8, 1, 0));
            final String tick = "'[$today,2024-01-01T09:00;1h;1d;1025]'";
            execute("CREATE TABLE base (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1, '2024-01-01T09:30:00.000000Z'),
                    (2, '2024-01-01T12:00:00.000000Z'),
                    (3, '2024-01-08T12:00:00.000000Z'),
                    (4, '2026-10-21T09:30:00.000000Z'),
                    (5, '2026-10-22T09:30:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN " + tick);
            execute("CREATE VIEW v AS (SELECT * FROM base WHERE ts IN " + tick + ')');
            drainWalAndMatViewQueues();
            drainViewQueue();
            // The 1,025th hour falls on 2026-10-21 (row 4), and $today, the Monday 2024-01-08, holds
            // row 3. The policy hides the rows that the view shows.
            assertQuery("SELECT v FROM mv").noLeakCheck().returns("v\n2\n5\n");
            assertQuery("SELECT v FROM v").noLeakCheck().returns("v\n1\n3\n4\n");
            final String viewSql = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v")).getViewSql();

            setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 1_024);
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                final String overCapError = "Bracket expansion produces too many intervals (max 1024)";
                final TableToken token = restarted.verifyTableName("mv");
                final String predicate;
                try (TableMetadata metadata = restarted.getTableMetadata(token)) {
                    predicate = metadata.getExpiryPredicate();
                }
                // A read of mv binds the policy into its scan and fails at the reference to mv, and a read of v
                // parses the stored body of the view.
                final String mvRead = "SELECT v FROM mv";
                TestUtils.assertException(restarted, restartedContext, mvRead, overCapError, mvRead.indexOf("mv"), sink);
                TestUtils.assertException(restarted, restartedContext, "SELECT v FROM v", overCapError, viewSql.indexOf("'["), sink);
                // the cleanup skips a policy that reads the clock, and the cap error does not escape it
                try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(restarted)) {
                    Assert.assertFalse(job.cleanupTable(token, predicate));
                }
            }
            // The engine of the test owns the table registry, which the DDL writes. Without the policy
            // and the view, the table reads every row again.
            execute("DROP VIEW v");
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            Assert.assertNull(engine.getTableTokenIfExists("v"));
            assertQuery("SELECT v FROM mv").noLeakCheck().expectSize().returns("v\n1\n2\n3\n4\n5\n");
        });
    }

    @Test
    public void testSessionDependentPredicateCleanupSkippedAndRowsSurvive() throws Exception {
        // "owner != current_user()" shows each reader their own rows. The cleanup runs as admin, so every
        // row of another owner looks expired to it; deleting them would remove alice's rows for good.
        assertMemoryLeak(() -> assertSessionPredicateCleanupSkipped("owner != current_user()"));
    }

    @Test
    public void testSessionValueInListOrPatternCleanupSkippedAndRowsSurvive() throws Exception {
        // These functions keep current_user() in a field of their own, where the bound function tree does
        // not expose it. Each predicate keeps the same rows as "owner != current_user()".
        assertMemoryLeak(() -> {
            assertSessionPredicateCleanupSkipped("owner NOT IN (current_user(), 'nobody')");
            assertSessionPredicateCleanupSkipped("NOT (owner ~ current_user())");
        });
    }

    @Test
    public void testSubqueryPredicateRejectedAtCreateAndAlter() throws Exception {
        // A subquery predicate (sym IN (SELECT ...)) reads another table whose contents can change, so
        // a row expired now could un-expire later; were such a policy ever stored, physical cleanup
        // could permanently delete rows the read filter must show again. The grammar rejects it at both
        // DDL entry points (the predicate parse runs without a query model).
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table blk (s symbol)");
            drainWalAndMatViewQueues();

            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when sym in (select s from blk)",
                    69,
                    "query is not allowed here"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv"));
            final String spaced = "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN   \n  sym IN (SELECT s FROM blk)";
            assertExceptionNoLeakCheck(spaced, spaced.indexOf("sym IN"), "query is not allowed here");
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            execute("create materialized view mv as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when sym in (select s from blk)",
                    48,
                    "query is not allowed here"
            );
            Assert.assertEquals("the existing policy must stay intact", "v < 2.0", expiryPredicate("mv"));
        });
    }

    @Test
    public void testCleanupIntervalMalformedValueRejected() throws Exception {
        // The CLEANUP EVERY stride must be <digits><unit s/m/h/d/w>, parsed by the same strict helper
        // as SAMPLE BY intervals. A lenient parse of "30ms" reads the trailing 's' as the unit and the
        // unparseable "30m" prefix as 1, silently storing a 1s cadence the user did not write.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 cleanup every 30ms",
                    93,
                    "expected single letter qualifier"
            );
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 cleanup every x5h",
                    91,
                    "expected single letter qualifier"
            );
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 cleanup every 0h",
                    91,
                    "zero is not a valid cleanup value"
            );
            // a well-formed stride still parses and round-trips
            execute("create materialized view mv as (select * from base) expire rows when v < 2.0 cleanup every 90m");
            drainWalAndMatViewQueues();
            assertQuery("select expire_cleanup_every from materialized_views()")
                    .noRandomAccess().noLeakCheck().returns("expire_cleanup_every\n90m\n");
        });
    }

    @Test
    public void testPredicateWithBindVariableRejected() throws Exception {
        // A stored predicate has no statement to supply bind values, so "v > $1" would fail on every
        // read with "undefined bind variable"; both DDL entry points reject it up front.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v > $1",
                    69,
                    "invalid EXPIRE ROWS predicate: bind variables are not supported"
            );
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when v > $1",
                    48,
                    "invalid EXPIRE ROWS predicate: bind variables are not supported"
            );
            Assert.assertNull("no policy must have been stored", expiryPredicate("mv"));
        });
    }

    @Test
    public void testPredicateWithLineCommentRejected() throws Exception {
        // The captured clause text is stored verbatim and embedded into single-line generated SQL (the
        // read filter, the cleanup survivor queries, SHOW CREATE output), where a line comment swallows
        // the closing tokens and fails every read of the view. All capture sites reject line comments;
        // a terminated block comment embeds safely and stays legal.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 -- note",
                    77,
                    "line comments are not supported in EXPIRE ROWS clauses"
            );
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < max(v) over (partition by sym) -- note",
                    104,
                    "line comments are not supported in EXPIRE ROWS clauses"
            );
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows keep latest partition by sym -- note",
                    93,
                    "line comments are not supported in EXPIRE ROWS clauses"
            );
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 /* dangling",
                    77,
                    "unterminated block comment in EXPIRE ROWS clause"
            );
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when v < 2.0 -- note",
                    56,
                    "line comments are not supported in EXPIRE ROWS clauses"
            );

            // a terminated block comment is preserved in the stored text and every read still works
            execute("alter materialized view mv set expire rows when /* half */ v < 2.0");
            drainWalAndMatViewQueues();
            Assert.assertEquals("/* half */ v < 2.0", expiryPredicate("mv"));
            assertQuery("select count() c from mv").noRandomAccess().expectSize().noLeakCheck().returns("c\n0\n");
        });
    }

    @Test
    public void testPredicateWithTrailingTokenRejected() throws Exception {
        // The expression parser stops at the first token it cannot absorb, but the FULL captured text
        // is what gets stored and embedded into every read's generated SQL; a leftover token there
        // fails every read. Validation requires the whole predicate to be one expression.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when v < 2.0 oops",
                    69,
                    "invalid EXPIRE ROWS predicate: unexpected token after expression: oops"
            );
            execute("create materialized view mv as (select * from base)");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "alter materialized view mv set expire rows when v < 2.0 oops",
                    48,
                    "invalid EXPIRE ROWS predicate: unexpected token after expression: oops"
            );
            Assert.assertNull("no policy must have been stored", expiryPredicate("mv"));
        });
    }

    @Test
    public void testRejectionCarriesTheUnderlyingReason() throws Exception {
        // Both EXPIRE ROWS validators wrap the reason they caught into their own message. The reason has
        // to be copied out of the caught exception first: SqlException.position() hands back the thread's
        // shared carrier and clears its sink, so reading the flyweight message after the wrapping
        // exception is built appends that message to itself and loses the reason. Under -ea the carrier
        // is a fresh instance and the loss is invisible, so these assertions name the reason explicitly
        // to pin what a production build (assertions off) must also say.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();

            // scalar WHEN, unknown column
            assertExceptionNoLeakCheck(
                    "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN nope > 1",
                    69,
                    "invalid EXPIRE ROWS predicate: Invalid column: nope"
            );
            // scalar WHEN, unknown function
            assertExceptionNoLeakCheck(
                    "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN nosuchfunc(v) > 1",
                    69,
                    "invalid EXPIRE ROWS predicate: unknown function name: nosuchfunc(DOUBLE)"
            );
            // window WHEN, unknown column in the OVER clause
            assertExceptionNoLeakCheck(
                    "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY nope)",
                    69,
                    "invalid EXPIRE ROWS policy: Invalid column: nope"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();
            // the ALTER path goes through the same validator
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN nope > 1",
                    48,
                    "invalid EXPIRE ROWS predicate: Invalid column: nope"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY nope)",
                    48,
                    "invalid EXPIRE ROWS policy: Invalid column: nope"
            );
            Assert.assertNull("no policy must have been stored", expiryPredicate("mv"));
        });
    }

    @Test
    public void testPredicateTextConvertsToColumnType() throws Exception {
        // Text compared with a numeric, CHAR or UUID column has to be a value of the column: a read and a sweep
        // convert it for each row, so text that does not convert fails them all. Text that converts is a value. The
        // error names the type of the text as the read does: a CHAR for a one-character text.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (i INT, l LONG, v DOUBLE, f FLOAT, c CHAR, by1 BYTE, sh SHORT, u UUID, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("INSERT INTO base VALUES (12, 1, 2.5, 2.5, 'x', 1, 7, '11111111-1111-1111-1111-111111111111', '2024-01-01T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            final String[][] rejected = {
                    {"i = 'abc'", "`abc` [STRING -> INT]"},
                    {"'abc' = i", "`abc` [STRING -> INT]"},
                    {"i = '1.5'", "`1.5` [STRING -> INT]"},
                    {"i = ''", "`` [STRING -> INT]"},
                    {"l = 'abc'", "`abc` [STRING -> LONG]"},
                    {"v = 'abc'", "`abc` [STRING -> DOUBLE]"},
                    {"f = 'abc'", "`abc` [STRING -> FLOAT]"},
                    {"c = 'abc'", "`abc` [STRING -> CHAR]"},
                    {"by1 = '300'", "`300` [STRING -> BYTE]"},
                    {"sh = '70000'", "`70000` [STRING -> SHORT]"},
                    {"u = 'abc'", "`abc` [STRING -> UUID]"},
                    // a one-character text is a CHAR, which converts to a number only as a digit
                    {"i = 'x'", "x [CHAR -> INT]"},
                    {"'x' = i", "x [CHAR -> INT]"},
                    {"l = 'x'", "x [CHAR -> LONG]"},
                    {"v = 'x'", "x [CHAR -> DOUBLE]"},
                    {"f = 'x'", "x [CHAR -> FLOAT]"},
                    {"by1 = 'x'", "x [CHAR -> BYTE]"},
                    {"sh = '-'", "- [CHAR -> SHORT]"}
            };
            for (String[] c : rejected) {
                assertExceptionNoLeakCheck(
                        "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN " + c[0],
                        69,
                        "invalid EXPIRE ROWS predicate: inconvertible value: " + c[1]
                );
                Assert.assertNull(engine.getTableTokenIfExists("mv"));
            }
            final String[][] accepted = {
                    // predicate, whether the only row expires
                    {"i = '12'", "true"},
                    {"'12' = i", "true"},
                    {"l = '1'", "true"},
                    {"v = '2.5'", "true"},
                    {"f = '2.5'", "true"},
                    {"c = 'x'", "true"},
                    {"by1 = '1'", "true"},
                    {"sh = '7'", "true"},
                    {"u = '11111111-1111-1111-1111-111111111111'", "true"},
                    {"u = '22222222-2222-2222-2222-222222222222'", "false"},
                    {"u = ''", "false"},
                    {"c = ''", "false"},
                    {"i = '13'", "false"}
            };
            for (String[] c : accepted) {
                execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN " + c[0]);
                drainWalAndMatViewQueues();
                assertQuery("SELECT count() FROM mv")
                        .noLeakCheck().noRandomAccess().expectSize()
                        .returns("count\n" + (Boolean.parseBoolean(c[1]) ? "0" : "1") + "\n");
                execute("DROP MATERIALIZED VIEW mv");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testEachPolicyReadKeepsItsOwnText() throws Exception {
        // Binding parses a text per policy read, and the plan reads the tokens of each text until the next bind. KEEP
        // HIGHEST leaves A's 3.0 and B's 7.0, KEEP LOWEST A's 1.0 and B's 5.0, WHEN v > 4 both A rows and KEEP LATEST
        // the same rows as KEEP HIGHEST.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 3.0, '2024-01-02T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-03T00:00:00.000000Z'),
                    ('B', 7.0, '2024-01-04T00:00:00.000000Z')""");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW hi AS (SELECT * FROM base) EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY k");
            execute("CREATE MATERIALIZED VIEW lo AS (SELECT * FROM base) EXPIRE ROWS KEEP LOWEST ON v PARTITION BY k");
            execute("CREATE MATERIALIZED VIEW val AS (SELECT * FROM base) EXPIRE ROWS WHEN v > 4");
            execute("CREATE MATERIALIZED VIEW lat AS (SELECT * FROM base) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("CREATE MATERIALIZED VIEW only_a AS (SELECT * FROM base) EXPIRE ROWS WHEN k = 'B'");
            execute("CREATE MATERIALIZED VIEW only_b AS (SELECT * FROM base) EXPIRE ROWS WHEN k = 'A'");
            drainWalAndMatViewQueues();

            assertQuery("SELECT h.k, h.v hv, l.v lv FROM hi h JOIN lo l ON (k) ORDER BY h.k")
                    .noLeakCheck()
                    .withPlanContaining("[v<max,false,true]")
                    .withPlanContaining("[min<v,false,true]")
                    .withBatchPlanContaining("filter: case(v < max, false, true)", "filter: case(v > min, false, true)")
                    .returns("""
                            k\thv\tlv
                            A\t3.0\t1.0
                            B\t7.0\t5.0
                            """);
            assertQuery("SELECT k, v FROM hi UNION ALL SELECT k, v FROM val UNION ALL SELECT k, v FROM lat UNION ALL SELECT k, v FROM lo ORDER BY k, v")
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            A\t1.0
                            A\t1.0
                            A\t3.0
                            A\t3.0
                            A\t3.0
                            B\t5.0
                            B\t7.0
                            B\t7.0
                            """);

            // A factory outlives its compile, and the next compile of the same compiler reuses the texts.
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory window = compiler.compile("SELECT k, v FROM hi ORDER BY k", sqlExecutionContext).getRecordCursorFactory();
                    RecordCursorFactory scalar = compiler.compile("SELECT k, v FROM only_a ORDER BY v", sqlExecutionContext).getRecordCursorFactory();
                    RecordCursorFactory latest = compiler.compile("SELECT k, v FROM lat ORDER BY k", sqlExecutionContext).getRecordCursorFactory();
                    RecordCursorFactory other = compiler.compile("SELECT k, v FROM only_b ORDER BY v", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final StringSink rows = new StringSink();
                printRows(window, rows);
                TestUtils.assertEquals("A\t3.0\nB\t7.0\n", rows);
                printRows(scalar, rows);
                TestUtils.assertEquals("A\t1.0\nA\t3.0\n", rows);
                printRows(latest, rows);
                TestUtils.assertEquals("A\t3.0\nB\t7.0\n", rows);
                printRows(other, rows);
                TestUtils.assertEquals("B\t5.0\nB\t7.0\n", rows);
            }
        });
    }

    @Test
    public void testPredicateThatOnlyFailsWhenWrappedRejected() throws Exception {
        // Validation binds the predicate wrapped as (RowExpiryUtil.appendKeepCase)
        //
        //   CASE WHEN (<predicate>) THEN false ELSE true END
        //
        // and QuestDB compiles a single-branch CASE WHEN (<column> = <constant>) into a switch, which
        // demands the two operands have the same type where '=' converts one of them. So this bind refuses
        // a cross-type equality that binds on its own. Some of those read each value as a number:
        // s = 12345 on a STRING column reads every non-numeric value as NULL. Others, such as k = 12345 on a
        // SYMBOL column, just match nothing. The strict bind refuses both at DDL time. The sweep itself does
        // not compile a switch: it reads the view through the keep-filter a read applies.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL INDEX, s STRING, i INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 'x', 1, 1.0, '2024-01-01T00:00:00.000000Z')");
            drainWalAndMatViewQueues();

            // the bare predicate binds - SELECT ... WHERE k = 12345 compiles and returns no rows - so
            // nothing but the wrapped bind can catch this one
            assertQuery("SELECT count() FROM base WHERE k = 12345")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertExceptionNoLeakCheck(
                    "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN k = 12345",
                    69,
                    "invalid EXPIRE ROWS predicate: type mismatch [expected=SYMBOL, actual=INT]"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            assertExceptionNoLeakCheck(
                    "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN s = 12345",
                    69,
                    "invalid EXPIRE ROWS predicate: type mismatch [expected=STRING, actual=INT]"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            // an implicit cast the bind folds reaches the DDL as an ImplicitCastException, which is a
            // RuntimeException rather than a CairoException, so the catch has to name it to report it as
            // an invalid policy instead of letting it escape
            assertExceptionNoLeakCheck(
                    "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN i = 'abc'",
                    69,
                    "invalid EXPIRE ROWS predicate: inconvertible value: `abc` [STRING -> INT]"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();

            // ALTER goes through the same validator
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN k = 12345",
                    48,
                    "invalid EXPIRE ROWS predicate: type mismatch [expected=SYMBOL, actual=INT]"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN i = 'abc'",
                    48,
                    "invalid EXPIRE ROWS predicate: inconvertible value: `abc` [STRING -> INT]"
            );
            Assert.assertNull("no policy must have been stored", expiryPredicate("mv"));
            // the view is still readable, which is what the rejection was protecting
            assertQuery("SELECT count() FROM mv").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");

            // The same comparison the switch rewrite rejects is accepted where no switch is built: a
            // matching type, an operator other than '=', and an '=' that is not the whole predicate.
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN k = 'a'");
            drainWalAndMatViewQueues();
            Assert.assertEquals("k = 'a'", expiryPredicate("mv"));
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN k != 12345");
            drainWalAndMatViewQueues();
            Assert.assertEquals("k != 12345", expiryPredicate("mv"));
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 2.0 OR k = 12345");
            drainWalAndMatViewQueues();
            Assert.assertEquals("v < 2.0 OR k = 12345", expiryPredicate("mv"));
            assertQuery("SELECT count() FROM mv").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

            // A designated-timestamp ordering comparison is flipped to a bare comparison on the read side,
            // and validating the sweep's CASE wrap must not refuse it.
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN ts < now()");
            drainWalAndMatViewQueues();
            Assert.assertEquals("ts < now()", expiryPredicate("mv"));
            assertQuery("SELECT count() FROM mv").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testStrandedUnrelatedMarkerLetsFactoryConvergeOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table policy_base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table target_base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view pending_source as (select * from policy_base)");
            execute("create materialized view target_mv as (select * from target_base)");
            drainWalAndMatViewQueues();

            final TableToken pendingSource = engine.verifyTableName("pending_source");
            final TableToken targetToken = engine.verifyTableName("target_mv");
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewState state = store.getViewState(targetToken);
            Assert.assertNotNull(state);
            final MatViewRefreshTask task = new MatViewRefreshTask();
            while (store.tryDequeueRefreshTask(task)) {
                // discard any CREATE-time work
            }

            engine.getMetadataCache().markExpiryPolicyPossible(pendingSource.getTableId());
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                final long pendingVersion = engine.getMetadataCache().getExpiryPolicyVersion();
                store.enqueueIncrementalRefresh(targetToken);
                job.run();
                Assert.assertFalse("an unrelated steady marker must not defer refresh",
                        store.tryDequeueRefreshTask(task));

                final RecordCursorFactory convergedFactory;
                Assert.assertTrue(state.tryLock());
                try {
                    Assert.assertEquals(pendingVersion, state.getRecordFactoryExpiryPolicyVersion());
                    convergedFactory = state.acquireRecordFactory();
                    Assert.assertNotNull(convergedFactory);
                    state.returnRecordFactory(
                            convergedFactory,
                            state.getRecordToRowCopier(),
                            state.getRecordRowCopierMetadataVersion(),
                            state.getRecordFactoryExpiryPolicyVersion()
                    );
                } finally {
                    state.unlock();
                }

                store.enqueueIncrementalRefresh(targetToken);
                job.run();
                Assert.assertFalse("a second refresh at the same pending version must not defer",
                        store.tryDequeueRefreshTask(task));
                Assert.assertTrue(state.tryLock());
                try {
                    final RecordCursorFactory reusedFactory = state.acquireRecordFactory();
                    Assert.assertSame("the steady unrelated marker must not cause repeated recompilation",
                            convergedFactory, reusedFactory);
                    state.returnRecordFactory(
                            reusedFactory,
                            state.getRecordToRowCopier(),
                            state.getRecordRowCopierMetadataVersion(),
                            state.getRecordFactoryExpiryPolicyVersion()
                    );
                } finally {
                    state.unlock();
                }
            } finally {
                engine.getMetadataCache().cancelExpiryPolicyUpdate(pendingSource.getTableId());
            }
        });
    }

    @Test
    public void testPendingDropIsDriftInsteadOfStablePolicyConflict() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view source_mv as (select * from base) expire rows when v < 0");
            drainWalAndMatViewQueues();

            final TableToken sourceToken = engine.verifyTableName("source_mv");
            engine.getMetadataCache().markExpiryPolicyPossible(sourceToken.getTableId());
            final ExpiryReadPolicy previousPolicy = sqlExecutionContext.getExpiryReadPolicy();
            final CharSequence previousMaterializingViewName = sqlExecutionContext.getExpiryMaterializingViewName();
            sqlExecutionContext.setExpiryReadPolicy(ExpiryReadPolicy.REJECT, "dependent_mv");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertThrows(
                        "a pending DROP must defer instead of invalidating from the old active predicate",
                        ExpiryPolicyVersionChangedException.class,
                        () -> compiler.compile("select * from source_mv", sqlExecutionContext)
                );
            } finally {
                sqlExecutionContext.setExpiryReadPolicy(previousPolicy, previousMaterializingViewName);
                engine.getMetadataCache().cancelExpiryPolicyUpdate(sourceToken.getTableId());
            }
        });
    }

    @Test
    public void testPendingUnrelatedSourceDoesNotDeferLiveViewRefresh() throws Exception {
        // Force the seed turn to yield with its base reader pinned, even on fast hosts.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("create table policy_base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table lv_base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into lv_base values ('A', 1.0, '2024-01-01T00:00:00.000000Z')");
            execute("create materialized view pending_source as (select * from policy_base)");
            drainWalAndMatViewQueues();
            execute("create live view unrelated_lv flush every 1s start from beginning as "
                    + "select ts, v, count(*) over (partition by sym order by ts "
                    + "rows between 1_000_000 preceding and current row) as rn from lv_base");

            final TableToken pendingSource = engine.verifyTableName("pending_source");
            final TableToken lvBase = engine.verifyTableName("lv_base");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("unrelated_lv");
            Assert.assertNotNull(instance);

            engine.getMetadataCache().markExpiryPolicyPossible(pendingSource.getTableId());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final long baseWriterTxn = engine.getTableSequencerAPI().getTxnTracker(lvBase).getWriterTxn();
                Assert.assertTrue("an unrelated steady marker must not defer a live-view seed turn",
                        job.refreshInstanceForTest(instance, baseWriterTxn));
                Assert.assertNotNull(instance.getSeedBaseReader());
                Assert.assertEquals(0L, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isInvalid());
            } finally {
                engine.getMetadataCache().cancelExpiryPolicyUpdate(pendingSource.getTableId());
                // The instance owns the seed reader across turns; closing the job does not release it.
                execute("DROP LIVE VIEW unrelated_lv");
            }
        });
    }

    @Test
    public void testPendingRelevantSourceDefersLiveViewWithoutFailureAccounting() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view source_mv as (select * from base)");
            drainWalAndMatViewQueues();
            execute("create live view dependent_lv flush every 1s start from now as "
                    + "select ts, v, count(*) over (partition by sym order by ts "
                    + "rows between 1_000_000 preceding and current row) as rn from source_mv");

            final TableToken sourceToken = engine.verifyTableName("source_mv");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("dependent_lv");
            Assert.assertNotNull(instance);
            final long faultsBefore = instance.getRefreshFaultCount();

            engine.getMetadataCache().markExpiryPolicyPossible(sourceToken.getTableId());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                Assert.assertFalse(job.refreshInstanceForTest(instance, instance.getLastProcessedSeqTxn()));
                Assert.assertEquals("pending-policy deferral must not consume live-view failure accounting",
                        faultsBefore, instance.getRefreshFaultCount());
                Assert.assertFalse("pending-policy deferral must not invalidate the live view", instance.isInvalid());
            } finally {
                engine.getMetadataCache().cancelExpiryPolicyUpdate(sourceToken.getTableId());
            }
        });
    }

    @Test
    public void testPendingRelevantSourceDefersSameRefreshKind() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create materialized view source_mv as (select * from base)");
            execute("create materialized view dependent_mv refresh manual deferred as (select * from source_mv)");
            drainWalAndMatViewQueues();

            final TableToken sourceToken = engine.verifyTableName("source_mv");
            final TableToken dependentToken = engine.verifyTableName("dependent_mv");
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewState state = store.getViewState(dependentToken);
            Assert.assertNotNull(state);

            final MatViewRefreshTask task = new MatViewRefreshTask();
            while (store.tryDequeueRefreshTask(task)) {
                // discard CREATE-time work so every assertion below observes only its explicit request
            }

            engine.getMetadataCache().markExpiryPolicyPossible(sourceToken.getTableId());
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                store.enqueueIncrementalRefresh(dependentToken);
                job.run();
                Assert.assertTrue("incremental deferral must enqueue a replacement task",
                        store.tryDequeueRefreshTask(task));
                Assert.assertEquals(MatViewRefreshTask.INCREMENTAL_REFRESH, task.operation);
                Assert.assertEquals(dependentToken, task.matViewToken);

                final long rangeFrom = 11L;
                final long rangeTo = Long.MAX_VALUE - 1;
                store.enqueueRangeRefresh(dependentToken, rangeFrom, rangeTo);
                job.run();
                Assert.assertTrue("range deferral must enqueue a replacement task",
                        store.tryDequeueRefreshTask(task));
                Assert.assertEquals(MatViewRefreshTask.RANGE_REFRESH, task.operation);
                Assert.assertEquals(rangeFrom, task.rangeFrom);
                Assert.assertEquals(rangeTo, task.rangeTo);

                state.markAsPendingFullRefreshForTesting();
                final Object fullOwner = state.getPendingFullRefreshOwnerForTesting();
                Assert.assertNotNull(fullOwner);
                store.enqueueFullRefresh(dependentToken, fullOwner);
                job.run();
                Assert.assertTrue("full deferral must enqueue a replacement task",
                        store.tryDequeueRefreshTask(task));
                Assert.assertEquals(MatViewRefreshTask.FULL_REFRESH, task.operation);
                Assert.assertSame(fullOwner, task.fullRefreshOwner);

                Assert.assertFalse("pending-source deferral must not invalidate the dependent", state.isInvalid());
                Assert.assertFalse("only the exact deferred request may remain queued", store.tryDequeueRefreshTask(task));
            } finally {
                engine.getMetadataCache().cancelExpiryPolicyUpdate(sourceToken.getTableId());
            }
        });
    }

    @Test
    public void testStructuralPolicySelectDenialKeepsAuthorizationIdentity() throws Exception {
        // A KEEP or window policy is validated by compiling the read the view would run, under the caller's
        // security context. A missing SELECT on the policy column must surface as the authorization error
        // itself, the way a scalar policy's missing SELECT does, so HTTP answers 403 rather than the 400 of
        // an invalid policy. Nothing is stored for the refused ALTER.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();
            try (
                    SqlExecutionContext denyContext = new SqlExecutionContextImpl(engine, 1).with(
                            new DenyPolicyColumnSelectSecurityContext(),
                            bindVariableService,
                            null,
                            -1,
                            null
                    )
            ) {
                for (String policy : new String[]{
                        "KEEP HIGHEST ON v PARTITION BY k",
                        "WHEN v < max(v) OVER (PARTITION BY k)"
                }) {
                    try {
                        execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS " + policy, denyContext);
                        Assert.fail("expected SELECT denial for " + policy);
                    } catch (SqlException e) {
                        Assert.fail("authorization error was wrapped as SqlException for " + policy + ": " + e.getFlyweightMessage());
                    } catch (CairoException e) {
                        Assert.assertTrue(policy, e.isAuthorizationError());
                        TestUtils.assertContains(e.getFlyweightMessage(), "permission denied [select on mv(v)]");
                    }
                    drainWalQueue();
                    try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                        Assert.assertNull(policy, metadata.getExpiryPredicate());
                    }
                }
            }
        });
    }

    @Test
    public void testRootLevelAggregatePredicateRejected() throws Exception {
        // The sweep's keep-filter embeds the predicate as a CASE argument, where an aggregate is illegal. The
        // function parser rejects an aggregate only when it is an argument of another function, so a
        // bare root-level aggregate binds fine at validation; the explicit check closes that gap.
        assertMemoryLeak(() -> {
            execute("create table base (flag boolean, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when bool_and(flag)",
                    69,
                    "invalid EXPIRE ROWS predicate: aggregate functions are not supported"
            );
            // an aggregate nested under an operator is rejected by the function parser
            assertExceptionNoLeakCheck(
                    "create materialized view mv as (select * from base) expire rows when max(v) > 1.0",
                    69,
                    "invalid EXPIRE ROWS predicate"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testCreateLiveViewOverPoliciedViewRejected() throws Exception {
        // A live view reads its base raw, so a base carrying an EXPIRE ROWS policy would feed it
        // the very rows the policy expires. That is the same danger that makes a materialized view
        // over such a base illegal. The statement has to fail and leave no view behind.
        //
        // The first live view here is the control. It shows that a materialized view is a fine
        // base to build on, so the second one can only be failing because of the policy.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv_open AS (SELECT * FROM base)");
            execute("CREATE MATERIALIZED VIEW mv_policied AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            execute("CREATE LIVE VIEW lv_open FLUSH EVERY 1s START FROM NOW AS "
                    + "SELECT ts, v, count(*) OVER (PARTITION BY sym ORDER BY ts "
                    + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM mv_open");
            Assert.assertNotNull("a materialized view must be a legal live view base", engine.getTableTokenIfExists("lv_open"));

            // The position lands on the base table name.
            assertExceptionNoLeakCheck(
                    "CREATE LIVE VIEW lv_blocked FLUSH EVERY 1s START FROM NOW AS "
                            + "SELECT ts, v, count(*) OVER (PARTITION BY sym ORDER BY ts "
                            + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM mv_policied",
                    180,
                    "cannot materialize view 'lv_blocked': source materialized view 'mv_policied' "
                            + "has an active EXPIRE ROWS policy"
            );
            Assert.assertNull("no live view may survive over a policied base", engine.getTableTokenIfExists("lv_blocked"));
        });
    }

    @Test
    public void testCreateViewJoiningPoliciedViewRejected() throws Exception {
        // The no-policied-chains rule covers JOINED tables, not only the base: refresh cannot
        // evaluate a now()-based policy at all, so the chain is rejected up front like a policied
        // base.
        assertMemoryLeak(() -> {
            execute("create table b (sym symbol, bv double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table base2 (sym symbol, vv double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            execute("create materialized view v as (select * from base2) expire rows when vv < 2.0");
            drainWalAndMatViewQueues();

            assertExceptionNoLeakCheck(
                    "create materialized view m2 with base b as (select b.ts, b.sym, first(v.vv) vv from b join v on (sym) sample by 1d)",
                    91,
                    "cannot materialize view 'm2': source materialized view 'v' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("m2"));
        });
    }

    @Test
    public void testSetExpireOnViewJoinedByAnotherViewInvalidatesOnNextRefresh() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE b (sym SYMBOL, bv DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE base2 (sym SYMBOL, vv DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base2)");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW m2 WITH BASE b AS
                    (SELECT b.ts, b.sym, first(v.vv) vv FROM b JOIN v ON (sym) SAMPLE BY 1d)""");
            drainWalAndMatViewQueues();

            execute("ALTER MATERIALIZED VIEW v SET EXPIRE ROWS WHEN vv < 2.0");
            drainWalAndMatViewQueues();
            Assert.assertNotNull("policy must be accepted without a catalogue dependency scan", expiryPredicate("v"));

            execute("""
                    INSERT INTO base2 VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO b VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 20.0, '2024-01-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            assertQuery("select view_status, invalidation_reason from materialized_views where view_name = 'm2'")
                    .noLeakCheck().noRandomAccess()
                    .returns("view_status\tinvalidation_reason\n"
                            + "invalid\tcannot materialize view 'm2': source materialized view 'v' has an active EXPIRE ROWS policy\n");
        });
    }

    @Test
    public void testCreateMatViewReadingPoliciedViewFromSubqueryRejected() throws Exception {
        // A sub-query in the WHERE clause reads the policied view just as a JOIN does, so CREATE has to
        // refuse it for the same reason: refresh would read v through the read filter and materialize a
        // filtered result. The sub-query hangs off an expression model rather than a join model, which is
        // the one reference form the reference collector used to walk past.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE b (sym SYMBOL, bv DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE base2 (sym SYMBOL, vv DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base2) EXPIRE ROWS WHEN vv < 2.0");
            execute("CREATE MATERIALIZED VIEW clean AS (SELECT * FROM base2)");
            drainWalAndMatViewQueues();
            Assert.assertNotNull("v must carry the policy under test", expiryPredicate("v"));

            // IN (SELECT ...) that the optimiser leaves as a sub-query
            assertExceptionNoLeakCheck(
                    """
                            CREATE MATERIALIZED VIEW m1 WITH BASE b AS
                            (SELECT ts, sym, first(bv) bv FROM b WHERE sym IN (SELECT sym FROM v) SAMPLE BY 1d)""",
                    110,
                    "cannot materialize view 'm1': source materialized view 'v' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("m1"));

            // a scalar sub-query, which names v nowhere else in the model tree
            assertExceptionNoLeakCheck(
                    """
                            CREATE MATERIALIZED VIEW m2 WITH BASE b AS
                            (SELECT ts, sym, first(bv) bv FROM b WHERE bv > (SELECT max(vv) FROM v) SAMPLE BY 1d)""",
                    112,
                    "cannot materialize view 'm2': source materialized view 'v' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("m2"));

            // v reached through a sub-query nested inside another sub-query
            assertExceptionNoLeakCheck(
                    """
                            CREATE MATERIALIZED VIEW m3 WITH BASE b AS
                            (SELECT ts, sym, first(bv) bv FROM b
                             WHERE sym IN (SELECT sym FROM base2 WHERE sym IN (SELECT sym FROM v)) SAMPLE BY 1d)""",
                    147,
                    "cannot materialize view 'm3': source materialized view 'v' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("m3"));

            // The sub-query sits in the WHERE of an outer SELECT, which the optimiser moves into a model it
            // builds for it. The parser's per-model sub-query index does not follow the move, so only a walk
            // of the expression itself still finds v here.
            assertExceptionNoLeakCheck(
                    """
                            CREATE MATERIALIZED VIEW m5 WITH BASE b AS
                            (SELECT * FROM (SELECT ts, sym, first(bv) bv FROM b SAMPLE BY 1d)
                             WHERE bv > (SELECT max(vv) FROM v))""",
                    142,
                    "cannot materialize view 'm5': source materialized view 'v' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("m5"));

            // the same shape over a policy-free view is accepted, so the rejections above come from the
            // policy and not from the sub-query itself
            execute("""
                    CREATE MATERIALIZED VIEW m4 WITH BASE b AS
                    (SELECT ts, sym, first(bv) bv FROM b WHERE sym IN (SELECT sym FROM clean) SAMPLE BY 1d)""");
            drainWalAndMatViewQueues();
            Assert.assertNotNull(engine.getTableTokenIfExists("m4"));
        });
    }

    @Test
    public void testSetExpireOnViewReadFromSubqueryInvalidatesOnNextRefresh() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE b (sym SYMBOL, bv DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE base2 (sym SYMBOL, vv DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base2)");
            execute("CREATE MATERIALIZED VIEW scalar_v AS (SELECT * FROM base2)");
            execute("CREATE MATERIALIZED VIEW outer_v AS (SELECT * FROM base2)");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW m1 WITH BASE b AS
                    (SELECT ts, sym, first(bv) bv FROM b WHERE sym IN (SELECT sym FROM v) SAMPLE BY 1d)""");
            execute("""
                    CREATE MATERIALIZED VIEW m2 WITH BASE b AS
                    (SELECT ts, sym, first(bv) bv FROM b WHERE bv > (SELECT max(vv) FROM scalar_v) SAMPLE BY 1d)""");
            // the sub-query in an outer WHERE, which the optimiser moves into a model of its own
            execute("""
                    CREATE MATERIALIZED VIEW m3 WITH BASE b AS
                    (SELECT * FROM (SELECT ts, sym, first(bv) bv FROM b SAMPLE BY 1d)
                     WHERE sym IN (SELECT sym FROM outer_v))""");
            drainWalAndMatViewQueues();

            execute("ALTER MATERIALIZED VIEW v SET EXPIRE ROWS WHEN vv < 2.0");
            execute("ALTER MATERIALIZED VIEW scalar_v SET EXPIRE ROWS WHEN vv < 2.0");
            execute("ALTER MATERIALIZED VIEW outer_v SET EXPIRE ROWS WHEN vv < 2.0");
            drainWalAndMatViewQueues();
            Assert.assertNotNull(expiryPredicate("v"));
            Assert.assertNotNull(expiryPredicate("scalar_v"));
            Assert.assertNotNull(expiryPredicate("outer_v"));

            execute("""
                    INSERT INTO base2 VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO b VALUES
                    ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 20.0, '2024-01-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views "
                    + "where view_name in ('m1', 'm2', 'm3') order by view_name")
                    .noLeakCheck()
                    .returns("view_name\tview_status\tinvalidation_reason\n"
                            + "m1\tinvalid\tcannot materialize view 'm1': source materialized view 'v' has an active EXPIRE ROWS policy\n"
                            + "m2\tinvalid\tcannot materialize view 'm2': source materialized view 'scalar_v' has an active EXPIRE ROWS policy\n"
                            + "m3\tinvalid\tcannot materialize view 'm3': source materialized view 'outer_v' has an active EXPIRE ROWS policy\n");
        });
    }

    @Test
    public void testCreateViewOverPoliciedBaseRejected() throws Exception {
        // A materialized view must not derive from a base that carries an EXPIRE ROWS policy: refresh reads
        // the RAW base, so it would copy the base's expired-but-not-yet-reclaimed rows.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            execute("create materialized view a as (select * from base) expire rows when v < 2.0");
            drainWalAndMatViewQueues();

            assertExceptionNoLeakCheck(
                    "create materialized view b as (select * from a)",
                    45,
                    "cannot materialize view 'b': source materialized view 'a' has an active EXPIRE ROWS policy"
            );
            Assert.assertNull(engine.getTableTokenIfExists("b"));
        });
    }

    @Test
    public void testCreateDependentDuringExpiryMetaSwapRejected() throws Exception {
        // A pending publication cannot pass the stable CREATE guard. Once publication is stable, CREATE
        // reports the canonical source-policy conflict.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table unrelated_mv_base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table unrelated_lv_base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            execute("create materialized view a as (select * from base)");
            drainWalAndMatViewQueues();

            final TableToken aToken = engine.verifyTableName("a");
            final CountDownLatch swapBarrierReached = new CountDownLatch(1);
            final CountDownLatch resumeSwap = new CountDownLatch(1);
            final AtomicReference<Throwable> applyError = new AtomicReference<>();

            // Sequence the policy change, then pause its WAL application inside the publication window.
            execute("alter materialized view a set expire rows when v < 2.0");

            // Pause the WAL-apply writer after it marks the transition and before it swaps _meta: exactly the
            // window in which a's on-disk metadata still reports no policy.
            TableWriter.setExpiryMetaSwapBarrier(() -> {
                swapBarrierReached.countDown();
                try {
                    if (!resumeSwap.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out resuming the _meta swap");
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
            }, "expire-apply");

            try {
                applyThread.start();
                Assert.assertTrue(
                        "writer did not reach the pre-swap barrier",
                        swapBarrierReached.await(30, TimeUnit.SECONDS)
                );

                final ExpiryReadPolicy previousPolicy = sqlExecutionContext.getExpiryReadPolicy();
                final CharSequence previousMaterializingViewName = sqlExecutionContext.getExpiryMaterializingViewName();
                sqlExecutionContext.setExpiryReadPolicy(ExpiryReadPolicy.REJECT, "pending_probe");
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    Assert.assertThrows(
                            "REJECT compilation must surface a pending first SET even though _meta has no predicate yet",
                            ExpiryPolicyVersionChangedException.class,
                            () -> compiler.compile("select * from a", sqlExecutionContext)
                    );
                } finally {
                    sqlExecutionContext.setExpiryReadPolicy(previousPolicy, previousMaterializingViewName);
                }

                execute("create materialized view unrelated_mv as (select * from unrelated_mv_base)");
                execute("create live view unrelated_lv flush every 1s start from now as "
                        + "select ts, v, count(*) over (partition by sym order by ts "
                        + "rows between 1_000_000 preceding and current row) as rn from unrelated_lv_base");
                Assert.assertNotNull("unrelated MV CREATE must ignore a steady pending marker",
                        engine.getTableTokenIfExists("unrelated_mv"));
                Assert.assertNotNull("unrelated LV CREATE must ignore a steady pending marker",
                        engine.getTableTokenIfExists("unrelated_lv"));

                boolean rejected = false;
                try {
                    execute("create materialized view b as (select * from a)");
                } catch (SqlException e) {
                    rejected = true;
                    TestUtils.assertContains(e.getFlyweightMessage(), "too many row-expiry policy changes during materialized view compilation");
                }
                Assert.assertTrue("CREATE must be rejected while a's policy change is in flight", rejected);
                Assert.assertNull("the half-created dependent must be rolled back", engine.getTableTokenIfExists("b"));
            } finally {
                resumeSwap.countDown();
                TableWriter.setExpiryMetaSwapBarrier(null);
                applyThread.join(TimeUnit.SECONDS.toMillis(30));
            }

            Assert.assertFalse("WAL apply did not finish", applyThread.isAlive());
            if (applyError.get() != null) {
                throw new AssertionError("WAL apply failed", applyError.get());
            }
            drainWalAndMatViewQueues();

            // The invariant the guards protect: a carries the policy and has no dependent over it.
            Assert.assertNotNull("a must carry the policy once the ALTER lands", expiryPredicate("a"));
            Assert.assertNull("no dependent may exist over the policied view", engine.getTableTokenIfExists("b"));
            Assert.assertFalse("a must not be suspended", engine.getTableSequencerAPI().isSuspended(aToken));
            assertExceptionNoLeakCheck(
                    "create materialized view b as (select * from a)",
                    45,
                    "cannot materialize view 'b': source materialized view 'a' has an active EXPIRE ROWS policy"
            );
        });
    }

    @Test
    public void testSetExpireOnViewWithDependentsInvalidatesOnRefresh() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            execute("create materialized view a as (select * from base)");
            drainWalAndMatViewQueues();
            execute("create materialized view b as (select * from a)");
            drainWalAndMatViewQueues();

            execute("alter materialized view a set expire rows when v < 2.0");
            drainWalAndMatViewQueues();

            Assert.assertNotNull("policy must be accepted regardless of dependents", expiryPredicate("a"));
            assertQuery("select view_status, invalidation_reason from materialized_views where view_name = 'b'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\tinvalidation_reason\n"
                            + "invalid\tcannot materialize view 'b': source materialized view 'a' has an active EXPIRE ROWS policy\n");

            execute("alter materialized view a drop expire rows");
            drainWalAndMatViewQueues();
            assertQuery("select view_status from materialized_views where view_name = 'b'")
                    .noLeakCheck().noRandomAccess()
                    .returns("view_status\ninvalid\n");

            execute("refresh materialized view b full");
            drainWalAndMatViewQueues();
            assertQuery("select view_status, invalidation_reason from materialized_views where view_name = 'b'")
                    .noLeakCheck().noRandomAccess()
                    .returns("view_status\tinvalidation_reason\nvalid\t\n");
        });
    }

    @Test
    public void testSequencedUnappliedExpireIsNotActiveAndApplyInvalidatesDependent() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();
            execute("create materialized view a as (select * from base)");
            drainWalAndMatViewQueues();

            final TableToken aToken = engine.verifyTableName("a");
            final SeqTxnTracker aTracker = engine.getTableSequencerAPI().getTxnTracker(aToken);

            // Sequence ALTER a SET EXPIRE while a has no dependents (statement-time check passes), but do NOT
            // apply it: committed-but-not-applied, so a's _meta still carries no policy.
            execute("alter materialized view a set expire rows when v < 2.0");
            Assert.assertTrue(
                    "precondition: SET EXPIRE must be sequenced but not applied",
                    aTracker.getWriterTxn() < aTracker.getSeqTxn()
            );

            // A sequenced but unapplied operation is not active, so CREATE is admitted.
            execute("create materialized view b as (select * from a)");
            Assert.assertNotNull("dependent view b must be created", engine.getTableTokenIfExists("b"));
            Assert.assertTrue(
                    "creating b must not apply a's pending SET EXPIRE",
                    aTracker.getWriterTxn() < aTracker.getSeqTxn()
            );

            // Apply accepts the policy without a replica-local dependency decision. The ensuing stable
            // dependent refresh observes the active policy and invalidates b canonically.
            drainWalAndMatViewQueues();

            Assert.assertFalse("a must stay unsuspended", engine.getTableSequencerAPI().isSuspended(aToken));
            Assert.assertNotNull("the accepted policy must be published", expiryPredicate("a"));
            assertQuery("select view_status, invalidation_reason from materialized_views where view_name = 'b'")
                    .noLeakCheck().noRandomAccess()
                    .returns("view_status\tinvalidation_reason\n"
                            + "invalid\tcannot materialize view 'b': source materialized view 'a' has an active EXPIRE ROWS policy\n");
        });
    }

    @Test
    public void testFailedCleanupRetriesOnNextGlobalTick() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("CREATE TABLE base (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1.0, '2024-01-01T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN v < 0 CLEANUP EVERY 1h""");
            drainWalAndMatViewQueues();
            engine.getMetadataCache().hydrateAllTables();

            final int[] attempts = {0};
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine) {
                @Override
                public boolean cleanupTable(TableToken tableToken, String predicate) {
                    if (attempts[0]++ == 0) {
                        throw new RuntimeException("injected cleanup failure");
                    }
                    return false;
                }
            }) {
                Assert.assertFalse(job.runNow());
                Assert.assertEquals(1, attempts[0]);
                setCurrentMicros(JAN_10 + 999_999L);
                Assert.assertFalse(job.runNow());
                Assert.assertEquals(1, attempts[0]);
                setCurrentMicros(JAN_10 + 1_000_000L);
                Assert.assertFalse(job.runNow());
                Assert.assertEquals(2, attempts[0]);
            }
        });
    }

    @Test
    public void testLookBackClockPredicateReclaimsPhysically() throws Exception {
        // The canonical retention predicate "ts < dateadd('d', -1, now())" is proven monotonic (a
        // look-back offset on a bare clock advances with the clock), so the cleanup job physically
        // reclaims under it: the fully-expired old partition is wiped, the partly-recent one and the
        // active one stay, and the visible set is unchanged.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('MID', 2.0, '2024-01-09T12:00:00.000000Z'),
                    ('NEW', 3.0, '2024-01-10T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts < dateadd('d', -1, now())");
            drainWalAndMatViewQueues();

            // now()=Jan10, threshold=Jan09 00:00 -> OLD expired; MID and NEW visible.
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nMID\nNEW\n");
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n3\t3\n");

            final boolean worked = runCleanup("mv");
            drainWalAndMatViewQueues();
            Assert.assertTrue("look-back clock policy must physically reclaim", worked);
            assertQuery("select count() p, sum(numRows) r from table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nMID\nNEW\n");
        });
    }

    @Test
    public void testNanosecondClockSpellingsReclaimAndPrune() throws Exception {
        // now_ns() and systimestamp_ns() are wall clocks, so "ts < <clock>" must behave exactly as its
        // microsecond spelling does: materialized_views() reports FILTER_AND_RECLAIM and the sweep wipes the
        // wholly-expired partition. A clock the classifier does not know by name reports FILTER_ONLY and
        // reclaims nothing.
        // Only the runtime-constant clocks (now/now_ns) reduce to a timestamp interval;
        // systimestamp/systimestamp_ns evaluate per row, so their comparison stays a filter.
        assertMemoryLeak(() -> {
            for (String clock : new String[]{"now_ns()", "systimestamp_ns()"}) {
                setCurrentMicros(JAN_10);
                execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO base VALUES
                        ('OLD', 1.0, '2024-01-05T00:00:00.000000Z'),
                        ('NEW', 2.0, '2024-01-20T00:00:00.000000Z')""");
                drainWalAndMatViewQueues();
                execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts < " + clock);
                drainWalAndMatViewQueues();

                assertQuery("SELECT expire_enforcement FROM materialized_views() WHERE view_name = 'mv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("expire_enforcement\nFILTER_AND_RECLAIM\n");

                printSql("EXPLAIN SELECT * FROM mv");
                final boolean batch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
                if (Chars.equals(clock, "now_ns()")) {
                    // A runtime-constant clock reduces the keep filter to a timestamp interval, and the scan
                    // prunes partitions.
                    TestUtils.assertContains(sink, batch ? "Interval Scan" : "Interval forward scan");
                    TestUtils.assertNotContains(sink, batch ? "filter:" : "not (");
                } else {
                    TestUtils.assertContains(sink, batch ? "Table Scan" : "Frame forward scan");
                }

                assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nNEW\n");
                assertQuery("SELECT count() p FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");

                Assert.assertTrue("a nanosecond clock policy must reclaim [clock=" + clock + ']', runCleanup("mv"));
                drainWalAndMatViewQueues();
                assertQuery("SELECT count() p FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n1\n");
                assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nNEW\n");

                execute("DROP MATERIALIZED VIEW mv");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testCaseMismatchedClockThresholdReclaimsViaFastPath() throws Exception {
        // A micros designated timestamp whose EXPIRE predicate spells the column in a different case (TS vs
        // ts). The monotonicity classifier resolves the column case-insensitively and proves the policy
        // monotonic, so cleanup runs; the bounds fast path must resolve the operand the same way. If it does
        // not, the sweep falls to the survivor scan with the SKIP generation cache ON, and that content-keyed
        // cache remembers a still-live partition as SKIP and never reclaims it as now() advances past the
        // threshold. One job instance sweeps twice (the cache lives on the job) with the clock advanced
        // between, so a stalled second sweep is observable.
        assertMemoryLeak(() -> {
            setCurrentMicros(FEB_10);
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', 1.0, '2024-01-15T00:00:00.000000Z'),
                    ('NEW', 2.0, '2024-06-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            // The column is `ts`; the policy spells it `TS`.
            execute("create materialized view mv as (select * from base) expire rows when TS < dateadd('d', -30, now())");
            drainWalAndMatViewQueues();
            final TableToken token = engine.verifyTableName("mv");
            final String predicate = expiryPredicate("mv");
            Assert.assertEquals("TS < dateadd('d', -30, now())", predicate);
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");

            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                // Sweep 1 at 2024-02-10: 30-day threshold is 2024-01-11, so OLD (2024-01-15) is still fully
                // live -> classified SKIP by the bounds fast path.
                Assert.assertFalse("nothing expired at the first sweep", job.cleanupTable(token, predicate));
                drainWalAndMatViewQueues();
                assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");

                // Advance ~3 weeks: threshold 2024-01-31 now exceeds OLD's day, so the SECOND sweep of the
                // SAME job must reclaim OLD. A content-keyed SKIP cache would stall here.
                setCurrentMicros(MAR_01);
                Assert.assertTrue("OLD must reclaim once now() advances past the threshold",
                        job.cleanupTable(token, predicate));
                // The case-mismatched operand still takes the no-scan bounds fast path: a wholly-expired
                // partition is classified from its [floor, nextFloor) bounds, so no survivor scan runs.
                Assert.assertEquals("case-mismatched operand must take the no-scan bounds fast path",
                        0, job.getScalarPartitionScanCount());
            }
            drainWalAndMatViewQueues();
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n1\n");
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\n");
        });
    }

    @Test
    public void testNanosClockThresholdReclaimsAsClockAdvances() throws Exception {
        // A TIMESTAMP_NS designated column uses the same partition-bounds fast path as a micros column.
        // expiryTimestampThreshold converts the micros T that now() gives into the nanos of the column, so
        // both sweeps classify the partition from its bounds and do no scan. The job must still follow the
        // clock. A partition that has no expired row at one sweep must reclaim when now() moves past the
        // threshold. One job instance does two sweeps, and the clock moves between them.
        assertMemoryLeak(() -> {
            setCurrentMicros(FEB_10);
            execute("create table base (sym symbol, v double, ts timestamp_ns) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', 1.0, '2024-01-15T00:00:00.000000Z'),
                    ('NEW', 2.0, '2024-06-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts < dateadd('d', -30, now())");
            drainWalAndMatViewQueues();
            final TableToken token = engine.verifyTableName("mv");
            final String predicate = expiryPredicate("mv");
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            // The NS-vs-micros clock comparison hides OLD only once now() advances: at 2024-02-10 both rows are
            // within the 30-day window and visible.
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\nOLD\n");

            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                // Sweep 1 at 2024-02-10: threshold 2024-01-11, so OLD (2024-01-15) is still fully live -> SKIP.
                Assert.assertFalse("nothing expired at the first sweep", job.cleanupTable(token, predicate));
                drainWalAndMatViewQueues();
                assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");

                // Advance ~3 weeks: threshold 2024-01-31 now exceeds OLD's day, so the SECOND sweep of the SAME
                // job must reclaim OLD. A content-keyed SKIP cache would stall here.
                setCurrentMicros(MAR_01);
                Assert.assertTrue("OLD must reclaim once now() advances past the threshold",
                        job.cleanupTable(token, predicate));
                Assert.assertEquals("a nanos designated timestamp must use the no-scan bounds fast path",
                        0, job.getScalarPartitionScanCount());
            }
            drainWalAndMatViewQueues();
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n1\n");
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\n");
        });
    }

    @Test
    public void testClockPolicyDefersCompactionUntilPartitionMostlyExpired() throws Exception {
        // A clock threshold moves through a partition, so the partition that holds the threshold is partly
        // expired at EVERY sweep. Compaction rewrites all of the rows that stay. Without a minimum fraction,
        // the job copies those rows at each sweep: about 11 times across one day of hourly sweeps on a daily
        // partition. The minimum fraction makes the job wait until a large enough fraction of the partition
        // is expired. The delay costs disk space only. The read filter hides the expired rows in both cases,
        // so the visible rows are the same before and after.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-15T00:00:00.000000Z'),
                    ('b', 2.0, '2024-01-15T06:00:00.000000Z'),
                    ('c', 3.0, '2024-01-15T12:00:00.000000Z'),
                    ('d', 4.0, '2024-01-15T18:00:00.000000Z'),
                    ('e', 5.0, '2024-06-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts < now()");
            drainWalAndMatViewQueues();
            assertPhysicalRows(5);

            // 2 of the 4 rows in the 2024-01-15 partition are now expired. The 2024-06-01 partition is the
            // active one, and the job never sweeps it.
            setCurrentMicros(JAN_15_07);
            final String visible = "sym\nc\nd\ne\n";
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns(visible);

            // One half of the partition is expired, but the configuration asks for three quarters. The job
            // must not compact it.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION, "0.75");
            Assert.assertFalse("the job must not rewrite a partition below the minimum expired fraction", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(5);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns(visible);

            // The same partition and the same clock, with a fraction that the partition now meets.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION, "0.5");
            Assert.assertTrue("the job must compact a partition at the minimum expired fraction", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(3);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns(visible);
        });
    }

    @Test
    public void testClockFreePolicyCompactsAgainAfterBackFill() throws Exception {
        // A clock-free predicate leaves a compacted partition alone only while nothing writes to it. A
        // refresh that back-fills a non-active partition changes the row count and the name txn of that
        // partition, so the SKIP that the generation cache holds no longer applies. The next sweep scans the
        // partition again and compacts it a second time. The job therefore copies such a partition one time
        // for each back-fill, and not one time for each sweep.
        // The refresh replaces only the timestamp range the back-fill touched, so a row that the first sweep
        // removed outside that range stays removed. Reclamation from a view is still best-effort against a
        // refresh: a back-fill whose range covers a removed row restores it from the base table, which still
        // holds every expired row. The read filter hides the restored row at once, and the next sweep
        // removes it from disk again.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION, "1");
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-15T00:00:00.000000Z'),
                    ('b', 2.0, '2024-01-15T06:00:00.000000Z'),
                    ('c', 3.0, '2024-01-15T12:00:00.000000Z'),
                    ('e', 5.0, '2024-06-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            Assert.assertTrue("the first sweep must compact away 'a'", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(3);
            Assert.assertFalse("an untouched partition must not be compacted again", runCleanup("mv"));

            // A late base row lands in the already-compacted 2024-01-15 partition. The refresh replaces only
            // the row's own timestamp range, so the partition holds 3 rows: the new expired row 'f' and the
            // two survivors, while 'a' stays removed.
            execute("INSERT INTO base VALUES ('f', 1.5, '2024-01-15T09:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertPhysicalRows(4);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nb\nc\ne\n");

            // The back-fill re-arms the cleanup: the job scans the partition again and removes 'f'.
            Assert.assertTrue("a back-filled partition must be compacted again", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(3);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nb\nc\ne\n");

            // A back-fill whose range covers a removed row restores it. The refresh replaces
            // [00:00, 03:00] from base, which still holds 'a', so the partition holds the restored 'a',
            // the new rows 'g' and 'h', and the two survivors. 'f' lies outside the range and stays
            // removed. The read filter hides both expired rows.
            execute("""
                    INSERT INTO base VALUES
                    ('g', 1.2, '2024-01-15T00:00:00.000000Z'),
                    ('h', 4.0, '2024-01-15T03:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            assertPhysicalRows(6);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nb\nc\ne\nh\n");

            // The next sweep removes the restored 'a' and the new 'g' from disk again.
            Assert.assertTrue("a partition with a restored row must be compacted again", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(4);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nb\nc\ne\nh\n");
        });
    }

    @Test
    public void testClockPolicyCompactsWhenMinExpiredFractionIsZero() throws Exception {
        // A fraction of 0 makes the job compact a partition as soon as one row expires.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION, "0");
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-15T00:00:00.000000Z'),
                    ('b', 2.0, '2024-01-15T06:00:00.000000Z'),
                    ('c', 3.0, '2024-01-15T12:00:00.000000Z'),
                    ('d', 4.0, '2024-01-15T18:00:00.000000Z'),
                    ('e', 5.0, '2024-06-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts < now()");
            drainWalAndMatViewQueues();
            assertPhysicalRows(5);

            setCurrentMicros(JAN_15_01); // only the 00:00 row is expired: 1 of 4
            Assert.assertTrue("fraction 0 must compact on the first expired row", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(4);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nb\nc\nd\ne\n");
        });
    }

    @Test
    public void testClockFreePolicyCompactsAtMaxMinExpiredFraction() throws Exception {
        // The minimum fraction applies to clock policies only. A clock-free predicate does not expire more
        // rows of a partition as time passes, so only a back-fill into that partition can raise its expired
        // fraction. The job compacts the partition one time, and each later sweep classifies it as SKIP
        // until a back-fill arrives. A minimum fraction here would keep the expired rows on disk for an
        // unlimited time. A fraction of 1 stops every clock-policy compaction, but the job must still
        // compact this partition.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION, "1");
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-15T00:00:00.000000Z'),
                    ('b', 2.0, '2024-01-15T06:00:00.000000Z'),
                    ('c', 3.0, '2024-01-15T12:00:00.000000Z'),
                    ('d', 4.0, '2024-01-15T18:00:00.000000Z'),
                    ('e', 5.0, '2024-06-01T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();
            assertPhysicalRows(5);

            Assert.assertTrue("a clock-free policy has no minimum fraction", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(4);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nb\nc\nd\ne\n");

            // No row is expired now, so the next sweep finds no work and rewrites no row.
            Assert.assertFalse("the job must not rewrite a compacted partition again", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertPhysicalRows(4);
        });
    }

    @Test
    public void testCleanupSkipsAViewWithFewerThanTwoPartitions() throws Exception {
        // Two shapes that no KEEP-policy test can reach, because a structural policy returns before the
        // sweep opens a reader: an EMPTY view, where the newest-partition index the sweep reads would be
        // -1, and a single-partition view, whose one partition is the active one. Both must be a no-op,
        // and the single-partition view keeps its expired row on disk with only the read filter hiding it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 5.0");
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\n0\n");
            Assert.assertFalse("an empty view has no partition to reclaim", runCleanup("mv"));

            execute("""
                    INSERT INTO base VALUES
                    (1.0, '2024-01-01T00:00:00.000000Z'),
                    (9.0, '2024-01-01T01:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n1\t2\n");
            assertQuery("SELECT v FROM mv").noLeakCheck().returns("v\n9.0\n");

            Assert.assertFalse("the lone active partition is protected", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n1\t2\n");
            assertQuery("SELECT v FROM mv").noLeakCheck().returns("v\n9.0\n");

            // A second day makes the first partition non-active, and only then does the sweep reclaim.
            execute("INSERT INTO base VALUES (7.0, '2024-01-02T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            Assert.assertTrue("the expired row in a non-active partition must reclaim", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\tr\n2\t2\n");
            assertQuery("SELECT v FROM mv ORDER BY v").noLeakCheck().returns("v\n7.0\n9.0\n");
        });
    }

    @Test
    public void testDeferredSweepRetriesWithoutWaitingAFullCadence() throws Exception {
        // A sweep that gives up without doing any work - here because a refresh holds the view lock - is
        // rescheduled like a failed one, not like a completed one. The same happens for a mid-sweep policy
        // change, an unapplied WAL transaction and a rejected commit fence, all ordinary states of a view
        // that is being written to. With CLEANUP EVERY 1h, counting the deferral as a completion would
        // park the view for a full hour; the retry gap after one deferral is a single global tick.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN ts < '2024-01-02T00:00:00.000000Z' CLEANUP EVERY 1h""");
            drainWalAndMatViewQueues();
            engine.getMetadataCache().hydrateAllTables();
            assertQuery("SELECT count() p FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv"));
            Assert.assertNotNull("mat view must have a refresh state", state);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(state.tryLock());
                try {
                    Assert.assertFalse("the sweep must defer while the view lock is held", job.runNow());
                } finally {
                    state.unlock();
                }
                assertQuery("SELECT count() p FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

                // Inside the one-tick retry gap: the lock is free, but it is not time yet.
                setCurrentMicros(JAN_10 + 999_999L);
                Assert.assertFalse(job.runNow());
                assertQuery("SELECT count() p FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

                // One global tick after the deferral, and 59 minutes before the next CLEANUP EVERY would
                // come round: the retry runs and reclaims the wholly-expired partition.
                setCurrentMicros(JAN_10 + 1_000_000L);
                Assert.assertTrue("a deferred sweep must retry on the backoff, not a full cadence", job.runNow());
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
        });
    }

    @Test
    public void testInvalidatedViewDefersInsteadOfBurningItsCadence() throws Exception {
        // A sweep that gives up without doing any work is a deferral, and a deferral retries on the
        // one-tick backoff, capped at the view's own CLEANUP EVERY. An invalid view is one such state: it
        // refreshes again once its base is back, and reclaims from the next retry.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 3.0, '2024-01-03T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN ts < '2024-01-02T00:00:00.000000Z' CLEANUP EVERY 1h""");
            drainWalAndMatViewQueues();
            engine.getMetadataCache().hydrateAllTables();

            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv"));
            Assert.assertNotNull("mat view must have a refresh state", state);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                state.markAsInvalid("test");
                try {
                    Assert.assertFalse("the sweep must skip an invalid view", job.runNow());
                } finally {
                    state.markAsValid();
                }
                assertQuery("SELECT count() p FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

                // Inside the one-tick retry gap: the view is valid again, but it is not time yet.
                setCurrentMicros(JAN_10 + 999_999L);
                Assert.assertFalse(job.runNow());
                assertQuery("SELECT count() p FROM table_partitions('mv')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

                // One global tick later, and 59 minutes before the next CLEANUP EVERY would come round.
                setCurrentMicros(JAN_10 + 1_000_000L);
                Assert.assertTrue("a skipped sweep must retry on the backoff, not a full cadence", job.runNow());
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() p FROM table_partitions('mv')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
        });
    }

    @Test
    public void testExpireEnforcementRaisesWhatItCannotClassify() throws Exception {
        // expire_enforcement classifies a scalar policy by borrowing the view's metadata and a compiler.
        // FILTER_ONLY is the answer for a view that went away under the catalogue's token snapshot. A
        // borrow that fails for any other reason knows nothing about the policy, so it travels on: a
        // locked metadata entry has to read as an error and not as "this view reclaims no disk".
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('A', 1.0, '2024-01-01T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN v < 2.0""");
            drainWalAndMatViewQueues();
            engine.getMetadataCache().hydrateAllTables();

            assertQuery("SELECT view_name, expire_enforcement FROM materialized_views()")
                    .noRandomAccess().noLeakCheck()
                    .returns("view_name\texpire_enforcement\nmv\tFILTER_AND_RECLAIM\n");

            final TableToken viewToken = engine.verifyTableName("mv");
            Assert.assertTrue("could not lock the view's metadata", engine.lockReadersAndMetadata(viewToken));
            try {
                printSql("SELECT view_name, expire_enforcement FROM materialized_views()");
                Assert.fail("a metadata borrow that failed must not report an enforcement verdict");
            } catch (CairoException e) {
                Assert.assertFalse(
                        "reported a verdict it never reached: " + e.getFlyweightMessage(),
                        Chars.contains(e.getFlyweightMessage(), RowExpiryUtil.ENFORCEMENT_FILTER_ONLY)
                );
            } finally {
                engine.unlockReadersAndMetadata(viewToken);
            }

            // the lock is the whole story: the column answers again once it is released
            assertQuery("SELECT view_name, expire_enforcement FROM materialized_views()")
                    .noRandomAccess().noLeakCheck()
                    .returns("view_name\texpire_enforcement\nmv\tFILTER_AND_RECLAIM\n");
        });
    }

    @Test
    public void testRepeatedCleanupFailuresBackOffExponentially() throws Exception {
        // A persistently failing cleanup must not re-run its full sweep on every 1-second global
        // tick: each failure doubles the per-table retry gap (1s, 2s, 4s, ... capped at 10 minutes),
        // and a sweep that runs to completion resets it.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("CREATE TABLE base (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1.0, '2024-01-01T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)
                    EXPIRE ROWS WHEN v < 0 CLEANUP EVERY 1h""");
            drainWalAndMatViewQueues();
            engine.getMetadataCache().hydrateAllTables();

            final int[] attempts = {0};
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine) {
                @Override
                public boolean cleanupTable(TableToken tableToken, String predicate) {
                    attempts[0]++;
                    throw new RuntimeException("injected cleanup failure");
                }
            }) {
                job.runNow();                                // attempt 1 at T0 -> backoff 1s
                Assert.assertEquals(1, attempts[0]);

                setCurrentMicros(JAN_10 + 1_000_000L);       // T0+1s -> attempt 2 -> backoff 2s
                job.runNow();
                Assert.assertEquals(2, attempts[0]);

                setCurrentMicros(JAN_10 + 2_000_000L);       // 1s into the 2s gap -> no attempt
                job.runNow();
                Assert.assertEquals(2, attempts[0]);

                setCurrentMicros(JAN_10 + 3_000_000L);       // 2s gap elapsed -> attempt 3 -> backoff 4s
                job.runNow();
                Assert.assertEquals(3, attempts[0]);

                setCurrentMicros(JAN_10 + 6_999_999L);       // inside the 4s gap -> no attempt
                job.runNow();
                Assert.assertEquals(3, attempts[0]);

                setCurrentMicros(JAN_10 + 7_000_000L);       // 4s gap elapsed -> attempt 4
                job.runNow();
                Assert.assertEquals(4, attempts[0]);
            }
        });
    }

    @Test
    public void testOperationalKillSwitchControlsPoolOwnership() throws Exception {
        assertMemoryLeak(() -> {
            try (WorkerPool pool = new WorkerPool(() -> 1)) {
                setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_ENABLED, "false");
                Assert.assertFalse(RowExpiryCleanupJob.assignToPool(pool, engine));
                Assert.assertEquals(0, pool.getAssignedJobCount());
                Assert.assertEquals(0, pool.getFreeOnExitJobCount());

                setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_ENABLED, "true");
                Assert.assertTrue(RowExpiryCleanupJob.assignToPool(pool, engine));
                Assert.assertEquals(1, pool.getAssignedJobCount());
                Assert.assertEquals(1, pool.getFreeOnExitJobCount());
            }
        });
    }

    @Test
    public void testReadVsCleanupBoundaryAgreementForTsNowPredicate() throws Exception {
        // The read filter flips "ts < now()" to "ts >= now()" for pruning while cleanup classifies via the
        // bounds threshold (now() frozen per sweep). Both must agree at the boundary: a row at EXACTLY now()
        // is KEPT by the read filter (ts < now() is false) and must NOT be deleted by cleanup. The visible
        // set must be identical before and after a cleanup sweep.
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('OLD', 1.0, '2024-01-05T00:00:00.000000Z')," +   // ts < now()  -> expired (non-active, wiped)
                    "('EDGE', 2.0, '2024-01-10T00:00:00.000000Z')," +  // ts == now() -> kept (boundary, non-active)
                    "('NEW', 3.0, '2024-01-20T00:00:00.000000Z')");    // ts > now()  -> kept (active)
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts < now()");
            drainWalAndMatViewQueues();

            final String visibleBefore = "sym\nEDGE\nNEW\n";
            assertQuery("select sym from mv order by sym").noLeakCheck().returns(visibleBefore);
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            final boolean worked = runCleanup("mv");
            drainWalAndMatViewQueues();
            Assert.assertTrue("ts < now() is monotonic and must reclaim the wholly-expired old partition", worked);

            // The expired OLD partition is reclaimed; the EDGE row exactly at now() and NEW row survive — the
            // post-cleanup visible set equals the pre-cleanup read-filtered set (no boundary divergence).
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
            assertQuery("select sym from mv order by sym").noLeakCheck().returns(visibleBefore);
        });
    }

    @Test
    public void testCleanupDefersWhileRefreshHoldsViewLock() throws Exception {
        // Cleanup and the mat-view refresh job are mutually exclusive per view via the
        // MatViewState lock — so a back-fill can never land between the survivor scan and the REPLACE_RANGE
        // commit. Holding that lock (as an in-progress refresh would) must make cleanup DEFER (no reclamation);
        // releasing it lets the next sweep reclaim normally.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," + // expired (non-active)
                    "('B', 2.0, '2024-01-02T00:00:00.000000Z')," + // expired (non-active)
                    "('C', 3.0, '2024-01-03T00:00:00.000000Z')");  // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts < '2024-01-02T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            final TableToken token = engine.verifyTableName("mv");
            final io.questdb.cairo.mv.MatViewState state = engine.getMatViewStateStore().getViewState(token);
            Assert.assertNotNull("mat view must have a refresh state", state);

            // Simulate a refresh in progress by holding the per-view lock.
            Assert.assertTrue(state.tryLock());
            try {
                Assert.assertFalse("cleanup must defer while the view lock is held", runCleanup("mv"));
            } finally {
                state.unlock();
            }
            // Nothing reclaimed while deferred.
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            // Lock released: the next sweep reclaims the wholly-expired old partition.
            Assert.assertTrue("cleanup must reclaim once the lock is free", runCleanup("mv"));
            drainWalAndMatViewQueues();
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
        });
    }

    @Test
    public void testCleanupFreesViewStateDroppedMidSweep() throws Exception {
        // The per-view lock the sweep holds is also what a concurrent teardown of that state contends on:
        // removeViewState marks the state dropped and then tries to free it, and that attempt fails while
        // the sweep owns the lock. The state is out of the store's map by then, so nothing else will come
        // back for it - the sweep's own release has to finish the teardown, which is why every release in
        // the refresh job and in this job pairs unlock() with tryCloseIfDropped()/tryCloseIfClosed().
        // A stranded state keeps the cursor factory the last refresh parked in it, and assertMemoryLeak
        // stays green on that, so the assertions below read the state directly.
        assertMemoryLeak(() -> {
            execute("create table base (v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "(1.0, '2024-01-01T00:00:00.000000Z')," +
                    "(2.0, '2024-01-02T00:00:00.000000Z')," +
                    "(3.0, '2024-01-03T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            // test_latched_counter() gives the sweep's own thread a callback inside the per-view lock: the
            // cleanup evaluates the policy predicate row by row while counting survivors.
            execute("create materialized view mv as (select * from base) expire rows when test_latched_counter() and v < 2");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final MatViewState state = engine.getMatViewStateStore().getViewState(token);
            Assert.assertNotNull("mat view must have a refresh state", state);
            // Sanity check on what a discarded state strands: a refresh parks a cursor factory in it. Take
            // that one and let the next refresh park a fresh one for the sweep to strand.
            Assert.assertTrue("refresh must park a cursor factory in the view state", hasParkedFactory(state));
            execute("insert into base values (4.0, '2024-01-03T01:00:00.000000Z')");
            drainWalAndMatViewQueues();

            final boolean[] wasLockedAtDrop = {false};
            final boolean[] isDropFired = {false};
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (!isDropFired[0]) {
                        isDropFired[0] = true;
                        wasLockedAtDrop[0] = state.isLocked();
                        engine.getMatViewStateStore().removeViewState(token);
                    }
                    return true;
                }
            });
            try {
                runCleanup("mv");
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }

            Assert.assertTrue("the drop must have fired mid-sweep", isDropFired[0]);
            Assert.assertTrue("the drop must have landed while the sweep held the view lock", wasLockedAtDrop[0]);
            Assert.assertNull("the state must be out of the store's map", engine.getMatViewStateStore().getViewState(token));
            Assert.assertTrue(state.isDropped());
            // The sweep finishes the teardown the drop could not.
            Assert.assertTrue("the sweep's unlock must close the dropped state", state.isClosed());
            Assert.assertFalse("the dropped state must not hold a cursor factory", hasParkedFactory(state));
        });
    }

    @Test
    public void testCleanupDeliversAnInvalidationPublishedDuringItsHold() throws Exception {
        // An invalidation publishes its marker BEFORE trying the view lock and returns when it loses the
        // race, so the holder that kept the lock owes it a post-release marker read -- the contract
        // MatViewRefreshJob#finalizeAndUnlock states. The sweep holds that lock for its whole run, so a
        // release that skips the read drops the request: the view keeps reporting itself valid while it
        // serves stale rows, and no later sweep recovers it (the isPendingInvalidation() pre-check returns
        // before tryLock(), so the sweep never reaches its unlock again).
        //
        // The sequencer barrier fires inside the sweep's fenced REPLACE_RANGE commit, which is inside the
        // hold, so the invalidation can be published there deterministically.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('NEW', 3.0, '2024-01-20T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final MatViewState state = engine.getMatViewStateStore().getViewState(token);
            Assert.assertNotNull("mat view must have a refresh state", state);

            final boolean[] isPublishedUnderLock = {false};
            engine.getTableSequencerAPI().setTestNextTxnIfLastTxnBarrier(() -> {
                isPublishedUnderLock[0] = state.isLocked();
                engine.getMatViewStateStore().enqueueInvalidate(token, "base is gone");
                // Drains the queued INVALIDATE: it publishes its marker, loses tryLock() to this sweep and
                // returns, leaving the wake-up to the sweep's unlock.
                try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 0)) {
                    refreshJob.run();
                }
            });

            Assert.assertTrue("the sweep must reclaim the wholly-expired partition", runCleanup("mv"));
            Assert.assertTrue("the invalidation must have published while the sweep held the lock", isPublishedUnderLock[0]);

            drainWalAndMatViewQueues();
            Assert.assertTrue("the sweep's unlock must deliver the deferred invalidation", state.isInvalid());
            Assert.assertFalse("the delivered invalidation must not stay pending", state.isPendingInvalidation());
            assertQuery("select view_status from materialized_views() where view_name = 'mv'")
                    .noRandomAccess().noLeakCheck().returns("view_status\ninvalid\n");
        });
    }

    @Test
    public void testCleanupWakesTheIncrementalRefreshesThatLostItsLock() throws Exception {
        // The sweep holds the view lock for its whole run. An incremental refresh that loses the lock
        // leaves its request on the view and drops its task, so the refresh job does not take the task
        // back. The sweep's release claims the request and enqueues one incremental refresh for every
        // refresh that lost the lock during the hold, and that refresh lands the rows committed
        // meanwhile.
        //
        // The sequencer barrier fires inside the sweep's fenced commit, which is inside the hold, so the
        // refresh job can run there deterministically. Both incremental paths lose the lock: the
        // base-scoped task a base commit enqueues, and a view-scoped one.
        assertMemoryLeak(() -> {
            final MatViewState state = createValueExpiryView();
            final TableToken token = engine.verifyTableName("mv");
            final MatViewStateStore store = engine.getMatViewStateStore();

            execute("insert into base values ('LATE', 5.0, '2024-01-20T02:00:00.000000Z')");
            drainWalQueue();
            Assert.assertFalse("the base commit must enqueue a refresh", store.isRefreshQueueEmpty());

            final boolean[] isRunUnderLock = {false};
            final boolean[] isWorkReported = {true, true};
            final boolean[] isQueueEmpty = {false, false};
            final boolean[] isRequestPending = {false};
            engine.getTableSequencerAPI().setTestNextTxnIfLastTxnBarrier(() -> {
                isRunUnderLock[0] = state.isLocked();
                try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 0)) {
                    isWorkReported[0] = refreshJob.run();
                    isQueueEmpty[0] = store.isRefreshQueueEmpty();
                    store.enqueueIncrementalRefresh(token);
                    isWorkReported[1] = refreshJob.run();
                    isQueueEmpty[1] = store.isRefreshQueueEmpty();
                }
                isRequestPending[0] = state.hasPendingIncrementalRefreshForTesting();
            });

            Assert.assertTrue("the sweep must reclaim the wholly-expired partition", runCleanup("mv"));
            Assert.assertTrue("the refreshes must run while the sweep holds the lock", isRunUnderLock[0]);
            Assert.assertFalse("a base-scoped refresh that lost the lock must report no work", isWorkReported[0]);
            Assert.assertTrue("a base-scoped refresh that lost the lock must drop its task", isQueueEmpty[0]);
            Assert.assertFalse("a view-scoped refresh that lost the lock must report no work", isWorkReported[1]);
            Assert.assertTrue("a view-scoped refresh that lost the lock must drop its task", isQueueEmpty[1]);
            Assert.assertTrue("the refreshes must leave their request on the view", isRequestPending[0]);

            Assert.assertFalse("the sweep's release must claim the request", state.hasPendingIncrementalRefreshForTesting());
            final MatViewRefreshTask task = new MatViewRefreshTask();
            Assert.assertTrue("the sweep's release must enqueue a refresh", store.tryDequeueRefreshTask(task));
            Assert.assertEquals(MatViewRefreshTask.INCREMENTAL_REFRESH, task.operation);
            Assert.assertEquals(token, task.matViewToken);
            Assert.assertTrue("the requests must collapse into one refresh", store.isRefreshQueueEmpty());
            store.reenqueueRefreshTask(task);

            drainWalAndMatViewQueues();
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nLATE\nNEW\n");
        });
    }

    @Test
    public void testRangeRefreshThatLosesTheLockIsDeferred() throws Exception {
        // A range carries bounds that the lock holder's release cannot wake, so a range refresh that loses
        // the lock goes back on the queue as a deferral. The deferral ends the dispatch pass, so the job
        // does not take the task straight back, and a pass that did no other work reports none.
        assertMemoryLeak(() -> {
            final MatViewState state = createValueExpiryView();
            final TableToken token = engine.verifyTableName("mv");
            final MatViewStateStore store = engine.getMatViewStateStore();
            Assert.assertTrue("precondition: refresh queue empty", store.isRefreshQueueEmpty());

            Assert.assertTrue(state.tryLock());
            try {
                execute("refresh materialized view mv range from '2024-01-20' to '2024-01-21'");
                try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 0)) {
                    Assert.assertFalse("a range refresh that lost the lock must report no work", refreshJob.run());
                }
                final MatViewRefreshTask task = new MatViewRefreshTask();
                Assert.assertTrue("the deferred range refresh must stay queued", store.tryDequeueRefreshTask(task));
                Assert.assertEquals(MatViewRefreshTask.RANGE_REFRESH, task.operation);
                Assert.assertEquals(token, task.matViewToken);
                Assert.assertTrue("only the deferred range refresh may be queued", store.isRefreshQueueEmpty());
                store.reenqueueRefreshTask(task);
            } finally {
                MatViewRefreshJob.finalizeAndUnlock(engine, store, token, state, false);
            }

            drainWalAndMatViewQueues();
            Assert.assertTrue("the deferred range refresh must run once the lock frees", store.isRefreshQueueEmpty());
            Assert.assertFalse("the deferred range refresh must leave the view valid", state.isInvalid());
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\n");
        });
    }

    @Test
    public void testRefreshIntervalsUpdateThatLosesTheLockIsDeferred() throws Exception {
        // A refresh-intervals update that loses the view lock goes back on the queue as a deferral, like a
        // range refresh. The deferral ends the dispatch pass, so the job does not take the task straight
        // back while the lock holder works, and a pass that did no other work reports none.
        assertMemoryLeak(() -> {
            final MatViewState state = createValueExpiryView();
            final TableToken token = engine.verifyTableName("mv");
            final MatViewStateStore store = engine.getMatViewStateStore();
            Assert.assertTrue("precondition: refresh queue empty", store.isRefreshQueueEmpty());

            Assert.assertTrue(state.tryLock());
            try {
                store.enqueueUpdateRefreshIntervals(token);
                try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 0)) {
                    Assert.assertFalse("a refresh-intervals update that lost the lock must report no work", refreshJob.run());
                }
                final MatViewRefreshTask task = new MatViewRefreshTask();
                Assert.assertTrue("the deferred refresh-intervals update must stay queued", store.tryDequeueRefreshTask(task));
                Assert.assertEquals(MatViewRefreshTask.UPDATE_REFRESH_INTERVALS, task.operation);
                Assert.assertEquals(token, task.matViewToken);
                Assert.assertTrue("only the deferred refresh-intervals update may be queued", store.isRefreshQueueEmpty());
                store.reenqueueRefreshTask(task);
            } finally {
                MatViewRefreshJob.finalizeAndUnlock(engine, store, token, state, false);
            }

            drainWalAndMatViewQueues();
            Assert.assertTrue("the deferred refresh-intervals update must run once the lock frees", store.isRefreshQueueEmpty());
            Assert.assertFalse("the deferred refresh-intervals update must leave the view valid", state.isInvalid());
        });
    }

    @Test
    public void testCleanupSkipsScanWithUnappliedWal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('OLD', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('KEEP', 3.0, '2024-01-05T01:00:00.000000Z'),
                    ('NEW', 4.0, '2024-01-20T00:00:00.000000Z')""");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2");
            drainWalAndMatViewQueues();
            // the backfill below lands in the frozen zone: base max 2024-01-20 less 1 day
            execute("ALTER MATERIALIZED VIEW mv SET REFRESH LIMIT 1 DAY");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final String predicate = expiryPredicate("mv");
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            Assert.assertEquals(tracker.getSeqTxn(), tracker.getWriterTxn());
            try (WalWriter writer = engine.getWalWriter(token)) {
                final TableWriter.Row row = writer.newRow(1_704_412_800_000_000L);
                row.putSym(0, "BACKFILL");
                row.putDouble(1, 3.0);
                row.append();
                writer.commit();
            }
            final long seqTxn = tracker.getSeqTxn();
            Assert.assertTrue("precondition: unapplied WAL", tracker.getWriterTxn() < seqTxn);

            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals("backlog must defer cleanup before scanning", 0, job.getScalarPartitionScanCount());
                Assert.assertEquals("deferred cleanup must not sequence a transaction", seqTxn, tracker.getSeqTxn());
                assertPhysicalRows(3);

                drainWalAndMatViewQueues();
                Assert.assertTrue("cleanup must succeed once WAL is applied", job.cleanupTable(token, predicate));
                Assert.assertEquals(1, job.getScalarPartitionScanCount());
            }
            drainWalAndMatViewQueues();
            assertPhysicalRows(3);
            assertQuery("SELECT sym FROM mv ORDER BY sym").noLeakCheck().returns("sym\nBACKFILL\nKEEP\nNEW\n");
        });
    }

    @Test
    public void testCleanupWithStalePredicateDuringUnappliedDropExpireSurvives() throws Exception {
        assertConcurrentPolicyChangeKeepsRows("alter materialized view mv drop expire", null);
    }

    @Test
    public void testCleanupWithStalePredicateDuringUnappliedSetExpireLooseningSurvives() throws Exception {
        // Loosen so every previously-expired row is kept by the new policy: the read filter keeps rows for
        // which the predicate is false, and ts < 2024-01-01 is false for all three rows (all >= 2024-01-01).
        assertConcurrentPolicyChangeKeepsRows(
                "alter materialized view mv set expire rows when ts < '2024-01-01T00:00:00.000000Z'",
                "ts < '2024-01-01T00:00:00.000000Z'"
        );
    }

    // Deterministic pin for the per-commit sequencer-txn gate when the writer is caught up and a policy change
    // lands MID-SWEEP. The testCleanupWithStalePredicate...Unapplied tests defer at the upfront backlog
    // check. This test instead pins the per-commit gate: the view is fully applied so racyOpsAllowed == true and the
    // bounds-DROP fast path IS entered, and an in-job barrier injects the loosening ALTER exactly before the
    // first destructive commit — advancing the sequencer past the sweep's expectedSeqTxn while the writer was
    // caught up. Only the per-commit gate on the bounds-DROP fast path can defer here; without it the
    // bounds-DROP would wipe OLD1/OLD2 against the stale strict predicate before the loosened policy applies.
    @Test
    public void testM1BoundsDropGateDefersOnMidSweepPolicyChange() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('OLD1', 1.0, '2024-01-05T00:00:00.000000Z')," + // ts < now() -> strict-expired, bounds-DROP eligible
                    "('OLD2', 2.0, '2024-01-08T00:00:00.000000Z')," + // ts < now() -> strict-expired, bounds-DROP eligible
                    "('NEW', 3.0, '2024-01-20T00:00:00.000000Z')");   // active partition
            drainWalAndMatViewQueues();
            // Strict "ts < now()" routes cleanup through the bounds-DROP fast path.
            execute("create materialized view mv as (select * from base) expire rows when ts < now()");
            drainWalAndMatViewQueues();

            // Under the strict policy both old partitions are expired; only NEW is visible.
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\n");

            final TableToken token = engine.verifyTableName("mv");
            final String stalePredicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                stalePredicate = m.getExpiryPredicate();
            }
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            // Writer caught up -> racyOpsAllowed == true at sweep start -> the bounds-DROP fast path is entered.
            Assert.assertEquals("precondition: view fully applied (writer caught up)",
                    tracker.getSeqTxn(), tracker.getWriterTxn());

            // Fire after cleanup has appended and synced its WAL event but before the conditional sequencer
            // allocation. The competing ALTER must take the next txn, reject cleanup's stale fence, and leave
            // no sequenced cleanup event behind.
            engine.getTableSequencerAPI().setTestNextTxnIfLastTxnBarrier(() -> {
                try {
                    execute("alter materialized view mv set expire rows when ts < '2024-01-01T00:00:00.000000Z'");
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            final boolean reclaimed;
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                reclaimed = job.cleanupTable(token, stalePredicate);
            }
            Assert.assertFalse("conditional allocation must defer the bounds-DROP wipe", reclaimed);

            // Apply the loosened policy. Nothing was reclaimed; every row it keeps (all three -- ts < 2024-01-01 is
            // false for all) must survive. OLD1/OLD2 would be physically gone had the bounds-DROP committed.
            drainWalAndMatViewQueues();
            Assert.assertEquals("ts < '2024-01-01T00:00:00.000000Z'", expiryPredicate("mv"));
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\nOLD1\nOLD2\n");
        });
    }

    @Test
    public void testConditionalFenceDefersScanDropOnSetExpire() throws Exception {
        assertConditionalFenceDefersPolicyChange(
                false,
                "alter materialized view mv set expire rows when v < 0",
                "v < 0"
        );
    }

    @Test
    public void testConditionalFenceDefersSurvivorReplaceOnDropExpire() throws Exception {
        assertConditionalFenceDefersPolicyChange(true, "alter materialized view mv drop expire", null);
    }

    @Test
    public void testConditionalFenceRetriesAfterCompetingDataTxn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("""
                    insert into base values
                    ('OLD', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('NEW', 3.0, '2024-01-20T00:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2");
            drainWalAndMatViewQueues();
            // the competing backfill below lands in the frozen zone: base max 2024-01-20 less 1 day
            execute("alter materialized view mv set refresh limit 1 day");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final String predicate = expiryPredicate("mv");
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            final long seqTxnBefore = tracker.getSeqTxn();
            engine.getTableSequencerAPI().setTestNextTxnIfLastTxnBarrier(() -> {
                try (WalWriter competingWriter = engine.getWalWriter(token)) {
                    final TableWriter.Row row = competingWriter.newRow(1_704_412_800_000_000L);
                    row.putSym(0, "KEEP");
                    row.putDouble(1, 3.0);
                    row.append();
                    competingWriter.commit();
                }
            });

            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse("competing data txn must reject the cleanup fence", job.cleanupTable(token, predicate));
            }
            Assert.assertEquals("rejected cleanup must not consume a sequencer txn", seqTxnBefore + 1, tracker.getSeqTxn());

            drainWalAndMatViewQueues();
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue("next sweep must retry successfully", job.cleanupTable(token, predicate));
            }
            drainWalAndMatViewQueues();
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nKEEP\nNEW\n");
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
        });
    }

    // Mid-sweep predicate reconciliation (data-loss guard). A cleanup sweep snapshots (token, predicate) at
    // sweep-start discovery (runSerially) and opens its reader LATER. If an ALTER SET/DROP EXPIRE applied in
    // between and was FULLY applied (writer caught up), the seqTxn per-commit gate alone does NOT defer -- the
    // sequencer moved but the writer is caught up again, so racyOpsAllowed is true and getSeqTxn()==expectedSeqTxn
    // holds. cleanupTable0 must instead re-read the AUTHORITATIVE predicate from its reader and defer when it no
    // longer matches the stale discovery predicate. Reproduced deterministically: apply the loosening/DROP fully,
    // then drive cleanup with the OLD strict predicate exactly as a stale discovery snapshot would. Without the
    // reconciliation this wipes OLD1/OLD2 against the stale strict predicate.
    @Test
    public void testCleanupWithStalePredicateAfterAppliedSetExpireLooseningSurvives() throws Exception {
        assertCleanupWithStaleDiscoveryPredicateKeepsRows(
                "alter materialized view mv set expire rows when ts < '2024-01-01T00:00:00.000000Z'",
                "ts < '2024-01-01T00:00:00.000000Z'"
        );
    }

    @Test
    public void testCleanupWithStalePredicateAfterAppliedDropExpireSurvives() throws Exception {
        assertCleanupWithStaleDiscoveryPredicateKeepsRows("alter materialized view mv drop expire", null);
    }

    @Test
    public void testScalarCleanupSkipsUnchangedPartitionGenerations() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                        ('C', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 0");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final String predicate = expiryPredicate("mv");
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals(2, job.getScalarPartitionScanCount());

                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals("unchanged persisted partition generations skip rescans",
                        2, job.getScalarPartitionScanCount());

                execute("INSERT INTO base VALUES ('D', 4.0, '2024-01-01T12:00:00.000000Z')");
                drainWalAndMatViewQueues();
                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals("historical WAL-range replacement invalidates only the changed partition",
                        3, job.getScalarPartitionScanCount());
            }
        });
    }

    @Test
    public void testScalarCleanupRetainsCachedPartitionsWhenFull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                        ('C', 3.0, '2024-01-03T00:00:00.000000Z'),
                        ('D', 4.0, '2024-01-04T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 0");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final String predicate = expiryPredicate("mv");
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MAX_CACHED_PARTITIONS, "2");
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals(3, job.getScalarPartitionScanCount());

                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals("a full notebook still skips the partitions it already holds",
                        4, job.getScalarPartitionScanCount());

                execute("INSERT INTO base VALUES ('E', 5.0, '2024-01-01T12:00:00.000000Z')");
                drainWalAndMatViewQueues();
                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals("a back-fill updates a cached partition even when the notebook is full",
                        6, job.getScalarPartitionScanCount());

                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals("the updated partition stays cached",
                        7, job.getScalarPartitionScanCount());
            }
        });
    }

    @Test
    public void testScalarCleanupReleasesCacheWhenTtlLeavesOnlyActivePartition() throws Exception {
        assertMemoryLeak(() -> {
            // Jan 5 at noon: TTL 1 DAY drops Jan 1 and Jan 2 but protects the active Jan 4 partition.
            setCurrentMicros(1_704_456_000_000_000L);
            execute("CREATE TABLE base (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        (1.0, '2024-01-01T00:00:00.000000Z'),
                        (2.0, '2024-01-02T00:00:00.000000Z'),
                        (3.0, '2024-01-04T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv_ttl AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 0");
            execute("CREATE MATERIALIZED VIEW mv_kept AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 0");
            drainWalAndMatViewQueues();

            final TableToken ttl = engine.verifyTableName("mv_ttl");
            final TableToken kept = engine.verifyTableName("mv_kept");
            final String ttlPredicate = expiryPredicate("mv_ttl");
            final String keptPredicate = expiryPredicate("mv_kept");
            // mv_ttl fills two slots; mv_kept can cache only one of its two non-active partitions.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MAX_CACHED_PARTITIONS, "3");
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(ttl, ttlPredicate));
                Assert.assertFalse(job.cleanupTable(kept, keptPredicate));
                Assert.assertEquals(4, job.getScalarPartitionScanCount());

                execute("ALTER MATERIALIZED VIEW mv_ttl SET TTL 1 DAY");
                drainWalAndMatViewQueues();
                assertQuery("SELECT count() p FROM table_partitions('mv_ttl')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n1\n");

                Assert.assertFalse(job.cleanupTable(ttl, ttlPredicate));
                Assert.assertEquals(4, job.getScalarPartitionScanCount());
                Assert.assertFalse(job.cleanupTable(kept, keptPredicate));
                Assert.assertEquals("the other view keeps its cached verdict and fills one freed slot",
                        5, job.getScalarPartitionScanCount());
                Assert.assertFalse(job.cleanupTable(kept, keptPredicate));
                Assert.assertEquals("the newly cached partition must not be counted again",
                        5, job.getScalarPartitionScanCount());
            }
            assertQuery("SELECT count() FROM mv_ttl").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            assertQuery("SELECT count() FROM mv_kept").noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
        });
    }

    @Test
    public void testScalarCleanupReleasesTtlEvictedPartitionsWhenFull() throws Exception {
        assertMemoryLeak(() -> {
            // Wall-clock TTL measures age from this clock. 2024-01-04T12:00 keeps the Jan 3 and Jan 4
            // partitions of mv_ttl under TTL 1 DAY and drops Jan 1 and Jan 2.
            setCurrentMicros(1_704_369_600_000_000L);
            execute("CREATE TABLE base_kept (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_kept VALUES
                        ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                        ('C', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE base_ttl (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_ttl VALUES
                        ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                        ('C', 3.0, '2024-01-03T00:00:00.000000Z'),
                        ('D', 4.0, '2024-01-04T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv_kept AS (SELECT * FROM base_kept) EXPIRE ROWS WHEN v < 0");
            execute("CREATE MATERIALIZED VIEW mv_ttl AS (SELECT * FROM base_ttl) EXPIRE ROWS WHEN v < 0");
            drainWalAndMatViewQueues();

            final TableToken kept = engine.verifyTableName("mv_kept");
            final TableToken ttl = engine.verifyTableName("mv_ttl");
            final String keptPredicate = expiryPredicate("mv_kept");
            final String ttlPredicate = expiryPredicate("mv_ttl");
            // Two views share the cap. mv_kept fills two slots; mv_ttl can store one of its three
            // non-active partitions, so the later two are counted on every sweep until a slot frees.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MAX_CACHED_PARTITIONS, "3");
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse(job.cleanupTable(kept, keptPredicate));
                Assert.assertFalse(job.cleanupTable(kept, keptPredicate));
                Assert.assertEquals(2, job.getScalarPartitionScanCount());

                Assert.assertFalse(job.cleanupTable(ttl, ttlPredicate));
                Assert.assertEquals(5, job.getScalarPartitionScanCount());
                Assert.assertFalse(job.cleanupTable(ttl, ttlPredicate));
                Assert.assertEquals("a full cache keeps counting the partitions it could not store",
                        7, job.getScalarPartitionScanCount());

                execute("ALTER MATERIALIZED VIEW mv_ttl SET TTL 1 DAY");
                drainWalAndMatViewQueues();
                assertQuery("select count() p from table_partitions('mv_ttl')")
                        .noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");

                Assert.assertFalse(job.cleanupTable(ttl, ttlPredicate));
                Assert.assertEquals("the sweep that sees the TTL drop stores the surviving partition",
                        8, job.getScalarPartitionScanCount());
                Assert.assertFalse(job.cleanupTable(ttl, ttlPredicate));
                Assert.assertEquals("the surviving partition stays cached",
                        8, job.getScalarPartitionScanCount());
                Assert.assertFalse(job.cleanupTable(kept, keptPredicate));
                Assert.assertEquals("the other view keeps the partitions it already stored",
                        8, job.getScalarPartitionScanCount());
            }

            assertQuery("select sym from mv_ttl order by sym").noLeakCheck().returns("sym\nC\nD\n");
            assertQuery("select sym from mv_kept order by sym").noLeakCheck().returns("sym\nA\nB\nC\n");
            assertQuery("select count() p from table_partitions('mv_kept')")
                    .noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");
        });
    }

    @Test
    public void testScalarCleanupRescansWhenThePredicateChanges() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                        ('C', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 0");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                final String predicate = expiryPredicate("mv");
                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertFalse(job.cleanupTable(token, predicate));
                Assert.assertEquals(2, job.getScalarPartitionScanCount());

                execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v > 100");
                drainWalAndMatViewQueues();
                Assert.assertFalse(job.cleanupTable(token, expiryPredicate("mv")));
                Assert.assertEquals("a new predicate discards the previous SKIP verdicts",
                        4, job.getScalarPartitionScanCount());
            }
        });
    }

    @Test
    public void testPolicyReadsAskSelectOnTheColumnsTheyRead() throws Exception {
        // Policy, then the columns of: setting it, a read of sym, a read through a sub-query, a filter on another
        // column, a read through a view that reads only sym, a bare count() over the table, and a bare count() over
        // that view. A count reads no column of its input, so a bare count asks only for the columns the policy's
        // keep computation reads: a window policy's keep query reads its partition and order columns, not the
        // columns it merely carries, such as the timestamp that designates its rows for an ordered read. KEEP N
        // HIGHEST orders by the designated timestamp too, to break ties, so its count still reads ts.
        final String[][] policies = {
                {"KEEP LATEST PARTITION BY k", "[k,ts]", "[sym,k,ts]", "[ts,k]", "[sym,secret,k,ts]", "[k]", "[k,ts]", "[k]"},
                {"WHEN v < 2.0", "[v]", "[v,sym]", "[v,ts]", "[v,sym,secret]", "[v]", "[v]", "[v]"},
                {"WHEN ts < '2025-01-01T00:00:01.000000Z'", "[ts]", "[ts,sym]", "[ts]", "[ts,sym,secret]", "[ts]", "[ts]", "[ts]"},
                {"KEEP HIGHEST ON v PARTITION BY k", "[v,k]", "[sym,v,k,ts]", "[v,ts,k]", "[sym,v,secret,k,ts]", "[k,v,ts]", "[v,k]", "[k,v]"},
                {"KEEP 1 HIGHEST ON v PARTITION BY k", "[k,v,ts]", "[sym,k,v,ts]", "[ts,k,v]", "[sym,secret,k,v,ts]", "[k,v,ts]", "[k,v,ts]", "[k,v,ts]"},
                {"WHEN v < max(v) OVER (PARTITION BY k)", "[v,k]", "[sym,v,k,ts]", "[v,ts,k]", "[sym,v,secret,k,ts]", "[k,v,ts]", "[v,k]", "[k,v]"},
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, k SYMBOL, v DOUBLE, secret INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 'K', 1.0, 30, '2025-01-01T00:00:00.000000Z'),
                    ('B', 'K', 3.0, 10, '2025-01-01T00:00:01.000000Z'),
                    ('C', 'Z', 4.0, 40, '2025-01-01T00:00:02.000000Z')""");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();
            final RecordSelectSecurityContext security = new RecordSelectSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(security, bindVariableService, null, -1, null)) {
                for (String[] policy : policies) {
                    execute("CREATE VIEW exposed AS (SELECT sym FROM mv)");
                    drainWalAndViewQueues();
                    final String alter = "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS " + policy[0];
                    security.asked = null;
                    execute(alter, context);
                    Assert.assertEquals(alter, policy[1], security.asked);
                    drainWalQueue();

                    final boolean isLatest = policy[0].startsWith("KEEP LATEST");
                    assertSelectAsked(security, context, "SELECT sym FROM mv", policy[2]);
                    assertSelectAsked(security, context, "SELECT sym FROM '*!*mv'", policy[2]);
                    assertSelectAsked(security, context, "SELECT count() FROM (SELECT ts FROM mv)", policy[3]);
                    assertSelectAsked(security, context, "SELECT sym FROM mv WHERE secret > 0", policy[4]);
                    assertSelectAsked(security, context, "SELECT sym FROM exposed ORDER BY sym", policy[5]);
                    assertSelectAsked(security, context, "SELECT count() FROM exposed", policy[7]);
                    assertSelectAsked(security, context, "SELECT count() FROM mv", policy[6]);

                    for (String source : new String[]{"mv", "'*!*mv'", "exposed"}) {
                        assertQuery("SELECT sym FROM " + source + " ORDER BY sym").withContext(context).noLeakCheck()
                                .expectSize(isLatest).returns("sym\nB\nC\n");
                    }
                    assertQuery("SELECT count() FROM (SELECT ts FROM mv)").withContext(context).noLeakCheck()
                            .expectSize().noRandomAccess().returns("count\n2\n");
                    assertQuery("SELECT count() FROM exposed").withContext(context).noLeakCheck()
                            .expectSize().noRandomAccess().returns("count\n2\n");

                    execute("DROP VIEW exposed");
                    drainWalAndViewQueues();
                    execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
                    drainWalQueue();
                }
            }
        });
    }

    @Test
    public void testReferencesPassThroughProjectionsTheBinderAdds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, k SYMBOL, v DOUBLE, secret INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final RecordSelectSecurityContext security = new RecordSelectSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(security, bindVariableService, null, -1, null)) {
                assertSelectAsked(security, context, "SELECT sym FROM base ORDER BY v", "[sym,v]");
                assertSelectAsked(security, context, "SELECT sym FROM base ORDER BY v + 1", "[sym,v]");
                assertSelectAsked(security, context, "SELECT sym, max(v) OVER (PARTITION BY concat(k, 'x')) m FROM base", "[sym,v,k]");
                assertSelectAsked(security, context, "SELECT sym FROM (SELECT sym, ts FROM base) TIMESTAMP(ts)", "[sym,ts]");
            }
        });
    }

    @Test
    public void testWindowPolicyReadShape() throws Exception {
        final String plan = """
                SelectedRecord
                    Filter filter: __qdb_re_keep
                        VirtualRecord
                          functions: [sym,k,v,secret,ts,ts2,case([v<max,false,true])]
                            CachedWindowLight
                              unorderedFunctions: [max(v) over (partition by [k])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: mv
                """;
        final String rows = """
                sym\tk\tv\tsecret\tts\tts2
                B\tK\t3.0\t10\t2025-01-01T00:00:01.000000Z\t2025-01-06T00:00:00.000000Z
                C\tZ\t4.0\t40\t2025-01-01T00:00:02.000000Z\t2025-01-07T00:00:00.000000Z
                """;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, k SYMBOL, v DOUBLE, secret INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 'K', 1.0, 30, '2025-01-01T00:00:00.000000Z', '2025-01-05T00:00:00.000000Z'),
                    ('B', 'K', 3.0, 10, '2025-01-01T00:00:01.000000Z', '2025-01-06T00:00:00.000000Z'),
                    ('C', 'Z', 4.0, 40, '2025-01-01T00:00:02.000000Z', '2025-01-07T00:00:00.000000Z')""");
            execute("CREATE TABLE other (__qdb_re_keep INT, k SYMBOL, ots TIMESTAMP) TIMESTAMP(ots) PARTITION BY DAY");
            execute("""
                    INSERT INTO other VALUES
                    (1, 'K', '2025-01-01T00:00:00.000000Z'),
                    (2, 'Z', '2025-01-01T00:00:01.000000Z')""");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY k");
            drainWalAndMatViewQueues();

            final String batchPlan = """
                    --------------------------------------------
                    | Id | Operation         | Table | Workers |
                    --------------------------------------------
                    |  0 | Projection        |       |       1 |
                    |* 1 | └─Filter          |       |       1 |
                    |  2 |   └─Cached Window |       |       1 |
                    |  3 |     └─Table Scan  | mv    |       1 |
                    --------------------------------------------
                    
                      0 - columns: [sym, k, v, secret, ts, ts2]
                      1 - filter: case(v < max, false, true)
                      2 - functions: [max(v)]
                          partition by: [k]
                          frame: range between unbounded preceding and current row
                    
                    Note
                      - output ordered by ts
                    """;
            for (String read : new String[]{"SELECT * FROM mv", "mv"}) {
                assertQuery(read).noLeakCheck().timestamp("ts").withPlan(plan).withBatchPlan(batchPlan).returns(rows);
            }
            assertQuery("SELECT * FROM mv TIMESTAMP(ts2)").noLeakCheck().timestamp("ts2")
                    .withPlan(plan)
                    .withBatchPlan(batchPlan.replace("output ordered by ts\n", "output ordered by ts2\n"))
                    .returns(rows);
            assertQuery("SELECT * FROM mv ORDER BY ts DESC LIMIT 1").noLeakCheck().timestampDesc("ts").returns("""
                    sym\tk\tv\tsecret\tts\tts2
                    C\tZ\t4.0\t40\t2025-01-01T00:00:02.000000Z\t2025-01-07T00:00:00.000000Z
                    """);
            assertQuery("SELECT m.sym, m.ts, o.__qdb_re_keep FROM mv m JOIN other o ON m.k = o.k").noLeakCheck().noRandomAccess().returns("""
                    sym\tts\t__qdb_re_keep
                    B\t2025-01-01T00:00:01.000000Z\t1
                    C\t2025-01-01T00:00:02.000000Z\t2
                    """);

            assertExceptionNoLeakCheck("SELECT __qdb_re_keep FROM mv", 7, "Invalid column: __qdb_re_keep", sqlExecutionContext);
            assertExceptionNoLeakCheck("SELECT * FROM mv WHERE __qdb_re_keep", 23, "Invalid column: __qdb_re_keep", sqlExecutionContext);
            assertExceptionNoLeakCheck("SELECT * FROM mv TIMESTAMP(v)", 27, "not a TIMESTAMP", sqlExecutionContext);

            final RecordSelectSecurityContext security = new RecordSelectSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(security, bindVariableService, null, -1, null)) {
                assertSelectAsked(security, context, "SELECT DISTINCT k FROM mv", "[k,v,ts]");
            }
        });
    }

    @Test
    public void testWindowPolicyReadDeclaresTimestampAtAnyColumn() throws Exception {
        assertMemoryLeak(() -> {
            for (String columns : new String[]{"ts TIMESTAMP, sym SYMBOL, v DOUBLE", "sym SYMBOL, ts TIMESTAMP, v DOUBLE", "sym SYMBOL, v DOUBLE, ts TIMESTAMP"}) {
                execute("CREATE TABLE base (" + columns + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO base (sym, v, ts) VALUES
                        ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                        ('A', 3.0, '2024-01-02T00:00:00.000000Z'),
                        ('B', 2.0, '2024-01-03T00:00:00.000000Z')""");
                execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY sym");
                drainWalAndMatViewQueues();
                // The policy expires A's lower row, whichever column of the view holds the timestamp.
                assertQuery("SELECT sym, v, ts FROM mv")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                sym\tv\tts
                                A\t3.0\t2024-01-02T00:00:00.000000Z
                                B\t2.0\t2024-01-03T00:00:00.000000Z
                                """);
                assertQuery("SELECT ts, sum(v) s FROM mv SAMPLE BY 1d")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\ts
                                2024-01-02T00:00:00.000000Z\t3.0
                                2024-01-03T00:00:00.000000Z\t2.0
                                """);
                execute("DROP MATERIALIZED VIEW mv");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testWindowPolicySubQueryReadsViewAsPlainTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 3.0, '2024-01-01T12:00:00.000000Z'),
                    ('B', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('B', 5.0, '2024-01-03T00:00:00.000000Z'),
                    ('C', 4.0, '2024-01-04T00:00:00.000000Z')""");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();
            // Only A has two rows in one day, so the policy expires A's non-max row and keeps all of B and C.
            execute("""
                    ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY sym)
                    AND sym IN (SELECT sym FROM (SELECT sym, count() c, ts FROM mv SAMPLE BY 1d) WHERE c > 1)""");
            drainWalAndMatViewQueues();

            // The sub-query reads the view without the policy, like a table, so its SAMPLE BY runs in parallel.
            assertQuery("SELECT sym, v FROM mv ORDER BY ts")
                    .noLeakCheck()
                    .withPlanContaining("Async Stream Group By")
                    .withBatchPlanContaining("Cached Window", "Stream Group By")
                    .returns("""
                            sym\tv
                            A\t3.0
                            B\t2.0
                            B\t5.0
                            C\t4.0
                            """);
            // The read of the view applies the policy, so its SAMPLE BY keeps the cursor it streams from.
            assertQuery("SELECT ts, count() c FROM mv SAMPLE BY 1d")
                    .noLeakCheck()
                    .withPlanContaining("Sample By")
                    .withBatchPlanContaining("Sample By", "Cached Window", "Stream Group By")
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-03T00:00:00.000000Z\t1
                            2024-01-04T00:00:00.000000Z\t1
                            """);
        });
    }

    private static void assertExpiryClassification(
            SqlCompiler compiler,
            TableMetadata metadata,
            String predicate,
            boolean hasClock,
            boolean isDeterministic,
            boolean isMonotonic
    ) throws SqlException {
        final ExpiryValidationResult result = compiler.validateExpiryPolicy(
                sqlExecutionContext, null, metadata, predicate, 0);
        Assert.assertEquals("hasClock [predicate=" + predicate + ']', hasClock, result.hasClock());
        Assert.assertEquals("isDeterministic [predicate=" + predicate + ']', isDeterministic, result.isDeterministic());
        Assert.assertEquals("isMonotonic [predicate=" + predicate + ']', isMonotonic, result.isMonotonic());
    }

    // The time list values HH:MM of count minutes of a day stepMinutes apart from 00:00
    private static String minutesOfDay(int count, int stepMinutes) {
        final StringBuilder values = new StringBuilder();
        for (int k = 0; k < count; k++) {
            final int minute = k * stepMinutes;
            values.append(k == 0 ? "" : ",").append(String.format("%02d:%02d", minute / 60, minute % 60));
        }
        return values.toString();
    }

    private void assertCleanupWithStaleDiscoveryPredicateKeepsRows(String policyChangeSql, String newPredicateOrNullForDrop) throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('OLD1', 1.0, '2024-01-05T00:00:00.000000Z')," + // ts < now() -> strict-expired under the STALE predicate
                    "('OLD2', 2.0, '2024-01-08T00:00:00.000000Z')," + // ts < now() -> strict-expired under the STALE predicate
                    "('NEW', 3.0, '2024-01-20T00:00:00.000000Z')");   // active partition
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when ts < now()");
            drainWalAndMatViewQueues();

            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\n");

            // The stale discovery predicate: the strict policy in force at (simulated) discovery time.
            final TableToken token = engine.verifyTableName("mv");
            final String stalePredicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                stalePredicate = m.getExpiryPredicate();
            }

            // Apply the policy change FULLY (writer caught up): a reader opened now reflects the NEW policy, so
            // the seqTxn gate alone would NOT defer -- only the authoritative-predicate re-read does.
            execute(policyChangeSql);
            drainWalAndMatViewQueues();
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            Assert.assertEquals("precondition: policy change fully applied (writer caught up)",
                    tracker.getSeqTxn(), tracker.getWriterTxn());

            // Drive cleanup with the STALE strict predicate, exactly as a discovery snapshot taken before the change.
            final boolean reclaimed;
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                reclaimed = job.cleanupTable(token, stalePredicate);
            }
            Assert.assertFalse("cleanup must defer when the authoritative predicate changed since the discovery snapshot", reclaimed);

            if (newPredicateOrNullForDrop == null) {
                Assert.assertNull("DROP EXPIRE cleared the policy", expiryPredicate("mv"));
            } else {
                Assert.assertEquals(newPredicateOrNullForDrop, expiryPredicate("mv"));
            }
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");
            if (newPredicateOrNullForDrop == null) {
                assertQuery("select sym from mv order by sym").expectSize().noLeakCheck().returns("sym\nNEW\nOLD1\nOLD2\n");
            } else {
                assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\nOLD1\nOLD2\n");
            }
        });
    }

    private void assertConditionalFenceDefersPolicyChange(
            boolean isReplace,
            String policyChangeSql,
            String expectedPredicate
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute(isReplace
                    ? "insert into base values " +
                      "('OLD', 1.0, '2024-01-05T00:00:00.000000Z')," +
                      "('KEEP', 3.0, '2024-01-05T01:00:00.000000Z')," +
                      "('NEW', 4.0, '2024-01-20T00:00:00.000000Z')"
                    : "insert into base values " +
                      "('OLD', 1.0, '2024-01-05T00:00:00.000000Z')," +
                      "('NEW', 4.0, '2024-01-20T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("create materialized view mv as (select * from base) expire rows when v < 2");
            drainWalAndMatViewQueues();

            final TableToken token = engine.verifyTableName("mv");
            final String stalePredicate = expiryPredicate("mv");
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            final long seqTxnBefore = tracker.getSeqTxn();
            engine.getTableSequencerAPI().setTestNextTxnIfLastTxnBarrier(() -> {
                try {
                    execute(policyChangeSql);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertFalse("policy change must reject the cleanup fence", job.cleanupTable(token, stalePredicate));
            }
            Assert.assertEquals("rejected cleanup must not consume a sequencer txn", seqTxnBefore + 1, tracker.getSeqTxn());

            drainWalAndMatViewQueues();
            Assert.assertEquals(expectedPredicate, expiryPredicate("mv"));
            if (expectedPredicate == null) {
                assertQuery("select sym from mv order by sym").expectSize().noLeakCheck().returns("sym\nKEEP\nNEW\nOLD\n");
            } else {
                assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\nOLD\n");
            }
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n2\n");
        });
    }

    // Deterministic data-loss guard (non-fuzz): a cleanup sweep that snapshotted a now-STALE (stricter)
    // predicate must not physically delete rows the CURRENT (loosened / dropped) policy keeps. TableWriter's
    // policy-change apply path does not take the MatViewState lock the sweep holds, so a policy change can
    // apply mid-sweep; the sequencer-txn gate on every destructive commit (incl. the bounds-DROP fast path,
    // see RowExpiryCleanupJob) is what prevents the wipe. As in testDeterministicBackfillBetweenScanAndCommit-
    // Survives, there is no in-job hook to pause between the survivor scan and the destructive commit, so we
    // reproduce the gate's precondition DETERMINISTICALLY: the policy change is left COMMITTED-BUT-NOT-APPLIED
    // (its sequencer txn is published but not applied, so writerTxn < seqTxn). The upfront backlog check
    // defers before entering the bounds-DROP fast path.
    // Cleanup with the stale strict predicate MUST defer (reclaim nothing); after the change is applied, every row the new policy keeps must
    // still be physically present. The instruction-level scan-vs-commit interleave with the writer caught up is
    // exercised probabilistically by MatViewRowExpiryFuzzTest.
    private void assertConcurrentPolicyChangeKeepsRows(String policyChangeSql, String loosenedPredicateOrNullForDrop) throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(JAN_10);
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into base values " +
                    "('OLD1', 1.0, '2024-01-05T00:00:00.000000Z')," + // ts < now() -> strict-expired (non-active, bounds-DROP eligible)
                    "('OLD2', 2.0, '2024-01-08T00:00:00.000000Z')," + // ts < now() -> strict-expired (non-active, bounds-DROP eligible)
                    "('NEW', 3.0, '2024-01-20T00:00:00.000000Z')");   // active partition
            drainWalAndMatViewQueues();
            // A scalar "ts < now()" strict policy routes cleanup through the bounds-DROP fast path.
            execute("create materialized view mv as (select * from base) expire rows when ts < now()");
            drainWalAndMatViewQueues();

            // Under the strict policy the two old partitions are expired; only NEW is visible.
            assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\n");
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");

            final TableToken token = engine.verifyTableName("mv");
            final String stalePredicate;
            try (TableMetadata m = engine.getTableMetadata(token)) {
                stalePredicate = m.getExpiryPredicate();
            }
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            Assert.assertEquals("precondition: view fully applied", tracker.getSeqTxn(), tracker.getWriterTxn());

            // Apply the policy change to the view's sequencer but DO NOT apply it (no drain) -> writerTxn < seqTxn.
            execute(policyChangeSql);
            Assert.assertTrue(
                    "precondition: policy change must be committed-but-not-applied (writerTxn < seqTxn)",
                    tracker.getWriterTxn() < tracker.getSeqTxn()
            );

            // Cleanup with the STALE strict predicate must defer: the writer is not caught up, so no destructive
            // commit (bounds-DROP included) fires and nothing the loosened/dropped policy keeps can be wiped.
            final boolean reclaimed;
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                reclaimed = job.cleanupTable(token, stalePredicate);
            }
            Assert.assertFalse("cleanup must defer while a policy change is committed-but-not-applied", reclaimed);

            // Apply the policy change. No partition may have been reclaimed, and every row the new policy keeps
            // (all three under both the loosened threshold and DROP EXPIRE) must be present and visible.
            drainWalAndMatViewQueues();
            if (loosenedPredicateOrNullForDrop == null) {
                Assert.assertNull("DROP EXPIRE must clear the policy", expiryPredicate("mv"));
            } else {
                Assert.assertEquals(loosenedPredicateOrNullForDrop, expiryPredicate("mv"));
            }
            assertQuery("select count() p from table_partitions('mv')").noRandomAccess().expectSize().noLeakCheck().returns("p\n3\n");
            if (loosenedPredicateOrNullForDrop == null) {
                assertQuery("select sym from mv order by sym").expectSize().noLeakCheck().returns("sym\nNEW\nOLD1\nOLD2\n");
            } else {
                assertQuery("select sym from mv order by sym").noLeakCheck().returns("sym\nNEW\nOLD1\nOLD2\n");
            }
        });
    }

    private void assertMarkerSpellingsReturn(String viewName, boolean isSizeExpected, String expected) throws Exception {
        final String expectedCount = "count\n" + (expected.split("\n").length - 1) + "\n";
        for (String spelling : new String[]{viewName, "'*!*" + viewName + "'", "\"*!*" + viewName + "\""}) {
            assertQuery("SELECT count() FROM " + spelling).noRandomAccess().expectSize().noLeakCheck().returns(expectedCount);
            assertQuery("SELECT sym, v FROM " + spelling + " ORDER BY ts").expectSize(isSizeExpected).noLeakCheck().returns(expected);
            assertQuery("SELECT m.sym, m.v FROM base b JOIN " + spelling + " m ON b.ts = m.ts ORDER BY b.ts")
                    .noRandomAccess().noLeakCheck().returns(expected);
        }
    }

    private void assertMixedClockCleanupSkipped(String viewName, String predicate) throws Exception {
        execute("CREATE MATERIALIZED VIEW " + viewName + " AS (SELECT * FROM base) EXPIRE ROWS WHEN " + predicate);
        drainWalAndMatViewQueues();
        final TableToken token = engine.verifyTableName(viewName);
        final String storedPredicate = expiryPredicate(viewName);
        try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
            Assert.assertFalse("mixed clock/random threshold must skip physical cleanup", job.cleanupTable(token, storedPredicate));
        }
        drainWalAndMatViewQueues();
        assertQuery("SELECT count() p, sum(numRows) r FROM table_partitions('" + viewName + "')")
                .noRandomAccess()
                .expectSize()
                .noLeakCheck()
                .returns("p\tr\n3\t3\n");
    }

    private void assertPhysicalRows(int expected) throws Exception {
        assertQuery("SELECT sum(numRows) r FROM table_partitions('mv')")
                .noRandomAccess().expectSize().noLeakCheck().returns("r\n" + expected + "\n");
    }

    // Creates view mv over base, with a policy that expires row OLD and keeps row NEW, and returns the view's
    // refresh state.
    // Runs the cleanup on a view whose policy shows each reader their own rows, and checks that it
    // deletes nothing: alice keeps her 5 rows, admin keeps 3, and all 8 rows stay on disk.
    private void assertSelectAsked(RecordSelectSecurityContext security, SqlExecutionContext context, String sql, String expected) throws Exception {
        security.asked = null;
        try (RecordCursorFactory factory = select(sql, context); RecordCursor ignored = factory.getCursor(context)) {
            Assert.assertEquals(sql, expected, security.asked);
        }
    }

    private void assertSessionPredicateCleanupSkipped(String predicate) throws Exception {
        setCurrentMicros(JAN_10);
        final SqlExecutionContextImpl aliceContext = new SqlExecutionContextImpl(engine, 1).with(
                AllowAllSecurityContext.INSTANCE.forPrincipal("alice"),
                new BindVariableServiceImpl(configuration),
                null
        );
        try {
            execute("CREATE TABLE base (owner SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('admin', 1.0, '2024-01-01T01:00:00.000000Z'),
                    ('admin', 2.0, '2024-01-01T02:00:00.000000Z'),
                    ('alice', 3.0, '2024-01-01T03:00:00.000000Z'),
                    ('alice', 4.0, '2024-01-01T04:00:00.000000Z'),
                    ('alice', 5.0, '2024-01-02T01:00:00.000000Z'),
                    ('alice', 6.0, '2024-01-02T02:00:00.000000Z'),
                    ('admin', 7.0, '2024-01-03T01:00:00.000000Z'),
                    ('alice', 8.0, '2024-01-03T02:00:00.000000Z')""");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN " + predicate);
            drainWalAndMatViewQueues();

            assertQuery("SELECT count() FROM mv").withContext(aliceContext)
                    .noRandomAccess().expectSize().noLeakCheck().returns("count\n5\n");
            assertQuery("SELECT count() FROM mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n3\n");

            Assert.assertFalse("a session-dependent policy must skip physical cleanup [predicate=" + predicate + ']', runCleanup("mv"));
            drainWalAndMatViewQueues();

            assertQuery("SELECT count() FROM mv").withContext(aliceContext)
                    .noRandomAccess().expectSize().noLeakCheck().returns("count\n5\n");
            assertQuery("SELECT count() FROM mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n3\n");
            assertPhysicalRows(8);
        } finally {
            Misc.free(aliceContext);
        }
        execute("DROP MATERIALIZED VIEW mv");
        execute("DROP TABLE base");
        drainWalAndMatViewQueues();
    }

    private MatViewState createValueExpiryView() throws SqlException {
        execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
        execute("""
                insert into base values
                ('OLD', 1.0, '2024-01-05T00:00:00.000000Z'),
                ('NEW', 3.0, '2024-01-20T00:00:00.000000Z')""");
        drainWalAndMatViewQueues();
        execute("create materialized view mv as (select * from base) expire rows when v < 2");
        drainWalAndMatViewQueues();
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv"));
        Assert.assertNotNull("mat view must have a refresh state", state);
        return state;
    }

    private String expiryPredicate(String name) {
        final TableToken token = engine.verifyTableName(name);
        try (TableMetadata m = engine.getTableMetadata(token)) {
            return m.getExpiryPredicate();
        }
    }

    /**
     * Reports whether the state holds a parked cursor factory, consuming it and freeing it on the way out so
     * a failed assertion does not also surface as a native-memory leak that hides the real cause.
     */
    private boolean hasParkedFactory(MatViewState state) {
        Assert.assertTrue(state.tryLock());
        final RecordCursorFactory factory;
        try {
            factory = state.acquireRecordFactory();
        } finally {
            state.unlock();
        }
        Misc.free(factory);
        return factory != null;
    }

    private boolean runCleanup(String name) {
        final TableToken token = engine.verifyTableName(name);
        final String predicate;
        try (TableMetadata m = engine.getTableMetadata(token)) {
            predicate = m.getExpiryPredicate();
        }
        try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
            return job.cleanupTable(token, predicate);
        }
    }

    /**
     * Grants everything except a SELECT on {@code mv} that reads column {@code v}. An empty column list
     * means every column, so it is denied too.
     */
    private static final class DenyPolicyColumnSelectSecurityContext extends AllowAllSecurityContext {
        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            if (!Chars.equals(tableToken.getTableName(), "mv")) {
                return;
            }
            boolean isDenied = columnNames.size() == 0;
            for (int i = 0, n = columnNames.size(); i < n && !isDenied; i++) {
                isDenied = Chars.equals(columnNames.getQuick(i), "v");
            }
            if (isDenied) {
                throw CairoException.authorization().put("permission denied [select on mv(v)]");
            }
        }
    }

    private static void printRows(RecordCursorFactory factory, StringSink rows) throws Exception {
        rows.clear();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.println(record, factory.getMetadata(), rows);
            }
        }
    }

    private static final class RecordSelectSecurityContext extends AllowAllSecurityContext {
        private String asked;

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            asked = columnNames.toString();
        }
    }
}
