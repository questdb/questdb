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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.mv.ForwardingMatViewStateStore;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.mv.MatViewRefreshTask;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.mv.MatViewTimerTask;
import io.questdb.cairo.mv.WalTxnRangeLoader;
import io.questdb.cairo.security.AbstractPrincipalAwareSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.text.CopyImportContext;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.RecordToRowCopierUtils;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.catalogue.MatViewsFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.ops.CreateMatViewOperationImpl;
import io.questdb.jit.JitUtil;
import io.questdb.mp.Queue;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.CompositePartitionRandomiser;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.TableUtils.DETACHED_DIR_MARKER;
import static io.questdb.cairo.wal.WalUtils.*;
import static io.questdb.test.tools.TestUtils.assertContains;
import static io.questdb.test.tools.TestUtils.generateRandom;


public class MatViewTest extends AbstractCairoTest {
    private static final String BASE_TABLE_NAME = "base_price";
    private static final String PRICE_1H_SQL = "select sym, last(price) as price, ts from base_price sample by 1h";
    private final int rowsPerQuery;
    private final TestTimestampType timestampType;

    public MatViewTest() {
        final Rnd rnd = generateRandom(LOG);
        this.rowsPerQuery = rnd.nextInt(100) > 50 ? -1 : 1;
        this.timestampType = TestUtils.getTimestampType(rnd);
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // override default to test copy
        inputRoot = TestUtils.getCsvRoot();
        inputWorkRoot = TestUtils.unchecked(() -> temp.newFolder("imports" + System.nanoTime()).getAbsolutePath());
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        if (rowsPerQuery > 0) {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, rowsPerQuery);
        }
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 1);
        enableCompositePartitionRandomisation(generateRandom(LOG));
    }

    @Test
    public void testRebaseWalBaseTableInvalidatesDependentMatView() throws Exception {
        // REBASE WAL requires suspension to block writes.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            drainWalAndMatViewQueues();
            assertQuery("select price from price_1h").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("price\n1.323\n");

            final TableToken oldBase = engine.verifyTableName("base_price");
            final int oldId = oldBase.getTableId();

            // Rebase the BASE table (not the view).
            execute("alter table base_price suspend wal");
            execute("alter table base_price rebase wal");
            drainWalAndMatViewQueues();

            final TableToken newBase = engine.verifyTableName("base_price");
            Assert.assertNotEquals(oldBase.getDirName(), newBase.getDirName());
            Assert.assertNotEquals(oldId, newBase.getTableId());
            assertQuery("select count() from base_price").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");

            // The base rebase invalidated the dependent mat view (its watermark no longer maps onto the
            // reset base sequencer). It does NOT silently serve a stale incremental refresh.
            assertQuery("select view_status from materialized_views").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("view_status\ninvalid\n");

            // A full refresh recovers it against the rebased base.
            execute("refresh materialized view price_1h full;");
            drainWalAndMatViewQueues();
            assertQuery("select view_status from materialized_views").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("view_status\nvalid\n");
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");

            // And it tracks new base data again afterwards.
            execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T13:01')");
            drainWalAndMatViewQueues();
            assertQuery("price_1h").noLeakCheck().expectSize().timestamp("ts").returns("sym\tprice\tts\n" +
                    "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                    "gbpusd\t1.5\t2024-09-10T13:00:00.000000Z\n");
        });
    }

    @Test
    public void testRebaseWalBaseTableInvalidatingSuspendedDependentDoesNotEscapeRefreshWorker() throws Exception {
        // C2 fix. testRebaseWalBaseTableInvalidatesDependentMatView with the dependent view ALSO hard-suspended
        // before the base is rebased. The rebase enqueues an INVALIDATE of the suspended dependent;
        // invalidateView must NOT acquire its WAL writer -- under cairo.wal.apply.suspended.write.denied=true
        // that throws CairoException.tableSuspended, which handleErrorRetryRefresh does not recognize, so
        // before the fix it rethrew out of MatViewRefreshJob.run() (the drain, which runs the refresh job on
        // this thread, would throw) and the invalidation was silently dropped. The fix adds the
        // isViewWriteSuspended up-front gate plus an isTableSuspendedError backstop (mirroring the five refresh
        // paths): the worker survives, the view is left valid while suspended (its data is unchanged), and the
        // operator recovers it with a full refresh after RESUME WAL -- a rebased base is not picked up by a
        // plain incremental refresh.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            drainQueues();
            // The view is valid and previously refreshed (lastRefreshBaseTxn != -1), so the cascade reaches
            // the getWalWriter acquire rather than short-circuiting.
            assertQuery("select view_status from materialized_views").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("view_status\nvalid\n");

            // Hard-suspend the DEPENDENT view itself, so invalidating it would need its WAL writer.
            execute("alter materialized view price_1h suspend wal");

            // Rebase the base table: enqueues an INVALIDATE of the now-suspended dependent price_1h.
            execute("alter table base_price suspend wal");
            execute("alter table base_price rebase wal");

            // The refresh job skips the suspended view's invalidation instead of escaping run(): the drain
            // completes without throwing. The view is left valid (its data is unchanged while suspended).
            drainQueues();
            assertQuery("select view_status from materialized_views").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("view_status\nvalid\n");
            assertQuery("select suspended from wal_tables() where name = 'price_1h'").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("suspended\ntrue\n");

            // Resume and recover with a full refresh against the rebased base; the worker stays healthy. The FULL
            // waits until the view's WAL applies the invalidation that RESUME WAL redelivered.
            execute("alter materialized view price_1h resume wal");
            execute("refresh materialized view price_1h full");
            drainQueues();
            drainQueues();
            assertQuery("select view_status from materialized_views").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("view_status\nvalid\n");
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");
        });
    }

    @Test
    public void testRebaseWalMaterializedView() throws Exception {
        // REBASE WAL requires suspension to block writes.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            drainWalAndMatViewQueues();
            assertQuery("select price from price_1h").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("price\n1.323\n");

            final TableToken oldView = engine.verifyTableName("price_1h");
            final int oldId = oldView.getTableId();
            Assert.assertTrue(oldView.isMatView());

            // Rebase the materialized view itself.
            execute("alter materialized view price_1h suspend wal");
            execute("alter materialized view price_1h rebase wal");
            drainWalQueue();

            final TableToken newView = engine.verifyTableName("price_1h");
            // New identity, still a registered mat view, data preserved via hard links.
            Assert.assertTrue(newView.isMatView());
            Assert.assertNotEquals(oldView.getDirName(), newView.getDirName());
            Assert.assertNotEquals(oldId, newView.getTableId());
            Assert.assertNotNull(engine.getDependentViewGraph().getViewDefinition(newView));
            assertQuery("select price from price_1h").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("price\n1.323\n");

            // The rebased view still refreshes from the base (a full refresh, watermark not preserved).
            execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T13:01')");
            drainWalAndMatViewQueues();
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testRebaseWalMaterializedViewInvalidatesDependentMatViews() throws Exception {
        // REBASE WAL requires suspension to block writes.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // A chain rooted at the mat view that gets rebased:
            //   base_price -> price_1h -> price_1d -> price_1w
            //                          \-> price_1d_2
            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "create materialized view price_1d as " +
                            "select sym, last(price) as price, ts from price_1h sample by 1d"
            );
            execute(
                    "create materialized view price_1d_2 as " +
                            "select sym, last(price) as price, ts from price_1h sample by 1d"
            );
            execute(
                    "create materialized view price_1w as " +
                            "select sym, last(price) as price, ts from price_1d sample by 7d"
            );
            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            drainQueues();

            // The whole chain refreshes clean before the rebase.
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1d\tprice_1h\tvalid\t
                            price_1d_2\tprice_1h\tvalid\t
                            price_1h\tbase_price\tvalid\t
                            price_1w\tprice_1d\tvalid\t
                            """);

            final TableToken oldView = engine.verifyTableName("price_1h");
            final int oldId = oldView.getTableId();
            Assert.assertTrue(oldView.isMatView());

            // Rebase the MIDDLE mat view (price_1h), which is itself the base of price_1d / price_1d_2.
            execute("alter materialized view price_1h suspend wal");
            execute("alter materialized view price_1h rebase wal");
            drainQueues();

            // New identity for the rebased view, still a registered mat view.
            final TableToken newView = engine.verifyTableName("price_1h");
            Assert.assertTrue(newView.isMatView());
            Assert.assertNotEquals(oldView.getDirName(), newView.getDirName());
            Assert.assertNotEquals(oldId, newView.getTableId());

            // The rebase replaced price_1h's target token (old dir dropped, new dir created) and reset its
            // sequencer, so its dependents' watermarks no longer map onto it: both direct dependents are
            // invalidated. The invalidation no longer cascades to the grandchild (price_1w), which stays valid
            // on price_1d's rows. The reason the direct dependents see is "base table is dropped or renamed"
            // (the only source of that string is MatViewRefreshJob.checkIfBaseTableDropped, which fires when
            // the base token fails verification during the rebase teardown) rather than the "base table
            // rebase" reason CairoEngine enqueues -- accurate either way, since a rebase drops and recreates
            // the target token. The rebased price_1h itself comes back valid (fresh default state, data
            // preserved via hard links).
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1d\tprice_1h\tinvalid\tbase table is dropped or renamed
                            price_1d_2\tprice_1h\tinvalid\tbase table is dropped or renamed
                            price_1h\tbase_price\tvalid\t
                            price_1w\tprice_1d\tvalid\t
                            """);

            // A full refresh of the dependents recovers them against the rebased price_1h.
            execute("refresh materialized view price_1d full");
            execute("refresh materialized view price_1d_2 full");
            execute("refresh materialized view price_1w full");
            drainQueues();
            assertQuery("select view_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1d\tvalid\t
                            price_1d_2\tvalid\t
                            price_1h\tvalid\t
                            price_1w\tvalid\t
                            """);
        });
    }

    @Test
    public void testRebaseWalMaterializedViewKeepsExpireRows() throws Exception {
        // REBASE resets the metadata version of the cloned _meta. The EXPIRE ROWS policy that an ALTER set,
        // taking the metadata version above zero, sits in a section of _meta that the minor version gates,
        // so it must survive the reset: SHOW CREATE keeps printing it and reads keep hiding expired rows.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym VARCHAR, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    INSERT INTO base_price VALUES
                    ('gbpusd', 1.320, '2024-09-10T12:01'),
                    ('gbpusd', 0.5, '2024-09-10T13:01')""");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET EXPIRE ROWS WHEN price < 1.0 CLEANUP EVERY 30m");
            drainWalAndMatViewQueues();

            final String expectedDdl = """
                    ddl
                    CREATE MATERIALIZED VIEW 'price_1h' WITH BASE 'base_price' REFRESH IMMEDIATE AS (
                    SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h
                    ) PARTITION BY DAY EXPIRE ROWS WHEN price < 1.0 CLEANUP EVERY 30m;
                    """;
            final String expectedRows = """
                    sym\tprice\tts
                    gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                    """;
            assertQuery("SHOW CREATE MATERIALIZED VIEW price_1h").noLeakCheck().noRandomAccess().returns(expectedDdl);
            assertQuery("SELECT sym, price, ts FROM price_1h").noLeakCheck().timestamp("ts").returns(expectedRows);

            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW price_1h REBASE WAL");
            drainWalQueue();

            assertQuery("SHOW CREATE MATERIALIZED VIEW price_1h").noLeakCheck().noRandomAccess().returns(expectedDdl);
            assertQuery("SELECT sym, price, ts FROM price_1h").noLeakCheck().timestamp("ts").returns(expectedRows);
        });
    }

    @Test
    public void testRebaseWalMaterializedViewKeepsTtl() throws Exception {
        // REBASE resets the metadata version of the cloned _meta. The TTL that an ALTER set, taking
        // the metadata version above zero, must survive the reset.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym VARCHAR, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
            execute("INSERT INTO base_price VALUES ('gbpusd', 1.320, '2024-09-10T12:01')");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET TTL 2 DAYS");
            drainWalAndMatViewQueues();

            final String expectedDdl = """
                    ddl
                    CREATE MATERIALIZED VIEW 'price_1h' WITH BASE 'base_price' REFRESH IMMEDIATE AS (
                    SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h
                    ) PARTITION BY DAY TTL 2 DAYS;
                    """;
            assertQuery("SHOW CREATE MATERIALIZED VIEW price_1h").noLeakCheck().noRandomAccess().returns(expectedDdl);

            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW price_1h REBASE WAL");
            drainWalQueue();

            assertQuery("SHOW CREATE MATERIALIZED VIEW price_1h").noLeakCheck().noRandomAccess().returns(expectedDdl);
        });
    }

    @Test
    public void testSuspendedMatViewFullRefreshNotInvalidatedWhenWriteDenied() throws Exception {
        // With cairo.wal.apply.suspended.write.denied=true, CairoEngine.getWalWriter refuses a hard-suspended
        // view with CairoException.tableSuspended. REFRESH ... FULL on such a view must skip, not invalidate.
        // Without the fix the refusal marks the view invalid in memory (the persisted state file, hence
        // view_status, is untouched -- silent), which then blocks the post-resume incremental refresh.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            drainQueues();
            assertQuery("price_1h")
                    .noLeakCheck().expectSize().timestamp("ts")
                    .returns("sym\tprice\tts\ngbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n");

            // Suspend, then ask for a full refresh. The job picks up the FULL_REFRESH task and must skip it
            // (the getWalWriter refusal under write-denied) instead of failing into invalidation.
            execute("alter materialized view price_1h suspend wal");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            // Resume and drive a normal incremental refresh with a new base row. This only catches up if the
            // suspended full refresh left the view valid in memory; otherwise the in-memory invalidation
            // blocks it and the 13:00 bucket never appears.
            execute("alter materialized view price_1h resume wal");
            execute("insert into base_price values('gbpusd', 1.500, '2024-09-10T13:01')");
            drainQueues();

            assertQuery("select view_status from materialized_views")
                    .noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary()
                    .returns("view_status\nvalid\n");
            assertQuery("price_1h order by ts")
                    .noLeakCheck().expectSize().timestamp("ts")
                    .returns("sym\tprice\tts\n" +
                            "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                            "gbpusd\t1.5\t2024-09-10T13:00:00.000000Z\n");
        });
    }

    @Test
    public void testSuspendedMatViewNotInvalidatedOnBaseCommitWhenWriteDenied() throws Exception {
        // M1 regression: with cairo.wal.apply.suspended.write.denied=true, CairoEngine.getWalWriter refuses a
        // hard-suspended view with CairoException.tableSuspended. A base-table commit enqueues an incremental
        // refresh of the suspended view; the refresh job must skip it rather than route the refusal through
        // refreshFailState, which would mark the view sticky-invalid (recoverable only by REFRESH ... FULL)
        // and cascade-invalidate its dependents.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            drainQueues();
            assertQuery("select view_status from materialized_views")
                    .noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary()
                    .returns("view_status\nvalid\n");
            assertQuery("price_1h")
                    .noLeakCheck().expectSize().timestamp("ts")
                    .returns("sym\tprice\tts\ngbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n");

            // Suspend the view, then write to the base table. The base commit enqueues an incremental refresh
            // of the now-suspended view -- the exact path that used to invalidate it.
            execute("alter materialized view price_1h suspend wal");
            execute("insert into base_price values('gbpusd', 1.500, '2024-09-10T13:01')");
            drainQueues();

            // While suspended, monitoring still reads view_status=valid: it comes from the persisted state
            // file, which the refused invalid-state mint never rewrites -- the "silent" half of M1. The data
            // is unchanged too (write-denied suspension buffers nothing). The fix is proven by the correct,
            // complete catch-up after resume below; without it, the failed refresh corrupts the view (a
            // duplicated bucket) instead of cleanly skipping.
            assertQuery("select view_status from materialized_views")
                    .noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary()
                    .returns("view_status\nvalid\n");
            assertQuery("select suspended from wal_tables() where name = 'price_1h'")
                    .noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary()
                    .returns("suspended\ntrue\n");
            assertQuery("price_1h")
                    .noLeakCheck().expectSize().timestamp("ts")
                    .returns("sym\tprice\tts\ngbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n");

            // Resume the view. The next base-table commit re-triggers the refresh, which catches up across the
            // row written while suspended (13:01) and the new one (14:01): WAL purge retained the base WAL the
            // skipped view still needed (it clamps retention to the view's own lastRefreshBaseTxn), so no data
            // is lost.
            execute("alter materialized view price_1h resume wal");
            execute("insert into base_price values('gbpusd', 1.700, '2024-09-10T14:01')");
            drainQueues();

            assertQuery("select view_status from materialized_views")
                    .noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary()
                    .returns("view_status\nvalid\n");
            assertQuery("price_1h order by ts")
                    .noLeakCheck().expectSize().timestamp("ts")
                    .returns("sym\tprice\tts\n" +
                            "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                            "gbpusd\t1.5\t2024-09-10T13:00:00.000000Z\n" +
                            "gbpusd\t1.7\t2024-09-10T14:00:00.000000Z\n");
        });
    }

    @Test
    public void testSuspendWalDuringMatViewApplyStaysSuspended() throws Exception {
        // ALTER MATERIALIZED VIEW ... SUSPEND WAL lands while the apply of the view's own WAL, already past
        // the hard-suspension check, is parked in its open of a new partition. The parked apply finishes,
        // and its progress must leave the view suspended with the operator's tag and message: the refresh
        // keeps committing to the view's WAL, nothing applies it, and RESUME WAL lands it.
        final AtomicBoolean isArmed = new AtomicBoolean();
        final CountDownLatch parked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final String[] viewDir = new String[1];
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                final String dir = viewDir[0];
                if (dir != null
                        && Utf8s.containsAscii(name, dir)
                        && Utf8s.containsAscii(name, "2024-10")
                        && Utf8s.endsWithAscii(name, ".d")
                        && isArmed.compareAndSet(true, false)) {
                    parked.countDown();
                    try {
                        if (!release.await(30, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("the parked apply was never released");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            // The randomiser commits transactions of its own to the view, which the txn counts below exclude.
            disableCompositePartitionRandomisation();
            execute("create table base_price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("create materialized view price_1h as select sym, last(price) as price, ts from base_price sample by 1h");
            execute("insert into base_price values ('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();
            final TableToken viewToken = engine.verifyTableName("price_1h");
            viewDir[0] = viewToken.getDirName();

            // The view is partitioned by month. The refresh commits the October bucket to the view's WAL, and
            // another thread's apply of it parks in its open of the new partition.
            execute("insert into base_price values ('gbpusd', 1.330, '2024-10-11T12:01')");
            drainWalQueue();
            drainMatViewQueue(engine);
            final long committedSeqTxn = engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn();
            isArmed.set(true);
            final AtomicReference<Throwable> applyError = new AtomicReference<>();
            final Thread applier = new Thread(() -> {
                try {
                    drainWalQueue();
                } catch (Throwable th) {
                    applyError.set(th);
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            });
            applier.start();
            try {
                Assert.assertTrue("the view's apply never reached the October partition", parked.await(30, TimeUnit.SECONDS));
                execute("alter materialized view price_1h suspend wal with 'DISK FULL', 'manual halt'");
            } finally {
                release.countDown();
                applier.join();
            }
            Assert.assertNull(applyError.get());
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            Assert.assertEquals("the parked apply lands what was committed before the suspension", committedSeqTxn, viewTracker.getWriterTxn());
            assertMatViewSuspensionReport("price_1h\ttrue\tDISK FULL\tmanual halt\n");

            // The refresh keeps committing to the view's WAL, and nothing applies it.
            execute("insert into base_price values ('gbpusd', 1.340, '2024-11-12T12:01')");
            drainQueues();
            Assert.assertEquals(committedSeqTxn, viewTracker.getWriterTxn());
            Assert.assertTrue("the refresh must commit the November bucket", viewTracker.getSeqTxn() > committedSeqTxn);
            assertMatViewSuspensionReport("price_1h\ttrue\tDISK FULL\tmanual halt\n");
            assertQuery("price_1h")
                    .noLeakCheck().expectSize().timestamp("ts")
                    .returns("sym\tprice\tts\n" +
                            "gbpusd\t1.32\t2024-09-10T12:00:00.000000Z\n" +
                            "gbpusd\t1.33\t2024-10-11T12:00:00.000000Z\n");

            execute("alter materialized view price_1h resume wal");
            drainQueues();
            assertMatViewSuspensionReport("price_1h\tfalse\t\t\n");
            Assert.assertEquals(viewTracker.getSeqTxn(), viewTracker.getWriterTxn());
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "select sym, last(price) as price, ts from base_price sample by 1h",
                    "price_1h",
                    LOG
            );
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
        });
    }

    @Test
    public void testAllNullCaseCastInDefinition() throws Exception {
        // The refresh runs the view's SAMPLE BY, whose reduce read the all-NULL CASE as an INT and a
        // DOUBLE; before the CASE folded to the NULL literal that read threw and invalidated the view.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String viewSql = "SELECT ts, (CASE WHEN x > 0 THEN NULL END)::int k, max((CASE WHEN x > 0 THEN NULL END)::double) m, count() c"
                    + " FROM base_price SAMPLE BY 1h";
            createMatView(viewSql);
            execute("""
                    INSERT INTO base_price VALUES
                      ('2026-04-01T00:00:00.000000Z', 'A', 1),
                      ('2026-04-01T00:30:00.000000Z', 'B', -1),
                      ('2026-04-01T01:00:00.000000Z', NULL, NULL),
                      ('2026-04-01T01:30:00.000000Z', 'A', 3)""");
            drainQueues();
            assertAllNullCaseMatView(viewSql, """
                    ts\tk\tm\tc
                    2026-04-01T00:00:00.000000Z\tnull\tnull\t2
                    2026-04-01T01:00:00.000000Z\tnull\tnull\t2
                    """);

            execute("""
                    INSERT INTO base_price VALUES
                      ('2026-04-01T01:45:00.000000Z', 'B', 5),
                      ('2026-04-01T02:00:00.000000Z', 'A', -5)""");
            drainQueues();
            assertAllNullCaseMatView(viewSql, """
                    ts\tk\tm\tc
                    2026-04-01T00:00:00.000000Z\tnull\tnull\t2
                    2026-04-01T01:00:00.000000Z\tnull\tnull\t3
                    2026-04-01T02:00:00.000000Z\tnull\tnull\t1
                    """);
        });
    }

    @Test
    public void testAlterAddIndexInvalidStatement() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  sym symbol, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = 0;
            execute("create materialized view price_1h as select sym, last(price) as price, ts from base_price sample by 1h");

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter",
                    38,
                    "'column' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter;",
                    38,
                    "'column' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter blah",
                    39,
                    "'column' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column",
                    45,
                    "column name expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column;",
                    45,
                    "column name expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column xyz",
                    46,
                    "column 'xyz' does not exist in materialized view 'price_1h'"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column price",
                    51,
                    "'symbol capacity', 'add index' or 'drop index' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column price;",
                    51,
                    "'symbol capacity', 'add index' or 'drop index' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column price x",
                    52,
                    "'symbol capacity', 'add index' or 'drop index' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column price ADD",
                    55,
                    "'index' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column price ADD something",
                    56,
                    "'index' expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column price ADD index",
                    46,
                    "column 'price' is of type 'DOUBLE'. Index supports column type 'SYMBOL' only."
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym ADD index xxx",
                    60,
                    "'capacity' keyword expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym ADD index Capacity",
                    68,
                    "index capacity value expected"
            );

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym ADD index Capacity S",
                    69,
                    "index capacity value must be numeric"
            );
        });
    }

    @Test
    public void testAlterMixed() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute("insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T12:01')");
            // set refresh limit
            execute("alter materialized view price_1h set refresh limit 2 hours;");
            currentMicros = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-09-10T13:00:00.000000Z");
            drainQueues();

            // expect new limit
            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + ", " +
                    "refresh_limit, refresh_limit_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit
                            price_1h\timmediate\tbase_price\t2024-09-10T13:00:00.000000Z\t2024-09-10T13:00:00.000000Z\tvalid\t1\t1\t2\tHOUR
                            """);

            // insert a few old timestamps
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-01T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-01T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-01T12:02')"
            );
            currentMicros = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-09-10T16:00:00.000000Z");
            drainQueues();

            // all old timestamps should be ignored
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                            """));

            // change symbol capacity
            execute("alter materialized view price_1h alter column sym symbol capacity 1000;");
            drainQueues();

            // expect new capacity
            assertQuery("select \"column\", symbolCapacity from (show columns from price_1h) where type = 'SYMBOL'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("column\tsymbolCapacity\nsym\t1024\n");

            // change TTL
            execute("alter materialized view price_1h set TTL 2 DAYS;");
            drainQueues();

            // advance wall clock to match data timestamps (TTL uses min of maxTimestamp and wall clock)
            currentMicros = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-09-30T13:00:00.000000Z");

            // insert timestamps at current wall clock time
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-30T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-30T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-30T12:02')"
            );
            drainQueues();

            // older partition should be dropped due to TTL
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-30T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-30T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testAlterQuotedColumnName() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  \"MY_SYM\" symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select \"MY_SYM\", last(price) as price, ts from base_price sample by 1h");

            execute("INSERT INTO base_price VALUES ('gbpusd', 1.310, '2024-09-10T12:05')");
            drainQueues();

            execute("ALTER MATERIALIZED VIEW price_1h ALTER COLUMN \"MY_SYM\" ADD INDEX");
            drainQueues();

            try (TableReader reader = getReader("price_1h")) {
                int colIndex = reader.getMetadata().getColumnIndex("MY_SYM");
                Assert.assertTrue(reader.getMetadata().isColumnIndexed(colIndex));
            }

            execute("ALTER MATERIALIZED VIEW price_1h ALTER COLUMN \"MY_SYM\" DROP INDEX");
            drainQueues();

            try (TableReader reader = getReader("price_1h")) {
                int colIndex = reader.getMetadata().getColumnIndex("MY_SYM");
                Assert.assertFalse(reader.getMetadata().isColumnIndexed(colIndex));
            }
        });
    }

    @Test
    public void testAlterRefreshLimit() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            drainQueues();

            // expect no limit
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + ", " +
                    "refresh_limit, refresh_limit_unit " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tvalid\t1\t1\t0\t
                            """);

            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            """));

            // set refresh limit
            execute("alter materialized view price_1h set refresh limit 1 day;");
            drainQueues();

            // expect new limit
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tvalid\t1\t1\t1\tDAY
                            """);

            // insert a few old timestamps and a single newer one
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-01T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-01T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-01T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T15:02')"
            );
            currentMicros = parseFloorPartialTimestamp("2024-09-10T16:00:00.000000Z");
            drainQueues();

            // the older timestamps should be ignored
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("sym\tprice\tts\n" +
                            "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                            "gbpusd\t1.321\t2024-09-10T13:00:00.000000Z\n" +
                            "gbpusd\t1.321\t2024-09-10T15:00:00.000000Z\n" + // the newer timestamp
                            "jpyusd\t103.21\t2024-09-10T12:00:00.000000Z\n"));

            // disable refresh limit
            execute("alter materialized view price_1h set refresh limit 0 hour;");
            drainQueues();

            // expect new limit
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit
                            price_1h\timmediate\tbase_price\t2024-09-10T16:00:00.000000Z\t2024-09-10T16:00:00.000000Z\tvalid\t2\t2\t0\t
                            """);

            // insert old timestamps once again
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-01T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-01T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-01T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T15:02')"
            );
            drainQueues();

            // the older timestamps should be aggregated
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("sym\tprice\tts\n" +
                            "gbpusd\t1.323\t2024-09-01T12:00:00.000000Z\n" + // old timestamp
                            "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                            "gbpusd\t1.321\t2024-09-10T13:00:00.000000Z\n" +
                            "gbpusd\t1.321\t2024-09-10T15:00:00.000000Z\n" +
                            "jpyusd\t103.21\t2024-09-01T12:00:00.000000Z\n" + // old timestamp
                            "jpyusd\t103.21\t2024-09-10T12:00:00.000000Z\n"));
        });
    }

    @Test
    public void testAlterRefreshLimitFullRefresh() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2023-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2023-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2023-11-10T12:02')" +
                            ",('gbpusd', 1.321, '2023-11-10T13:02')"
            );
            drainWalQueue();

            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 2 months;");

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.000000Z");
            drainQueues();

            // expect no refresh
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + ", " +
                    "refresh_limit, refresh_limit_unit " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit
                            price_1h\tmanual\tbase_price\t\t\tvalid\t-1\t1\t2\tMONTH
                            """);
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            // full refresh should respect the refresh limit,
            // so only the 2023-11-10 rows should be aggregated in the view
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit
                            price_1h\tmanual\tbase_price\t2024-01-01T01:01:01.000000Z\t2024-01-01T01:01:01.000000Z\tvalid\t1\t1\t2\tMONTH
                            """);
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.321\t2023-11-10T13:00:00.000000Z
                            jpyusd\t103.21\t2023-11-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testAlterRefreshLimitInvalidStatement() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh",
                    44,
                    "'limit' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh;",
                    44,
                    "'limit' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh limit;",
                    51,
                    "missing argument, should be <number> <unit> or <number_with_unit>"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh limit foobar;",
                    51,
                    "invalid argument, should be <number> <unit> or <number_with_unit>"
            );

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + ", " +
                    "refresh_limit, refresh_limit_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit
                            price_1h\timmediate\tbase_price\t\t\tvalid\t-1\t0\t0\t
                            """);
        });
    }

    @Test
    public void testAlterRefreshLimitPeriodMatView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2023-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2023-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2023-12-31T12:02')" +
                            ",('gbpusd', 1.321, '2023-12-31T13:02')"
            );
            drainWalQueue();

            execute(
                    "create materialized view price_1h refresh period(length 24h) as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 2 months;");

            // period refresh should respect the refresh limit,
            // so only the 2023-12-31 rows should be aggregated in the view;
            // the view was created on the real clock, and the clock now steps
            // back into the 24h period [2024-01-01, 2024-01-02), so the last
            // complete period ends at 2024-01-01T00:00
            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.000000Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, refresh_period_hi, " + txnColumns() + ", " +
                    "period_length, period_length_unit, refresh_limit, refresh_limit_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_period_hi\trefresh_base_table_txn\tbase_table_txn\tperiod_length\tperiod_length_unit\trefresh_limit\trefresh_limit_unit
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.000000Z\t2024-01-01T01:01:01.000000Z\tvalid\t2024-01-01T00:00:00.000000Z\t1\t1\t24\tHOUR\t2\tMONTH
                            """);
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.321\t2023-12-31T13:00:00.000000Z
                            jpyusd\t103.21\t2023-12-31T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testAlterRefreshManualFromImmediate() throws Exception {
        // The immediate -> manual ALTER has to register the refresh intervals update timer. Without
        // it the view never caches its refresh intervals, so WalPurgeJob keeps every base table WAL
        // segment from the view's last refreshed txn onwards -- unbounded disk growth on the base
        // table, not on the view.
        //
        // The assertions below count the base table's transactions and name its WAL segment
        // directory, neither of which survives the extra transaction and WAL writer the composite
        // randomiser commits against that table.
        disableCompositePartitionRandomisation();
        // Keep the adaptive WAL purge floor moving despite the frozen test clock.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh immediate as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);

            // Pre-state for the assertion at the end: while the view is still immediate and
            // non-period, MatViewTimerJob owns no refresh intervals update timer for it, so the tick
            // above cached nothing. Only the ALTER below can register that timer.
            Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(0, viewState.getRefreshIntervals().size());

            execute("alter materialized view price_1h set refresh manual;");
            drainQueues();
            drainMatViewTimerQueue(timerJob);

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-11T12:01')" +
                            ",('jpyusd', 103.21, '2024-09-11T12:02')"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-12T13:01')" +
                            ",('jpyusd', 103.21, '2024-09-12T13:02')"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-12T03:01')" +
                            ",('jpyusd', 103.21, '2024-09-12T23:02')"
            );
            drainQueues();

            // the refresh intervals update timer must have cached the newly inserted intervals.
            // Ordering matters: drainQueues() never runs MatViewTimerJob, so this drain consumes the
            // task the post-ALTER tick enqueued, by which time the base table sits at txn 4 (plus the
            // content-neutral transactions the composite randomiser injects, which are subtracted back
            // out here the way txnColumns() does it for SQL-level assertions). Draining right after that
            // tick would consume it at txn 1 and nothing re-enqueues it, so the assertions below would
            // describe the pre-insert state instead.
            final int injectedTxn = CompositePartitionRandomiser.injectedTxnCount(engine, BASE_TABLE_NAME);
            Assert.assertEquals(4 + injectedTxn, viewState.getRefreshIntervalsBaseTxn());
            final LongList expectedIntervals = new LongList();
            expectedIntervals.add(timestampType.getDriver().parseFloorLiteral("2024-09-11T12:01"), timestampType.getDriver().parseFloorLiteral("2024-09-11T12:02"));
            expectedIntervals.add(timestampType.getDriver().parseFloorLiteral("2024-09-12T03:01"), timestampType.getDriver().parseFloorLiteral("2024-09-12T23:02"));
            TestUtils.assertEquals(expectedIntervals, viewState.getRefreshIntervals());

            // that unblocks WalPurgeJob, so the base table WAL segments go away
            final TableToken baseTableToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseTableToken);
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1);
                // The composite randomiser opens and closes its own WAL writer on the base table, which
                // releases wal1 to WalPurgeJob earlier than this test does, so with the randomiser on the
                // segment can already be gone here. With it off the test's own pooled writer still holds
                // wal1 open, and it has to be present, otherwise the assertion after the purge is vacuous.
                if (injectedTxn == 0) {
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
                }

                takeSavePointIfAdaptive(baseTableToken);
                engine.releaseInactiveTableSequencers();
                drainPurgeJob();

                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testAlterRefreshParamsImmediateToManual() throws Exception {
        testAlterRefreshParamsToManual("immediate");
    }

    @Test
    public void testAlterRefreshParamsManualToManual() throws Exception {
        testAlterRefreshParamsToManual("manual");
    }

    @Test
    public void testAlterRefreshParamsPeriodIntervalToManual() throws Exception {
        testAlterRefreshParamsToManual("period(sample by interval)");
    }

    @Test
    public void testAlterRefreshParamsPeriodToManual() throws Exception {
        testAlterRefreshParamsToManual("period(length 1h)");
    }

    @Test
    public void testAlterRefreshParamsTimerToManual() throws Exception {
        testAlterRefreshParamsToManual("every 10m");
    }

    @Test
    public void testAlterRefreshParamsToImmediate() throws Exception {
        testAlterRefreshParamsToTarget(
                "immediate",
                new TestRefreshParams()
                        .ofDeferred()
                        .ofImmediate()
        );
    }

    @Test
    public void testAlterRefreshParamsToManual() throws Exception {
        testAlterRefreshParamsToTarget(
                "manual",
                new TestRefreshParams()
                        .ofDeferred()
                        .ofManual()
        );
    }

    @Test
    public void testAlterRefreshParamsToPeriod() throws Exception {
        testAlterRefreshParamsToTarget(
                "immediate period(length 12h time zone 'Europe/London' delay 1h)",
                new TestRefreshParams()
                        .ofDeferred()
                        .ofPeriod()
        );
    }

    @Test
    public void testAlterRefreshParamsToPeriodInterval() throws Exception {
        testAlterRefreshParamsToTarget(
                "immediate period(sample by interval)",
                new TestRefreshParams()
                        .ofDeferred()
                        .ofPeriodInterval()
        );
    }

    @Test
    public void testAlterRefreshParamsToTimer() throws Exception {
        testAlterRefreshParamsToTarget(
                "every 42m start '1970-01-01T00:00:00.000000Z' time zone 'Europe/Sofia'",
                new TestRefreshParams()
                        .ofDeferred()
                        .ofTimer()
        );
    }

    @Test
    public void testAlterRefreshPeriodFromImmediate() throws Exception {
        // An immediate, non-period view owns no timers at all, so this ALTER is the only thing that
        // can register the period timer. Gating the timer job's re-registration on the removal
        // having found something stranded exactly this view: materialized_views() reported the
        // period and view_status='valid' while nothing ever closed a period out, and only a
        // restart, whose hydration republishes an ADD, brought the timer back.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh immediate as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );

            // A day boundary, so the period the ALTER starts is aligned with the clock.
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Convert the view to a period one. This must register its period timer.
            execute("alter materialized view price_1h set refresh immediate period (length 1d);");
            drainQueues();
            // The period timer is due right away. Its first range refresh covers everything before
            // the period that has just started, i.e. an empty base table.
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("select view_name, refresh_type, view_status, timer_start, period_length, period_length_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimer_start\tperiod_length\tperiod_length_unit
                            price_1h\timmediate\tvalid\t2000-01-01T00:00:00.000000Z\t1\tDAY
                            """);

            // New base data lands inside the current, still open period. The view stays immediate,
            // so the commit does notify it, but a period view materializes only periods that have
            // closed, so nothing shows up yet.
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2000-01-01T12:01')" +
                            ",('gbpusd', 1.323, '2000-01-01T12:02')" +
                            ",('jpyusd', 103.21, '2000-01-01T12:02')" +
                            ",('gbpusd', 1.321, '2000-01-01T13:02')"
            );
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            // The period closes. No further base table commit follows, so the period timer is the
            // only thing left that can close the period out and advance the view.
            currentMicros = parseFloorPartialTimestamp("2000-01-02T00:00:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2000-01-01T12:00:00.000000Z
                            gbpusd\t1.321\t2000-01-01T13:00:00.000000Z
                            jpyusd\t103.21\t2000-01-01T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testAlterRefreshPeriodLengthErrorOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW price_1h_t REFRESH EVERY 1h AS SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h");
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 25h time zone 'foobar' delay 30h)",
                    62,
                    "maximum supported length interval is 24 hours: 25h"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'foobar' delay 2h)",
                    75,
                    "invalid timezone: foobar"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 25h time zone 'Europe/Sofia' delay 1x)",
                    97,
                    "Invalid unit: 1x"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'foobar' delay 1x)",
                    90,
                    "Invalid unit: 1x"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 25h time zone 'Europe/Sofia'",
                    90,
                    "'delay' or ')' expected"
            );
            assertQuery("SELECT view_name, refresh_type, timer_interval, period_length FROM materialized_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\trefresh_type\ttimer_interval\tperiod_length
                            price_1h_t\ttimer\t1\t0
                            """);
        });
    }

    @Test
    public void testAlterRefreshPeriodSampleByIntervalTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            // The local day is the 29th in Berlin (UTC+1) and the 28th in New York (UTC-4).
            currentMicros = MicrosTimestampDriver.floor("2026-10-28T23:30:00.000000Z");
            for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                execute("CREATE TABLE base (ts " + type + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (String timeZone : new String[]{"Europe/Berlin", "America/New_York"}) {
                    final String query = "SELECT ts, sum(v) s FROM base SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE '" + timeZone + "'";
                    final String name = timeZone.substring(timeZone.indexOf('/') + 1).toLowerCase();
                    execute("CREATE MATERIALIZED VIEW " + name + "_altered AS (" + query + ") PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW " + name + "_altered SET REFRESH PERIOD (SAMPLE BY INTERVAL)");
                    execute("CREATE MATERIALIZED VIEW " + name + "_created REFRESH PERIOD (SAMPLE BY INTERVAL) AS (" + query + ") PARTITION BY DAY");
                }
                drainWalAndMatViewQueues();
                assertQuery("SELECT view_name, timer_time_zone, timer_start, period_length, period_length_unit FROM materialized_views() ORDER BY view_name")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                view_name\ttimer_time_zone\ttimer_start\tperiod_length\tperiod_length_unit
                                berlin_altered\tEurope/Berlin\t2026-10-29T00:00:00.000000Z\t1\tDAY
                                berlin_created\tEurope/Berlin\t2026-10-29T00:00:00.000000Z\t1\tDAY
                                new_york_altered\tAmerica/New_York\t2026-10-28T00:00:00.000000Z\t1\tDAY
                                new_york_created\tAmerica/New_York\t2026-10-28T00:00:00.000000Z\t1\tDAY
                                """);
                execute("DROP ALL");
            }
        });
    }

    @Test
    public void testAlterRefreshPeriodTooLong() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW price_long AS SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1000000h");
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW price_long SET REFRESH PERIOD (SAMPLE BY INTERVAL)",
                    73,
                    "maximum supported length interval is 24 hours: 1000000h"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW price_long SET REFRESH PERIOD (LENGTH 1000000h)",
                    62,
                    "maximum supported length interval is 24 hours: 1000000h"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW price_long SET REFRESH PERIOD (LENGTH 35791395m)",
                    62,
                    "maximum supported length interval is 24 hours: 35791395m"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW price_long SET REFRESH PERIOD (LENGTH 1h DELAY 1000000h)",
                    71,
                    "delay cannot be equal to or greater than length"
            );
            assertQuery("SELECT view_name, refresh_type, period_length FROM materialized_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\trefresh_type\tperiod_length
                            price_long\timmediate\t0
                            """);
        });
    }

    @Test
    public void testAlterRefreshTimer1() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh every 1h deferred start '2260-12-12T12:00:00.000000Z' as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            // no refresh should happen as the start timestamp is in future
            final String start = "1999-01-01T01:01:01.842574Z";
            currentMicros = parseFloorPartialTimestamp(start);
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + ", " +
                    "timer_time_zone, timer_start, timer_interval, timer_interval_unit " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit
                            price_1h\ttimer\tbase_price\t\t\tvalid\t-1\t1\t\t2260-12-12T12:00:00.000000Z\t1\tHOUR
                            """);

            // the view should refresh after we change the timer schedule
            execute("alter materialized view price_1h set refresh every 1m start '" + start + "';");
            drainQueues();
            // we need timers to tick
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit
                            price_1h\ttimer\tbase_price\t1999-01-01T01:02:01.842574Z\t1999-01-01T01:02:01.842574Z\tvalid\t1\t1\t\t1999-01-01T01:01:01.842574Z\t1\tMINUTE
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testAlterRefreshTimer2() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual deferred as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            // no refresh should happen as the view is manual
            final String start = "1999-01-01T01:01:01.842574Z";
            currentMicros = parseFloorPartialTimestamp(start);
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + ", " +
                    "timer_time_zone, timer_start, timer_interval, timer_interval_unit " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit
                            price_1h\tmanual\tbase_price\t\t\tvalid\t-1\t1\t\t\t0\t
                            """);

            // the view should refresh after we change the timer schedule
            execute("alter materialized view price_1h set refresh every 1m start '" + start + "';");
            drainQueues();
            // we need timers to tick
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit
                            price_1h\ttimer\tbase_price\t1999-01-01T01:02:01.842574Z\t1999-01-01T01:02:01.842574Z\tvalid\t1\t1\t\t1999-01-01T01:01:01.842574Z\t1\tMINUTE
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testAlterRefreshTimerFromImmediate() throws Exception {
        // An immediate, non-period view owns no timers, so the ALTER below is the only thing that
        // can register them. Gating the timer job's re-registration on the removal having found
        // something used to strand exactly this view: it reported refresh_type='timer' and
        // view_status='valid' while nothing ever scheduled it, and only a restart brought it back.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh immediate as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );

            final String start = "1999-01-01T01:01:01.842574Z";
            currentMicros = parseFloorPartialTimestamp(start);
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Convert the view to a timer one. This must register its timers.
            execute("alter materialized view price_1h set refresh every 1m start '" + start + "';");
            drainQueues();
            // The freshly registered timer is due right away, so let its first, empty refresh run.
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final String matViewsSql = "select view_name, refresh_type, view_status, timer_start, timer_interval, timer_interval_unit " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimer_start\ttimer_interval\ttimer_interval_unit
                            price_1h\ttimer\tvalid\t1999-01-01T01:01:01.842574Z\t1\tMINUTE
                            """);

            // New base data lands. The view is no longer immediate, so base table commits don't
            // refresh it any more; only the timer can.
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            // Let the timer come due.
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testAlterRefreshTimerInvalidStatement() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = 0;
            execute("create materialized view price_1h as select sym, last(price) as price, ts from base_price sample by 1h");
            execute("create materialized view price_1h_t refresh every 1h as select sym, last(price) as price, ts from base_price sample by 1h");

            assertExceptionNoLeakCheck(
                    "alter materialized view base_price set refresh every 1h",
                    24,
                    "materialized view name expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh every foobar",
                    51,
                    "Invalid unit: foobar"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh every 42h foobar",
                    55,
                    "unexpected token [foobar]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh immediate foobar",
                    55,
                    "unexpected token [foobar]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set refresh manual foobar",
                    52,
                    "unexpected token [foobar]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh",
                    46,
                    "'every' or 'limit' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh start",
                    47,
                    "'every' or 'limit' expected"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW 'price_1h_t' SET REFRESH EVERY",
                    54,
                    "interval expected"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW 'price_1h_t' SET REFRESH EVERY foobaz",
                    55,
                    "Invalid unit: foobaz"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW 'price_1h_t' SET REFRESH EVERY 1s;",
                    55,
                    "unsupported interval unit: s, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 1h start",
                    61,
                    "START timestamp"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 3d start 'foobar'",
                    62,
                    "invalid START timestamp value"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 3d foobar",
                    56,
                    "unexpected token [foobar]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 3d start '2020-09-10T20:00:00.000000Z' time zone 'foobar'",
                    102,
                    "invalid timezone: foobar"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 3d start '2020-09-10T20:00:00.000000Z' time zone 'Europe/London' foobar",
                    118,
                    "unexpected token [foobar]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 1M start '2020-09-10T20:00:00.000000Z' barbaz",
                    92,
                    "unexpected token [barbaz]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every -1M start '2020-09-10T20:00:00.000000Z'",
                    53,
                    "positive number expected: -"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 0M start '2020-09-10T20:00:00.000000Z'",
                    53,
                    "positive number expected: 0M"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period foobar",
                    54,
                    "'(' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh manual period length",
                    61,
                    "'(' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh every 2h period (start)",
                    64,
                    "'length' or 'sample' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period( length",
                    61,
                    "LENGTH interval expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period( length 30m",
                    65,
                    "'time zone' or 'delay' or ')' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period ( length 1d ) foobar",
                    68,
                    "unexpected token [foobar]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period ( length 2h time foobar )",
                    71,
                    "'zone' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period(length 30m time zone)",
                    74,
                    "TIME ZONE name expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'foobar')",
                    75,
                    "invalid timezone: foobar"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone delay)",
                    75,
                    "TIME ZONE name expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'Europe/Sofia' delay foobar)",
                    96,
                    "Invalid unit: foobar"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'Europe/Sofia' delay 2h)",
                    96,
                    "delay cannot be equal to or greater than length"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'Europe/Sofia' delay -2h)",
                    96,
                    "positive number expected: -"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'Europe/Sofia' delay 0h)",
                    96,
                    "positive number expected: 0h"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length -1h delay 42m)",
                    62,
                    "positive number expected: -"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 0m)",
                    62,
                    "positive number expected: 0m"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 1h time zone 'Europe/Sofia' delay 30m foobar",
                    100,
                    "')' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (length 25h delay 2h)",
                    62,
                    "maximum supported length interval is 24 hours: 25h"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (sample)",
                    61,
                    "'by' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (sample by)",
                    64,
                    "'interval' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h_t set refresh period (sample by interval foobar)",
                    74,
                    "')' expected"
            );

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + ", " +
                    "timer_time_zone, timer_start, timer_interval, timer_interval_unit " +
                    "from materialized_views " +
                    "order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit
                            price_1h\timmediate\tbase_price\t\t\tvalid\t-1\t0\t\t\t0\t
                            price_1h_t\ttimer\tbase_price\t\t\tvalid\t-1\t0\t\t1970-01-01T00:00:00.000000Z\t1\tHOUR
                            """);
        });
    }

    @Test
    public void testAlterSymbolCapacity() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            drainQueues();

            // expect default capacity
            assertQuery("select \"column\", symbolCapacity from (show columns from price_1h) where type = 'SYMBOL'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("column\tsymbolCapacity\nsym\t128\n");

            // change sym capacity
            execute("alter materialized view price_1h alter column sym symbol capacity 1000");
            drainQueues();

            // expect larger capacity
            assertQuery("select \"column\", symbolCapacity from (show columns from price_1h) where type = 'SYMBOL'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("column\tsymbolCapacity\nsym\t1024\n");

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tvalid\t1\t1
                            """);

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testAlterSymbolCapacityInvalidStatement() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            assertExceptionNoLeakCheck(
                    "alter materialized foobar;",
                    19,
                    "'view' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view foobar;",
                    24,
                    "materialized view does not exist [view=foobar]"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h",
                    32,
                    "'add', 'alter', 'as', 'convert', 'drop', 'rename', 'resume', 'set', 'suspend' or 'with' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h foobar",
                    33,
                    "'add', 'alter', 'as', 'convert', 'drop', 'rename', 'resume', 'set', 'suspend' or 'with' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter",
                    38,
                    "'column' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter foobar;",
                    39,
                    "'column' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column foobar",
                    46,
                    "column 'foobar' does not exist in materialized view 'price_1h'"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym;",
                    49,
                    "'symbol capacity', 'add index' or 'drop index' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym foobar;",
                    50,
                    "'symbol capacity', 'add index' or 'drop index' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column price symbol;",
                    46,
                    "column 'price' is not of symbol type"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym symbol",
                    56,
                    "'capacity' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym symbol capacity;",
                    65,
                    "numeric capacity expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym symbol capacity -42;",
                    66,
                    "min symbol capacity is 2"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym symbol capacity 1073741825;",
                    66,
                    "max symbol capacity is 1073741824"
            );
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW price_1h ALTER COLUMN sym SYMBOL CAPACITY 42 foobar;",
                    69,
                    "unexpected token [foobar] while trying to change symbol capacity"
            );

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t\t\tvalid\t-1\t0
                            """);
        });
    }

    @Test
    public void testAlterTtl() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute("create materialized view price_1h as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY;");
            execute("alter materialized view price_1h set ttl 2d;");

            execute(
                    "insert into base_price values('gbpusd', 1.310, '2024-09-10T12:05')" +
                            ",('gbpusd', 1.311, '2024-09-11T13:03')" +
                            ",('gbpusd', 1.312, '2024-09-12T13:03')" +
                            ",('gbpusd', 1.313, '2024-09-13T13:03')" +
                            ",('gbpusd', 1.314, '2024-09-14T13:03')"
            );
            drainQueues();

            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.312\t2024-09-12T13:00:00.000000Z
                                    gbpusd\t1.313\t2024-09-13T13:00:00.000000Z
                                    gbpusd\t1.314\t2024-09-14T13:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testAlterTtlInvalidStatement() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set",
                    36,
                    "'ttl', 'expire', 'refresh' or 'format' expected"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set ttl",
                    40,
                    "missing argument, should be <number> <unit> or <number_with_unit>"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set ttl;",
                    41,
                    "missing argument, should be <number> <unit> or <number_with_unit>"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set ttl foobar",
                    41,
                    "invalid argument, should be <number> <unit> or <number_with_unit>"
            );
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h set ttl 1 hour;",
                    41,
                    "TTL value must be an integer multiple of the partition size (its time interval)"
            );

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t\t\tvalid\t-1\t0
                            """);
        });
    }

    @Test
    public void testAsOfJoinBinarySearchHintInMatView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                    CREATE TABLE 'trades' (\s
                    price DOUBLE,
                    volume DOUBLE,
                    ts #TIMESTAMP
                    ) timestamp(ts) PARTITION BY DAY WAL""");

            execute("""
                    insert into trades
                      select\s
                        rnd_double() price,
                        rnd_double() volume,
                        ('2025'::timestamp + x * 200_000_000L + rnd_int(0, 10_000, 0))::timestamp as ts,
                      from long_sequence(5_000)
                    """
            );
            executeWithRewriteTimestamp("""
                    CREATE TABLE 'prices' (\s
                    bid DOUBLE,
                    ask DOUBLE,
                    valid BOOLEAN,
                    ts #TIMESTAMP
                    ) timestamp(ts) PARTITION BY DAY WAL
                    """);

            execute("""
                    insert into prices\s
                      select\s
                        rnd_double() bid,
                        rnd_double() ask,
                        rnd_boolean() valid,
                        ('2025'::timestamp + x * 1_000_000L + rnd_int(0, 10_000, 0))::timestamp as ts,
                      from long_sequence(1_000_000)
                    """
            );

            final String mvWithoutHint = """
                    create materialized view daily_summary\s
                    WITH BASE trades
                    as (
                    select trades.ts, count(*) as count, sum(volume) as sum, min(price) as min, max(price) as max, avg(price) as avg
                    FROM trades
                    asof join (select * from prices where valid) prices
                    sample by 1d
                    );""";
            final String mvWithLinearHint = """
                    create materialized view daily_summary\s
                    WITH BASE trades
                    as (
                    select /*+ ASOF_LINEAR(trades prices) */ trades.ts, count(*) as count, sum(volume) as sum, min(price) as min, max(price) as max, avg(price) as avg
                    FROM trades
                    asof join (select * from prices where valid) prices
                    sample by 1d
                    );""";

            // without the hint it does use Fast (=default)
            assertQuery(mvWithoutHint).noLeakCheck().assertsPlanContaining("Filtered AsOf Join Fast");

            // LINEAR hint -> does NOT use Fast
            assertQuery(mvWithLinearHint).noLeakCheck().assertsPlanContaining("AsOf Join");
            assertQuery(mvWithLinearHint).noLeakCheck().assertsPlanNotContaining("Fast");

            // ok, now the real data: first try the view without the hint
            execute(mvWithoutHint);
            drainQueues();
            final String expectedView = """
                    ts\tcount\tsum\tmin\tmax\tavg
                    2025-01-01T00:00:00.000000Z\t431\t215.12906540853268\t0.0031075670450616544\t0.9975907992178104\t0.4923297830071461
                    2025-01-02T00:00:00.000000Z\t432\t214.8933638390628\t0.0027013057617086833\t0.9997998069306392\t0.5363814932706943
                    2025-01-03T00:00:00.000000Z\t432\t211.63403995544482\t0.0014510055926236776\t0.9979936641680203\t0.4900138748185357
                    2025-01-04T00:00:00.000000Z\t432\t225.1870697913935\t0.0026339327135822543\t0.9996217482017493\t0.49406088823120226
                    2025-01-05T00:00:00.000000Z\t432\t213.8124549264717\t0.00985149958244913\t0.9981734770138071\t0.4728684440748092
                    2025-01-06T00:00:00.000000Z\t432\t214.8994847762188\t0.0010433040681515626\t0.9998120012952196\t0.48758818235506823
                    2025-01-07T00:00:00.000000Z\t432\t220.0881500794553\t0.0014542249844708977\t0.9973956570924076\t0.5131734923704387
                    2025-01-08T00:00:00.000000Z\t432\t218.41372811829154\t8.166095924849737E-4\t0.9976953158075262\t0.5276052830143888
                    2025-01-09T00:00:00.000000Z\t432\t220.10482943202246\t0.0011023415061862663\t0.9974983068581821\t0.493060539742248
                    2025-01-10T00:00:00.000000Z\t432\t208.43848337612906\t0.0028067126112681917\t0.9976283386812487\t0.5136095078793146
                    2025-01-11T00:00:00.000000Z\t432\t213.02005186038846\t8.598501058093566E-4\t0.999708216046598\t0.5040670959429089
                    2025-01-12T00:00:00.000000Z\t249\t119.80938485754517\t0.007906045439897036\t0.9962991313334122\t0.4923923393746041
                    """;
            assertQuery("SELECT * FROM daily_summary")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expectedView));

            // now, recreate the view with avoid hint
            execute("drop materialized view daily_summary");
            execute(mvWithLinearHint);
            drainQueues();

            // it must result in the same data
            assertQuery("SELECT * FROM daily_summary")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expectedView));
        });
    }

    @Test
    public void testBareFunctionCallKeepsMeaningWhenBaseGainsColumn() throws Exception {
        // CREATE requires the parentheses of a call to pi(), so a column the base table gains later under the
        // same name leaves the view computing the function.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, v double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            execute("create materialized view mv as (select ts, pi() as pi, avg(v) as avg from base_price sample by 1d)");
            drainQueues();

            execute("alter table base_price add column pi double");
            execute("insert into base_price values('gbpusd', 2.5, '2024-09-11T12:01', 7.0)");
            drainQueues();
            execute("refresh materialized view mv full");
            drainQueues();
            assertQuery("select view_sql, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_sql\tview_status\nselect ts, pi() as pi, avg(v) as avg from base_price sample by 1d\tvalid\n");
            assertQuery("mv")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            ts\tpi\tavg
                            2024-09-10T00:00:00.000000Z\t3.141592653589793\t1.5
                            2024-09-11T00:00:00.000000Z\t3.141592653589793\t2.5
                            """));
        });
    }

    @Test
    public void testBareFunctionCallRequiresParentheses() throws Exception {
        // CREATE reads a bare name as a column, so a bare name that names no column but a zero-argument function
        // fails at its position and asks for the parentheses, also quoted, in another case, next to a wildcard
        // and in sub-queries. Written with parentheses, the queries are stored as written, and a passthrough
        // view's refresh, which reads every bare name as a column, keeps calling the function.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, v double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            // the query with the bare call, where the bare call starts, and the query with the parentheses
            final String[][] queries = {
                    {
                            "select ts, pi, avg(v) as avg from base_price sample by 1d",
                            "pi,",
                            "select ts, pi() as pi, avg(v) as avg from base_price sample by 1d"
                    },
                    {
                            "select ts, \"pi\", avg(v) as avg from base_price sample by 1d",
                            "\"pi\"",
                            "select ts, pi() as pi, avg(v) as avg from base_price sample by 1d"
                    },
                    {
                            "select *, pi from base_price",
                            "pi from",
                            "select *, pi() as pi from base_price"
                    },
                    {
                            "select ts, avg(v) as avg from base_price where v < (select pi from long_sequence(1)) sample by 1d",
                            "pi from",
                            "select ts, avg(v) as avg from base_price where v < (select pi() from long_sequence(1)) sample by 1d"
                    },
                    {
                            "select ts, avg(v) as avg from base_price where v < (select pi() from long_sequence(1))" +
                                    " and v <> (select pi from long_sequence(1)) sample by 1d",
                            "pi from",
                            "select ts, avg(v) as avg from base_price where v < (select pi() from long_sequence(1))" +
                                    " and v <> (select pi() from long_sequence(1)) sample by 1d"
                    },
                    {
                            "select ts, PI, avg(v) as avg from base_price sample by 1d",
                            "PI,",
                            "select ts, PI() as PI, avg(v) as avg from base_price sample by 1d"
                    }
            };
            for (int i = 0; i < queries.length; i++) {
                final String prefix = "create materialized view mv" + i + " as (";
                final String name = queries[i][1].startsWith("PI") ? "PI" : "pi";
                assertExceptionNoLeakCheck(
                        prefix + queries[i][0] + ")",
                        prefix.length() + queries[i][0].indexOf(queries[i][1]),
                        name + " is not a column; write " + name + "() to call the function"
                );
                execute(prefix + queries[i][2] + ")");
            }
            drainQueues();
            assertQuery("select view_name, view_sql, view_status from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("view_name\tview_sql\tview_status\n" +
                            "mv0\t" + queries[0][2] + "\tvalid\n" +
                            "mv1\t" + queries[1][2] + "\tvalid\n" +
                            "mv2\t" + queries[2][2] + "\tvalid\n" +
                            "mv3\t" + queries[3][2] + "\tvalid\n" +
                            "mv4\t" + queries[4][2] + "\tvalid\n" +
                            "mv5\t" + queries[5][2] + "\tvalid\n");
            assertQuery("mv0")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("ts\tpi\tavg\n2024-09-10T00:00:00.000000Z\t3.141592653589793\t1.5\n"));
            assertQuery("mv2")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("sym\tv\tts\tpi\ngbpusd\t1.5\t2024-09-10T12:01:00.000000Z\t3.141592653589793\n"));
            assertQuery("mv4")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("ts\tavg\n2024-09-10T00:00:00.000000Z\t1.5\n"));

            // SHOW CREATE prints the stored call, and running that output again recreates the same view.
            printSql("show create materialized view mv0");
            final String ddl = sink.toString().substring(sink.toString().indexOf('\n') + 1).trim();
            execute("drop materialized view mv0");
            drainQueues();
            execute(ddl);
            drainQueues();
            // The re-created view stores the line breaks around the query that SHOW CREATE prints.
            assertQuery("select view_sql from materialized_views where view_name = 'mv0'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_sql\n\n" + queries[0][2] + "\n\n");
            assertQuery("mv0")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("ts\tpi\tavg\n2024-09-10T00:00:00.000000Z\t3.141592653589793\t1.5\n"));
        });
    }

    @Test
    public void testBareFunctionCallsStayAllowedOnContextAfterCreate() throws Exception {
        // CREATE compiles the view's query with bare names read as columns on the caller's own context, which
        // the connection goes on using; the context reads bare function names as calls again afterwards, also
        // after a CREATE that the rule fails.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, v double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view mv as (select ts, pi() as pi, avg(v) as avg from base_price sample by 1d)");
            assertQuery("select pi from long_sequence(1)")
                    .expectSize()
                    .noLeakCheck()
                    .returns("pi\n3.141592653589793\n");
            final String bareCall = "create materialized view mv_bare as (select ts, pi, avg(v) as avg from base_price sample by 1d)";
            assertExceptionNoLeakCheck(bareCall, bareCall.indexOf("pi,"), "pi is not a column; write pi() to call the function");
            assertQuery("select pi from long_sequence(1)")
                    .expectSize()
                    .noLeakCheck()
                    .returns("pi\n3.141592653589793\n");

            // CREATE stores the wildcard as written, so a wildcard that repeats a column of the select list is
            // accepted too.
            execute("create materialized view price_copy as (select ts, * from base_price)");
            assertQuery("select pi from long_sequence(1)")
                    .expectSize()
                    .noLeakCheck()
                    .returns("pi\n3.141592653589793\n");
        });
    }

    @Test
    public void testBareFunctionNameColumnLossInvalidatesView() throws Exception {
        // A base column named like a zero-argument function stays a column reference in the stored query. Once
        // the base drops or renames it, a passthrough view's refresh fails to resolve the name instead of calling
        // version(). A wildcard is stored as written and no longer produces the dropped column, so its view column
        // reads NULL and the view stays valid.
        assertMemoryLeak(() -> {
            final String[][] cases = {
                    {"select sym, version, ts from base_price", "alter table base_price drop column version", "invalid\t[12]: Invalid column: version"},
                    {"select sym, version, ts from base_price", "alter table base_price rename column version to version_x", "invalid\t[12]: Invalid column: version"},
                    {"select * from base_price", "alter table base_price drop column version", "valid\t"},
                    {"select sym, \"version\", ts from base_price", "alter table base_price drop column version", "invalid\t[12]: Invalid column: version"},
                    {"select sym, length(version) as vlen, ts from base_price", "alter table base_price drop column version", "invalid\t[19]: Invalid column: version"}
            };
            for (String[] c : cases) {
                executeWithRewriteTimestamp(
                        "create table base_price (" +
                                "sym varchar, version varchar, v double, ts #TIMESTAMP" +
                                ") timestamp(ts) partition by DAY WAL"
                );
                execute("insert into base_price values('gbpusd', 'v1', 1.5, '2024-09-10T12:01')");
                execute("create materialized view mv as (" + c[0] + ")");
                drainQueues();
                assertQuery("select view_status from materialized_views")
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("view_status\nvalid\n");

                execute(c[1]);
                drainQueues();
                execute("refresh materialized view mv full");
                drainQueues();
                assertQuery("select view_status, invalidation_reason from materialized_views")
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("view_status\tinvalidation_reason\n" + c[2] + "\n");

                execute("drop materialized view mv");
                execute("drop table base_price");
                drainQueues();
            }
        });
    }

    @Test
    public void testBareFunctionNameColumnLossOnAggregatingView() throws Exception {
        // An aggregating view's refresh reads a bare name that matches no column as a call to the zero-argument
        // function of that name, so the queries that older binaries stored as written keep refreshing. Once the
        // base drops or renames the version column, the refresh calls version() and the view stays valid.
        // questdb/questdb#7744 tracks making this refresh fail instead.
        assertMemoryLeak(() -> {
            final String[] alters = {
                    "alter table base_price drop column version",
                    "alter table base_price rename column version to version_x"
            };
            for (String alter : alters) {
                executeWithRewriteTimestamp(
                        "create table base_price (" +
                                "sym varchar, version varchar, v double, ts #TIMESTAMP" +
                                ") timestamp(ts) partition by DAY WAL"
                );
                execute("insert into base_price values('gbpusd', 'v1', 1.5, '2024-09-10T12:01')");
                execute("create materialized view mv as (select ts, version, avg(v) as avg from base_price sample by 1d)");
                drainQueues();

                execute(alter);
                drainQueues();
                execute("refresh materialized view mv full");
                drainQueues();
                assertQuery("select view_status, invalidation_reason from materialized_views")
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("view_status\tinvalidation_reason\nvalid\t\n");
                assertQuery("select version = version() is_version from mv")
                        .expectSize()
                        .noLeakCheck()
                        .returns("is_version\ntrue\n");

                execute("drop materialized view mv");
                execute("drop table base_price");
                drainQueues();
            }

            // CREATE reads a bare name nested in an expression as a column too, so one that names no column fails,
            // and the call needs its parentheses written, which the view stores as written.
            executeWithRewriteTimestamp(
                    "create table base_price (sym varchar, v double, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            final String bareNested = "create materialized view mv_nested as (select sym, length(version) as vlen, ts from base_price)";
            assertExceptionNoLeakCheck(bareNested, bareNested.indexOf("version)"), "Invalid column: version");
            Assert.assertNull(engine.getTableTokenIfExists("mv_nested"));
            execute("create materialized view mv_nested as (select sym, length(version()) as vlen, ts from base_price)");
            drainQueues();
            assertQuery("select view_sql from materialized_views where view_name = 'mv_nested'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_sql\nselect sym, length(version()) as vlen, ts from base_price\n");
            execute("drop materialized view mv_nested");
            execute("drop table base_price");
            drainQueues();
        });
    }

    @Test
    public void testBareFunctionNameInRegularViewStaysFunctionCall() throws Exception {
        // A regular view's own SQL keeps reading a bare function name as a call when a materialized view reads
        // the view, both in its select list and in a sub-query, so the view means the same wherever it is read.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, v double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            execute("create view v_price as select ts, sym, pi, v from base_price");
            execute("create view v_price_sub as select ts, sym, v from base_price where v < (select pi from long_sequence(1))");
            execute("create materialized view mv_pi as (select ts, pi, avg(v) as avg from v_price sample by 1d)");
            execute("create materialized view mv_sub as (select ts, avg(v) as avg from v_price_sub sample by 1d)");
            drainQueues();
            assertQuery("select view_name, view_sql, view_status from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_sql\tview_status
                            mv_pi\tselect ts, pi, avg(v) as avg from v_price sample by 1d\tvalid
                            mv_sub\tselect ts, avg(v) as avg from v_price_sub sample by 1d\tvalid
                            """);
            assertQuery("mv_pi")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("ts\tpi\tavg\n2024-09-10T00:00:00.000000Z\t3.141592653589793\t1.5\n"));
            assertQuery("mv_sub")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("ts\tavg\n2024-09-10T00:00:00.000000Z\t1.5\n"));
        });
    }

    @Test
    public void testBaseTableInvalidateOnAttachPartition() throws Exception {
        // ATTACH PARTITION invalidates no view: it queues the attached partition's range for the view's refresh.
        final String partition = "2024-01-01";
        testBaseTableKeepsViewValidOnOperation(
                () -> {
                    // insert a few rows to have a detachable partition
                    execute(
                            "insert into base_price (sym, price, ts) values('gbpusd', 1.223, '" + partition + "T00:01')," +
                                    "('gbpusd', 1.423, '2024-01-02T00:01');"
                    );
                    execute("alter table base_price detach partition list '" + partition + "';");
                    drainQueues();
                    // rename to .attachable
                    try (Path path = new Path(); Path other = new Path()) {
                        TableToken tableToken = engine.verifyTableName("base_price");
                        path.of(configuration.getDbRoot()).concat(tableToken).concat(partition).put(DETACHED_DIR_MARKER).$();
                        other.of(configuration.getDbRoot()).concat(tableToken).concat(partition).put(configuration.getAttachPartitionSuffix()).$();
                        Assert.assertTrue(Files.rename(path.$(), other.$()) > -1);
                    }
                },
                "alter table base_price attach partition list '" + partition + "';"
        );
    }

    @Test
    public void testBaseTableInvalidateOnChangeColumnType() throws Exception {
        // A base column change invalidates no view when it applies: the view's next refresh that recomputes rows
        // decides, and the view does not read amount.
        testBaseTableKeepsViewValidOnOperation("alter table base_price alter column amount type long;");
    }

    @Test
    public void testBaseTableInvalidateOnDedupEnable() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            currentMicros = MicrosTimestampDriver.floor("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);

            execute("alter table base_price dedup enable upsert keys(ts);");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tvalid\t
                            """);
        });
    }

    @Test
    public void testBaseTableInvalidateOnDetachPartition() throws Exception {
        // DETACH PARTITION invalidates no view: the view keeps its rows there.
        testBaseTableKeepsViewValidOnOperation("alter table base_price detach partition where ts > 0;");
    }

    @Test
    public void testBaseTableInvalidateOnDropColumn() throws Exception {
        // A base column change invalidates no view when it applies: the view's next refresh that recomputes rows
        // decides, and the view does not read amount.
        testBaseTableKeepsViewValidOnOperation("alter table base_price drop column amount;");
    }

    @Test
    public void testBaseTableInvalidateOnDropPartition() throws Exception {
        // DROP PARTITION invalidates no view: the view keeps its rows there.
        testBaseTableKeepsViewValidOnOperation("alter table base_price drop partition where ts > 0;");
    }

    @Test
    public void testBaseTableInvalidateOnDropTable() throws Exception {
        testBaseTableInvalidateOnOperation("drop table base_price;", "base table is dropped or renamed");
    }

    @Test
    public void testBaseTableInvalidateOnRenameColumn() throws Exception {
        // A base column change invalidates no view when it applies: the view's next refresh that recomputes rows
        // decides, and the view does not read amount.
        testBaseTableKeepsViewValidOnOperation("alter table base_price rename column amount to amount2;");
    }

    @Test
    public void testBaseTableInvalidateOnTruncate() throws Exception {
        // TRUNCATE invalidates no view: the view keeps its rows, and its refreshes drop the intervals queued
        // before the truncate.
        testBaseTableKeepsViewValidOnOperation("truncate table base_price;");
    }

    @Test
    public void testBaseTableInvalidateOnUpdate() throws Exception {
        // UPDATE invalidates no view: it queues the range of the partitions it rewrote for the view's refresh.
        testBaseTableKeepsViewValidOnOperation("update base_price set amount = 42;");
    }

    @Test
    public void testBaseTableNameCaseSensitivity() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE 'GLBXMDP3_mbp1_es' ( " +
                            "       ts_event #TIMESTAMP, " +
                            "       action SYMBOL, " +
                            "       price DOUBLE, " +
                            "       size INT, " +
                            "       sequence LONG " +
                            ") TIMESTAMP(ts_event) PARTITION BY HOUR WAL " +
                            "DEDUP UPSERT KEYS(ts_event,sequence);"
            );
            final String viewSql = "SELECT ts_event AS time, " +
                    "  first(price) AS open, " +
                    "  max(price)   AS high, " +
                    "  min(price)   AS low, " +
                    "  last(price)  AS close, " +
                    "  sum(size)    AS volume " +
                    "FROM glbxmdp3_mbp1_es " +
                    "WHERE action = 'T' " +
                    "SAMPLE BY 1s ALIGN TO CALENDAR";
            execute("CREATE MATERIALIZED VIEW 'mv_es_ohlcv_1s' WITH BASE 'glbxmdp3_mbp1_es' as (" + viewSql + ") partition by DAY");

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            execute(
                    "insert into 'GLBXMDP3_mbp1_es' values ('2024-09-10T12:01', 'T', 42, 42, 0)" +
                            ",('2024-09-10T12:02', 'T', 42, 42, 1)" +
                            ",('2024-09-10T12:03', 'T', 42, 42, 2)"
            );

            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            mv_es_ohlcv_1s\timmediate\tglbxmdp3_mbp1_es\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tSELECT ts_event AS time,   first(price) AS open,   max(price)   AS high,   min(price)   AS low,   last(price)  AS close,   sum(size)    AS volume FROM glbxmdp3_mbp1_es WHERE action = 'T' SAMPLE BY 1s ALIGN TO CALENDAR\tvalid\t1\t1
                            """);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                TestUtils.assertEquals(
                        compiler,
                        sqlExecutionContext,
                        viewSql,
                        "mv_es_ohlcv_1s"
                );
            }
        });
    }

    @Test
    public void testBaseTableNoDataRangeReplaceCommit() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:00')"
            );

            currentMicros = MicrosTimestampDriver.floor("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    """));

            final TableToken baseToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseToken);
            try (WalWriter writer = engine.getWalWriter(baseToken)) {
                writer.commitWithParams(
                        timestampType.getDriver().parseFloorLiteral("2024-09-10T00:00:00.000000Z"),
                        timestampType.getDriver().parseFloorLiteral("2024-09-10T13:00"),
                        WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }

            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testBaseTableRename1() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);

            currentMicros = parseFloorPartialTimestamp("2024-10-24T18");
            execute("rename table base_price to base_price2");
            execute("refresh materialized view 'price_1h' full;");
            // FULL on the view the rename invalidated waits until the view's WAL applies the invalidation
            drainQueues();
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T18:00:00.000000Z\t2024-10-24T18:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tinvalid\t[-105]: table does not exist [table=base_price]\t1\t-1
                            """);

            // Create another base table instead of the one that was renamed.
            // This table is non-WAL, so REFRESH ... FULL refuses it at the statement, and the mat view stays invalid.
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY BYPASS WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2024-10-24T19");
            assertExceptionNoLeakCheck(
                    "refresh materialized view 'price_1h' full;",
                    26,
                    "base table is not a WAL table or a materialized view [view=price_1h, baseTable=base_price]"
            );
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T18:00:00.000000Z\t2024-10-24T18:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tinvalid\t[-105]: table does not exist [table=base_price]\t1\t-1
                            """);
        });
    }

    @Test
    public void testBaseTableRename2() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t\t1\t1
                            """);

            execute("rename table base_price to base_price2");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tinvalid\tbase table is dropped or renamed\t1\t-1
                            """);
        });
    }

    @Test
    public void testBaseTableRenameAndThenRenameBack() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute(
                    "insert into base_price " +
                            "select 'gbpusd', 1.320 + x / 1000.0, timestamp_sequence('2024-09-10T12:02', 1000000*60*5) " +
                            "from long_sequence(24 * 20 * 5)"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            currentMicros = parseFloorPartialTimestamp("2024-10-24T19");
            drainQueues();

            execute("rename table base_price to base_price2");
            execute("rename table base_price2 to base_price");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T19:00:00.000000Z\t2024-10-24T19:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tinvalid\ttable rename operation\t1\t3
                            """);
        });
    }

    @Test
    public void testBaseTableSwappedWithRename() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            executeWithRewriteTimestamp(
                    "create table base_price2 (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);

            // Swap the tables with each other.
            currentMicros = parseFloorPartialTimestamp("2024-10-24T18:00:00.000000Z");
            execute("rename table base_price to base_price_tmp");
            execute("rename table base_price2 to base_price");
            execute("rename table base_price_tmp to base_price2");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T18:00:00.000000Z\t2024-10-24T18:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tinvalid\tbase table is dropped or renamed\t1\t1
                            """);
        });
    }

    @Test
    public void testBaseTableTimestampTypeChangeThrowError() throws Exception {
        Assume.assumeTrue(ColumnType.isTimestampMicro(timestampType.getTimestampType()));
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp_ns" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);

            execute("drop table base_price;");
            drainQueues();
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tbase table is dropped or renamed
                            """);

            // recreate the base table with a different timestamp type
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            // REFRESH ... FULL refuses a base of another designated timestamp type at the statement, and the view
            // keeps its rows and its invalidation
            assertExceptionNoLeakCheck(
                    "refresh materialized view price_1h full",
                    26,
                    "base table designated timestamp type does not match the view's [view=price_1h, baseTable=base_price, viewType=TIMESTAMP_NS, baseTableType=TIMESTAMP]"
            );
            drainQueues();
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tbase table is dropped or renamed
                            """);
        });
    }

    @Test
    public void testBaseTableTruncateDoesNotInvalidateFreshMatView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL;"
            );

            final String viewSql = "select sym, last(price) as price, ts from base_price sample by 1h";
            execute("create materialized view price_1h refresh immediate deferred as (" + viewSql + ") partition by DAY");

            execute("truncate table base_price;");
            drainQueues();

            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tvalid
                            """);
        });
    }

    @Test
    public void testBaseTableWalNotPurgedOnFullRefreshOfInvalidView() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 5);
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainWalAndMatViewQueues();

            for (int i = 0; i < 10; i++) {
                execute(
                        "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')"
                );
            }

            // make the view invalid
            execute("rename table base_price to base_price2;");
            drainWalAndMatViewQueues();

            execute("rename table base_price2 to base_price;");
            drainWalQueue();

            final TableToken baseTableToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseTableToken);
            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            """));

            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertTrue(viewState.isInvalid());

            // simulate a running full refresh by locking the state
            Assert.assertTrue(viewState.tryLock());
            try {
                engine.releaseInactiveTableSequencers();
                drainPurgeJob();

                // WAL segments should not be purged
                try (Path path = new Path()) {
                    path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1).concat("1");
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
                }
            } finally {
                viewState.unlock();
            }

            execute("refresh materialized view price_1h full;");
            drainWalAndMatViewQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            """));

            // A full refresh reads base_price but does not write it, so close the writer and flush an
            // adaptive save point over its applied tail before checking that the consumed WAL is reclaimed.
            engine.releaseInactive();
            takeSavePointIfAdaptive(baseTableToken);
            engine.releaseInactiveTableSequencers();
            drainPurgeJob();

            // WAL segments should now be purged
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1).concat("1");
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testBaseTableWalNotPurgedOnInitialRefresh() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 5);
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            for (int i = 0; i < 10; i++) {
                execute(
                        "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')"
                );
            }

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainWalAndMatViewQueues();

            final TableToken baseTableToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseTableToken);
            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);

            // simulate a running first incremental refresh by locking the state
            Assert.assertTrue(viewState.tryLock());
            try {
                engine.releaseInactiveTableSequencers();
                drainPurgeJob();

                // WAL segments should not be purged
                try (Path path = new Path()) {
                    path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1).concat("1");
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
                }
            } finally {
                viewState.unlock();
            }

            execute("refresh materialized view price_1h incremental;");
            drainWalAndMatViewQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            """));

            // A full refresh reads base_price but does not write it, so close the writer and flush an
            // adaptive save point over its applied tail before checking that the consumed WAL is reclaimed.
            engine.releaseInactive();
            takeSavePointIfAdaptive(baseTableToken);
            engine.releaseInactiveTableSequencers();
            drainPurgeJob();

            // WAL segments should now be purged
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1).concat("1");
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testBaseTableWalPurgedDespiteInvalidMatViewState() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();
            final TableToken baseTableToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseTableToken);
            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);

            // A base DROP COLUMN invalidates no view when it applies. The view reads price, so the refresh
            // after the insert fails to compile its SQL and invalidates the view.
            execute("alter table base_price drop column price;");
            execute("insert into base_price (sym, ts) values('gbpusd', '2024-09-15T12:01')");

            drainQueues();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\t[17]: Invalid column: price
                            """);

            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1);
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                // With the frozen test clock, close the writer before the save point so its applied tail is covered.
                engine.releaseInactive();
                takeSavePointIfAdaptive(baseTableToken);
                engine.releaseInactiveTableSequencers();
                drainPurgeJob();

                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testBatchInsert() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 10);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 2);

        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by MONTH WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute("insert into base_price select concat('sym', x), x, timestamp_sequence('2022-02-24', 1000000L*60*60*2) from long_sequence(30);");

            drainQueues();

            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            sym1\t1.0\t2022-02-24T00:00:00.000000Z
                            sym2\t2.0\t2022-02-24T02:00:00.000000Z
                            sym3\t3.0\t2022-02-24T04:00:00.000000Z
                            sym4\t4.0\t2022-02-24T06:00:00.000000Z
                            sym5\t5.0\t2022-02-24T08:00:00.000000Z
                            sym6\t6.0\t2022-02-24T10:00:00.000000Z
                            sym7\t7.0\t2022-02-24T12:00:00.000000Z
                            sym8\t8.0\t2022-02-24T14:00:00.000000Z
                            sym9\t9.0\t2022-02-24T16:00:00.000000Z
                            sym10\t10.0\t2022-02-24T18:00:00.000000Z
                            sym11\t11.0\t2022-02-24T20:00:00.000000Z
                            sym12\t12.0\t2022-02-24T22:00:00.000000Z
                            sym13\t13.0\t2022-02-25T00:00:00.000000Z
                            sym14\t14.0\t2022-02-25T02:00:00.000000Z
                            sym15\t15.0\t2022-02-25T04:00:00.000000Z
                            sym16\t16.0\t2022-02-25T06:00:00.000000Z
                            sym17\t17.0\t2022-02-25T08:00:00.000000Z
                            sym18\t18.0\t2022-02-25T10:00:00.000000Z
                            sym19\t19.0\t2022-02-25T12:00:00.000000Z
                            sym20\t20.0\t2022-02-25T14:00:00.000000Z
                            sym21\t21.0\t2022-02-25T16:00:00.000000Z
                            sym22\t22.0\t2022-02-25T18:00:00.000000Z
                            sym23\t23.0\t2022-02-25T20:00:00.000000Z
                            sym24\t24.0\t2022-02-25T22:00:00.000000Z
                            sym25\t25.0\t2022-02-26T00:00:00.000000Z
                            sym26\t26.0\t2022-02-26T02:00:00.000000Z
                            sym27\t27.0\t2022-02-26T04:00:00.000000Z
                            sym28\t28.0\t2022-02-26T06:00:00.000000Z
                            sym29\t29.0\t2022-02-26T08:00:00.000000Z
                            sym30\t30.0\t2022-02-26T10:00:00.000000Z
                            """));

            // Expect 3 (30 rows / 10 rows per batch) commits, after the view state event that persists the base
            // table id at the view's first refresh.
            assertQuery("select writerTxn, sequencerTxn from wal_tables() where name = 'price_1h'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            writerTxn\tsequencerTxn
                            4\t4
                            """);
        });
    }

    @Test
    public void testCheckMatViewModification() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            // copy
            assertCannotModifyMatView("copy price_1h from 'test-numeric-headers.csv' with header true");
            // the import resolves a single-quoted target to the view too
            assertExceptionNoLeakCheck(
                    "copy 'price_1h' from 'test-numeric-headers.csv' with header true",
                    5,
                    "cannot modify materialized view [view=price_1h]"
            );
            // rename table
            assertCannotModifyMatView("rename table price_1h to price_1h_bak");
            // update
            assertCannotModifyMatView("update price_1h set price = 1.1");
            // insert
            assertCannotModifyMatView("insert into price_1h values('gbpusd', 1.319, '2024-09-10T12:05')");
            // insert as select
            assertCannotModifyMatView("insert into price_1h select sym, last(price) as price, ts from base_price sample by 1h");
            // alter
            assertCannotModifyMatView("alter table price_1h add column x int");
            assertCannotModifyMatView("alter table price_1h rename column sym to sym2");
            assertCannotModifyMatView("alter table price_1h alter column sym type varchar");
            assertCannotModifyMatView("alter table price_1h drop column sym");
            assertCannotModifyMatView("alter table price_1h drop partition where ts > 0");
            assertCannotModifyMatView("alter table price_1h dedup disable");
            assertCannotModifyMatView("alter table price_1h set type bypass wal");
            assertCannotModifyMatView("alter table price_1h set ttl 3 weeks");
            assertCannotModifyMatView("alter table price_1h set param o3MaxLag = 20s");
            assertCannotModifyMatView("alter table price_1h resume wal");
            // reindex
            assertCannotModifyMatView("reindex table price_1h");
            // truncate
            assertCannotModifyMatView("truncate table price_1h");
            // vacuum
            assertCannotModifyMatView("vacuum table price_1h");
        });
    }

    @Test
    public void testCreateAfterNotBetweenQuery() throws Exception {
        // The initial refresh of a new view compiles the view query on a pooled compiler that has
        // analyzed a NOT BETWEEN on the designated timestamp. The refresh must read its refresh
        // range, so the view holds every bucket and its next incremental refresh succeeds.
        assertMemoryLeak(() -> {
            createBasePriceWithRows();
            runNotBetweenQueries();

            createMatView(PRICE_1H_SQL);
            drainQueues();

            assertPrice1hRows("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
            assertPrice1hValid();

            execute("insert into base_price values ('jpyusd', 103.27, '2024-09-10T14:05')");
            drainQueues();

            assertPrice1hRows("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.27\t2024-09-10T14:00:00.000000Z
                    """);
            assertPrice1hValid();
        });
    }

    @Test
    public void testCreateDropCreate() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            TableToken matViewToken1 = engine.verifyTableName("price_1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            """));

            dropMatView();
            drainQueues();

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            TableToken matViewToken2 = engine.verifyTableName("price_1h");
            drainQueues();

            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            """));

            Assert.assertNull(engine.getMatViewStateStore().getViewState(matViewToken1));
            Assert.assertNotNull(engine.getMatViewStateStore().getViewState(matViewToken2));
        });
    }

    @Test
    public void testCreateMatViewLoop() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE 'trades' (" +
                            "symbol SYMBOL CAPACITY 256 CACHE, " +
                            "side SYMBOL CAPACITY 256 CACHE, " +
                            "price DOUBLE, " +
                            "amount DOUBLE, " +
                            "timestamp #TIMESTAMP " +
                            ") timestamp(timestamp) PARTITION BY HOUR WAL;"
            );

            execute("INSERT INTO trades VALUES('BTC-USD', 'BUY', 29432.50, 0.5, '2023-08-15T09:30:45.789Z');");
            execute("INSERT INTO trades VALUES('BTC-USD', 'SELL', 29435.20, 1.2, '2023-08-15T09:31:12.345Z');");

            drainQueues();
            execute("""
                    CREATE MATERIALIZED VIEW a AS (
                      SELECT
                        timestamp,
                        symbol,
                        avg(price) AS avg_price
                      FROM trades
                      SAMPLE BY 1d
                    ) partition by HOUR;""");

            execute("""
                    create MATERIALIZED view b as (
                      SELECT
                        timestamp,
                        symbol,
                        avg(avg_price) AS avg_price
                      FROM a
                      SAMPLE BY 2d
                    ) partition by HOUR;""");

            execute("""
                    create MATERIALIZED view c as (
                      SELECT
                        timestamp,
                        symbol,
                        avg(avg_price) AS avg_price
                      FROM b
                      SAMPLE BY 2d
                    ) partition by HOUR;""");

            drainQueues();
            execute("drop MATERIALIZED VIEW a;");

            drainQueues();

            try {
                execute(
                        """
                                create MATERIALIZED view A as (
                                  SELECT
                                    timestamp,
                                    symbol,
                                    avg(avg_price) AS avg_price
                                  FROM c
                                  SAMPLE BY 2d
                                ) partition by HOUR;"""
                );
                Assert.fail("Expected a dependency loop exception");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "circular dependency detected");
            }
            // mat view table should be dropped
            TableToken token = engine.getTableTokenIfExists("a");
            Assert.assertNull(token);
        });
    }

    @Test
    public void testCreateMatViewNonDeterministicFunctionCompatibility() throws Exception {
        // Verifies that even if someone was able to create a mat view with non-deterministic function
        // on an older version, it'll be marked as invalid on the next refresh.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            try (var ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public boolean allowNonDeterministicFunctions() {
                    return true;
                }
            }) {
                ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, sqlExecutionContext.getRandom(), sqlExecutionContext.getRequestFd(), circuitBreaker);
                execute("create materialized view price_1h as select sym, last(price) as price, ts from base_price where ts in today() sample by 42h", ctx);
            }

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            currentMicros = parseFloorPartialTimestamp("2023-01-01T01:01:01.123456Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2023-01-01T01:01:01.123456Z\t2023-01-01T01:01:01.123456Z\tselect sym, last(price) as price, ts from base_price where ts in today() sample by 42h\tinvalid\t-1\t1
                            """);
        });
    }

    @Test
    public void testCreateMatViewNonDeterministicFunctionPrunedFromSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createNonDeterministicFunctionBase();
            execute("CREATE MATERIALIZED VIEW mv1 AS (SELECT ts, max(x) m FROM (SELECT ts, x, now() n FROM t) SAMPLE BY 1d) PARTITION BY DAY");
            assertQuery("CREATE MATERIALIZED VIEW mv_kept AS (SELECT ts, max(x) m, max(n) n FROM (SELECT ts, x, now() n FROM t) SAMPLE BY 1d) PARTITION BY DAY")
                    .noLeakCheck()
                    .fails(87, "non-deterministic function cannot be used in materialized view: now");
            drainQueues();
            assertNonDeterministicFunctionPrunedRows("mv1");
        });
    }

    @Test
    public void testCreateMatViewNonDeterministicFunctionPrunedFromView() throws Exception {
        assertMemoryLeak(() -> {
            createNonDeterministicFunctionBase();
            execute("CREATE VIEW v AS (SELECT ts, x, now() n FROM t)");
            execute("CREATE MATERIALIZED VIEW mv2 AS (SELECT ts, max(x) m FROM v SAMPLE BY 1d) PARTITION BY DAY");
            assertQuery("CREATE MATERIALIZED VIEW mv_kept AS (SELECT ts, max(x) m, max(n) n FROM v SAMPLE BY 1d) PARTITION BY DAY")
                    .noLeakCheck()
                    .fails(51, "non-deterministic function cannot be used in materialized view: now");
            drainQueues();
            assertNonDeterministicFunctionPrunedRows("mv2");
        });
    }

    @Test
    public void testCreateMatViewNonDeterministicTableFunctionArgument() throws Exception {
        assertMemoryLeak(() -> {
            createNonDeterministicFunctionBase();
            final String viewSql = "SELECT * FROM generate_series(now(), now(), 1)";
            execute("CREATE VIEW gv AS (" + viewSql + ")");
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, max(g.generate_series) observed FROM t CROSS JOIN generate_series(now(), now(), 1) g SAMPLE BY 1h",
                    "now()",
                    "now"
            );
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, max(t.x) m FROM t CROSS JOIN generate_series(now(), now(), 1) g SAMPLE BY 1h",
                    "now()",
                    "now"
            );
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, max(g.generate_series) observed FROM t CROSS JOIN generate_series(now_ns(), now_ns(), 1) g SAMPLE BY 1h",
                    "now_ns()",
                    "now_ns"
            );
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, sum(g.x) s FROM t CROSS JOIN long_sequence(now()::LONG % 2 + 1) g SAMPLE BY 1h",
                    "now()",
                    "now"
            );
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, max(g.generate_series) observed FROM t CROSS JOIN (SELECT generate_series FROM generate_series(now(), now(), 1)) g SAMPLE BY 1h",
                    "now()",
                    "now"
            );
            assertNonDeterministicTableFunctionArgument(
                    "SELECT ts, max(x) m FROM t WHERE x < (SELECT count() FROM generate_series(now(), now(), 1)) SAMPLE BY 1h",
                    "now()",
                    "now"
            );
            assertQuery("CREATE MATERIALIZED VIEW mv AS (SELECT t.ts, max(g.generate_series) observed FROM t CROSS JOIN gv g SAMPLE BY 1h) PARTITION BY DAY")
                    .noLeakCheck()
                    .fails("CREATE MATERIALIZED VIEW mv AS (".length() + viewSql.lastIndexOf("now()"), "non-deterministic function cannot be used in materialized view: now");

            execute("CREATE MATERIALIZED VIEW mv_pruned AS (SELECT t.ts, max(t.x) m FROM t CROSS JOIN (SELECT now() n FROM long_sequence(1)) g SAMPLE BY 1d) PARTITION BY DAY");
            drainQueues();
            assertNonDeterministicFunctionPrunedRows("mv_pruned");
        });
    }

    @Test
    public void testCreateMatViewNonDeterministicTableFunctionArgumentFolded() throws Exception {
        // The source of a table function records the first non-deterministic function binding created for its call, as
        // master's FunctionParser constructed it, one that a fold removes from the argument included: binding builds the
        // last argument first, and rnd_int() in it first of all.
        assertMemoryLeak(() -> {
            createNonDeterministicFunctionBase();
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, max(g.generate_series) observed FROM t CROSS JOIN generate_series(now(), now(), "
                            + "CASE WHEN typeof(rnd_int()) = 'INT' THEN 1 ELSE 2 END) g SAMPLE BY 1h",
                    "rnd_int()",
                    "rnd_int"
            );
            // A binding error yields to the first non-deterministic function binding created, as master's generation
            // created the functions of a statement before it validated what consumes them: long_sequence() takes only a
            // constant, and the first function is one a fold removes, or one in a column a sub-query argument prunes.
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, max(t.x) m FROM t CROSS JOIN long_sequence(rnd_boolean() AND typeof(rnd_int()) = 'INT') g SAMPLE BY 1h",
                    "rnd_int()",
                    "rnd_int"
            );
            assertNonDeterministicTableFunctionArgument(
                    "SELECT t.ts, max(t.x) m FROM t CROSS JOIN long_sequence((SELECT count() FROM (SELECT x, now() n FROM long_sequence(1)))) g SAMPLE BY 1h",
                    "now()",
                    "now"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testDedupKeysNoRowsRangeReplace() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL DEDUP UPSERT KEYS(ts);"
            );
            createMatView("select sym, last(price) as price, ts from base_price where sym <> 'gbpusd' sample by 1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')"
            );
            currentMicros = parseFloorPartialTimestamp("2023-01-01T01:01:01.123456Z");
            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            """));

            // Replace the jpyusd symbol value with gbpusd, so that we get a no data range replace commit.
            execute("insert into base_price values('gbpusd', 103.21, '2024-09-10T12:02')");
            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2023-01-01T01:01:01.123456Z\t2023-01-01T01:01:01.123456Z\tselect sym, last(price) as price, ts from base_price where sym <> 'gbpusd' sample by 1h\tvalid\t\t2\t2
                            """);
        });
    }

    @Test
    public void testDisableParallelSqlExecution() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "false");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String viewSql = "select sym, last(price) as price, ts from base_price sample by 1h";
            createMatView(viewSql);

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            drainQueues();

            assertViewMatchesSqlOverBaseTable(viewSql);
        });
    }

    @Test
    public void testDropAll() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            TableToken matViewToken = engine.verifyTableName("price_1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    """));

            // mat view should be deleted
            execute("drop all;");

            drainQueues();

            assertQuery("select count() from materialized_views();")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
            assertQuery("select count() from tables();")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);

            Assert.assertNull(engine.getMatViewStateStore().getViewState(matViewToken));
        });
    }

    @Test
    public void testEnableDedupWithFewerKeysDoesNotInvalidateMatViews() throws Exception {
        testEnableDedupWithSubsetKeys("alter table base_price dedup enable upsert keys(ts);");
    }

    @Test
    public void testEnableDedupWithMoreKeysInvalidatesMatViews() throws Exception {
        testEnableDedupWithSubsetKeys("alter table base_price dedup enable upsert keys(ts, amount);");
    }

    @Test
    public void testEnableDedupWithSameKeysDoesNotInvalidateMatViews() throws Exception {
        testEnableDedupWithSubsetKeys("alter table base_price dedup enable upsert keys(ts, sym);");
    }

    @Test
    public void testEstimateBucketsForRows() {
        final long targetRows = 1_000_000L;

        // Basic case: 1 billion rows, hourly bucket, daily partitions, 30 partitions
        // totalBuckets = (24hours / 1hour) * 30 = 720
        // rowsPerBucket = 1B / 720 ≈ 1,388,888
        // bucketsForRows = 1000000 / 1,388,888 ≈ 0.72 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 30, 1, 2);

        // Small table: 1000 rows
        // totalBuckets = 720
        // rowsPerBucket = 1000 / 720 ≈ 1.39
        // bucketsForRows = 1000000 / 1.39 ≈ 719400
        testEstimateBucketsForRows(1_000L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 30, 500_000, 1000_000);

        // Large table: 5 billion rows
        // totalBuckets = 720
        // rowsPerBucket = 5B / 720 ≈ 6,944,444
        // bucketsForRows = 1000000 / 6,944,444 ≈ 0.144 -> 1 (minimum)
        testEstimateBucketsForRows(5_000_000_000L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 30, 1, 2);

        // Daily bucket
        // totalBuckets = (24hours / 24hours) * 30 = 30
        // rowsPerBucket = 1B / 30 ≈ 33,333,333
        // bucketsForRows = 1000000 / 33,333,333 ≈ 0.03 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Micros.DAY_MICROS, Micros.DAY_MICROS, 30, 1, 2);

        // Weekly bucket
        // totalBuckets = (24hours / 168hours) * 30 ≈ 4.3
        // rowsPerBucket = 1B / 4.3 ≈ 233,333,333
        // bucketsForRows = 1000000 / 233,333,333 ≈ 0.004 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Micros.WEEK_MICROS, Micros.DAY_MICROS, 30, 1, 2);

        // Monthly bucket (30 days)
        // totalBuckets = (24hours / 720hours) * 30 = 1
        // rowsPerBucket = 1B / 1 = 1B
        // bucketsForRows = 1000000 / 1B ≈ 0.001 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Micros.MONTH_MICROS_APPROX, Micros.DAY_MICROS, 30, 1, 2);

        // Edge case: Weekly partitions with hourly bucket
        // totalBuckets = (168hours / 1hour) * 4 = 672
        // rowsPerBucket = 1B / 672 ≈ 1,488,095
        // bucketsForRows = 1000000 / 1,488,095 ≈ 0.67 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Micros.HOUR_MICROS, Micros.WEEK_MICROS, 4, 1, 2);

        // Edge case: Single partition (monthly)
        // totalBuckets = (720hours / 1hour) * 1 = 720
        // rowsPerBucket = 1B / 720 ≈ 1,388,888
        // bucketsForRows = 1000000 / 1,388,888 ≈ 0.72 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Micros.HOUR_MICROS, Micros.MONTH_MICROS_APPROX, 1, 1, 2);

        // Edge case: Many partitions (1000)
        // totalBuckets = 24 * 1000 = 24000
        // rowsPerBucket = 1B / 24000 ≈ 41,666
        // bucketsForRows = 1000000 / 41,666 ≈ 24
        testEstimateBucketsForRows(1_000_000_000L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 1000, 20, 30);

        // Edge case: Zero partition count. An empty table leaves the step to the caller's maximum refresh step.
        long result = MatViewRefreshJob.estimateBucketsForRows(targetRows, 1_000_000_000L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 0);
        Assert.assertEquals("expected Long.MAX_VALUE for zero partitions", Long.MAX_VALUE, result);

        // Edge case: Zero table rows
        result = MatViewRefreshJob.estimateBucketsForRows(targetRows, 0L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 30);
        Assert.assertEquals("expected Long.MAX_VALUE for zero tableRows", Long.MAX_VALUE, result);

        // Overflow prevention test: Very large rows
        // totalBuckets = 24
        // rowsPerBucket = (Long.MAX_VALUE / 2) / 24 ≈ very large
        // bucketsForRows = 1000000 / very large -> 1 (minimum)
        testEstimateBucketsForRows(Long.MAX_VALUE / 2, Micros.HOUR_MICROS, Micros.DAY_MICROS, 1, 1, 2);

        // Test with nanoseconds (1000x microseconds)
        // totalBuckets = 24 * 30 = 720
        // rowsPerBucket = 1B / 720 ≈ 1,388,888
        // bucketsForRows = 1000000 / 1,388,888 ≈ 0.72 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Nanos.HOUR_NANOS, Nanos.DAY_NANOS, 30, 1, 2);

        // Very small bucket compared to partition (millisecond bucket)
        // totalBuckets = (24 * 60 * 60 * 1000) * 30 = 2,592,000,000
        // rowsPerBucket = 1B / 2,592,000,000 ≈ 0.386
        // bucketsForRows = 1000000 / 0.386 ≈ 2,590,670
        testEstimateBucketsForRows(1_000_000_000L, Micros.MILLI_MICROS, Micros.DAY_MICROS, 30, 2_000_000, 3_000_000);

        // Bucket larger than partition duration
        // totalBuckets = (24hours / 168hours) * 1 ≈ 0.14
        // rowsPerBucket = 1B / 0.14 ≈ 7B
        // bucketsForRows = 1000000 / 7B ≈ 0.00014 -> 1 (minimum)
        testEstimateBucketsForRows(1_000_000_000L, Micros.WEEK_MICROS, Micros.DAY_MICROS, 1, 1, 2);

        // Sparse data case: 100 rows, hourly bucket, daily partitions, 10 partitions
        // totalBuckets = 24 * 10 = 240
        // rowsPerBucket = 100 / 240 ≈ 0.417 (this is the key case where rowsPerBucket < 1)
        // bucketsForRows = 1000000 / 0.417 ≈ 2400000
        testEstimateBucketsForRows(100L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 10, 2_000_000, 3_000_000);

        // Very sparse data: 10 rows spread across many buckets
        // totalBuckets = 24 * 30 = 720
        // rowsPerBucket = 10 / 720 ≈ 0.014
        // bucketsForRows = 1000000 / 0.014 ≈ 72000000
        testEstimateBucketsForRows(10L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 30, 70_000_000, 80_000_000);

        // Medium density: 1 million rows
        // totalBuckets = 720
        // rowsPerBucket = 1M / 720 ≈ 1389
        // bucketsForRows = 1000000 / 1389 ≈ 720
        testEstimateBucketsForRows(1_000_000L, Micros.HOUR_MICROS, Micros.DAY_MICROS, 30, 700, 800);

        // Medium density: 100 million rows
        // totalBuckets = (3,600,000,000 / 1) * 30000 = 108,000,000,000,000
        // rowsPerBucket = 100M / 108T ≈ 0.00000093
        // bucketsForRows = 1000000 / 0.00000093 ≈ 1,080,000,000,000
        testEstimateBucketsForRows(100_000_000L, 1, Micros.HOUR_MICROS, 30000, 1070000000000L, 1100000000000L);
    }

    @Test
    public void testFloorExclusiveHighMicros() throws Exception {
        assertMemoryLeak(() -> assertFloorExclusiveHigh(false));
    }

    @Test
    public void testFloorExclusiveHighNanos() throws Exception {
        assertMemoryLeak(() -> assertFloorExclusiveHigh(true));
    }

    @Test
    public void testFloorUnshiftedControlMicros() throws Exception {
        assertMemoryLeak(() -> assertFloorUnshiftedControl(false));
    }

    @Test
    public void testFloorUnshiftedControlNanos() throws Exception {
        assertMemoryLeak(() -> assertFloorUnshiftedControl(true));
    }

    @Test
    public void testFullRefresh() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP, extra_col long" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            drainQueues();

            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);

            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """;
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("alter table base_price drop column extra_col");
            drainQueues();

            // The view does not read extra_col, so the DROP leaves it valid, and the refresh that the DROP's own
            // commit triggers moves its refresh position past the DROP.
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t2\t2
                            """);

            execute("refresh materialized view price_1h full");
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t2\t2
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testFullRefreshAfterBaseColumnAddAndNotBetweenQuery() throws Exception {
        // ADD COLUMN on the base table makes the cached refresh query stale, so the FULL refresh
        // compiles the view query again, on a pooled compiler that has analyzed a NOT BETWEEN on
        // the designated timestamp. The refresh must still read its refresh range.
        assertMemoryLeak(() -> {
            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """;
            createBasePriceWithRows();
            createMatView(PRICE_1H_SQL);
            drainQueues();
            assertPrice1hRows(expected);

            execute("alter table base_price add column extra int");
            drainQueues();
            runNotBetweenQueries();

            execute("refresh materialized view price_1h full");
            drainQueues();

            assertPrice1hRows(expected);
            assertPrice1hValid();
        });
    }

    @Test
    public void testFullRefreshAfterBaseColumnTypeChange() throws Exception {
        assertFullRefreshAfterBaseColumnTypeChange("VARCHAR", "'2024-09-10T12:25:06.654321Z'", false);
    }

    @Test
    public void testFullRefreshAfterBaseColumnTypeChangeRehydrated() throws Exception {
        assertFullRefreshAfterBaseColumnTypeChange("VARCHAR", "'2024-09-10T12:25:06.654321Z'", true);
    }

    @Test
    public void testFullRefreshAfterBaseColumnTypeChangeToDouble() throws Exception {
        assertFullRefreshAfterBaseColumnTypeChange("DOUBLE", "1725971106654321.0", false);
    }

    @Test
    public void testFullRefreshAfterBaseColumnTypeChangeToDoubleRehydrated() throws Exception {
        assertFullRefreshAfterBaseColumnTypeChange("DOUBLE", "1725971106654321.0", true);
    }

    @Test
    public void testFullRefreshAfterBaseColumnTypeChangeToSymbol() throws Exception {
        assertFullRefreshAfterBaseColumnTypeChange("SYMBOL", "'2024-09-10T12:25:06.654321Z'", false);
    }

    @Test
    public void testFullRefreshAfterBaseColumnTypeChangeToSymbolRehydrated() throws Exception {
        assertFullRefreshAfterBaseColumnTypeChange("SYMBOL", "'2024-09-10T12:25:06.654321Z'", true);
    }

    @Test
    public void testFullRefreshAfterBooleanBaseColumnTypeChangeToByte() throws Exception {
        assertMemoryLeak(() -> {
            // The record copiers store a BYTE into a BOOLEAN column as the raw byte, so any value
            // other than 0 or 1 would read back as false. Refresh must keep rejecting the pair.
            execute("CREATE TABLE base_price (sym VARCHAR, at BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createMatView("SELECT sym, last(at) AS at, ts FROM base_price SAMPLE BY 1h");
            execute("INSERT INTO base_price VALUES ('gbpusd', true, '2024-09-10T12:01')");
            drainQueues();
            execute("ALTER TABLE base_price ALTER COLUMN at TYPE BYTE");
            drainQueues();
            execute("INSERT INTO base_price VALUES ('gbpusd', 5, '2024-09-10T13:01')");
            drainQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainQueues();
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("""
                            view_status\tinvalidation_reason
                            invalid\t[-1]: inconvertible types: BYTE -> BOOLEAN [from=at, to=at]
                            """);
        });
    }

    @Test
    public void testFullRefreshAfterCharBaseColumnTypeChangeToLong() throws Exception {
        assertMemoryLeak(() -> {
            // CHAR -> VARCHAR -> LONG leaves the view column CHAR while the query returns CHAR, then VARCHAR, then LONG.
            // Refresh copies the CHAR and VARCHAR results into the CHAR column. ColumnType.isConvertibleFrom()
            // admits LONG -> CHAR, but the record copiers write nothing for it, so refresh must reject it.
            execute("CREATE TABLE base_price (sym VARCHAR, c CHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createMatView("SELECT sym, last(c) AS c, ts FROM base_price SAMPLE BY 1h");
            execute("INSERT INTO base_price VALUES ('gbpusd', '7', '2024-09-10T12:01')");
            drainQueues();
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("""
                            view_status\tinvalidation_reason
                            valid\t
                            """);
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns("""
                    sym\tc\tts
                    gbpusd\t7\t2024-09-10T12:00:00.000000Z
                    """);
            execute("ALTER TABLE base_price ALTER COLUMN c TYPE VARCHAR");
            drainQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainQueues();
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("""
                            view_status\tinvalidation_reason
                            valid\t
                            """);
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns("""
                    sym\tc\tts
                    gbpusd\t7\t2024-09-10T12:00:00.000000Z
                    """);
            execute("ALTER TABLE base_price ALTER COLUMN c TYPE LONG");
            drainQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainQueues();
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("""
                            view_status\tinvalidation_reason
                            invalid\t[-1]: inconvertible types: LONG -> CHAR [from=c, to=c]
                            """);
        });
    }

    @Test
    public void testFullRefreshAfterDateBaseColumnTypeChangeToDouble() throws Exception {
        assertMemoryLeak(() -> assertFullRefreshAfterTemporalBaseColumnTypeChangeToDouble("DATE", "2024-09-10T12:01:02.123Z"));
    }

    @Test
    public void testFullRefreshAfterIncompatibleBaseColumnTypeChange() throws Exception {
        assertFullRefreshAfterIncompatibleBaseColumnTypeChange(false);
    }

    @Test
    public void testFullRefreshAfterIncompatibleBaseColumnTypeChangeRehydrated() throws Exception {
        assertFullRefreshAfterIncompatibleBaseColumnTypeChange(true);
    }

    @Test
    public void testFullRefreshAfterLongBaseColumnTypeChangeToSymbol() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertFalse(RecordToRowCopierUtils.isCopierConvertible(ColumnType.SYMBOL, ColumnType.LONG));
            execute("CREATE TABLE base_price (sym VARCHAR, at LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createMatView("SELECT sym, last(at) AS at, ts FROM base_price SAMPLE BY 1h");
            execute("INSERT INTO base_price VALUES ('gbpusd', 42, '2024-09-10T12:01')");
            drainQueues();
            execute("ALTER TABLE base_price ALTER COLUMN at TYPE SYMBOL");
            drainQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainQueues();
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("""
                            view_status\tinvalidation_reason
                            invalid\t[-1]: inconvertible types: SYMBOL -> LONG [from=at, to=at]
                            """);
        });
    }

    @Test
    public void testFullRefreshAfterNotBetweenQuery() throws Exception {
        // FULL refresh recompiles the view query on a pooled compiler. The NOT BETWEEN queries
        // leave every pooled compiler's where-clause model with a negated BETWEEN polarity, and
        // the refresh must still read its refresh range rather than everything outside it.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    """
                            insert into base_price values
                            ('gbpusd', 1.320, '2024-09-10T12:01'),
                            ('gbpusd', 1.323, '2024-09-10T12:02'),
                            ('jpyusd', 103.21, '2024-09-10T12:02'),
                            ('gbpusd', 1.321, '2024-09-10T13:02')"""
            );
            drainQueues();

            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """;
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            // Enough runs for the compiler pool to hand the query to each of its compilers.
            for (int i = 0; i < 30; i++) {
                assertQuery("select count() from base_price where ts not between '2024-09-10T12:00' and '2024-09-10T12:59'")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
            }

            execute("refresh materialized view price_1h full");
            drainQueues();

            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("insert into base_price values ('jpyusd', 103.27, '2024-09-10T14:05')");
            drainQueues();

            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            jpyusd\t103.27\t2024-09-10T14:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testFullRefreshAfterTimestampNsBaseColumnTypeChangeToDouble() throws Exception {
        assertMemoryLeak(() -> {
            // The nanosecond values are multiples of 256, so the DOUBLE column holds them exactly.
            assertFullRefreshAfterTemporalBaseColumnTypeChangeToDouble("TIMESTAMP_NS", "2024-09-10T12:01:02.123456768Z");

            // Incremental refresh converts a newly inserted DOUBLE as well.
            execute("INSERT INTO base_price VALUES ('gbpusd', 1725971106654321152.0, '2024-09-10T12:30')");
            drainQueues();
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("""
                            view_status\tinvalidation_reason
                            valid\t
                            """);
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns("""
                    sym\tat\tts
                    gbpusd\t2024-09-10T12:25:06.654321152Z\t2024-09-10T12:00:00.000000Z
                    null\t\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testFullRefreshDoesNotTruncateWhenViewSqlDoesNotCompile() throws Exception {
        // Regression: REFRESH ... FULL used to truncate the view before it recompiled the stored SQL,
        // so a definition that no longer compiles (here: it selects a base column that has been
        // dropped; in the field, an upgrade that tightened a planner gate) destroyed rows that were
        // readable a moment earlier and could not be rebuilt on that binary. The recompile must
        // succeed before anything is destroyed.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """;
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("alter table base_price drop column sym;");
            drainQueues();

            // This is the state an operator sees before reaching for a full refresh: the view is
            // invalid, but its rows are still there and still readable.
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("refresh materialized view price_1h full;");
            drainQueues();

            // The rows must survive the failed refresh.
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            // ... and the failure must be reported, naming the recompile error.
            assertQuery("select view_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1h\tinvalid\t[7]: Invalid column: sym
                            """);
        });
    }

    @Test
    public void testFullRefreshDroppedBaseColumn() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP, extra_col long" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            drainQueues();

            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);

            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """;
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("alter table base_price drop column sym;");
            drainQueues();

            // The DROP invalidates no view when it applies, and the refresh that its own commit triggers has
            // no rows to recompute, so it moves the refresh position past the DROP without compiling the SQL.
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t2\t2
                            """);

            execute("refresh materialized view price_1h full;");
            drainQueues();

            // The full refresh cannot recompile the stored SQL, so it fails before the truncate: the view
            // goes invalid with the compile error, still holding the rows it was refreshed with, and still
            // claiming the base txn its last refresh moved it to (not -1, which would deny it ever refreshed).
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tinvalid\t2\t2
                            """);
            assertQuery("select invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            invalidation_reason
                            [7]: Invalid column: sym
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testFullRefreshFail1() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price where npe() sample by 1h");

            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01');");
            currentMicros = parseFloorPartialTimestamp("2001-01-01T01:01:01.000000Z");
            drainQueues();

            // The view is expected to be invalid due to npe() in where clause.
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2001-01-01T01:01:01.000000Z\t2001-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price where npe() sample by 1h\tinvalid\t-1\t1
                            """);

            execute("refresh materialized view price_1h full");
            drainQueues();

            // The view is expected to be still invalid.
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2001-01-01T01:01:01.000000Z\t2001-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price where npe() sample by 1h\tinvalid\t-1\t1
                            """);
        });
    }

    @Test
    public void testFullRefreshFail2() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01');");
            currentMicros = parseFloorPartialTimestamp("2001-01-01T01:01:01.000000Z");
            drainQueues();

            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2001-01-01T01:01:01.000000Z\t2001-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);

            execute("alter table base_price drop column price");
            drainQueues();

            // The DROP invalidates no view when it applies, and the refresh that its own commit triggers has
            // no rows to recompute, so it moves the refresh position past the DROP without compiling the SQL.
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2001-01-01T01:01:01.000000Z\t2001-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t2\t2
                            """);

            execute("refresh materialized view price_1h full");
            drainQueues();

            // The view is expected to go invalid with the compile error, and to still hold the row it was
            // refreshed with: the stored SQL no longer compiles, so nothing may be destroyed.
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2001-01-01T01:01:01.000000Z\t2001-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tinvalid\t2\t2
                            """);
            assertQuery("select invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            invalidation_reason
                            [17]: Invalid column: price
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testFullRefreshFailedCompileReportsASaneRefreshDuration() throws Exception {
        // The pre-flight failure returns before insertAsSelect, which is what stamps the start
        // timestamp; refreshFailState still stamps a fresh finish timestamp. Left alone, the pair
        // straddles the successful refresh that preceded it and materialized_views reports the whole
        // gap -- here thirteen months -- as this refresh's duration. Assert the duration, not that the
        // fields are populated: they are populated either way.
        final String durationSql = "select view_name, view_status, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                "last_refresh_finish_timestamp - last_refresh_start_timestamp as refresh_duration_us " +
                "from materialized_views";
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01');");
            currentMicros = parseFloorPartialTimestamp("2001-01-01T01:01:01.000000Z");
            drainQueues();

            assertQuery(durationSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_duration_us
                            price_1h\tvalid\t2001-01-01T01:01:01.000000Z\t2001-01-01T01:01:01.000000Z\t0
                            """);

            execute("alter table base_price drop column price");
            drainQueues();

            // Time passes -- the view sits broken for over a year before anyone reaches for a full
            // refresh. The clock must move, or the bug is invisible: the changed tests pin currentMicros
            // to one value across both the success and the failure.
            currentMicros = parseFloorPartialTimestamp("2002-02-02T02:02:02.000000Z");
            execute("refresh materialized view price_1h full");
            drainQueues();

            // The failed attempt happened at 2002-02-02 and took no time at all.
            assertQuery(durationSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_duration_us
                            price_1h\tinvalid\t2002-02-02T02:02:02.000000Z\t2002-02-02T02:02:02.000000Z\t0
                            """);
        });
    }

    @Test
    public void testFullRefreshOfDroppedView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            drainQueues();

            assertQuery("select count() from materialized_views")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            1
                            """);

            execute("refresh materialized view price_1h full");
            execute("drop materialized view price_1h");

            drainQueues();

            assertQuery("select count() from materialized_views")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testFullRefreshOfEmptyBaseTable() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute("refresh materialized view price_1h full");
            currentMicros = parseFloorPartialTimestamp("2024-12-31T01:00:00.000000Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-12-31T01:00:00.000000Z\t2024-12-31T01:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t0\t0
                            """);
        });
    }

    @Test
    public void testFullRefreshRequestForMissingStateIsLoggedAtInfo() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(capture, () -> {
            final TableToken missingViewToken = new TableToken(
                    "missing_view",
                    "missing_view~1",
                    null,
                    1,
                    TableToken.Type.MAT_VIEW,
                    true,
                    false,
                    false,
                    false
            );

            capture.start();
            engine.getMatViewStateStore().enqueueFullRefresh(missingViewToken);
            capture.drain();
            capture.assertLoggedRE(" I .*MatViewStateStoreImpl materialized view state not found, request dropped "
                    + "\\[view=missing_view~1, op=full_refresh\\]");
        });
    }

    @Test
    public void testFullRefreshSurvivesBaseDdlBeforeThePreFlightCompile() throws Exception {
        // A base DDL landing between the full refresh fixing its base-table reader snapshot and the
        // pre-flight compile. The question this pins is whether the pre-flight's SqlException-only
        // catch can be bypassed by a TableReferenceOutOfDateException, which would route past
        // compileViewQueryForFullRefresh to the outer catch and invalidate the view.
        //
        // It cannot, and the reason is structural rather than lucky: SqlOptimiser enumerates a
        // table's columns from executionContext.getReader(token) and stamps that reader's metadata
        // version onto the model (SqlOptimiser.enumerateColumns), and
        // MatViewRefreshSqlExecutionContext.getReader returns the FIXED base reader. Code generation
        // then re-checks that same version against that same reader, so the versions always agree.
        // The refresh therefore runs entirely against the snapshot it fixed, and the DDL is a no-op
        // for it.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01');");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                // Fires after the base reader snapshot is fixed and before the pre-flight compile.
                // ADD COLUMN, not DROP: it bumps the base metadata version without breaking the view
                // SQL, which is the shape that would surface a version mismatch if one existed.
                job.setOnBaseReaderSnapshotForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            execute("alter table base_price add column extra int");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        drainWalQueue();
                    }
                });
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(job);
                drainWalQueue();
            }
            Assert.assertTrue("the base DDL must land before the pre-flight compile", fired.get());

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1h\tvalid\t
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testFullRefreshSurvivesBreakingBaseDdlAfterTheTruncate() throws Exception {
        // The narrow window the pre-flight leaves open: it compiles, the truncate publishes, and only
        // then does a breaking base DDL land, so insertAsSelect's own recompile is the one that runs
        // against the changed base table. If that recompile could fail, the rows would already be
        // gone -- the very failure the pre-flight exists to prevent.
        //
        // It cannot fail, for the same reason as the sibling test above: both compiles enumerate the
        // base table's columns from the one fixed, detached reader, so neither sees the dropped
        // column. The rebuild completes from the snapshot and the rows survive. The DDL invalidates
        // no view when it applies, so the rebuilt view stays valid; the next refresh that recomputes
        // rows, after a base insert, recompiles the SQL against the changed base and invalidates the
        // view with the compile error, keeping its rows -- the view is stale, not empty.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01');");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                // Drop the plan the last successful refresh parked. Without this the rebuild reuses it
                // and never reaches the compile at all, so the test would pass vacuously. A cold plan
                // cache is the ordinary state after a restart, or after any refresh that consumed the
                // parked plan and failed. The seam runs on the refresh thread under the view latch,
                // which is what acquireRecordFactory asserts.
                job.setOnBaseReaderSnapshotForTesting(() -> Misc.free(viewState.acquireRecordFactory()));
                // Fires after fencedTruncateSoft, before findRefreshIntervals and insertAsSelect.
                job.setOnHoldingLockForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            execute("alter table base_price drop column price");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        drainWalQueue();
                    }
                });
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(job);
                drainWalQueue();
            }
            Assert.assertTrue("the breaking base DDL must land after the truncate", fired.get());

            // The rows the truncate destroyed were rebuilt from the fixed snapshot ...
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                            """));
            // ... and the concurrent DDL leaves the rebuilt view valid ...
            assertQuery("select view_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1h\tvalid\t
                            """);

            // ... until a base insert makes the next refresh compile the SQL against the changed base.
            execute("insert into base_price(sym, ts) values('gbpusd', '2024-09-10T12:05');");
            drainQueues();
            assertQuery("select view_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1h\tinvalid\t[17]: Invalid column: price
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testFullRefreshStillReplacesViewContents() throws Exception {
        // The other side of the truncate ordering: the fix for the destroy-before-recompile bug must
        // not become "never truncate". A healthy full refresh still replaces the whole view, so a
        // bucket whose base partition is gone must disappear from it.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.321, '2024-09-11T12:01')"
            );
            drainQueues();

            final String bothDays = """
                    sym\tprice\tts
                    gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-11T12:00:00.000000Z
                    """;
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(bothDays));

            // Dropping a base partition leaves the view valid, with the bucket the base no longer holds.
            execute("alter table base_price drop partition list '2024-09-10';");
            drainQueues();

            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tvalid
                            """);
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(bothDays));

            execute("refresh materialized view price_1h full;");
            drainQueues();

            // The stored SQL still compiles, so the full refresh truncates and rebuilds: the view
            // is valid again and the stale bucket is gone.
            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tvalid
                            """);
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.321\t2024-09-11T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testGroupByTimestampFloorRefresh() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE base (ts #TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00', 'a', 1),
                        ('2024-01-01T01:10:00', 'b', 2),
                        ('2024-01-01T03:10:00', 'a', 3),
                        ('2024-01-02T05:10:00', 'b', 4)
                    """);
            drainQueues();
            final String[] queries = {
                    "SELECT timestamp_floor('2h', ts) bucket, sym, count() c FROM base GROUP BY bucket, sym",
                    "SELECT timestamp_floor('2h', ts) bucket, sym, count() c FROM base GROUP BY 1, 2",
                    "SELECT timestamp_floor('2h', ts) bucket, sym, count() c FROM base GROUP BY timestamp_floor('2h', ts), sym",
                    "SELECT timestamp_floor('2h', ts) bucket, sym, count() c FROM base GROUP BY bucket, sym ORDER BY bucket",
                    "SELECT timestamp_floor('2h', ts) bucket, sym, count() c FROM base",
                    "SELECT timestamp_floor('2h', ts) bucket, sym, count() c FROM base ORDER BY bucket",
                    "SELECT bucket, sym, c FROM (SELECT timestamp_floor('2h', ts) bucket, sym, count() c FROM base GROUP BY bucket, sym)"
            };
            final int viewCount = 2 * queries.length;
            for (int i = 0; i < queries.length; i++) {
                execute("CREATE MATERIALIZED VIEW mv" + (2 * i) + " AS (" + queries[i] + ") PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW mv" + (2 * i + 1) + " AS (" + queries[i] + ") TIMESTAMP(bucket) PARTITION BY DAY");
            }
            drainQueues();
            assertGroupByTimestampFloorViews(viewCount, """
                    bucket\tsym\tc
                    2024-01-01T00:00:00.000000Z\ta\t1
                    2024-01-01T00:00:00.000000Z\tb\t1
                    2024-01-01T02:00:00.000000Z\ta\t1
                    2024-01-02T04:00:00.000000Z\tb\t1
                    """);

            execute("INSERT INTO base VALUES ('2024-01-01T00:20:00', 'a', 5), ('2024-01-03T01:00:00', 'a', 6)");
            drainQueues();
            final String refreshed = """
                    bucket\tsym\tc
                    2024-01-01T00:00:00.000000Z\ta\t2
                    2024-01-01T00:00:00.000000Z\tb\t1
                    2024-01-01T02:00:00.000000Z\ta\t1
                    2024-01-02T04:00:00.000000Z\tb\t1
                    2024-01-03T00:00:00.000000Z\ta\t1
                    """;
            assertGroupByTimestampFloorViews(viewCount, refreshed);

            for (int i = 0; i < viewCount; i++) {
                execute("REFRESH MATERIALIZED VIEW mv" + i + " FULL");
            }
            drainQueues();
            assertGroupByTimestampFloorViews(viewCount, refreshed);
        });
    }

    @Test
    public void testHavingRefresh() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE base (ts #TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00', 'a', 1),
                        ('2024-01-01T01:10:00', 'b', 6),
                        ('2024-01-01T03:10:00', 'a', 3),
                        ('2024-01-02T05:10:00', 'b', 4),
                        ('2024-01-02T06:10:00', 'a', 2)
                    """);
            drainQueues();
            execute("CREATE MATERIALIZED VIEW mv0 AS (SELECT ts, sym, count() c, max(v) m FROM base SAMPLE BY 1d HAVING max(v) < 5) PARTITION BY DAY");
            execute("""
                    CREATE MATERIALIZED VIEW mv1 AS (
                        SELECT timestamp_floor('1d', ts) ts, sym, count() c, max(v) m FROM base GROUP BY 1, 2 HAVING max(v) < 5 ORDER BY ts
                    ) PARTITION BY DAY
                    """);
            execute("CREATE MATERIALIZED VIEW mv2 AS (SELECT ts, sum(c) total FROM mv0 SAMPLE BY 1M HAVING sum(c) > 3) PARTITION BY MONTH");
            execute("CREATE MATERIALIZED VIEW mv3 REFRESH MANUAL AS (SELECT ts, sym, count() c, max(v) m FROM base SAMPLE BY 1d HAVING max(v) < 5) PARTITION BY DAY");
            execute("REFRESH MATERIALIZED VIEW mv3 FULL");
            execute("""
                    CREATE MATERIALIZED VIEW mv4 AS (
                        SELECT timestamp_floor('1d', ts) ts, sym, count() c, max(v) m FROM base GROUP BY timestamp_floor('1d', ts), sym HAVING max(v) < 5
                    ) PARTITION BY DAY
                    """);
            // mv2 refreshes once the WAL of mv0, its base, applies
            drainQueues();
            drainQueues();
            assertValidViews();
            final String created = """
                    ts\tsym\tc\tm
                    2024-01-01T00:00:00.000000Z\ta\t2\t3.0
                    2024-01-02T00:00:00.000000Z\ta\t1\t2.0
                    2024-01-02T00:00:00.000000Z\tb\t1\t4.0
                    """;
            assertHavingViews(created, """
                    ts\ttotal
                    2024-01-01T00:00:00.000000Z\t4
                    """);
            assertHavingView("mv3", created);

            // a bucket that stops meeting the HAVING clause leaves the views
            execute("INSERT INTO base VALUES ('2024-01-01T05:00:00', 'a', 7), ('2024-01-03T01:00:00', 'b', 1)");
            drainQueues();
            drainQueues();
            final String refreshed = """
                    ts\tsym\tc\tm
                    2024-01-02T00:00:00.000000Z\ta\t1\t2.0
                    2024-01-02T00:00:00.000000Z\tb\t1\t4.0
                    2024-01-03T00:00:00.000000Z\tb\t1\t1.0
                    """;
            assertValidViews();
            assertHavingViews(refreshed, "ts\ttotal\n");

            // a manual view keeps its rows until each refresh, of a range of the buckets and then of all
            assertHavingView("mv3", created);
            execute("REFRESH MATERIALIZED VIEW mv3 RANGE FROM '2024-01-01' TO '2024-01-01T23:59:59'");
            drainQueues();
            assertHavingView("mv3", """
                    ts\tsym\tc\tm
                    2024-01-02T00:00:00.000000Z\ta\t1\t2.0
                    2024-01-02T00:00:00.000000Z\tb\t1\t4.0
                    """);
            execute("REFRESH MATERIALIZED VIEW mv3 FULL");
            drainQueues();
            assertHavingView("mv3", refreshed);

            assertQuery("SHOW CREATE MATERIALIZED VIEW mv0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE MATERIALIZED VIEW 'mv0' WITH BASE 'base' REFRESH IMMEDIATE AS (
                            SELECT ts, sym, count() c, max(v) m FROM base SAMPLE BY 1d HAVING max(v) < 5
                            ) PARTITION BY DAY;
                            """);
        });
    }

    @Test
    public void testHugeSampleByInterval() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
            execute(
                    "CREATE TABLE Samples (" +
                            "  Time TIMESTAMP," +
                            "  DeviceId INT," +
                            "  Register SYMBOL INDEX," +
                            "  Value DOUBLE" +
                            ") timestamp(Time) PARTITION BY MONTH WAL " +
                            "DEDUP UPSERT KEYS(Time, DeviceId, Register);"
            );
            execute(
                    "CREATE MATERIALIZED VIEW Samples_latest AS" +
                            "  SELECT" +
                            "    Time as UnixEpoch," +
                            "    last(Time) AS Time," +
                            "    DeviceId," +
                            "    Register," +
                            "    last(Value) AS Value" +
                            "  FROM" +
                            "    Samples" +
                            "  SAMPLE BY 1000y;"
            );
            execute("INSERT INTO Samples (Time, DeviceId, Register, Value) VALUES ('2025-08-08T12:57:07.388314Z', 1, 'hello', 123);");

            drainQueues();

            assertQuery("Samples_latest")
                    .timestamp("UnixEpoch")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            UnixEpoch\tTime\tDeviceId\tRegister\tValue
                            1970-01-01T00:00:00.000000Z\t2025-08-08T12:57:07.388314Z\t1\thello\t123.0
                            """);
        });
    }

    @Test
    public void testHydrateNeverRefreshedImmediateMatViewSchedulesRefresh() throws Exception {
        // A view created but never refreshed has no MAT_VIEW state event, so the hydrate's
        // readMatViewState returns false. That branch used to return without scheduling anything,
        // leaving a valid, empty, watermark -1 view that nothing ever kickstarts - it never
        // converged to the base table (#310). An IMMEDIATE view must get the incremental kickstart
        // here; a timer view is driven by the timer job and must not.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            createMatView("mv_immediate", "select ts, count() cnt from base sample by 1h");
            execute(
                    "create materialized view mv_timer refresh every 1h deferred start '2260-12-12T12:00:00.000000Z' as (" +
                            "select ts, count() cnt from base sample by 1h" +
                            ") partition by DAY"
            );
            execute("insert into base values ('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-10T12:01')");
            // Drain the base WAL only. Running the mat-view queue would refresh the views and persist
            // their state, sending the hydrate down the persisted-state branch instead.
            drainWalQueue();

            final TableToken immediateToken = engine.verifyTableName("mv_immediate");
            final TableToken timerToken = engine.verifyTableName("mv_timer");

            // Positive witness: both views must genuinely lack persisted state. Without this the
            // hydrate could reach the persisted-state kickstart further down and the test would still
            // pass with the fix reverted.
            assertNoPersistedMatViewState(immediateToken);
            assertNoPersistedMatViewState(timerToken);

            // CREATE already enqueued tasks; empty the queue so only the hydrate's own tasks remain.
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewRefreshTask task = new MatViewRefreshTask();
            while (store.tryDequeueRefreshTask(task)) {
                // drain
            }

            // Simulate the role-promote hydrate.
            engine.hydrateMatViewStateStore();

            boolean immediateScheduled = false;
            boolean timerScheduled = false;
            while (store.tryDequeueRefreshTask(task)) {
                if (task.operation == MatViewRefreshTask.INCREMENTAL_REFRESH) {
                    if (immediateToken.equals(task.matViewToken)) {
                        immediateScheduled = true;
                    } else if (timerToken.equals(task.matViewToken)) {
                        timerScheduled = true;
                    }
                }
            }
            Assert.assertTrue(
                    "a never-refreshed IMMEDIATE view must be scheduled for incremental refresh on hydrate",
                    immediateScheduled
            );
            Assert.assertFalse(
                    "a timer view is driven by the timer job and must not be kickstarted on hydrate",
                    timerScheduled
            );
        });
    }

    @Test
    public void testHydrateTruncateScanThrowStillSchedulesRefresh() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        // Verify that a missing/purged WAL file encountered during the hydrate-path truncate scan
        // does not prevent the mat-view from being scheduled for incremental refresh. The scan
        // helper lets a CairoException escape, which the outer loadMatViewIntoStore catch swallows,
        // skipping enqueueIncrementalRefresh and leaving the view silently unscheduled.
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 10);
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            createMatView("mv", "select ts, count() cnt from base sample by 1h");
            // Insert enough rows to fill segment 0 and drain so the view refreshes at least once
            // (lastRefreshBaseTxn > -1, state valid).
            execute(
                    "insert into base values ('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-10T12:01')," +
                            " ('a', 3.0, '2024-09-10T12:02'), ('a', 4.0, '2024-09-10T12:03')," +
                            " ('a', 5.0, '2024-09-10T12:04')"
            );
            drainQueues();

            // Advance the base beyond the view's lastRefreshBaseTxn WITHOUT running mat-view refresh,
            // so a gap exists that the truncate scan must read. Ten 5-row batches with rollover at 10
            // rows creates segments 1-5 inside the gap (matching the segment numbering the scan visits).
            for (int i = 0; i < 10; i++) {
                execute(
                        "insert into base values ('a', " + (100 + i) + ".0, '2024-09-10T13:0" + i + ":00')," +
                                " ('a', " + (200 + i) + ".0, '2024-09-10T13:0" + i + ":30')," +
                                " ('a', " + (300 + i) + ".0, '2024-09-10T14:0" + i + ":00')," +
                                " ('a', " + (400 + i) + ".0, '2024-09-10T14:0" + i + ":30')," +
                                " ('a', " + (500 + i) + ".0, '2024-09-10T15:0" + i + ":00')"
                );
            }
            drainWalQueue();

            // Delete segment 5's event file so loader.load() throws a CairoException when
            // hasBaseTableTruncateInWalGap tries to open it during the next hydrateMatViewStateStore call.
            final TableToken baseTableToken = engine.getTableTokenIfExists("base");
            Assert.assertNotNull(baseTableToken);
            try (Path path = new Path()) {
                path.of(engine.getConfiguration().getDbRoot()).concat(baseTableToken)
                        .concat(WAL_NAME_BASE).put(1).slash().put(5).concat(EVENT_FILE_NAME);
                engine.getConfiguration().getFilesFacade().removeQuiet(path.$());
            }

            // Drain any pre-existing queued mat-view tasks (the base-commit notification may have
            // already enqueued one) so the queue is empty before the hydrate call.
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewRefreshTask task = new MatViewRefreshTask();
            while (store.tryDequeueRefreshTask(task)) {
                // drain
            }

            // Positive witness: the deletion above must make a WAL-gap scan over the affected range
            // actually throw, so the hydrate path's catch is genuinely exercised (not silently bypassed
            // via a clean no-truncate read on a platform where the deletion did not take effect).
            final MatViewState mvState = store.getViewState(engine.verifyTableName("mv"));
            Assert.assertNotNull(mvState);
            final long baseLastTxn = engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getWriterTxn();
            try (
                    WalTxnRangeLoader probe = new WalTxnRangeLoader(engine.getConfiguration());
                    Path probePath = new Path()
            ) {
                final LongList probeIntervals = new LongList();
                probe.load(engine, probePath, baseTableToken, probeIntervals, mvState.getLastRefreshBaseTxn(), baseLastTxn);
                Assert.fail("expected the missing WAL segment to make the gap scan throw");
            } catch (CairoException expected) {
                // expected: the deleted event file makes the loader fail to read the gap
            }

            // Simulate the role-promote hydrate path. The truncate scan's load() will throw because
            // the WAL segment file is missing. The fix catches the exception inside
            // hasBaseTableTruncateInWalGap and returns false, allowing enqueueIncrementalRefresh to
            // run. Without the fix the view is silently left unscheduled.
            engine.hydrateMatViewStateStore();

            boolean scheduled = false;
            while (store.tryDequeueRefreshTask(task)) {
                if (task.operation == MatViewRefreshTask.INCREMENTAL_REFRESH) {
                    scheduled = true;
                }
            }
            Assert.assertTrue("a missing-WAL truncate scan on hydrate must not skip refresh scheduling", scheduled);
        });
    }

    @Test
    public void testImmediatePeriodMatView() throws Exception {
        testPeriodRefresh("immediate", null, true);
    }

    @Test
    public void testImmediatePeriodMatViewFullRefreshNoTimerJob() throws Exception {
        testPeriodRefresh("immediate", "full", false);
    }

    @Test
    public void testImmediatePeriodMatViewFullRefreshRunTimerJob() throws Exception {
        testPeriodRefresh("immediate", "full", true);
    }

    @Test
    public void testImmediatePeriodMatViewIncrementalRefreshNoTimerJob() throws Exception {
        testPeriodRefresh("immediate", "incremental", false);
    }

    @Test
    public void testImmediatePeriodMatViewIncrementalRefreshRunTimerJob() throws Exception {
        testPeriodRefresh("immediate", "incremental", true);
    }

    @Test
    public void testImmediatePeriodMatViewWithTz() throws Exception {
        testPeriodWithTzRefresh("immediate", null, true);
    }

    @Test
    public void testImmediatePeriodWithTzMatViewFullRefreshNoTimerJob() throws Exception {
        testPeriodWithTzRefresh("immediate", "full", false);
    }

    @Test
    public void testImmediatePeriodWithTzMatViewFullRefreshRunTimerJob() throws Exception {
        testPeriodWithTzRefresh("immediate", "full", true);
    }

    @Test
    public void testImmediatePeriodWithTzMatViewIncrementalRefreshNoTimerJob() throws Exception {
        testPeriodWithTzRefresh("immediate", "incremental", false);
    }

    @Test
    public void testImmediatePeriodWithTzMatViewIncrementalRefreshRunTimerJob() throws Exception {
        testPeriodWithTzRefresh("immediate", "incremental", true);
    }

    @Test
    public void testIncrementalPeriodRefreshCommitsWatermarkWhenBaseTxnAdvances() throws Exception {
        // A period mat view consuming a new base txn whose rows all fall in an incomplete period
        // produces no rows, but the no-rows path in insertAsSelect must still commit the advanced
        // base txn watermark. Pins the "legit advance still commits" direction of the watermark
        // guard (commitBaseTxn > lastRefreshBaseTxn); without it the view would re-examine the same
        // txns indefinitely.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh immediate period (length 1d) as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d"
            );
            // Complete period (1999-12-31) plus a row in the still-incomplete 2000-01-01 period.
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '1999-12-31T09:01')" +
                            ",('gbpusd', 1.321, '2000-01-01T13:02')"
            );
            drainWalQueue();
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            drainQueues();

            // First refresh consumed base txn 1 and completed the 1999-12-31 period.
            assertQuery("select " + refreshTxnColumn() + " from materialized_views where view_name = 'price_1h'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("refresh_base_table_txn\n1\n");

            // New row, still inside the incomplete 2000-01-01 period: a new base txn, but no newly
            // complete period and no rows for the view.
            execute("insert into base_price(sym, price, ts) values ('gbpusd', 1.322, '2000-01-01T14:00')");
            drainWalQueue();
            currentMicros = parseFloorPartialTimestamp("2000-01-01T23:59:59.999999Z");
            execute("refresh materialized view price_1h incremental");
            drainQueues();

            // No rows were added to the view...
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    """));
            // ...but the base txn watermark advanced to 2, committed via the no-rows path.
            assertQuery("select view_status, " + refreshTxnColumn() + " from materialized_views where view_name = 'price_1h'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_status\trefresh_base_table_txn
                            valid\t2
                            """);
        });
    }

    @Test
    public void testIncrementalRefreshAfterBaseColumnAddAndNotBetweenQuery() throws Exception {
        // ADD COLUMN on the base table makes the cached refresh query stale, so the incremental
        // refresh compiles the view query again, on a pooled compiler that has analyzed a NOT
        // BETWEEN on the designated timestamp. The refresh must read only its refresh range,
        // otherwise it writes rows outside the replace range and the view turns invalid.
        assertMemoryLeak(() -> {
            createBasePriceWithRows();
            createMatView(PRICE_1H_SQL);
            drainQueues();
            assertPrice1hRows("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);

            runNotBetweenQueries();
            execute("alter table base_price add column extra int");
            execute("insert into base_price values ('jpyusd', 103.27, '2024-09-10T14:05', 1)");
            drainQueues();

            assertPrice1hValid();
            assertPrice1hRows("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.27\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testIncrementalRefreshMonthAndYearStrideWithPositiveOffset() throws Exception {
        // Regression test for #7769 and #7772. A positive offset moves bucket starts past the start of their
        // month or year. The refresh interval iterator used to round the lower bound of the new rows up to the
        // bucket start in their month, skipping rows that come before it, so the incremental refresh missed them.
        // Such a refresh could also find no intervals to query, leaking the view's query factory and leaving the
        // view 'refreshing'. Each insert below lands right before a bucket start of one of the views.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (price double, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
            );
            final String[] strides = {"1M", "3M", "1y"};
            for (String stride : strides) {
                execute(
                        "create materialized view price_" + stride + " as (" +
                                "select ts, count() c, sum(price) s from base_price sample by " + stride +
                                " align to calendar with offset '10:00'" +
                                ") partition by year"
                );
            }
            execute("insert into base_price(price, ts) values (1.0, '2024-01-15T08:00')");
            drainQueues();
            execute("insert into base_price(price, ts) values (2.0, '2024-02-01T06:00')");
            drainQueues();
            execute("insert into base_price(price, ts) values (4.0, '2024-04-01T06:00')");
            drainQueues();
            execute("insert into base_price(price, ts) values (8.0, '2025-01-01T06:00')");
            drainQueues();

            final String[] expected = {
                    """
                            ts\tc\ts
                            2024-01-01T10:00:00.000000Z\t2\t3.0
                            2024-03-01T10:00:00.000000Z\t1\t4.0
                            2024-12-01T10:00:00.000000Z\t1\t8.0
                            """,
                    """
                            ts\tc\ts
                            2024-01-01T10:00:00.000000Z\t3\t7.0
                            2024-10-01T10:00:00.000000Z\t1\t8.0
                            """,
                    """
                            ts\tc\ts
                            2024-01-01T10:00:00.000000Z\t4\t15.0
                            """
            };
            for (int i = 0; i < strides.length; i++) {
                assertQuery("price_" + strides[i])
                        .timestamp("ts")
                        .expectSize()
                        .noLeakCheck()
                        .returns(replaceExpectedTimestamp(expected[i]));
                // the view must match its query run over the base table
                assertQuery("select ts, count() c, sum(price) s from base_price sample by " + strides[i] + " align to calendar with offset '10:00'")
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns(replaceExpectedTimestamp(expected[i]));
            }
            assertQuery("select view_name, view_status, " + txnColumns() + " from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1M\tvalid\t4\t4
                            price_1y\tvalid\t4\t4
                            price_3M\tvalid\t4\t4
                            """);
        });
    }

    @Test
    public void testIncrementalRefreshMonthAndYearStrideWithTimeZoneAndOffset() throws Exception {
        // Regression test for #7769 and #7798 on views with a time zone that has no fixed offset, which
        // refresh through TimeZoneIntervalIterator rather than FixedOffsetIntervalIterator. The Kolkata views
        // start their buckets at 10:00 local time; most of their rows land on the 1st of a month before 10:00,
        // so they belong to the bucket that covers the end of the previous month, which the incremental refresh
        // must rewrite. The Berlin view starts its buckets at 23:00 local time on the last day of the previous
        // month, on both sides of the DST switch. Each row commits and refreshes on its own. Each row that lands
        // before the bucket start in its month comes after every row of its bucket that lands after the bucket
        // start in its month. Otherwise, the refresh of such a later row would recompute the bucket and hide a
        // row that an earlier refresh missed.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE base_price (price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            final String[] viewNames = {"kolkata_1M", "kolkata_3M", "kolkata_1y", "berlin_1M"};
            final String[] viewQueries = {
                    "SELECT ts, count() c, sum(price) s FROM base_price SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' WITH OFFSET '10:00'",
                    "SELECT ts, count() c, sum(price) s FROM base_price SAMPLE BY 3M ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' WITH OFFSET '10:00'",
                    "SELECT ts, count() c, sum(price) s FROM base_price SAMPLE BY 1y ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' WITH OFFSET '10:00'",
                    "SELECT ts, count() c, sum(price) s FROM base_price SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '-01:00'"
            };
            for (int i = 0; i < viewNames.length; i++) {
                execute("CREATE MATERIALIZED VIEW " + viewNames[i] + " AS (" + viewQueries[i] + ") PARTITION BY YEAR");
            }
            // Comments give the local time in Kolkata, then in Berlin.
            final String[] rows = {
                    "(1.0, '2024-03-10T12:00')", // 03-10T17:30, 03-10T13:00 CET
                    "(2.0, '2024-04-30T21:45')", // 05-01T03:15, 04-30T23:45 CEST
                    "(4.0, '2024-04-30T20:00')", // 05-01T01:30, 04-30T22:00 CEST
                    "(8.0, '2024-01-15T08:00')", // 01-15T13:30, 01-15T09:00 CET
                    "(16.0, '2024-02-01T01:00')", // 02-01T06:30, 02-01T02:00 CET
                    "(32.0, '2024-04-01T01:00')", // 04-01T06:30, 04-01T03:00 CEST
                    "(64.0, '2025-01-01T01:00')" // 2025-01-01T06:30, 2025-01-01T02:00 CET
            };
            for (String row : rows) {
                execute("INSERT INTO base_price(price, ts) VALUES " + row);
                drainQueues();
            }

            // Kolkata is at +05:30 all year, so its bucket starts at 10:00 local time fall at 04:30 UTC.
            // Berlin is at +01:00 until 2024-03-31T01:00 UTC and at +02:00 from then until October.
            final String[] expected = {
                    """
                            ts\tc\ts
                            2024-01-01T04:30:00.000000Z\t2\t24.0
                            2024-03-01T04:30:00.000000Z\t2\t33.0
                            2024-04-01T04:30:00.000000Z\t2\t6.0
                            2024-12-01T04:30:00.000000Z\t1\t64.0
                            """,
                    """
                            ts\tc\ts
                            2024-01-01T04:30:00.000000Z\t4\t57.0
                            2024-04-01T04:30:00.000000Z\t2\t6.0
                            2024-10-01T04:30:00.000000Z\t1\t64.0
                            """,
                    """
                            ts\tc\ts
                            2024-01-01T04:30:00.000000Z\t7\t127.0
                            """,
                    """
                            ts\tc\ts
                            2023-12-31T22:00:00.000000Z\t1\t8.0
                            2024-01-31T22:00:00.000000Z\t1\t16.0
                            2024-02-29T22:00:00.000000Z\t1\t1.0
                            2024-03-31T21:00:00.000000Z\t2\t36.0
                            2024-04-30T21:00:00.000000Z\t1\t2.0
                            2024-12-31T22:00:00.000000Z\t1\t64.0
                            """
            };
            for (int i = 0; i < viewNames.length; i++) {
                assertQuery(viewNames[i])
                        .timestamp("ts")
                        .expectSize()
                        .noLeakCheck()
                        .returns(replaceExpectedTimestamp(expected[i]));
                // the view must match its query run over the base table
                assertQuery(viewQueries[i])
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns(replaceExpectedTimestamp(expected[i]));
            }
            assertQuery("SELECT view_name, view_status, " + txnColumns() + " FROM materialized_views ORDER BY view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\trefresh_base_table_txn\tbase_table_txn
                            berlin_1M\tvalid\t7\t7
                            kolkata_1M\tvalid\t7\t7
                            kolkata_1y\tvalid\t7\t7
                            kolkata_3M\tvalid\t7\t7
                            """);
        });
    }

    @Test
    public void testIncrementalRefreshMonthStrideWithNegativeOffset() throws Exception {
        // Regression test for #7798. With a negative offset, the view's query used to put a row at the end of a
        // month shorter than 31 days, after the bucket start on its last day, into the previous bucket. Since the
        // incremental refresh queries only the buckets of the new rows, the row fell outside of them, so the refresh
        // failed with "timestamp out of replace range" and invalidated the view.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (price double, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1M as (" +
                            "select ts, count() c, sum(price) s from base_price sample by 1M align to calendar with offset '-01:00'" +
                            ") partition by year"
            );
            execute("insert into base_price(price, ts) values (1.0, '2024-03-10T12:00')");
            drainQueues();
            execute("insert into base_price(price, ts) values (2.0, '2024-04-30T23:45')");
            drainQueues();
            execute("insert into base_price(price, ts) values (4.0, '2024-04-30T22:00')");
            drainQueues();

            final String expected = replaceExpectedTimestamp("""
                    ts\tc\ts
                    2024-02-29T23:00:00.000000Z\t1\t1.0
                    2024-03-31T23:00:00.000000Z\t1\t4.0
                    2024-04-30T23:00:00.000000Z\t1\t2.0
                    """);
            assertQuery("price_1M")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select ts, count() c, sum(price) s from base_price sample by 1M align to calendar with offset '-01:00'")
                    .timestamp("ts")
                    .inferRandomAccess()
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select view_name, view_status, " + txnColumns() + " from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1M\tvalid\t3\t3
                            """);
        });
    }

    @Test
    public void testIncrementalRefreshOnExistingTable() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 10);
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price ( " +
                            "sym varchar, price double, ts #TIMESTAMP " +
                            ") timestamp(ts) partition by DAY WAL"
            );

            // we want multiple WAL segments
            for (int i = 0; i < 100; i++) {
                execute(
                        "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T14:02')"
                );
            }
            drainWalQueue();
            drainPurgeJob();

            // Now, some WAL segments are already purged, so initial incremental refresh should not try
            // to read WAL transactions, but simply refresh everything in the [min_ts, max_ts] interval.
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            currentMicros = parseFloorPartialTimestamp("2024-12-31T01:01:01.000000Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-12-31T01:01:01.000000Z\t2024-12-31T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t100\t100
                            """);

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T14:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testIncrementalRefreshPeriodAndRefreshLimitLeaveNoIntervals() throws Exception {
        // Regression test for #7772. The period cuts off the txn interval of the row in the incomplete period, and
        // the refresh limit cuts off the txn interval of the older row, so the refresh interval iterator yields no
        // intervals even though the refresh range is not empty. The refresh used to leak the view's query factory
        // and never advance the watermark, leaving the view 'refreshing'.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (price double, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
            execute(
                    "create materialized view price_1h refresh immediate period (length 1h) as " +
                            "select ts, last(price) as price from base_price sample by 1h"
            );
            execute("alter materialized view price_1h set refresh limit 2h");
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T10:01')");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final String expected = replaceExpectedTimestamp("""
                    ts\tprice
                    2024-09-10T10:00:00.000000Z\t1.0
                    """);
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);

            // a row older than the refresh limit and a row in the incomplete period, in two transactions
            execute("insert into base_price(price, ts) values (2.0, '2024-09-10T08:01')");
            execute("insert into base_price(price, ts) values (3.0, '2024-09-10T11:10')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:40:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select view_name, view_status, last_refresh_start_timestamp, last_refresh_finish_timestamp, " + txnColumns() + " from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tvalid\t2024-09-10T11:40:00.000000Z\t2024-09-10T11:40:00.000000Z\t3\t3
                            """);
        });
    }

    @Test
    public void testIncrementalRefreshPeriodEndsWithBatchCommit() throws Exception {
        // Regression test for #8072. The period cuts off the txn interval of the row in the incomplete period, so
        // the last step group of the refresh interval iterator holds no txn interval. With a one-row batch size,
        // the step group with the row in the complete period ends in a batch commit, and the iterator yields no
        // more intervals. The refresh used to leak the view's query factory and never advance the watermark,
        // leaving the view 'refreshing' and rescanning the same intervals on every later refresh.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (price double, ts #TIMESTAMP) timestamp(ts) partition by HOUR WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
            execute(
                    "create materialized view price_1h refresh immediate period (length 1h) as " +
                            "select ts, last(price) as price from base_price sample by 1h"
            );
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T10:01')");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            // The first refresh measured its scan and commit times. The gap threshold of the txn interval
            // clustering derives from them, and a threshold above the three-hour gap between the next two
            // rows would merge their txn intervals into one that the last step group intersects. Reset the
            // measurements, so the threshold takes its cold-start value of two seconds.
            execute("refresh materialized view price_1h stats");

            // a row in a complete period and a row in the incomplete period, in two transactions
            execute("insert into base_price(price, ts) values (2.0, '2024-09-10T08:01')");
            execute("insert into base_price(price, ts) values (3.0, '2024-09-10T11:10')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:40:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final String expected = replaceExpectedTimestamp("""
                    ts\tprice
                    2024-09-10T08:00:00.000000Z\t2.0
                    2024-09-10T10:00:00.000000Z\t1.0
                    """);
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select view_name, view_status, last_refresh_start_timestamp, last_refresh_finish_timestamp, " + txnColumns() + " from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tvalid\t2024-09-10T11:40:00.000000Z\t2024-09-10T11:40:00.000000Z\t3\t3
                            """);

            // another row in the incomplete period: the view's rows stay the same, but the refresh advances
            // the watermark
            execute("insert into base_price(price, ts) values (4.0, '2024-09-10T11:20')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:45:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select view_name, view_status, last_refresh_start_timestamp, last_refresh_finish_timestamp, " + txnColumns() + " from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tvalid\t2024-09-10T11:45:00.000000Z\t2024-09-10T11:45:00.000000Z\t4\t4
                            """);

            // the period completes, and its range refresh writes the 11:00 bucket
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:10:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            ts\tprice
                            2024-09-10T08:00:00.000000Z\t2.0
                            2024-09-10T10:00:00.000000Z\t1.0
                            2024-09-10T11:00:00.000000Z\t4.0
                            """));
            assertQuery("select view_name, view_status, " + txnColumns() + " from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tvalid\t4\t4
                            """);
        });
    }

    @Test
    public void testIncrementalRefreshRecoversWhenWalSegmentIsGone() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 10);
        setProperty(PropertyKey.DEBUG_MAT_VIEW_REFRESH_MISSING_WAL_FILES_FATAL, "false");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price ( " +
                            "sym varchar, price double, ts #TIMESTAMP " +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T14:02')"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            currentMicros = parseFloorPartialTimestamp("2024-12-31T01:01:01.000000Z");
            drainQueues();

            // we want multiple WAL segments
            for (int i = 0; i < 10; i++) {
                execute(
                        "insert into base_price(sym, price, ts) values('gbpusd', 1.420, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.423, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.31, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.521, '2024-09-10T13:02')" +
                                ",('jpyusd', 103.51, '2024-09-10T14:02')"
                );
            }
            drainWalQueue();

            // delete one of WAL segments
            final TableToken baseTableToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseTableToken);
            try (Path path = new Path()) {
                path.of(engine.getConfiguration().getDbRoot()).concat(baseTableToken)
                        .concat(WAL_NAME_BASE).put(1).slash().put(5).concat(EVENT_FILE_NAME);
                engine.getConfiguration().getFilesFacade().removeQuiet(path.$());
            }

            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-12-31T01:01:01.000000Z\t2024-12-31T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t11\t11
                            """);

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.423\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.521\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.31\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.51\t2024-09-10T14:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testIncrementalRefreshStatement() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price ( " +
                            "sym varchar, price double, ts #TIMESTAMP " +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            // this statement will notify refresh job before the WAL apply job,
            // but technically that's redundant
            execute("refresh materialized view price_1h incremental");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testIncrementalRefreshStatementOnTimerMatView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh every 1h deferred start '2199-12-12T12:00:00.000000Z' as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            // no refresh should happen as the start timestamp is in future
            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\ttimer\tbase_price\t\t\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t-1\t1
                            """);

            // the view should refresh after an explicit incremental refresh call
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\ttimer\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testIncrementalRefreshTransactionLogV2() throws Exception {
        testIncrementalRefreshTransactionLogV2("select sym, last(price) as price, ts from base_price sample by 1h");
    }

    @Test
    public void testIncrementalRefreshTransactionLogV2WithViewWhereClauseSymbolFilters() throws Exception {
        testIncrementalRefreshTransactionLogV2(
                "select sym, last(price) as price, ts from base_price " +
                        "WHERE sym = 'gbpusd' or sym = 'jpyusd' " +
                        "sample by 1h"
        );
    }

    @Test
    public void testIncrementalRefreshTransactionLogV2WithViewWhereClauseTimestampFilters() throws Exception {
        testIncrementalRefreshTransactionLogV2(
                "select sym, last(price) price, ts from base_price " +
                        "WHERE ts > 0 or ts < '2040-01-01' " +
                        "sample by 1h"
        );
    }

    @Test
    public void testIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym symbol, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute("create materialized view price_1h as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY");

            execute(
                    "insert into base_price values('gbpusd', 1.310, '2024-09-10T12:05')" +
                            ",('gbpusd', 1.311, '2024-09-11T13:03')" +
                            ",('eurusd', 1.312, '2024-09-12T13:03')" +
                            ",('gbpusd', 1.313, '2024-09-13T13:03')" +
                            ",('eurusd', 1.314, '2024-09-14T13:03')"
            );

            drainQueues();

            execute("alter materialized view price_1h alter column sym add index");

            drainQueues();

            // index already exists - exception
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym add index",
                    46,
                    "column 'sym' already indexed"
            );

            execute("alter materialized view price_1h alter column sym drop index;");
            drainQueues();
            execute("alter materialized view price_1h alter column sym add index;");
            drainQueues();

            String sql = "select * from price_1h where sym = 'eurusd';";
            assertQuery(sql)
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns("""
                            sym\tprice\tts
                            eurusd\t1.312\t2024-09-12T13:00:00.000000Z
                            eurusd\t1.314\t2024-09-14T13:00:00.000000Z
                            """);

            assertQuery("select indexBlockCapacity from (show columns from price_1h) where column = 'sym'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            indexBlockCapacity
                            2
                            """);

            assertQuery(sql)
                    .noLeakCheck()
                    .assertsPlan("""
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: sym deferred: true
                                  filter: sym='eurusd'
                                Frame forward scan on: price_1h
                            """);

            execute("alter materialized view price_1h alter column sym drop index");

            drainQueues();

            // not indexed
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym drop index",
                    46,
                    "column 'sym' is not indexed"
            );

            drainQueues();

            if (JitUtil.isJitSupported()) {
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlan("""
                                Async JIT Filter workers: 1
                                  filter: sym='eurusd'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: price_1h
                                """);
            } else {
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlan("""
                                Async Filter workers: 1
                                  filter: sym='eurusd'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: price_1h
                                """);
            }

            execute("alter materialized view price_1h alter column sym add index");

            drainQueues();

            assertQuery(sql)
                    .noLeakCheck()
                    .assertsPlan("""
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: sym deferred: true
                                  filter: sym='eurusd'
                                Frame forward scan on: price_1h
                            """);
        });
    }

    @Test
    public void testIndexEmptyMV() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_INDEX_VALUE_BLOCK_SIZE, 312);

            execute(
                    "create table base_price (" +
                            "sym symbol, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute("create materialized view price_1h as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY");


            drainQueues();

            execute("alter materialized view price_1h alter column sym add index");

            drainQueues();

            // index already exists - exception
            assertExceptionNoLeakCheck(
                    "alter materialized view price_1h alter column sym add index",
                    46,
                    "column 'sym' already indexed"
            );

            execute(
                    "insert into base_price values('gbpusd', 1.310, '2024-09-10T12:05')" +
                            ",('gbpusd', 1.311, '2024-09-11T13:03')" +
                            ",('eurusd', 1.312, '2024-09-12T13:03')" +
                            ",('gbpusd', 1.313, '2024-09-13T13:03')" +
                            ",('eurusd', 1.314, '2024-09-14T13:03')"
            );

            drainQueues();

            String sql = "select * from price_1h where sym = 'eurusd';";
            assertQuery(sql)
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns("""
                            sym\tprice\tts
                            eurusd\t1.312\t2024-09-12T13:00:00.000000Z
                            eurusd\t1.314\t2024-09-14T13:00:00.000000Z
                            """);

            assertQuery(sql)
                    .noLeakCheck()
                    .assertsPlan("""
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: sym deferred: true
                                  filter: sym='eurusd'
                                Frame forward scan on: price_1h
                            """);

            assertQuery("select indexBlockCapacity from (show columns from price_1h) where column = 'sym'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("indexBlockCapacity\n" +
                            Numbers.ceilPow2(configuration.getIndexValueBlockSize()) + "\n");
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendar() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(lon) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1h align to calendar";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-27T23:30:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(100000000L);
            final int N = 100;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b',null) s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    k\ts\tlat\tlon
                    2021-03-27T23:00:00.000000Z\ta\t142.30215575416736\t165.69007104574442
                    2021-03-28T00:00:00.000000Z\ta\t106.0418967098362\tnull
                    2021-03-28T01:00:00.000000Z\ta\t79.9245166429184\t168.04971262491318
                    2021-03-28T02:00:00.000000Z\ta\t6.612327943200507\t128.42101395467057
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .timestamp("k")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarDSTForwardEdge() throws Exception {
        assertMemoryLeak(() -> {
            String viewName = "x_view";
            String out = "select to_timezone(k, 'Europe/Berlin') k, s, lat, lon";
            String viewQuery = "select k, s, first(lat) lat, last(lon) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1h align to calendar time zone 'Europe/Berlin'";

            long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-28T00:59:00.000000Z");
            long step = timestampType.getDriver().fromMicros(60 * 1000000L);
            final int N = 100;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a') s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    k\ts\tlat\tlon
                    2021-03-28T01:00:00.000000Z\ta\t144.77803379943109\t15.276535618609202
                    2021-03-28T03:00:00.000000Z\ta\tnull\t127.43011035722469
                    2021-03-28T04:00:00.000000Z\ta\t60.30746433578906\t128.42101395467057
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarDSTForwardEdge2() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/Berlin') k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(lon) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1h align to calendar time zone 'Europe/Berlin'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-28T01:00:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(60 * 1000000L);
            final int N = 100;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a') s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    k\ts\tlat\tlon
                    2021-03-28T03:00:00.000000Z\ta\t144.77803379943109\tnull
                    2021-03-28T04:00:00.000000Z\ta\t98.27279585461298\t128.42101395467057
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarDSTForwardEdge3() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/Berlin') k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(lon) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1h align to calendar time zone 'Europe/Berlin'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-28T01:59:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(60 * 1000000L);
            final int N = 100;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a') s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    k\ts\tlat\tlon
                    2021-03-28T03:00:00.000000Z\ta\t144.77803379943109\t15.276535618609202
                    2021-03-28T04:00:00.000000Z\ta\tnull\t127.43011035722469
                    2021-03-28T05:00:00.000000Z\ta\t60.30746433578906\t128.42101395467057
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarDSTForwardLocalMidnight() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/Berlin') k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(lon) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1h align to calendar time zone 'Europe/Berlin'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-27T23:01:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(60 * 1000000L);
            final int N = 100;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b',null) s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    k\ts\tlat\tlon
                    2021-03-28T00:00:00.000000Z\ta\t142.30215575416736\t167.4566019970139
                    2021-03-28T01:00:00.000000Z\ta\t33.45558404694713\t128.42101395467057
                    """;
            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarWithTimezoneBerlinShiftBack() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/Berlin'), k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(k) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1d align to calendar time zone 'Europe/Berlin'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2020-10-23T20:30:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(50 * 60 * 1000000L);
            final int N = 120;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b',null) s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    to_timezone\tk\ts\tlat\tlon
                    2020-10-24T00:00:00.000000Z\t2020-10-23T22:00:00.000000Z\ta\t142.30215575416736\t2020-10-24T19:50:00.000000Z
                    2020-10-25T00:00:00.000000Z\t2020-10-24T22:00:00.000000Z\ta\tnull\t2020-10-25T20:00:00.000000Z
                    2020-10-26T00:00:00.000000Z\t2020-10-25T23:00:00.000000Z\ta\t33.45558404694713\t2020-10-26T21:50:00.000000Z
                    2020-10-27T00:00:00.000000Z\t2020-10-26T23:00:00.000000Z\ta\t6.612327943200507\t2020-10-27T22:00:00.000000Z
                    2020-10-28T00:00:00.000000Z\t2020-10-27T23:00:00.000000Z\ta\tnull\t2020-10-27T23:40:00.000000Z
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarWithTimezoneBerlinShiftBackHourlyWithOffset() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/Berlin'), k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(k) lon " +
                    "from x " +
                    "where s in ('a') and k between '2021-03-27 21:00' and '2021-03-28 04:00' " +
                    "sample by 1h align to calendar time zone 'Europe/Berlin' with offset '00:15'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-26T20:30:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(13 * 60 * 1000000L);
            final int N = 1000;
            final int K = 25;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b') s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    to_timezone\tk\ts\tlat\tlon
                    2021-03-27T21:15:00.000000Z\t2021-03-27T20:15:00.000000Z\ta\t132.09083798490755\t2021-03-27T21:12:00.000000Z
                    2021-03-27T22:15:00.000000Z\t2021-03-27T21:15:00.000000Z\ta\t179.5841357536068\t2021-03-27T21:51:00.000000Z
                    2021-03-27T23:15:00.000000Z\t2021-03-27T22:15:00.000000Z\ta\t77.68770182183965\t2021-03-27T22:56:00.000000Z
                    2021-03-28T00:15:00.000000Z\t2021-03-27T23:15:00.000000Z\ta\tnull\t2021-03-27T23:48:00.000000Z
                    2021-03-28T01:15:00.000000Z\t2021-03-28T00:15:00.000000Z\ta\t3.6703591550328163\t2021-03-28T01:06:00.000000Z
                    2021-03-28T03:15:00.000000Z\t2021-03-28T01:15:00.000000Z\ta\tnull\t2021-03-28T02:11:00.000000Z
                    2021-03-28T04:15:00.000000Z\t2021-03-28T02:15:00.000000Z\ta\tnull\t2021-03-28T02:37:00.000000Z
                    2021-03-28T05:15:00.000000Z\t2021-03-28T03:15:00.000000Z\ta\t38.20430552091481\t2021-03-28T03:16:00.000000Z
                    """;
            assertQuery(outSelect(out, viewQuery))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarWithTimezoneBerlinShiftForward() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/Berlin'), k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(k) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1d align to calendar time zone 'Europe/Berlin'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-25T23:30:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(50 * 60 * 1000000L);
            final int N = 120;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b',null) s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);
            final String expected = """
                    to_timezone\tk\ts\tlat\tlon
                    2021-03-26T00:00:00.000000Z\t2021-03-25T23:00:00.000000Z\ta\t142.30215575416736\t2021-03-26T22:50:00.000000Z
                    2021-03-27T00:00:00.000000Z\t2021-03-26T23:00:00.000000Z\ta\tnull\t2021-03-27T22:10:00.000000Z
                    2021-03-28T00:00:00.000000Z\t2021-03-27T23:00:00.000000Z\ta\t109.94209864193589\t2021-03-28T20:40:00.000000Z
                    2021-03-29T00:00:00.000000Z\t2021-03-28T22:00:00.000000Z\ta\t70.00560222114518\t2021-03-29T16:40:00.000000Z
                    2021-03-30T00:00:00.000000Z\t2021-03-29T22:00:00.000000Z\ta\t13.290235514836048\t2021-03-30T02:40:00.000000Z
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarWithTimezoneLondonShiftBack() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/London'), k, s, lat, lon";
            final String viewQuery = "select k, s, first(lat) lat, last(k) lon " +
                    "from x " +
                    "where s in ('a') " +
                    "sample by 1d align to calendar time zone 'Europe/London'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-25T23:30:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(50 * 60 * 1000000L);
            final int N = 120;
            final int K = 5;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b',null) s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    to_timezone\tk\ts\tlat\tlon
                    2021-03-26T00:00:00.000000Z\t2021-03-26T00:00:00.000000Z\ta\t142.30215575416736\t2021-03-26T22:50:00.000000Z
                    2021-03-27T00:00:00.000000Z\t2021-03-27T00:00:00.000000Z\ta\tnull\t2021-03-27T23:00:00.000000Z
                    2021-03-28T00:00:00.000000Z\t2021-03-28T00:00:00.000000Z\ta\t33.45558404694713\t2021-03-28T20:40:00.000000Z
                    2021-03-29T00:00:00.000000Z\t2021-03-28T23:00:00.000000Z\ta\t70.00560222114518\t2021-03-29T16:40:00.000000Z
                    2021-03-30T00:00:00.000000Z\t2021-03-29T23:00:00.000000Z\ta\t13.290235514836048\t2021-03-30T02:40:00.000000Z
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testIndexSampleByAlignToCalendarWithTimezoneLondonShiftForwardHourly() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'Europe/London'), k, s, lat, lastk";
            final String viewQuery = "select k, s, first(lat) lat, last(k) lastk " +
                    "from x " +
                    "where s in ('a') and k between '2020-10-24 21:00:00' and '2020-10-25 05:00:00'" +
                    "sample by 1h align to calendar time zone 'Europe/London'";

            final long startTs = timestampType.getDriver().parseFloorLiteral("2020-10-23T20:30:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(259 * 1000000L);
            final int N = 1000;
            final int K = 25;
            final String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b') s,";
            updateViewIncrementally(viewName, viewQuery, columns, "s", startTs, step, N, K);

            final String expected = """
                    to_timezone\tk\ts\tlat\tlastk
                    2020-10-24T22:00:00.000000Z\t2020-10-24T21:00:00.000000Z\ta\t154.93777586404912\t2020-10-24T21:49:28.000000Z
                    2020-10-24T23:00:00.000000Z\t2020-10-24T22:00:00.000000Z\ta\t43.799859246867385\t2020-10-24T22:54:13.000000Z
                    2020-10-25T00:00:00.000000Z\t2020-10-24T23:00:00.000000Z\ta\t38.34194069380561\t2020-10-24T23:41:42.000000Z
                    2020-10-25T01:00:00.000000Z\t2020-10-25T00:00:00.000000Z\ta\t4.158342987512034\t2020-10-25T00:55:05.000000Z
                    2020-10-25T01:00:00.000000Z\t2020-10-25T01:00:00.000000Z\ta\t27.635284834188102\t2020-10-25T01:51:12.000000Z
                    2020-10-25T02:00:00.000000Z\t2020-10-25T02:00:00.000000Z\ta\t95.73868763606973\t2020-10-25T02:47:19.000000Z
                    2020-10-25T03:00:00.000000Z\t2020-10-25T03:00:00.000000Z\ta\tnull\t2020-10-25T03:43:26.000000Z
                    2020-10-25T04:00:00.000000Z\t2020-10-25T04:00:00.000000Z\ta\t34.49948946607576\t2020-10-25T04:56:49.000000Z
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .timestamp("k")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testInformationSchemaTablesShowsMaterializedView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (sym varchar, price double, ts #TIMESTAMP) " +
                            "timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");
            drainQueues();
            // information_schema.tables reports the full "MATERIALIZED VIEW" table_type and
            // is_insertable_into=false for a materialized view (mirror of the LIVE VIEW coverage
            // in LiveViewTest#testInformationSchemaTablesShowsLiveView)
            assertQuery("select table_type, is_insertable_into from information_schema.tables() " +
                    "where table_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("table_type\tis_insertable_into\n" +
                            "MATERIALIZED VIEW\tfalse\n");
        });
    }

    @Test
    public void testInsertAfterTruncate() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL;"
            );

            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01');");
            drainQueues();
            execute("truncate table base_price;");
            drainQueues();

            final String view1Sql = "select sym, last(price) as price, ts from base_price sample by 1h";
            execute("create materialized view price_1h as (" + view1Sql + ") partition by DAY");
            drainQueues();
            final String view2Sql = "select sym, last(price) as price, ts from base_price sample by 1d";
            execute("create materialized view price_1d as (" + view2Sql + ") partition by month");
            drainQueues();

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02');"
            );
            drainQueues();

            final String expected1 = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """;
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected1));
            assertQuery(view1Sql + " order by sym")
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected1));

            final String expected2 = """
                    sym\tprice\tts
                    gbpusd\t1.321\t2024-09-10T00:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T00:00:00.000000Z
                    """;
            assertQuery("price_1d order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected2));
            assertQuery(view2Sql + " order by sym")
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected2));
        });
    }

    @Test
    public void testLargeSampleByInterval() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
            execute(
                    "CREATE TABLE Samples (" +
                            "  Time TIMESTAMP," +
                            "  DeviceId INT," +
                            "  Register SYMBOL INDEX," +
                            "  Value DOUBLE" +
                            ") timestamp(Time) PARTITION BY MONTH WAL " +
                            "DEDUP UPSERT KEYS(Time, DeviceId, Register);"
            );
            execute(
                    "CREATE MATERIALIZED VIEW Samples_latest AS" +
                            "  SELECT" +
                            "    Time as UnixEpoch," +
                            "    last(Time) AS Time," +
                            "    DeviceId," +
                            "    Register," +
                            "    last(Value) AS Value" +
                            "  FROM" +
                            "    Samples" +
                            "  SAMPLE BY 2y;"
            );
            execute("INSERT INTO Samples (Time, DeviceId, Register, Value) VALUES ('2025-08-08T12:57:07.388314Z', 1, 'hello', 123);");

            drainQueues();

            assertQuery("Samples_latest")
                    .timestamp("UnixEpoch")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            UnixEpoch\tTime\tDeviceId\tRegister\tValue
                            2024-01-01T00:00:00.000000Z\t2025-08-08T12:57:07.388314Z\t1\thello\t123.0
                            """);
        });
    }

    @Test
    public void testLargeSampleByIntervalButFewRows() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table x (ts #TIMESTAMP) timestamp(ts) partition by day wal;");
            execute("insert into x values('2000-01-01T12:00'),('2010-01-01T12:00'),('2020-01-01T12:00')");
            drainQueues();

            final String expected = """
                    ts\tfirst_ts
                    2000-01-01T00:00:00.000000Z\t2000-01-01T12:00:00.000000Z
                    2010-01-01T00:00:00.000000Z\t2010-01-01T12:00:00.000000Z
                    2020-01-01T00:00:00.000000Z\t2020-01-01T12:00:00.000000Z
                    """;
            final String viewSql = "select ts, first(ts) as first_ts from x sample by 10y";
            assertQuery(viewSql)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("create materialized view x_1y as (" + viewSql + ") partition by year");
            drainQueues();

            assertQuery("x_1y")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testManualDeferredMatView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2001-01-01T01:01:01.000000Z");
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t\t\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t-1\t1
                            """);

            // the view should refresh after an explicit incremental refresh call
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2099-01-01T01:01:01.000000Z\t2099-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t1\t1
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));

            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.333, '2024-09-10T22:01')");

            // full refresh should also work
            currentMicros = parseFloorPartialTimestamp("2100-01-01T01:01:01.000000Z");
            execute("refresh materialized view price_1h full;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2100-01-01T01:01:01.000000Z\t2100-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t2\t2
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    gbpusd\t1.333\t2024-09-10T22:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testManualMatView() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2001-01-01T01:01:01.000000Z");
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2099-01-01T01:01:01.000000Z\t2099-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t1\t1
                            """);

            // insert a few more rows - they won't be reflected in the view until we refresh it explicitly
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-11T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-11T12:02')"
            );
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));

            // the view should refresh after an explicit incremental refresh call
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2099-01-01T01:01:01.000000Z\t2099-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t2\t2
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    gbpusd\t1.323\t2024-09-11T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));

            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.333, '2024-09-10T22:01')");

            // full refresh should also work
            currentMicros = parseFloorPartialTimestamp("2100-01-01T01:01:01.000000Z");
            execute("refresh materialized view price_1h full;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2100-01-01T01:01:01.000000Z\t2100-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t3\t3
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    gbpusd\t1.333\t2024-09-10T22:00:00.000000Z
                                    gbpusd\t1.323\t2024-09-11T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testValidateRefreshDoesNotRefresh() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2001-01-01T01:01:01.000000Z");
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // The view reflects the rows present at its initial refresh.
            final String initial = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    """;
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(initial));

            // A later insert is not reflected until an explicit refresh.
            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.321, '2024-09-10T13:02')");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(initial));

            // Validating REFRESH must not enqueue a refresh, so the new row stays invisible.
            validateOnly();
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(initial));

            // A real refresh picks up the new row.
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testManualPeriodMatView() throws Exception {
        // Verifies that manual period mat views don't refresh automatically when a period ends.
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2001-01-01T01:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh manual deferred period (sample by interval) as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2001-01-01T01:01')" +
                            ",('gbpusd', 1.323, '2001-01-01T01:02')" +
                            ",('jpyusd', 103.21, '2001-01-01T01:02')" +
                            ",('gbpusd', 1.321, '2001-01-01T01:02')"
            );
            drainWalQueue();

            // range refresh should not happen when a period ends
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            for (int i = 0; i < 10; i++) {
                currentMicros += Micros.HOUR_MICROS;
                drainMatViewTimerQueue(timerJob);
            }

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t\t\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t-1\t1
                            """);

            // the view should refresh after an explicit incremental refresh call
            execute("refresh materialized view price_1h incremental;");
            drainWalAndMatViewQueues();

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2001-01-01T11:00:00.000000Z\t2001-01-01T11:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t1\t1
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sym\tprice\tts
                            gbpusd\t1.321\t2001-01-01T01:00:00.000000Z
                            jpyusd\t103.21\t2001-01-01T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testManualPeriodMatViewFullRefreshNoTimerJob() throws Exception {
        testPeriodRefresh("manual deferred", "full", false);
    }

    @Test
    public void testManualPeriodMatViewFullRefreshRunTimerJob() throws Exception {
        testPeriodRefresh("manual deferred", "full", true);
    }

    @Test
    public void testManualPeriodMatViewIncrementalRefreshNoTimerJob() throws Exception {
        testPeriodRefresh("manual deferred", "incremental", false);
    }

    @Test
    public void testManualPeriodMatViewIncrementalRefreshRunTimerJob() throws Exception {
        testPeriodRefresh("manual deferred", "incremental", true);
    }

    @Test
    public void testManualPeriodWithTzIncrementalRefreshRunTimerJob() throws Exception {
        testPeriodWithTzRefresh("manual deferred", "incremental", true);
    }

    @Test
    public void testManualPeriodWithTzMatViewFullRefreshNoTimerJob() throws Exception {
        testPeriodWithTzRefresh("manual deferred", "full", false);
    }

    @Test
    public void testManualPeriodWithTzMatViewFullRefreshRunTimerJob() throws Exception {
        testPeriodWithTzRefresh("manual deferred", "full", true);
    }

    @Test
    public void testManualPeriodWithTzMatViewIncrementalRefreshNoTimerJob() throws Exception {
        testPeriodWithTzRefresh("manual deferred", "incremental", false);
    }

    @Test
    public void testManyTimerMatViews() throws Exception {
        assertMemoryLeak(() -> {
            final int views = 32;
            final long start = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-12-12T00:00:00.000000Z");

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final long viewStart = timestampType.getDriver().fromMicros(start);
            // Create first and last mat view before all others to verify timer list sort logic.
            createNthTimerMatView(timestampType.getDriver(), viewStart, 0);
            createNthTimerMatView(timestampType.getDriver(), viewStart, (views - 1));
            for (int i = 1; i < views - 1; i++) {
                createNthTimerMatView(timestampType.getDriver(), viewStart, i);
            }

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = start;
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            for (int i = 0; i < views; i++) {
                drainMatViewTimerQueue(timerJob);
                drainQueues();

                assertQuery("price_1h_" + i + " order by sym")
                        .expectSize()
                        .noLeakCheck()
                        .returns(replaceExpectedTimestamp(
                                """
                                        sym\tprice\tts
                                        gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                        gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                        """));

                currentMicros += Micros.SECOND_MICROS;
            }

            // Drop all mat views. All timers should be removed as well.
            dropNthTimerMatView(views - 1);
            dropNthTimerMatView(0);
            for (int i = 1; i < views - 1; i++) {
                dropNthTimerMatView(i);
            }

            currentMicros += Micros.DAY_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("select count() from materialized_views")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testMatViewTableRename() throws Exception {
        // Mat views may not support renames via SQL, but the table can be renamed
        // during replication from a temp name, so the renaming has to be supported on storage level
        assertMemoryLeak(() -> {
            currentMicros = MicrosTimestampDriver.floor("2024-10-24T17:22:09.842574Z");

            // create base table and insert data
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            // test that attempt to rename a mat view which has not been created/registered yet, throws CairoException
            // this is a valid use case during replication, sometimes registering a mat view is in a race with renaming
            // it from its temp name to its real name
            final TableToken noMatViewToken = new TableToken("price_1h_temp", "price_1h~2", null, 2, TableToken.Type.MAT_VIEW, true, false, false, false);
            final TableToken noUpdatedToken = noMatViewToken.renamed("price_1h");

            try {
                engine.applyTableRename(noMatViewToken, noUpdatedToken);
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "materialized view has not been registered yet [name=price_1h]");
            }

            // now create the mat view, and check that it exists
            createMatView("price_1h_temp", "select sym, last(price) as price, ts from base_price sample by 1h");
            drainQueues();

            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h_temp\timmediate\tbase_price\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t\t1\t1
                            """);

            // rename the mat view from its temp name to its real name, and check that it worked
            TableToken matViewToken = engine.verifyTableName("price_1h_temp");
            TableToken updatedToken = matViewToken.renamed("price_1h");

            engine.applyTableRename(matViewToken, updatedToken);

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t\t1\t1
                            """);

            // insert more data into the base table, and check that the mat view is updated
            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1, '2024-09-10T12:02')" +
                            ",('jpyusd', 1, '2024-09-10T12:02')" +
                            ",('gbpusd', 1, '2024-09-10T13:02')"
            );
            drainQueues();

            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.0\t2024-09-10T12:00:00.000000Z
                            jpyusd\t1.0\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.0\t2024-09-10T13:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testMinRefreshInterval() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  sym symbol, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2023-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2023-09-10T12:01')" +
                            ",('jpyusd', 103.21, '2023-09-10T12:01')" +
                            ",('jpyusd', 103.22, '2023-09-10T12:01')"
            );
            drainWalQueue();

            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1s;"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.000000Z");
            drainQueues();

            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2023-09-10T12:00')" +
                            ",('jpyusd', 103.21, '2023-09-10T12:00')"
            );
            drainQueues();

            // We've only inserted '2023-09-10T12:00' timestamps, so only this second should be refreshed
            // and inserted in the last transaction.
            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            try (
                    Path path = new Path();
                    TableReader viewReader = engine.getReader(viewToken);
                    WalTxnRangeLoader txnRangeLoader = new WalTxnRangeLoader(configuration)
            ) {
                final LongList intervals = new LongList();
                final long seqTxn = viewReader.getSeqTxn();
                txnRangeLoader.load(engine, path, viewToken, intervals, seqTxn - 1, seqTxn);
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(parseFloorPartialTimestamp("2023-09-10T12:00:00.000000Z"), intervals.getQuick(0));
                Assert.assertEquals(parseFloorPartialTimestamp("2023-09-10T12:00:00.999999Z"), intervals.getQuick(1));
            }

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, refresh_period_hi, " + txnColumns() + ", " +
                    "period_length, period_length_unit, refresh_limit, refresh_limit_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_period_hi\trefresh_base_table_txn\tbase_table_txn\tperiod_length\tperiod_length_unit\trefresh_limit\trefresh_limit_unit
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.000000Z\t2024-01-01T01:01:01.000000Z\tvalid\t\t2\t2\t0\t\t0\t
                            """);
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2023-09-10T12:00:00.000000Z
                            gbpusd\t1.323\t2023-09-10T12:01:00.000000Z
                            jpyusd\t103.21\t2023-09-10T12:00:00.000000Z
                            jpyusd\t103.22\t2023-09-10T12:01:00.000000Z
                            """);
        });
    }

    @Test
    public void testNoOpIncrementalPeriodRefreshDoesNotCommitWal() throws Exception {
        // A period mat view bypasses the "non-period view is up-to-date" early-out, so an
        // incremental refresh that finds no new data and no newly complete period still reaches
        // the no-rows commit path. It must not write a no-op replace-range WAL transaction when
        // neither the base txn watermark nor the period hi advances - otherwise a base table apply
        // backlog can make the refresh loop emit millions of such transactions.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh immediate period (length 1d) as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '1999-12-31T09:01')" +
                            ",('gbpusd', 1.321, '2000-01-01T13:02')"
            );
            drainWalQueue();

            // First refresh: the 1999-12-31 period is complete, so the view refreshes and its
            // watermark (base txn + period hi) advances.
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    """));

            // Snapshot the view's WAL transactions. We only look at sequencerTxn to stay
            // independent of the randomized base table timestamp type and rows-per-query estimate.
            final String walTxnsSql = "select sequencerTxn from wal_transactions('price_1h')";
            printSql(walTxnsSql);
            final String walTxnsBefore = sink.toString();

            // No new base data and the second period (2000-01-01) hasn't completed yet, so this
            // incremental refresh advances neither the base txn watermark nor the period hi.
            currentMicros = parseFloorPartialTimestamp("2000-01-01T23:59:59.999999Z");
            execute("refresh materialized view price_1h incremental");
            drainQueues();

            // The view data is unchanged...
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    """));
            assertQuery("select view_status, last_refresh_start_timestamp <= last_refresh_finish_timestamp as refresh_finished " +
                    "from materialized_views where view_name = 'price_1h'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_status\trefresh_finished
                            valid\ttrue
                            """);
            // ...and, crucially, no new (no-op) WAL transaction was committed.
            assertQuery(walTxnsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(walTxnsBefore);
        });
    }

    @Test
    public void testNoOpIncrementalRefreshDoesNotCommitWal() throws Exception {
        // A non-period no-op incremental refresh must write no WAL transaction. Today the
        // refreshIncremental0 early-out (getPeriodLength() == 0 && fromBaseTxn == toBaseTxn)
        // short-circuits before insertAsSelect, so this pins the observable behavior rather than the
        // guard itself: a future refactor removing the early-out can't silently reintroduce no-op WAL
        // commits for non-period views (see testNoOpIncrementalPeriodRefreshDoesNotCommitWal for the
        // period path that does reach the guard).
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh immediate as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '1999-12-31T09:01')" +
                            ",('eurusd', 1.100, '2000-01-01T13:02')"
            );

            // First refresh: picks up both rows, watermark advances.
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    eurusd\t1.1\t2000-01-01T00:00:00.000000Z
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    """));

            // Snapshot the view's WAL transactions. Project only sequencerTxn to stay independent of
            // the randomized base table timestamp type and rows-per-query estimate.
            final String walTxnsSql = "select sequencerTxn from wal_transactions('price_1h')";
            printSql(walTxnsSql);
            final String walTxnsBefore = sink.toString();

            // No new base data, so this incremental refresh is a no-op.
            execute("refresh materialized view price_1h incremental");
            drainQueues();

            // The view data is unchanged...
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    eurusd\t1.1\t2000-01-01T00:00:00.000000Z
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    """));
            assertQuery("select view_status, last_refresh_start_timestamp <= last_refresh_finish_timestamp as refresh_finished " +
                    "from materialized_views where view_name = 'price_1h'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_status\trefresh_finished
                            valid\ttrue
                            """);
            // ...and no new WAL transaction was committed.
            assertQuery(walTxnsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(walTxnsBefore);
        });
    }

    @Test
    public void testNotBetweenInViewQueryKeepsRefreshRange() throws Exception {
        // The view query's own NOT BETWEEN on the base designated timestamp excludes one hour,
        // while every refresh still reads the rest of its refresh range.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView(
                    "select sym, last(price) as price, ts from base_price " +
                            "where ts not between '2024-09-10T12:00' and '2024-09-10T12:59' sample by 1h"
            );

            execute(
                    """
                            insert into base_price values
                            ('gbpusd', 1.320, '2024-09-10T12:01'),
                            ('gbpusd', 1.323, '2024-09-10T12:02'),
                            ('jpyusd', 103.21, '2024-09-10T12:02'),
                            ('gbpusd', 1.321, '2024-09-10T13:02')"""
            );
            drainQueues();

            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                            """));

            execute(
                    """
                            insert into base_price values
                            ('gbpusd', 1.500, '2024-09-10T12:30'),
                            ('jpyusd', 103.27, '2024-09-10T14:05')"""
            );
            drainQueues();

            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.27\t2024-09-10T14:00:00.000000Z
                    """;
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("refresh materialized view price_1h full");
            drainQueues();

            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testOrderByNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base (sym varchar, price double, v int, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
                            .replace("#TIMESTAMP", timestampType.getTypeName())
            );
            execute("insert into base values ('a', 1.0, 1, '2024-01-01T01:00'), ('b', 2.0, 2, '2024-01-02T01:00')");
            drainWalQueue();
            execute("create materialized view by_first as (select ts, sum(price) sv from base sample by 1d order by ts nulls first) partition by DAY");
            drainWalAndMatViewQueues();
            assertQuery("select view_status from materialized_views() where view_name = 'by_first'")
                    .noLeakCheck().noRandomAccess().returns("view_status\nvalid\n");
            execute("insert into base values ('c', 3.0, 3, '2024-01-03T01:00')");
            drainWalAndMatViewQueues();
            assertQuery("select view_status from materialized_views() where view_name = 'by_first'")
                    .noLeakCheck().noRandomAccess().returns("view_status\nvalid\n");
            assertQuery("select count() from by_first")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");

            // the sort takes the designated timestamp away from the query; refresh fills the view's timestamp from the
            // query column of its name
            execute("create materialized view by_last as (select ts, sum(price) sv from base sample by 1d order by ts nulls last) partition by DAY");
            drainWalAndMatViewQueues();
            execute("insert into base values ('d', 4.0, 4, '2024-01-03T02:00')");
            drainWalAndMatViewQueues();
            assertQuery("select view_name, view_status, invalidation_reason from materialized_views() order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            by_first\tvalid\t
                            by_last\tvalid\t
                            """);
            assertQuery("select sv from by_last")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sv
                            1.0
                            2.0
                            7.0
                            """);
            assertSqlCursors("by_first", "by_last");
        });
    }

    @Test
    public void testPeriodMatViewSmoke() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh immediate period (length 4h) as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2000-01-01T02:01')" +
                            ",('gbpusd', 1.323, '2000-01-01T04:02')" +
                            ",('jpyusd', 103.21, '2000-01-01T02:02')" +
                            ",('gbpusd', 1.321, '2000-01-01T04:02')" +
                            ",('jpyusd', 103.21, '2000-01-02T01:00')" +
                            ",('gbpusd', 1.321, '2000-01-02T01:00')"
            );

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            // no refresh should happen as the first period hasn't finished
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + ", refresh_period_hi, timer_time_zone, timer_start, " +
                    "timer_interval, timer_interval_unit, period_length, period_length_unit, period_delay, period_delay_unit " +
                    "from materialized_views";
            // no base row lies before 00:00, but the refresh still records the end of the last complete period
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_period_hi\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\timmediate\tbase_price\t2000-01-01T00:00:00.000000Z\t2000-01-01T00:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1\t2000-01-01T00:00:00.000000Z\t\t2000-01-01T00:00:00.000000Z\t0\t\t4\tHOUR\t0\t
                            """);

            // the first period still hasn't finished
            currentMicros = parseFloorPartialTimestamp("2000-01-01T03:59:59.999999Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            // the first period has finished
            currentMicros = parseFloorPartialTimestamp("2000-01-01T04:00:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t2000-01-01T02:00:00.000000Z
                                    jpyusd\t103.21\t2000-01-01T02:00:00.000000Z
                                    """));

            // let's insert some rows for the first period as well as for the incomplete one
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.323, '2000-01-01T03:01')" +
                            ",('jpyusd', 103.29, '2000-01-01T03:02')" +
                            ",('gbpusd', 1.322, '2000-01-01T05:00')" +
                            ",('jpyusd', 103.23, '2000-01-02T05:01')"
            );

            // only the rows for the first period should be reflected in the view
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t2000-01-01T02:00:00.000000Z
                                    gbpusd\t1.323\t2000-01-01T03:00:00.000000Z
                                    jpyusd\t103.21\t2000-01-01T02:00:00.000000Z
                                    jpyusd\t103.29\t2000-01-01T03:00:00.000000Z
                                    """));

            // all periods have finished, so expect everything to be reflected
            currentMicros = parseFloorPartialTimestamp("2000-01-03T00:00:00.000000Z");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final String finalExpected = replaceExpectedTimestamp("""
                    sym\tprice\tts
                    gbpusd\t1.32\t2000-01-01T02:00:00.000000Z
                    gbpusd\t1.323\t2000-01-01T03:00:00.000000Z
                    gbpusd\t1.321\t2000-01-01T04:00:00.000000Z
                    gbpusd\t1.322\t2000-01-01T05:00:00.000000Z
                    gbpusd\t1.321\t2000-01-02T01:00:00.000000Z
                    jpyusd\t103.21\t2000-01-01T02:00:00.000000Z
                    jpyusd\t103.29\t2000-01-01T03:00:00.000000Z
                    jpyusd\t103.21\t2000-01-02T01:00:00.000000Z
                    jpyusd\t103.23\t2000-01-02T05:00:00.000000Z
                    """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(finalExpected);

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_period_hi\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\timmediate\tbase_price\t2000-01-03T00:00:00.000000Z\t2000-01-03T00:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t2\t2\t2000-01-03T00:00:00.000000Z\t\t2000-01-01T00:00:00.000000Z\t0\t\t4\tHOUR\t0\t
                            """);

            // insert some rows in the current incomplete period
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.424, '2000-01-03T01:02')" +
                            ",('jpyusd', 104.31, '2000-01-03T01:03')"
            );
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // no rows should be inserted into the view, yet the last refresh txn
            // should be bumped to let WalPurgeJob do its job
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(finalExpected);

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn\trefresh_period_hi\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\timmediate\tbase_price\t2000-01-03T00:00:00.000000Z\t2000-01-03T00:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t3\t3\t2000-01-03T00:00:00.000000Z\t\t2000-01-01T00:00:00.000000Z\t0\t\t4\tHOUR\t0\t
                            """);
        });
    }

    @Test
    public void testPeriodRangeRefreshIsIgnoredPriorToInitialRefresh() throws Exception {
        // Here, we're reproducing a scenario when a period range refresh was issued concurrently
        // with writes to the base table (or base view) for an immediate period view. In such a case,
        // the range refresh should be ignored or, otherwise, if later on the base table gets any range
        // replace txns that deletes some rows, the subsequent initial refresh may leave some dangling
        // deleted rows in the view since it only considers min/max timestamps from the table reader.
        assertMemoryLeak(() -> {
            execute("create table x (i int, ts timestamp) timestamp(ts) partition by DAY WAL");
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            execute(
                    "create materialized view x_10s refresh immediate deferred period (sample by interval) as " +
                            "select max(i) as max_i, ts from x sample by 10s"
            );

            // create timer job and make sure to finish the initial period
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            currentMicros += 10 * Micros.SECOND_MICROS;
            drainMatViewTimerQueue(timerJob);

            // at this point, we should have a pending range refresh message in the task queue
            final Queue<MatViewRefreshTask> taskQueue = ((MatViewStateStoreImpl) engine.getMatViewStateStore()).getTaskQueue();
            final MatViewRefreshTask periodRangeTask = new MatViewRefreshTask();
            Assert.assertTrue(taskQueue.tryDequeue(periodRangeTask));
            Assert.assertFalse(taskQueue.tryDequeue(new MatViewRefreshTask()));

            // insert a row to be later deleted
            execute("insert into x values (1, '2000-01-01T00:00:00.000000Z')");
            drainWalQueue();

            // now, there should be a pending incremental refresh task in the queue; let's save it for later
            final MatViewRefreshTask incrementalTask = new MatViewRefreshTask();
            Assert.assertTrue(taskQueue.tryDequeue(incrementalTask));
            Assert.assertFalse(taskQueue.tryDequeue(new MatViewRefreshTask()));

            // let's add back the period range refresh task and run the refresh job
            taskQueue.enqueue(periodRangeTask);
            drainWalAndMatViewQueues();
            Assert.assertFalse(taskQueue.tryDequeue(new MatViewRefreshTask()));

            // insert a row in a range replace txn; the txn will delete the above row
            final TableToken baseTableToken = engine.getTableTokenIfExists("x");
            Assert.assertNotNull(baseTableToken);
            try (WalWriter walWriter = engine.getWalWriter(baseTableToken)) {
                final TableWriter.Row row = walWriter.newRow(parseFloorPartialTimestamp("2000-01-01T00:00:10.000000Z"));
                row.putInt(0, 2);
                row.append();
                walWriter.commitWithParams(
                        parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z"),
                        parseFloorPartialTimestamp("2000-01-01T00:00:20.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();

            // there should be no new tasks in the queue since they're deduplicated
            Assert.assertFalse(taskQueue.tryDequeue(new MatViewRefreshTask()));

            // finally, add back the incremental refresh task and run the refresh job
            taskQueue.enqueue(incrementalTask);
            currentMicros += 10 * Micros.SECOND_MICROS;
            drainWalAndMatViewQueues();
            Assert.assertFalse(taskQueue.tryDequeue(new MatViewRefreshTask()));

            // verify mat view rows: the 00:00:00 bucket must not be present in the view
            assertQuery("x_10s")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            max_i\tts
                            2\t2000-01-01T00:00:10.000000Z
                            """);
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            x_10s\tx\tvalid\t
                            """);
        });
    }

    @Test
    public void testQueryError() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "true");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price where npe() sample by 1h");

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\t[-1]: unexpected reduce error
                            """);
        });
    }

    @Test
    public void testQueryError2() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table x (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create table y (sym varchar)");
            execute("insert into x values ('foo', 3, 42, '2024-09-10T12:01')");

            execute(
                    "create materialized view x_1h with base x as ( " +
                            "  select x.sym, last(x.price) as price, x.ts from x join y on (sym) sample by 1h " +
                            ") partition by week"
            );

            execute("drop table y");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            x_1h\tx\tinvalid\t[58]: table does not exist [table=y]
                            """);
        });
    }

    @Test
    public void testQueryTimestampMixedWithAggregates() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL;");
            execute("INSERT INTO x VALUES ('2010-01-01T01'),('2010-01-01T01'),('2020-01-01T01'),('2030-01-01T01');");
            drainWalQueue();

            execute(
                    """
                            CREATE MATERIALIZED VIEW x_view AS
                            SELECT ts, count()::double / datediff('h', ts, dateadd('d', 1, ts, 'Europe/Copenhagen')) AS Coverage
                            FROM 'x'
                            SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Copenhagen';
                            """
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.000000Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_status, refresh_period_hi, " + txnColumns() + ", " +
                    "period_length, period_length_unit, refresh_limit, refresh_limit_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\trefresh_period_hi\trefresh_base_table_txn\tbase_table_txn\tperiod_length\tperiod_length_unit\trefresh_limit\trefresh_limit_unit
                            x_view\timmediate\tx\t2024-01-01T01:01:01.000000Z\t2024-01-01T01:01:01.000000Z\tvalid\t\t1\t1\t0\t\t0\t
                            """);
            assertQuery("x_view")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            ts\tCoverage
                            2009-12-31T23:00:00.000000Z\t0.08333333333333333
                            2019-12-31T23:00:00.000000Z\t0.041666666666666664
                            2029-12-31T23:00:00.000000Z\t0.041666666666666664
                            """);
        });
    }

    @Test
    public void testQueryWithCte() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table exchanges (" +
                            " uid symbol, amount double, ts #TIMESTAMP " +
                            ") timestamp(ts) partition by day wal;"
            );
            executeWithRewriteTimestamp("create table aux_start_date (ts #TIMESTAMP);");

            execute(
                    "insert into exchanges values('foo', 1.320, '2024-09-10T12:01')" +
                            ",('foo', 1.323, '2024-09-10T12:02')" +
                            ",('bar', 103.21, '2024-09-10T12:02')" +
                            ",('foo', 1.321, '2024-09-10T13:02')"
            );
            execute("insert into aux_start_date values('2024-09-10')");
            drainQueues();

            final String expected = """
                    ts\tuid\tamount
                    2020-01-01T00:00:00.000000Z\tbar\t103.21
                    2020-01-01T00:00:00.000000Z\tfoo\t1.321
                    """;
            final String viewSql = "with starting_point as ( " +
                    "  select ts from aux_start_date " +
                    "  union " +
                    "  select '2024-09-10' " +
                    "), " +
                    "latest_query as ( " +
                    "  select * " +
                    "  from exchanges " +
                    "  where ts >= (select min(ts) from starting_point) " +
                    "  latest on ts partition by uid " +
                    ") " +
                    "select ts, uid, first(amount) as amount " +
                    "from latest_query " +
                    "sample by 10y";
            assertQuery(viewSql)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            execute("create materialized view exchanges_10y as (" + viewSql + ") partition by year");
            drainQueues();

            assertQuery("exchanges_10y")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testQueryWithPopulatedSymbolSelfUnion() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table x (s symbol, ts #TIMESTAMP) timestamp(ts) partition by day wal"
            );
            execute(
                    "create materialized view x_1d with base x as (" +
                            "  select s, count() c, ts" +
                            "  from (" +
                            "    select s, ts from x" +
                            "    union all" +
                            "    select s, ts from x" +
                            "  ) timestamp(ts)" +
                            "  sample by 1d" +
                            ") partition by month"
            );

            // Create the view against an empty base, then drive its incremental refresh
            // with SYMBOL values and NULL. UNION ALL contributes each base row twice.
            execute(
                    "insert into x values" +
                            " ('a', '2024-01-01T00:01')," +
                            " (NULL, '2024-01-01T00:02')," +
                            " ('b', '2024-01-01T00:03')," +
                            " ('a', '2024-01-01T00:04')"
            );
            drainWalAndMatViewQueues();

            assertQuery("select s, c from x_1d where s is not null order by s")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\tc\na\t4\nb\t2\n");
            assertQuery("select s, c from x_1d where s is null")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\tc\n\t2\n");
        });
    }

    @Test
    public void testRangeRefresh() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table x ( " +
                            "sym varchar, price double, ts #TIMESTAMP " +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create table y (sym varchar)");

            execute(
                    "create materialized view x_1h with base x as " +
                            "select x.sym, last(x.price) as price, x.ts " +
                            "from x join y on (sym) " +
                            "sample by 1h"
            );

            final String insertOlderRows = "insert into x values ('gbpusd', 1.320, '2024-09-09T12:01')" +
                    ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                    ",('jpyusd', 103.21, '2024-09-11T12:02')" +
                    ",('gbpusd', 1.321, '2024-09-12T13:02')";
            execute(insertOlderRows);
            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            drainQueues();
            assertQuery("x_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            x_1h\timmediate\tx\tvalid\t\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\t1\t1
                            """);

            // Insert data into y. Range refresh should aggregate rows within the interval only.
            execute("insert into y values ('gbpusd'),('jpyusd')");
            execute("refresh materialized view x_1h range from '2024-09-10T12:02' to '2024-09-11T12:02'");
            drainQueues();
            assertQuery("x_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-11T12:00:00.000000Z
                                    """));
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            x_1h\timmediate\tx\tvalid\t\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\t1\t1
                            """);

            // Insert a row with newer timestamp. This time incremental refresh should only aggregate the new row.
            execute("insert into x (sym, price, ts) values ('gbpusd', 1.320, '2024-09-13T13:13');");
            drainQueues();
            final String expected = "sym\tprice\tts\n" +
                    "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                    "gbpusd\t1.32\t2024-09-13T13:00:00.000000Z\n" + // newer timestamp
                    "jpyusd\t103.21\t2024-09-11T12:00:00.000000Z\n";
            assertQuery("x_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            x_1h\timmediate\tx\tvalid\t\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\t2\t2
                            """);

            // Make the view invalid: a base rename invalidates it, and renaming the base back keeps it invalid.
            // Range refresh on an invalid view fails at the view name and changes nothing. Each rename is a base
            // transaction, so the base reaches txn 6: two inserts, two renames, the truncate and the insert.
            execute("rename table x to x_tmp;");
            execute("rename table x_tmp to x;");
            drainQueues();
            execute("truncate table x;");
            execute(insertOlderRows);
            drainQueues();
            assertExceptionNoLeakCheck(
                    "refresh materialized view x_1h range from '2024-09-10T12:02' to '2024-09-11T12:02';",
                    26,
                    "materialized view is invalid, run REFRESH MATERIALIZED VIEW x_1h RESUME first [reason=table rename operation]"
            );
            drainQueues();
            assertQuery("x_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            x_1h\timmediate\tx\tinvalid\ttable rename operation\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\t2\t6
                            """);
        });
    }

    @Test
    public void testRangeRefreshAfterBaseColumnAddAndNotBetweenQuery() throws Exception {
        // ADD COLUMN on the base table makes the cached refresh query stale, so the RANGE refresh
        // compiles the view query again, on a pooled compiler that has analyzed a NOT BETWEEN on
        // the designated timestamp. The refresh must read only its range: rows outside it break
        // the view's WAL commit, and WAL apply then suspends the view.
        assertMemoryLeak(() -> {
            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """;
            createBasePriceWithRows();
            createMatView(PRICE_1H_SQL);
            drainQueues();
            assertPrice1hRows(expected);

            execute("alter table base_price add column extra int");
            drainQueues();
            runNotBetweenQueries();

            execute("refresh materialized view price_1h range from '2024-09-10T12:00' to '2024-09-10T12:59'");
            drainQueues();
            assertPrice1hRows(expected);

            // A completed RANGE refresh reports its status only after the next refresh, so the
            // follow-up incremental refresh checks that the view's WAL still applies.
            execute("insert into base_price values ('jpyusd', 103.27, '2024-09-10T14:05', 1)");
            drainQueues();

            assertQuery("select suspended from wal_tables() where name = 'price_1h'")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("suspended\nfalse\n");
            assertPrice1hValid();
            assertPrice1hRows("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.27\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRangeRefreshIgnoresRefreshLimitHours() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price ( " +
                            "sym varchar, price double, ts #TIMESTAMP " +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price values ('gbpusd', 1.320, '2024-09-09T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-11T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-12T13:02')"
            );
            currentMicros = parseFloorPartialTimestamp("2024-09-13T00:00:00.000000Z");
            drainQueues();
            final String ogExpected = replaceExpectedTimestamp("""
                    sym\tprice\tts
                    gbpusd\t1.32\t2024-09-09T12:00:00.000000Z
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-12T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-11T12:00:00.000000Z
                    """);
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(ogExpected);
            final String matViewsSql = "select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\tvalid\t\t2024-09-13T00:00:00.000000Z\t2024-09-13T00:00:00.000000Z\t1\t1
                            """);

            execute("alter materialized view price_1h set refresh limit 8h;");

            // Insert rows with older timestamps. They should be ignored due to the refresh limit.
            execute(
                    "insert into base_price values ('gbpusd', 2.431, '2024-09-09T00:01')" +
                            ",('jpyusd', 214.32, '2024-09-11T00:02')"
            );
            drainQueues();
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(ogExpected);
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\tvalid\t\t2024-09-13T00:00:00.000000Z\t2024-09-13T00:00:00.000000Z\t2\t2
                            """);

            // Run range refresh. The newly inserted rows should now be reflected in the mat view.
            execute("refresh materialized view price_1h range from '2024-09-09' to '2024-09-12';");
            drainQueues();
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            "sym\tprice\tts\n" +
                                    "gbpusd\t2.431\t2024-09-09T00:00:00.000000Z\n" + // new row
                                    "gbpusd\t1.32\t2024-09-09T12:00:00.000000Z\n" +
                                    "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                                    "gbpusd\t1.321\t2024-09-12T13:00:00.000000Z\n" +
                                    "jpyusd\t214.32\t2024-09-11T00:00:00.000000Z\n" + // new row
                                    "jpyusd\t103.21\t2024-09-11T12:00:00.000000Z\n"));
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\tvalid\t\t2024-09-13T00:00:00.000000Z\t2024-09-13T00:00:00.000000Z\t2\t2
                            """);
        });
    }

    @Test
    public void testRangeRefreshIgnoresRefreshLimitMonths() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price ( " +
                            "sym varchar, price double, ts #TIMESTAMP " +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price values ('gbpusd', 1.320, '2024-09-09T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-11T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-12T13:02')"
            );
            currentMicros = parseFloorPartialTimestamp("2024-09-13T00:00:00.000000Z");
            drainQueues();
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t2024-09-09T12:00:00.000000Z
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-12T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-11T12:00:00.000000Z
                                    """));
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\tvalid\t\t2024-09-13T00:00:00.000000Z\t2024-09-13T00:00:00.000000Z\t1\t1
                            """);

            execute("alter materialized view price_1h set refresh limit 1M;");

            // Insert rows with older and newer timestamps. The older rows should be ignored due to the refresh limit.
            execute(
                    "insert into base_price values ('gbpusd', 2.431, '2024-08-01T00:01')" +
                            ",('jpyusd', 214.32, '2024-08-01T00:02')" +
                            ",('gbpusd', 2.432, '2024-09-12T01:01')" +
                            ",('jpyusd', 214.32, '2024-09-12T01:02')"
            );
            drainQueues();
            assertQuery(// newer row
                    "price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            "sym\tprice\tts\n" +
                                    "gbpusd\t1.32\t2024-09-09T12:00:00.000000Z\n" +
                                    "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                                    "gbpusd\t2.432\t2024-09-12T01:00:00.000000Z\n" + // newer row
                                    "gbpusd\t1.321\t2024-09-12T13:00:00.000000Z\n" +
                                    "jpyusd\t103.21\t2024-09-11T12:00:00.000000Z\n" +
                                    "jpyusd\t214.32\t2024-09-12T01:00:00.000000Z\n"));
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\tvalid\t\t2024-09-13T00:00:00.000000Z\t2024-09-13T00:00:00.000000Z\t2\t2
                            """);

            // Run range refresh. The older rows should now be reflected in the mat view.
            execute("refresh materialized view price_1h range from '2024-08-01' to '2024-09-12';");
            drainQueues();
            assertQuery("price_1h order by sym, ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            "sym\tprice\tts\n" +
                                    "gbpusd\t2.431\t2024-08-01T00:00:00.000000Z\n" + // older row
                                    "gbpusd\t1.32\t2024-09-09T12:00:00.000000Z\n" +
                                    "gbpusd\t1.323\t2024-09-10T12:00:00.000000Z\n" +
                                    "gbpusd\t2.432\t2024-09-12T01:00:00.000000Z\n" +
                                    "gbpusd\t1.321\t2024-09-12T13:00:00.000000Z\n" +
                                    "jpyusd\t214.32\t2024-08-01T00:00:00.000000Z\n" + // older row
                                    "jpyusd\t103.21\t2024-09-11T12:00:00.000000Z\n" +
                                    "jpyusd\t214.32\t2024-09-12T01:00:00.000000Z\n"));
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason, " +
                    "last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\tvalid\t\t2024-09-13T00:00:00.000000Z\t2024-09-13T00:00:00.000000Z\t2\t2
                            """);
        });
    }

    @Test
    public void testRecursiveInvalidation() throws Exception {
        assertMemoryLeak(() -> {
            long startTs = timestampType.getDriver().parseFloorLiteral("2025-02-18T00:00:00.000000Z");
            long step = timestampType.getDriver().fromMicros(100000000L);
            final int N = 100;

            String tableName = "base";
            String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b',null) s, ";
            execute(createTableSql(tableName, columns, null, startTs, step, N));
            drainQueues();

            String view1Name = "v1_base";
            String view1Query = "select k, s, first(lat) lat, last(lon) lon from " + tableName + " sample by 1h";
            createMatView(view1Name, view1Query);
            drainQueues();

            String view2Name = "v2_v1";
            String view2Query = "select k, s, first(lat) lat, last(lon) lon from " + view1Name + " sample by 2h";
            createMatView(view2Name, view2Query);
            drainQueues();

            String view3Name = "v3_v1";
            String view3Query = "select k, s, first(lat) lat, last(lon) lon from " + view1Name + " sample by 2h";
            createMatView(view3Name, view3Query);
            drainQueues();

            String view4Name = "v4_v3";
            String view4Query = "select k, s, first(lat) lat, last(lon) lon from " + view3Name + " sample by 4h";
            createMatView(view4Name, view4Query);

            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason
                            v1_base\timmediate\tbase\tvalid\t
                            v2_v1\timmediate\tv1_base\tvalid\t
                            v3_v1\timmediate\tv1_base\tvalid\t
                            v4_v3\timmediate\tv3_v1\tvalid\t
                            """);

            execute("truncate table " + tableName);
            long ts = timestampType.getDriver().parseFloorLiteral("2025-05-17T00:00:00.000000Z");
            execute("insert into " + tableName + " " + generateSelectSql(columns, ts, step, N, N));

            drainQueues();

            // A base TRUNCATE invalidates no view: the chain keeps its rows and follows the rows written after it.
            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason
                            v1_base\timmediate\tbase\tvalid\t
                            v2_v1\timmediate\tv1_base\tvalid\t
                            v3_v1\timmediate\tv1_base\tvalid\t
                            v4_v3\timmediate\tv3_v1\tvalid\t
                            """);

            // Neither does a parent FULL refresh, which truncates the parent before it rebuilds it.
            execute("refresh materialized view " + view1Name + " full");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason
                            v1_base\timmediate\tbase\tvalid\t
                            v2_v1\timmediate\tv1_base\tvalid\t
                            v3_v1\timmediate\tv1_base\tvalid\t
                            v4_v3\timmediate\tv3_v1\tvalid\t
                            """);

            // Refresh the rest
            execute("refresh materialized view " + view2Name + " full");
            drainQueues();
            execute("refresh materialized view " + view3Name + " full");
            drainQueues();
            execute("refresh materialized view " + view4Name + " full");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason
                            v1_base\timmediate\tbase\tvalid\t
                            v2_v1\timmediate\tv1_base\tvalid\t
                            v3_v1\timmediate\tv1_base\tvalid\t
                            v4_v3\timmediate\tv3_v1\tvalid\t
                            """);
        });
    }

    @Test
    public void testRecursiveInvalidationOnDropMatView() throws Exception {
        assertMemoryLeak(() -> {
            long startTs = timestampType.getDriver().parseFloorLiteral("2025-02-18T00:00:00.000000Z");
            long step = timestampType.getDriver().fromMicros(10L);
            final int N = 100;

            String tableName = "base";
            String columns = " rnd_double(1)*180 lat, rnd_double(1)*180 lon, rnd_symbol('a','b',null) s, ";
            execute(createTableSql(tableName, columns, null, startTs, step, N));
            drainQueues();

            String view1Name = "v1_base";
            String view1Query = "select k, s, first(lat) lat, last(lon) lon from " + tableName + " sample by 1h";
            createMatView(view1Name, view1Query);
            drainQueues();

            String view2Name = "v2_v1";
            String view2Query = "select k, s, first(lat) lat, last(lon) lon from " + view1Name + " sample by 2h";
            createMatView(view2Name, view2Query);
            drainQueues();

            String view3Name = "v3_v1";
            String view3Query = "select k, s, first(lat) lat, last(lon) lon from " + view1Name + " sample by 2h";
            createMatView(view3Name, view3Query);
            drainQueues();

            String view4Name = "v4_v3";
            String view4Query = "select k, s, first(lat) lat, last(lon) lon from " + view3Name + " sample by 4h";
            createMatView(view4Name, view4Query);

            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason
                            v1_base\timmediate\tbase\tvalid\t
                            v2_v1\timmediate\tv1_base\tvalid\t
                            v3_v1\timmediate\tv1_base\tvalid\t
                            v4_v3\timmediate\tv3_v1\tvalid\t
                            """);

            execute("drop materialized view v1_base");

            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason
                            v2_v1\timmediate\tv1_base\tinvalid\tbase table is dropped or renamed
                            v3_v1\timmediate\tv1_base\tinvalid\tbase table is dropped or renamed
                            v4_v3\timmediate\tv3_v1\tvalid\t
                            """);
        });
    }

    @Test
    public void testRecursiveInvalidationOnFailedRefresh() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "true");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("price_1h", "select sym, last(price) as price, ts from base_price where npe() sample by 1h");
            createMatView("price_1d", "select sym, last(price) as price, ts from price_1h sample by 1d");
            createMatView("price_1d_2", "select sym, last(price) as price, ts from price_1h sample by 1d");
            createMatView("price_1w", "select sym, last(price) as price, ts from price_1d sample by 1w");

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tview_status\tinvalidation_reason
                            price_1d\timmediate\tprice_1h\tvalid\t
                            price_1d_2\timmediate\tprice_1h\tvalid\t
                            price_1h\timmediate\tbase_price\tinvalid\t[-1]: unexpected reduce error
                            price_1w\timmediate\tprice_1d\tvalid\t
                            """);
        });
    }

    @Test
    public void testRefreshExecutionContextBansWrongInsertions() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table x (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            executeWithRewriteTimestamp(
                    "create table y (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final MatViewRefreshSqlExecutionContext refreshExecutionContext = new MatViewRefreshSqlExecutionContext(engine, 0);

            try (TableReader baseReader = engine.getReader("x")) {
                refreshExecutionContext.of(baseReader);

                // Base table writes should be permitted.
                engine.execute("insert into x values('gbpusd', 1.320, '2024-09-10T12:01')", refreshExecutionContext);
                // Everything else should be banned.
                try {
                    engine.execute("insert into y values('gbpusd', 1.320, '2024-09-10T12:01')", refreshExecutionContext);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Write permission denied");
                }
            }
        });
    }

    @Test
    public void testRefreshExecutionContextForPrincipalKeepsViewScopedInsert() throws Exception {
        // forPrincipal must NOT downgrade the mat view refresh context to a plain read-only context: its
        // newPrincipalContext override returns this, so the view-scoped authorizeInsert (which lets writes
        // through to the view's own table) survives the per-principal derivation. A plain
        // ReadOnlySecurityContext would deny the view insert too.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table x (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            executeWithRewriteTimestamp(
                    "create table y (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final MatViewRefreshSqlExecutionContext refreshExecutionContext = new MatViewRefreshSqlExecutionContext(engine, 0);

            try (TableReader baseReader = engine.getReader("x")) {
                refreshExecutionContext.of(baseReader);

                final SecurityContext securityContext = refreshExecutionContext.getSecurityContext();
                // forPrincipal returns the very same instance rather than deriving a plain read-only context
                final SecurityContext derived = ((AbstractPrincipalAwareSecurityContext) securityContext).forPrincipal("alice");
                Assert.assertSame(securityContext, derived);

                // the view-scoped allowance survives the derivation: the view's own table stays writable...
                derived.authorizeInsert(baseReader.getTableToken());
                // ...while every other table stays denied (would also be denied by a plain downgrade, but the
                // permitted case above is what proves the override was not dropped)
                try {
                    derived.authorizeInsert(engine.verifyTableName("y"));
                    Assert.fail("expected write to a non-view table to be denied");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Write permission denied");
                }
            }
        });
    }

    @Test
    public void testRefreshIntervalsCachingSmoke() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "5s");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);

            // nothing is cached after a successful refresh
            Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(0, viewState.getRefreshIntervals().size());

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-11T12:01')" +
                            ",('jpyusd', 103.21, '2024-09-11T12:02')"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-12T13:01')" +
                            ",('jpyusd', 103.21, '2024-09-12T13:02')"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-12T03:01')" +
                            ",('jpyusd', 103.21, '2024-09-12T23:02')"
            );
            currentMicros += 6 * Micros.SECOND_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // the newly inserted intervals should be in the cache
            Assert.assertEquals(4, viewState.getRefreshIntervalsBaseTxn());
            final LongList expectedIntervals = new LongList();
            expectedIntervals.add(timestampType.getDriver().parseFloorLiteral("2024-09-11T12:01"), timestampType.getDriver().parseFloorLiteral("2024-09-11T12:02"));
            expectedIntervals.add(timestampType.getDriver().parseFloorLiteral("2024-09-12T03:01"), timestampType.getDriver().parseFloorLiteral("2024-09-12T23:02"));
            TestUtils.assertEquals(expectedIntervals, viewState.getRefreshIntervals());

            // at this point, new rows shouldn't be reflected in the view
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2099-01-01T01:01:01.000000Z\t2099-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t1\t4
                            """);

            // WalPurgeJob should be able to delete WAL segments freely
            final TableToken baseTableToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseTableToken);
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1);
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                // Under the default ADAPTIVE commit mode the base-table WAL purge floor is held back to
                // the last durable epoch (crash recovery re-applies from there). With the test clock
                // frozen no cadence epoch fires, so close the writer to flush a final durable epoch over
                // the applied tail -- exactly as an idle writer's eviction does in production -- before
                // asserting the now-superseded base WAL is reclaimed.
                engine.releaseInactive();
                takeSavePointIfAdaptive(baseTableToken);
                engine.releaseInactiveTableSequencers();
                drainPurgeJob();

                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }

            // the new rows should be reflected in the view after an explicit incremental refresh call
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // nothing is cached after a successful refresh
            Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(0, viewState.getRefreshIntervals().size());

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2099-01-01T01:01:07.000000Z\t2099-01-01T01:01:07.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t4\t4
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    gbpusd\t1.32\t2024-09-11T12:00:00.000000Z
                                    gbpusd\t1.32\t2024-09-12T03:00:00.000000Z
                                    gbpusd\t1.32\t2024-09-12T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-11T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-12T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-12T23:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testRefreshIntervalsCapacity() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        final int capacity = 10;
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_INTERVALS, capacity);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "10s");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T12:01')");

            currentMicros = parseFloorPartialTimestamp("2025-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            for (int i = 0; i < 3 * capacity; i++) {
                execute("insert into base_price(sym, price, ts) values ('gbpusd', " + i + ", (" + i + "*1000000)::timestamp)");
            }

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);

            // nothing is cached after a successful refresh
            Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(0, viewState.getRefreshIntervals().size());

            currentMicros += 11 * Micros.SECOND_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // the newly inserted intervals should be in the cache
            Assert.assertEquals(3 * capacity + 1, viewState.getRefreshIntervalsBaseTxn());
            final int intervalsSize = viewState.getRefreshIntervals().size();
            Assert.assertEquals(2 * capacity, intervalsSize);
            for (int i = 0; i < capacity - 1; i++) {
                Assert.assertEquals(timestampType.getDriver().fromSeconds(i), viewState.getRefreshIntervals().getQuick(2 * i));
                Assert.assertEquals(timestampType.getDriver().fromSeconds(i), viewState.getRefreshIntervals().getQuick(2 * i + 1));
            }
            // The latest intervals should be squashed into the last one.
            Assert.assertEquals(timestampType.getDriver().fromSeconds(capacity - 1), viewState.getRefreshIntervals().getQuick(intervalsSize - 2));
            Assert.assertEquals(timestampType.getDriver().fromSeconds(3 * capacity - 1), viewState.getRefreshIntervals().getQuick(intervalsSize - 1));

            // at this point, new rows shouldn't be reflected in the view
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                                    """));
            final String matViewsSql = "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2025-01-01T01:01:01.000000Z\t2025-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t1\t31
                            """);

            // WalPurgeJob should be able to delete WAL segments freely
            final TableToken baseTableToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseTableToken);
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(baseTableToken).concat(WalUtils.WAL_NAME_BASE).put(1);
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                // Under the default ADAPTIVE commit mode the base-table WAL purge floor is held back to
                // the last durable epoch (crash recovery re-applies from there). With the test clock
                // frozen no cadence epoch fires, so close the writer to flush a final durable epoch over
                // the applied tail -- exactly as an idle writer's eviction does in production -- before
                // asserting the now-superseded base WAL is reclaimed.
                engine.releaseInactive();
                takeSavePointIfAdaptive(baseTableToken);
                engine.releaseInactiveTableSequencers();
                drainPurgeJob();

                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }

            // the new rows should be reflected in the view after an explicit incremental refresh call
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // nothing is cached after a successful refresh
            Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(0, viewState.getRefreshIntervals().size());

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2025-01-01T01:01:12.000000Z\t2025-01-01T01:01:12.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t31\t31
                            """);
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t29.0\t1970-01-01T00:00:00.000000Z
                                    gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testRefreshIntervalsO3PeriodMatView() throws Exception {
        // Verify clustering + step-cap also fire correctly on the period mat
        // view code path, which has its own union/intersect of the cached
        // refresh-intervals list (period extension + refresh limit clipping).
        // The clustering happens BEFORE those period mutations, but the
        // step-cap operates on the post-mutation list. This test checks the
        // combined behaviour: an O3 write into an already-refreshed period
        // gets only its own buckets recomputed.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "5s");
        assertMemoryLeak(() -> {
            TestTimestampCounterFactory.COUNTER.set(0);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh immediate period (length 1h) as " +
                            "select ts, test_timestamp_counter(ts) ts0, last(price) as price " +
                            "from base_price sample by 1h"
            );

            // First period of data; let the period refresh complete.
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T10:01')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final long counterAfterInitial = TestTimestampCounterFactory.COUNTER.get();
            Assert.assertEquals("Initial period refresh should emit 1 bucket", 1, counterAfterInitial);

            // Seed the EMA so the cost model has a known threshold, as
            // testRefreshIntervalsO3MergesNarrowGap does for the merge case.
            // Otherwise the threshold is commit * range / sample taken from the
            // warmup refresh, a wall-clock property of the machine: under the
            // suite's ADAPTIVE commit mode every commit fsyncs, and on a slow
            // machine avgCommitNanos can grow until the threshold exceeds the
            // 30h gap below, merging the two intervals and sweeping the untouched
            // 10:00 bucket back in (3 buckets, not 2). With sample = range = 1 the
            // threshold equals the commit cost; 5s is far below the 30h gap, so
            // the test stays in the split regime.
            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            final long fiveSecondsInTsUnits = timestampType.getDriver().fromMicros(5_000_000L);
            Assert.assertNotNull(viewState);
            Assert.assertTrue(viewState.tryLock());
            try {
                viewState.setRefreshMetricsForTesting(fiveSecondsInTsUnits, 1L, 1L);
            } finally {
                viewState.unlock();
            }

            // O3 write 24h back, plus a current write -- arrived as 2 separate
            // WAL txns. With a 30h gap and the threshold pinned to 5s above,
            // clustering splits them regardless of machine speed.
            execute("insert into base_price(price, ts) values (2.0, '2024-09-09T05:01')");
            execute("insert into base_price(price, ts) values (3.0, '2024-09-10T11:01')");

            // The period [11:00, 12:00) completes at 12:00, so at 12:30 the
            // period timer fires too. Refresh the two transactions first: a
            // period refresh that ran before them would recompute the 11:00
            // bucket on its own, which is not what this test counts. The
            // period refresh then finds the period refreshed already.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            drainQueues();
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final long bucketsEmittedByO3Refresh =
                    TestTimestampCounterFactory.COUNTER.get() - counterAfterInitial;

            // Only the two newly-dirty buckets (09-09T05:00 and 09-10T11:00)
            // should be recomputed -- not the 09-10T10:00 bucket from the
            // initial period that sits between them.
            Assert.assertEquals(
                    "Period mat view should only recompute the 2 dirty buckets, got: " + bucketsEmittedByO3Refresh,
                    2, bucketsEmittedByO3Refresh
            );

            assertQuery("price_1h order by ts")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    ts\tts0\tprice
                                    2024-09-09T05:00:00.000000Z\t2024-09-09T05:00:00.000000Z\t2.0
                                    2024-09-10T10:00:00.000000Z\t2024-09-10T10:00:00.000000Z\t1.0
                                    2024-09-10T11:00:00.000000Z\t2024-09-10T11:00:00.000000Z\t3.0
                                    """));
        });
    }

    @Test
    public void testRefreshIntervalsMaxClustersConfigCapsClusterCount() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        // End-to-end test for cairo.mat.view.refresh.max.clusters: with 5
        // disjoint inserts and the cap forced down to 2, clustering must
        // collapse the 5 intervals into 2 clusters. Reading the mat-view's
        // writer txn before and after the refresh is the only observable
        // that distinguishes "cap took effect" from "clustering ran but
        // didn't merge anything" -- intervals are cleared post-refresh
        // regardless of cluster count, so the cache size assertion alone is
        // cap-independent.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "5s");
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MAX_CLUSTERS, 2);
        assertMemoryLeak(() -> {
            // A base partitioned by day holds the five inserts in five partitions with gaps
            // between them. The cap merges the five cached intervals into 2 clusters, and the
            // partition clip keeps them whole: the view holds no rows in the gaps, so a
            // REPLACE_RANGE commit across a gap deletes nothing a split would keep.
            assertMaxClustersCapCommits("DAY", "price_1h", 2);
            // All five inserts land in the one 2024 partition of a base partitioned by year,
            // so the 2 clusters produce exactly 2 REPLACE_RANGE commits. Without the cap (or
            // with cap >= 5) the same workload produces 5 commits -- this delta is the
            // observable that proves the config knob is doing work.
            assertMaxClustersCapCommits("YEAR", "price_1h_dense", 2);
        });
    }

    @Test
    public void testRefreshKeepsViewWhenAliasMaxSizeRenamesColumns() throws Exception {
        // Under the expression alias rules, CREATE cuts the generated name of a column reference longer than
        // cairo.sql.column.alias.generated.max.size to that size, the designated timestamp included. A refresh
        // under another size names the same columns differently. The stored query still fixes what every column
        // computes, so both an aggregating and a passthrough view keep refreshing.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
            final String sym = "sym_" + "s".repeat(66);
            final String ts = "ts_" + "t".repeat(67);
            final String sym64 = sym.substring(0, 64);
            final String ts64 = ts.substring(0, 64);
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            sym + " varchar, price double, " + ts + " #TIMESTAMP" +
                            ") timestamp(" + ts + ") partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            execute("create materialized view price_1d as (select " + ts + ", " + sym + ", avg(price) avg_price from base_price sample by 1d)");
            execute("create materialized view price_copy as (select " + sym + ", price, " + ts + " from base_price)");
            drainQueues();

            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_GENERATED_MAX_SIZE, 128);
            execute("refresh materialized view price_1d full");
            execute("refresh materialized view price_copy full");
            drainQueues();
            execute("insert into base_price values('gbpusd', 2.5, '2024-09-11T12:01')");
            drainQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1d\tvalid\t
                            price_copy\tvalid\t
                            """);
            assertQuery("price_1d")
                    .timestamp(ts64)
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            ts64 + "\t" + sym64 + "\tavg_price\n" +
                                    "2024-09-10T00:00:00.000000Z\tgbpusd\t1.5\n" +
                                    "2024-09-11T00:00:00.000000Z\tgbpusd\t2.5\n"
                    ));
            assertQuery("price_copy")
                    .timestamp(ts64)
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            sym64 + "\tprice\t" + ts64 + "\n" +
                                    "gbpusd\t1.5\t2024-09-10T12:01:00.000000Z\n" +
                                    "gbpusd\t2.5\t2024-09-11T12:01:00.000000Z\n"
                    ));
        });
    }

    @Test
    public void testRefreshKeepsViewWhenExpressionAliasRulesRenameColumns() throws Exception {
        // QuestDB 8.x, and any release run with cairo.sql.column.alias.expression.enabled=false, names an
        // unaliased avg(price) "avg" and a repeated sym "sym1". The expression rules name them "avg(price)" and
        // "sym_2". The view stores its query as written, and that text fixes what every column computes, so a
        // refresh under the expression rules keeps the view valid and keeps copying the columns by position. The
        // views are created the way versions before the explicit column name rules created them.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "false");
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            executeWithoutExplicitNamesCheck("create materialized view price_1d as (select ts, sym, sym, avg(price) from base_price sample by 1d)");
            executeWithoutExplicitNamesCheck("create materialized view price_cte as (with p as (select ts, sym, price from base_price) select ts, sym, avg(price) from p sample by 1d)");
            drainQueues();

            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
            execute("refresh materialized view price_1d full");
            execute("refresh materialized view price_cte full");
            drainQueues();
            execute("insert into base_price values('gbpusd', 2.5, '2024-09-11T12:01')");
            drainQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1d\tvalid\t
                            price_cte\tvalid\t
                            """);
            assertQuery("price_1d")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            ts\tsym\tsym1\tavg
                            2024-09-10T00:00:00.000000Z\tgbpusd\tgbpusd\t1.5
                            2024-09-11T00:00:00.000000Z\tgbpusd\tgbpusd\t2.5
                            """));
            assertQuery("price_cte")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            ts\tsym\tavg
                            2024-09-10T00:00:00.000000Z\tgbpusd\t1.5
                            2024-09-11T00:00:00.000000Z\tgbpusd\t2.5
                            """));
        });
    }

    @Test
    public void testRefreshKeepsViewWhenLegacyAliasRulesRenameColumns() throws Exception {
        // The reverse switch. The expression rules name a repeated sym "sym_2" and cut a column reference longer
        // than cairo.sql.column.alias.generated.max.size to that size; the legacy rules name them "sym1" and
        // the full column name. The view is created the way versions before the explicit column name rules
        // created it.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
            final String venue = "venue_" + "v".repeat(64);
            final String venue64 = venue.substring(0, 64);
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, " + venue + " varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 'lmax', 1.5, '2024-09-10T12:01')");
            executeWithoutExplicitNamesCheck("create materialized view price_1d as (select ts, sym, sym, " + venue + ", avg(price) avg_price from base_price sample by 1d)");
            drainQueues();

            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "false");
            execute("refresh materialized view price_1d full");
            drainQueues();
            execute("insert into base_price values('gbpusd', 'lmax', 2.5, '2024-09-11T12:01')");
            drainQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_1d\tvalid\t
                            """);
            assertQuery("price_1d")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            "ts\tsym\tsym_2\t" + venue64 + "\tavg_price\n" +
                                    "2024-09-10T00:00:00.000000Z\tgbpusd\tgbpusd\tlmax\t1.5\n" +
                                    "2024-09-11T00:00:00.000000Z\tgbpusd\tgbpusd\tlmax\t2.5\n"
                    ));
        });
    }

    @Test
    public void testRefreshMaterializedViewStatsResetsEma() throws Exception {
        // REFRESH MATERIALIZED VIEW <name> STATS clears the EMA values so the
        // cost model returns to its cold-start state. Operators reach for
        // this when workload shape has changed and the historical averages
        // no longer reflect reality.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh immediate as " +
                            "select ts, last(price) as price from base_price sample by 1h"
            );

            // Drive at least one refresh through so both EMAs hold real
            // samples. The scaled per-ts-unit storage now folds every
            // positive sample, so neither average stays at zero here.
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:01')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertTrue("Expected commit EMA after refresh", viewState.getAvgCommitNanos() > 0);
            Assert.assertTrue(
                    "Expected scan-sample EMA after refresh",
                    viewState.getAvgScanSampleNanos() > 0
            );
            Assert.assertTrue(
                    "Expected scan-range EMA after refresh",
                    viewState.getAvgScanRangeTsUnits() > 0
            );

            execute("refresh materialized view price_1h stats");

            Assert.assertEquals("Stats reset should zero avgCommitNanos", 0L, viewState.getAvgCommitNanos());
            Assert.assertEquals(
                    "Stats reset should zero avgScanSampleNanos",
                    0L,
                    viewState.getAvgScanSampleNanos()
            );
            Assert.assertEquals(
                    "Stats reset should zero avgScanRangeTsUnits",
                    0L,
                    viewState.getAvgScanRangeTsUnits()
            );
            final long coldStartGap = timestampType.getDriver()
                    .fromMicros(MatViewState.COLD_START_GAP_THRESHOLD_MICROS);
            Assert.assertEquals(
                    "Threshold should fall back to cold-start default after reset",
                    coldStartGap,
                    viewState.getCommitGapThresholdTsUnits()
            );

            // The catalogue function must surface the same EMA values via SQL.
            assertQuery("select refresh_avg_commit_nanos, refresh_avg_scan_sample_nanos, refresh_avg_scan_range_ts_units, refresh_gap_threshold_ts_units " +
                    "from materialized_views() where view_name = 'price_1h'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("refresh_avg_commit_nanos\trefresh_avg_scan_sample_nanos\trefresh_avg_scan_range_ts_units\trefresh_gap_threshold_ts_units\n" +
                            "0\t0\t0\t" + coldStartGap + "\n");

            // Drive another refresh and verify all three EMAs recover. The
            // two-EMA storage folds every positive sample, so the threshold
            // leaves the cold-start sentinel as soon as one refresh runs.
            execute("insert into base_price(price, ts) values (2.0, '2024-09-10T14:01')");
            drainWalAndMatViewQueues();
            Assert.assertTrue(
                    "Catalogue must surface non-zero avg_commit_nanos after refresh",
                    viewState.getAvgCommitNanos() > 0
            );
            Assert.assertTrue(
                    "Catalogue must surface non-zero avg_scan_sample_nanos after refresh",
                    viewState.getAvgScanSampleNanos() > 0
            );
            Assert.assertTrue(
                    "Catalogue must surface non-zero avg_scan_range_ts_units after refresh",
                    viewState.getAvgScanRangeTsUnits() > 0
            );
            try (RecordCursorFactory factory = engine.select(
                    "select refresh_avg_commit_nanos > 0, refresh_gap_threshold_ts_units > 0 " +
                            "from materialized_views() where view_name = 'price_1h'",
                    sqlExecutionContext
            ); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                final Record record = cursor.getRecord();
                Assert.assertTrue("avg_commit_nanos > 0 via SQL", record.getBool(0));
                Assert.assertTrue("gap_threshold_ts_units > 0 via SQL", record.getBool(1));
            }
        });
    }

    @Test
    public void testRefreshRejectsWildcardViewWhenSourceViewGainsColumn() throws Exception {
        // A wildcard over a regular view takes its columns from that view, which ALTER VIEW can widen without
        // invalidating the materialized view. A regular view's columns count as plain columns, so the refresh
        // maps them to the view's columns by name and ignores the added column. A view that lists its
        // columns keeps refreshing them too.
        // The composite partition sweep cannot open a reader on a regular view.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create view price_stats as (select ts, sym, avg(price) a, max(price) b from base_price sample by 1h)");
            execute("create materialized view stats_star as (select * from price_stats)");
            execute("create materialized view stats_cols as (select ts, sym, a, b from price_stats)");
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            drainQueues();

            execute("alter view price_stats as (select ts, sym, avg(price) a, max(price) b, min(price) c from base_price sample by 1h)");
            drainQueues();
            execute("insert into base_price values('gbpusd', 2.5, '2024-09-10T15:01'), ('gbpusd', 9.5, '2024-09-10T15:02')");
            drainQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            stats_cols\tvalid\t
                            stats_star\tvalid\t
                            """);
            for (String view : new String[]{"stats_cols", "stats_star"}) {
                assertQuery(view)
                        .timestamp("ts")
                        .expectSize()
                        .noLeakCheck()
                        .returns(replaceExpectedTimestamp("""
                                ts\tsym\ta\tb
                                2024-09-10T12:00:00.000000Z\tgbpusd\t1.5\t1.5
                                2024-09-10T15:00:00.000000Z\tgbpusd\t6.0\t9.5
                                """));
            }
        });
    }

    @Test
    public void testRefreshRejectsWildcardViewWhenSourceViewReordersColumns() throws Exception {
        // A wildcard over a regular view takes its column order from that view, which ALTER VIEW can change
        // without invalidating the materialized view. A regular view's columns count as plain columns, so the
        // refresh maps them to the view's columns by name and writes avg(price) into a and max(price) into b, as
        // before the change. A view that lists its columns reads them by name and keeps refreshing.
        // The composite partition sweep cannot open a reader on a regular view.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create view price_stats as (select ts, sym, avg(price) a, max(price) b from base_price sample by 1h)");
            execute("create materialized view stats_star as (select * from price_stats)");
            execute("create materialized view stats_cols as (select ts, sym, a, b from price_stats)");
            execute("insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
            drainQueues();

            execute("alter view price_stats as (select ts, sym, max(price) b, avg(price) a from base_price sample by 1h)");
            drainQueues();
            execute("insert into base_price values('gbpusd', 2.5, '2024-09-10T15:01'), ('gbpusd', 9.5, '2024-09-10T15:02')");
            drainQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            stats_cols\tvalid\t
                            stats_star\tvalid\t
                            """);
            for (String view : new String[]{"stats_cols", "stats_star"}) {
                assertQuery(view)
                        .timestamp("ts")
                        .expectSize()
                        .noLeakCheck()
                        .returns(replaceExpectedTimestamp("""
                                ts\tsym\ta\tb
                                2024-09-10T12:00:00.000000Z\tgbpusd\t1.5\t1.5
                                2024-09-10T15:00:00.000000Z\tgbpusd\t6.0\t9.5
                                """));
            }
        });
    }

    @Test
    public void testRefreshScanEmaFoldsOnNsBaseTable() throws Exception {
        // Regression gate for the scan-rate EMA: wall-clock ns and ts-unit ns
        // share the same magnitude on TIMESTAMP_NS bases, so the natural
        // per-sample ratio (sampleNanos / rangeTsUnits) is sub-1 and integer
        // division would floor it to zero. The scaled per-giga-ts-unit
        // storage preserves the signal -- a real refresh must populate both
        // EMAs and the derived gap threshold must leave the cold-start
        // sentinel.
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  price double, ts timestamp_ns" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh immediate as " +
                            "select ts, last(price) as price from base_price sample by 1h"
            );

            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:01')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertTrue(
                    "Commit EMA must populate after a real refresh",
                    viewState.getAvgCommitNanos() > 0
            );
            Assert.assertTrue(
                    "Scan-sample EMA must fold every positive sample on ns bases",
                    viewState.getAvgScanSampleNanos() > 0
            );
            Assert.assertTrue(
                    "Scan-range EMA must fold every positive sample on ns bases",
                    viewState.getAvgScanRangeTsUnits() > 0
            );
            // ns base: cold-start is 2 s expressed in ns = 2_000_000_000.
            Assert.assertNotEquals(
                    "Gap threshold must leave the cold-start sentinel once scan samples accrue",
                    NanosTimestampDriver.INSTANCE.fromMicros(MatViewState.COLD_START_GAP_THRESHOLD_MICROS),
                    viewState.getCommitGapThresholdTsUnits()
            );
        });
    }

    @Test
    public void testRefreshMaterializedViewStatsRejectsGarbageTail() throws Exception {
        // Operator pastes `REFRESH MATERIALIZED VIEW v STATS FROM ...` -- STATS is
        // a leaf action, anything after it must be rejected. Same goes for
        // `STATS INCREMENTAL` etc.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (price double, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_1h refresh immediate as " +
                    "select ts, last(price) as price from base_price sample by 1h");
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:01')");
            // Drive a refresh through so MatViewGraph registers the definition.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
            drainQueues();
            // Sanity check the view is reachable via the graph before driving
            // the parser-error scenarios.
            Assert.assertNotNull(engine.getDependentViewGraph().getViewDefinition(
                    engine.getTableTokenIfExists("price_1h")
            ));

            assertExceptionNoLeakCheck(
                    "refresh materialized view price_1h stats from '2024-09-10T00:00'",
                    41,
                    "unexpected token [from] while trying to refresh materialized view"
            );
            assertExceptionNoLeakCheck(
                    "refresh materialized view price_1h stats incremental",
                    41,
                    "unexpected token [incremental] while trying to refresh materialized view"
            );
        });
    }

    @Test
    public void testRefreshMaterializedViewUnknownActionMentionsStats() throws Exception {
        // Sanity: the error text on an unknown action keyword should include
        // 'stats' so operators discover the new form.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (price double, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_1h refresh immediate as " +
                    "select ts, last(price) as price from base_price sample by 1h");
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:01')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
            drainQueues();

            try {
                execute("refresh materialized view price_1h blargh");
                Assert.fail("expected SqlException");
            } catch (SqlException e) {
                final String msg = e.getMessage();
                Assert.assertTrue("error must mention 'stats': " + msg, msg.contains("'stats'"));
                Assert.assertTrue("error must mention 'full': " + msg, msg.contains("'full'"));
                Assert.assertTrue("error must mention 'incremental': " + msg, msg.contains("'incremental'"));
                Assert.assertTrue("error must mention 'range': " + msg, msg.contains("'range'"));
            }
        });
    }

    @Test
    public void testRefreshMaterializedViewStatsBusyView() throws Exception {
        // When the refresh latch is held (i.e. a refresh is in progress),
        // REFRESH ... STATS must return a retryable error instead of blocking.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (price double, ts #TIMESTAMP) timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_1h refresh immediate as " +
                    "select ts, last(price) as price from base_price sample by 1h");
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:01')");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertTrue(viewState.tryLock());
            try {
                assertExceptionNoLeakCheck(
                        "refresh materialized view price_1h stats",
                        35,
                        "materialized view is currently refreshing, retry stats reset later"
                );
            } finally {
                viewState.unlock();
            }
        });
    }

    @Test
    public void testRefreshIntervalsO3SingleIntervalUnaffected() throws Exception {
        // With only one cached refresh interval, capStepByNarrowestInterval
        // shrinks step to a single bucket. The iterator then does one cursor
        // pass over that bucket -- functionally identical to the pre-fix
        // behaviour (since the envelope was already 1 bucket wide). This
        // test guards against an over-aggressive step cap that would split
        // a single dirty bucket into many cursor calls.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "5s");
        assertMemoryLeak(() -> {
            TestTimestampCounterFactory.COUNTER.set(0);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select ts, test_timestamp_counter(ts) ts0, last(price) as price " +
                            "from base_price sample by 1h;"
            );

            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:01')");
            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Single new WAL txn -- one cached interval, one cluster.
            execute("insert into base_price(price, ts) values (2.0, '2024-09-10T13:01')");
            currentMicros += 6 * Micros.SECOND_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final long counterBefore = TestTimestampCounterFactory.COUNTER.get();
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            final long bucketsEmitted = TestTimestampCounterFactory.COUNTER.get() - counterBefore;

            // Exactly one bucket recomputed -- the new 13:00 bucket.
            Assert.assertEquals(1, bucketsEmitted);
        });
    }

    @Test
    public void testRefreshIntervalsO3SplitsWideEnvelope() throws Exception {
        // Regression test for the wasted-bucket-recompute that fires when an O3
        // historical write into the base table sits far away from the current
        // commit position. Before the cost-aware clustering + step-cap was
        // added, the refresh would scan and recompute every non-empty bucket
        // between the O3 timestamp and "now", including ones that no WAL txn
        // had actually touched.
        //
        // Setup: an existing bucket at 2024-09-10T12:00. Two new WAL txns
        // arrive: one at 13:01 (current), one at 2024-08-10T07:01 (O3, 31
        // days earlier). The cached refresh intervals are two point
        // intervals 31 days apart. The auto-tune's cold-start gap-threshold
        // is 2 ms -- the 31-day gap is way over that -- so clustering keeps
        // them separate, and capStepByNarrowestInterval reduces the iterator
        // step to 1 bucket. The iterator then walks the gap step-groups
        // cheaply and emits a cursor scan only for the two truly-dirty
        // buckets.
        //
        // Pre-fix: the test_timestamp_counter would fire 3 times (the two
        // dirty buckets + the unchanged 12:00 bucket that fell inside the
        // step-group). Post-fix: it fires exactly 2 times.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "5s");
        assertMemoryLeak(() -> {
            TestTimestampCounterFactory.COUNTER.set(0);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select ts, test_timestamp_counter(ts) ts0, last(price) as price " +
                            "from base_price sample by 1h;"
            );

            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:01')");
            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(0, viewState.getRefreshIntervals().size());
            Assert.assertEquals(1, TestTimestampCounterFactory.COUNTER.get());

            execute("insert into base_price(price, ts) values (2.0, '2024-09-10T13:01')");
            execute("insert into base_price(price, ts) values (3.0, '2024-08-10T07:01')");

            currentMicros += 6 * Micros.SECOND_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Two distinct cached intervals, ~31 days apart.
            final LongList cached = viewState.getRefreshIntervals();
            Assert.assertEquals(
                    "Expected two distinct intervals (one per affected bucket), got: " + cached,
                    4, cached.size()
            );

            final long counterBefore = TestTimestampCounterFactory.COUNTER.get();
            execute("refresh materialized view price_1h incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            final long bucketsEmitted = TestTimestampCounterFactory.COUNTER.get() - counterBefore;

            // The fix: only the two truly-dirty buckets are recomputed.
            // Without the cost-aware clustering + step-cap this would be 3.
            Assert.assertEquals(
                    "Expected only the 2 truly-dirty buckets to be recomputed, got: " + bucketsEmitted,
                    2, bucketsEmitted
            );

            Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(0, viewState.getRefreshIntervals().size());

            assertQuery("price_1h order by ts")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    ts\tts0\tprice
                                    2024-08-10T07:00:00.000000Z\t2024-08-10T07:00:00.000000Z\t3.0
                                    2024-09-10T12:00:00.000000Z\t2024-09-10T12:00:00.000000Z\t1.0
                                    2024-09-10T13:00:00.000000Z\t2024-09-10T13:00:00.000000Z\t2.0
                                    """));
        });
    }

    @Test
    public void testRefreshIntervalsO3MergesNarrowGap() throws Exception {
        // Companion to testRefreshIntervalsO3SplitsWideEnvelope: when two
        // cached intervals sit close enough together that scanning the gap
        // would be cheaper than paying for an extra REPLACE_RANGE commit,
        // clusterIntervals merges them into one cluster and the refresh
        // does a single cursor scan covering both. The "wasted" recompute
        // of any pre-existing bucket inside the merged cluster is the
        // cost-optimal call.
        //
        // Setup: a pre-existing bucket at T=12s. Then two new WAL txns at
        // T=11s and T=13s (~1s gap on each side of the pre-existing bucket).
        // The cold-start gap-threshold is 2 ms; here both gaps are 1s = 1_000_000 us,
        // well above 2_000 us, so clustering would NORMALLY split. We bump
        // the threshold via setting the env-var-equivalent rowsPerQuery so
        // that the auto-tune at this scale chooses to merge.
        //
        // Simpler approach: use a refresh that processes one big cluster
        // up-front. After the warmup refresh, scanNanosPerMicro is small
        // (sparse data: cursor finishes fast for the wide envelope) and the
        // gap threshold grows large enough that 1s gaps merge.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "5s");
        assertMemoryLeak(() -> {
            TestTimestampCounterFactory.COUNTER.set(0);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1s refresh manual as " +
                            "select ts, test_timestamp_counter(ts) ts0, last(price) as price " +
                            "from base_price sample by 1s;"
            );

            // Pre-existing bucket at 12s. This will end up between the two
            // new intervals once they arrive.
            execute("insert into base_price(price, ts) values (1.0, '2024-09-10T12:00:12.5')");
            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            execute("refresh materialized view price_1s incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Two new WAL txns straddling the pre-existing 12s bucket, 2s
            // apart in actual timestamp space.
            execute("insert into base_price(price, ts) values (2.0, '2024-09-10T12:00:11.7')");
            execute("insert into base_price(price, ts) values (3.0, '2024-09-10T12:00:13.3')");

            currentMicros += 6 * Micros.SECOND_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Seed the EMA so the cost model has a known threshold. The
            // threshold value is in the base table's timestamp unit (us for
            // TIMESTAMP, ns for TIMESTAMP_NS). For our 1.6 s gap (= 1.6e6 us
            // = 1.6e9 ns), seed values that produce a threshold of 5 s
            // expressed in whichever unit is in play.
            final TableToken viewToken = engine.getTableTokenIfExists("price_1s");
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            final long fiveSecondsInTsUnits = timestampType.getDriver().fromMicros(5_000_000L);
            Assert.assertNotNull(viewState);
            Assert.assertTrue(viewState.tryLock());
            try {
                // threshold = commit * range / sample. Seed sample = range
                // = 1 so the formula reduces to threshold = commit, then
                // pick commit to land threshold at fiveSecondsInTsUnits.
                viewState.setRefreshMetricsForTesting(fiveSecondsInTsUnits, 1L, 1L);
            } finally {
                viewState.unlock();
            }

            final long counterBefore = TestTimestampCounterFactory.COUNTER.get();
            execute("refresh materialized view price_1s incremental;");
            drainMatViewTimerQueue(timerJob);
            drainQueues();
            final long bucketsEmitted = TestTimestampCounterFactory.COUNTER.get() - counterBefore;

            // Clustering merges the two intervals -- the merged cluster
            // [11s, 13s] contains the pre-existing 12s bucket. The cursor
            // scans the full cluster range and emits all 3 buckets, but
            // this is the cost-optimal call (one cursor + one commit beats
            // two cursors + two commits when the gap is tiny).
            Assert.assertEquals(
                    "Expected merged-cluster behaviour: 3 emitted buckets, got: " + bucketsEmitted,
                    3, bucketsEmitted
            );
        });
    }

    @Test
    public void testRefreshIntervalsO3RandomFuzz() throws Exception {
        // Fuzz: random batches of inserts at random offsets relative to the
        // current watermark, with random batch widths. Some batches land
        // behind the watermark (O3), some at it, some past it. The mat view
        // is refreshed incrementally on a random subset of iterations and
        // once at the end. We then assert the view content matches a fresh
        // SAMPLE BY query on the base table -- the strongest invariant: if
        // per-cluster stepping or the cluster-boundary snap has any
        // off-by-one or boundary bug, the mat view drifts from the SAMPLE
        // BY ground truth and the cursor diff surfaces it.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        final Rnd rnd = generateRandom(LOG);
        final int batchCount = 8 + rnd.nextInt(25);
        final int maxBatchWidth = 1 + rnd.nextInt(30);
        final int maxLagMinutes = 60 + rnd.nextInt(2000);
        final double midDrainProb = 0.2 + rnd.nextDouble() * 0.6;
        LOG.info().$("fuzz seed run: batches=").$(batchCount)
                .$(", maxBatchWidth=").$(maxBatchWidth)
                .$(", maxLagMinutes=").$(maxLagMinutes)
                .$(", midDrainProb=").$(midDrainProb)
                .$();

        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1m refresh manual as " +
                            "select ts, last(price) as price, min(price) as low, max(price) as high " +
                            "from base_price sample by 1m"
            );

            final long anchorMicros = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-09-10T12:00:00.000000Z");
            final long oneMinuteMicros = 60_000_000L;
            final StringSink tsSink = new StringSink();

            // Anchor with a single row so the SAMPLE BY ground truth has a
            // stable origin; refresh once to flush the initial commit
            // through the EMA cost model.
            tsSink.clear();
            MicrosFormatUtils.appendDateTime(tsSink, anchorMicros);
            execute("insert into base_price(price, ts) values (0.0, '" + tsSink + "')");
            execute("refresh materialized view price_1m incremental;");
            drainQueues();

            long highMicros = anchorMicros;
            for (int batch = 0; batch < batchCount; batch++) {
                // Lag in [-maxLagMinutes, +maxLagMinutes]. Negative = O3
                // (behind watermark). Bias toward O3 by skewing the sign.
                final long lagMagnitude = (rnd.nextLong() & Long.MAX_VALUE) % (maxLagMinutes + 1L);
                final long signedLag = rnd.nextDouble() < 0.7 ? -lagMagnitude : lagMagnitude;
                final int width = 1 + rnd.nextInt(maxBatchWidth);
                final long batchBaseMicros = highMicros + signedLag * oneMinuteMicros;

                final StringBuilder sql = new StringBuilder("insert into base_price(price, ts) values ");
                for (int k = 0; k < width; k++) {
                    if (k > 0) sql.append(',');
                    final long ts = batchBaseMicros + k * oneMinuteMicros;
                    tsSink.clear();
                    MicrosFormatUtils.appendDateTime(tsSink, ts);
                    sql.append("(").append(rnd.nextDouble()).append("::double, '").append(tsSink).append("')");
                }
                execute(sql.toString());

                // Update watermark.
                final long batchEndMicros = batchBaseMicros + (width - 1L) * oneMinuteMicros;
                if (batchEndMicros > highMicros) {
                    highMicros = batchEndMicros;
                }

                // Randomly refresh mid-stream so we exercise both the
                // "many small refreshes" and "one big refresh" code paths.
                // The cached refresh intervals accumulate between refreshes,
                // which is what we want -- it drives cluster shapes
                // through the per-cluster step path.
                if (rnd.nextDouble() < midDrainProb) {
                    execute("refresh materialized view price_1m incremental;");
                    drainQueues();
                }
            }

            // Final refresh to flush any remaining cached intervals.
            execute("refresh materialized view price_1m incremental;");
            drainQueues();

            // The view must still be valid -- O3 writes must not have
            // invalidated it.
            assertQuery("select count() from materialized_views where view_name = 'price_1m' and view_status = 'valid'")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("count\n1\n");

            // Strongest invariant: mat view content == direct SAMPLE BY of
            // the base table. assertSqlCursors diffs row-by-row so any
            // bucket-level divergence surfaces immediately, with the
            // failing seed logged above so we can reproduce.
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                TestUtils.assertSqlCursors(
                        compiler,
                        sqlExecutionContext,
                        "select ts, last(price) as price, min(price) as low, max(price) as high " +
                                "from base_price sample by 1m order by ts",
                        "select ts, price, low, high from price_1m order by ts",
                        LOG
                );
            }
        });
    }

    @Test
    public void testRefreshJobYieldsAfterBoundedBatch() throws Exception {
        // MatViewTimerJob shares the mat view pool's workers with MatViewRefreshJob, and Worker runs a
        // worker's jobs in order, so the timer job ticks only once run() returns. A base table that
        // commits faster than its views refresh keeps the refresh queue permanently non-empty, and an
        // unbounded drain then never returns: no timer or period view is ever registered, for as long
        // as ingestion outpaces refresh.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_1h refresh immediate as " +
                    "select sym, last(price) as price, ts from base_price sample by 1h");
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);

            // More tasks than a single pass may consume. They are queued up front rather than refilled
            // on dequeue, so the queue drains for good once the job stops yielding.
            final int queued = 100;
            final MatViewStateStore stateStore = engine.getMatViewStateStore();
            for (int i = 0; i < queued; i++) {
                stateStore.enqueueIncrementalRefresh(viewToken);
            }

            final AtomicInteger dequeued = new AtomicInteger();
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 1)) {
                refreshJob.setOnRefreshTaskDequeuedForTesting(dequeued::incrementAndGet);

                final boolean hasMoreWork = refreshJob.run();
                final int firstPass = dequeued.get();
                Assert.assertTrue(
                        "MatViewRefreshJob.run() consumed " + firstPass + " of " + queued + " queued refresh"
                                + " tasks in a single invocation. It must return after a bounded batch,"
                                + " otherwise MatViewTimerJob -- which Worker runs after it on the same"
                                + " worker -- never ticks and timer/period views are never registered.",
                        firstPass > 0 && firstPass < queued
                );
                Assert.assertTrue(
                        "run() must report work left to do when it yields mid-queue, otherwise the worker naps",
                        hasMoreWork
                );

                // Yielding drops no work: the worker calls run() again on its next pass.
                drainMatViewQueue(refreshJob);
                Assert.assertEquals(queued, dequeued.get());
            }
        });
    }

    @Test
    public void testRefreshJobYieldsAfterBoundedBatchForDroppedBase() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_price (ts timestamp) timestamp(ts) partition by DAY WAL");
            final TableToken staleBaseToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(staleBaseToken);
            execute("drop table base_price");
            drainQueues();

            final int queued = 100;
            final MatViewStateStore stateStore = engine.getMatViewStateStore();
            for (int i = 0; i < queued; i++) {
                stateStore.enqueueInvalidateDependentViews(staleBaseToken, "test invalidation");
            }

            final AtomicInteger dequeued = new AtomicInteger();
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 1)) {
                // Keep the time budget out of the assertion so only the 32-task bound can end this pass.
                refreshJob.setMaxRunDurationForTesting(TimeUnit.DAYS.toNanos(1));
                refreshJob.setOnRefreshTaskDequeuedForTesting(dequeued::incrementAndGet);

                Assert.assertTrue(refreshJob.run());
                Assert.assertEquals(32, dequeued.get());

                drainMatViewQueue(refreshJob);
                Assert.assertEquals(queued, dequeued.get());
            }
        });
    }

    @Test
    public void testRefreshJobReportsNoWorkWhenLastTaskEmptiesQueue() throws Exception {
        // run()'s return value must not depend on how long the last task of a pass ran. The batch
        // bounds are tested before a task starts, so a pass whose final task overruns the time budget
        // and leaves the queue empty reports no work left. Testing the budget after the task instead
        // makes every slow refresh claim leftover work, which is what testSimpleCancelRefresh -- a
        // refresh that a client cancels after seconds, with nothing queued behind it -- trips over.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_1h refresh immediate as " +
                    "select sym, last(price) as price, ts from base_price sample by 1h");
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);

            // A single task, on a view that is already up to date, so the pass refreshes nothing and
            // the return value is decided by the batch bound alone.
            engine.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);

            final AtomicInteger dequeued = new AtomicInteger();
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 1)) {
                // A zero budget is spent by the time the first task returns, whatever the task cost.
                refreshJob.setMaxRunDurationForTesting(0);
                refreshJob.setOnRefreshTaskDequeuedForTesting(dequeued::incrementAndGet);

                Assert.assertFalse(
                        "run() must not report work left to do after the task that emptied the queue,"
                                + " however long that task ran",
                        refreshJob.run()
                );
                Assert.assertEquals(1, dequeued.get());
            }
        });
    }

    @Test
    public void testRefreshJobYieldsAfterTimeBudget() throws Exception {
        // The task count bound alone would let MAX_TASKS_PER_RUN slow refreshes run back to back before
        // yielding -- half an hour at the ~60s per refresh #7576 measured. The elapsed-time budget is
        // what caps that, so it yields after whichever task runs the budget out.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_1h refresh immediate as " +
                    "select sym, last(price) as price, ts from base_price sample by 1h");
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);

            // Fewer than the task count bound, so only the time budget can end the batch.
            final int queued = 8;
            final MatViewStateStore stateStore = engine.getMatViewStateStore();
            for (int i = 0; i < queued; i++) {
                stateStore.enqueueIncrementalRefresh(viewToken);
            }

            final AtomicInteger dequeued = new AtomicInteger();
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 1)) {
                // A zero budget is spent by the time the first task returns, whatever the task cost.
                // No test can afford to spend the real budget.
                refreshJob.setMaxRunDurationForTesting(0);
                refreshJob.setOnRefreshTaskDequeuedForTesting(dequeued::incrementAndGet);

                Assert.assertTrue(refreshJob.run());
                Assert.assertEquals(1, dequeued.get());

                drainMatViewQueue(refreshJob);
                Assert.assertEquals(queued, dequeued.get());
            }
        });
    }

    @Test
    public void testRefreshJobYieldDoesNotTouchQueue() throws Exception {
        // The batch bound must yield without dequeueing the next task and appending it back to the
        // queue tail. That append allocates whenever the tail segment is full -- the batch's dequeues
        // free slots in the head segment, not in the frozen tail -- and a failed allocation loses the
        // task. For a base table notification the loss is permanent: its positive deduplication
        // marker stays set, so every later base commit enqueues nothing, no pending-task recovery
        // covers a base-scoped task, and no timer schedules an immediate, non-period view. The view
        // stops refreshing for good while materialized_views() keeps reporting it valid.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_1h refresh immediate as " +
                    "select sym, last(price) as price, ts from base_price sample by 1h");
            // The filler view soaks up the batch, so nothing but the base notification can refresh price_1h.
            executeWithRewriteTimestamp(
                    "create table filler_base (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view filler_1h refresh immediate as " +
                    "select sym, last(price) as price, ts from filler_base sample by 1h");
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            execute("insert into filler_base values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");

            final TableToken fillerToken = engine.getTableTokenIfExists("filler_1h");
            Assert.assertNotNull(fillerToken);

            // A full batch of view-scoped no-op tasks ahead of the base notification, so the
            // notification is the task the bound stops at.
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            for (int i = 0; i < 32; i++) {
                store.enqueueIncrementalRefresh(fillerToken);
            }
            execute("insert into base_price values('gbpusd', 1.323, '2024-09-10T13:01')");
            drainWalQueue();

            final AtomicInteger dequeued = new AtomicInteger();
            final AtomicBoolean hasAppended = new AtomicBoolean();
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 1)) {
                // Keep the time budget out of it so only the task count bound can end this pass.
                refreshJob.setMaxRunDurationForTesting(TimeUnit.DAYS.toNanos(1));
                refreshJob.setOnRefreshTaskDequeuedForTesting(() -> {
                    // Arm on the batch's last task: any append the yield makes is the next one, and
                    // it fails the way a queue growth allocation does.
                    if (dequeued.incrementAndGet() == 32) {
                        store.setOnTaskQueueAppendForTesting(() -> {
                            hasAppended.set(true);
                            throw new OutOfMemoryError("test yield append failure");
                        });
                    }
                });
                try {
                    Assert.assertTrue(
                            "the yield must report work left: the base notification is still queued",
                            refreshJob.run()
                    );
                } finally {
                    store.setOnTaskQueueAppendForTesting(null);
                }
                Assert.assertEquals(32, dequeued.get());
                Assert.assertFalse("the yield must not append to the queue", hasAppended.get());

                // The commit queued behind the batch, and every commit after it, must reach the view
                // once the job runs again.
                drainWalAndMatViewQueues(refreshJob, engine);
                execute("insert into base_price values('gbpusd', 1.325, '2024-09-10T14:01')");
                drainWalAndMatViewQueues(refreshJob, engine);
            }

            assertQuery("select count() from base_price").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
        });
    }

    @Test
    public void testRefreshLimitBoundaryEmptyBaseTable() throws Exception {
        // Boundary computation on an empty base table: max(base_ts) is Long.MIN_VALUE.
        // The fallback to wall clock keeps the boundary math from underflowing; the
        // refresh skips the empty range and leaves the view empty.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 2 months;");

            currentMicros = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    "sym\tprice\tts\n",
                    "price_1h order by sym, ts"
            );
        });
    }

    @Test
    public void testRefreshLimitBoundaryFutureDatedBaseTimestamp() throws Exception {
        // Boundary anchor is min(max(base_ts), wallClock): when base data contains
        // future timestamps relative to wall clock, the anchor caps at wall clock so
        // the boundary does not jump forward and exclude legitimate current data.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T11:00')" +
                            ",('gbpusd', 1.321, '2024-09-10T12:00')" +
                            ",('gbpusd', 1.322, '2030-01-01T00:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 day;");

            // Without the wall-clock cap, anchor would be 2030-01-01 and the boundary
            // 2029-12-31, dropping every 2024 row. With the cap, anchor = 2024-09-10T12:30,
            // boundary = 2024-09-09T12:30, so all rows survive.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2024-09-10T11:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.322\t2030-01-01T00:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testRefreshLimitBoundaryUsesMaxBaseTimestamp() throws Exception {
        // New boundary formula: min(max(base_ts), wallClock) - LIMIT. When wall clock
        // has advanced well past max(base_ts) (stale base ingestion), the boundary
        // stays anchored at max(base_ts), preserving rows the old wall-clock-only
        // formula would have pushed below the boundary.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T10:00')" +
                            ",('gbpusd', 1.321, '2024-09-10T11:00')" +
                            ",('gbpusd', 1.322, '2024-09-10T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");

            // Wall clock is 12 hours past max(base_ts). Under the old formula the
            // boundary would be 23:00, excluding every row. The new formula anchors
            // at max(base_ts) = 12:00, so the boundary is 11:00 and the 11:00/12:00
            // buckets survive.
            currentMicros = parseFloorPartialTimestamp("2024-09-11T00:00:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.321\t2024-09-10T11:00:00.000000Z
                            gbpusd\t1.322\t2024-09-10T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testRefreshLimitBoundaryWallClockEscapeHatch() throws Exception {
        // Same stale-ingestion setup as testRefreshLimitBoundaryUsesMaxBaseTimestamp,
        // but with the escape hatch on. The boundary reverts to the pre-frozen-zone
        // formula (wallClock - LIMIT), so every row falls below the boundary.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T10:00')" +
                            ",('gbpusd', 1.321, '2024-09-10T11:00')" +
                            ",('gbpusd', 1.322, '2024-09-10T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");

            currentMicros = parseFloorPartialTimestamp("2024-09-11T00:00:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    "sym\tprice\tts\n",
                    "price_1h order by sym, ts"
            );
        });
    }

    @Test
    public void testRefreshLimitWallClockEscapeHatchRejectsBackfill() throws Exception {
        // With the escape-hatch on, isBackfillableMatView returns false even
        // when REFRESH LIMIT is set -- the entry-point gate must reject INSERT
        // with the legacy "cannot modify materialized view" error. The
        // materialized_views().backfill_max_ts column must surface NULL too,
        // so the gate and the metadata stay consistent.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            assertCannotModifyMatView("insert into price_1h values('a', 1.0, '2024-09-10T09:00')");

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            assertQueryNoLeakCheck(
                    "view_name\tbackfill_max_ts\n" +
                            "price_1h\t\n",
                    "select view_name, backfill_max_ts from materialized_views()",
                    null
            );
        });
    }

    @Test
    public void testMatViewBackfillCopyRejectedWithRefreshLimit() throws Exception {
        // SQL COPY imports into an existing view through the parallel importer, which attaches partitions
        // through the view's TableWriter, outside the view's WAL where MatViewBackfillValidator checks
        // backfill at commit. So the compile-time gate refuses COPY into a materialized view even when its
        // REFRESH LIMIT lets INSERT backfill the frozen zone: for every spelling of the name, whatever the
        // COPY options, FROM stdin too, and whether the view is still empty (the bootstrap case) or not.
        // A refused COPY publishes no import task.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values ('a', 8.0, '2024-09-10T10:10'), ('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();
            assertQueryNoLeakCheck("count\n0\n", "select count() from price_1h", null, false, true);

            final String gateMessage = "cannot modify materialized view [view=price_1h]";
            assertExceptionNoLeakCheck("copy price_1h from 'test-numeric-headers.csv' with header true", 5, gateMessage);
            assertExceptionNoLeakCheck("copy \"price_1h\" from 'test-numeric-headers.csv' with header true", 5, gateMessage);
            assertExceptionNoLeakCheck("copy 'price_1h' from 'test-numeric-headers.csv' with header true", 5, gateMessage);
            assertExceptionNoLeakCheck("copy PRICE_1H from 'test-numeric-headers.csv' with header true", 5, gateMessage);
            assertExceptionNoLeakCheck(
                    "copy price_1h from 'x.csv' with header true timestamp 'ts' partition by DAY on error abort",
                    5,
                    gateMessage
            );
            assertExceptionNoLeakCheck("copy price_1h from stdin", 5, gateMessage);
            Assert.assertEquals(CopyImportContext.INACTIVE_COPY_ID, engine.getCopyImportContext().getActiveImportID());

            // Wall clock 12:30: anchor = min(12:00, 12:30) = 12:00; boundary = 11:00, so the
            // refresh builds the 12:00 bucket only.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("refresh materialized view price_1h full");
            drainQueues();
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
            assertExceptionNoLeakCheck("copy price_1h from 'test-numeric-headers.csv' with header true", 5, gateMessage);
            Assert.assertEquals(CopyImportContext.INACTIVE_COPY_ID, engine.getCopyImportContext().getActiveImportID());

            // ALTER, RENAME, UPDATE and TRUNCATE stay refused too
            assertCannotModifyMatView("alter table price_1h add column x int");
            assertCannotModifyMatView("rename table price_1h to price_1h_bak");
            assertCannotModifyMatView("update price_1h set price = 1.1");
            assertCannotModifyMatView("truncate table price_1h");
        });
    }

    @Test
    public void testMatViewBackfillBucketWholeManagedZoneRejected() throws Exception {
        // Validator at WAL commit rejects backfill that lands in or straddles a
        // bucket extending past the REFRESH LIMIT boundary's bucket floor.
        // With wall clock at 12:30 and limit=1h, boundary=11:30 -> boundary bucket
        // floor=11:00. A row at 11:30 sits in bucket [11:00, 12:00) which ends at
        // 12:00 > 11:00 -- the whole-txn rejection fires.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            try {
                execute("insert into price_1h values('a', 7.0, '2024-09-10T11:30')");
                Assert.fail("expected bucket-whole rejection");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // Frozen-zone backfill at 09:00 stays accepted -- bucket [09:00, 10:00)
            // ends at 10:00 <= boundary bucket floor 11:00.
            execute("insert into price_1h values('a', 1.0, '2024-09-10T09:00')");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T09:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillBucketWholeManagedZoneRejectedMonthsLimit() throws Exception {
        // Months-based REFRESH LIMIT exercises the driver.addMonths arithmetic in the
        // commit-time validator's boundary computation; the hours path is covered by
        // testMatViewBackfillBucketWholeManagedZoneRejected. limit=2 months, base max
        // 2024-12-01, wall clock 2024-12-15 -> boundary = addMonths(2024-12-01, -2)
        // = 2024-10-01 (already 1d-bucket aligned). A managed-zone row is rejected; a row
        // whose 1d bucket ends at-or-before 2024-10-01 is accepted.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-12-01T00:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1d refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d;"
            );
            execute("alter materialized view price_1d set refresh limit 2 months;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-12-15T00:00:00.000000Z");
            try {
                execute("insert into price_1d values('a', 7.0, '2024-10-15T00:00')");
                Assert.fail("expected bucket-whole rejection in the managed zone");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // Frozen-zone backfill at 2024-08-15 -- bucket [2024-08-15, 2024-08-16) ends
            // at-or-before the 2024-10-01 boundary bucket floor.
            execute("insert into price_1d values('a', 1.0, '2024-08-15T00:00')");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-08-15T00:00:00.000000Z
                            """),
                    "price_1d order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillInsertAcceptedWithRefreshLimit() throws Exception {
        // With REFRESH LIMIT set, the SQL INSERT entry-point gate accepts the
        // statement and the WAL commit-time validator accepts the row because
        // its bucket sits strictly below the boundary's bucket floor.
        // Pin currentMicros so the validator's anchor is deterministic; without
        // it the test would compare a ts in 2024 against the JVM wall clock and
        // accept trivially.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 2.0, '2024-09-10T11:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // Wall clock 12:30: anchor = min(11:00, 12:30) = 11:00; boundary = 10:00.
            // Snapped boundary bucket floor = 10:00 (1h sampling). Row at 09:00
            // sits in bucket [09:00, 10:00) -> bucketEnd = 10:00 == boundary
            // floor, accepted by the bucket-whole rule.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("insert into price_1h values('gbpusd', 1.5, '2024-09-10T09:00:00.000000Z')");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.5\t2024-09-10T09:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillFrontierAdvancesOnApplyNotCommit() throws Exception {
        // #3 regression: the commit-time validator (a WalPreCommitValidator pre-commit hook)
        // must NOT advance the in-memory backfill frontier. Advancing it before the txn is
        // durably sealed means a commit that fails to seal -- or is simply never applied --
        // leaves the refresh boundary permanently over-pinned (the frontier is a monotonic
        // CAS-max with no rollback). The frontier must advance only on the WAL apply path
        // (ApplyWal2TableJob.reconstructBackfillFrontier), after the data is committed.
        // The composite randomiser drains the WAL queue after every execute(), which would apply
        // the backfill INSERT before the assertion that it is still unapplied.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 2.0, '2024-09-10T11:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(state);
            Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());

            // Wall clock 12:30: anchor = min(11:00, 12:30) = 11:00, boundary = 10:00. Row at
            // 09:00 is frozen and accepted. The INSERT commits to the WAL (validator runs) but
            // we deliberately do NOT drain the WAL queue yet, so the txn is not applied.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("insert into price_1h values('gbpusd', 1.5, '2024-09-10T09:00:00.000000Z')");

            // Commit-time validation has run, but the txn is not applied: the frontier must
            // still be unset. (Pre-fix, the validator advanced it here.)
            Assert.assertEquals(
                    "validator must not advance the backfill frontier before the txn is applied",
                    Long.MIN_VALUE,
                    state.getBackfillFrontier()
            );

            // The apply path reconstructs the frontier from the committed backfill txn.
            drainQueues();
            Assert.assertTrue(
                    "frontier must be reconstructed on the apply path",
                    state.getBackfillFrontier() != Long.MIN_VALUE
            );
        });
    }

    @Test
    public void testMatViewBackfillFrontierPersistedBeforeDataCommit() throws Exception {
        // #1 regression: the backfill frontier must be persisted to _mv.s BEFORE the backfill data
        // is committed, so a crash between the data commit and a post-commit state write can never
        // leave applied backfill data whose frontier was lost (which a later max(base_ts) retreat
        // could then silently wipe -- the txn is already applied, so a restart never re-runs
        // reconstruct for it). We simulate the failing state write with a FilesFacade that fails the
        // _mv.s write during the backfill apply. With the fix the persist runs first, so its failure
        // aborts the apply and the data is NOT committed (the table suspends; consistency preserved);
        // the backfill then applies cleanly once the fault clears -- nothing is lost, just deferred.
        final AtomicBoolean failStateWrite = new AtomicBoolean(false);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failStateWrite.get() && Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 2.0, '2024-09-10T11:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(state);

            // Backfill a frozen-zone row (09:00, below the 10:00 boundary) with the _mv.s write
            // failing during apply.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            failStateWrite.set(true);
            execute("insert into price_1h values('gbpusd', 1.5, '2024-09-10T09:00:00.000000Z')");
            drainQueues();

            // The state write failed before the data commit, so the backfill must NOT be committed
            // and its frontier must NOT be marked persisted (pre-fix the persist ran after the
            // commit, so the row would be committed/visible with a lost frontier).
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("sym\tprice\tts\n"),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
            Assert.assertEquals(
                    "frontier must not be marked persisted when its state write failed",
                    Long.MIN_VALUE,
                    state.getPersistedBackfillFrontier()
            );

            // Clear the fault and resume: the backfill re-applies and the frontier becomes durable.
            failStateWrite.set(false);
            execute("alter materialized view price_1h resume wal");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.5\t2024-09-10T09:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
            Assert.assertTrue(
                    "frontier must be durably persisted to _mv.s after recovery",
                    state.getPersistedBackfillFrontier() != Long.MIN_VALUE
            );
        });
    }

    @Test
    public void testMatViewBackfillInsertRejectedWithoutRefreshLimit() throws Exception {
        // Without REFRESH LIMIT set, INSERT must still be rejected -- the gate
        // returns isBackfillableMatView=false so the existing "cannot modify materialized
        // view" error fires.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            assertCannotModifyMatView("insert into price_1h values('gbpusd', 1.5, '2024-09-10T10:00:00.000000Z')");
        });
    }

    @Test
    public void testMaterializedViewsBackfillMaxTs() throws Exception {
        // materialized_views().backfill_max_ts surfaces the current frozen-zone
        // cutoff. NULL when REFRESH LIMIT is not set; otherwise the boundary's
        // bucket floor in the base table's units.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 1.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");

            // No REFRESH LIMIT set -- backfill_max_ts is NULL.
            assertQueryNoLeakCheck(
                    "view_name\tbackfill_max_ts\n" +
                            "price_1h\t\n",
                    "select view_name, backfill_max_ts from materialized_views()",
                    null
            );

            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // With 1h limit and wall clock 12:30, boundary = min(12:00, 12:30) - 1h
            // = 11:00. Bucket floor for 1h sampling is also 11:00 (already aligned).
            assertQueryNoLeakCheck(
                    "view_name\tbackfill_max_ts\n" +
                            "price_1h\t2024-09-10T11:00:00.000000Z\n",
                    "select view_name, backfill_max_ts from materialized_views()",
                    null
            );
        });
    }

    @Test
    public void testRefreshFullPreservesFrozenZone() throws Exception {
        // Plain REFRESH MATERIALIZED VIEW ... FULL preserves rows below the
        // REFRESH LIMIT boundary (the frozen zone). The user-backfilled row at
        // 09:00 survives a FULL refresh that recomputes the managed-zone bucket
        // [12:00, 13:00) from the base table.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // Wall clock 12:30: boundary = min(12:00, 12:30) - 1h = 11:00.
            // Bucket [09:00, 10:00) ends at 10:00 <= 11:00 -> frozen zone.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("insert into price_1h values('a', 1.0, '2024-09-10T09:00')");
            drainQueues();

            execute("refresh materialized view price_1h full;");
            drainQueues();

            // Backfill row at 09:00 survives; managed-zone bucket 12:00 is refreshed from base.
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T09:00:00.000000Z
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testRefreshFullPreservesFrozenZoneAfterBasePartitionDrop() throws Exception {
        // Regression: the frozen-zone boundary must not retreat when max(base_ts)
        // drops. Dropping the most-recent base partition lowers max(base_ts), so an
        // anchor of min(max(base_ts), now) would pull the boundary backwards and the
        // next FULL refresh would emit a REPLACE_RANGE whose lo sat below an
        // already-accepted frozen-zone backfill row, deleting it (and recomputing the
        // base bucket instead). The anchor max(max(base_ts), max(view_ts)) keeps the
        // boundary pinned at the view's high-water mark (the orphaned 09-13 bucket),
        // so the backfill survives.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // Base data spans below the backfill (09-10T12:00) up to a recent
            // partition (09-13T12:00); the low row keeps base_min below the backfill
            // so a retreating FULL refresh would otherwise reach down and wipe it.
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-09-10T12:00')" +
                            ",('a', 6.0, '2024-09-12T12:00')" +
                            ",('a', 9.0, '2024-09-13T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 2 days;");
            drainQueues();

            // Wall clock 09-13T12:30: anchor = min(09-13T12:00, now) = 09-13T12:00,
            // boundary = 09-11T12:00. First refresh publishes that floor and
            // materialises the managed-zone buckets 09-12 and 09-13.
            currentMicros = parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            // Backfill a frozen-zone row well below the published floor.
            execute("insert into price_1h values('a', 1.0, '2024-09-10T18:00')");
            drainQueues();

            // Drop the most-recent base partition. max(base_ts) falls to 09-12T12:00,
            // which would retreat the boundary to 09-10T12:00 without the clamp.
            execute("alter table base_price drop partition list '2024-09-13'");
            drainWalQueue();

            execute("refresh materialized view price_1h full;");
            drainQueues();

            // The backfill at 09-10T18:00 survives (boundary clamped at 09-11T12:00).
            // 09-12 is recomputed from base; 09-13 stays as a stale orphan because its
            // base partition is gone (the documented "FULL does not wipe stale buckets"
            // tradeoff). Crucially, NO row appears at 09-10T12:00 -- that would mean the
            // boundary retreated and the REPLACE_RANGE recomputed it while deleting the
            // 09-10T18:00 backfill.
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T18:00:00.000000Z
                            a\t6.0\t2024-09-12T12:00:00.000000Z
                            a\t9.0\t2024-09-13T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillMultiRowAllFrozenAccepted() throws Exception {
        // Multi-row insert where every row sits in the frozen zone is accepted.
        // The validator gates on the txn's max-row timestamp.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // Boundary 11:00, snapped 11:00. Buckets [08:00,09:00) and [09:00,10:00)
            // both end at-or-before 11:00 -> accepted. Direct INSERT into a mat view
            // is row-by-row (it does not re-aggregate through the SAMPLE BY), so all
            // three inserted rows land verbatim.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute(
                    "insert into price_1h values" +
                            "('a', 1.0, '2024-09-10T08:00')" +
                            ",('a', 2.0, '2024-09-10T09:00')" +
                            ",('a', 3.0, '2024-09-10T09:30')"
            );
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T08:00:00.000000Z
                            a\t2.0\t2024-09-10T09:00:00.000000Z
                            a\t3.0\t2024-09-10T09:30:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillMultiRowStraddlingBoundaryRejected() throws Exception {
        // Multi-row insert where the min row is in the frozen zone but the max
        // row straddles the boundary. The whole txn must be rejected because
        // the validator inspects the max-row's bucket.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            try {
                execute(
                        "insert into price_1h values" +
                                "('a', 1.0, '2024-09-10T08:00')" +
                                ",('a', 2.0, '2024-09-10T11:30')"
                );
                Assert.fail("expected bucket-whole rejection on straddling txn");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // Mat view stays empty -- the whole txn was rolled back, including the frozen row.
            assertQueryNoLeakCheck(
                    "sym\tprice\tts\n",
                    "price_1h order by sym, ts"
            );
        });
    }

    @Test
    public void testMatViewBackfillFrontierSurvivesBaseRetreatBeforeFirstRefresh() throws Exception {
        // Regression for the pre-first-refresh data-loss window. A backfill accepted into a
        // view that has NOT yet been refreshed cannot be protected by max(view_ts): the
        // backfilled row IS the view's max, so anchoring on max(base_ts, view_ts) and then
        // dropping the most-recent base partition would pull the boundary back over the
        // backfill and a FULL refresh would wipe it. The validator records the anchor it
        // accepted against (backfillFrontier); folding that into the refresh anchor pins the
        // boundary at-or-above it, so the backfill survives.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-09-10T12:00')" +
                            ",('a', 9.0, '2024-09-13T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 2 days;");
            drainQueues();

            // Wall clock 09-13T12:30; anchor = min(max(base)=09-13T12:00, now) = 09-13T12:00,
            // boundary = 09-11T12:00. The view has NEVER been refreshed -- this is the
            // bootstrap window. Backfill a frozen-zone row below the boundary: accepted, and
            // the apply path records the minimal protective frontier 09-12T19:00
            // (bucket end 09-10T19:00 + LIMIT).
            currentMicros = parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z");
            execute("insert into price_1h values('a', 1.0, '2024-09-10T18:00')");
            drainQueues();

            // Drop the most-recent base partition: max(base_ts) retreats to 09-10T12:00.
            // Without the backfill frontier the refresh would anchor on max(base=09-10T12:00,
            // view_ts=09-10T18:00) = 09-10T18:00, boundary 09-08T18:00, and REPLACE_RANGE
            // [09-08T18:00,...) would recompute (wipe) the 09-10T18:00 backfill from a base
            // that no longer has that row. The frontier keeps the boundary at 09-10T19:00,
            // exactly at the backfilled bucket's exclusive end.
            execute("alter table base_price drop partition list '2024-09-13'");
            drainWalQueue();

            execute("refresh materialized view price_1h full;");
            drainQueues();

            // The backfill at 09-10T18:00 survives (boundary stayed at 09-10T19:00, so the
            // row remains in the frozen zone the refresh never touches).
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T18:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillFrontierSurvivesClockRetreat() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-09-10T09:00')" +
                            ",('a', 9.0, '2024-09-10T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // At 12:30 the boundary is 11:00. The backfill lands in the frozen
            // [10:00, 11:00) bucket and records a 12:00 protective frontier.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("insert into price_1h values('a', 1.0, '2024-09-10T10:00')");
            drainQueues();

            // Move the wall clock behind the recorded frontier. Capping the combined
            // data/backfill frontier by now would retreat the boundary to 10:30, whose
            // bucket floor lets FULL refresh delete the accepted 10:00 backfill.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T10:00:00.000000Z
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewFrozenBoundarySurvivesClockRetreatWithoutBackfill() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-09-09T12:00')" +
                            ",('a', 7.0, '2024-09-11T13:00')" +
                            ",('a', 9.0, '2024-09-13T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 day;");
            drainQueues();

            // Materialize the 09-11 bucket, then advance the frozen floor past it.
            currentMicros = parseFloorPartialTimestamp("2024-09-11T14:00:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();
            currentMicros = parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            // Remove the source partition and move the clock backward. Without the
            // committed-floor clamp, 09-11 becomes managed again and FULL deletes
            // the now-orphaned view bucket because the base no longer recomputes it.
            execute("alter table base_price drop partition list '2024-09-11'");
            drainWalQueue();
            currentMicros = parseFloorPartialTimestamp("2024-09-12T12:30:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t7.0\t2024-09-11T13:00:00.000000Z
                            """),
                    "price_1h where ts = '2024-09-11T13:00'",
                    "ts",
                    true,
                    false
            );
        });
    }

    @Test
    public void testMatViewBackfillFrontierSurvivesBaseRetreatMonthsLimit() throws Exception {
        // R3 regression: a months-based REFRESH LIMIT must protect a frozen backfill across a
        // max(base_ts) retreat just like an hours limit. The frontier records the minimal anchor
        // for the backfilled bucket; the refresh recovers the boundary by subtracting the limit.
        // For a months limit that subtraction is calendar arithmetic (addMonths), which clamps
        // day-of-month, so a naive bucketEnd+LIMIT anchor round-trips strictly BELOW bucketEnd at
        // a month-end bucket and the refresh's REPLACE_RANGE would wipe the backfill. The frontier
        // (safeBackfillAnchor) must compensate so the recovered boundary stays at-or-above bucketEnd.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-07-15T12:00')" +
                            ",('a', 6.0, '2024-08-20T12:00')" +
                            ",('a', 9.0, '2024-10-05T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1d refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d;"
            );
            execute("alter materialized view price_1d set refresh limit 2 months;");
            drainQueues();

            // Wall 2024-10-10. anchor = min(max(base)=10-05, now) = 10-05; boundary floor =
            // round(addMonths(10-05,-2)) = 08-05. Backfill bucket [07-30, 07-31) ends at 07-31
            // <= 08-05 -> accepted. The bucket end 07-31 is a month-end that clamps under
            // addMonths(+2)->09-30, whose inverse addMonths(-2)->07-30 lands BELOW 07-31.
            currentMicros = parseFloorPartialTimestamp("2024-10-10T00:00:00.000000Z");
            execute("insert into price_1d values('a', 1.0, '2024-07-30T06:00')");
            drainQueues();

            // Retreat max(base_ts) to 08-20 by dropping the recent partition. 08-20 sits ABOVE
            // the backfill's 07-31 bucket end, so the FULL refresh's REPLACE_RANGE hi reaches it;
            // whether the backfill is wiped depends only on whether the recovered boundary stays
            // at-or-above 07-31.
            execute("alter table base_price drop partition list '2024-10-05'");
            drainWalQueue();

            execute("refresh materialized view price_1d full;");
            drainQueues();

            // The backfill at 07-30 must survive (boundary >= its 07-31 bucket end despite the
            // lossy addMonths round-trip); 08-20 is the recomputed managed-zone bucket.
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-07-30T06:00:00.000000Z
                            a\t6.0\t2024-08-20T00:00:00.000000Z
                            """),
                    "price_1d order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillTimeZoneAlignedRefreshLimit() throws Exception {
        // R3 regression: a tz-aligned view must bucket the validator (and the frozen floor) on the
        // SAME tz-aware grid the refresh REPLACE_RANGE uses, so an accepted backfill is never
        // overwritten. For Asia/Kolkata (+5:30) with SAMPLE BY 1h the bucket boundaries sit at :30
        // past the UTC hour. Pre-fix the validator bucketed tz-blind (:00) and accepted a row the
        // tz-aware refresh then silently wiped.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-09-10T08:00')" +
                            ",('a', 9.0, '2024-09-10T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price " +
                            "sample by 1h align to calendar time zone 'Asia/Kolkata';"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // anchor = min(12:00, 12:30) = 12:00, boundary 11:00 UTC; tz-aware bucket floor
            // (boundaries at :30) = 10:30 UTC.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");

            // A row in the tz-aware managed zone -- bucket [10:30,11:30) ends at 11:30 > 10:30 --
            // must be rejected (pre-fix it was accepted on the tz-blind grid, then wiped).
            try {
                execute("insert into price_1h values('a', 1.0, '2024-09-10T10:30')");
                Assert.fail("expected rejection: row falls in the tz-aware managed zone");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // A row strictly in the tz-aware frozen zone -- bucket [09:30,10:30) ends at 10:30 ==
            // floor -- is accepted and survives the refresh.
            execute("insert into price_1h values('a', 1.0, '2024-09-10T09:45')");
            drainQueues();

            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T09:45:00.000000Z
                            """),
                    "price_1h where price = 1.0",
                    "ts",
                    true,
                    false
            );
        });
    }

    @Test
    public void testMatViewBackfillTimeZoneAlignedSuperDayDstRefreshLimit() throws Exception {
        // R3 regression (super-day + DST path): a 1d view aligned to a DST zone buckets on the
        // local-calendar grid via TimezoneFloorTimestampSampler in the validator, matching the
        // refresh's TimeZoneIntervalIterator. A frozen-zone backfill must survive the refresh.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-01-10T12:00')" +
                            ",('a', 9.0, '2024-01-20T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1d refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price " +
                            "sample by 1d align to calendar time zone 'Europe/Berlin';"
            );
            execute("alter materialized view price_1d set refresh limit 2 days;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-01-20T18:00:00.000000Z");
            // Old row, clearly in the frozen zone (well below the ~01-17 boundary): accepted and
            // must survive the refresh on the local-calendar grid.
            execute("insert into price_1d values('a', 1.0, '2024-01-12T10:00')");
            drainQueues();

            execute("refresh materialized view price_1d full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-01-12T10:00:00.000000Z
                            """),
                    "price_1d where price = 1.0",
                    "ts",
                    true,
                    false
            );
        });
    }

    @Test
    public void testMatViewBackfillPeriodViewSurvivesPeriodRefresh() throws Exception {
        // R4 check (agent F2): a period mat view's timer range-refresh skips the frozen-boundary
        // clamp, but its lower bound is lastPeriodHi (the high-water mark of completed periods, near
        // now), never the frozen zone -- so a frozen backfill must survive a period refresh.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values" +
                            " ('gbpusd', 1.0, '2023-09-10T12:00')" +
                            ",('gbpusd', 2.0, '2023-12-31T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh period(length 24h) as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 2 months;");
            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.000000Z");
            drainQueues();

            // Backfill a frozen-zone row (well before the ~2023-11 boundary). Accepted.
            execute("insert into price_1h values('gbpusd', 9.0, '2023-09-15T08:00')");
            drainQueues();

            // Advance the clock so a new period completes and fire another period refresh.
            currentMicros = parseFloorPartialTimestamp("2024-01-03T01:01:01.000000Z");
            execute("insert into base_price values('gbpusd', 3.0, '2024-01-02T12:00')");
            drainQueues();

            // The frozen backfill survives the period range refresh.
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t9.0\t2023-09-15T08:00:00.000000Z
                            """),
                    "price_1h where price = 9.0",
                    "ts",
                    true,
                    false
            );
        });
    }

    @Test
    public void testMatViewBackfillTimeZoneAlignedMidnightDstRefreshLimit() throws Exception {
        // R4 regression: for a super-day view aligned to a DST zone, the validator must bucket on the refresh's own
        // grid, the TimeZoneIntervalIterator one. Africa/Cairo falls back at local midnight, the day-bucket boundary:
        // local 2023-10-26 23:00-24:00 repeats, and both passes belong to the day 2023-10-26, which spans
        // [2023-10-25T21:00, 2023-10-26T22:00). The local midnight that ends the repeated hour occurs once, at
        // 2023-10-26T22:00, so the day after the shift starts there and the iterator joins no buckets: a row in the
        // day before is frozen, survives the refresh, and the validator accepts it.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2023-10-20T12:00')" +
                            ",('a', 9.0, '2023-10-27T01:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1d refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price " +
                            "sample by 1d align to calendar time zone 'Africa/Cairo';"
            );
            execute("alter materialized view price_1d set refresh limit 1 hour;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2023-10-27T01:30:00.000000Z");
            // The boundary's bucket is local 2023-10-27, which starts at 2023-10-26T22:00, the floor. A row at
            // 22:30 lands in that managed bucket and must be rejected.
            try {
                execute("insert into price_1d values('a', 1.0, '2023-10-26T22:30')");
                Assert.fail("expected rejection: row falls in the managed bucket");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // Rows of the days before the floor, the fall-back day included, are frozen and survive the refresh.
            execute("insert into price_1d values('a', 1.0, '2023-10-23T12:00'), ('a', 1.0, '2023-10-25T21:30')");
            drainQueues();

            execute("refresh materialized view price_1d full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2023-10-23T12:00:00.000000Z
                            a\t1.0\t2023-10-25T21:30:00.000000Z
                            """),
                    "price_1d where price = 1.0",
                    "ts",
                    true,
                    false
            );
        });
    }

    @Test
    public void testMatViewBackfillTimeZoneDstFoldInsideBucketRefreshLimit() throws Exception {
        // R4 regression: for a super-day view aligned to a DST zone whose bucket line falls in the repeated hour of a
        // fall-back, the refresh's TimeZoneIntervalIterator joins the buckets on both sides of the shift, pulling
        // REPLACE_RANGE.lo a full bucket below the plain local floor. The validator must bucket on that same grid or
        // it accepts a row the refresh then wipes. Europe/Berlin falls back on 2024-10-27 at 01:00 UTC, which repeats
        // local 02:00-03:00, and OFFSET '02:30' puts the day line at local 02:30, inside the repeated hour.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 5.0, '2024-10-20T12:00')" +
                            ",('a', 9.0, '2024-10-27T11:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1d refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price " +
                            "sample by 1d align to calendar time zone 'Europe/Berlin' with offset '02:30';"
            );
            execute("alter materialized view price_1d set refresh limit 1 hour;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-10-27T11:30:00.000000Z");
            // The boundary's bucket starts at local 2024-10-27 02:30, in the repeated hour, so the iterator joins it
            // with the bucket below: the floor is local 2024-10-26 02:30, 2024-10-26T00:30. A row at 2024-10-26T12:00
            // lies below the plain floor but in the joined (managed) bucket, and must be rejected.
            try {
                execute("insert into price_1d values('a', 1.0, '2024-10-26T12:00')");
                Assert.fail("expected rejection: row falls in the joined managed bucket");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // A row strictly below the joined floor is frozen and survives the refresh.
            execute("insert into price_1d values('a', 1.0, '2024-10-25T12:00')");
            drainQueues();

            execute("refresh materialized view price_1d full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-10-25T12:00:00.000000Z
                            """),
                    "price_1d where price = 1.0",
                    "ts",
                    true,
                    false
            );
        });
    }

    @Test
    public void testMatViewExtendRefreshLimitOverwritesBackfillInNewlyManagedRange() throws Exception {
        // backfillFrontier must NOT wrongly pin the boundary across an ALTER that EXTENDS the
        // limit. Extending grows the managed zone downward; a row backfilled into what used
        // to be the frozen zone becomes managed under the new limit and is recomputed
        // (overwritten) on the next refresh, as the PR documents. This guards that the
        // frontier (and the absence of a monotonic floor clamp) keeps EXTEND working.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price values" +
                            "('a', 7.0, '2024-09-10T08:00')" +
                            ",('a', 9.0, '2024-09-10T12:00')"
            );
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // Under 1h: anchor = min(12:00, 12:30) = 12:00, boundary = 11:00. Backfill 09:00
            // (frozen, below 11:00) is accepted; backfillFrontier records 12:00.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("insert into price_1h values('a', 1.0, '2024-09-10T09:00')");
            drainQueues();

            // Sanity: the backfilled 09:00 row is present before the extend.
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T09:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );

            // Extend the limit so the managed zone now reaches down past 09:00.
            execute("alter materialized view price_1h set refresh limit 12 hour;");
            drainQueues();

            // Refresh under 12h: anchor = 12:00 (base/view/frontier all <= 12:00), boundary
            // 00:00. 09:00 is now in the managed zone and is recomputed from base, which has
            // no 09:00 row -> the backfill is overwritten (removed). 08:00 and 12:00 are the
            // base-derived managed-zone buckets.
            execute("refresh materialized view price_1h full;");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t7.0\t2024-09-10T08:00:00.000000Z
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillRefreshDoesNotOverwriteAcceptedRow() throws Exception {
        // C1 regression: the validator and refresh must agree on a boundary so
        // the next refresh's REPLACE_RANGE never wipes a row that the
        // commit-time validator just accepted. The fix publishes the refresh
        // tick's snapped REPLACE_RANGE.lo (bucket floor) on MatViewState and
        // the validator clamps its own snapped floor to min(own, published).
        //
        // Sequence: refresh ticks at wall 11:30 with max(base_ts) = 11:00,
        // boundary = 10:00, published floor = 10:00. Wall advances, more base
        // ingest brings max(base_ts) = 13:00. User backfills a row at 10:30
        // (bucket [10:00, 11:00), end = 11:00). Without the published-floor
        // clamp, the validator would compute floor = 12:00 and accept the row.
        // The next refresh's REPLACE_RANGE covers [10:00, ...) and would wipe
        // it. With the clamp, the validator's effective floor stays at 10:00
        // and the row is rejected.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T11:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // Refresh tick 1: anchor = min(11:00, 11:30) = 11:00, boundary = 10:00.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            // Base table advances. Wall clock advances. The validator's own
            // boundary would now move to 12:00 (anchor = min(13:00, 13:30) = 13:00).
            // The published anchor from the last refresh tick is still 11:00, so
            // the validator clamps to it -- boundary stays 10:00.
            execute("insert into base_price values('a', 9.0, '2024-09-10T13:00')");
            drainWalQueue();
            currentMicros = parseFloorPartialTimestamp("2024-09-10T13:30:00.000000Z");
            try {
                execute("insert into price_1h values('a', 1.0, '2024-09-10T10:30')");
                Assert.fail("expected rejection clamped by published anchor");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // Frozen-zone row strictly below the published boundary is accepted.
            execute("insert into price_1h values('a', 5.0, '2024-09-10T08:00')");
            drainQueues();

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t5.0\t2024-09-10T08:00:00.000000Z
                            a\t9.0\t2024-09-10T11:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testRefreshFullEscapeHatchWipesFrozenZone() throws Exception {
        // With the wall-clock escape hatch on, FULL falls back to the pre-feature
        // wipe-and-reinsert: truncateSoft runs and any user backfill that landed
        // in the frozen zone disappears.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // Toggle the escape hatch off briefly to backfill (the entry gate
            // would otherwise reject). Reinstate it before FULL.
            node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "false");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("insert into price_1h values('a', 1.0, '2024-09-10T09:00')");
            drainQueues();

            node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            // Escape hatch on: FULL wiped everything and refreshed from base.
            // Boundary = 11:30 (wall - 1h), so only the 12:00 bucket survives.
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMaterializedViewsBackfillMaxTsMonthsLimit() throws Exception {
        // Months-based REFRESH LIMIT exercises the addMonths arithmetic path
        // (driver.addMonths) instead of fromHours.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 1.0, '2024-12-01T00:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1d refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d;"
            );
            execute("alter materialized view price_1d set refresh limit 2 months;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-12-15T00:00:00.000000Z");

            // Anchor = min(2024-12-01, 2024-12-15) = 2024-12-01. addMonths(2024-12-01, -2)
            // = 2024-10-01. Sampling by 1d, so the bucket floor is 2024-10-01.
            assertQueryNoLeakCheck(
                    "view_name\tbackfill_max_ts\n" +
                            "price_1d\t2024-10-01T00:00:00.000000Z\n",
                    "select view_name, backfill_max_ts from materialized_views()",
                    null
            );
        });
    }

    @Test
    public void testMatViewBackfillFiveMinuteSampling() throws Exception {
        // Validator behaviour with sub-hour sampling. Bucket width = 5m, so
        // the bucket floor sits on 5-minute multiples and the validator's
        // rejection threshold shifts by the same granularity.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_5m refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 5m;"
            );
            execute("alter materialized view price_5m set refresh limit 1 hour;");
            drainQueues();

            // Wall 12:30, anchor 12:00, boundary 11:00, snapped 11:00 (5m-aligned).
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");

            // Bucket [10:55, 11:00) ends at 11:00 == boundary -> accepted.
            execute("insert into price_5m values('a', 1.0, '2024-09-10T10:55')");
            drainQueues();

            // Bucket [11:00, 11:05) ends at 11:05 > 11:00 -> rejected.
            try {
                execute("insert into price_5m values('a', 2.0, '2024-09-10T11:00')");
                Assert.fail("expected rejection at 5-minute boundary");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T10:55:00.000000Z
                            """),
                    "price_5m order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMatViewBackfillRejectedAfterShrinkLimit() throws Exception {
        // C1' regression: ALTER SET REFRESH LIMIT shrinking the limit between
        // a refresh tick's publish and a user commit must not let the user
        // commit slip into refresh's already-locked-in REPLACE_RANGE.
        //
        // Sequence: refresh at wall 12:30 under LIMIT=2h. Anchor = min(12:00,
        // 12:30) = 12:00. Refresh's REPLACE_RANGE.lo = 10:00 (snapped).
        // Published floor = 10:00. ALTER LIMIT to 1h. User backfills at ts =
        // 10:30. Validator under LIMIT_now = 1h would compute its own snapped
        // floor at 11:00 -- without the published-floor clamp it would accept
        // the row, which the next refresh's REPLACE_RANGE [10:00, ...) would
        // wipe. With the clamp the effective floor is min(11:00, 10:00) =
        // 10:00 and the bucket [10:00, 11:00) is rejected.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 9.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 2 hour;");
            drainQueues();

            // Refresh under 2h: floor = 10:00.
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("refresh materialized view price_1h full;");
            drainQueues();

            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            try {
                execute("insert into price_1h values('a', 1.0, '2024-09-10T10:30')");
                Assert.fail("expected rejection clamped by published floor (was 10:00 under 2h)");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }

            // A row strictly below the published floor is still acceptable.
            execute("insert into price_1h values('a', 5.0, '2024-09-10T08:00')");
            drainQueues();

            // 08:00 is the user backfill we just accepted; 12:00 is the
            // refresh-filled row from the earlier FULL under LIMIT=2h.
            assertQueryNoLeakCheck(
                    replaceExpectedTimestamp("""
                            sym\tprice\tts
                            a\t5.0\t2024-09-10T08:00:00.000000Z
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            """),
                    "price_1h order by ts",
                    "ts",
                    true,
                    true
            );
        });
    }

    @Test
    public void testMaterializedViewsBackfillMaxTsMixedDrivers() throws Exception {
        // C2' regression: materialized_views().backfill_max_ts must be correct
        // for every row even when consecutive views have different timestamp
        // drivers (MICROS vs NANOS). The cursor's sampler cache must be keyed
        // on the driver as well as (interval, unit) -- without that, a MICROS
        // sampler is reused for a NANOS view and the published bucket floor is
        // mis-rounded by ~1000x.
        assertMemoryLeak(() -> {
            execute(
                    "create table base_us (" +
                            "  sym symbol, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create table base_ns (" +
                            "  sym symbol, price double, ts timestamp_ns" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_us values('a', 1.0, '2024-09-10T12:00')");
            execute("insert into base_ns values('a', 1.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view view_us refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_us sample by 1h;"
            );
            execute(
                    "create materialized view view_ns refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_ns sample by 1h;"
            );
            execute("alter materialized view view_us set refresh limit 1 hour;");
            execute("alter materialized view view_ns set refresh limit 1 hour;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");

            // Both views: anchor = min(12:00, 12:30) = 12:00. boundary = 11:00.
            // Snapped (1h bucket) = 11:00. backfill_max_ts in micros = same wall.
            // The cursor reads the two views one after the other, in the order of the view graph's hash map, which
            // promises none: either order puts views of both drivers next to each other.
            assertQueryNoLeakCheck(
                    "view_name\tbackfill_max_ts\n" +
                            "view_ns\t2024-09-10T11:00:00.000000Z\n" +
                            "view_us\t2024-09-10T11:00:00.000000Z\n",
                    "select view_name, backfill_max_ts from materialized_views() order by view_name",
                    null
            );
        });
    }

    @Test
    public void testMaterializedViewsBackfillMaxTsSharedBaseReusesReader() throws Exception {
        // Two mat views over the SAME base table: the cursor resolves max(base_ts) once and
        // memoizes it by (base token, base writer txn), so the second row reuses the cached
        // value instead of opening a second base reader. Both views are manual-deferred and
        // never refreshed, so they share the same applied base txn and therefore the same
        // cache key. backfill_max_ts must still be correct on the memo-hit row.
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  sym symbol, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 1.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view view_a refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute(
                    "create materialized view view_b refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view view_a set refresh limit 1 hour;");
            execute("alter materialized view view_b set refresh limit 1 hour;");
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");

            // Both views: anchor = min(12:00, 12:30) = 12:00, boundary = 11:00, snapped
            // (1h bucket) = 11:00. The second row (view_b) is served from the base-reader memo.
            assertQueryNoLeakCheck(
                    "view_name\tbackfill_max_ts\n" +
                            "view_a\t2024-09-10T11:00:00.000000Z\n" +
                            "view_b\t2024-09-10T11:00:00.000000Z\n",
                    "select view_name, backfill_max_ts from materialized_views() order by view_name",
                    null
            );
        });
    }

    @Test
    public void testValidatorPicksUpBaseDropRecreate() throws Exception {
        // The validator caches (baseToken, baseTxn, maxBaseTs) by reference
        // identity of the base token. After DROP TABLE + CREATE TABLE with
        // the same name, the new TableToken instance differs from the cached
        // one, so the cache invalidates and the validator picks up the new
        // max(base_ts). Confirms a refactor to name-based caching would not
        // silently break consistency.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 1.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute("alter materialized view price_1h set refresh limit 1 hour;");
            drainQueues();

            // Warm the validator's per-writer cache with one backfill against
            // base@12:00 (boundary 11:00, bucket [09:00, 10:00) accepted).
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("insert into price_1h values('a', 5.0, '2024-09-10T09:00')");
            drainQueues();

            // Drop and recreate base with a much earlier max(base_ts). The
            // validator's cache must invalidate (new token instance) -- if it
            // returned the stale 12:00 max, the new boundary computation would
            // still allow 09:00 rows. Under the fresh max=09:00 boundary=08:00,
            // and a backfill at 08:30 should now be rejected.
            execute("drop table base_price");
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym symbol, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('a', 1.0, '2024-09-10T09:00')");
            drainWalQueue();

            try {
                execute("insert into price_1h values('a', 7.0, '2024-09-10T08:30')");
                Assert.fail("expected rejection under new (lower) base max_ts");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }
            // Drain any pending invalidation/refresh work scheduled by the drop+recreate
            // before this test exits so the next test starts from a clean engine state.
            drainQueues();
        });
    }

    @Test
    public void testRefreshSkipsUnchangedBuckets() throws Exception {
        // Verify that incremental refresh skips unchanged SAMPLE BY buckets.
        assertMemoryLeak(() -> {
            TestTimestampCounterFactory.COUNTER.set(0);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL;"
            );

            final String viewSql = "select ts, test_timestamp_counter(ts) ts0, max(price) max_price " +
                    "from base_price " +
                    "sample by 1d";
            createMatView(viewSql);

            execute("insert into base_price(price, ts) values (1.320, '2024-01-01T00:01'), (1.321, '2024-01-30T00:01');");

            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);

            // The function must have been called for two days only although the full interval is 30 days.
            Assert.assertEquals(2, TestTimestampCounterFactory.COUNTER.get());

            final String expected = """
                    ts\tts0\tmax_price
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1.32
                    2024-01-30T00:00:00.000000Z\t2024-01-30T00:00:00.000000Z\t1.321
                    """;
            assertQuery(viewSql + " order by ts")
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery("price_1h order by ts")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testRefreshAcrossSplitParentAppend() throws Exception {
        // The refresh pins its base reader before an O3 split. An O3 row at the parent's max timestamp
        // must not be appended in place over the parent's tail, which the pinned reader still reads.
        assertRefreshAcrossSplitParentAppend("CREATE TABLE base (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", false);
    }

    @Test
    public void testRefreshAcrossSplitParentAppendDedup() throws Exception {
        // Refresh across a base-table split with a nonduplicate dedup key: the O3 row's s differs.
        assertRefreshAcrossSplitParentAppend("CREATE TABLE base (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)", false);
    }

    @Test
    public void testRefreshAcrossSplitParentAppendDedupMergeAppend() throws Exception {
        assertRefreshAcrossSplitParentAppend("CREATE TABLE base (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)", true);
    }

    @Test
    public void testRefreshAcrossSplitParentAppendMergeAppend() throws Exception {
        // merge-append appends past the end of the column files, so there is no split layout to assert
        assertRefreshAcrossSplitParentAppend("CREATE TABLE base (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", true);
    }

    @Test
    public void testResumeSuspendMatView() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        // wal_tables() includes an adaptive epoch timestamp; this mode-independent suspend/resume test
        // needs deterministic output.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP, extra_col long" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-01-01T01:01:01.842574Z\t2024-01-01T01:01:01.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1
                            """);

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));

            // suspend mat view
            execute("alter materialized view price_1h suspend wal");

            execute("insert into base_price(sym, price, ts) values('jpyusd', 103.14, '2024-09-10T13:04')");
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));

            // the view's first refresh wrote the view state event that persists the base table id and its data commit
            assertQuery("wal_tables()")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs
                            base_price\tfalse\t2\t0\t2\t\t\t0\t0\t0\t-1\t
                            price_1h\ttrue\t2\t0\t4\t\t\t0\t0\t0\t-1\t
                            """);

            // resume mat view
            execute("alter materialized view price_1h resume wal");
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.14\t2024-09-10T13:00:00.000000Z
                                    """));

            assertQuery("wal_tables()")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs
                            base_price\tfalse\t2\t0\t2\t\t\t0\t0\t0\t-1\t
                            price_1h\tfalse\t4\t0\t4\t\t\t0\t0\t0\t-1\t
                            """);

            // suspend mat view again
            execute("alter materialized view price_1h suspend wal");

            execute("insert into base_price(sym, price, ts) values('jpyusd', 103.17, '2024-09-10T13:22')");
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.14\t2024-09-10T13:00:00.000000Z
                                    """));

            assertQuery("wal_tables()")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs
                            base_price\tfalse\t3\t0\t3\t\t\t0\t0\t0\t-1\t
                            price_1h\ttrue\t4\t0\t6\t\t\t0\t0\t0\t-1\t
                            """);

            // resume mat view from txn; the view's WAL starts with the view state event that persisted the base
            // table id at its first refresh, so its transactions are one higher than without it
            execute("alter materialized view price_1h resume wal from txn 4");
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.17\t2024-09-10T13:00:00.000000Z
                                    """));

            assertQuery("wal_tables()")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs
                            base_price\tfalse\t3\t0\t3\t\t\t0\t0\t0\t-1\t
                            price_1h\tfalse\t6\t0\t6\t\t\t0\t0\t0\t-1\t
                            """);
        });
    }

    @Test
    public void testSampleByDST() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute(
                    "insert into base_price values" +
                            " ('gbpusd', 1.320, '2024-10-26T00:00')" +
                            ",('gbpusd', 1.321, '2024-10-26T01:00')" +
                            ",('gbpusd', 1.324, '2024-10-27T00:00')" +
                            ",('gbpusd', 1.325, '2024-10-27T01:00')" +
                            ",('gbpusd', 1.326, '2024-10-27T02:00')" +
                            ",('gbpusd', 1.327, '2024-10-28T00:00')" +
                            ",('gbpusd', 1.328, '2024-10-28T01:00')"
            );
            drainQueues();

            final String expected = """
                    sym\tfirst\tlast\tcount\tts
                    gbpusd\t1.32\t1.321\t2\t2024-10-25T22:00:00.000000Z
                    gbpusd\t1.324\t1.326\t3\t2024-10-26T22:00:00.000000Z
                    gbpusd\t1.327\t1.328\t2\t2024-10-27T23:00:00.000000Z
                    """;
            assertQuery("select sym, first(price) as first, last(price) as last, count() count, ts " +
                    "from base_price " +
                    "sample by 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' " +
                    "order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNanos() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1000000000n");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2024-10-24T17:22:09.842574Z\t2024-10-24T17:22:09.842574Z\tselect sym, last(price) as price, ts from base_price sample by 1000000000n\tvalid\t\t1\t1
                            """);

            final String expected = timestampType == TestTimestampType.MICRO
                    ? """
                    sym\tprice\tts
                    gbpusd\t1.32\t2024-09-10T12:01:00.000000Z
                    gbpusd\t1.323\t2024-09-10T12:02:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:02:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:02:00.000000Z
                    """
                    : """
                    sym\tprice\tts
                    gbpusd\t1.32\t2024-09-10T12:01:00.000000000Z
                    gbpusd\t1.323\t2024-09-10T12:02:00.000000000Z
                    jpyusd\t103.21\t2024-09-10T12:02:00.000000000Z
                    gbpusd\t1.321\t2024-09-10T13:02:00.000000000Z
                    """;
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSampleByNoFillAlignToCalendarTimezoneOffset() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String out = "select to_timezone(k, 'PST') k, c";
            final String viewQuery = "select k, count() c from x sample by 2h align to calendar time zone 'PST' with offset '00:42'";
            final long startTs = timestampType.getDriver().parseFloorLiteral("1970-01-03T00:20:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(300_000_000);
            final int N = 100;
            final int K = 5;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    1970-01-02T14:42:00.000000Z\t5
                    1970-01-02T16:42:00.000000Z\t24
                    1970-01-02T18:42:00.000000Z\t24
                    1970-01-02T20:42:00.000000Z\t24
                    1970-01-02T22:42:00.000000Z\t23
                    """;

            assertQuery(outSelect(out, viewQuery))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarMisalignedTimezone() throws Exception {
        // IRAN timezone is +4:30, which doesn't align well with 1hr sample
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String viewQuery = "select k, count() c from x sample by 1h align to calendar time zone 'Iran'";
            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-28T00:15:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(6 * 60000000);
            final int N = 110;
            final int K = 5;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    2021-03-28T04:00:00.000000Z\t3
                    2021-03-28T05:00:00.000000Z\t10
                    2021-03-28T06:00:00.000000Z\t10
                    2021-03-28T07:00:00.000000Z\t10
                    2021-03-28T08:00:00.000000Z\t10
                    2021-03-28T09:00:00.000000Z\t10
                    2021-03-28T10:00:00.000000Z\t10
                    2021-03-28T11:00:00.000000Z\t10
                    2021-03-28T12:00:00.000000Z\t10
                    2021-03-28T13:00:00.000000Z\t10
                    2021-03-28T14:00:00.000000Z\t10
                    2021-03-28T15:00:00.000000Z\t7
                    """;

            final String out = "select to_timezone(k, 'Iran') k, c";
            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarTimezone() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String viewQuery = "select k, count() c from x sample by 1h align to calendar time zone 'Europe/Berlin'";
            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-03-28T00:15:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(6 * 60000000);
            final int N = 100;
            final int K = 4;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    2021-03-28T01:00:00.000000Z\t8
                    2021-03-28T03:00:00.000000Z\t10
                    2021-03-28T04:00:00.000000Z\t10
                    2021-03-28T05:00:00.000000Z\t10
                    2021-03-28T06:00:00.000000Z\t10
                    2021-03-28T07:00:00.000000Z\t10
                    2021-03-28T08:00:00.000000Z\t10
                    2021-03-28T09:00:00.000000Z\t10
                    2021-03-28T10:00:00.000000Z\t10
                    2021-03-28T11:00:00.000000Z\t10
                    2021-03-28T12:00:00.000000Z\t2
                    """;

            final String out = "select to_timezone(k, 'Europe/Berlin') k, c";
            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarTimezoneFixedFormat() throws Exception {
        assertMemoryLeak(this::testAlignToCalendarTimezoneOffset);
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarTimezoneOct() throws Exception {
        // We are going over spring time change. Because time is "expanding" we don't have
        // to do anything special. Our UTC timestamps will show "gap" and data doesn't
        // have to change
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String viewQuery = "select k, count() c from x sample by 1h align to calendar time zone 'Europe/Berlin'";
            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-10-31T00:15:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(6 * 60000000);
            final int N = 100;
            final int K = 5;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    2021-10-31T02:00:00.000000Z\t8
                    2021-10-31T02:00:00.000000Z\t10
                    2021-10-31T03:00:00.000000Z\t10
                    2021-10-31T04:00:00.000000Z\t10
                    2021-10-31T05:00:00.000000Z\t10
                    2021-10-31T06:00:00.000000Z\t10
                    2021-10-31T07:00:00.000000Z\t10
                    2021-10-31T08:00:00.000000Z\t10
                    2021-10-31T09:00:00.000000Z\t10
                    2021-10-31T10:00:00.000000Z\t10
                    2021-10-31T11:00:00.000000Z\t2
                    """;
            final String out = "select to_timezone(k, 'Europe/Berlin') k, c";
            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarTimezoneOctMin() throws Exception {
        // We are going over spring time change. Because time is "expanding" we don't have
        // to do anything special. Our UTC timestamps will show "gap" and data doesn't
        // have to change
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String viewQuery = "select k, count() c from x sample by 30m align to calendar time zone 'Europe/Berlin'";
            final long startTs = timestampType.getDriver().parseFloorLiteral("2021-10-31T00:15:00.000000Z");
            final long step = timestampType.getDriver().fromMicros(6 * 60000000);
            final int N = 100;
            final int K = 5;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    2021-10-31T02:00:00.000000Z\t3
                    2021-10-31T02:30:00.000000Z\t5
                    2021-10-31T02:00:00.000000Z\t5
                    2021-10-31T02:30:00.000000Z\t5
                    2021-10-31T03:00:00.000000Z\t5
                    2021-10-31T03:30:00.000000Z\t5
                    2021-10-31T04:00:00.000000Z\t5
                    2021-10-31T04:30:00.000000Z\t5
                    2021-10-31T05:00:00.000000Z\t5
                    2021-10-31T05:30:00.000000Z\t5
                    2021-10-31T06:00:00.000000Z\t5
                    2021-10-31T06:30:00.000000Z\t5
                    2021-10-31T07:00:00.000000Z\t5
                    2021-10-31T07:30:00.000000Z\t5
                    2021-10-31T08:00:00.000000Z\t5
                    2021-10-31T08:30:00.000000Z\t5
                    2021-10-31T09:00:00.000000Z\t5
                    2021-10-31T09:30:00.000000Z\t5
                    2021-10-31T10:00:00.000000Z\t5
                    2021-10-31T10:30:00.000000Z\t5
                    2021-10-31T11:00:00.000000Z\t2
                    """;

            final String out = "select to_timezone(k, 'Europe/Berlin') k, c";
            assertQuery(outSelect(out, viewQuery))
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(outSelect(out, viewName))
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarTimezoneOffset() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String viewQuery = "select k, count() c from x sample by 90m align to calendar time zone 'PST' with offset '00:42'";
            final long startTs = timestampType.getDriver().fromMicros(172800000000L);
            final long step = timestampType.getDriver().fromMicros(300_000_000);
            final int N = 100;
            final int K = 5;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    1970-01-02T23:42:00.000000Z\t15
                    1970-01-03T01:12:00.000000Z\t18
                    1970-01-03T02:42:00.000000Z\t18
                    1970-01-03T04:12:00.000000Z\t18
                    1970-01-03T05:42:00.000000Z\t18
                    1970-01-03T07:12:00.000000Z\t13
                    """;

            assertQuery(viewQuery)
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(viewName)
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarUTC() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String viewQuery = "select k, count() c from x sample by 90m align to calendar";
            final long startTs = timestampType.getDriver().fromMicros(172800000000L);
            final long step = timestampType.getDriver().fromMicros(300_000_000);
            final int N = 100;
            final int K = 5;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    1970-01-03T00:00:00.000000Z\t18
                    1970-01-03T01:30:00.000000Z\t18
                    1970-01-03T03:00:00.000000Z\t18
                    1970-01-03T04:30:00.000000Z\t18
                    1970-01-03T06:00:00.000000Z\t18
                    1970-01-03T07:30:00.000000Z\t10
                    """;

            assertQuery(viewQuery)
                    .timestamp("k")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(viewName)
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillNotKeyedAlignToCalendarUTCOffset() throws Exception {
        assertMemoryLeak(() -> {
            final String viewName = "x_view";
            final String viewQuery = "select k, count() c from x sample by 90m align to calendar with offset '00:42'";
            final long startTs = timestampType.getDriver().fromMicros(172800000000L);
            final long step = timestampType.getDriver().fromMicros(300_000_000);
            final int N = 100;
            final int K = 5;
            updateViewIncrementally(viewQuery, startTs, step, N, K);

            final String expected = """
                    k\tc
                    1970-01-02T23:12:00.000000Z\t9
                    1970-01-03T00:42:00.000000Z\t18
                    1970-01-03T02:12:00.000000Z\t18
                    1970-01-03T03:42:00.000000Z\t18
                    1970-01-03T05:12:00.000000Z\t18
                    1970-01-03T06:42:00.000000Z\t18
                    1970-01-03T08:12:00.000000Z\t1
                    """;

            assertQuery(viewQuery)
                    .timestamp("k")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery(viewName)
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNoFillSubQueryNullDesignatedTimestamp() throws Exception {
        // The view joins a SAMPLE BY sub-query without FILL that designates a timestamp column holding NULL. The
        // sub-query takes the SAMPLE BY cursor path, which gives the rows with the NULL a bucket of their own, as the
        // GROUP BY path does. The refresh must not fail on the NULL, and the view keeps that bucket. The sub-query
        // reads a second table, fills, on purpose. When the sub-query scans the view's own base table a second time,
        // the refresh fails with a NullPointerException or leaves the view valid with no rows, with or without
        // SAMPLE BY and with or without a NULL, so that shape cannot show what the cursor does with the NULL.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE orders (ts #TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            executeWithRewriteTimestamp("CREATE TABLE fills (filled_at #TIMESTAMP, sym SYMBOL, qty DOUBLE)");
            execute("""
                    INSERT INTO fills VALUES
                        ('2024-01-01T00:05:00.000000Z', 'a', 1.0),
                        (NULL, 'b', 2.0),
                        ('2024-01-01T02:30:00.000000Z', 'a', 4.0),
                        ('2024-01-03T09:30:00.000000Z', 'b', 8.0),
                        ('2024-02-10T09:30:00.000000Z', 'a', 16.0),
                        (NULL, 'a', 32.0),
                        ('2025-03-10T09:30:00.000000Z', 'b', 64.0)
                    """);
            final String viewSql = """
                    SELECT o.ts, o.sym, m.filled_at fill_month, first(m.s) fill_qty, sum(o.qty) qty
                    FROM orders o
                    JOIN (
                        SELECT filled_at, sym, sum(qty) s
                        FROM ((SELECT * FROM fills ORDER BY filled_at) TIMESTAMP(filled_at))
                        SAMPLE BY 1M
                    ) m ON (sym)
                    SAMPLE BY 1d
                    """;
            execute("CREATE MATERIALIZED VIEW orders_1d WITH BASE orders AS (" + viewSql + ") PARTITION BY MONTH");
            execute("""
                    INSERT INTO orders VALUES
                        ('2024-01-01T00:00:00.000000Z', 'a', 10.0),
                        ('2024-01-01T01:00:00.000000Z', 'b', 20.0),
                        ('2024-01-02T01:00:00.000000Z', 'a', 40.0)
                    """);
            drainQueues();

            // the sub-query stays on the SAMPLE BY cursor path
            assertQuery(viewSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Sample By\n");
            assertQuery("SELECT view_name, base_table_name, view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            orders_1d\torders\tvalid\t
                            """);

            final String expected = """
                    ts\tsym\tfill_month\tfill_qty\tqty
                    2024-01-01T00:00:00.000000Z\ta\t\t32.0\t10.0
                    2024-01-01T00:00:00.000000Z\ta\t2024-01-01T00:00:00.000000Z\t5.0\t10.0
                    2024-01-01T00:00:00.000000Z\ta\t2024-02-01T00:00:00.000000Z\t16.0\t10.0
                    2024-01-01T00:00:00.000000Z\tb\t\t2.0\t20.0
                    2024-01-01T00:00:00.000000Z\tb\t2024-01-01T00:00:00.000000Z\t8.0\t20.0
                    2024-01-01T00:00:00.000000Z\tb\t2025-03-01T00:00:00.000000Z\t64.0\t20.0
                    2024-01-02T00:00:00.000000Z\ta\t\t32.0\t40.0
                    2024-01-02T00:00:00.000000Z\ta\t2024-01-01T00:00:00.000000Z\t5.0\t40.0
                    2024-01-02T00:00:00.000000Z\ta\t2024-02-01T00:00:00.000000Z\t16.0\t40.0
                    """;
            // the join of orders with a SAMPLE BY of fills yields the same rows on every evaluation, so the outer
            // SAMPLE BY streams its buckets and the sort above them learns no size up front
            assertQuery(viewSql + " ORDER BY ts, sym, fill_month")
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery("orders_1d ORDER BY ts, sym, fill_month")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSampleByNotKeyed1MNegativeOffset() throws Exception {
        // A negative OFFSET starts each month at 23:00 on the previous day; the refresh
        // intervals step one month at a time over that grid.
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 1M ALIGN TO CALENDAR WITH OFFSET '-01:00'";
            assertMatViewMatchesSampleBy(viewQuery, "2020-12-30T00:00:00.000000Z", 86_400_000_000L, 200, 4);
        });
    }

    @Test
    public void testSampleByNotKeyed1dOffsetInsideDstWindow() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] cases = {
                    {"Europe/Berlin", "02:30", "2026-03-27T12:00:00.000000Z"},
                    {"Europe/Berlin", "02:30", "2026-10-23T12:00:00.000000Z"},
                    {"Europe/Berlin", "02:00", "2026-10-23T12:00:00.000000Z"},
                    {"America/New_York", "01:30", "2026-10-30T18:00:00.000000Z"},
                    {"America/New_York", "02:30", "2026-03-06T18:00:00.000000Z"},
                    {"Australia/Sydney", "02:30", "2026-04-03T06:00:00.000000Z"},
                    {"Australia/Sydney", "02:30", "2026-10-02T06:00:00.000000Z"}
            };
            for (String[] c : cases) {
                final String viewQuery = "select k, count() c from x SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE '" + c[0] + "' WITH OFFSET '" + c[1] + "'";
                assertMatViewMatchesSampleBy(viewQuery, c[2], 1_800_000_000L, 200, 5);
                execute("DROP MATERIALIZED VIEW x_view");
                execute("DROP TABLE x");
                execute("DROP TABLE tmp");
            }
        });
    }

    @Test(timeout = 120_000)
    public void testSampleByNotKeyed1dRefreshAfterDstFallBack() throws Exception {
        // The inserted row sits on the 1d bucket line right after the repeated hour.
        assertMemoryLeak(() -> {
            assertTimestampFloorRefresh(
                    "SELECT ts, count() c, sum(x) s FROM t SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '03:00'",
                    "(1, '2024-10-26T12:00:00Z')",
                    "(2, '2024-10-27T02:00:00Z')",
                    """
                            ts\tc\ts
                            2024-10-26T01:00:00.000000Z\t1\t1
                            2024-10-27T02:00:00.000000Z\t1\t2
                            """
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, '03:00', 'Europe/Berlin') k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-10-26T12:00:00Z')",
                    "(2, '2024-10-27T02:00:00Z')",
                    """
                            k\tc\ts
                            2024-10-26T01:00:00.000000Z\t1\t1
                            2024-10-27T02:00:00.000000Z\t1\t2
                            """
            );
            assertTimestampFloorRefresh(
                    "SELECT ts, count() c, sum(x) s FROM t SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/Santiago'",
                    "(1, '2024-04-05T12:00:00Z')",
                    "(2, '2024-04-07T04:00:00Z')",
                    """
                            ts\tc\ts
                            2024-04-05T03:00:00.000000Z\t1\t1
                            2024-04-07T04:00:00.000000Z\t1\t2
                            """
            );
        });
    }

    @Test(timeout = 120_000)
    public void testSampleByNotKeyed1dRefreshBucketLineInsideDstShift() throws Exception {
        // With OFFSET '02:30' the 1d bucket line falls in the repeated hour of the fall-back and in the gap of the
        // spring-forward. The last transaction forms its own refresh cluster right after that bucket line.
        assertMemoryLeak(() -> {
            final String query = "SELECT ts, count() c, sum(x) s FROM t SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '02:30'";
            final String[][] cases = {
                    {
                            "2024-10-27T00:45:00Z", "2023-10-20T12:00:00Z", "2024-10-27T02:30:00Z",
                            """
                            ts\tc\ts
                            2023-10-20T00:30:00.000000Z\t1\t2
                            2024-10-27T00:30:00.000000Z\t2\t4
                            """
                    },
                    {
                            "2024-03-31T00:45:00Z", "2023-03-20T12:00:00Z", "2024-03-31T01:15:00Z",
                            """
                            ts\tc\ts
                            2023-03-20T01:30:00.000000Z\t1\t2
                            2024-03-30T01:30:00.000000Z\t1\t1
                            2024-03-31T01:00:00.000000Z\t1\t3
                            """
                    }
            };
            for (String[] c : cases) {
                executeWithRewriteTimestamp("CREATE TABLE t (x INT, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t VALUES (1, '" + c[0] + "')");
                drainWalAndMatViewQueues();
                execute("CREATE MATERIALIZED VIEW mv AS (" + query + ") PARTITION BY DAY");
                drainWalAndMatViewQueues();
                execute("INSERT INTO t VALUES (2, '" + c[1] + "')");
                execute("INSERT INTO t VALUES (3, '" + c[2] + "')");
                drainWalAndMatViewQueues();
                final String expected = replaceExpectedTimestamp(c[3]);
                assertQuery(query).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
                assertQuery("mv").noLeakCheck().timestamp("ts").expectSize().returns(expected);
                assertFloorViewState("valid");
                execute("DROP MATERIALIZED VIEW mv");
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testSampleByNotKeyed1MNegativeOffsetBerlin() throws Exception {
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '-01:00'";
            assertMatViewMatchesSampleBy(viewQuery, "2020-12-30T00:00:00.000000Z", 86_400_000_000L, 200, 4);
        });
    }

    @Test
    public void testSampleByNotKeyed15mBerlinSpringForward() throws Exception {
        // 15m stride = minimum DST gap. canSkipDstGapCorrection returns true for
        // 15m when (from+offset) % day == 0 (it is here, offset=0).
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 15m ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'";
            assertMatViewMatchesSampleBy(viewQuery, "2021-03-28T00:00:00.000000Z", 60_000_000, 200, 8);
        });
    }

    @Test
    public void testSampleByNotKeyed17mAucklandFallBack() throws Exception {
        // Pacific/Auckland: Southern Hemisphere, positive offset (NZDT +13 → NZST +12).
        // Fall-back Apr 4 2021, 03:00 NZDT → 02:00 NZST. 17m forces gap-aware path.
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 17m ALIGN TO CALENDAR TIME ZONE 'Pacific/Auckland'";
            assertMatViewMatchesSampleBy(viewQuery, "2021-04-03T13:00:00.000000Z", 60_000_000, 200, 4);
        });
    }

    @Test
    public void testSampleByNotKeyed17mBerlinSpringForward() throws Exception {
        // 17m stride is coprime with 15m (minimum DST gap), forcing the DST-gap-aware
        // code path in timestamp_floor_utc. Tests monotonicity across the Europe/Berlin
        // spring-forward gap (March 28 2021, 02:00 CET → 03:00 CEST).
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 17m ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'";
            assertMatViewMatchesSampleBy(viewQuery, "2021-03-28T00:15:00.000000Z", 60_000_000, 200, 5);
        });
    }

    @Test
    public void testSampleByNotKeyed17mNewYorkFallBack() throws Exception {
        // America/New_York: negative-offset DST zone (EDT -4 → EST -5).
        // Fall-back Nov 7 2021, 02:00 EDT → 01:00 EST. Local 01:00-02:00 repeats.
        // 17m stride forces gap-aware path.
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 17m ALIGN TO CALENDAR TIME ZONE 'America/New_York'";
            assertMatViewMatchesSampleBy(viewQuery, "2021-11-07T04:30:00.000000Z", 60_000_000, 200, 5);
        });
    }

    @Test
    public void testSampleByNotKeyed1hBerlinWithOffset() throws Exception {
        // Sub-day interval + DST-aware timezone + non-zero offset.
        // Europe/Berlin has DST (CET/CEST). This exercises the sub-day DST branch
        // in MatViewRefreshJob.intervalIterator() which must account for the user
        // offset when computing scan boundaries, otherwise the refresh iterator
        // boundaries are misaligned with bucket keys produced by timestamp_floor_utc.
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:15'";
            assertMatViewMatchesSampleBy(viewQuery, "2021-03-28T00:00:00.000000Z", 60_000_000, 200, 5);
        });
    }

    @Test
    public void testSampleByNotKeyed1hKolkataWithOffset() throws Exception {
        // Asia/Kolkata (+05:30) is non-hour-aligned. Combined with non-zero offset,
        // this is the hardest case for bucket alignment.
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' WITH OFFSET '00:15'";
            assertMatViewMatchesSampleBy(viewQuery, "2021-06-01T00:00:00.000000Z", 5 * 60_000_000, 100, 5);
        });
    }

    @Test
    public void testSampleByNotKeyed1wBerlinDST() throws Exception {
        // Week stride with DST timezone. Super-day strides use actual tz offset
        // (not standard), testing a different code path from sub-day.
        assertMemoryLeak(() -> {
            final String viewQuery = "select k, count() c from x SAMPLE BY 1w ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'";
            assertMatViewMatchesSampleBy(viewQuery, "2021-03-15T00:00:00.000000Z", 3_600_000_000L, 500, 5);
        });
    }

    @Test
    public void testSampleByOrderedOutput() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE base_price (sym VARCHAR, price DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute("CREATE MATERIALIZED VIEW desc_day AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h ORDER BY ts DESC) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW desc_default AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h ORDER BY ts DESC)");
            execute("CREATE MATERIALIZED VIEW by_sym AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h ORDER BY sym, price DESC)");
            execute("CREATE MATERIALIZED VIEW outer_desc AS (SELECT * FROM (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h) ORDER BY ts DESC) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW sub_query_desc AS (SELECT sym, last(price) price, ts FROM (SELECT * FROM base_price WHERE price > 0) TIMESTAMP(ts) SAMPLE BY 1h ORDER BY ts DESC) PARTITION BY DAY");
            execute("""
                    INSERT INTO base_price VALUES
                        ('gbpusd', 1.320, '2024-09-10T12:01'),
                        ('gbpusd', 1.323, '2024-09-10T12:02'),
                        ('jpyusd', 103.21, '2024-09-10T13:02'),
                        ('gbpusd', 1.321, '2024-09-10T14:02')
                    """);
            drainQueues();
            assertSampleByOrderedOutputViews("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T13:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T14:00:00.000000Z
                    """);

            execute("INSERT INTO base_price VALUES ('jpyusd', 103.25, '2024-09-10T13:30'), ('gbpusd', 1.322, '2024-09-11T00:10')");
            drainQueues();
            assertSampleByOrderedOutputViews("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.25\t2024-09-10T13:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T14:00:00.000000Z
                    gbpusd\t1.322\t2024-09-11T00:00:00.000000Z
                    """);
            assertQuery("SELECT table_name, designatedTimestamp, partitionBy FROM tables() WHERE table_name <> 'base_price' ORDER BY table_name")
                    .noLeakCheck()
                    .returns("""
                            table_name\tdesignatedTimestamp\tpartitionBy
                            by_sym\tts\tMONTH
                            desc_day\tts\tDAY
                            desc_default\tts\tMONTH
                            outer_desc\tts\tDAY
                            sub_query_desc\tts\tDAY
                            """);
        });
    }

    @Test
    public void testSelfJoinQuery() throws Exception {
        // Verify that the detached base table reader used by the refresh job
        // can be safely used in the mat view query multiple times.
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym symbol index, sym2 symbol, price double, ts #TIMESTAMP, extra_col long" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String viewSql = "select a.sym sym_a, b.sym sym_b, a.sym2 sym2_a, b.sym2 sym2_b, last(b.price) as price, a.ts " +
                    "from (base_price where sym = 'foobar') a " +
                    "asof join (base_price where sym = 'barbaz') b on (sym2) " +
                    "sample by 1h";
            createMatView(viewSql);

            execute(
                    "insert into base_price(sym, sym2, price, ts) values('foobar', 's1', 1.320, '2024-09-10T12:01')" +
                            ",('foobar', 's1', 1.323, '2024-09-10T12:02')" +
                            ",('barbaz', 's1', 103.21, '2024-09-10T12:02')" +
                            ",('foobar', 's1', 1.321, '2024-09-10T13:02')" +
                            ",('barbaz', 's1', 103.23, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.842574Z");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);

            final String expected = """
                    sym_a\tsym_b\tsym2_a\tsym2_b\tprice\tts
                    foobar\t\ts1\t\tnull\t2024-09-10T12:00:00.000000Z
                    foobar\tbarbaz\ts1\ts1\t103.21\t2024-09-10T12:00:00.000000Z
                    foobar\tbarbaz\ts1\ts1\t103.23\t2024-09-10T13:00:00.000000Z
                    """;
            assertQuery(viewSql + " order by ts, sym_a, sym_b")
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery("price_1h order by ts, sym_a, sym_b")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testSimpleCancelRefresh() throws Exception {
        assertMemoryLeak(() -> {
            final SOCountDownLatch started = new SOCountDownLatch(1);
            final SOCountDownLatch stopped = new SOCountDownLatch(1);
            final AtomicBoolean refreshed = new AtomicBoolean(true);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            String viewSql = "select sym, last(price) as price, ts from base_price where sleep(120000) sample by 1h";
            createMatView(viewSql);
            drainQueues();

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainWalQueue();

            new Thread(
                    () -> {
                        started.countDown();
                        try {
                            try (MatViewRefreshJob job = new MatViewRefreshJob(0, engine, 0)) {
                                refreshed.set(job.run());
                            }
                        } finally {
                            Path.clearThreadLocals();
                            stopped.countDown();
                        }
                    }, "mat_view_refresh_thread"
            ).start();

            started.await();

            long queryId = -1;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                String activityQuery = "select query_id, query from query_activity() where query ='" + viewSql + "'";
                try (final RecordCursorFactory factory = CairoEngine.select(compiler, activityQuery, sqlExecutionContext)) {
                    while (stopped.getCount() != 0) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            if (cursor.hasNext()) {
                                queryId = cursor.getRecord().getLong(0);
                                break;
                            }
                        }
                    }
                } catch (SqlException e) {
                    Assert.fail(e.getMessage());
                }
            }

            Assert.assertTrue(queryId > 0);
            execute("cancel query " + queryId);
            stopped.await();
            Assert.assertFalse(refreshed.get());

            drainWalQueue();
            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tinvalid
                            """);
        });
    }

    @Test
    public void testSimpleRefresh() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    """));

            execute(
                    "insert into base_price values('gbpusd', 1.319, '2024-09-10T12:05')" +
                            ",('gbpusd', 1.325, '2024-09-10T13:03')"
            );
            drainQueues();

            String expected = """
                    sym\tprice\tts
                    gbpusd\t1.319\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.325\t2024-09-10T13:00:00.000000Z
                    """;

            assertQuery("select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym")
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        });
    }

    @Test
    public void testPassthroughInheritsPostingIndexInclude() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (" +
                    "s SYMBOL INDEX TYPE POSTING INCLUDE (v), " +
                    "v DOUBLE, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW copy AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();

            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("copy"))) {
                final int symbolIndex = metadata.getColumnIndex("s");
                final IntList coveringColumnIndices = metadata.getColumnMetadata(symbolIndex).getCoveringColumnIndices();
                Assert.assertNotNull(coveringColumnIndices);
                Assert.assertEquals(2, coveringColumnIndices.size());
                Assert.assertEquals(metadata.getColumnIndex("v"), coveringColumnIndices.getQuick(0));
                Assert.assertEquals(metadata.getColumnIndex("ts"), coveringColumnIndices.getQuick(1));
            }
        });
    }

    @Test
    public void testPassthroughInheritsPostingIndexIncludeAliases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (" +
                    "s SYMBOL INDEX TYPE POSTING INCLUDE (v), " +
                    "v DOUBLE, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW copy AS (SELECT s sym, v payload, ts FROM base)");
            drainWalAndMatViewQueues();

            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("copy"))) {
                final int symbolIndex = metadata.getColumnIndex("sym");
                final IntList coveringColumnIndices = metadata.getColumnMetadata(symbolIndex).getCoveringColumnIndices();
                Assert.assertNotNull(coveringColumnIndices);
                Assert.assertEquals(2, coveringColumnIndices.size());
                Assert.assertEquals(metadata.getColumnIndex("payload"), coveringColumnIndices.getQuick(0));
                Assert.assertEquals(metadata.getColumnIndex("ts"), coveringColumnIndices.getQuick(1));
            }
        });
    }

    @Test
    public void testPassthroughPostingIndexIncludeSkipsOmittedAndDerivedColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (" +
                    "s SYMBOL INDEX TYPE POSTING INCLUDE (v), " +
                    "v DOUBLE, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW omitted_copy AS (SELECT s, ts FROM base)");
            execute("CREATE MATERIALIZED VIEW derived_copy AS (SELECT s, v + 1 payload, ts FROM base)");
            drainWalAndMatViewQueues();

            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("omitted_copy"))) {
                final int symbolIndex = metadata.getColumnIndex("s");
                final IntList coveringColumnIndices = metadata.getColumnMetadata(symbolIndex).getCoveringColumnIndices();
                Assert.assertNotNull(coveringColumnIndices);
                Assert.assertEquals(1, coveringColumnIndices.size());
                Assert.assertEquals(metadata.getColumnIndex("ts"), coveringColumnIndices.getQuick(0));
            }
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("derived_copy"))) {
                final int symbolIndex = metadata.getColumnIndex("s");
                final IntList coveringColumnIndices = metadata.getColumnMetadata(symbolIndex).getCoveringColumnIndices();
                Assert.assertNotNull(coveringColumnIndices);
                Assert.assertEquals(1, coveringColumnIndices.size());
                Assert.assertEquals(metadata.getColumnIndex("ts"), coveringColumnIndices.getQuick(0));
            }
        });
    }

    @Test
    public void testPassthroughRefreshLimit() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select * from base_price)");
            execute("alter materialized view price_copy set refresh limit 3 days");

            // now = 2024-09-15 => refresh frontier = now - 3 days = 2024-09-12. Refresh never reaches
            // base data older than the frontier.
            currentMicros = parseFloorPartialTimestamp("2024-09-15T00:00:00.000000Z");
            execute(
                    "insert into base_price values('old', 1.0, '2024-09-09T00:00')" +   // before frontier -> excluded
                            ",('mid', 2.0, '2024-09-13T00:00')" +
                            ",('new', 3.0, '2024-09-14T00:00')"
            );
            drainQueues();

            sink.clear();
            printSql("select * from base_price where ts >= '2024-09-12T00:00:00.000000Z' order by ts, sym, price", sink);
            assertQuery("price_copy order by ts, sym, price").timestamp("ts").expectSize().noLeakCheck().returns(sink.toString());
        });
    }

    @Test
    public void testPassthroughTtlDropsOldPartitions() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // Passthrough copy; TTL reclaims old partitions from the view's own storage.
            execute("create materialized view price_copy as (select * from base_price) partition by DAY TTL 1 DAY");

            // Wall clock after the data so TTL measures age from the data's max timestamp.
            currentMicros = parseFloorPartialTimestamp("2024-09-14T12:00:00.000000Z");
            execute(
                    "insert into base_price values('a', 1.0, '2024-09-10T00:00')" +
                            ",('b', 2.0, '2024-09-11T00:00')" +
                            ",('c', 3.0, '2024-09-12T00:00')" +
                            ",('d', 4.0, '2024-09-13T00:00')" +
                            ",('e', 5.0, '2024-09-14T00:00')"
            );
            drainQueues();

            // max ts = 2024-09-14; TTL 1 day keeps partition 09-13 (ceiling 09-14, age 0) and the
            // active 09-14; 09-10..09-12 are evicted.
            sink.clear();
            printSql("select * from base_price where ts >= '2024-09-13T00:00:00.000000Z' order by ts, sym, price", sink);
            assertQuery("price_copy order by ts, sym, price").timestamp("ts").expectSize().noLeakCheck().returns(sink.toString());
        });
    }

    @Test
    public void testPassthroughRejectsAggregateWithoutSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // Aggregating query with neither SAMPLE BY nor timestamp_floor() is not a passthrough
            // (and not a valid aggregating mat view either) -> rejected.
            try {
                execute("create materialized view bad as (select sym, last(price) price, ts from base_price) partition by DAY");
                org.junit.Assert.fail("expected SqlException");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "TIMESTAMP column is not present in select list");
            }
        });
    }

    @Test
    public void testPassthroughAlterRefreshPeriodRejected() throws Exception {
        // CREATE rejects PERIOD for a passthrough view, and ALTER does the same: a passthrough view has
        // no SAMPLE BY bucket for a period to align to.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select * from base_price)");
            drainQueues();

            final String message = "PERIOD is not supported for non-aggregating (passthrough) materialized views";
            final String immediate = "alter materialized view price_copy set refresh immediate ";
            assertExceptionNoLeakCheck(immediate + "period (sample by interval)", immediate.length(), message);
            assertExceptionNoLeakCheck(immediate + "period (length 1h)", immediate.length(), message);
            final String bare = "alter materialized view price_copy set refresh ";
            assertExceptionNoLeakCheck(bare + "period (length 1h)", bare.length(), message);
        });
    }

    @Test
    public void testPassthroughColumnSubsetAndFilter() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // A projection of a column subset plus a WHERE filter is still a passthrough view.
            execute("create materialized view sym_copy as (select ts, sym from base_price where sym = 'gbpusd')");

            execute(
                    "insert into base_price values('gbpusd', 1.1, '2024-09-10T12:01')" +
                            ",('jpyusd', 2.2, '2024-09-10T12:02')" +
                            ",('gbpusd', 3.3, '2024-09-11T13:02')"
            );
            drainQueues();

            sink.clear();
            printSql("select ts, sym from base_price where sym = 'gbpusd' order by ts", sink);
            final String expected = sink.toString();
            assertQuery("sym_copy order by ts").timestamp("ts").expectSize().noLeakCheck().returns(expected);
        });
    }

    @Test
    public void testPassthroughFullRefreshRejectsNarrowedBaseSchema() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select * from base_price)");
            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('jpyusd', 103.21, '2024-09-11T13:02')"
            );
            drainQueues();
            assertPassthroughMatchesBase();

            // The view stores `select * from base_price` as written, and refresh maps the columns it expands to
            // by name. Once the base loses price, the wildcard no longer produces it, so a full refresh rebuilds
            // the view with price NULL and the view stays valid.
            execute("alter table base_price drop column price");
            drainQueues();
            execute("refresh materialized view price_copy full");
            drainQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_copy\tvalid\t
                            """);
            assertQuery("price_copy")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\tnull\t2024-09-10T12:01:00.000000Z
                            jpyusd\tnull\t2024-09-11T13:02:00.000000Z
                            """));
        });
    }

    @Test
    public void testPassthroughFullRefreshRemapsReorderedBaseSchemaByName() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select * from base_price)");
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();
            assertPassthroughMatchesBase();

            // Dropping a column and adding it back moves it to the end of the base table. The view stores
            // `select * from base_price`, and refresh maps the columns it expands to by name, so a full refresh
            // rebuilds the view in its own column order, with the re-added sym NULL as in the base.
            execute("alter table base_price drop column sym");
            execute("alter table base_price add column sym varchar");
            drainQueues();
            execute("refresh materialized view price_copy full");
            drainQueues();

            assertQuery("select view_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            price_copy\tvalid\t
                            """);
            assertQuery("price_copy")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            \t1.32\t2024-09-10T12:01:00.000000Z
                            """));
        });
    }

    @Test
    public void testPassthroughSelectStarKeepsColumnsWhenBaseGainsColumn() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select * from base_price)");
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();

            // The view stores its query as written.
            assertQuery("select view_sql from materialized_views where view_name = 'price_copy'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_sql\nselect * from base_price\n");

            // Refresh maps the columns of the wildcard to the view's columns by name, so a column the base gains
            // later stays out of the view, which keeps refreshing.
            execute("alter table base_price add column extra int");
            execute("insert into base_price values('jpyusd', 103.21, '2024-09-11T13:02', 7)");
            drainQueues();

            final String expected = replaceExpectedTimestamp("""
                    sym\tprice\tts
                    gbpusd\t1.32\t2024-09-10T12:01:00.000000Z
                    jpyusd\t103.21\t2024-09-11T13:02:00.000000Z
                    """);
            assertQuery("select view_status from materialized_views where view_name = 'price_copy'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_status\nvalid\n");
            assertQuery("price_copy").timestamp("ts").expectSize().noLeakCheck().returns(expected);

            execute("refresh materialized view price_copy full");
            drainQueues();
            assertQuery("select view_status from materialized_views where view_name = 'price_copy'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_status\nvalid\n");
            assertQuery("price_copy").timestamp("ts").expectSize().noLeakCheck().returns(expected);
        });
    }

    @Test
    public void testPassthroughSelectStarRepeatingColumnRejected() throws Exception {
        // CREATE stores the wildcard as written, so a wildcard that repeats a column of the select list is
        // accepted. The wildcard's ts is the view's column ts1, and refresh fills it like any other column.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select ts, * from base_price)");
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();
            assertQuery("select view_sql, view_status from materialized_views where view_name = 'price_copy'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_sql\tview_status\nselect ts, * from base_price\tvalid\n");
            assertQuery("price_copy")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            ts\tsym\tprice\tts1
                            2024-09-10T12:01:00.000000Z\tgbpusd\t1.32\t2024-09-10T12:01:00.000000Z
                            """));
        });
    }

    @Test
    public void testPassthroughSelectStarStoresExpandedColumns() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, \"my price\" double, \"from\" int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // CREATE stores each wildcard shape as written.
            execute("create materialized view v1 as (select * from base_price where \"my price\" > 1)");
            execute("create materialized view v2 as (select b.* from base_price b)");
            execute("create materialized view v3 as (select *, \"my price\" * 2 as doubled from base_price)");
            execute("create materialized view v4 as (select * from (select sym, ts from base_price))");
            execute("create materialized view v5 as (select sym, ts from base_price)");

            assertQuery("select view_name, view_sql from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_sql
                            v1\tselect * from base_price where "my price" > 1
                            v2\tselect b.* from base_price b
                            v3\tselect *, "my price" * 2 as doubled from base_price
                            v4\tselect * from (select sym, ts from base_price)
                            v5\tselect sym, ts from base_price
                            """);

            // The stored queries refresh to the rows of the queries as written.
            execute("insert into base_price values('gbpusd', 1.5, 3, '2024-09-10T12:01')");
            drainQueues();
            assertQuery("select \"my price\", \"from\", doubled from v3")
                    .expectSize()
                    .noLeakCheck()
                    .returns("my price\tfrom\tdoubled\n1.5\t3\t3.0\n");
            assertQuery("select view_name from materialized_views where view_status <> 'valid'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_name\n");
        });
    }

    @Test
    public void testPassthroughSelectWithTwoWildcardsRejected() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // The parser gives a second wildcard a synthesized name and rejects it, so a passthrough view reaches
            // the wildcard expansion with at most one wildcard in its select list.
            final String sql = "create materialized view price_copy as (select b.*, * from base_price b)";
            assertExceptionNoLeakCheck(
                    sql,
                    sql.indexOf(", *") + 2,
                    "a select list of a materialized view takes one wildcard, list the columns of * by name"
            );
        });
    }

    @Test
    public void testPassthroughShowCreateRoundTrips() throws Exception {
        // SHOW CREATE prints the stored query; running that output again recreates the same view.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, \"declare\" int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into base_price values('gbpusd', 3, '2024-09-10T12:01')");
            execute("create materialized view price_copy as (base_price where \"declare\" > 0)");
            drainQueues();
            final String viewSql = "base_price where \"declare\" > 0";
            assertQuery("select view_sql from materialized_views where view_name = 'price_copy'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_sql\n" + viewSql + "\n");

            printSql("show create materialized view price_copy");
            final String ddl = sink.toString().substring(sink.toString().indexOf('\n') + 1).trim();
            execute("drop materialized view price_copy");
            drainQueues();
            execute(ddl);
            drainQueues();
            // SHOW CREATE prints the query on lines of its own, and the re-created view stores those line breaks.
            assertQuery("select view_sql from materialized_views where view_name = 'price_copy'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_sql\n\n" + viewSql + "\n\n");
            assertQuery("select view_status from materialized_views where view_name = 'price_copy'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_status\nvalid\n");
            assertQuery("select sym, \"declare\" from price_copy").expectSize().noLeakCheck().returns("sym\tdeclare\ngbpusd\t3\n");
        });
    }

    @Test
    public void testPassthroughRefreshMirrorsBase() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            // Non-aggregating "passthrough" view: no SAMPLE BY. PARTITION BY is omitted, so it is
            // inherited from the base table (DAY).
            execute("create materialized view price_copy as (select * from base_price)");

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-11T13:02')"
            );
            drainQueues();
            assertPassthroughMatchesBase();

            // Incremental forward append.
            execute("insert into base_price values('gbpusd', 1.400, '2024-09-12T10:00')");
            drainQueues();
            assertPassthroughMatchesBase();

            // Out-of-order: a late row lands in an older partition. The passthrough refresh
            // REPLACE_RANGEs the changed interval, so the view reflects it (a forward-only copy
            // would have missed this).
            execute("insert into base_price values('eurusd', 1.100, '2024-09-10T11:30')");
            drainQueues();
            assertPassthroughMatchesBase();
        });
    }

    @Test
    public void testPassthroughRefreshAfterBaseEmptiedRunsOneQuery() throws Exception {
        // A REPLACE commit that leaves the base table empty gives the refresh step estimate no rows to size
        // from. The step counts buckets, and a passthrough view's refresh bucket is one microsecond, so the
        // replaced range here spans about 10,000 buckets. The commit also removes the base's only partition,
        // so the partition clip leaves the refresh nothing to recompute: it runs no query at all, keeps the
        // view's rows, and still moves the view's refresh position to the base's last transaction.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select * from base_price)");
            execute("insert into base_price values ('gbpusd', 1.320, '2024-09-10T00:00:00.001'), ('gbpusd', 1.323, '2024-09-10T00:00:00.005')");
            drainQueues();
            assertPassthroughMatchesBase();

            final TimestampDriver driver = timestampType.getDriver();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base_price"))) {
                walWriter.commitWithParams(
                        driver.parseFloorLiteral("2024-09-10T00:00:00.000000Z"),
                        driver.parseFloorLiteral("2024-09-10T00:00:00.010000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            final LogCapture logCapture = new LogCapture();
            try {
                logCapture.start();
                drainQueues();
                logCapture.drain();
                // QueryProgress logs refreshMinTs only for a refresh query.
                Assert.assertEquals(0, logCapture.countLoggedRE("exe \\[id=[^\\n]*refreshMinTs="));
            } finally {
                logCapture.stop();
            }

            assertQuery("select count() from base_price").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
            final String fractionSuffix = ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? "000Z" : "000000Z";
            assertQuery("price_copy order by ts, sym, price")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n" +
                            "gbpusd\t1.32\t2024-09-10T00:00:00.001" + fractionSuffix + "\n" +
                            "gbpusd\t1.323\t2024-09-10T00:00:00.005" + fractionSuffix + "\n");
            assertQuery("select view_status, refresh_base_table_txn = base_table_txn caught_up from materialized_views where view_name = 'price_copy'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_status\tcaught_up
                            valid\ttrue
                            """);
        });
    }

    @Test
    public void testPassthroughRefreshReplacesOnlyChangedRange() throws Exception {
        // wal_transactions() reports per-transaction row counts only from the chunked sequencer log
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("create materialized view price_copy as (select * from base_price)");
            // one row per minute from 00:00 to 16:39
            execute("insert into base_price select 'gbpusd', x, timestamp_sequence('2024-09-10', 60_000_000L) from long_sequence(1_000)");
            drainQueues();
            assertPassthroughMatchesBase();

            // An in-order row: the refresh replaces only the row's own timestamp, not the 1_000 rows
            // already in the day.
            long viewTxn = passthroughViewSeqTxn();
            execute("insert into base_price values('gbpusd', 0.5, '2024-09-10T20:00')");
            drainQueues();
            assertPassthroughRefreshedRows(viewTxn, 1);
            assertPassthroughMatchesBase();

            // Two out-of-order rows at 01:00:30 and 01:05:30: the refresh replaces the range between them,
            // which holds the 5 base rows 01:01 to 01:05 and the 2 new rows.
            viewTxn = passthroughViewSeqTxn();
            execute("insert into base_price values('eurusd', 0.1, '2024-09-10T01:00:30'), ('eurusd', 0.2, '2024-09-10T01:05:30')");
            drainQueues();
            assertPassthroughRefreshedRows(viewTxn, 7);
            assertPassthroughMatchesBase();
        });
    }

    @Test
    public void testPassthroughWildcardSpellingsStoreExpandedColumns() throws Exception {
        // CREATE stores every spelling of a passthrough wildcard the parser accepts as written, a query written
        // without SELECT included, and refresh maps the columns of each to the view's columns by name.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute("""
                    insert into base_price values
                    ('gbpusd', 1.5, '2024-09-10T12:01'),
                    ('jpyusd', -2.0, '2024-09-10T12:02')""");
            execute("create materialized view v1 as (select *from base_price)");
            execute("create materialized view v2 as (SELECT*FROM base_price)");
            execute("create materialized view v3 as (base_price)");
            execute("create materialized view v4 as base_price");
            execute("create materialized view v5 as (base_price where price > 0)");
            execute("create materialized view v6 as (base_price where price * 2 > 0)");
            execute("create materialized view v7 as (select b.* from base_price b)");
            execute("create materialized view v8 as (select * from (base_price))");
            execute("create materialized view v9 as (with t as (select * from base_price) select * from t)");
            drainQueues();

            assertQuery("select view_name, view_sql, view_status from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_sql\tview_status
                            v1\tselect *from base_price\tvalid
                            v2\tSELECT*FROM base_price\tvalid
                            v3\tbase_price\tvalid
                            v4\tbase_price\tvalid
                            v5\tbase_price where price > 0\tvalid
                            v6\tbase_price where price * 2 > 0\tvalid
                            v7\tselect b.* from base_price b\tvalid
                            v8\tselect * from (base_price)\tvalid
                            v9\twith t as (select * from base_price) select * from t\tvalid
                            """);
            final String all = "sym\tprice\tts\ngbpusd\t1.5\t2024-09-10T12:01:00.000000Z\njpyusd\t-2.0\t2024-09-10T12:02:00.000000Z\n";
            final String positive = "sym\tprice\tts\ngbpusd\t1.5\t2024-09-10T12:01:00.000000Z\n";
            for (String view : new String[]{"v1", "v2", "v3", "v4", "v7", "v8", "v9"}) {
                assertQuery(view).timestamp("ts").expectSize().noLeakCheck().returns(replaceExpectedTimestamp(all));
            }
            assertQuery("v5").timestamp("ts").expectSize().noLeakCheck().returns(replaceExpectedTimestamp(positive));
            assertQuery("v6").timestamp("ts").expectSize().noLeakCheck().returns(replaceExpectedTimestamp(positive));
        });
    }

    @Test
    public void testSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String viewSql = "select sym0, last(price0) price, ts0 " +
                    "from (select ts as ts0, sym as sym0, price as price0 from base_price) " +
                    "sample by 1h";

            createMatView(viewSql);
            execute(
                    "insert into base_price " +
                            "select 'gbpusd', 1.320 + x / 1000.0, timestamp_sequence('2024-09-10T12:02', 1000000*60*5) " +
                            "from long_sequence(24 * 20 * 5)"
            );
            drainQueues();

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                TestUtils.assertEquals(
                        compiler,
                        sqlExecutionContext,
                        viewSql + " order by ts0, sym0",
                        "price_1h order by ts0, sym0"
                );
            }
        });
    }

    @Test
    public void testTimeZoneGridRefreshMatchesQueryAfterLateRows() throws Exception {
        final String sampleBy = "SELECT ts, count() c, sum(x) s FROM t SAMPLE BY ";
        final String floorUtc = "SELECT timestamp_floor_utc(";
        final String aggregates = ") k, count() c, sum(x) s FROM t";
        assertMemoryLeak(() -> {
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE '+02:00'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE '-05:00'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE '+05:30'");
            assertZoneGridRefresh(sampleBy + "2w ALIGN TO CALENDAR TIME ZONE '+02:00'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE '+02:00' WITH OFFSET '01:00'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE '+02:00' WITH OFFSET '02:00'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE '-05:00' WITH OFFSET '-01:00'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR WITH OFFSET '01:00'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE 'UTC'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE 'Asia/Tokyo'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'");
            assertZoneGridRefresh(sampleBy + "1w ALIGN TO CALENDAR TIME ZONE 'America/New_York'");
            assertZoneGridRefresh(sampleBy + "2w ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '01:00'");
            assertZoneGridRefresh(floorUtc + "'1w', ts, null, null, '+02:00'" + aggregates);
            assertZoneGridRefresh(floorUtc + "'1w', ts, null, '03:00', '-05:00'" + aggregates);
            assertZoneGridRefresh(floorUtc + "'2w', ts, null, null, '+05:30'" + aggregates);
            assertZoneGridRefresh(floorUtc + "'1w', ts, null, '02:00', '+02:00'" + aggregates);
            assertZoneGridRefresh(floorUtc + "'1w', ts, null, null, 'Asia/Kolkata'" + aggregates);
            assertZoneGridRefresh(floorUtc + "'1w', ts, null, '05:00', 'America/New_York'" + aggregates);
            assertZoneGridRefresh("SELECT timestamp_floor('1w', ts, null, '01:00', null" + aggregates);
            assertZoneGridRefresh("SELECT timestamp_floor('1w', ts, null, '00:00', 'UTC'" + aggregates);
            assertZoneGridRefresh(sampleBy + "1d ALIGN TO CALENDAR TIME ZONE '+02:00'");
            assertZoneGridRefresh(sampleBy + "3d ALIGN TO CALENDAR TIME ZONE '-05:00' WITH OFFSET '01:00'");
            assertZoneGridRefresh(sampleBy + "1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'");
            assertZoneGridRefresh(sampleBy + "1M ALIGN TO CALENDAR TIME ZONE '+02:00'");
            assertZoneGridRefresh(sampleBy + "1M ALIGN TO CALENDAR TIME ZONE '-05:00' WITH OFFSET '01:00'");
            assertZoneGridRefresh(sampleBy + "1y ALIGN TO CALENDAR TIME ZONE '+05:30'");
            assertZoneGridRefresh(sampleBy + "6h ALIGN TO CALENDAR TIME ZONE '+05:30' WITH OFFSET '00:07'");
            assertZoneGridRefresh(sampleBy + "4h ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'");
            assertZoneGridRefresh(floorUtc + "'1d', ts, null, null, '+05:30'" + aggregates);
            assertZoneGridRefresh(floorUtc + "'1M', ts, null, null, '-05:00'" + aggregates);
        });
    }

    @Test
    public void testTimerJobStallLogged() throws Exception {
        // ServerMain assigns MatViewTimerJob behind MatViewRefreshJob on every worker of the mat
        // view pool, and a Worker runs its jobs in order, so a refresh drain that never returns
        // keeps the timer job from ticking at all: every timer and period view goes unscheduled
        // while immediate views stay current. The job cannot report that while it is starved -- it
        // is not running -- so it reports the gap the moment it resumes, which is what tells a
        // starved job apart from an idle one.
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(capture, () -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2024-12-12T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh every 1h as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );
            drainQueues();

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            capture.start();
            try {
                // The first tick has no earlier one to measure against, so it reports nothing.
                // Exercise the sentinel even when subtraction overflows to a negative gap.
                timerJob.setTickGapStallThresholdForTesting(Long.MIN_VALUE);
                timerJob.run();
                capture.drain();
                capture.assertNotLogged("materialized view timer job resumed after a long pause");

                // A tick that lands past the threshold reports the gap, and how many timers went
                // unfired through it.
                timerJob.setTickGapStallThresholdForTesting(0);
                timerJob.run();
                capture.drain();
                capture.assertLoggedRE("materialized view timer job resumed after a long pause, "
                        + "no timers fired meanwhile \\[pauseMs=\\d+, timers=2]");
            } finally {
                timerJob.setTickGapStallThresholdForTesting(Long.MAX_VALUE);
                capture.stop();
            }
        });
    }

    @Test
    public void testTimerMatViewBigJumpsClockAfterTickBoundary() throws Exception {
        testTimerMatViewBigJumps(
                null,
                "2024-12-12T12:00:01.000000Z",
                "2024-12-12T13:00:01.000000Z",
                2 * Micros.HOUR_MICROS
        );
    }

    @Test
    public void testTimerMatViewBigJumpsClockAfterTickBoundaryWithTz() throws Exception {
        testTimerMatViewBigJumps(
                "Europe/London",
                "2024-12-12T12:00:01.000000Z",
                "2024-12-12T13:00:01.000000Z",
                2 * Micros.HOUR_MICROS
        );
    }

    @Test
    public void testTimerMatViewBigJumpsClockAtTickBoundary() throws Exception {
        testTimerMatViewBigJumps(
                null,
                "2024-12-12T12:00:00.000000Z",
                "2024-12-12T12:00:00.000000Z",
                Micros.HOUR_MICROS
        );
    }

    @Test
    public void testTimerMatViewBigJumpsClockAtTickBoundaryWithTz() throws Exception {
        testTimerMatViewBigJumps(
                "Europe/London",
                "2024-12-12T12:00:00.000000Z",
                "2024-12-12T12:00:00.000000Z",
                Micros.HOUR_MICROS
        );
    }

    @Test
    public void testTimerMatViewDeferredRefresh() throws Exception {
        assertMemoryLeak(() -> {
            final long start = parseFloorPartialTimestamp("2024-12-12T00:00:00.000000Z");

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createNthTimerMatView(timestampType.getDriver(), timestampType.getDriver().fromMicros(start), 0);

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = start + 61 * Micros.SECOND_MICROS;
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // The current time is after the [start, start+epsilon] interval, so the view shouldn't refresh.
            assertQuery("price_1h_0 order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            currentMicros = start + Micros.HOUR_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // It's the next hourly interval now, so the view should refresh.
            assertQuery("price_1h_0 order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testTimerMatViewKeepsTimersWhenRefreshEnqueueThrows() throws Exception {
        // MatViewTimerJob.processExpiredTimers polls a due timer out of its private queue BEFORE
        // dispatching it, so a throw escaping the dispatch loop -- e.g. a task queue append that
        // fails to grow its queue -- must still hand the polled timers back. Nothing re-creates
        // them, so a dropped timer stops driving its view until the next restart. The put-back
        // lives in a finally; without it the second tick below is the view's last one ever.
        //
        // Keep the refresh intervals update timer an hour out so the tick that hits the seam polls
        // only the two incremental refresh timers, and the injected throw lands on the second enqueue.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "1h");
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String start = "2024-12-12T00:00:00.000000Z";
            currentMicros = parseFloorPartialTimestamp(start) - Micros.MINUTE_MICROS;
            execute(
                    "create materialized view price_1h_a refresh every 1m deferred start '" + start + "' as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );
            execute(
                    "create materialized view price_1h_b refresh every 1m deferred start '" + start + "' as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );

            // Drain the immediately due refresh-interval update timers while both deferred refresh
            // timers are still in the future. The failing tick then polls exactly those two timers.
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            // New base data. The view refreshes on its timer only, so this lands nowhere yet.
            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.500, '2024-09-11T12:01')");
            drainQueues();

            // Second tick: both incremental refresh timers come due and the second enqueue fails.
            currentMicros += Micros.MINUTE_MICROS;
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final AtomicInteger enqueueCount = new AtomicInteger();
            store.setOnTaskQueueAppendForTesting(() -> {
                if (enqueueCount.incrementAndGet() == 2) {
                    throw new OutOfMemoryError("test timer refresh enqueue failure");
                }
            });
            try {
                drainMatViewTimerQueue(timerJob);
                Assert.fail("the queue append failure must escape the timer job");
            } catch (OutOfMemoryError expected) {
                assertContains(expected.getMessage(), "test timer refresh enqueue failure");
            } finally {
                store.setOnTaskQueueAppendForTesting(null);
            }
            Assert.assertEquals(2, enqueueCount.get());
            drainQueues();

            // Both timers remain registered after the partially successful batch.
            assertQuery("select view_name, timers_registered from materialized_views() " +
                    "where view_name in ('price_1h_a', 'price_1h_b') order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\ttimers_registered
                            price_1h_a\t2
                            price_1h_b\t2
                            """);

            // The first enqueue from the failed batch refreshed one view. Add another row after it
            // completes so both views need their restored timers to pick the row up on the next tick.
            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.600, '2024-09-12T12:01')");
            drainQueues();

            // Third tick: both timers the failed tick polled must still be present. Restoring only
            // the last expired timer leaves whichever view enqueued first stale at 1.5.
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("select count() from price_1h_a where price = 1.6")
                    .expectSize()
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("count\n1\n");
            assertQuery("select count() from price_1h_b where price = 1.6")
                    .expectSize()
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("count\n1\n");
        });
    }

    @Test
    public void testTimerMatViewRefreshAfterCreation() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            currentMicros = parseFloorPartialTimestamp("2024-12-12T01:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh every 1m as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day;"
            );

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            // move clock one hour before, so that the timer doesn't trigger
            currentMicros = parseFloorPartialTimestamp("2024-12-12T00:00:00.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // the view should still get refreshed since it's non-deferred
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testTimerMatViewSmallHourJumps() throws Exception {
        testTimerMatViewSmallJumps(
                null,
                "2024-12-12T00:00:00.000000Z",
                "2d",
                "2024-12-11T00:00:00.000000Z",
                Micros.HOUR_MICROS,
                23
        );
    }

    @Test
    public void testTimerMatViewSmallHourJumpsWithTz() throws Exception {
        testTimerMatViewSmallJumps(
                "Europe/London",
                "2024-12-12T00:00:00.000000Z",
                "2d",
                "2024-12-11T00:00:00.000000Z",
                Micros.HOUR_MICROS,
                23
        );
    }

    @Test
    public void testTimerMatViewSmallMinuteJumps1() throws Exception {
        testTimerMatViewSmallJumps(
                null,
                "2024-12-12T01:30:00.000000Z",
                "30m",
                "2024-12-12T01:00:00.000000Z",
                Micros.MINUTE_MICROS,
                29
        );
    }

    @Test
    public void testTimerMatViewSmallMinuteJumps2() throws Exception {
        testTimerMatViewSmallJumps(
                null,
                "2024-12-12T01:30:00.000000Z",
                "30m",
                "2024-12-12T01:45:00.000000Z",
                Micros.MINUTE_MICROS,
                14
        );
    }

    @Test
    public void testTimerMatViewSmallMinuteJumpsWithTz1() throws Exception {
        testTimerMatViewSmallJumps(
                "Europe/London",
                "2024-12-12T01:30:00.000000Z",
                "30m",
                "2024-12-12T01:00:00.000000Z",
                Micros.MINUTE_MICROS,
                29
        );
    }

    @Test
    public void testTimerMatViewSmallMinuteJumpsWithTz2() throws Exception {
        testTimerMatViewSmallJumps(
                "Europe/London",
                "2024-12-12T01:30:00.000000Z",
                "30m",
                "2024-12-12T01:45:00.000000Z",
                Micros.MINUTE_MICROS,
                14
        );
    }

    @Test
    public void testTimerMatViewSmoke() throws Exception {
        assertMemoryLeak(() -> {
            final long start = parseFloorPartialTimestamp("2024-12-12T00:00:00.000000Z");

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createNthTimerMatView(timestampType.getDriver(), timestampType.getDriver().fromMicros(start), 0);

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = start;
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h_0 order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));

            // Tick the timer once again, this time with no new transaction.
            currentMicros += 2 * Micros.HOUR_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Insert new rows
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.321, '2024-09-10T14:02')" +
                            ",('jpyusd', 103.22, '2024-09-10T14:03')"
            );

            // Do more timer ticks.
            currentMicros += 2 * Micros.HOUR_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h_0 order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T14:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.22\t2024-09-10T14:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testTimerMissedFiringsLogged() throws Exception {
        // A timer firing while the refresh the previous one enqueued has not completed schedules
        // nothing, and MatViewTimerJob used to say nothing about it: the view simply stopped moving
        // while materialized_views() kept reporting view_status='valid'. The report is
        // edge-triggered, one line when the view falls behind and one when it catches up, so a view
        // that stays behind for a week does not repeat the same line every interval.
        //
        // Keep the refresh intervals update timer out of the way; only the incremental refresh timer
        // counts missed firings.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "1h");
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(capture, () -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String start = "2024-12-12T00:00:00.000000Z";
            currentMicros = parseFloorPartialTimestamp(start);
            execute(
                    "create materialized view price_1h refresh every 1m deferred start '" + start + "' as (" +
                            "select sym, last(price) as price, ts from base_price sample by 1h" +
                            ") partition by day"
            );
            execute("insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            capture.start();
            try {
                // The first firing enqueues a refresh. drainQueues() deliberately does not follow, so
                // nothing runs that refresh and the view's refresh sequence never advances -- the
                // same standstill a backed-up refresh queue produces.
                drainMatViewTimerQueue(timerJob);
                for (int i = 0; i < 3; i++) {
                    currentMicros += Micros.MINUTE_MICROS;
                    drainMatViewTimerQueue(timerJob);
                }
                capture.drain();
                capture.assertOnlyOnce("materialized view has not refreshed across 3 timer firings");
                capture.assertNotLogged("materialized view timer is scheduling refreshes again");

                // The backlog clears immediately after the third miss, so the next firing must
                // report recovery at the exact threshold.
                drainQueues();
                currentMicros += Micros.MINUTE_MICROS;
                drainMatViewTimerQueue(timerJob);
                capture.drain();
                capture.assertOnlyOnce(
                        "materialized view timer is scheduling refreshes again \\[.*missedFirings=3\\]"
                );
                capture.assertOnlyOnce("materialized view has not refreshed across 3 timer firings");

                // Let that refresh complete. A later successful firing must not report recovery
                // again: the first successful firing reset the missed-firing stretch.
                drainQueues();
                currentMicros += Micros.MINUTE_MICROS;
                drainMatViewTimerQueue(timerJob);
                capture.drain();
                capture.assertOnlyOnce("materialized view timer is scheduling refreshes again");

                // The last firing left a new refresh pending. Isolate its log records and advance
                // through a fourth miss to prove the backlog warning remains edge-triggered.
                capture.start();
                for (int i = 0; i < 4; i++) {
                    currentMicros += Micros.MINUTE_MICROS;
                    drainMatViewTimerQueue(timerJob);
                }
                capture.drain();
                capture.assertOnlyOnce("materialized view has not refreshed across 3 timer firings");
            } finally {
                capture.stop();
            }

            drainQueues();
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp("""
                            sym\tprice\tts
                            gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testTimerPeriodMatView() throws Exception {
        testPeriodRefresh("every 1h deferred", null, true);
    }

    @Test
    public void testTimerPeriodMatViewFullRefresh() throws Exception {
        testPeriodRefresh("every 1h deferred", "full", true);
    }

    @Test
    public void testTimerPeriodMatViewIncrementalRefresh() throws Exception {
        testPeriodRefresh("every 1h deferred", "incremental", true);
    }

    @Test
    public void testTimerPeriodWithTzMatView() throws Exception {
        testPeriodWithTzRefresh("every 1h deferred", null, true);
    }

    @Test
    public void testTimerPeriodWithTzMatViewFullRefresh() throws Exception {
        testPeriodWithTzRefresh("every 1h deferred", "full", true);
    }

    @Test
    public void testTimerPeriodWithTzMatViewIncrementalRefresh() throws Exception {
        testPeriodWithTzRefresh("every 1h deferred", "incremental", true);
    }

    @Test
    public void testTimersRegistered() throws Exception {
        // Timers live only in MatViewTimerJob's in-memory heap, so timers_registered is the only
        // surface that shows whether anything schedules a view at all. An immediate, non-period view,
        // which base table commits drive on their own, owns only the refresh intervals update timer,
        // which keeps its backlog while it is invalid; zero for any view means nothing schedules it,
        // while view_status keeps reporting 'valid' and every other column keeps describing the timer
        // settings the view is not using.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            final String viewSql = " as select sym, last(price) as price, ts from base_price sample by 1h";
            execute("create materialized view price_immediate refresh immediate" + viewSql);
            execute("create materialized view price_manual refresh manual" + viewSql);
            execute("create materialized view price_period refresh immediate period (length 1d)" + viewSql);
            execute("create materialized view price_timer refresh every 1h" + viewSql);
            execute("create materialized view price_timer_period refresh every 1h deferred period (length 1d)" + viewSql);
            drainQueues();

            final String timersSql = "select view_name, refresh_type, view_status, timers_registered " +
                    "from materialized_views() order by view_name";

            // drainQueues() never runs MatViewTimerJob, so it holds nothing yet and every view,
            // including the four that cannot refresh without a timer, reports zero.
            assertQuery(timersSql)
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimers_registered
                            price_immediate\timmediate\tvalid\t0
                            price_manual\tmanual\tvalid\t0
                            price_period\timmediate\tvalid\t0
                            price_timer\ttimer\tvalid\t0
                            price_timer_period\ttimer\tvalid\t0
                            """);

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // One refresh intervals update timer per view, one period timer per non-manual period
            // view, and one incremental refresh timer per timer view.
            assertQuery(timersSql)
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimers_registered
                            price_immediate\timmediate\tvalid\t1
                            price_manual\tmanual\tvalid\t1
                            price_period\timmediate\tvalid\t2
                            price_timer\ttimer\tvalid\t2
                            price_timer_period\ttimer\tvalid\t3
                            """);

            // Dropping a view unregisters its timers, and the remaining views keep theirs.
            execute("drop materialized view price_timer_period");
            drainQueues();
            drainMatViewTimerQueue(timerJob);

            assertQuery(timersSql)
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimers_registered
                            price_immediate\timmediate\tvalid\t1
                            price_manual\tmanual\tvalid\t1
                            price_period\timmediate\tvalid\t2
                            price_timer\ttimer\tvalid\t2
                            """);
        });
    }

    @Test
    public void testTimersRegisteredAfterAlterRefresh() throws Exception {
        // ALTER ... SET REFRESH is the only thing that registers timers for a view that had none,
        // and the only thing that removes them again. timers_registered is what makes either
        // outcome visible: the stranded view this test's siblings cover reported
        // refresh_type='timer' and view_status='valid' with nothing scheduling it.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh immediate as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h"
            );

            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final String timersSql = "select view_name, refresh_type, view_status, timers_registered " +
                    "from materialized_views()";

            assertQuery(timersSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimers_registered
                            price_1h\timmediate\tvalid\t1
                            """);

            execute("alter materialized view price_1h set refresh every 1h;");
            drainQueues();
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // The refresh intervals update timer and the incremental refresh timer.
            assertQuery(timersSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimers_registered
                            price_1h\ttimer\tvalid\t2
                            """);

            execute("alter materialized view price_1h set refresh immediate;");
            drainQueues();
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            // Back to base table commits driving the view, so the job holds only the refresh intervals
            // update timer for it again.
            assertQuery(timersSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tview_status\ttimers_registered
                            price_1h\timmediate\tvalid\t1
                            """);
        });
    }

    @Test
    public void testTimersRegisteredOnceWhenAddFollowsProcessedUpdate() throws Exception {
        testTimersRegisteredOnceWhenAddFollowsUpdate(true);
    }

    @Test
    public void testTimersRegisteredOnceWhenAddFollowsQueuedUpdate() throws Exception {
        testTimersRegisteredOnceWhenAddFollowsUpdate(false);
    }

    @Test
    public void testTimerViewRegisteredWhileRefreshQueueStaysBusy() throws Exception {
        // The reported outage, read through timers_registered: a timer view stayed unregistered for a
        // week while immediate views on the same base table stayed current. The refresh queue never
        // emptied, so the refresh job never returned and the timer job never got its turn.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            final String viewSql = " as select sym, last(price) as price, ts from base_price sample by 1h";
            execute("create materialized view price_immediate refresh immediate" + viewSql);
            execute("create materialized view price_timer refresh every 1h" + viewSql);
            execute("insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
            drainQueues();

            final TableToken immediateToken = engine.getTableTokenIfExists("price_immediate");
            Assert.assertNotNull(immediateToken);

            // Stands in for continuous ingestion: every dequeue puts another task back, so the queue is
            // never empty. The budget is what keeps a regressed job failing this test rather than
            // hanging it.
            final int refillBudget = 10_000;
            final AtomicInteger remainingRefills = new AtomicInteger(refillBudget);
            final AtomicInteger dequeued = new AtomicInteger();
            final MatViewStateStore busyStore = new ForwardingMatViewStateStore(engine.getMatViewStateStore()) {
                @Override
                public boolean tryDequeueRefreshTask(MatViewRefreshTask task) {
                    final boolean isDequeued = super.tryDequeueRefreshTask(task);
                    if (isDequeued) {
                        dequeued.incrementAndGet();
                        if (remainingRefills.decrementAndGet() > 0) {
                            super.enqueueIncrementalRefresh(immediateToken);
                        }
                    }
                    return isDequeued;
                }
            };

            // Not closed on purpose: ForwardingMatViewStateStore.close() closes its delegate, which is
            // the engine's own store.
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(engine, 1, busyStore)) {
                final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
                busyStore.enqueueIncrementalRefresh(immediateToken);

                // One worker pass, in the order ServerMain.setupMatViewJobs assigns the two jobs.
                refreshJob.run();
                timerJob.run();

                Assert.assertTrue(
                        "the refresh job drained " + dequeued.get() + " of " + refillBudget + " refillable"
                                + " tasks before yielding, so the timer job only ran once ingestion stopped",
                        dequeued.get() < refillBudget
                );

                // One refresh intervals update timer per view, plus one incremental refresh timer for the
                // timer view.
                assertQuery("select view_name, refresh_type, view_status, timers_registered " +
                        "from materialized_views() order by view_name")
                        .noLeakCheck()
                        .returns("""
                                view_name	refresh_type	view_status	timers_registered
                                price_immediate	immediate	valid	1
                                price_timer	timer	valid	2
                                """);
            }
        });
    }

    @Test
    public void testTimestampFloorDstRefreshesExistingBucket() throws Exception {
        assertMemoryLeak(() -> {
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, null, 'America/New_York') k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-03-10T10:00:00Z'), (2, '2024-03-11T02:00:00Z')",
                    "(3, '2024-03-10T12:00:00Z')",
                    "k\tc\ts\n2024-03-10T05:00:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, null, 'Europe/Berlin') k, count() c, sum(x) s FROM t",
                    "(1, '2024-10-27T10:00:00Z'), (2, '2024-10-27T22:30:00Z')",
                    "(3, '2024-10-27T12:00:00Z')",
                    "k\tc\ts\n2024-10-26T22:00:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1h', ts, null, '00:30', 'Europe/Berlin') k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-03-31T00:40:00Z'), (2, '2024-03-31T01:10:00Z')",
                    "(3, '2024-03-31T00:50:00Z')",
                    "k\tc\ts\n2024-03-31T00:30:00.000000Z\t3\t6\n"
            );
        });
    }

    @Test
    public void testTimestampFloorEpochOriginRefreshesExistingBucket() throws Exception {
        // 3-day buckets start 19_722 days after the epoch, on 2023-12-31; 2-year buckets on even years since 1970;
        // weeks with an offset on the epoch's weekday, Thursday, 2024-01-11, at the offset
        assertMemoryLeak(() -> {
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('3d', ts, '1970-01-01') k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-01-02T10:00:00Z'), (2, '2024-01-03T02:00:00Z')",
                    "(4, '2023-12-31T00:00:00Z')",
                    "k\tc\ts\n2023-12-31T00:00:00.000000Z\t2\t5\n2024-01-03T00:00:00.000000Z\t1\t2\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('1M', ts, '1970-01-01T00:00:00Z'::TIMESTAMP) k, count() c, sum(x) s FROM t",
                    "(1, '2024-02-10T00:00:00Z'), (2, '2024-03-01T05:00:00Z')",
                    "(4, '2024-02-29T23:59:59Z')",
                    "k\tc\ts\n2024-02-01T00:00:00.000000Z\t2\t5\n2024-03-01T00:00:00.000000Z\t1\t2\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('2y', ts, 0::TIMESTAMP_NS) k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-06-01T00:00:00Z'), (2, '2026-01-01T00:00:00Z')",
                    "(4, '2025-12-31T23:59:59Z')",
                    "k\tc\ts\n2024-01-01T00:00:00.000000Z\t2\t5\n2026-01-01T00:00:00.000000Z\t1\t2\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('15m', ts::#TYPE, '1970-01-01', null, null) k, count() c, sum(x) s "
                            + "FROM t ORDER BY k",
                    "(1, '2024-01-02T10:14:59Z'), (2, '2024-01-02T10:15:00Z')",
                    "(4, '2024-01-02T10:00:00Z')",
                    "k\tc\ts\n2024-01-02T10:00:00.000000Z\t2\t5\n2024-01-02T10:15:00.000000Z\t1\t2\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('1w', ts, '1970-01-01', '01:00', null) k, count() c, sum(x) s FROM t",
                    "(1, '2024-01-12T00:00:00Z'), (2, '2024-01-18T01:00:00Z')",
                    "(4, '2024-01-11T01:00:00Z')",
                    "k\tc\ts\n2024-01-11T01:00:00.000000Z\t2\t5\n2024-01-18T01:00:00.000000Z\t1\t2\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, '1970-01-01', null, 'Europe/Berlin') k, count() c, sum(x) s "
                            + "FROM t GROUP BY 1",
                    "(1, '2024-01-02T05:00:00Z'), (2, '2024-01-02T23:30:00Z')",
                    "(4, '2024-01-01T23:00:00Z')",
                    "k\tc\ts\n2024-01-01T23:00:00.000000Z\t2\t5\n2024-01-02T23:00:00.000000Z\t1\t2\n"
            );
            // without the epoch origin that CREATE refuses, the late rows land in Monday weeks
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('1w', ts, null) k, count() c, sum(x) s FROM t",
                    "(1000, '2024-01-16T00:00:00Z')",
                    "(100, '2024-01-12T00:00:00Z'), (5, '2024-01-13T00:00:00Z')",
                    "k\tc\ts\n2024-01-08T00:00:00.000000Z\t2\t105\n2024-01-15T00:00:00.000000Z\t1\t1000\n"
            );
        });
    }

    @Test
    public void testTimestampFloorFixedZoneWeeksRefreshExistingBucket() throws Exception {
        // a zone a constant offset away from UTC starts weeks on the local Monday, or, with an offset, on the local
        // Thursday at the offset, which for '+02:00' WITH OFFSET '02:00' is the Thursday's start in UTC
        assertMemoryLeak(() -> {
            assertTimestampFloorRefresh(
                    "SELECT ts, count() c, sum(x) s FROM t SAMPLE BY 1w ALIGN TO CALENDAR TIME ZONE '+02:00'",
                    "(1, '2024-01-07T22:00:00Z'), (2, '2024-01-15T12:00:00Z')",
                    "(4, '2024-01-12T00:00:00Z')",
                    "ts\tc\ts\n2024-01-07T22:00:00.000000Z\t2\t5\n2024-01-14T22:00:00.000000Z\t1\t2\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT ts, count() c, sum(x) s FROM t SAMPLE BY 1w ALIGN TO CALENDAR TIME ZONE '+02:00' "
                            + "WITH OFFSET '02:00'",
                    "(1, '2024-01-11T00:00:00Z'), (2, '2024-01-18T05:00:00Z')",
                    "(4, '2024-01-17T23:59:59Z')",
                    "ts\tc\ts\n2024-01-11T00:00:00.000000Z\t2\t5\n2024-01-18T00:00:00.000000Z\t1\t2\n"
            );
            // two-week buckets count from the Monday 1969-12-29, so one starts on 2024-01-01
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('2w', ts, null, null, '-05:00') k, count() c, sum(x) s FROM t",
                    "(1, '2024-01-10T00:00:00Z'), (2, '2024-01-15T05:00:00Z')",
                    "(4, '2024-01-15T04:59:59Z')",
                    "k\tc\ts\n2024-01-01T05:00:00.000000Z\t2\t5\n2024-01-15T05:00:00.000000Z\t1\t2\n"
            );
        });
    }

    @Test
    public void testTimestampFloorMonthRefreshesExistingBucket() throws Exception {
        assertMemoryLeak(() -> {
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1M', ts, null, null, 'America/New_York') k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-02-10T00:00:00Z'), (2, '2024-03-01T02:00:00Z')",
                    "(3, '2024-02-15T00:00:00Z')",
                    "k\tc\ts\n2024-02-01T05:00:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('1M', ts, null, '10:00', null) k, count() c, sum(x) s FROM t",
                    "(1, '2024-02-10T00:00:00Z'), (2, '2024-03-01T05:00:00Z')",
                    "(3, '2024-02-15T00:00:00Z')",
                    "k\tc\ts\n2024-02-01T10:00:00.000000Z\t3\t6\n"
            );
        });
    }

    @Test
    public void testTimestampFloorOffsetRefreshesExistingBucket() throws Exception {
        assertMemoryLeak(() -> {
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('1h', ts, null, '00:30', null) k, count() c, sum(x) s FROM t",
                    "(1, '2024-01-02T10:40:00Z'), (2, '2024-01-02T11:10:00Z')",
                    "(3, '2024-01-02T10:50:00Z')",
                    "k\tc\ts\n2024-01-02T10:30:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor('1h', ts::#TYPE, null, '00:30', 'UTC') k, count() c, sum(x) s FROM t ORDER BY k",
                    "(1, '2024-01-02T10:40:00Z'), (2, '2024-01-02T11:10:00Z')",
                    "(3, '2024-01-02T10:50:00Z')",
                    "k\tc\ts\n2024-01-02T10:30:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1h', ts, null, '00:30', null) k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-01-02T10:40:00Z'), (2, '2024-01-02T11:10:00Z')",
                    "(3, '2024-01-02T10:50:00Z')",
                    "k\tc\ts\n2024-01-02T10:30:00.000000Z\t3\t6\n"
            );
        });
    }

    @Test
    public void testTimestampFloorOverNestedSampleByAcrossTimeZones() throws Exception {
        assertMemoryLeak(() -> {
            final String[] kolkataDays = {
                    "SELECT ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata') "
                            + "SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '18:30'",
                    "SELECT ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:30') "
                            + "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata'"
            };
            for (String query : kolkataDays) {
                assertNestedSampleByRefresh(
                        query,
                        """
                                ts\ts
                                2024-02-29T18:30:00.000000Z\t23
                                2024-03-01T18:30:00.000000Z\t8
                                """,
                        """
                                ts\ts
                                2024-02-29T18:30:00.000000Z\t55
                                2024-03-01T18:30:00.000000Z\t8
                                """
                );
            }
            assertNestedSampleByRefresh(
                    "SELECT ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata') "
                            + "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:30'",
                    """
                            ts\ts
                            2024-02-29T23:30:00.000000Z\t1
                            2024-03-01T00:30:00.000000Z\t16
                            2024-03-01T04:30:00.000000Z\t2
                            2024-03-01T11:30:00.000000Z\t4
                            2024-03-02T00:30:00.000000Z\t8
                            """,
                    """
                            ts\ts
                            2024-02-29T23:30:00.000000Z\t1
                            2024-03-01T00:30:00.000000Z\t16
                            2024-03-01T04:30:00.000000Z\t2
                            2024-03-01T10:30:00.000000Z\t32
                            2024-03-01T11:30:00.000000Z\t4
                            2024-03-02T00:30:00.000000Z\t8
                            """
            );
            // Helsinki shows +03:00 in July, but its sub-day buckets floor on the standard +02:00, at even UTC hours.
            assertNestedSampleByRefresh(
                    "SELECT ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 2h ALIGN TO CALENDAR TIME ZONE 'Europe/Helsinki') SAMPLE BY 1d",
                    "(1, '2024-07-01T00:10:00Z'), (2, '2024-07-01T21:30:00Z'), (4, '2024-07-02T01:00:00Z')",
                    "(16, '2024-07-01T23:30:00Z')",
                    """
                            ts\ts
                            2024-07-01T00:00:00.000000Z\t19
                            2024-07-02T00:00:00.000000Z\t4
                            """,
                    "(32, '2024-07-02T00:30:00Z')",
                    """
                            ts\ts
                            2024-07-01T00:00:00.000000Z\t19
                            2024-07-02T00:00:00.000000Z\t36
                            """
            );
        });
    }

    @Test
    public void testTimestampFloorOfDeclaredTimestampRefreshesExistingBucket() throws Exception {
        // Each late row lands in a bucket of the view's timestamp that the view holds. A refresh by the hour of ts2 or
        // by the day of SAMPLE BY would miss the row or add a second one for the bucket.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    (1, '2024-02-28T07:20:00Z', '2024-03-01T00:10:00Z'),
                    (2, '2024-02-28T09:40:00Z', '2024-03-01T05:00:00Z'),
                    (8, '2024-02-28T09:10:00Z', '2024-03-15T02:00:00Z'),
                    (4, '2024-02-28T07:50:00Z', '2024-04-02T01:00:00Z')
                    """);
            drainWalQueue();
            final String hourOfOtherColumn = "SELECT timestamp_floor('1h', ts2) a, timestamp_floor('1d', ts) ts, sum(x) s FROM t GROUP BY 1, 2";
            final String monthOverDays = "SELECT ts, timestamp_floor('1M', ts) m, sum(x) s FROM t SAMPLE BY 1d";
            execute("CREATE MATERIALIZED VIEW hv AS (" + hourOfOtherColumn + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW mv AS (" + monthOverDays + ") TIMESTAMP(m) PARTITION BY MONTH");
            drainWalAndMatViewQueues();
            execute("INSERT INTO t VALUES (32, '2024-02-28T10:30:00Z', '2024-03-01T10:30:00Z'), (64, '2024-02-28T07:00:00Z', '2024-03-15T00:00:00Z')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM hv ORDER BY ts, a").noLeakCheck().timestamp("ts").expectSize().returns("""
                    a\tts\ts
                    2024-02-28T07:00:00.000000Z\t2024-03-01T00:00:00.000000Z\t1
                    2024-02-28T09:00:00.000000Z\t2024-03-01T00:00:00.000000Z\t2
                    2024-02-28T10:00:00.000000Z\t2024-03-01T00:00:00.000000Z\t32
                    2024-02-28T07:00:00.000000Z\t2024-03-15T00:00:00.000000Z\t64
                    2024-02-28T09:00:00.000000Z\t2024-03-15T00:00:00.000000Z\t8
                    2024-02-28T07:00:00.000000Z\t2024-04-02T00:00:00.000000Z\t4
                    """);
            assertSqlCursors("SELECT * FROM (" + hourOfOtherColumn + ") ORDER BY ts, a", "SELECT * FROM hv ORDER BY ts, a");
            assertQuery("SELECT * FROM mv ORDER BY m, ts").noLeakCheck().timestamp("m").expectSize().returns("""
                    ts\tm\ts
                    2024-03-01T00:00:00.000000Z\t2024-03-01T00:00:00.000000Z\t35
                    2024-03-15T00:00:00.000000Z\t2024-03-01T00:00:00.000000Z\t72
                    2024-04-02T00:00:00.000000Z\t2024-04-01T00:00:00.000000Z\t4
                    """);
            assertSqlCursors("SELECT * FROM (" + monthOverDays + ") ORDER BY m, ts", "SELECT * FROM mv ORDER BY m, ts");
        });
    }

    @Test
    public void testTimestampFloorOverNestedTimestampFloorRefreshesExistingBucket() throws Exception {
        // The late row lands in an hour of its own but in a day the view holds: a refresh by the hour would replace
        // the day's row with the late row's sum alone.
        assertMemoryLeak(() -> {
            final String[] dailyGrids = {
                    "SELECT timestamp_floor('1d', h) ts, sum(s) s FROM (SELECT timestamp_floor('1h', ts) h, sum(x) s FROM t GROUP BY 1) ORDER BY ts",
                    "SELECT timestamp_floor('1h', d) ts, sum(s) s FROM (SELECT timestamp_floor('1d', ts) d, sum(x) s FROM t GROUP BY 1) ORDER BY ts",
                    "SELECT timestamp_floor('1h', d) ts, sum(x) s FROM (SELECT timestamp_floor('1d', ts) d, x FROM t) ORDER BY ts"
            };
            for (String query : dailyGrids) {
                assertNestedSampleByRefresh(
                        query,
                        """
                                ts\ts
                                2024-03-01T00:00:00.000000Z\t23
                                2024-03-02T00:00:00.000000Z\t8
                                """,
                        """
                                ts\ts
                                2024-03-01T00:00:00.000000Z\t55
                                2024-03-02T00:00:00.000000Z\t8
                                """
                );
            }
            assertNestedSampleByRefresh(
                    "SELECT timestamp_floor_utc('1d', h, null, null, 'Europe/Berlin') ts, sum(s) s FROM (SELECT timestamp_floor('1h', ts) h, sum(x) s FROM t GROUP BY 1) ORDER BY ts",
                    """
                            ts\ts
                            2024-02-29T23:00:00.000000Z\t23
                            2024-03-01T23:00:00.000000Z\t8
                            """,
                    """
                            ts\ts
                            2024-02-29T23:00:00.000000Z\t55
                            2024-03-01T23:00:00.000000Z\t8
                            """
            );
            assertNestedSampleByRefresh(
                    "SELECT timestamp_floor_utc('2h', h, null, '00:30', null) ts, sum(s) s FROM "
                            + "(SELECT timestamp_floor_utc('1h', ts, null, '00:30', null) h, sum(x) s FROM t GROUP BY 1) ORDER BY ts",
                    """
                            ts\ts
                            2024-02-29T22:30:00.000000Z\t1
                            2024-03-01T00:30:00.000000Z\t16
                            2024-03-01T04:30:00.000000Z\t2
                            2024-03-01T10:30:00.000000Z\t4
                            2024-03-02T00:30:00.000000Z\t8
                            """,
                    """
                            ts\ts
                            2024-02-29T22:30:00.000000Z\t1
                            2024-03-01T00:30:00.000000Z\t16
                            2024-03-01T04:30:00.000000Z\t2
                            2024-03-01T10:30:00.000000Z\t36
                            2024-03-02T00:30:00.000000Z\t8
                            """
            );
        });
    }

    @Test
    public void testTimestampFloorOverNestedSampleByRefreshesExistingBucket() throws Exception {
        assertMemoryLeak(() -> {
            assertNestedSampleByRefresh(
                    "SELECT timestamp_floor('1d', ts) ts, sum(s) s, sum(c) c FROM (SELECT ts, sum(x) s, count() c FROM t SAMPLE BY 1h) ORDER BY ts",
                    """
                            ts\ts\tc
                            2024-03-01T00:00:00.000000Z\t23\t4
                            2024-03-02T00:00:00.000000Z\t8\t1
                            """,
                    """
                            ts\ts\tc
                            2024-03-01T00:00:00.000000Z\t55\t5
                            2024-03-02T00:00:00.000000Z\t8\t1
                            """
            );
            assertNestedSampleByRefresh(
                    "SELECT timestamp_floor('1d', ts) ts, s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1h) ORDER BY ts",
                    """
                            ts\ts
                            2024-03-01T00:00:00.000000Z\t2
                            2024-03-01T00:00:00.000000Z\t4
                            2024-03-01T00:00:00.000000Z\t17
                            2024-03-02T00:00:00.000000Z\t8
                            """,
                    """
                            ts\ts
                            2024-03-01T00:00:00.000000Z\t2
                            2024-03-01T00:00:00.000000Z\t4
                            2024-03-01T00:00:00.000000Z\t17
                            2024-03-01T00:00:00.000000Z\t32
                            2024-03-02T00:00:00.000000Z\t8
                            """
            );
            assertNestedSampleByRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, null, 'Europe/Berlin') ts, sum(s) s FROM " +
                            "(SELECT ts, sum(x) s FROM t SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin') ORDER BY ts",
                    """
                            ts\ts
                            2024-02-29T23:00:00.000000Z\t23
                            2024-03-01T23:00:00.000000Z\t8
                            """,
                    """
                            ts\ts
                            2024-02-29T23:00:00.000000Z\t55
                            2024-03-01T23:00:00.000000Z\t8
                            """
            );
            final String[] dailyGrids = {
                    "SELECT timestamp_floor('1h', ts) ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1d) ORDER BY ts",
                    "SELECT timestamp_floor('1h', ts) ts, sum(s) s FROM (SELECT ts, sum(x) s FROM (SELECT * FROM t WHERE x > 0) SAMPLE BY 1d) ORDER BY ts",
                    "SELECT ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1d) SAMPLE BY 1h",
                    "SELECT timestamp_floor('1d', ts) ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin') ORDER BY ts"
            };
            for (String query : dailyGrids) {
                assertNestedSampleByRefresh(
                        query,
                        """
                                ts\ts
                                2024-03-01T00:00:00.000000Z\t23
                                2024-03-02T00:00:00.000000Z\t8
                                """,
                        """
                                ts\ts
                                2024-03-01T00:00:00.000000Z\t55
                                2024-03-02T00:00:00.000000Z\t8
                                """
                );
            }
            assertNestedSampleByRefresh(
                    "SELECT timestamp_floor('1h', ts) ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin') ORDER BY ts",
                    """
                            ts\ts
                            2024-02-29T23:00:00.000000Z\t23
                            2024-03-01T23:00:00.000000Z\t8
                            """,
                    """
                            ts\ts
                            2024-02-29T23:00:00.000000Z\t55
                            2024-03-01T23:00:00.000000Z\t8
                            """
            );
            assertNestedSampleByRefresh(
                    "SELECT timestamp_floor('1M', ts) ts, sum(s) s FROM (SELECT ts, sum(x) s FROM t SAMPLE BY 1d) ORDER BY ts",
                    """
                            ts\ts
                            2024-03-01T00:00:00.000000Z\t31
                            """,
                    """
                            ts\ts
                            2024-03-01T00:00:00.000000Z\t63
                            """
            );
        });
    }

    @Test
    public void testTimestampFloorUtcTimeZoneRefreshesExistingBucket() throws Exception {
        assertMemoryLeak(() -> {
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, null, 'America/New_York') k, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-01-02T10:00:00Z'), (2, '2024-01-03T02:00:00Z')",
                    "(3, '2024-01-02T12:00:00Z')",
                    "k\tc\ts\n2024-01-02T05:00:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, null, '-05:00') k, count() c, sum(x) s FROM t",
                    "(1, '2024-01-02T10:00:00Z'), (2, '2024-01-03T02:00:00Z')",
                    "(3, '2024-01-02T12:00:00Z')",
                    "k\tc\ts\n2024-01-02T05:00:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, '02:00', 'Europe/Berlin') k, count() c, sum(x) s FROM t GROUP BY k",
                    "(1, '2024-01-02T05:00:00Z'), (2, '2024-01-03T00:30:00Z')",
                    "(3, '2024-01-02T06:00:00Z')",
                    "k\tc\ts\n2024-01-02T01:00:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, null, 'America/New_York') ts, count() c, sum(x) s FROM t GROUP BY 1",
                    "(1, '2024-01-02T10:00:00Z'), (2, '2024-01-03T02:00:00Z')",
                    "(3, '2024-01-02T12:00:00Z')",
                    "ts\tc\ts\n2024-01-02T05:00:00.000000Z\t3\t6\n"
            );
            assertTimestampFloorRefresh(
                    "SELECT timestamp_floor_utc('1d', ts, null, null, 'America/New_York') k, count() c, sum(x) s FROM (SELECT ts, x FROM t WHERE x > 0)",
                    "(1, '2024-01-02T10:00:00Z'), (2, '2024-01-03T02:00:00Z')",
                    "(3, '2024-01-02T12:00:00Z')",
                    "k\tc\ts\n2024-01-02T05:00:00.000000Z\t3\t6\n"
            );
        });
    }

    @Test
    public void testTimestampGetsRefreshedOnInvalidation() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String viewQuery = "select sym, last(price) as price, ts from base_price sample by 1d";
            createMatView(viewQuery);

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            final String expected = """
                    sym\tprice\tts
                    gbpusd\t1.321\t2024-09-10T00:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T00:00:00.000000Z
                    """;
            assertQuery(viewQuery)
                    .timestamp("ts")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
            assertQuery("price_1h")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));

            currentMicros = parseFloorPartialTimestamp("2020-01-01T01:01:01.000000Z");
            execute("drop table base_price;");
            drainQueues();

            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn
                            price_1h\timmediate\tbase_price\t2020-01-01T01:01:01.000000Z\t2020-01-01T01:01:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1d\tinvalid\t1\t-1
                            """);
        });
    }

    @Test
    public void testTryingToDropMatViewAsTable() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            try {
                execute("drop table price_1h");
                Assert.fail("Expected exception missing");
            } catch (SqlException e) {
                Assert.assertEquals(11, e.getPosition());
                Assert.assertTrue(e.getMessage().contains("table name expected, got view or materialized view name"));
            }
        });
    }

    @Test
    public void testTruncateBarrierDoesNotAdvanceRefreshBaseTxnPastTruncate() throws Exception {
        // The truncate is no longer a barrier but a cut: a refresh that scans a TRUNCATE drops the intervals queued
        // before it, keeps the view's rows and advances the refresh position past the truncate.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            createMatView("mv", "select ts, count() cnt from base sample by 1h");
            execute("insert into base values ('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-10T12:30')");
            drainQueues(); // applies base WAL and converges the view

            final TableToken baseToken = engine.verifyTableName("base");
            final TableToken viewToken = engine.verifyTableName("mv");
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewState state = store.getViewState(viewToken);
            Assert.assertNotNull(state);
            final long baseTxnBeforeTruncate = state.getLastRefreshBaseTxn();
            Assert.assertTrue(baseTxnBeforeTruncate > -1);

            // A row before the truncate, the truncate, and a later bucket. Apply only the base WAL so that all
            // three sit in the gap the next incremental refresh scans, WITHOUT processing mat-view tasks yet.
            execute("insert into base values ('a', 3.0, '2024-09-10T12:45')");
            execute("truncate table base");
            execute("insert into base values ('a', 9.0, '2024-09-10T20:00')");
            drainWalQueue();

            // Drain any queued mat-view task before the lone refresh run, so the refresh run itself is what scans
            // the truncate.
            final MatViewRefreshTask discard = new MatViewRefreshTask();
            while (store.tryDequeueRefreshTask(discard)) {
                // drop
            }

            store.enqueueIncrementalRefresh(viewToken);
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.run();
            }

            Assert.assertEquals(
                    "a refresh that scans a truncate advances the persisted base txn past it",
                    engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn(),
                    state.getLastRefreshBaseTxn()
            );
            Assert.assertTrue(state.getLastRefreshBaseTxn() > baseTxnBeforeTruncate);
            Assert.assertFalse("the truncate must leave the view valid", state.isInvalid());
            drainWalAndMatViewQueues();
            assertQuery("select view_status, invalidation_reason from materialized_views where view_name = 'mv'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_status\tinvalidation_reason\nvalid\t\n");
            // The 12:00 bucket keeps its count from before the truncate: the interval of the 12:45 row, written
            // before the truncate, is dropped.
            assertQuery("mv")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tcnt
                            2024-09-10T12:00:00.000000Z\t2
                            2024-09-10T20:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testRefreshIntervalsAdvanceOnlyAfterFirstDataRefresh() throws Exception {
        // Pins the bootstrap invariant of updateRefreshIntervals0: refreshIntervalsBaseTxn advances (the
        // setRefreshIntervalsBaseTxn call) only inside if (lastRefreshTxn > -1), where lastRefreshTxn =
        // max(lastRefreshBaseTxn, refreshIntervalsBaseTxn). With both at the -1 default that block is skipped, so
        // the first advance requires lastRefreshBaseTxn already > -1 -- a never-data-refreshed view can never
        // reach refreshIntervalsBaseTxn > -1, and its first build recomputes the whole base.
        //
        // A built-in positive control keeps the no-advance assertion honest: the SAME
        // UPDATE_REFRESH_INTERVALS pass DOES advance refreshIntervalsBaseTxn once the view has refreshed, so
        // the no-advance below is the bootstrap invariant, not an inert job.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("create materialized view mv refresh manual as select ts, count() cnt from base sample by 1h");
            execute("insert into base values ('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-10T12:30')");
            drainWalQueue(); // apply the base WAL only; the manual view is not refreshed yet

            final TableToken viewToken = engine.verifyTableName("mv");
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewState state = store.getViewState(viewToken);
            Assert.assertNotNull(state);
            Assert.assertEquals("precondition: the view has never refreshed data", -1, state.getLastRefreshBaseTxn());
            Assert.assertEquals("precondition: no intervals tracked yet", -1, state.getRefreshIntervalsBaseTxn());

            // Drop the queued initial-population refresh so the view stays never-refreshed
            // (lastRefreshBaseTxn == -1) and ONLY the interval pass below runs -- draining it instead would
            // run the first refresh and set lastRefreshBaseTxn, defeating the invariant check.
            final MatViewRefreshTask discard = new MatViewRefreshTask();
            while (store.tryDequeueRefreshTask(discard)) {
                // drop
            }

            // Invariant: a standalone UPDATE_REFRESH_INTERVALS pass on a never-data-refreshed view must NOT
            // bootstrap refreshIntervalsBaseTxn (updateRefreshIntervals0 short-circuits at lastRefreshTxn > -1).
            store.enqueueUpdateRefreshIntervals(viewToken);
            drainMatViewQueue(engine);
            Assert.assertEquals(
                    "an UPDATE_REFRESH_INTERVALS pass must not advance refreshIntervalsBaseTxn before the first data refresh",
                    -1,
                    state.getRefreshIntervalsBaseTxn()
            );
            Assert.assertEquals("the interval pass must not have refreshed data", -1, state.getLastRefreshBaseTxn());

            // Positive control, step 1: the first data refresh sets lastRefreshBaseTxn > -1.
            store.enqueueIncrementalRefresh(viewToken);
            drainMatViewQueue(engine);
            Assert.assertTrue("control: a data refresh must set lastRefreshBaseTxn", state.getLastRefreshBaseTxn() > -1);

            // Positive control, step 2: with the view now refreshed, the SAME interval pass over a fresh gap
            // DOES advance refreshIntervalsBaseTxn -- proving the no-advance above was the bootstrap
            // invariant, not an inert job.
            execute("insert into base values ('a', 3.0, '2024-09-10T13:00')");
            drainWalQueue();
            store.enqueueUpdateRefreshIntervals(viewToken);
            drainMatViewQueue(engine);
            Assert.assertTrue(
                    "control: once refreshed, an UPDATE_REFRESH_INTERVALS pass advances refreshIntervalsBaseTxn",
                    state.getRefreshIntervalsBaseTxn() > -1
            );
        });
    }

    @Test
    public void testTruncateBarrierInvalidatesChainedMatView() throws Exception {
        // A truncate under view A no longer invalidates A, nor cascades to view B, built on A. A's refresh drops
        // the intervals queued before the truncate and keeps its rows, and B follows A's commits.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            createMatView("mv_a", "select ts, count() cnt from base sample by 1h");
            // View B is chained on top of A (a mat-view on a mat-view).
            createMatView("mv_b", "select ts, sum(cnt) cnt from mv_a sample by 1d");
            execute("insert into base values ('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-10T12:30')");
            drainQueues();

            final TableToken viewA = engine.verifyTableName("mv_a");
            final TableToken viewB = engine.verifyTableName("mv_b");
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewState stateA = store.getViewState(viewA);
            final MatViewState stateB = store.getViewState(viewB);
            Assert.assertNotNull(stateA);
            Assert.assertNotNull(stateB);
            Assert.assertFalse("precondition: view A converged and valid", stateA.isInvalid());
            Assert.assertFalse("precondition: view B converged and valid", stateB.isInvalid());
            Assert.assertTrue("precondition: view A refreshed", stateA.getLastRefreshBaseTxn() > -1);

            // Truncate the base then add a later bucket. Apply only the base WAL so the truncate sits in the
            // gap A's next incremental refresh scans.
            execute("truncate table base");
            execute("insert into base values ('a', 9.0, '2024-09-10T20:00')");
            drainWalQueue();

            store.enqueueIncrementalRefresh(viewA);
            drainWalAndMatViewQueues();
            drainWalAndMatViewQueues();

            Assert.assertFalse("view A must stay valid across the truncate", stateA.isInvalid());
            Assert.assertFalse("a chained mat-view must stay valid when its base mat-view refreshes over a truncate", stateB.isInvalid());
            assertQuery("mv_a")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tcnt
                            2024-09-10T12:00:00.000000Z\t2
                            2024-09-10T20:00:00.000000Z\t1
                            """);
            // B recomputes its day bucket from A's rows: 2 + 1.
            assertQuery("mv_b")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tcnt
                            2024-09-10T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testTruncateBarrierHoldsWatermarkForPeriodMatView() throws Exception {
        // A period mat-view also refreshes over a truncate: its refresh drops the intervals queued before the
        // truncate, keeps the view's rows, recomputes the newly completed period and advances the watermark.
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z");
            execute("create materialized view mv refresh immediate period (length 1d) as " +
                    "(select ts, count() cnt from base sample by 1h) partition by DAY");

            // First complete period: insert rows in the 2024-09-10 day and let "now" pass its end so the
            // period completes and the view refreshes over it.
            execute("insert into base values ('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-10T12:30')");
            currentMicros = parseFloorPartialTimestamp("2024-09-11T00:00:00.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            final TableToken baseToken = engine.verifyTableName("base");
            final TableToken viewToken = engine.verifyTableName("mv");
            final MatViewStateStoreImpl store = (MatViewStateStoreImpl) engine.getMatViewStateStore();
            final MatViewState state = store.getViewState(viewToken);
            Assert.assertNotNull(state);
            final long baseTxnBeforeTruncate = state.getLastRefreshBaseTxn();
            Assert.assertTrue("precondition: the period view refreshed at least once", baseTxnBeforeTruncate > -1);

            // A row before the truncate, the truncate and a later bucket in a NEW complete period. Apply only the
            // base WAL so the truncate sits in the gap the next incremental refresh scans, and advance "now" past
            // the new period's end so the period branch includes it.
            execute("insert into base values ('a', 3.0, '2024-09-10T12:45')");
            execute("truncate table base");
            execute("insert into base values ('a', 9.0, '2024-09-11T20:00')");
            currentMicros = parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z");
            drainWalQueue();

            final MatViewRefreshTask discard = new MatViewRefreshTask();
            while (store.tryDequeueRefreshTask(discard)) {
                // drop
            }

            store.enqueueIncrementalRefresh(viewToken);
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.run();
            }

            Assert.assertEquals(
                    "a refresh of a period view that scans a truncate advances the persisted base txn past it",
                    engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn(),
                    state.getLastRefreshBaseTxn()
            );
            Assert.assertFalse("the truncate must leave the period view valid", state.isInvalid());
            drainWalAndMatViewQueues();
            assertQuery("select view_status, invalidation_reason from materialized_views where view_name = 'mv'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_status\tinvalidation_reason\nvalid\t\n");
            assertQuery("mv")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tcnt
                            2024-09-10T12:00:00.000000Z\t2
                            2024-09-11T20:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testWalTxnRangeLoaderDetectsTruncate() throws Exception {
        // Direct unit coverage for the TRUNCATE cut of the WAL interval scan: a range with a TRUNCATE reports
        // hasTruncate()==true and keeps only the intervals of the transactions after the truncate; a data-only
        // range reports false and keeps every interval; and a second clean load resets the flag back to false
        // (no stale carry-over on a reused loader).
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("insert into base values ('a', 1.0, '2024-09-10T12:00')");
            drainWalQueue();
            final TableToken baseToken = engine.verifyTableName("base");
            final long txnAfterFirstInsert = engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn();

            execute("insert into base values ('a', 2.0, '2024-09-10T15:00')");
            execute("truncate table base");
            execute("insert into base values ('a', 9.0, '2024-09-10T20:00')");
            drainWalQueue();
            final long txnAfterTruncate = engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn();

            try (
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final LongList intervals = new LongList();

                // Data-only range (the very first insert): no truncate.
                loader.load(engine, path, baseToken, intervals, 0, txnAfterFirstInsert);
                Assert.assertFalse("a data-only range must not report a truncate", loader.hasTruncate());
                final long firstTs = parseFloorPartialTimestamp("2024-09-10T12:00:00.000000Z");
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(firstTs, intervals.getQuick(0));
                Assert.assertEquals(firstTs, intervals.getQuick(1));

                // Range that spans the 15:00 insert, the truncate and the 20:00 insert: the cut drops the 15:00
                // interval, written before the truncate.
                intervals.clear();
                loader.load(engine, path, baseToken, intervals, txnAfterFirstInsert, txnAfterTruncate);
                Assert.assertTrue("a range containing a TRUNCATE must report a truncate", loader.hasTruncate());
                final long lastTs = parseFloorPartialTimestamp("2024-09-10T20:00:00.000000Z");
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(lastTs, intervals.getQuick(0));
                Assert.assertEquals(lastTs, intervals.getQuick(1));
                Assert.assertEquals(lastTs, loader.getMinTimestamp());
                Assert.assertEquals(lastTs, loader.getMaxTimestamp());

                // A second clean (data-only) load must reset the flag, proving no stale carry-over.
                intervals.clear();
                loader.load(engine, path, baseToken, intervals, 0, txnAfterFirstInsert);
                Assert.assertFalse("a clean reload must reset the truncate flag to false", loader.hasTruncate());
            }
        });
    }

    @Test
    public void testWalTxnRangeLoaderFindsSql() throws Exception {
        // The scan by which a refresh looks for an unapplied DROP PARTITION in the view's WAL, over every range of a
        // history with each kind of transaction that a view can have. It finds the two statements that commit as SQL
        // transactions, DROP PARTITION in WAL 3 and SET TTL in WAL 1, and takes nothing else for one: not the state events
        // and the commits of the refreshes, the events of a downstream distribution, the replace range commits without
        // rows, ADD COLUMN, the TRUNCATE or ALTER ... AS. An event file that it cannot read fails the scan, unless a
        // statement in a WAL before it answers first. The sequencer's log is one file, and then in parts.
        final String firstEventFileOfWal2 = Files.SEPARATOR + WAL_NAME_BASE + 2 + Files.SEPARATOR + 0 + Files.SEPARATOR + EVENT_FILE_NAME;
        final AtomicBoolean isEventReadFailing = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isEventReadFailing.get() && Utf8s.endsWithAscii(name, firstEventFileOfWal2)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        // it would commit transactions of its own
        disableCompositePartitionRandomisation();
        assertMemoryLeak(ff, () -> {
            for (int seqPartTxnCount : new int[]{0, 5}) {
                setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, seqPartTxnCount);
                execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
                for (String row : new String[]{"('a', 1.0, '2024-01-01T00:10:00.000000Z')", "('b', 2.0, '2024-01-02T00:10:00.000000Z')"}) {
                    execute("INSERT INTO base VALUES " + row);
                    drainWalAndMatViewQueues();
                }

                final TableToken viewToken = engine.verifyTableName("price_1h");
                final LongList sqlTxns = new LongList();
                // The writers of WAL 1, which the refreshes used, and of WAL 2 are busy, so the statement takes WAL 3.
                try (WalWriter ignored = engine.getWalWriter(viewToken); WalWriter walWriter = engine.getWalWriter(viewToken)) {
                    walWriter.appendCustomEvent((byte) 64, mem -> mem.putLong(1));
                    execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-02'");
                    sqlTxns.add(engine.getTableSequencerAPI().lastTxn(viewToken));
                    walWriter.rollSegment();
                    walWriter.commitWithParams(
                            parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z"),
                            parseFloorPartialTimestamp("2024-01-04T00:00:00.000000Z"),
                            WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
                try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                    walWriter.truncateSoft();
                }
                execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT ts, sym, first(price) AS price FROM base SAMPLE BY 1h)");
                execute("ALTER MATERIALIZED VIEW price_1h SET TTL 3 WEEKS");
                sqlTxns.add(engine.getTableSequencerAPI().lastTxn(viewToken));
                try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                    walWriter.appendCustomEvent((byte) 127, mem -> mem.putLong(1));
                    walWriter.commitWithParams(
                            parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z"),
                            parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z"),
                            WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
                assertQuery("SELECT sequencerTxn, walId, segmentId FROM wal_transactions('price_1h')")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                sequencerTxn\twalId\tsegmentId
                                1\t1\t0
                                2\t1\t0
                                3\t1\t0
                                4\t1\t0
                                5\t2\t0
                                6\t3\t0
                                7\t2\t1
                                8\t-1\t-1
                                9\t1\t0
                                10\t1\t0
                                11\t1\t0
                                12\t1\t0
                                13\t1\t0
                                """);

                try (
                        WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                        Path path = new Path()
                ) {
                    assertSqlScansOfAllRanges(loader, path, viewToken, sqlTxns);

                    // The loader's other scan, right after: its intervals. The view has not applied its TRUNCATE yet, which
                    // keeps the partitions that are read-only by then, so the scan keeps the intervals before it too.
                    final LongList intervals = new LongList();
                    loader.load(engine, path, viewToken, intervals, 4, 7);
                    Assert.assertFalse(loader.hasTruncate());
                    final LongList expected = new LongList();
                    expected.add(parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z"), parseFloorPartialTimestamp("2024-01-04T00:00:00.000000Z") - 1);
                    TestUtils.assertEquals(expected, intervals);
                    intervals.clear();
                    loader.load(engine, path, viewToken, intervals, 4, 13);
                    Assert.assertFalse(loader.hasTruncate());
                    expected.add(parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z"), parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z") - 1);
                    TestUtils.assertEquals(expected, intervals);

                    isEventReadFailing.set(true);
                    for (long txnHi : new long[]{5, 6}) {
                        try {
                            loader.hasSql(engine, path, viewToken, 4, txnHi);
                            Assert.fail("the scan must fail at the unreadable event file, also in front of the DROP PARTITION");
                        } catch (CairoException e) {
                            assertContains(e.getFlyweightMessage(), "cannot read WAL event file for seqTxn=");
                            assertContains(e.getFlyweightMessage(), firstEventFileOfWal2);
                        }
                    }
                    Assert.assertTrue("SET TTL in WAL 1 comes before the unreadable event file", loader.hasSql(engine, path, viewToken, 4, 13));
                    isEventReadFailing.set(false);
                    assertSqlScansOfAllRanges(loader, path, viewToken, sqlTxns);
                }
                execute("DROP MATERIALIZED VIEW price_1h");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testWalTxnRangeLoaderFindsSqlFuzz() throws Exception {
        // Random transactions through one to four WAL writers that are open at once and roll their segments: commits,
        // replace range commits with and without rows, TRUNCATEs, events of a downstream distribution, and ALTERs and
        // UPDATEs, which commit as SQL transactions, through the writer of one of these WALs or in a WAL of their own. When
        // each transaction opens a part of the sequencer's log, also TRUNCATEs that the sequencer refuses, whose events
        // stay in the WAL. Oracle: the test's list of its statements, for every range of transactions. The budget:
        // questdb.fuzz.matview.sqlscan.rounds tables.
        final int rounds = Integer.getInteger("questdb.fuzz.matview.sqlscan.rounds", 40);
        final AtomicBoolean isSequencerFailing = new AtomicBoolean();
        final Rnd rnd = generateRandom(LOG);
        // it would commit transactions of its own
        disableCompositePartitionRandomisation();
        assertMemoryLeak(newSequencerPartFailingFacade(isSequencerFailing), () -> {
            int refusedCount = 0;
            int rangesWithSql = 0;
            int rangesWithoutSql = 0;
            for (int round = 0; round < rounds; round++) {
                final int seqPartTxnCount = new int[]{0, 1, 3, 100}[rnd.nextInt(4)];
                setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, seqPartTxnCount);
                execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken tableToken = engine.verifyTableName("t");
                final ObjList<WalWriter> walWriters = new ObjList<>();
                final LongList sqlTxns = new LongList();
                long lastTxn = 0;
                try {
                    for (int i = 0, n = 1 + rnd.nextInt(4); i < n; i++) {
                        walWriters.add(engine.getWalWriter(tableToken));
                    }
                    for (int i = 0, n = 1 + rnd.nextInt(40); i < n; i++) {
                        final WalWriter walWriter = walWriters.getQuick(rnd.nextInt(walWriters.size()));
                        if (rnd.nextInt(5) == 0) {
                            walWriter.rollSegment();
                        }
                        final long ts = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z") + rnd.nextInt(1_000) * Micros.HOUR_MICROS;
                        // The sequencer opens a part of its log for a transaction, and can fail to, only when each has a part of
                        // its own; the part of a table's first transaction can be open before it.
                        final boolean isRefusable = seqPartTxnCount == 1 && lastTxn > 0;
                        boolean isRefused = false;
                        switch (rnd.nextInt(isRefusable ? 7 : 6)) {
                            case 0 -> {
                                appendIntRow(walWriter, ts, i);
                                walWriter.commit();
                            }
                            case 1 -> {
                                appendIntRow(walWriter, ts, i);
                                walWriter.commitWithParams(ts, ts + Micros.HOUR_MICROS, WAL_DEDUP_MODE_REPLACE_RANGE);
                            }
                            case 2 ->
                                    walWriter.commitWithParams(ts, ts + Micros.HOUR_MICROS, WAL_DEDUP_MODE_REPLACE_RANGE);
                            case 3 -> walWriter.truncateSoft();
                            case 4 ->
                                    walWriter.appendCustomEvent((byte) (64 + rnd.nextInt(64)), mem -> mem.putLong(ts));
                            case 5 -> {
                                // A statement takes the pool's idle writer with the lowest WAL id: the one that goes back to the
                                // pool right before it, or, while all of them are busy, one with a WAL of its own.
                                final int idleIndex = rnd.nextBoolean() ? rnd.nextInt(walWriters.size()) : -1;
                                if (idleIndex > -1) {
                                    walWriters.getAndSetQuick(idleIndex, null).close();
                                }
                                execute(rnd.nextBoolean() ? "ALTER TABLE t SET TTL 3 WEEKS" : "UPDATE t SET v = 1");
                                sqlTxns.add(lastTxn + 1);
                                if (idleIndex > -1) {
                                    walWriters.setQuick(idleIndex, engine.getWalWriter(tableToken));
                                }
                            }
                            default -> {
                                truncateRefusedBySequencer(walWriter, isSequencerFailing);
                                isRefused = true;
                            }
                        }
                        if (isRefused) {
                            refusedCount++;
                        } else {
                            lastTxn++;
                        }
                        Assert.assertEquals(lastTxn, engine.getTableSequencerAPI().lastTxn(tableToken));
                    }
                } finally {
                    Misc.freeObjListAndClear(walWriters);
                }
                try (
                        WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                        Path path = new Path()
                ) {
                    final int withSql = assertSqlScansOfAllRanges(loader, path, tableToken, sqlTxns);
                    rangesWithSql += withSql;
                    rangesWithoutSql += (int) (lastTxn * (lastTxn + 1) / 2) - withSql;
                }
                execute("DROP TABLE t");
                drainWalQueue();
            }
            LOG.info().$("fuzz: SQL scans [rangesWithSql=").$(rangesWithSql)
                    .$(", rangesWithoutSql=").$(rangesWithoutSql)
                    .$(", refusedTruncates=").$(refusedCount)
                    .I$();
            Assert.assertTrue(rangesWithSql > 0);
            Assert.assertTrue(rangesWithoutSql > 0);
        });
    }

    @Test
    public void testWalTxnRangeLoaderFindsSqlPastUnsequencedEvent() throws Exception {
        // The sequencer refuses a TRUNCATE whose event the WAL holds already, as it can refuse a refresh's state event. The
        // writer stays usable, so the segment holds an event without a transaction before the event of the next statement,
        // and another one after it. The scan passes over both.
        final AtomicBoolean isSequencerFailing = new AtomicBoolean();
        // each transaction opens a part of the sequencer's log
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 1);
        // it would commit transactions of its own
        disableCompositePartitionRandomisation();
        assertMemoryLeak(newSequencerPartFailingFacade(isSequencerFailing), () -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("t");
            final long ts = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                appendIntRow(walWriter, ts, 1);
                walWriter.commit();
                truncateRefusedBySequencer(walWriter, isSequencerFailing);
            }
            // the statement takes the same writer from the pool
            execute("ALTER TABLE t SET TTL 3 WEEKS");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                truncateRefusedBySequencer(walWriter, isSequencerFailing);
                appendIntRow(walWriter, ts, 2);
                walWriter.commit();
            }
            assertQuery("SELECT sequencerTxn, walId, segmentId, segmentTxn FROM wal_transactions('t')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sequencerTxn\twalId\tsegmentId\tsegmentTxn
                            1\t1\t0\t0
                            2\t1\t0\t2
                            3\t1\t0\t4
                            """);
            try (
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final LongList sqlTxns = new LongList();
                sqlTxns.add(2);
                Assert.assertEquals(4, assertSqlScansOfAllRanges(loader, path, tableToken, sqlTxns));
            }
        });
    }

    @Test
    public void testWalTxnRangeLoaderLoadsRowIntervals() throws Exception {
        // The row scan gives the timestamps of the rows each data transaction writes: a plain commit's rows, a replace
        // range commit's rows instead of its replace range, nothing for a replace range commit without rows or a
        // TRUNCATE, which cuts nothing, and nothing for a column change. A transaction of a downstream type, whose rows
        // the scan cannot tell, fails the scan.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken baseToken = engine.verifyTableName("base");
            execute("INSERT INTO base VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                for (String ts : new String[]{"2024-09-11T01:00:00.000000Z", "2024-09-11T02:00:00.000000Z"}) {
                    final TableWriter.Row row = walWriter.newRow(parseFloorPartialTimestamp(ts));
                    row.putSym(0, "b");
                    row.putDouble(1, 2.0);
                    row.append();
                }
                walWriter.commitWithParams(
                        parseFloorPartialTimestamp("2024-09-11T00:00:00.000000Z"),
                        parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
                walWriter.commitWithParams(
                        parseFloorPartialTimestamp("2024-09-13T00:00:00.000000Z"),
                        parseFloorPartialTimestamp("2024-09-14T00:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            execute("TRUNCATE TABLE base");
            execute("INSERT INTO base VALUES ('c', 3.0, '2024-09-15T00:00:00.000000Z')");
            execute("ALTER TABLE base ADD COLUMN extra INT");
            final long lastTxn = engine.getTableSequencerAPI().lastTxn(baseToken);
            Assert.assertEquals(6, lastTxn);

            try (
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final LongList intervals = new LongList();
                Assert.assertTrue(loader.loadRowIntervals(engine, path, baseToken, intervals, 0, lastTxn));
                final LongList expected = new LongList();
                expected.add(parseFloorPartialTimestamp("2024-09-10T12:00:00.000000Z"), parseFloorPartialTimestamp("2024-09-10T12:00:00.000000Z"));
                expected.add(parseFloorPartialTimestamp("2024-09-11T01:00:00.000000Z"), parseFloorPartialTimestamp("2024-09-11T02:00:00.000000Z"));
                expected.add(parseFloorPartialTimestamp("2024-09-15T00:00:00.000000Z"), parseFloorPartialTimestamp("2024-09-15T00:00:00.000000Z"));
                TestUtils.assertEquals(expected, intervals);
                Assert.assertFalse(loader.hasTruncate());

                // the scan of the replace range commits alone
                intervals.clear();
                Assert.assertTrue(loader.loadRowIntervals(engine, path, baseToken, intervals, 1, 3));
                expected.clear();
                expected.add(parseFloorPartialTimestamp("2024-09-11T01:00:00.000000Z"), parseFloorPartialTimestamp("2024-09-11T02:00:00.000000Z"));
                TestUtils.assertEquals(expected, intervals);

                try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                    walWriter.appendCustomEvent((byte) 64, mem -> mem.putLong(1));
                }
                intervals.clear();
                Assert.assertFalse(loader.loadRowIntervals(engine, path, baseToken, intervals, 0, lastTxn + 1));

                // the scan that load() runs for a refresh gives the replace ranges, and cuts at the TRUNCATE
                intervals.clear();
                loader.load(engine, path, baseToken, intervals, 0, lastTxn);
                Assert.assertTrue(loader.hasTruncate());
                expected.clear();
                expected.add(parseFloorPartialTimestamp("2024-09-15T00:00:00.000000Z"), parseFloorPartialTimestamp("2024-09-15T00:00:00.000000Z"));
                TestUtils.assertEquals(expected, intervals);
                intervals.clear();
                loader.load(engine, path, baseToken, intervals, 1, 3);
                expected.clear();
                expected.add(parseFloorPartialTimestamp("2024-09-11T00:00:00.000000Z"), parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z") - 1);
                expected.add(parseFloorPartialTimestamp("2024-09-13T00:00:00.000000Z"), parseFloorPartialTimestamp("2024-09-14T00:00:00.000000Z") - 1);
                TestUtils.assertEquals(expected, intervals);
            }
        });
    }

    @Test
    public void testWalTxnRangeLoaderReleasesLargeScanBuffer() throws Exception {
        // The scan buffers three longs per data transaction. A scan over a long backlog must not keep that buffer
        // once it is done, while a scan of up to 1,024 transactions fits the retained buffer and grows nothing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken baseToken = engine.verifyTableName("base");
            final int txnCount = 2_000;
            final long ts = parseFloorPartialTimestamp("2024-09-10T12:00:00.000000Z");
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                for (int i = 0; i < txnCount; i++) {
                    final TableWriter.Row row = walWriter.newRow(ts);
                    row.putSym(0, "a");
                    row.putDouble(1, i);
                    row.append();
                    walWriter.commit();
                }
            }
            drainWalQueue();

            try (
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final LongList intervals = new LongList();
                loader.load(engine, path, baseToken, intervals, 0, 2);
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(ts, intervals.getQuick(0));
                Assert.assertEquals(ts, intervals.getQuick(1));
                Assert.assertEquals(WalTxnRangeLoader.TXN_INTERVALS_RETAINED_CAPACITY, loader.getTxnIntervalsCapacity());

                // 1,024 data transactions fill the retained buffer exactly, so the scan keeps it as it is
                intervals.clear();
                loader.load(engine, path, baseToken, intervals, 0, 1_024);
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(WalTxnRangeLoader.TXN_INTERVALS_RETAINED_CAPACITY, loader.getTxnIntervalsCapacity());

                intervals.clear();
                loader.load(engine, path, baseToken, intervals, 0, txnCount);
                // the rows share their timestamp, so their intervals merge into one
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(ts, intervals.getQuick(0));
                Assert.assertEquals(ts, intervals.getQuick(1));
                Assert.assertEquals(ts, loader.getMinTimestamp());
                Assert.assertEquals(ts, loader.getMaxTimestamp());
                Assert.assertEquals(WalTxnRangeLoader.TXN_INTERVALS_RETAINED_CAPACITY, loader.getTxnIntervalsCapacity());

                // the loader still works after it dropped its buffer
                intervals.clear();
                loader.load(engine, path, baseToken, intervals, txnCount - 1, txnCount);
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(ts, intervals.getQuick(0));
                Assert.assertEquals(ts, intervals.getQuick(1));
            }
        });
    }

    @Test
    public void testWalTxnRangeLoaderSkipsRebaseSeeds() throws Exception {
        // REBASE WAL seeds the table with two empty transactions. They hold no rows, so they add no refresh interval.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("insert into base values ('a', 1.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute("alter table base suspend wal");
            execute("alter table base rebase wal");
            execute("insert into base values ('a', 2.0, '2024-09-10T13:00')");
            drainWalQueue();
            final TableToken baseToken = engine.verifyTableName("base");
            try (
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final LongList intervals = new LongList();
                loader.load(engine, path, baseToken, intervals, 0, 3);
                final long ts = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(ts, intervals.getQuick(0));
                Assert.assertEquals(ts, intervals.getQuick(1));
                Assert.assertEquals(ts, loader.getMinTimestamp());
                Assert.assertEquals(ts, loader.getMaxTimestamp());
            }
        });
    }

    @Test
    public void testWalTxnRangeLoaderSqlScanKeepsNothingPerTransaction() throws Exception {
        // Every refresh that reaches a read-only partition of a view scans all of the view's unapplied transactions for an
        // SQL one, and a view whose WAL apply stalled has thousands. The scan reads their types and keeps nothing of them:
        // over 2,000 commits, the newest first in time, it allocates less than one heap byte per commit on top of what a
        // scan of one commit does.
        final int txnCount = 2_000;
        // the cursor over a sequencer's log in parts allocates for each part
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 0);
        // it would commit transactions of its own
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("t");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                final long ts = parseFloorPartialTimestamp("2024-01-02T00:00:00.000000Z");
                for (int i = 0; i < txnCount; i++) {
                    appendIntRow(walWriter, ts - i * Micros.SECOND_MICROS, i);
                    walWriter.commit();
                }
            }
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final com.sun.management.ThreadMXBean threadMXBean = scope.getBean();
                long allBytes = Long.MAX_VALUE;
                long oneBytes = Long.MAX_VALUE;
                for (int i = 0; i < 20; i++) {
                    final long start = threadMXBean.getCurrentThreadAllocatedBytes();
                    final boolean isFoundInAll = loader.hasSql(engine, path, tableToken, 0, txnCount);
                    final long middle = threadMXBean.getCurrentThreadAllocatedBytes();
                    final boolean isFoundInOne = loader.hasSql(engine, path, tableToken, txnCount - 1, txnCount);
                    oneBytes = Math.min(oneBytes, threadMXBean.getCurrentThreadAllocatedBytes() - middle);
                    allBytes = Math.min(allBytes, middle - start);
                    Assert.assertFalse(isFoundInAll);
                    Assert.assertFalse(isFoundInOne);
                }
                Assert.assertTrue(
                        "heap bytes of a scan of " + txnCount + " transactions: " + allBytes + ", and of one: " + oneBytes,
                        allBytes - oneBytes < txnCount
                );
            }
        });
    }

    @Test
    public void testTtl() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute("create materialized view price_1h as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY ttl 2 days");

            execute(
                    "insert into base_price values('gbpusd', 1.310, '2024-09-10T12:05')" +
                            ",('gbpusd', 1.311, '2024-09-11T13:03')" +
                            ",('gbpusd', 1.312, '2024-09-12T13:03')" +
                            ",('gbpusd', 1.313, '2024-09-13T13:03')" +
                            ",('gbpusd', 1.314, '2024-09-14T13:03')"
            );
            drainQueues();

            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.312\t2024-09-12T13:00:00.000000Z
                                    gbpusd\t1.313\t2024-09-13T13:00:00.000000Z
                                    gbpusd\t1.314\t2024-09-14T13:00:00.000000Z
                                    """));
        });
    }

    @Test
    public void testViewInvalidatedOnRefreshAfterBaseTableRename() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create table base_price2 (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2025-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-11T12:01')" +
                            ",('jpyusd', 103.21, '2024-09-11T12:02')"
            );
            currentMicros += 6 * Micros.SECOND_MICROS;

            drainMatViewTimerQueue(timerJob);
            drainQueues();

            execute("refresh materialized view price_1h incremental;");
            execute("drop table base_price;");
            execute("rename table base_price2 to base_price;");

            drainQueues();

            // the view must be marked as invalid as the result of refresh attempt: the table now under the base
            // table's name has another id than the one the view's refresh position belongs to
            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2025-01-01T01:01:01.000000Z\t2025-01-01T01:01:07.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tinvalid\tbase table changed\t2\t1
                            """);
        });
    }

    @Test
    public void testViewInvalidatedOnRefreshIntervalsUpdateAfterBaseTableRename() throws Exception {
        // The base table is renamed, dropped, swapped or has its WAL purged here, so the
        // transaction the composite randomiser commits against it cannot be subtracted back
        // out by a single per-table offset the way txnColumns() does.
        disableCompositePartitionRandomisation();
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "5s");
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create table base_price2 (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "create materialized view price_1h refresh manual as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            currentMicros = parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-11T12:01')" +
                            ",('jpyusd', 103.21, '2024-09-11T12:02')"
            );
            currentMicros += 6 * Micros.SECOND_MICROS;

            drainMatViewTimerQueue(timerJob);

            execute("drop table base_price;");
            execute("rename table base_price2 to base_price;");

            drainQueues();

            // the view must be marked as invalid since the base table was dropped: the refresh intervals update
            // finds another table under the base table's name than the one its cached intervals belong to
            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, invalidation_reason, " + txnColumns() + " " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\tinvalidation_reason\trefresh_base_table_txn\tbase_table_txn
                            price_1h\tmanual\tbase_price\t2099-01-01T01:01:01.000000Z\t2099-01-01T01:01:07.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tinvalid\tbase table changed\t2\t1
                            """);
        });
    }

    @Test
    public void testViewStatusReportsRefreshingWhileRefreshInFlight() throws Exception {
        assertMemoryLeak(() -> {
            final SOCountDownLatch started = new SOCountDownLatch(1);
            final SOCountDownLatch stopped = new SOCountDownLatch(1);
            final AtomicBoolean refreshed = new AtomicBoolean(true);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            // sleep() parks the refresh mid-flight: the in-memory refresh start timestamp is
            // set but the finish has not been persisted yet, which is exactly the window in
            // which view_status must read 'refreshing'
            String viewSql = "select sym, last(price) as price, ts from base_price where sleep(120000) sample by 1h";
            createMatView(viewSql);
            drainQueues();

            execute(
                    "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')"
            );
            drainWalQueue();

            // Retained so the teardown below can join it. An unretained thread parked in
            // sleep(120000) cannot be waited on deterministically, and a bare stopped.await()
            // would block forever if the cancel never lands.
            final Thread refreshThread = new Thread(
                    () -> {
                        started.countDown();
                        try {
                            try (MatViewRefreshJob job = new MatViewRefreshJob(0, engine, 0)) {
                                refreshed.set(job.run());
                            }
                        } finally {
                            Path.clearThreadLocals();
                            stopped.countDown();
                        }
                    }, "mat_view_refresh_thread"
            );
            refreshThread.start();

            started.await();

            // wait until the refresh query is registered (parked in sleep()); once it appears
            // in query_activity() the refresh is genuinely in flight. Bounded: if the query
            // never registers AND the worker never stops, this used to spin forever; failing
            // at the deadline reports the real problem instead of hanging the suite.
            long queryId = -1;
            final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                String activityQuery = "select query_id, query from query_activity() where query ='" + viewSql + "'";
                try (final RecordCursorFactory factory = CairoEngine.select(compiler, activityQuery, sqlExecutionContext)) {
                    while (stopped.getCount() != 0 && System.nanoTime() < deadlineNanos) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            if (cursor.hasNext()) {
                                queryId = cursor.getRecord().getLong(0);
                                break;
                            }
                        }
                    }
                } catch (SqlException e) {
                    Assert.fail(e.getMessage());
                }
            }
            // Observe the 'refreshing' status while the worker is parked, then unblock it
            // in a finally so a failed assertion cannot leave mat_view_refresh_thread parked
            // in sleep(120000) - that would stall assertMemoryLeak teardown for up to two
            // minutes and mask the real assertion failure with a secondary leak/close error.
            try {
                Assert.assertTrue(
                        "the refresh query never registered in query_activity() within 60s, so the"
                                + " refresh was never observed in flight [query=" + viewSql + ']',
                        queryId > 0
                );
                assertQuery("select view_name, view_status from materialized_views")
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("""
                                view_name\tview_status
                                price_1h\trefreshing
                                """);
            } finally {
                // Unblock the parked refresh so the worker thread can finish. Guarded on a
                // real id, and swallowing the throw: "cancel query -1" fails, and so does a
                // query that deregistered between the poll and here. Either throw would
                // replace whichever assertion sent us into this block with a misleading
                // secondary failure, and losing the cancel costs no coverage - the bounded
                // await and join below already handle a cancel that does not land.
                if (queryId > 0) {
                    try {
                        execute("cancel query " + queryId);
                    } catch (Throwable ignore) {
                        // the refresh is either already finishing or will time out of sleep()
                    }
                }
                // Bounded: an uncancelled refresh stays parked for the full sleep(120000),
                // and an untimed await would hand the suite a two-minute stall rather than a
                // verdict. 150s leaves room for the sleep to expire on its own.
                stopped.await(TimeUnit.SECONDS.toNanos(150));
                // Join on top of the latch: it fires in the worker's finally, so it can be
                // lit while the thread is still unwinding. Leaving the thread running into
                // assertMemoryLeak's teardown reports a leak instead of the real fault.
                refreshThread.join(TimeUnit.SECONDS.toMillis(30));
            }
            // Outside the finally, so a failure in the try above is what surfaces rather than
            // being replaced by this secondary check.
            Assert.assertFalse("mat view refresh thread must terminate", refreshThread.isAlive());
            Assert.assertFalse(refreshed.get());
        });
    }

    @Test
    public void testWeeklySampleTimestampOutOfRangeIssue6089() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE historical_prices (" +
                            "  symbol SYMBOL," +
                            "  market SYMBOL," +
                            "  timestamp #TIMESTAMP," +
                            "  price DOUBLE," +
                            "  volume LONG" +
                            ") timestamp(timestamp) PARTITION BY DAY WAL"
            );

            execute(
                    "CREATE MATERIALIZED VIEW 'historical_prices_1week' AS (" +
                            "  SELECT timestamp, symbol, market, " +
                            "  first(price) AS open, max(price) AS high, " +
                            "  min(price) AS low, last(price) AS close, " +
                            "  sum(volume) AS volume" +
                            "  FROM historical_prices" +
                            "  SAMPLE BY 1w" +
                            ") PARTITION BY MONTH TTL 5 YEARS"
            );

            execute(
                    "INSERT INTO historical_prices VALUES" +
                            "('HP', 'NYSE', '2025-08-31T15:49:00.309937Z', 28.50, 100)," +
                            "('HP', 'NYSE', '2025-08-31T15:49:00.309937Z', 28.55, 120)," +
                            "('HP', 'NYSE', '2025-08-31T15:49:00.309937Z', 28.52, 80)"
            );

            drainQueues();

            assertQuery("select * from historical_prices")
                    .timestamp("timestamp")
                    .expectSize()
                    .noLeakCheck()
                    .returns(timestampType == TestTimestampType.MICRO
                            ? """
                            symbol\tmarket\ttimestamp\tprice\tvolume
                            HP\tNYSE\t2025-08-31T15:49:00.309937Z\t28.5\t100
                            HP\tNYSE\t2025-08-31T15:49:00.309937Z\t28.55\t120
                            HP\tNYSE\t2025-08-31T15:49:00.309937Z\t28.52\t80
                            """
                            : """
                            symbol\tmarket\ttimestamp\tprice\tvolume
                            HP\tNYSE\t2025-08-31T15:49:00.309937000Z\t28.5\t100
                            HP\tNYSE\t2025-08-31T15:49:00.309937000Z\t28.55\t120
                            HP\tNYSE\t2025-08-31T15:49:00.309937000Z\t28.52\t80
                            """);

            final String expected = timestampType == TestTimestampType.MICRO
                    ? """
                    timestamp\tsymbol\tmarket\topen\thigh\tlow\tclose\tvolume
                    2025-08-25T00:00:00.000000Z\tHP\tNYSE\t28.5\t28.55\t28.5\t28.52\t300
                    """
                    : """
                    timestamp\tsymbol\tmarket\topen\thigh\tlow\tclose\tvolume
                    2025-08-25T00:00:00.000000000Z\tHP\tNYSE\t28.5\t28.55\t28.5\t28.52\t300
                    """;
            assertQuery("SELECT timestamp, symbol, market, " +
                    "first(price) AS open, max(price) AS high, min(price) AS low, last(price) AS close, sum(volume) AS volume " +
                    "FROM historical_prices " +
                    "SAMPLE BY 1w")
                    .timestamp("timestamp")
                    .supportsRandomAccess(timestampType == TestTimestampType.NANO)
                    .expectSize(timestampType == TestTimestampType.NANO)
                    .noLeakCheck()
                    .returns(expected);

            // Assert that materialized view status is valid
            assertQuery("select view_name, view_status from materialized_views where view_name = 'historical_prices_1week'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            historical_prices_1week\tvalid
                            """);

            // Assert that view returns aggregated data
            assertQuery("historical_prices_1week")
                    .timestamp("timestamp")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    // Appends a row to the WAL of a table with the columns v INT, ts TIMESTAMP.
    private static void appendIntRow(WalWriter walWriter, long ts, int v) {
        final TableWriter.Row row = walWriter.newRow(ts);
        row.putInt(0, v);
        row.append();
    }

    private static void assertCannotModifyMatView(String updateSql) {
        try {
            execute(updateSql);
            Assert.fail("Expected exception missing");
        } catch (SqlException e) {
            Assert.assertTrue(e.getMessage().contains("cannot modify materialized view"));
        }
    }

    private static void assertMemoryLeak(LogCapture capture, TestUtils.LeakProneCode code) throws Exception {
        try {
            assertMemoryLeak(code);
        } finally {
            capture.stop();
        }
    }

    private static void assertNoPersistedMatViewState(TableToken viewToken) {
        try (
                Path path = new Path();
                BlockFileReader blockFileReader = new BlockFileReader(configuration);
                WalEventReader walEventReader = new WalEventReader(configuration);
                MemoryCMR txnMem = Vm.getCMRInstance(configuration.getBypassWalFdCache())
        ) {
            path.of(configuration.getDbRoot()).concat(viewToken);
            Assert.assertFalse(
                    "view " + viewToken.getTableName() + " must have no persisted state, otherwise the hydrate " +
                            "takes the persisted-state branch and this test cannot fail",
                    WalUtils.readMatViewState(
                            path,
                            viewToken,
                            configuration,
                            txnMem,
                            walEventReader,
                            blockFileReader,
                            new MatViewStateReader()
                    )
            );
        }
    }

    // Asserts that the scan for an SQL transaction finds one in exactly those ranges (txnLo, txnHi] of the table's
    // transactions that hold one of sqlTxns; a range without a transaction holds none. Returns how many ranges hold one.
    private static int assertSqlScansOfAllRanges(WalTxnRangeLoader loader, Path path, TableToken tableToken, LongList sqlTxns) {
        final long lastTxn = engine.getTableSequencerAPI().lastTxn(tableToken);
        int rangesWithSql = 0;
        for (long txnLo = 0; txnLo < lastTxn; txnLo++) {
            for (long txnHi = txnLo; txnHi <= lastTxn; txnHi++) {
                boolean isSqlExpected = false;
                for (int i = 0, n = sqlTxns.size(); i < n; i++) {
                    isSqlExpected |= txnLo < sqlTxns.getQuick(i) && sqlTxns.getQuick(i) <= txnHi;
                }
                Assert.assertEquals("(" + txnLo + ", " + txnHi + ']', isSqlExpected, loader.hasSql(engine, path, tableToken, txnLo, txnHi));
                rangesWithSql += isSqlExpected ? 1 : 0;
            }
        }
        return rangesWithSql;
    }

    private static void assertViewMatchesSqlOverBaseTable(String viewSql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            TestUtils.assertEquals(
                    compiler,
                    sqlExecutionContext,
                    viewSql + " order by ts, sym",
                    "price_1h order by ts, sym"
            );
        }
    }

    /**
     * Projects the two transaction columns of {@code materialized_views()} relative to a baseline,
     * so a test asserts on the transactions IT caused rather than on absolute numbers. The
     * composite partition randomiser's round-trip is content-neutral in rows but commits its own
     * transaction against the base table (see {@link CompositePartitionRandomiser}), which shifts
     * both columns; subtracting that count puts them back where a plain run would leave them.
     * Returns the columns untouched when nothing was injected, which is every run with the
     * randomiser off. A never-refreshed view carries a non-positive refresh_base_table_txn
     * sentinel, so that value is passed through rather than shifted.
     */
    private static String txnColumns() {
        return txnColumns(BASE_TABLE_NAME);
    }

    private static String txnColumns(String baseTableName) {
        final int injected = CompositePartitionRandomiser.injectedTxnCount(engine, baseTableName);
        if (injected == 0) {
            return "refresh_base_table_txn, base_table_txn";
        }
        return "CASE WHEN refresh_base_table_txn > 0 THEN refresh_base_table_txn - " + injected
                + " ELSE refresh_base_table_txn END refresh_base_table_txn, "
                + "CASE WHEN base_table_txn > 0 THEN base_table_txn - " + injected
                + " ELSE base_table_txn END base_table_txn";
    }

    private static String refreshTxnColumn() {
        final int injected = CompositePartitionRandomiser.injectedTxnCount(engine, BASE_TABLE_NAME);
        if (injected == 0) {
            return "refresh_base_table_txn";
        }
        return "CASE WHEN refresh_base_table_txn > 0 THEN refresh_base_table_txn - " + injected
                + " ELSE refresh_base_table_txn END refresh_base_table_txn";
    }

    private static void createMatView(String viewSql) throws SqlException {
        execute("create materialized view price_1h as (" + viewSql + ") partition by DAY");
    }

    private static void createMatView(String viewName, String viewSql) throws SqlException {
        execute("create materialized view " + viewName + " as (" + viewSql + ") partition by DAY");
    }

    private static void createNthTimerMatView(TimestampDriver driver, long start, int n) throws SqlException {
        sink.clear();
        driver.append(sink, start + driver.fromSeconds(n));
        execute(
                "create materialized view price_1h_" + n + " refresh every 1m deferred start '" + sink + "' as (" +
                        "select sym, last(price) as price, ts from base_price sample by 1h" +
                        ") partition by day;"
        );
    }

    private static void dropNthTimerMatView(int n) throws SqlException {
        execute("drop materialized view if exists price_1h_" + n + ";");
    }

    /**
     * Stands in for a task queue growth allocation failure: throws once, then lets every later
     * append through.
     */
    // Replaces the view's definition with one that holds the given SQL, as a definition that an older release
    // stored would, without the validation of CREATE or ALTER ... AS.
    private static void installStoredViewSql(String viewName, String sql, int baseTableTimestampType) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        final MatViewDefinition current = engine.getDependentViewGraph().getViewDefinition(viewToken);
        Assert.assertNotNull(current);
        final MatViewDefinition stored = current.updateSql(current.getBaseTableName(), sql, baseTableTimestampType, current.getSqlDefinitionSeqTxn());
        engine.getDependentViewGraph().updateViewDefinition(viewToken, stored);
        engine.getMatViewStateStore().updateViewDefinition(viewToken, stored);
    }

    // Fails, once armed, the opening of a part of a sequencer's log for writing.
    private static TestFilesFacadeImpl newSequencerPartFailingFacade(AtomicBoolean isFailureArmed) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isFailureArmed.get() && Utf8s.containsAscii(name, TXNLOG_PARTS_DIR)) {
                    isFailureArmed.set(false);
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
    }

    private static Runnable oneShotOom(String message) {
        final AtomicBoolean hasFired = new AtomicBoolean();
        return () -> {
            if (hasFired.compareAndSet(false, true)) {
                throw new OutOfMemoryError(message);
            }
        };
    }

    // The WAL purge keeps the WAL above the older of the two save points, which recovery falls back to; one more
    // save point at the applied cut moves the older one past the WAL the test expects purged.
    private static void takeSavePointIfAdaptive(TableToken tableToken) {
        if (engine.getConfiguration().getCommitMode() == CommitMode.ADAPTIVE) {
            try (TableWriter writer = getWriter(tableToken)) {
                writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
            }
        }
    }

    // Writes a TRUNCATE that the sequencer refuses, as it cannot open the part of its log for the transaction, see
    // newSequencerPartFailingFacade(). The event stays in the WAL, and the writer stays usable.
    private static void truncateRefusedBySequencer(WalWriter walWriter, AtomicBoolean isSequencerFailing) {
        isSequencerFailing.set(true);
        try {
            walWriter.truncateSoft();
            Assert.fail("the sequencer must refuse the TRUNCATE");
        } catch (CairoException e) {
            assertContains(e.getFlyweightMessage(), "could not open");
        }
        Assert.assertFalse(isSequencerFailing.get());
    }

    private void assertAllNullCaseMatView(String viewSql, String expected) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views WHERE view_name = 'price_1h'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        view_status\tinvalidation_reason
                        valid\t
                        """);
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, viewSql, "price_1h", LOG);
        assertQuery("price_1h")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(expected);
    }

    private void assertFullRefreshAfterBaseColumnTypeChange(String type, String newAt, boolean isRehydrated) throws Exception {
        assertMemoryLeak(() -> {
            createTimestampMatViewForTypeChange();
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            final var copier = state.getRecordToRowCopier();
            Assert.assertNotNull(copier);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainQueues();
            Assert.assertSame(copier, state.getRecordToRowCopier());
            assertTimestampMatViewAfterTypeChange();

            execute("ALTER TABLE base_price ALTER COLUMN at TYPE " + type);
            drainQueues();
            // A base column type change invalidates no view when it applies; the next refresh that recomputes
            // rows casts the changed column to the view column.
            assertQuery("SELECT view_status FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("view_status\nvalid\n");
            if (isRehydrated) {
                rehydrateTimestampMatViewForTypeChange();
            }
            for (int i = 0; i < 2; i++) {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainQueues();
                assertTimestampMatViewAfterTypeChange();
            }
            if (!isRehydrated) {
                Assert.assertNotSame(copier, state.getRecordToRowCopier());
            }
            // The rebuilt copier also handles ordinary incremental refreshes and NULLs.
            final MatViewState refreshedState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            final var refreshedCopier = refreshedState.getRecordToRowCopier();
            execute("INSERT INTO base_price VALUES ('gbpusd', " + newAt + ", '2024-09-10T12:30')");
            drainQueues();
            Assert.assertSame(refreshedCopier, refreshedState.getRecordToRowCopier());
            assertQuery("SELECT view_status FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("view_status\nvalid\n");
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns("""
                    sym\tat\tts
                    gbpusd\t2024-09-10T12:25:06.654321Z\t2024-09-10T12:00:00.000000Z
                    null\t\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    private void assertFullRefreshAfterIncompatibleBaseColumnTypeChange(boolean isRehydrated) throws Exception {
        assertMemoryLeak(() -> {
            createTimestampMatViewForTypeChange();
            execute("ALTER TABLE base_price ALTER COLUMN at TYPE BOOLEAN");
            drainQueues();
            if (isRehydrated) {
                rehydrateTimestampMatViewForTypeChange();
            }
            for (int i = 0; i < 2; i++) {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainQueues();
                assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                        .noRandomAccess().noLeakCheck().returns("""
                                view_status\tinvalidation_reason
                                invalid\t[-1]: inconvertible types: BOOLEAN -> TIMESTAMP [from=at, to=at]
                                """);
            }
            // Reload the on-disk failure state, then recover using the original result type.
            rehydrateTimestampMatViewForTypeChange();
            assertQuery("SELECT view_status FROM materialized_views")
                    .noRandomAccess().noLeakCheck().returns("view_status\ninvalid\n");
            execute("ALTER TABLE base_price ALTER COLUMN at TYPE TIMESTAMP");
            drainQueues();
            execute("UPDATE base_price SET at = '2024-09-10T12:01:02.123456Z'::TIMESTAMP WHERE sym = 'gbpusd'");
            execute("UPDATE base_price SET at = NULL WHERE sym = 'null'");
            drainQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainQueues();
            assertTimestampMatViewAfterTypeChange();
        });
    }

    // The view column keeps the original atType after the base column changes to DOUBLE, so at is both the
    // inserted literal and the expected rendering of the refreshed view column.
    private void assertFullRefreshAfterTemporalBaseColumnTypeChangeToDouble(String atType, String at) throws Exception {
        execute("CREATE TABLE base_price (sym VARCHAR, at " + atType + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        createMatView("SELECT sym, last(at) AS at, ts FROM base_price SAMPLE BY 1h");
        execute("""
                INSERT INTO base_price VALUES
                ('gbpusd', '%s', '2024-09-10T12:01'),
                ('null', NULL, '2024-09-10T12:02')
                """.formatted(at));
        drainQueues();
        execute("ALTER TABLE base_price ALTER COLUMN at TYPE DOUBLE");
        drainQueues();
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainQueues();
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views")
                .noRandomAccess().noLeakCheck().returns("""
                        view_status\tinvalidation_reason
                        valid\t
                        """);
        assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns("""
                sym\tat\tts
                gbpusd\t%s\t2024-09-10T12:00:00.000000Z
                null\t\t2024-09-10T12:00:00.000000Z
                """.formatted(at));
    }

    /**
     * Asserts that a materialized view produces the same result as the standalone
     * SAMPLE BY query after incremental data insertion. Checks both row-level equality
     * and total count preservation (no rows lost during refresh).
     */
    private void assertMatViewMatchesSampleBy(String viewQuery, String startTsLiteral, long stepMicros, int N, int K) throws Exception {
        final String viewName = "x_view";
        final long startTs = timestampType.getDriver().parseFloorLiteral(startTsLiteral);
        final long step = timestampType.getDriver().fromMicros(stepMicros);
        updateViewIncrementally(viewQuery, startTs, step, N, K);

        // Capture standalone query result as expected
        sink.clear();
        printSql(viewQuery, sink);
        final String expected = sink.toString();

        // Assert total count preserved (no rows lost during incremental refresh)
        final String totalExpected = "total\n" + N + "\n";
        assertQuery("SELECT sum(c)::LONG total FROM " + viewName)
                .noRandomAccess()
                .expectSize()
                .noLeakCheck()
                .returns(totalExpected);

        // Assert mat view matches standalone query row-by-row
        assertQuery(viewName)
                .timestamp("k")
                .expectSize()
                .noLeakCheck()
                .returns(expected);
    }

    private void assertFloorExclusiveHigh(boolean isNanos) throws Exception {
        // Recovery needs one query over the widened envelope, not randomized one-day batches.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        createFloorBase(isNanos);
        final String fraction = isNanos ? "999999999" : "999999";
        execute("INSERT INTO t VALUES (49, '2024-03-01T23:59:59." + fraction + "Z')");
        drainWalAndMatViewQueues();
        final String query = "SELECT dateadd('" + (isNanos ? 'n' : 'u') + "', 1, last) bucket, c FROM (SELECT timestamp_floor('1d', ts) k, max(ts) last, count() c FROM t)";
        final String initial = "bucket\tc\n2024-03-02T00:00:00" + (isNanos ? ".000000000Z" : ".000000Z") + "\t49\n";
        assertQuery(query + " ORDER BY bucket").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(initial);
        // CREATE refuses a designated timestamp that shifts the base's bucket, but older releases stored such views,
        // and refresh runs the stored SQL. The view starts from the unshifted SQL and takes the shifted one as its
        // stored definition.
        final String createShifted = "CREATE MATERIALIZED VIEW mv WITH BASE t AS (" + query + ") TIMESTAMP(bucket) PARTITION BY DAY";
        assertExceptionNoLeakCheck(createShifted, createShifted.indexOf("bucket) PARTITION"), CreateMatViewOperationImpl.AGGREGATING_TIMESTAMP_ERROR);
        execute("CREATE MATERIALIZED VIEW mv WITH BASE t AS (SELECT timestamp_floor('1d', ts) bucket, count() c FROM t) PARTITION BY DAY");
        drainWalAndMatViewQueues();
        assertFloorViewState("valid");
        installStoredViewSql("mv", query, isNanos ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO);
        execute("REFRESH MATERIALIZED VIEW mv FULL");
        drainWalAndMatViewQueues();
        assertFloorViewState("invalid");
        assertFloorRangeError();
        assertQuery("SELECT count() FROM mv").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
        drainWalAndMatViewQueues();
        assertFloorViewState("invalid");
        execute("ALTER MATERIALIZED VIEW mv RESUME WAL");
        execute("REFRESH MATERIALIZED VIEW mv FULL");
        drainWalAndMatViewQueues();
        assertFloorViewState("invalid");
        assertFloorRangeError();
        assertQuery("SELECT count() FROM mv").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");

        // Real source data widens the FULL envelope so that every output bucket fits.
        execute("INSERT INTO t VALUES (99, '2024-03-03T12:00:00Z')");
        drainWalAndMatViewQueues();
        assertFloorViewState("invalid");
        execute("REFRESH MATERIALIZED VIEW mv FULL");
        drainWalAndMatViewQueues();
        assertFloorViewState("valid");
        final String recovered = initial + "2024-03-03T12:00:00" + (isNanos ? ".000000001Z" : ".000001Z") + "\t1\n";
        assertQuery("SELECT * FROM mv ORDER BY bucket").noLeakCheck().timestamp("bucket").expectSize().returns(recovered);

        // RANGE rounds the high to March 2, so the bucket of March 1 falls past the replaced range. A user's RANGE
        // that fails leaves the view valid with the recovered rows and records the error.
        execute("REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-03-01' TO '2024-03-01T23:59:59." + fraction + "Z'");
        drainWalAndMatViewQueues();
        final String zero = isNanos ? "000000000Z" : "000000Z";
        assertQuery("SELECT view_status, last_refresh_error FROM materialized_views() WHERE view_name = 'mv'")
                .noLeakCheck()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("view_status\tlast_refresh_error\nvalid\t[-1]: timestamp out of replace range [expected=2024-03-01T00:00:00." + zero
                        + ", 2024-03-02T00:00:00." + zero + ", actual=2024-03-02T00:00:00." + zero + "]\n");
        assertQuery("SELECT * FROM mv ORDER BY bucket").noLeakCheck().timestamp("bucket").expectSize().returns(recovered);
    }

    private void assertFloorRangeError() throws Exception {
        assertQuery("SELECT invalidation_reason LIKE '[-1]: timestamp out of replace range%' has_range_error FROM materialized_views() WHERE view_name = 'mv'")
                .noLeakCheck().inferRandomAccess().sizeMayVary().returns("has_range_error\ntrue\n");
    }

    private void assertFloorUnshiftedControl(boolean isNanos) throws Exception {
        createFloorBase(isNanos);
        final String suffix = isNanos ? ".000000000Z" : ".000000Z";
        execute("CREATE MATERIALIZED VIEW mv WITH BASE t AS (SELECT timestamp_floor('1d', ts) bucket, count() c FROM t) PARTITION BY DAY");
        drainWalAndMatViewQueues();
        assertFloorViewState("valid");
        assertQuery("SELECT * FROM mv ORDER BY bucket").noLeakCheck().timestamp("bucket").expectSize()
                .returns("bucket\tc\n2024-03-01T00:00:00" + suffix + "\t48\n");
        execute("INSERT INTO t VALUES (99, '2024-03-01T12:00:00Z'), (100, '2024-03-02T12:00:00Z')");
        drainWalAndMatViewQueues();
        final String expected = "bucket\tc\n2024-03-01T00:00:00" + suffix + "\t49\n2024-03-02T00:00:00" + suffix + "\t1\n";
        assertFloorViewState("valid");
        assertQuery("SELECT * FROM mv ORDER BY bucket").noLeakCheck().timestamp("bucket").expectSize().returns(expected);
        execute("REFRESH MATERIALIZED VIEW mv FULL");
        drainWalAndMatViewQueues();
        assertFloorViewState("valid");
        assertQuery("SELECT * FROM mv ORDER BY bucket").noLeakCheck().timestamp("bucket").expectSize().returns(expected);
    }

    private void assertFloorViewState(String status) throws Exception {
        assertQuery("SELECT suspended, writerTxn = sequencerTxn caught_up FROM wal_tables() WHERE name = 'mv'")
                .noLeakCheck().inferRandomAccess().sizeMayVary().returns("suspended\tcaught_up\nfalse\ttrue\n");
        assertQuery("SELECT view_status FROM materialized_views() WHERE view_name = 'mv'")
                .noLeakCheck().inferRandomAccess().sizeMayVary().returns("view_status\n" + status + "\n");
    }

    private void assertGroupByTimestampFloorViews(int viewCount, String expected) throws Exception {
        assertQuery("SELECT view_name, invalidation_reason FROM materialized_views() WHERE view_status <> 'valid'")
                .noRandomAccess()
                .noLeakCheck()
                .returns("view_name\tinvalidation_reason\n");
        for (int i = 0; i < viewCount; i++) {
            assertQuery("SELECT bucket, sym, c FROM mv" + i + " ORDER BY bucket, sym")
                    .timestamp("bucket")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        }
    }

    private void assertHavingView(String viewName, String expected) throws Exception {
        assertQuery("SELECT ts, sym, c, m FROM " + viewName + " ORDER BY ts, sym")
                .timestamp("ts")
                .expectSize()
                .noLeakCheck()
                .returns(replaceExpectedTimestamp(expected));
    }

    private void assertHavingViews(String expected, String expectedTotals) throws Exception {
        assertHavingView("mv0", expected);
        assertHavingView("mv1", expected);
        assertHavingView("mv4", expected);
        assertQuery("SELECT ts, total FROM mv2")
                .timestamp("ts")
                .expectSize()
                .noLeakCheck()
                .returns(replaceExpectedTimestamp(expectedTotals));
    }

    private void assertMaxClustersCapCommits(String basePartitionBy, String viewName, long expectedCommits) throws Exception {
        final String baseName = viewName + "_base";
        executeWithRewriteTimestamp(
                "create table " + baseName + " (price double, ts #TIMESTAMP) timestamp(ts) partition by " + basePartitionBy + " WAL"
        );
        execute(
                "create materialized view " + viewName + " refresh manual as " +
                        "select ts, last(price) as price from " + baseName + " sample by 1h;"
        );
        // Initial seed + refresh to clear cache.
        execute("insert into " + baseName + "(price, ts) values (1.0, '2024-01-01T00:01')");
        currentMicros = Math.max(currentMicros, parseFloorPartialTimestamp("2099-01-01T01:01:01.000000Z")) + Micros.MINUTE_MICROS;
        final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
        execute("refresh materialized view " + viewName + " incremental;");
        drainMatViewTimerQueue(timerJob);
        drainQueues();

        // 5 disjoint inserts widely apart -- each becomes its own cached
        // interval at refresh-intervals-update time.
        execute("insert into " + baseName + "(price, ts) values (2.0, '2024-02-01T00:01')");
        execute("insert into " + baseName + "(price, ts) values (3.0, '2024-03-01T00:01')");
        execute("insert into " + baseName + "(price, ts) values (4.0, '2024-04-01T00:01')");
        execute("insert into " + baseName + "(price, ts) values (5.0, '2024-05-01T00:01')");
        execute("insert into " + baseName + "(price, ts) values (6.0, '2024-06-01T00:01')");

        currentMicros += 6 * Micros.SECOND_MICROS;
        drainMatViewTimerQueue(timerJob);
        drainQueues();

        // Pre-refresh: 5 cached interval pairs (10 longs). Clustering
        // happens inside findRefreshIntervals during the refresh itself,
        // so this snapshot is taken before the cap kicks in.
        final TableToken viewToken = engine.getTableTokenIfExists(viewName);
        final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
        Assert.assertNotNull(viewState);
        Assert.assertEquals(10, viewState.getRefreshIntervals().size());

        final long txnBefore = engine.getTableSequencerAPI()
                .getTxnTracker(viewToken).getWriterTxn();
        execute("refresh materialized view " + viewName + " incremental;");
        drainMatViewTimerQueue(timerJob);
        drainQueues();
        final long txnAfter = engine.getTableSequencerAPI()
                .getTxnTracker(viewToken).getWriterTxn();

        Assert.assertEquals(
                "max-clusters cap of 2 over a base partitioned by " + basePartitionBy,
                expectedCommits,
                txnAfter - txnBefore
        );
        Assert.assertEquals(0, viewState.getRefreshIntervals().size());
        Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
        // The view holds every row the base holds, whichever way the refresh committed them.
        assertQuery(viewName)
                .timestamp("ts")
                .expectSize()
                .noLeakCheck()
                .returns(replaceExpectedTimestamp("""
                        ts\tprice
                        2024-01-01T00:00:00.000000Z\t1.0
                        2024-02-01T00:00:00.000000Z\t2.0
                        2024-03-01T00:00:00.000000Z\t3.0
                        2024-04-01T00:00:00.000000Z\t4.0
                        2024-05-01T00:00:00.000000Z\t5.0
                        2024-06-01T00:00:00.000000Z\t6.0
                        """));
    }

    /**
     * Refreshes a view over a nested SAMPLE BY after a row lands in an existing day at 00:30 and then at 10:30, over a
     * micros and a nanos base table, and asserts after each refresh that the view holds what {@code query} returns.
     */
    private void assertNestedSampleByRefresh(String query, String earlyRowExpected, String lateRowExpected) throws Exception {
        assertNestedSampleByRefresh(
                query,
                "(1, '2024-03-01T00:10:00Z'), (2, '2024-03-01T05:00:00Z'), (4, '2024-03-01T12:00:00Z'), (8, '2024-03-02T01:00:00Z')",
                "(16, '2024-03-01T00:30:00Z')",
                earlyRowExpected,
                "(32, '2024-03-01T10:30:00Z')",
                lateRowExpected
        );
    }

    /**
     * Refreshes a view over a nested SAMPLE BY after the {@code earlyRow} and then the {@code lateRow} land in the
     * buckets of {@code rows}, over a micros and a nanos base table, and asserts after each refresh that the view holds
     * what {@code query} returns.
     */
    private void assertNestedSampleByRefresh(
            String query,
            String rows,
            String earlyRow,
            String earlyRowExpected,
            String lateRow,
            String lateRowExpected
    ) throws Exception {
        for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
            execute("CREATE TABLE t (x INT, ts " + type + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES " + rows);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (" + query + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("INSERT INTO t VALUES " + earlyRow);
            drainWalAndMatViewQueues();
            assertNestedSampleByView(query, type, earlyRowExpected);
            execute("INSERT INTO t VALUES " + lateRow);
            drainWalAndMatViewQueues();
            assertNestedSampleByView(query, type, lateRowExpected);
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE t");
        }
    }

    private void assertNestedSampleByView(String query, String type, String expected) throws Exception {
        final String typed = "TIMESTAMP".equals(type) ? expected : expected.replace(".000000Z", ".000000000Z");
        assertQuery("SELECT * FROM (" + query + ") ORDER BY 1, 2").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(typed);
        assertQuery("SELECT * FROM mv ORDER BY 1, 2").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(typed);
        assertFloorViewState("valid");
    }

    private void assertNonDeterministicFunctionPrunedRows(String viewName) throws Exception {
        assertQuery(viewName)
                .timestamp("ts")
                .expectSize()
                .noLeakCheck()
                .returns(replaceExpectedTimestamp("""
                        ts\tm
                        2024-01-01T00:00:00.000000Z\t5
                        2024-01-02T00:00:00.000000Z\t3
                        """));
    }

    private void assertNonDeterministicTableFunctionArgument(String select, String offender, String offenderName) throws Exception {
        final String prefix = "CREATE MATERIALIZED VIEW mv AS (";
        assertQuery(prefix + select + ") PARTITION BY DAY")
                .noLeakCheck()
                .fails(prefix.length() + select.lastIndexOf(offender), "non-deterministic function cannot be used in materialized view: " + offenderName);
    }

    private void assertPassthroughMatchesBase() throws Exception {
        sink.clear();
        printSql("select * from base_price order by ts, sym, price", sink);
        final String expected = sink.toString();
        assertQuery("price_copy order by ts, sym, price").timestamp("ts").expectSize().noLeakCheck().returns(expected);
    }

    private void assertPassthroughRefreshedRows(long afterViewTxn, long expectedRows) throws Exception {
        assertQuery("select sum(rowCount) rows from wal_transactions('price_copy') where sequencerTxn > " + afterViewTxn)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("rows\n" + expectedRows + "\n");
    }

    // Checks the view's rows against the expected buckets and against the view query run
    // directly on the base table, which takes no refresh range.
    private void assertPrice1hRows(String expected) throws Exception {
        assertQuery("price_1h order by sym, ts")
                .expectSize()
                .noLeakCheck()
                .returns(replaceExpectedTimestamp(expected));
        assertViewMatchesSqlOverBaseTable(PRICE_1H_SQL);
    }

    private void assertPrice1hValid() throws Exception {
        assertQuery("select view_name, view_status, invalidation_reason from materialized_views()")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        view_name\tview_status\tinvalidation_reason
                        price_1h\tvalid\t
                        """);
    }

    private void assertRefreshAcrossSplitParentAppend(String baseTableDdl, boolean isMergeAppend) throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(isMergeAppend));
        assertMemoryLeak(() -> {
            execute(baseTableDdl);
            execute(
                    """
                            CREATE MATERIALIZED VIEW base_1h AS
                            SELECT count() c, sum(CASE WHEN s LIKE 'value%' THEN 1 ELSE 0 END) matched, ts
                            FROM base SAMPLE BY 1h
                            """
            );
            execute("INSERT INTO base SELECT 'value-' || x, timestamp_sequence('2020-02-03', 60_000_000L) FROM long_sequence(100)");
            drainQueues();

            final AtomicBoolean hasMutatedBase = new AtomicBoolean();
            final AtomicReference<Throwable> hookFailure = new AtomicReference<>();
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1)) {
                job.setOnBaseReaderSnapshotForTesting(() -> {
                    try {
                        Assert.assertFalse(hasMutatedBase.getAndSet(true));
                        final long parentNameTxn;
                        try (TableReader reader = getReader("base")) {
                            parentNameTxn = reader.getTxFile().getPartitionNameTxn(0);
                        }
                        // split the partition after 01:19 (row 80 of 100)
                        execute("INSERT INTO base VALUES ('split', '2020-02-03T01:19:30')");
                        drainWalQueue();
                        // O3 row at exactly the parent's max lands in the parent; its string is
                        // shorter than the one it would overwrite
                        execute("INSERT INTO base VALUES ('X', '2020-02-03T01:19')");
                        drainWalQueue();
                        try (TableReader reader = getReader("base")) {
                            if (isMergeAppend) {
                                // merge-append writes both rows at the tail of the parent's own files, so the
                                // partition stays single and composite; the pinned reader keeps its geometry record
                                Assert.assertEquals(1, reader.getPartitionCount());
                                Assert.assertTrue(reader.getTxFile().isPartitionComposite(0));
                                Assert.assertEquals(102, reader.getPartitionRowCountFromMetadata(0));
                            } else {
                                // the parent's last row and the new row share the second split
                                Assert.assertEquals(3, reader.getPartitionCount());
                                Assert.assertEquals(79, reader.getPartitionRowCountFromMetadata(0));
                                Assert.assertEquals(2, reader.getPartitionRowCountFromMetadata(1));
                            }
                            Assert.assertEquals(parentNameTxn, reader.getTxFile().getPartitionNameTxn(0));
                        }
                    } catch (Throwable th) {
                        hookFailure.set(th);
                    }
                });
                engine.getMatViewStateStore().enqueueFullRefresh(engine.verifyTableName("base_1h"));
                drainMatViewQueue(job);
            }
            if (hookFailure.get() != null) {
                throw new AssertionError("test hook failure", hookFailure.get());
            }
            Assert.assertTrue(hasMutatedBase.get());
            drainQueues();

            assertQuery("SELECT view_name, view_status, invalidation_reason FROM materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            base_1h\tvalid\t
                            """);
            assertQuery("base_1h")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            c\tmatched\tts
                            60\t60\t2020-02-03T00:00:00.000000Z
                            42\t40\t2020-02-03T01:00:00.000000Z
                            """);
        });
    }

    private void assertSampleByOrderedOutputViews(String expected) throws Exception {
        assertQuery("SELECT view_name, invalidation_reason FROM materialized_views() WHERE view_status <> 'valid'")
                .noRandomAccess()
                .noLeakCheck()
                .returns("view_name\tinvalidation_reason\n");
        final String[] views = {"by_sym", "desc_day", "desc_default", "outer_desc", "sub_query_desc"};
        for (String view : views) {
            assertQuery(view)
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(expected));
        }
    }

    /**
     * Refreshes a view whose bucket, its first column, is spelled by {@code query} after a row lands in an existing
     * bucket, over a micros and a nanos base table whose type replaces {@code #TYPE}, and asserts that the view holds
     * what the query returns.
     */
    private void assertTimestampFloorRefresh(String query, String initialRows, String insertedRows, String expected) throws Exception {
        for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
            final String typedQuery = query.replace("#TYPE", type);
            execute("CREATE TABLE t (x INT, ts " + type + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES " + initialRows);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (" + typedQuery + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("INSERT INTO t VALUES " + insertedRows);
            drainWalAndMatViewQueues();
            final String typed = "TIMESTAMP".equals(type) ? expected : expected.replace(".000000Z", ".000000000Z");
            assertQuery("SELECT * FROM (" + typedQuery + ") ORDER BY 1").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(typed);
            assertQuery("mv").noLeakCheck().timestamp(expected.substring(0, expected.indexOf('\t'))).expectSize().returns(typed);
            assertFloorViewState("valid");
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE t");
        }
    }

    private void assertTimestampMatViewAfterTypeChange() throws Exception {
        assertQuery("SELECT view_status FROM materialized_views")
                .noRandomAccess().noLeakCheck().returns("view_status\nvalid\n");
        assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns("""
                sym\tat\tts
                gbpusd\t2024-09-10T12:01:02.123456Z\t2024-09-10T12:00:00.000000Z
                null\t\t2024-09-10T12:00:00.000000Z
                """);
    }

    private void assertValidViews() throws Exception {
        assertQuery("SELECT view_name, invalidation_reason FROM materialized_views() WHERE view_status <> 'valid'")
                .noRandomAccess()
                .noLeakCheck()
                .returns("view_name\tinvalidation_reason\n");
    }

    private void assertViewMatchesQuery(String query) throws Exception {
        drainWalAndMatViewQueues();
        assertFloorViewState("valid");
        assertSqlCursors("SELECT * FROM (" + query + ") ORDER BY 1", "mv ORDER BY 1");
    }

    /**
     * Refreshes a view over {@code query} after each of three inserts into a micros and a nanos base table, the later
     * two of which land rows in earlier buckets, on DST changes and on local week boundaries, and asserts that the view
     * stays valid and holds what the query returns.
     */
    private void assertZoneGridRefresh(String query) throws Exception {
        for (int i = 0; i < 2; i++) {
            execute("CREATE TABLE t (x INT, ts " + (i == 0 ? "TIMESTAMP" : "TIMESTAMP_NS") + ") TIMESTAMP(ts) "
                    + "PARTITION BY MONTH WAL");
            execute("""
                    INSERT INTO t
                    SELECT x::INT, dateadd('m', (x * 787)::INT, '2023-12-20T00:00:00Z'::TIMESTAMP)
                    FROM long_sequence(200)
                    """);
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (" + query + ") PARTITION BY MONTH");
            assertViewMatchesQuery(query);
            execute("""
                    INSERT INTO t
                    SELECT (1_000 + x)::INT, dateadd('m', (x * 541)::INT, '2023-12-21T03:17:00Z'::TIMESTAMP)
                    FROM long_sequence(260)
                    """);
            assertViewMatchesQuery(query);
            execute("""
                    INSERT INTO t VALUES
                    (5_001, '2024-03-10T06:59:59Z'), (5_002, '2024-03-10T07:00:00Z'),
                    (5_003, '2024-03-31T00:59:59Z'), (5_004, '2024-03-31T01:00:00Z'),
                    (5_005, '2024-01-07T21:59:59Z'), (5_006, '2024-01-07T22:00:00Z'),
                    (5_007, '2024-01-08T04:59:59Z'), (5_008, '2024-01-08T05:00:00Z'),
                    (5_009, '2024-01-07T18:29:59Z'), (5_010, '2024-01-07T18:30:00Z'),
                    (5_011, '2024-01-10T22:00:00Z'), (5_012, '2024-01-11T00:00:00Z'),
                    (5_013, '2024-01-11T01:00:00Z'), (5_014, '2024-01-10T23:00:00Z'),
                    (5_015, '2024-01-31T22:00:00Z'), (5_016, '2024-02-01T05:00:00Z')
                    """);
            assertViewMatchesQuery(query);
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE t");
        }
    }

    private String copySql(int from, int count) {
        return "select * from tmp where n >= " + from + " and n < " + (from + count);
    }

    private void createBasePriceWithRows() throws SqlException {
        executeWithRewriteTimestamp(
                "create table base_price (" +
                        "sym varchar, price double, ts #TIMESTAMP" +
                        ") timestamp(ts) partition by DAY WAL"
        );
        execute(
                """
                        insert into base_price values
                        ('gbpusd', 1.320, '2024-09-10T12:01'),
                        ('gbpusd', 1.323, '2024-09-10T12:02'),
                        ('jpyusd', 103.21, '2024-09-10T12:02'),
                        ('gbpusd', 1.321, '2024-09-10T13:02')"""
        );
        drainQueues();
    }

    private String createTableSql(String tableName, String columns, @Nullable String index, long startTs, long step, int count) {
        String indexStr = index == null ? "" : ",index(" + index + ") ";
        return "create table " + tableName + " as (" + generateSelectSql(columns, startTs, step, 0, count) + ")" +
                indexStr +
                " timestamp(k) partition by DAY WAL";
    }

    private void createFloorBase(boolean isNanos) throws SqlException {
        final String type = isNanos ? "TIMESTAMP_NS" : "TIMESTAMP";
        execute("CREATE TABLE t (v DOUBLE, ts " + type + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO t SELECT x, " + (isNanos ? "timestamp_sequence_ns" : "timestamp_sequence")
                + "('2024-03-01T00:00:00Z'::" + type + ", " + (isNanos ? "1_800_000_000_000L" : "1_800_000_000L") + ") FROM long_sequence(48)");
        drainWalAndMatViewQueues();
    }

    private void createNonDeterministicFunctionBase() throws SqlException {
        executeWithRewriteTimestamp("CREATE TABLE t (ts #TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO t VALUES ('2024-01-01T01:00:00Z', 1), ('2024-01-01T02:00:00Z', 5), ('2024-01-02T01:00:00Z', 3)");
    }

    private void createTimestampMatViewForTypeChange() throws Exception {
        execute("CREATE TABLE base_price (sym VARCHAR, at TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        createMatView("SELECT sym, last(at) AS at, ts FROM base_price SAMPLE BY 1h");
        execute("""
                INSERT INTO base_price VALUES
                ('gbpusd', '2024-09-10T12:01:02.123456Z', '2024-09-10T12:01'),
                ('null', NULL, '2024-09-10T12:02')
                """);
        drainQueues();
        assertTimestampMatViewAfterTypeChange();
    }

    private void assertMatViewSuspensionReport(String expectedRow) throws Exception {
        assertQuery("select name, suspended, errorTag, errorMessage from wal_tables() where name = 'price_1h'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("name\tsuspended\terrorTag\terrorMessage\n" + expectedRow);
    }

    private void drainQueues() {
        drainWalAndMatViewQueues();
        // purge job may create MatViewRefreshList for existing tables by calling engine.getDependentMatViews();
        // this affects refresh logic in some scenarios, so make sure to run it
        drainPurgeJob();
    }

    private void dropMatView() throws SqlException {
        execute("drop materialized view price_1h;");
    }

    private void validateOnly() throws SqlException {
        final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) sqlExecutionContext;
        ctx.setValidationOnly(true);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.compile("refresh materialized view price_1h incremental;", ctx);
        } finally {
            ctx.setValidationOnly(false);
        }
    }

    private void executeWithRewriteTimestamp(CharSequence sqlText) throws SqlException {
        sqlText = sqlText.toString().replaceAll("#TIMESTAMP", timestampType.getTypeName());
        engine.execute(sqlText, sqlExecutionContext);
    }

    private String generateSelectSql(String columns, long startTs, long step, int init, int count) {
        return "select" +
                " x + " + init + " as n," +
                columns +
                (ColumnType.isTimestampMicro(timestampType.getTimestampType()) ?
                        " timestamp_sequence(" + startTs + ", " + step + ") k" :
                        " timestamp_sequence_ns(" + startTs + ", " + step + ") k") +
                " from" +
                " long_sequence(" + count + ")";
    }

    private String outSelect(String out, String in) {
        return out + " from (" + in + ")";
    }

    // Compatibility shims for the frozen-zone tests, mapping the removed
    // assertQueryNoLeakCheck(...) overloads onto the QueryAssertion fluent API.
    private void assertQueryNoLeakCheck(CharSequence expected, CharSequence query) throws Exception {
        assertQuery(query).noLeakCheck().inferRandomAccess().returns(expected);
    }

    private void assertQueryNoLeakCheck(CharSequence expected, CharSequence query, CharSequence ddl) throws Exception {
        final QueryAssertion assertion = assertQuery(query).noLeakCheck().inferRandomAccess();
        if (ddl != null) {
            assertion.ddl(ddl);
        }
        assertion.returns(expected);
    }

    private void assertQueryNoLeakCheck(
            CharSequence expected,
            CharSequence query,
            CharSequence expectedTimestamp,
            boolean supportsRandomAccess,
            boolean expectSize
    ) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .timestamp(expectedTimestamp)
                .supportsRandomAccess(supportsRandomAccess)
                .expectSize(expectSize)
                .returns(expected);
    }

    private long passthroughViewSeqTxn() {
        return engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("price_copy")).getSeqTxn();
    }

    private void rehydrateTimestampMatViewForTypeChange() {
        // Reopen persisted view state with empty factory/copier caches, as on restart.
        engine.getMatViewStateStore().clear();
        engine.hydrateMatViewStateStore();
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
        Assert.assertNull(state.getRecordToRowCopier());
    }

    private String replaceExpectedTimestamp(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replaceAll(".000000Z", ".000000000Z");
    }

    private void runNotBetweenQueries() throws Exception {
        // Enough runs for the compiler pool to hand the query to each of its compilers.
        for (int i = 0; i < 30; i++) {
            assertQuery("select count() from base_price where ts not between '2024-09-10T12:00' and '2024-09-10T12:59'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
        }
    }

    private void testAlignToCalendarTimezoneOffset() throws Exception {
        final String viewName = "x_view";
        final String viewQuery = "select k, count() c from x sample by 90m align to calendar time zone '" + "GMT+01:00" + "' with offset '00:42'";
        final long startTs = timestampType.getDriver().fromMicros(172800000000L);
        final long step = timestampType.getDriver().fromMicros(300_000_000);
        final int N = 100;
        final int K = 5;
        updateViewIncrementally(viewQuery, startTs, step, N, K);

        final String expected = """
                k\tc
                1970-01-02T23:42:00.000000Z\t15
                1970-01-03T01:12:00.000000Z\t18
                1970-01-03T02:42:00.000000Z\t18
                1970-01-03T04:12:00.000000Z\t18
                1970-01-03T05:42:00.000000Z\t18
                1970-01-03T07:12:00.000000Z\t13
                """;

        assertQuery(viewQuery)
                .timestamp("k")
                .expectSize()
                .noLeakCheck()
                .returns(replaceExpectedTimestamp(expected));
        assertQuery(viewName)
                .timestamp("k")
                .expectSize()
                .noLeakCheck()
                .returns(replaceExpectedTimestamp(expected));
    }

    private void testAlterRefreshParamsToManual(String initialRefreshType) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2020-12-12T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh " + initialRefreshType + " as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            execute("alter materialized view price_1h set refresh manual;");
            drainWalQueue();

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-12-12T12:01')" +
                            ",('gbpusd', 1.323, '2024-12-12T12:02')" +
                            ",('jpyusd', 103.21, '2024-12-13T12:02')" +
                            ",('jpyusd', 1.321, '2024-12-13T13:02')"
            );

            // no refresh should happen even if we move the clock one day ahead
            currentMicros += Micros.DAY_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            execute("refresh materialized view price_1h incremental;");
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-12-12T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-12-13T12:00:00.000000Z
                                    jpyusd\t1.321\t2024-12-13T13:00:00.000000Z
                                    """));
            assertQuery("select view_name, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, timer_interval, timer_interval_unit, timer_time_zone, timer_start, " +
                    "period_length, period_length_unit, period_delay, period_delay_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\ttimer_interval\ttimer_interval_unit\ttimer_time_zone\ttimer_start\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\tbase_price\t2020-12-13T00:00:00.000000Z\t2020-12-13T00:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1h;\tvalid\t0\t\t\t\t0\t\t0\t
                            """);
        });
    }

    private void testAlterRefreshParamsToTarget(String targetRefreshType, TestRefreshParams targetRefreshParams) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2020-12-12T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh manual deferred as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );

            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            execute("alter materialized view price_1h set refresh " + targetRefreshType);
            drainWalQueue();

            execute("refresh materialized view price_1h incremental;");
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2020-12-12T12:01')" +
                            ",('gbpusd', 1.323, '2020-12-12T13:02')" +
                            ",('jpyusd', 103.21, '2020-12-12T12:02')" +
                            ",('jpyusd', 1.321, '2020-12-12T13:02')"
            );
            currentMicros += 2 * Micros.DAY_MICROS;
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t2020-12-12T12:00:00.000000Z
                                    gbpusd\t1.323\t2020-12-12T13:00:00.000000Z
                                    jpyusd\t103.21\t2020-12-12T12:00:00.000000Z
                                    jpyusd\t1.321\t2020-12-12T13:00:00.000000Z
                                    """));
            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tvalid
                            """);

            final TableToken viewToken = engine.getTableTokenIfExists("price_1h");
            Assert.assertNotNull(viewToken);
            final MatViewDefinition viewDefinition = engine.getDependentViewGraph().getViewDefinition(viewToken);
            Assert.assertNotNull(viewDefinition);
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertSame(viewDefinition, viewState.getViewDefinition());

            Assert.assertEquals(targetRefreshParams.refreshType, viewDefinition.getRefreshType());
            Assert.assertEquals(targetRefreshParams.deferred, viewDefinition.isDeferred());
            Assert.assertEquals(targetRefreshParams.periodDelay, viewDefinition.getPeriodDelay());
            Assert.assertEquals(targetRefreshParams.periodDelayUnit, viewDefinition.getPeriodDelayUnit());
            Assert.assertEquals(targetRefreshParams.periodLength, viewDefinition.getPeriodLength());
            Assert.assertEquals(targetRefreshParams.periodLengthUnit, viewDefinition.getPeriodLengthUnit());
            Assert.assertEquals(targetRefreshParams.timerInterval, viewDefinition.getTimerInterval());
            Assert.assertEquals(targetRefreshParams.timerUnit, viewDefinition.getTimerUnit());
            Assert.assertEquals(targetRefreshParams.timerStartUs, viewDefinition.getTimerStartUs());
            Assert.assertEquals(targetRefreshParams.timerTimeZone, viewDefinition.getTimerTimeZone());
        });
    }

    private void testBaseTableInvalidateOnOperation(String operationSql, String invalidationReason) throws Exception {
        testBaseTableInvalidateOnOperation(null, operationSql, invalidationReason);
    }

    private void testBaseTableKeepsViewValidOnOperation(String operationSql) throws Exception {
        testBaseTableKeepsViewValidOnOperation(null, operationSql);
    }

    private void testBaseTableKeepsViewValidOnOperation(
            @Nullable TestUtils.LeakProneCode runBeforeMatViewCreate,
            String operationSql
    ) throws Exception {
        testBaseTableOperation(runBeforeMatViewCreate, operationSql, "view_name\tbase_table_name\tview_status\tinvalidation_reason\n" +
                "price_1h\tbase_price\tvalid\t\n");
    }

    private void testBaseTableInvalidateOnOperation(
            @Nullable TestUtils.LeakProneCode runBeforeMatViewCreate,
            String operationSql,
            String invalidationReason
    ) throws Exception {
        testBaseTableOperation(runBeforeMatViewCreate, operationSql, "view_name\tbase_table_name\tview_status\tinvalidation_reason\n" +
                "price_1h\tbase_price\tinvalid\t" + invalidationReason + "\n");
    }

    private void testBaseTableOperation(
            @Nullable TestUtils.LeakProneCode runBeforeMatViewCreate,
            String operationSql,
            String expectedStatus
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, amount int, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            if (runBeforeMatViewCreate != null) {
                runBeforeMatViewCreate.run();
            }

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);

            execute(operationSql);
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expectedStatus);
        });
    }

    private void testEnableDedupWithSubsetKeys(String enableDedupSql) throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE base_price (" +
                            "  sym VARCHAR, price DOUBLE, amount INT, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym);"
            );

            createMatView("select sym, last(price) as price, ts from base_price sample by 1h");

            execute(
                    "insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );
            drainQueues();

            currentMicros = parseFloorPartialTimestamp("2024-10-24T17:22:09.842574Z");
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);

            execute(enableDedupSql);
            drainQueues();

            assertQuery("select view_name, base_table_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1h\tbase_price\tvalid
                            """);
        });
    }

    private void testEstimateBucketsForRows(long tableRows, long bucket, long partitionDuration, int partitionCount, long expectedLo, long expectedHi) {
        long result = MatViewRefreshJob.estimateBucketsForRows(1000000L, tableRows, bucket, partitionDuration, partitionCount);
        Assert.assertTrue("Expected from " + expectedLo + " to " + expectedHi + ", got " + result, result >= expectedLo && result < expectedHi);
    }

    private void testIncrementalRefreshTransactionLogV2(String viewSql) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            createMatView(viewSql);

            execute(
                    "insert into base_price " +
                            "select 'gbpusd', 1.320 + x / 1000.0, timestamp_sequence('2024-09-10T12:02', 1000000*60*5) " +
                            "from long_sequence(24 * 20 * 5)"
            );
            drainQueues();

            // The view state event that persists the base table id at the view's first refresh comes first.
            assertQuery("select sequencerTxn, minTimestamp, maxTimestamp from wal_transactions('price_1h')")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            sequencerTxn\tminTimestamp\tmaxTimestamp
                            1\t\t
                            2\t2024-09-10T12:00:00.000000Z\t2024-09-18T19:00:00.000000Z
                            """);

            execute(
                    "insert into base_price values('gbpusd', 1.319, '2024-09-10T12:05')" +
                            ",('gbpusd', 1.325, '2024-09-10T13:03')"
            );
            drainQueues();

            assertQuery("select sequencerTxn, minTimestamp, maxTimestamp from wal_transactions('price_1h')")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            sequencerTxn\tminTimestamp\tmaxTimestamp
                            1\t\t
                            2\t2024-09-10T12:00:00.000000Z\t2024-09-18T19:00:00.000000Z
                            3\t\t
                            4\t2024-09-10T12:00:00.000000Z\t2024-09-10T13:00:00.000000Z
                            """);

            assertViewMatchesSqlOverBaseTable(viewSql);
        });
    }

    private void testPeriodRefresh(@NotNull String viewType, @Nullable String refreshType, boolean runTimerJob) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh " + viewType + " period (length 1d)  as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '1999-12-31T09:01')" +
                            ",('gbpusd', 1.320, '2000-01-01T12:01')" +
                            ",('gbpusd', 1.323, '2000-01-01T12:02')" +
                            ",('jpyusd', 103.21, '2000-01-01T12:02')" +
                            ",('gbpusd', 1.321, '2000-01-01T13:02')" +
                            ",('jpyusd', 103.21, '2000-01-02T01:00')" +
                            ",('gbpusd', 1.321, '2000-01-02T01:00')"
            );
            drainWalQueue();

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            // only the 1999-12-31 period should be refreshed
            currentMicros = parseFloorPartialTimestamp("2000-01-01T00:00:00.000000Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    """));
            final String matViewsSql = "select view_name, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, timer_time_zone, timer_start, " +
                    "period_length, period_length_unit, period_delay, period_delay_unit " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\ttimer_time_zone\ttimer_start\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\tbase_price\t2000-01-01T00:00:00.000000Z\t2000-01-01T00:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1d\tvalid\t\t2000-01-01T00:00:00.000000Z\t1\tDAY\t0\t
                            """);

            // the second period still hasn't finished
            currentMicros = parseFloorPartialTimestamp("2000-01-01T23:59:59.999999Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    """));

            // the first period has finished - only half of the rows should be aggregated
            currentMicros = parseFloorPartialTimestamp("2000-01-02T00:00:00.000000Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    gbpusd\t1.321\t2000-01-01T00:00:00.000000Z
                                    jpyusd\t103.21\t2000-01-01T00:00:00.000000Z
                                    """));

            // finally, the second period has finished - all rows should be aggregated
            currentMicros = parseFloorPartialTimestamp("2000-01-03T00:00:01.000000Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.32\t1999-12-31T00:00:00.000000Z
                                    gbpusd\t1.321\t2000-01-01T00:00:00.000000Z
                                    gbpusd\t1.321\t2000-01-02T00:00:00.000000Z
                                    jpyusd\t103.21\t2000-01-01T00:00:00.000000Z
                                    jpyusd\t103.21\t2000-01-02T00:00:00.000000Z
                                    """));

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\ttimer_time_zone\ttimer_start\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\tbase_price\t2000-01-03T00:00:01.000000Z\t2000-01-03T00:00:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1d\tvalid\t\t2000-01-01T00:00:00.000000Z\t1\tDAY\t0\t
                            """);
        });
    }

    private void testPeriodWithTzRefresh(@NotNull String viewType, @Nullable String refreshType, boolean runTimerJob) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            currentMicros = parseFloorPartialTimestamp("2020-01-01T00:00:00.000000Z");
            execute(
                    "create materialized view price_1h refresh " + viewType + " period (length 1d time zone 'Europe/Berlin' delay 1h) as " +
                            "select sym, last(price) as price, ts from base_price sample by 1d"
            );
            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2020-01-01T12:01')" +
                            ",('gbpusd', 1.323, '2020-01-01T12:02')" +
                            ",('jpyusd', 103.21, '2020-01-01T12:02')" +
                            ",('gbpusd', 1.321, '2020-01-01T13:02')" +
                            ",('jpyusd', 103.21, '2020-01-02T01:00')" +
                            ",('gbpusd', 1.321, '2020-01-02T01:00')"
            );

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            // no refresh should happen as the first period hasn't finished
            currentMicros = parseFloorPartialTimestamp("2020-01-01T00:00:00.000000Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");
            final String matViewsSql = "select view_name, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, timer_time_zone, timer_start, " +
                    "period_length, period_length_unit, period_delay, period_delay_unit " +
                    "from materialized_views";
            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\ttimer_time_zone\ttimer_start\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\tbase_price\t2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1d\tvalid\tEurope/Berlin\t2020-01-01T00:00:00.000000Z\t1\tDAY\t1\tHOUR
                            """);

            // the first period still hasn't finished due to 1h delay
            currentMicros = parseFloorPartialTimestamp("2020-01-01T22:59:59.000000Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns("sym\tprice\tts\n");

            // the first period has finished - only half of the rows should be aggregated
            currentMicros = parseFloorPartialTimestamp("2020-01-02T00:00:00.000001Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();
            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.321\t2020-01-01T00:00:00.000000Z
                                    jpyusd\t103.21\t2020-01-01T00:00:00.000000Z
                                    """));

            // finally, the second period has finished - all rows should be aggregated
            currentMicros = parseFloorPartialTimestamp("2020-01-03T00:00:01.000000Z");
            if (refreshType != null) {
                execute("refresh materialized view price_1h " + refreshType);
            }
            if (runTimerJob) {
                drainMatViewTimerQueue(timerJob);
            }
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.321\t2020-01-01T00:00:00.000000Z
                                    gbpusd\t1.321\t2020-01-02T00:00:00.000000Z
                                    jpyusd\t103.21\t2020-01-01T00:00:00.000000Z
                                    jpyusd\t103.21\t2020-01-02T00:00:00.000000Z
                                    """));

            assertQuery(matViewsSql)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\ttimer_time_zone\ttimer_start\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            price_1h\tbase_price\t2020-01-03T00:00:01.000000Z\t2020-01-03T00:00:01.000000Z\tselect sym, last(price) as price, ts from base_price sample by 1d\tvalid\tEurope/Berlin\t2020-01-01T00:00:00.000000Z\t1\tDAY\t1\tHOUR
                            """);
        });
    }

    private void testTimerMatViewBigJumps(String timeZone, String start, String initialClock, long clockJump) throws Exception {
        assertMemoryLeak(() -> {
            final TimeZoneRules tzRules = timeZone != null ? Micros.getTimezoneRules(DateLocaleFactory.EN_LOCALE, timeZone) : null;

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            if (timeZone != null) {
                execute(
                        "create materialized view price_1h refresh every h start '" + start + "' time zone '" + timeZone + "' as (" +
                                "select sym, last(price) as price, ts from base_price sample by 1h" +
                                ") partition by day"
                );
            } else {
                execute(
                        "create materialized view price_1h refresh every 1h start '" + start + "' as (" +
                                "select sym, last(price) as price, ts from base_price sample by 1h" +
                                ") partition by day"
                );
            }

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            long initialMicros = parseFloorPartialTimestamp(initialClock);
            if (tzRules != null) {
                initialMicros += tzRules.getOffset(initialMicros);
            }
            currentMicros = initialMicros;
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
            final StringSink tsSink = new StringSink();
            MicrosFormatUtils.appendDateTimeUSec(tsSink, currentMicros);
            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + ", " +
                    "timer_time_zone, timer_start, timer_interval, timer_interval_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\n" +
                            "price_1h\ttimer\tbase_price\t" + tsSink + "\t" + tsSink + "\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1\t" + (timeZone != null ? timeZone : "") + "\t" + start + "\t1\tHOUR\n");

            execute("insert into base_price(sym, price, ts) values('jpyusd', 104.57, '2024-09-10T13:02')");

            currentMicros += clockJump;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t104.57\t2024-09-10T13:00:00.000000Z
                                    """));
        });
    }

    private void testTimerMatViewSmallJumps(String timeZone, String start, String every, String initialClock, long clockJump, int ticksBeforeRefresh) throws Exception {
        assertMemoryLeak(() -> {
            final TimeZoneRules tzRules = timeZone != null ? Micros.getTimezoneRules(DateLocaleFactory.EN_LOCALE, timeZone) : null;
            final int interval = CommonUtils.getStrideMultiple(every, 0);
            final char unit = CommonUtils.getStrideUnit(every, -1);
            final String unitStr = MatViewsFunctionFactory.getIntervalUnit(unit);

            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "sym varchar, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            if (timeZone != null) {
                execute(
                        "create materialized view price_1h refresh every " + every + " deferred start '" + start + "' time zone '" + timeZone + "' as (" +
                                "select sym, last(price) as price, ts from base_price sample by 1h" +
                                ") partition by day"
                );
            } else {
                execute(
                        "create materialized view price_1h refresh every " + every + " deferred start '" + start + "' as (" +
                                "select sym, last(price) as price, ts from base_price sample by 1h" +
                                ") partition by day"
                );
            }

            execute(
                    "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                            ",('gbpusd', 1.321, '2024-09-10T13:02')"
            );

            long initialMicros = parseFloorPartialTimestamp(initialClock);
            if (tzRules != null) {
                initialMicros += tzRules.getOffset(initialMicros);
            }
            currentMicros = initialMicros;
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            for (int i = 0; i < ticksBeforeRefresh; i++) {
                drainMatViewTimerQueue(timerJob);
                drainQueues();

                assertQuery("price_1h order by sym")
                        .expectSize()
                        .noLeakCheck()
                        .returns("sym\tprice\tts\n");
                assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("""
                                view_name\tbase_table_name\tview_status\tinvalidation_reason
                                price_1h\tbase_price\tvalid\t
                                """);

                currentMicros += clockJump;
            }

            currentMicros += clockJump;
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("price_1h order by sym")
                    .expectSize()
                    .noLeakCheck()
                    .returns(replaceExpectedTimestamp(
                            """
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    """));
            final StringSink tsSink = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsSink, currentMicros);
            assertQuery("select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                    "view_sql, view_status, " + txnColumns() + ", " +
                    "timer_time_zone, timer_start, timer_interval, timer_interval_unit " +
                    "from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_status\trefresh_base_table_txn\tbase_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\n" +
                            "price_1h\ttimer\tbase_price\t" + tsSink + "\t" + tsSink + "\tselect sym, last(price) as price, ts from base_price sample by 1h\tvalid\t1\t1\t" + (timeZone != null ? timeZone : "") + "\t" + start + "\t" + interval + "\t" + unitStr + "\n");
        });
    }

    private void testTimersRegisteredOnceWhenAddFollowsUpdate(boolean isUpdateProcessedFirst) throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-12-12T12:00:00.000000Z");
            executeWithRewriteTimestamp("""
                    CREATE TABLE base_price (ts #TIMESTAMP, price DOUBLE)
                    TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 2h DEFERRED AS
                    SELECT ts, last(price) AS price FROM base_price SAMPLE BY 1h
                    """);

            // CREATE publishes the view state before enqueueing ADD. Hold its real task to
            // model a concurrent ALTER publishing UPDATE first, without racing test threads.
            final Queue<MatViewTimerTask> timerTasks = engine.getMatViewTimerQueue();
            final MatViewTimerTask delayedAdd = new MatViewTimerTask();
            Assert.assertTrue(timerTasks.tryDequeue(delayedAdd));
            Assert.assertEquals(MatViewTimerTask.ADD, delayedAdd.getOperation());

            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH EVERY 1h;");
            drainWalQueue();
            final MatViewTimerTask update = new MatViewTimerTask();
            Assert.assertTrue(timerTasks.tryDequeue(update));
            Assert.assertEquals(MatViewTimerTask.UPDATE, update.getOperation());
            timerTasks.enqueue(update);

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            if (isUpdateProcessedFirst) {
                drainMatViewTimerQueue(timerJob);
            }
            timerTasks.enqueue(delayedAdd);
            drainMatViewTimerQueue(timerJob);
            drainQueues();

            assertQuery("SELECT view_name, timer_interval, timers_registered FROM materialized_views()")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\ttimer_interval\ttimers_registered
                            price_1h\t1\t2
                            """);
        });
    }

    private void updateViewIncrementally(String viewQuery, long startTs, long step, int N, int K) throws SqlException {
        updateViewIncrementally("x_view", viewQuery, " rnd_double(0)*100 a, rnd_symbol(5,4,4,1) b,", null, startTs, step, N, K);
    }

    private void updateViewIncrementally(String viewName, String viewQuery, String columns, @Nullable String index, long startTs, long step, int N, int K) throws SqlException {
        Rnd rnd = new Rnd();
        int initSize = rnd.nextInt(N / K) + 1;
        int remainingSize = N - initSize;
        int chunkSize = remainingSize / K;
        int tail = remainingSize % K;

        // create full tmp table in one go
        execute(createTableSql("tmp", columns, index, startTs, step, N));
        drainQueues();
        execute("create table " + "x" + " as (" + copySql(1, initSize) + ") timestamp(k) partition by DAY WAL");
        drainQueues();
        createMatView(viewName, viewQuery);
        drainQueues();

        int prev = initSize + 1;
        for (int i = 0; i < K; i++) {
            int size = chunkSize + (i < tail ? 1 : 0);
            execute("insert into x " + copySql(prev, size));
            prev = prev + size;
            drainWalAndMatViewQueues();
            remainingSize -= size;
        }

        Assert.assertEquals(0, remainingSize);
    }

    private static class TestRefreshParams {
        boolean deferred;
        int periodDelay;
        char periodDelayUnit;
        int periodLength;
        char periodLengthUnit;
        int refreshType;
        int timerInterval;
        long timerStartUs = Numbers.LONG_NULL;
        String timerTimeZone;
        char timerUnit;

        TestRefreshParams ofDeferred() {
            deferred = true;
            return this;
        }

        TestRefreshParams ofImmediate() {
            refreshType = MatViewDefinition.REFRESH_TYPE_IMMEDIATE;
            return this;
        }

        TestRefreshParams ofManual() {
            refreshType = MatViewDefinition.REFRESH_TYPE_MANUAL;
            return this;
        }

        TestRefreshParams ofPeriod() throws NumericException {
            refreshType = MatViewDefinition.REFRESH_TYPE_IMMEDIATE;
            this.periodLength = 12;
            this.periodLengthUnit = 'h';
            this.periodDelay = 1;
            this.periodDelayUnit = 'h';
            this.timerStartUs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2020-12-12T00:00:00.000000Z");
            this.timerTimeZone = "Europe/London";
            return this;
        }

        TestRefreshParams ofPeriodInterval() throws NumericException {
            refreshType = MatViewDefinition.REFRESH_TYPE_IMMEDIATE;
            this.periodLength = 1;
            this.periodLengthUnit = 'h';
            this.periodDelay = 0;
            this.periodDelayUnit = 0;
            this.timerStartUs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2020-12-12T00:00:00.000000Z");
            return this;
        }

        TestRefreshParams ofTimer() {
            refreshType = MatViewDefinition.REFRESH_TYPE_TIMER;
            this.timerInterval = 42;
            this.timerUnit = 'm';
            this.timerStartUs = 0;
            this.timerTimeZone = "Europe/Sofia";
            return this;
        }
    }
}
