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

package io.questdb.test.griffin;

import io.questdb.Bootstrap;
import io.questdb.FactoryProvider;
import io.questdb.FreeOnExit;
import io.questdb.MemoryConfiguration;
import io.questdb.Metrics;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropertyKey;
import io.questdb.PublicPassthroughConfiguration;
import io.questdb.ServerConfiguration;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CheckpointListener;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DatabaseCheckpointAgent;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.DeltaCheckpoint;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolCountProvider;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableSnapshotRestore;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.PostingIndexChainEntry;
import io.questdb.cairo.idx.PostingIndexChainWriter;
import io.questdb.cairo.idx.PostingIndexUtils;

import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMR;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SequencerMetadata;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TableTransactionLogV1;
import io.questdb.cairo.wal.seq.TableTransactionLogV2;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpServerConfiguration;
import io.questdb.cutlass.line.tcp.LineTcpReceiverConfiguration;
import io.questdb.cutlass.line.udp.LineUdpReceiverConfiguration;
import io.questdb.cutlass.pgwire.PGConfiguration;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.metrics.MetricsConfiguration;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.preferences.SettingsStore;
import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.LongList;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.FileVisitResult;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.PropertyKey.*;

public class CheckpointTest extends AbstractCairoTest {
    // The rows that the composite restore tests write with q = 'k'
    private static final String ROWS_OF_K = """
            v\tts
            900001\t2024-01-01T05:00:30.000000Z
            900002\t2024-01-01T05:01:30.000000Z
            """;
    private static final TestFilesFacade testFilesFacade = new TestFilesFacade();
    private static Path path;
    private static Rnd rnd;
    private static Path triggerFilePath;
    private int rootLen;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        path = new Path();
        triggerFilePath = new Path();
        ff = testFilesFacade;
        AbstractCairoTest.setUpStatic();
    }

    @AfterClass
    public static void tearDownStatic() {
        path = Misc.free(path);
        triggerFilePath = Misc.free(triggerFilePath);
        AbstractCairoTest.tearDownStatic();
    }

    @Before
    public void setUp() {
        // sync() system call is not available on Windows, so we skip the whole test suite there.
        Assume.assumeTrue(Os.type != Os.WINDOWS);

        super.setUp();
        ff = testFilesFacade;
        path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).slash();
        triggerFilePath.of(configuration.getDbRoot()).parent().concat(TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME).$();
        rootLen = path.size();
        testFilesFacade.reset();

        circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public int getCircuitBreakerThrottle() {
                return 0;
            }

            @Override
            public long getQueryTimeout() {
                return 100;
            }
        };
        circuitBreaker = new NetworkSqlExecutionCircuitBreaker(engine, circuitBreakerConfiguration) {
            @Override
            protected boolean testConnection(long fd) {
                return false;
            }
        };
        circuitBreaker.setTimeout(Long.MAX_VALUE);
        ((SqlExecutionContextImpl) sqlExecutionContext).with(circuitBreaker);

        rnd = TestUtils.generateRandom(LOG);
    }

    @After
    public void tearDown() throws Exception {
        DatabaseCheckpointAgent.setOnMatViewDefinitionCheckpointedForTesting(null);
        DatabaseCheckpointAgent.setOnTableCheckpointedForTesting(null);
        super.tearDown();
        path.trimTo(rootLen);
        configuration.getFilesFacade().rmdir(path.slash());
        // reset inProgress for all tests
        execute("checkpoint release");
    }

    @Test
    public void testCheckpointCompleteDeletesCheckpointDir() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");
            execute("checkpoint create");
            execute("checkpoint release");

            path.trimTo(rootLen).slash$();
            Assert.assertFalse(configuration.getFilesFacade().exists(path.$()));
        });
    }

    @Test
    public void testCheckpointCompleteWithoutPrepareIsIgnored() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");
            // Verify that checkpoint release doesn't return errors.
            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointCreate() throws Exception {
        assertMemoryLeak(() -> {
            for (char i = 'a'; i < 'f'; i++) {
                execute("create table " + i + " (ts timestamp, name symbol, val int)");
            }

            execute("checkpoint create");
            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointCreateEmptyFolder() throws Exception {
        final String tableName = "test";
        path.of(configuration.getDbRoot()).concat("empty_folder").slash$();
        TestFilesFacadeImpl.INSTANCE.mkdirs(path, configuration.getMkDirMode());

        assertMemoryLeak(() -> {
            testCheckpointCreateCheckTableMetadataFiles(
                    "create table " + tableName + " (a symbol index capacity 128, b double, c long)",
                    null,
                    tableName
            );

            // Assert snapshot folder exists
            Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.exists(
                    path.of(configuration.getCheckpointRoot()).slash$()
            ));
            // But snapshot/db folder does not
            Assert.assertFalse(TestFilesFacadeImpl.INSTANCE.exists(
                    path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).slash$()
            ));
        });
    }

    @Test
    public void testCheckpointDbWithWalTable() throws Exception {
        assertMemoryLeak(() -> {
            for (char i = 'a'; i < 'd'; i++) {
                execute("create table " + i + " (ts timestamp, name symbol, val int)");
            }

            for (char i = 'd'; i < 'f'; i++) {
                execute("create table " + i + " (ts timestamp, name symbol, val int) timestamp(ts) partition by DAY WAL");
            }

            execute("checkpoint create");
            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointDefinitionRetryWriteFailure() throws Exception {
        // When an ALTER makes CHECKPOINT CREATE write a never-refreshed view again, and the write of the view's
        // definition into the checkpoint fails, the checkpoint fails with the error of that checkpoint file. The live
        // view keeps no state file and stays valid, and the next checkpoint succeeds.
        assertMemoryLeak(() -> {
            createNeverRefreshedMatView("SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final String checkpointDefinitionFile;
            try (Path definitionPath = new Path()) {
                checkpointDefinitionFile = definitionPath.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory())
                        .concat(viewToken).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).toString();
            }
            final AtomicBoolean isSeamRun = new AtomicBoolean();
            DatabaseCheckpointAgent.setOnMatViewDefinitionCheckpointedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
                drainWalQueue();
                testFilesFacade.failingOpenRwFile = new Utf8String(checkpointDefinitionFile);
                isSeamRun.set(true);
            });
            try {
                execute("CHECKPOINT CREATE");
                Assert.fail("the definition write must fail");
            } catch (CairoException e) {
                final StringSink expected = new StringSink();
                expected.put("error creating checkpoint [table=").put(viewToken)
                        .put(", error=could not open read-write [file=").put(checkpointDefinitionFile).put("]]");
                TestUtils.assertEquals(expected, e.getFlyweightMessage());
            } finally {
                testFilesFacade.failingOpenRwFile = null;
            }
            Assert.assertTrue(isSeamRun.get());
            assertNoLiveMatViewState(viewToken);
            assertMatViewValid();
            execute("CHECKPOINT CREATE");
            Assert.assertEquals(1, readCheckpointedMatViewDefinition(configuration.getCheckpointRoot(), viewToken).getRefreshLimitHoursOrMonths());
            execute("CHECKPOINT RELEASE");
            assertNoLiveMatViewState(viewToken);
        });
    }

    @Test
    public void testCheckpointListenerOnReleased() throws Exception {
        File dir = temp.newFolder("listener_release_test");

        // Track listener callbacks - use ObjList to verify exactly one call
        final ObjList<CheckpointReleaseEvent> events = new ObjList<>();

        CheckpointListener listener = new CheckpointListener() {
            @Override
            public void onCheckpointReleased(long timestampMicros, CharSequenceLongHashMap tableDirNamesToSeqTxn) {
                // Copy the map since it's owned by caller
                CharSequenceLongHashMap copy = new CharSequenceLongHashMap();
                for (int i = 0, n = tableDirNamesToSeqTxn.size(); i < n; i++) {
                    CharSequence key = tableDirNamesToSeqTxn.keys().get(i);
                    copy.put(key.toString(), tableDirNamesToSeqTxn.get(key));
                }
                events.add(new CheckpointReleaseEvent(timestampMicros, copy));
            }

            @Override
            public void onCheckpointRestoreComplete() {
            }
        };

        try (TestServerMain server = startServerMainWithListener(dir.getAbsolutePath(), listener)) {
            // Create WAL tables
            server.execute("CREATE TABLE wal_table1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            server.execute("CREATE TABLE wal_table2 (y LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Create non-WAL table (should NOT appear in callback)
            server.execute("CREATE TABLE non_wal_table (z INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            // Create a view on a WAL table (should appear in callback)
            server.execute("CREATE VIEW test_view AS SELECT * FROM wal_table1 WHERE x > 0");

            // Create a materialized view on a WAL table (should appear in callback)
            server.execute("CREATE MATERIALIZED VIEW mat_view AS SELECT ts, count() cnt FROM wal_table1 SAMPLE BY 1d");

            // Insert data to generate transactions
            server.execute("INSERT INTO wal_table1 VALUES (1, '2024-01-01T00:00:00.000000Z')");
            server.execute("INSERT INTO wal_table2 VALUES (100, '2024-01-01T00:00:00.000000Z')");
            server.execute("INSERT INTO non_wal_table VALUES (999, '2024-01-01T00:00:00.000000Z')");

            // Wait for WAL transactions to be fully sequenced before checkpointing.
            // The checkpoint reads seqTxn from the sequencer (lastTxn), so we wait for the
            // sequencer to have the expected transaction counts.
            // Note: TestServerMain runs its own background workers, so we use assertEventually
            // rather than drainWalAndMatViewQueues (which creates separate job instances).
            TableToken walTable1Token = server.getEngine().getTableTokenIfExists("wal_table1");
            TableToken walTable2Token = server.getEngine().getTableTokenIfExists("wal_table2");
            TableToken matViewToken = server.getEngine().getTableTokenIfExists("mat_view");

            // wal_table1: seqTxn=1 (one insert)
            // wal_table2: seqTxn=1 (one insert)
            TestUtils.assertEventually(() -> {
                long seqTxn = server.getEngine().getTableSequencerAPI().getTxnTracker(walTable1Token).getSeqTxn();
                Assert.assertEquals("wal_table1 seqTxn should be 1", 1L, seqTxn);
            });
            TestUtils.assertEventually(() -> {
                long seqTxn = server.getEngine().getTableSequencerAPI().getTxnTracker(walTable2Token).getSeqTxn();
                Assert.assertEquals("wal_table2 seqTxn should be 1", 1L, seqTxn);
            });

            // Wait until the mat view has applied base-table txn=1.
            TestUtils.assertEventually(() -> {
                MatViewState viewState = server.getEngine().getMatViewStateStore().getViewState(matViewToken);
                Assert.assertNotNull("mat_view state should exist", viewState);
                Assert.assertEquals("mat_view lastRefreshBaseTxn should be 1", 1L, viewState.getLastRefreshBaseTxn());
            });
            // At this point the view is caught up to the only base-table write in this test.
            // Read the mat_view seqTxn once, right before CHECKPOINT CREATE.
            // Two valid startup interleavings exist. Both start with the view state event that persists the base
            // table id at the view's first refresh => seqTxn=1.
            // Path A (first refresh before wal_table1 INSERT is applied):
            //   1) fromTxn=-1,toTxn=0 -> refreshSuccessNoRows() writes resetMatViewState() => seqTxn=2
            //   2) follow-up refresh updates cached intervals via resetMatViewState() => seqTxn=3
            //   3) data refresh writes commitMatView() => seqTxn=4
            // Path B (first refresh after wal_table1 INSERT is applied):
            //   1) fromTxn=-1,toTxn=1 -> single data refresh writes commitMatView() => seqTxn=2
            // Not a TOCTOU in this test: after lastRefreshBaseTxn reaches 1 we do not perform any new base-table
            // commits, and this immediate view has no additional incremental work (fromTxn==toTxn).
            // So reading mat_view seqTxn once here and comparing it to checkpoint callback value is stable.
            long matViewSeqTxn = server.getEngine().getTableSequencerAPI().getTxnTracker(matViewToken).getSeqTxn();
            Assert.assertTrue("mat_view seqTxn should be either 2 or 4, was " + matViewSeqTxn, matViewSeqTxn == 2L || matViewSeqTxn == 4L);

            // Verify listener not called yet
            Assert.assertEquals("Listener should not be called before checkpoint", 0, events.size());

            // Create checkpoint
            server.execute("CHECKPOINT CREATE");

            // Capture the checkpoint's timestamp from the status
            long checkpointTimestamp = server.getEngine().getCheckpointStatus().startedAtTimestamp();
            Assert.assertTrue("Checkpoint should be active after CREATE", checkpointTimestamp > 0);

            // Listener still not called (only at release)
            Assert.assertEquals("Listener should not be called at checkpoint create", 0, events.size());

            server.execute("CHECKPOINT RELEASE");

            // Verify listener was called exactly once
            Assert.assertEquals("Listener should be called exactly once", 1, events.size());

            CheckpointReleaseEvent event = events.get(0);
            // Verify callback receives the checkpoint's creation timestamp, not the release time
            Assert.assertEquals("Callback timestamp should be the checkpoint's creation timestamp",
                    checkpointTimestamp, event.timestampMicros);

            CharSequenceLongHashMap actual = event.tableDirNamesToSeqTxn;

            // Verify exact seqTxn values
            Assert.assertEquals("wal_table1 seqTxn mismatch", 1L, getSeqTxnForTable(actual, "wal_table1"));
            Assert.assertEquals("wal_table2 seqTxn mismatch", 1L, getSeqTxnForTable(actual, "wal_table2"));
            Assert.assertEquals("test_view seqTxn mismatch", 0L, getSeqTxnForTable(actual, "test_view"));
            Assert.assertEquals("mat_view seqTxn mismatch", matViewSeqTxn, getSeqTxnForTable(actual, "mat_view"));

            // Verify non-WAL table is NOT present
            for (int i = 0, n = actual.size(); i < n; i++) {
                CharSequence tableDirName = actual.keys().get(i);
                Assert.assertFalse("Should NOT contain non_wal_table",
                        tableDirName.toString().startsWith("non_wal_table"));
            }

            // Define allowed table name prefixes (user tables only)
            ObjHashSet<String> allowedPrefixes = new ObjHashSet<>();
            allowedPrefixes.add("wal_table1");
            allowedPrefixes.add("wal_table2");
            allowedPrefixes.add("test_view");
            allowedPrefixes.add("mat_view");
            // Note: If system tables appear in callback, add their prefixes here

            // Verify no unexpected tables appear
            for (int i = 0, n = actual.size(); i < n; i++) {
                String dirName = actual.keys().get(i).toString();
                boolean isAllowed = false;
                for (int j = 0, m = allowedPrefixes.size(); j < m; j++) {
                    if (dirName.startsWith(allowedPrefixes.get(j))) {
                        isAllowed = true;
                        break;
                    }
                }
                Assert.assertTrue("Unexpected table in callback: " + dirName, isAllowed);
            }

            // Verify exactly 4 tables (2 WAL tables + 1 view + 1 mat view)
            Assert.assertEquals("Should have exactly 4 entries", 4, actual.size());
        }
    }

    @Test
    public void testCheckpointListenerOnRestoreComplete() throws Exception {
        File dir1 = temp.newFolder("listener_restore_source");
        File dir2 = temp.newFolder("listener_restore_target");

        // Track listener callbacks - use counter to verify called exactly once
        final int[] restoreCompleteCallCount = new int[1];

        CheckpointListener listener = new CheckpointListener() {
            @Override
            public void onCheckpointReleased(long timestampMicros, CharSequenceLongHashMap tableDirNamesToSeqTxn) {
            }

            @Override
            public void onCheckpointRestoreComplete() {
                restoreCompleteCallCount[0]++;
            }
        };

        // Server 1: Create checkpoint (without custom listener - not needed here)
        try (TestServerMain server1 = startServerMain(dir1.getAbsolutePath())) {
            server1.execute("CREATE TABLE test_table (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            server1.execute("INSERT INTO test_table VALUES (1, '2024-01-01T00:00:00.000000Z')");
            TestUtils.drainWalQueue(server1.getEngine());

            server1.execute("CHECKPOINT CREATE");
            copyDirectory(dir1, dir2);
            server1.execute("CHECKPOINT RELEASE");
        }

        // Create trigger file to force checkpoint recovery in dir2
        try (Path triggerPath = new Path().of(dir2.getAbsolutePath()).concat(TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME)) {
            Files.touch(triggerPath.$());
        }

        // Verify listener not called yet
        Assert.assertEquals("Listener should not be called before restore", 0, restoreCompleteCallCount[0]);

        // Server 2: Start with trigger file and custom listener - should trigger restore
        try (@SuppressWarnings("unused") TestServerMain _server2 = startServerMainWithListener(dir2.getAbsolutePath(), listener)) {
            // Restore happens during startup, so listener should have been called exactly once
            Assert.assertEquals("Listener onCheckpointRestoreComplete should be called exactly once", 1, restoreCompleteCallCount[0]);
        }
    }

    @Test
    public void testCheckpointLiveViewMetadataFiles() throws Exception {
        // Live views are full WAL-backed tables. The checkpoint
        // must carry both LV-specific files (_lv, _lv.s) and the standard
        // table-skeleton files (_meta, _txn, _name, partition data, wal<n>/).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (symbol SYMBOL, price DOUBLE, ts TIMESTAMP)" +
                    " TIMESTAMP(ts) PARTITION BY HOUR WAL");
            drainWalQueue();

            execute("CREATE LIVE VIEW live_rn FLUSH EVERY 1s START FROM NOW AS" +
                    " SELECT symbol, price, ts, row_number() OVER w AS rn" +
                    " FROM trades" +
                    " WINDOW w AS (PARTITION BY symbol ORDER BY ts ANCHOR DAILY '00:00')");

            execute("CHECKPOINT CREATE;");

            TableToken lvToken = engine.getTableTokenIfExists("live_rn");
            Assert.assertNotNull(lvToken);
            Assert.assertTrue(lvToken.isLiveView());

            path.trimTo(rootLen).concat(lvToken.getDirName()).slash$();
            Assert.assertTrue("Live view directory should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // _lv definition file (LV-specific, immutable).
            path.trimTo(rootLen).concat(lvToken.getDirName()).concat(LiveViewDefinition.LIVE_VIEW_DEFINITION_FILE_NAME).$();
            Assert.assertTrue("_lv file should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // _lv.s state file (LV-specific, mutable). Required for resumption
            // after restore - without it the refresh worker has no
            // lastProcessedSeqTxn watermark to restart from.
            path.trimTo(rootLen).concat(lvToken.getDirName()).concat(io.questdb.cairo.lv.LiveViewState.LIVE_VIEW_STATE_FILE_NAME).$();
            Assert.assertTrue("_lv.s file should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // Derived checkpoint timelines are primary-local and must not be
            // copied by directory enumeration into the database checkpoint.
            path.trimTo(rootLen).concat(lvToken.getDirName()).concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME).$();
            Assert.assertFalse("_checkpoints directory must be excluded from checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // Standard WAL-backed-table files copied via the TableReader path.
            path.trimTo(rootLen).concat(lvToken.getDirName()).concat(TableUtils.META_FILE_NAME).$();
            Assert.assertTrue("_meta file should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            path.trimTo(rootLen).concat(lvToken.getDirName()).concat(TableUtils.TABLE_NAME_FILE).$();
            Assert.assertTrue("_name file should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // _txn now exists (live views are WAL-backed tables).
            path.trimTo(rootLen).concat(lvToken.getDirName()).concat(TableUtils.TXN_FILE_NAME).$();
            Assert.assertTrue("_txn file should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            execute("CHECKPOINT RELEASE;");
        });
    }

    @Test
    public void testCheckpointPrepareCheckMatViewMetaFiles() throws Exception {
        assertMemoryLeak(() -> {
            testCheckpointCreateCheckTableMetadataFiles(
                    "create table base_price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL",
                    null,
                    "base_price"
            );
            String viewSql = "select sym, last(price) as price, ts from base_price sample by 1h";
            String sql = "create materialized view price_1h as (" + viewSql + ") partition by DAY";
            testCheckpointCreateCheckTableMetadataFiles(
                    sql,
                    null,
                    "price_1h"
            );
        });
    }

    @Test
    public void testCheckpointPrepareCheckMetadataFileForDefaultInstanceId() throws Exception {
        testCheckpointPrepareCheckMetadataFile(null);
    }

    @Test
    public void testCheckpointPrepareCheckMetadataFileForNonDefaultInstanceId() throws Exception {
        testCheckpointPrepareCheckMetadataFile("foobar");
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadata() throws Exception {
        testCheckpointPrepareCheckTableMetadata(false, false);
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataFilesForNonPartitionedTable() throws Exception {
        final String tableName = "test";
        assertMemoryLeak(() -> testCheckpointCreateCheckTableMetadataFiles(
                "create table " + tableName + " (a symbol, b double, c long)",
                null,
                tableName
        ));
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataFilesForNonWalSystemTable() throws Exception {
        final String sysTableName = configuration.getSystemTableNamePrefix() + "test_non_wal";
        assertMemoryLeak(() -> testCheckpointCreateCheckTableMetadataFiles(
                "create table '" + sysTableName + "' (a symbol, b double, c long);",
                null,
                sysTableName
        ));
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataFilesForPartitionedTable() throws Exception {
        final String tableName = "test";
        assertMemoryLeak(() -> testCheckpointCreateCheckTableMetadataFiles(
                "create table " + tableName + " as " +
                        " (select x, timestamp_sequence(0, 100000000000) ts from long_sequence(20)) timestamp(ts) partition by day",
                null,
                tableName
        ));
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataFilesForTableWithDroppedColumns() throws Exception {
        final String tableName = "test";
        assertMemoryLeak(() -> testCheckpointCreateCheckTableMetadataFiles(
                "create table " + tableName + " (a symbol index capacity 128, b double, c long)",
                "alter table " + tableName + " drop column c",
                tableName
        ));
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataFilesForTableWithIndex() throws Exception {
        final String tableName = "test";
        assertMemoryLeak(() -> testCheckpointCreateCheckTableMetadataFiles(
                "create table " + tableName + " (a symbol index capacity 128, b double, c long)",
                null,
                tableName
        ));
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataFilesForWalSystemTable() throws Exception {
        final String sysTableName = configuration.getSystemTableNamePrefix() + "test_wal";
        assertMemoryLeak(() -> testCheckpointCreateCheckTableMetadataFiles(
                "create table '" + sysTableName + "' (ts timestamp, a symbol, b double, c long) timestamp(ts) partition by day wal;",
                null,
                sysTableName
        ));
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataFilesForWithParameters() throws Exception {
        final String tableName = "test";
        assertMemoryLeak(() -> testCheckpointCreateCheckTableMetadataFiles(
                "create table " + tableName +
                        " (a symbol, b double, c long, ts timestamp) timestamp(ts) partition by hour with maxUncommittedRows=250000, o3MaxLag = 240s",
                null,
                tableName
        ));
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataWithColTops() throws Exception {
        testCheckpointPrepareCheckTableMetadata(true, false);
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataWithColTopsAndDroppedColumns() throws Exception {
        testCheckpointPrepareCheckTableMetadata(true, true);
    }

    @Test
    public void testCheckpointPrepareCheckTableMetadataWithDroppedColumns() throws Exception {
        testCheckpointPrepareCheckTableMetadata(true, true);
    }

    @Test
    public void testCheckpointPrepareCleansUpCheckpointDir() throws Exception {
        assertMemoryLeak(() -> {
            path.trimTo(rootLen);
            FilesFacade ff = configuration.getFilesFacade();
            int rc = ff.mkdirs(path.slash(), configuration.getMkDirMode());
            Assert.assertEquals(0, rc);

            // Create a test file.
            path.trimTo(rootLen).concat("test.txt").$();
            Assert.assertTrue(Files.touch(path.$()));

            execute("create table test (ts timestamp, name symbol, val int)");
            execute("checkpoint create", sqlExecutionContext);

            // The test file should be deleted by checkpoint-create.
            Assert.assertFalse(ff.exists(path.$()));

            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointPrepareFailsOnCorruptedTable() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = "t";
            execute("create table " + tableName + " (ts timestamp, name symbol, val int)");

            // Corrupt the table by removing _txn file.
            FilesFacade ff = configuration.getFilesFacade();
            TableToken tableToken = engine.verifyTableName(tableName);

            engine.releaseInactive();
            Assert.assertTrue(ff.removeQuiet(path.of(root).concat(tableToken).concat(TableUtils.TXN_FILE_NAME).$()));

            assertQuery("checkpoint create")
                    .fails(0, "could not open txn file");
        });
    }

    @Test
    public void testCheckpointPrepareFailsOnLockedTableReader() throws Exception {
        configureCircuitBreakerTimeoutOnFirstCheck(); // trigger timeout on first check
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");

            TableToken tableToken = engine.getTableTokenIfExists("test");
            engine.lockReadersByTableToken(tableToken);

            try {
                execute("checkpoint create");
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "timeout, query aborted");
            } finally {
                engine.unlockReaders(tableToken);
            }
        });
    }

    @Test
    public void testCheckpointPrepareFailsOnSyncError() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");

            testFilesFacade.errorOnSync = true;
            assertQuery("checkpoint create")
                    .fails(0, "Could not sync");

            // Once the error is gone, subsequent PREPARE/COMPLETE statements should execute successfully.
            testFilesFacade.errorOnSync = false;
            execute("checkpoint create");
            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointPrepareOnEmptyDatabase() throws Exception {
        assertMemoryLeak(() -> {
            execute("checkpoint create");
            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointPrepareOnEmptyDatabaseWithLock() throws Exception {
        assertMemoryLeak(() -> {
            circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public long getQueryTimeout() {
                    return 10;
                }
            };

            Assert.assertFalse(engine.isWalPurgeJobLocked());
            execute("checkpoint create");
            Assert.assertTrue(engine.isWalPurgeJobLocked());
            try {
                assertExceptionNoLeakCheck("checkpoint create");
            } catch (SqlException ex) {
                Assert.assertTrue(engine.isWalPurgeJobLocked());
                Assert.assertTrue(ex.getMessage().startsWith("[0] Waiting for CHECKPOINT RELEASE to be called"));
            }
            execute("checkpoint release");
            Assert.assertFalse(engine.isWalPurgeJobLocked());

            //DB is empty
            execute("checkpoint release");
            Assert.assertFalse(engine.isWalPurgeJobLocked());

            execute("checkpoint release");
            Assert.assertFalse(engine.isWalPurgeJobLocked());
        });
    }

    @Test
    public void testCheckpointPrepareSubsequentCallFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");

            circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public long getQueryTimeout() {
                    return 10;
                }
            };

            try {
                Assert.assertFalse(engine.isWalPurgeJobLocked());
                execute("checkpoint create");
                Assert.assertTrue(engine.isWalPurgeJobLocked());
                execute("checkpoint create");
                Assert.assertTrue(engine.isWalPurgeJobLocked());
                Assert.fail();
            } catch (SqlException ex) {
                Assert.assertTrue(ex.getMessage().startsWith("[0] Waiting for CHECKPOINT RELEASE to be called"));
            } finally {
                Assert.assertTrue(engine.isWalPurgeJobLocked());
                execute("checkpoint release");
                Assert.assertFalse(engine.isWalPurgeJobLocked());
            }
        });
    }

    @Test
    public void testCheckpointPrepareSubsequentCallFailsWithLock() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");
            execute("checkpoint create");
            assertQuery("checkpoint create")
                    .fails(0, "Waiting for CHECKPOINT RELEASE to be called");
            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointPreventsNonWalTableDeletion() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day bypass wal;");
            execute("insert into test values ('2023-09-20T12:39:01.933062Z', 'foobar', 42);");
            execute("checkpoint create;");

            try {
                execute("drop table test;");
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not lock 'test~' [reason='checkpointInProgress']");
            }
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointPreventsNonWalTableRenaming() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day bypass wal;");
            execute("insert into test values ('2023-09-20T12:39:01.933062Z', 'foobar', 42);");
            execute("checkpoint create;");

            try {
                execute("rename table test to test2;");
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "table busy [reason=checkpointInProgress]");
            }
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointPreventsNonWalTableTruncation() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day bypass wal;");
            execute("insert into test values ('2023-09-20T12:39:01.933062Z', 'foobar', 42);");
            execute("checkpoint create;");

            try {
                execute("truncate table test;");
                Assert.fail();
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "there is an active query against 'test'");
            }
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRecoveryTornKeyEntry_rebuildFalse() throws Exception {
        testCheckpointRecoveryTornKeyEntry(false);
    }

    @Test
    public void testCheckpointRecoveryTornKeyEntry_rebuildTrue() throws Exception {
        testCheckpointRecoveryTornKeyEntry(true);
    }

    @Test
    public void testCheckpointRecoveryWithStaleIndex_rebuildFalse() throws Exception {
        testCheckpointRecoveryWithStaleIndex(false);
    }

    @Test
    public void testCheckpointRecoveryWithStaleIndex_rebuildTrue() throws Exception {
        testCheckpointRecoveryWithStaleIndex(true);
    }

    @Test
    public void testCheckpointRestoreDrainInterruptThrowsAndRestoresStatus() throws Exception {
        // finalizeParallelTasks must not abandon a still-running rebuild task
        // when the draining thread is interrupted: freeing the shared
        // native-backed readers under a live task would be a use-after-free, so
        // it keeps draining. get() swallows the interrupt status, so the method
        // restores it on the way out, and - with no task failure - reports the
        // interruption as a "parallel task interrupted" CairoException.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z')
                    """);

            TableToken token = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();

            engine.clear();

            // The bitmap index rebuild task for sym blocks in openRO until the
            // test releases it. The get hook below proves the drain has reached
            // the incomplete Future before the interrupt is delivered.
            final SOCountDownLatch getEntered = new SOCountDownLatch(1);
            final SOCountDownLatch getInterrupted = new SOCountDownLatch(1);
            final SOCountDownLatch taskRunning = new SOCountDownLatch(1);
            final AtomicBoolean releaseTask = new AtomicBoolean();
            final FilesFacade blockingFf = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, "sym.d")) {
                        taskRunning.countDown();
                        while (!releaseTask.get()) {
                            Os.pause();
                        }
                    }
                    return super.openRO(name);
                }
            };
            CairoConfiguration wrappedConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return blockingFf;
                }
            };

            final AtomicReference<Throwable> thrown = new AtomicReference<>();
            final AtomicBoolean interruptStatusRestored = new AtomicBoolean();
            final Thread restoreThread = new Thread(() -> {
                try (
                        TableSnapshotRestore restoreAgent = new TableSnapshotRestore(wrappedConfig);
                        Path tablePath = new Path().of(dbRoot).concat(token).slash()
                ) {
                    restoreAgent.setFutureGetHooks(getEntered::countDown, getInterrupted::countDown);
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                } catch (Throwable th) {
                    thrown.set(th);
                    interruptStatusRestored.set(Thread.currentThread().isInterrupted());
                }
            }, "restore-drain-interrupt");
            restoreThread.start();

            try {
                Assert.assertTrue(
                        "parallel restore task did not start",
                        taskRunning.await(TimeUnit.SECONDS.toNanos(5))
                );
                Assert.assertTrue(
                        "restore drain did not enter Future.get()",
                        getEntered.await(TimeUnit.SECONDS.toNanos(5))
                );
                restoreThread.interrupt();
                Assert.assertTrue(
                        "Future.get() did not observe the interrupt",
                        getInterrupted.await(TimeUnit.SECONDS.toNanos(5))
                );
            } finally {
                releaseTask.set(true);
                restoreThread.join(TimeUnit.SECONDS.toMillis(10));
            }

            Assert.assertFalse("restore thread did not stop", restoreThread.isAlive());
            final Throwable th = thrown.get();
            Assert.assertNotNull("rebuildTableFiles should have thrown", th);
            Assert.assertTrue("expected CairoException, got: " + th, th instanceof CairoException);
            TestUtils.assertContains(((CairoException) th).getFlyweightMessage(), "parallel task interrupted");
            Assert.assertTrue("the draining thread's interrupt status must be restored", interruptStatusRestored.get());
        });
    }

    @Test
    public void testCheckpointRestoreDrainPreInterruptedFutureCompletesAndRestoresStatus() throws Exception {
        assertMemoryLeak(() -> {
            final SOCountDownLatch getEntered = new SOCountDownLatch(1);
            final FutureTask<Void> task = new FutureTask<>(() -> null) {
                @Override
                public Void get() throws InterruptedException, ExecutionException {
                    getEntered.countDown();
                    return super.get();
                }
            };
            final Thread completer = new Thread(() -> {
                getEntered.await();
                task.run();
            }, "restore-pre-interrupt-completer");
            completer.start();

            boolean isInterruptRestored = false;
            try (TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)) {
                final Field futuresField = TableSnapshotRestore.class.getDeclaredField("futures");
                futuresField.setAccessible(true);
                @SuppressWarnings("unchecked") final ObjList<Future<?>> futures = (ObjList<Future<?>>) futuresField.get(restoreAgent);
                futures.add(task);

                try {
                    Thread.currentThread().interrupt();
                    restoreAgent.finalizeParallelTasks();
                    isInterruptRestored = Thread.currentThread().isInterrupted();
                } finally {
                    Thread.interrupted();
                }
            } finally {
                task.run();
                completer.join(TimeUnit.SECONDS.toMillis(5));
            }

            Assert.assertFalse("future completer did not stop", completer.isAlive());
            Assert.assertTrue("finalizeParallelTasks did not restore interrupt status", isInterruptRestored);
        });
    }

    @Test
    public void testCheckpointRestoreDrainsParallelTasksOnTaskFailure() throws Exception {
        // When a parallel rebuild task fails, rebuildTableFiles() must reach
        // quiescence before rethrowing: enterprise restore quarantine-renames the
        // failed table's directory and reloads the shared tableMetadata,
        // columnVersionReader and txWriter for the next table, so abandoning
        // running tasks risks a use-after-free. The agent must then fully process
        // the next table: a stale abort flag would make its tasks skip their work.
        assertMemoryLeak(() -> {
            // sym_slow is declared before sym_fail on purpose. The native index
            // rebuild enqueues work items in partition-major, column-index order
            // behind a single atomic cursor, so item 0 is sym_slow on the first
            // partition. A worker grabs and opens it before any sym_fail item can
            // trip the abort latch, guaranteeing at least one sym_slow openRO
            // starts regardless of pool size or scheduling. The reverse order
            // makes sym_fail item 0, which trips the latch almost instantly and
            // lets siblings bail before pulling a sym_slow item -- the flake this
            // ordering removes.
            execute("""
                    CREATE TABLE t_fail (
                        val DOUBLE,
                        sym_slow SYMBOL INDEX,
                        sym_fail SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_fail VALUES
                    (1.0, 'X', 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'Y', 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'X', 'A', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("""
                    CREATE TABLE t_next (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_next VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-02T00:00:00.000000Z')
                    """);

            sink.clear();
            printSql("SELECT count() FROM t_next WHERE sym = 'A'");
            final String expectedNextCount = sink.toString();

            TableToken failToken = engine.verifyTableName("t_fail");
            TableToken nextToken = engine.verifyTableName("t_next");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File failPartDir = findNativePartitionDir(new File(dbRoot, failToken.getDirName()), "2024-01-01", "sym_fail.d");

            engine.clear();

            // Delete sym_fail's data file from the first partition: its bitmap
            // index rebuild task fails on opening the .d file. sym_slow's tasks
            // are dispatched ahead of it and held up in the slow openRO below, so
            // at least one is in flight when sym_fail trips the abort latch.
            Assert.assertTrue("failed to delete sym_fail.d", new File(failPartDir, "sym_fail.d").delete());

            final AtomicInteger slowOpensStarted = new AtomicInteger();
            final AtomicInteger slowOpensFinished = new AtomicInteger();
            final FilesFacade slowFf = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, "sym_slow.d")) {
                        slowOpensStarted.incrementAndGet();
                        Os.sleep(300);
                        long fd = super.openRO(name);
                        slowOpensFinished.incrementAndGet();
                        return fd;
                    }
                    if (Utf8s.endsWithAscii(name, "sym_fail.d")) {
                        // Let sym_fail's bitmap rebuild fail only once a
                        // sym_slow rebuild task is in flight, so the drain has a
                        // genuine in-flight task to await. Without this gate the
                        // failure can be rethrown before any sym_slow task even
                        // starts (it then short-circuits at its top-of-task
                        // abort check), which left the finished > 0 assertion
                        // racing the scheduler. The wait is bounded so a small
                        // recovery pool cannot hang the test; super.openRO then
                        // returns -1 for the deleted file and the rebuild fails.
                        for (int i = 0; i < 5_000 && slowOpensStarted.get() == 0; i++) {
                            Os.sleep(1);
                        }
                    }
                    return super.openRO(name);
                }
            };
            CairoConfiguration wrappedConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return slowFf;
                }
            };

            try (TableSnapshotRestore restoreAgent = new TableSnapshotRestore(wrappedConfig)) {
                try (Path tablePath = new Path().of(dbRoot).concat(failToken).slash()) {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                    Assert.fail("should have thrown CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "error in parallel task");
                    // The task's exception must not be attached as the cause:
                    // it is the worker's thread-local-reused CairoException
                    // (overwritable while the drain completes), and initCause()
                    // on the rethrown thread-local instance succeeds only once
                    // per thread, so the next failed table would hit
                    // IllegalStateException instead of a CairoException.
                    Assert.assertNull("parallel task failure must not retain the reused cause", e.getCause());
                    // The sym_fail.d gate guarantees at least one sym_slow task
                    // was in flight when the failure fired, so the drain must
                    // have let it finish: started == finished proves no
                    // abandon-on-first-failure, and finished > 0 proves the
                    // drain actually waited for the in-flight task rather than
                    // rethrowing past it.
                    final int started = slowOpensStarted.get();
                    final int finished = slowOpensFinished.get();
                    Assert.assertEquals(
                            "rebuildTableFiles threw with parallel tasks still in flight [started=" + started + ", finished=" + finished + ']',
                            started,
                            finished
                    );
                    Assert.assertTrue("no sym_slow rebuild task completed before the failure was rethrown", finished > 0);
                }

                AtomicInteger nextSymbolFiles = new AtomicInteger();
                try (Path tablePath = new Path().of(dbRoot).concat(nextToken).slash()) {
                    restoreAgent.rebuildTableFiles(tablePath, nextSymbolFiles, true);
                }
                Assert.assertEquals("symbol rebuild tasks of the next table did not run", 1, nextSymbolFiles.get());
            }

            assertQuery("SELECT count() FROM t_next WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedNextCount);
        });
    }

    @Test
    public void testCheckpointRestoreCompletesWhereSyncIsUnavailable() throws Exception {
        // Windows has no sync(2), and its Files.sync() always returns -1. This suite does not run on Windows,
        // so the facade plays that platform. Restore must complete and consume the trigger: treating the
        // missing primitive as a failed flush halts the server, and the trigger it keeps repeats that on
        // every start.
        assertMemoryLeak(() -> {
            createTableWithRowsAfterCheckpoint("t");

            engine.clear();
            createTriggerFile();
            testFilesFacade.isWindowsSyncSimulated = true;
            try {
                engine.checkpointRecover();
            } finally {
                testFilesFacade.isWindowsSyncSimulated = false;
                // A regression poisons the shared engine; keep the failure in this test.
                engine.resetDurabilityFailure();
            }

            Assert.assertFalse("restore must consume the trigger", testFilesFacade.exists(triggerFilePath.$()));
            Assert.assertFalse("restore must remove the checkpoint", testFilesFacade.exists(path.trimTo(rootLen).$()));
            assertQuery("select count() from t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n3\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreFailsAndKeepsTriggerOnSyncfsError() throws Exception {
        // A restore whose flush fails has not reached the device. Recovery must fail loudly and keep the
        // trigger and the checkpoint, so that the next start restores again instead of trusting the files.
        assertMemoryLeak(() -> {
            createTableWithRowsAfterCheckpoint("t");

            engine.clear();
            createTriggerFile();
            testFilesFacade.isSyncfsForced = true;
            try {
                testFilesFacade.errorOnSyncfs = true;
                try {
                    engine.checkpointRecover();
                    Assert.fail("a failed flush of the restored files must fail recovery");
                } catch (CairoException | CairoError e) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(e));
                    TestUtils.assertContains(e.getMessage(), "could not syncfs");
                    // The engine stops only in a mode that promises durability; elsewhere the restore fails alone.
                    final boolean durable = CommitMode.isPowerLossDurable(engine.getConfiguration().getCommitMode());
                    Assert.assertEquals(durable, e instanceof CairoError);
                    Assert.assertEquals(durable, engine.isDurabilityFailed());
                } finally {
                    testFilesFacade.errorOnSyncfs = false;
                    engine.resetDurabilityFailure();
                }
                Assert.assertTrue("the trigger must survive a failed flush", testFilesFacade.exists(triggerFilePath.$()));
                Assert.assertTrue("the checkpoint must survive a failed flush", testFilesFacade.exists(path.trimTo(rootLen).$()));

                // The next start repeats the restore and completes it.
                engine.clear();
                engine.checkpointRecover();
            } finally {
                testFilesFacade.isSyncfsForced = false;
            }

            Assert.assertFalse(testFilesFacade.exists(triggerFilePath.$()));
            assertQuery("select count() from t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n3\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreFlushesEachVolumeOnce() throws Exception {
        assertCheckpointRestoreFlushesEachVolumeOnce(false);
    }

    @Test
    public void testCheckpointRestoreFlushesEachVolumeOnceWhenEntryTypesAreUnknown() throws Exception {
        // A file system that reports no entry types (XFS without ftype, some FUSE and network file systems) lists
        // the soft link of a table IN VOLUME as unknown: the flush has to ask, or it flushes no volume.
        assertCheckpointRestoreFlushesEachVolumeOnce(true);
    }

    private void assertCheckpointCutsMatViewIntervalsAtTruncate(boolean hasRowAfterTruncate) throws Exception {
        execute("create table base_price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
        execute("create materialized view price_1h refresh manual as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY");
        execute("insert into base_price values ('BTC', 100.0, '2024-01-01T00:00:00.000000Z')");
        drainWalQueue();
        execute("refresh materialized view price_1h incremental");
        drainWalAndMatViewQueues();

        final TableToken baseTableToken = engine.verifyTableName("base_price");
        final TableToken matViewToken = engine.verifyTableName("price_1h");

        // The view caches the interval of a row written before the truncate.
        execute("insert into base_price values ('BTC', 200.0, '2024-01-01T01:00:00.000000Z')");
        drainWalQueue();
        engine.getMatViewStateStore().enqueueUpdateRefreshIntervals(matViewToken);
        drainWalAndMatViewQueues();
        Assert.assertEquals(2, engine.getMatViewStateStore().getViewState(matViewToken).getRefreshIntervals().size());

        // A row before the truncate that the cache has not seen, the truncate and, optionally, a row after it.
        execute("insert into base_price values ('BTC', 250.0, '2024-01-01T01:30:00.000000Z')");
        execute("truncate table base_price");
        if (hasRowAfterTruncate) {
            execute("insert into base_price values ('BTC', 300.0, '2024-01-01T02:00:00.000000Z')");
        }
        drainWalQueue();
        final long seqTxnAfterTruncate = engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getSeqTxn();

        engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);

        try (
                Path checkpointPath = new Path();
                io.questdb.cairo.file.BlockFileReader reader = new io.questdb.cairo.file.BlockFileReader(configuration)
        ) {
            checkpointPath.of(configuration.getCheckpointRoot())
                    .concat(configuration.getDbDirectory())
                    .concat(matViewToken)
                    .concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
            reader.of(checkpointPath.$());
            final io.questdb.cairo.mv.MatViewStateReader stateReader = new io.questdb.cairo.mv.MatViewStateReader();
            stateReader.of(reader, matViewToken);

            Assert.assertFalse(stateReader.isInvalid());
            Assert.assertEquals(seqTxnAfterTruncate, stateReader.getRefreshIntervalsBaseTxn());
            if (hasRowAfterTruncate) {
                final long afterTruncateTs = MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z");
                Assert.assertEquals(2, stateReader.getRefreshIntervals().size());
                Assert.assertEquals(afterTruncateTs, stateReader.getRefreshIntervals().getQuick(0));
                Assert.assertEquals(afterTruncateTs, stateReader.getRefreshIntervals().getQuick(1));
            } else {
                Assert.assertEquals(0, stateReader.getRefreshIntervals().size());
            }
        }

        execute("checkpoint release");
    }

    // A table created IN VOLUME lives on another filesystem behind a soft link, so flushing the database root's
    // filesystem does not cover it. Two tables share one volume, and so one flush.
    private void assertCheckpointRestoreFlushesEachVolumeOnce(boolean isEntryTypeUnknown) throws Exception {
        assertMemoryLeak(() -> {
            final File volume = temp.newFolder(isEntryTypeUnknown ? "checkpoint_volume_unknown_types" : "checkpoint_volume");
            final String volumeAlias = "checkpoint_vol";
            try (Path p = new Path()) {
                configuration.getVolumeDefinitions().of(volumeAlias + "->" + volume.getAbsolutePath(), p, root);
            }
            try {
                for (String tableName : new String[]{"v1", "v2"}) {
                    execute("create table " + tableName + " (x long, ts timestamp) timestamp(ts) partition by day bypass wal in volume '" + volumeAlias + "'");
                    execute("insert into " + tableName + " select x, x::timestamp from long_sequence(3)");
                }
                execute("checkpoint create");
                execute("insert into v1 select x + 3, (x + 3)::timestamp from long_sequence(2)");

                engine.clear();
                createTriggerFile();
                testFilesFacade.isSyncfsForced = true;
                testFilesFacade.isEntryTypeUnknown = isEntryTypeUnknown;
                testFilesFacade.unknownTypes = 0;
                try {
                    engine.checkpointRecover();
                } finally {
                    testFilesFacade.isSyncfsForced = false;
                    testFilesFacade.isEntryTypeUnknown = false;
                }
                if (isEntryTypeUnknown) {
                    Assert.assertTrue("the volume flush must list entries of unknown type", testFilesFacade.unknownTypes > 0);
                }

                final String volumePath = volume.getCanonicalPath();
                final String dbRootPath = new File(configuration.getDbRoot().toString()).getCanonicalPath();
                int volumeFlushes = 0;
                int dbRootFlushes = 0;
                for (int i = 0, n = testFilesFacade.syncfsDirs.size(); i < n; i++) {
                    final String dir = new File(testFilesFacade.syncfsDirs.getQuick(i)).getCanonicalPath();
                    if (dir.equals(volumePath)) {
                        volumeFlushes++;
                    } else if (dir.equals(dbRootPath)) {
                        dbRootFlushes++;
                    }
                }
                Assert.assertEquals("flushed dirs: " + testFilesFacade.syncfsDirs, 1, volumeFlushes);
                Assert.assertEquals("flushed dirs: " + testFilesFacade.syncfsDirs, 1, dbRootFlushes);
                assertQuery("select count() from v1")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n3\n");
                engine.checkpointRelease();
            } finally {
                configuration.getVolumeDefinitions().clear();
            }
        });
    }

    @Test
    public void testCheckpointRestoreFailsOnMissingParquetFile() throws Exception {
        // When both _pm and data.parquet are missing, rebuildTableFiles()
        // should throw CairoException from generateMissingParquetMetaFiles().
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            // Ensure both sidecar and data files are absent.
            new File(partDir, "_pm").delete();
            Assert.assertTrue("failed to delete data.parquet", new File(partDir, "data.parquet").delete());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                    Assert.fail("should have thrown CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot read size of restored parquet file");
                    // The diagnostic must name the failing partition, not just the table root.
                    TestUtils.assertContains(e.getFlyweightMessage(), partDir.getName());
                }
            }
        });
    }

    @Test
    public void testCheckpointRestoreFailsOnMissingParquetFileWithPmPresent() throws Exception {
        // A parquet partition with no data.parquet must fail the restore even
        // when the _pm sidecar exists: an existing _pm used to short-circuit
        // the partition before any validation, so the missing file surfaced
        // only at query time instead of failing the restore.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            Assert.assertTrue("failed to delete data.parquet", new File(partDir, "data.parquet").delete());
            Assert.assertTrue("_pm must exist for this scenario", new File(partDir, "_pm").exists());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                    Assert.fail("should have thrown CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot read size of restored parquet file");
                    // The diagnostic must name the failing partition, not just the table root.
                    TestUtils.assertContains(e.getFlyweightMessage(), partDir.getName());
                }
            }
        });
    }

    @Test
    public void testCheckpointRestoreFailsWhenCannotCreatePmFile() throws Exception {
        // When data.parquet opens fine but _pm cannot be created,
        // rebuildTableFiles() should throw and properly close the parquet fd.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            // Ensure _pm is absent but data.parquet remains.
            new File(partDir, "_pm").delete();
            Assert.assertFalse("_pm still exists", new File(partDir, "_pm").exists());
            Assert.assertTrue("data.parquet must exist", new File(partDir, "data.parquet").exists());

            CairoConfiguration wrappedConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return new TestFilesFacadeImpl() {
                        @Override
                        public long openRW(LPSZ name, int opts) {
                            if (Utf8s.endsWithAscii(name, "_pm")) {
                                return -1;
                            }
                            return super.openRW(name, opts);
                        }
                    };
                }
            };

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(wrappedConfig)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                    Assert.fail("should have thrown CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot create _pm file");
                    // The diagnostic must name the failing partition, not just the table root.
                    TestUtils.assertContains(e.getFlyweightMessage(), partDir.getName());
                }
            }
        });
    }

    @Test
    public void testCheckpointRestoreGeneratesMissingParquetMetaFile() throws Exception {
        // Exercises the _pm regeneration path in generateMissingParquetMetaFiles():
        // convert a partition to parquet, delete _pm, call rebuildTableFiles(),
        // verify _pm was regenerated and the table remains readable.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T06:00:00.000000Z'),
                    (3.0, 'A', '2024-01-01T12:00:00.000000Z'),
                    (4.0, 'B', '2024-01-01T18:00:00.000000Z'),
                    (5.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);

            sink.clear();
            printSql("SELECT count() FROM t WHERE sym = 'A'");
            final String expectedCount = sink.toString();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            File parquetMetaFile = new File(partDir, "_pm");
            Assert.assertTrue("failed to delete _pm", parquetMetaFile.delete());
            Assert.assertFalse("_pm still exists after delete", parquetMetaFile.exists());
            Assert.assertTrue("data.parquet missing", new File(partDir, "data.parquet").exists());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            Assert.assertTrue("_pm not regenerated", parquetMetaFile.exists());
            Assert.assertTrue("_pm is empty", parquetMetaFile.length() > 0);
            assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedCount);
        });
    }

    @Test
    public void testCheckpointRestoreKeepsTableActiveOnShorterInPlaceParquetUpdate() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 200);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT dateadd('s', x::int, '2024-01-01T00:00:00')::timestamp, rnd_symbol('a', 'b', 'c'), x FROM long_sequence(2000)");
            execute("INSERT INTO t VALUES ('2024-01-02T00:00:01', 'a', 1)");
            drainWalQueue();
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("t");
            final String dbRoot = engine.getConfiguration().getDbRoot();
            final File partDir = findParquetPartitionDir(new File(dbRoot, tableToken.getDirName()), "2024-01-01");
            engine.clear();

            final File dataParquet = new File(partDir, "data.parquet");
            final long committedSize = dataParquet.length();
            try (java.io.FileOutputStream fos = new java.io.FileOutputStream(dataParquet, true)) {
                fos.write(new byte[1 << 20]);
            }
            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }
            Assert.assertEquals(committedSize + (1 << 20), dataParquet.length());

            execute("INSERT INTO t VALUES ('2024-01-01T00:32:30.500000Z', 'b', 42)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n2002\n");
            assertQuery("SELECT v FROM t WHERE s = 'b' AND v = 42")
                    .noLeakCheck()
                    .returns("v\n42\n");
        });
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaActiveNativePartitionWithoutCatalog() throws Exception {
        assertRestoreLeavesDeltaActivePartition(false, false, false, "[s.d, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0, ts.d, v.d]");
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaActiveNativePartitionWithoutCatalogRebuildingIndexes() throws Exception {
        assertRestoreLeavesDeltaActivePartition(false, false, true, "[s.d, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0, ts.d, v.d]");
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaActiveParquetPartitionWithoutCatalog() throws Exception {
        assertRestoreLeavesDeltaActivePartition(true, false, false, "[_pm, data.parquet, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0]");
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaActiveParquetPartitionWithoutCatalogRebuildingIndexes() throws Exception {
        assertRestoreLeavesDeltaActivePartition(true, false, true, "[_pm, data.parquet, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0]");
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaPartitionWithRetiredNativeBase() throws Exception {
        assertRestoreLeavesDeltaActivePartition(false, true, false, "[s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0, ts.d, v.d]");
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaPartitionWithRetiredNativeBaseRebuildingIndexes() throws Exception {
        assertRestoreLeavesDeltaActivePartition(false, true, true, "[s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0, ts.d, v.d]");
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaPartitionWithRetiredParquetBase() throws Exception {
        assertRestoreLeavesDeltaActivePartition(true, true, false, "[_pm, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0]");
    }

    @Test
    public void testCheckpointRestoreLeavesDeltaPartitionWithRetiredParquetBaseRebuildingIndexes() throws Exception {
        assertRestoreLeavesDeltaActivePartition(true, true, true, "[_pm, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0]");
    }

    @Test
    public void testCheckpointRestoreLeavesRemoteParquetPartition() throws Exception {
        assertRestoreLeavesCatalogOwnedPartition(true, false, false, true, "[_pm, data.parquet, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0]");
    }

    @Test
    public void testCheckpointRestoreLeavesRemoteParquetPartitionRebuildingIndexes() throws Exception {
        assertRestoreLeavesCatalogOwnedPartition(true, false, true, true, "[_pm, data.parquet, s.pc0.0.0, s.pc1.0.0, s.pci, s.pv.0]");
    }

    @Test
    public void testCheckpointRestoreRebuiltPmClearsSealStampAndRemote() throws Exception {
        // A _pm rebuilt from data.parquet takes the footer's stamp, not the one a seal wrote or an
        // upload keyed, so the restore clears both marks: the partition falls back to released
        // behaviour and uploads or dedups again. A partition whose _pm survives keeps them.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1.0, '2024-01-01T00:00:00.000000Z'),
                    (2.0, '2024-01-02T00:00:00.000000Z'),
                    (3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            try (TableWriter writer = getWriter("t")) {
                for (int i = 0; i < 2; i++) {
                    writer.getTxWriter().setPartitionSealStamped(i, true);
                    writer.getTxWriter().setPartitionRemote(i, true);
                }
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            final TableToken tableToken = engine.verifyTableName("t");
            final String dbRoot = engine.getConfiguration().getDbRoot();
            final File partDir = findParquetPartitionDir(new File(dbRoot, tableToken.getDirName()), "2024-01-01");
            engine.clear();
            Assert.assertTrue("failed to delete _pm", new File(partDir, "_pm").delete());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }

            try (TableReader reader = engine.getReader(tableToken)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertFalse("a rebuilt _pm loses the seal stamp", tx.isPartitionSealStamped(0));
                Assert.assertFalse("and the upload", tx.isPartitionRemote(0));
                Assert.assertTrue("an untouched _pm keeps the seal stamp", tx.isPartitionSealStamped(1));
                Assert.assertTrue(tx.isPartitionRemote(1));
            }
            assertQuery("SELECT count() FROM t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsBitmapIndexesAcrossParquetPartitionsReusingWorkerScratch() throws Exception {
        // Regression guard for cross-partition reuse of the per-worker parquet
        // scratch (metaReader / decoder / RowGroupBuffers / parquetColumns /
        // indexWriters) in processParquetPartitions. A worker that handles more
        // than one parquet partition reuses those native objects and relies on the
        // per-partition resets not leaking state into partition N+1.
        //
        // Pin the pool to 2 over 5 all-parquet partitions: by pigeonhole one
        // worker processes >= 3 of them, so the reuse path runs deterministically.
        // Each partition has a distinct indexed-symbol distribution, so any state
        // bleed fails a per-partition assertion below.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val LONG,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (10, 'A', '2024-01-01T00:00:00.000000Z'),
                    (11, 'B', '2024-01-01T08:00:00.000000Z'),
                    (12, 'A', '2024-01-01T16:00:00.000000Z'),
                    (20, 'A', '2024-01-02T00:00:00.000000Z'),
                    (21, 'A', '2024-01-02T08:00:00.000000Z'),
                    (22, 'A', '2024-01-02T16:00:00.000000Z'),
                    (30, 'B', '2024-01-03T00:00:00.000000Z'),
                    (31, 'C', '2024-01-03T08:00:00.000000Z'),
                    (32, 'C', '2024-01-03T16:00:00.000000Z'),
                    (40, 'C', '2024-01-04T00:00:00.000000Z'),
                    (41, 'A', '2024-01-04T08:00:00.000000Z'),
                    (42, 'B', '2024-01-04T16:00:00.000000Z'),
                    (50, 'B', '2024-01-05T00:00:00.000000Z'),
                    (51, 'B', '2024-01-05T08:00:00.000000Z'),
                    (52, 'C', '2024-01-05T16:00:00.000000Z'),
                    (60, 'Z', '2024-01-06T00:00:00.000000Z')
                    """);

            // 2024-01-06 ('Z') stays a native, active partition (CONVERT TO
            // PARQUET cannot target it); its distinct symbol keeps the A/B/C
            // counts unaffected. The 5 prior days convert to parquet.
            final String[] days = {"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"};
            for (String day : days) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '" + day + "'");
            }

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());

            // Release readers/writers: rebuildTableFiles targets on-disk files as
            // during checkpoint recovery after a restart.
            engine.clear();

            // Delete the bitmap index sidecars from every parquet partition so the
            // rebuild has to recreate all of them.
            File[] partDirs = new File[days.length];
            for (int i = 0; i < days.length; i++) {
                File partDir = findParquetPartitionDir(tableDir, days[i]);
                partDirs[i] = partDir;
                deleteFilesWithPrefix(partDir, "sym.k");
                deleteFilesWithPrefix(partDir, "sym.v");
            }

            // Pin the recovery pool to 2 workers. The config is built once, so
            // wrap it and override the two threadpool getters
            // (threadCount = max(2, min(2, cpus)) = 2) rather than setProperty.
            CairoConfiguration pinnedPoolConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public int getCheckpointRecoveryThreadpoolMax() {
                    return 2;
                }

                @Override
                public int getCheckpointRecoveryThreadpoolMin() {
                    return 2;
                }
            };

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(pinnedPoolConfig)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            // Every parquet partition must have had its bitmap index rebuilt.
            for (int i = 0; i < partDirs.length; i++) {
                File[] keyFiles = partDirs[i].listFiles((_, name) -> name.startsWith("sym.k"));
                Assert.assertNotNull("sym.k not rebuilt for " + days[i], keyFiles);
                Assert.assertTrue("sym.k not rebuilt for " + days[i], keyFiles.length > 0);
                File[] valFiles = partDirs[i].listFiles((_, name) -> name.startsWith("sym.v"));
                Assert.assertNotNull("sym.v not rebuilt for " + days[i], valFiles);
                Assert.assertTrue("sym.v not rebuilt for " + days[i], valFiles.length > 0);
            }

            // Per-partition, per-symbol indexed counts (distinct per partition, so
            // any scratch-reuse leak corrupts at least one). sym == literal is
            // served by the rebuilt bitmap index.
            assertIndexedSymCount("sym = 'A' AND ts IN '2024-01-01'", 2);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-01'", 1);
            assertIndexedSymCount("sym = 'C' AND ts IN '2024-01-01'", 0);
            assertIndexedSymCount("sym = 'A' AND ts IN '2024-01-02'", 3);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-02'", 0);
            assertIndexedSymCount("sym = 'C' AND ts IN '2024-01-02'", 0);
            assertIndexedSymCount("sym = 'A' AND ts IN '2024-01-03'", 0);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-03'", 1);
            assertIndexedSymCount("sym = 'C' AND ts IN '2024-01-03'", 2);
            assertIndexedSymCount("sym = 'A' AND ts IN '2024-01-04'", 1);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-04'", 1);
            assertIndexedSymCount("sym = 'C' AND ts IN '2024-01-04'", 1);
            assertIndexedSymCount("sym = 'A' AND ts IN '2024-01-05'", 0);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-05'", 2);
            assertIndexedSymCount("sym = 'C' AND ts IN '2024-01-05'", 1);

            // Global per-symbol totals across all rebuilt partitions.
            assertIndexedSymCount("sym = 'A'", 6);
            assertIndexedSymCount("sym = 'B'", 5);
            assertIndexedSymCount("sym = 'C'", 4);

            // Row-level checks: the index must resolve to the right rows, not just
            // the right count.
            assertQuery("SELECT val FROM t WHERE sym = 'A' AND ts IN '2024-01-01' ORDER BY val")
                    .noLeakCheck()
                    .returns("val\n10\n12\n");
            assertQuery("SELECT val FROM t WHERE sym = 'C' AND ts IN '2024-01-03' ORDER BY val")
                    .noLeakCheck()
                    .returns("val\n31\n32\n");
        });
    }

    @Test
    public void testCheckpointRestoreRegeneratesPmThenReusesWorkerScratchOnNextParquetPartition() throws Exception {
        // Gap guard for the riskiest reuse interaction: a worker that takes the
        // _pm regenerate branch in mapResolvableParquetMeta (clear + munmap
        // mid-method, removeQuiet, regenerate, fresh openAndMapRO) and THEN reuses
        // the same metaReader/decoder/buffers scratch on another partition. With
        // rebuild enabled the regenerate path is immediately followed by a full
        // decode + index, so any state left dangling corrupts the next index.
        //
        // Every _pm is torn to force the regenerate arm; pin the pool to 2 over 5
        // parquet partitions so one worker handles >= 3, guaranteeing
        // regenerate -> reuse cycling. Distinct A/B/C distributions catch any bleed.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val LONG,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (10, 'A', '2024-01-01T00:00:00.000000Z'),
                    (11, 'B', '2024-01-01T08:00:00.000000Z'),
                    (12, 'A', '2024-01-01T16:00:00.000000Z'),
                    (20, 'A', '2024-01-02T00:00:00.000000Z'),
                    (21, 'A', '2024-01-02T08:00:00.000000Z'),
                    (22, 'A', '2024-01-02T16:00:00.000000Z'),
                    (30, 'B', '2024-01-03T00:00:00.000000Z'),
                    (31, 'C', '2024-01-03T08:00:00.000000Z'),
                    (32, 'C', '2024-01-03T16:00:00.000000Z'),
                    (40, 'C', '2024-01-04T00:00:00.000000Z'),
                    (41, 'A', '2024-01-04T08:00:00.000000Z'),
                    (42, 'B', '2024-01-04T16:00:00.000000Z'),
                    (50, 'B', '2024-01-05T00:00:00.000000Z'),
                    (51, 'B', '2024-01-05T08:00:00.000000Z'),
                    (52, 'C', '2024-01-05T16:00:00.000000Z'),
                    (60, 'Z', '2024-01-06T00:00:00.000000Z')
                    """);

            // 2024-01-06 ('Z') stays a native, active partition; the five prior
            // days all convert to parquet.
            final String[] days = {"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"};
            for (String day : days) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '" + day + "'");
            }

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File[] partDirs = new File[days.length];
            for (int i = 0; i < days.length; i++) {
                partDirs[i] = findParquetPartitionDir(tableDir, days[i]);
            }

            engine.clear();

            // Tear every _pm (header over-claims the size -> opening throws -> the
            // regenerate arm runs) and drop every bitmap sidecar so the rebuild
            // must recreate sym.k / sym.v.
            long[] tornPmSizes = new long[days.length];
            for (int i = 0; i < partDirs.length; i++) {
                File pm = new File(partDirs[i], "_pm");
                long pmSize = pm.length();
                Assert.assertTrue("_pm too small to truncate for " + days[i], pmSize > 16);
                tornPmSizes[i] = pmSize / 2;
                try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(pm, "rw")) {
                    raf.setLength(tornPmSizes[i]);
                }
                deleteFilesWithPrefix(partDirs[i], "sym.k");
                deleteFilesWithPrefix(partDirs[i], "sym.v");
            }

            // Pin the recovery pool to 2 workers (threadCount = max(2, min(2, cpus)) = 2).
            CairoConfiguration pinnedPoolConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public int getCheckpointRecoveryThreadpoolMax() {
                    return 2;
                }

                @Override
                public int getCheckpointRecoveryThreadpoolMin() {
                    return 2;
                }
            };

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(pinnedPoolConfig)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            // Every torn _pm regenerated (grown back past the truncated size) and
            // every bitmap sidecar recreated.
            for (int i = 0; i < partDirs.length; i++) {
                File pm = new File(partDirs[i], "_pm");
                Assert.assertTrue("_pm not regenerated for " + days[i], pm.exists() && pm.length() > tornPmSizes[i]);
                File[] keyFiles = partDirs[i].listFiles((_, name) -> name.startsWith("sym.k"));
                Assert.assertNotNull("sym.k not rebuilt for " + days[i], keyFiles);
                Assert.assertTrue("sym.k not rebuilt for " + days[i], keyFiles.length > 0);
                File[] valFiles = partDirs[i].listFiles((_, name) -> name.startsWith("sym.v"));
                Assert.assertNotNull("sym.v not rebuilt for " + days[i], valFiles);
                Assert.assertTrue("sym.v not rebuilt for " + days[i], valFiles.length > 0);
            }

            // Per-partition indexed counts (distinct per day) -- a regenerate ->
            // reuse state leak corrupts at least one.
            assertIndexedSymCount("sym = 'A' AND ts IN '2024-01-01'", 2);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-01'", 1);
            assertIndexedSymCount("sym = 'A' AND ts IN '2024-01-02'", 3);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-03'", 1);
            assertIndexedSymCount("sym = 'C' AND ts IN '2024-01-03'", 2);
            assertIndexedSymCount("sym = 'C' AND ts IN '2024-01-04'", 1);
            assertIndexedSymCount("sym = 'B' AND ts IN '2024-01-05'", 2);
            assertIndexedSymCount("sym = 'A'", 6);
            assertIndexedSymCount("sym = 'B'", 5);
            assertIndexedSymCount("sym = 'C'", 4);

            assertQuery("SELECT val FROM t WHERE sym = 'C' AND ts IN '2024-01-03' ORDER BY val")
                    .noLeakCheck()
                    .returns("val\n31\n32\n");
        });
    }

    @Test
    public void testCheckpointRestoreReusesWorkerScratchAcrossParquetPartitionsWithoutIndexRebuild() throws Exception {
        // Gap guard for the OSS checkpoint-recovery default (rebuild disabled):
        // processParquetPartition takes the early-out right after
        // mapResolvableParquetMeta, so metaReader is the only scratch reused
        // across partitions. A worker handling more than one partition re-binds it
        // (map -> validate -> clear -> munmap) per partition; a leak would defer a
        // corrupt sidecar to query time. _pm validation is the only restore-time
        // protection here, so one sidecar is torn to force the regenerate branch.
        //
        // Pin the pool to 2 over 3 parquet partitions so one worker processes
        // >= 2, exercising the reuse path on the rebuild=false branch.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z'),
                    (4.0, 'B', '2024-01-02T08:00:00.000000Z'),
                    (5.0, 'A', '2024-01-02T16:00:00.000000Z'),
                    (6.0, 'B', '2024-01-03T00:00:00.000000Z'),
                    (7.0, 'A', '2024-01-03T08:00:00.000000Z'),
                    (8.0, 'B', '2024-01-03T16:00:00.000000Z'),
                    (9.0, 'A', '2024-01-04T00:00:00.000000Z')
                    """);

            // sum(val) reads column data from every partition, forcing the reader
            // to open each parquet partition through its _pm sidecar; count()
            // would be answered from _txn row counts without touching _pm.
            sink.clear();
            printSql("SELECT sum(val) FROM t");
            final String expectedSum = sink.toString();

            final String[] days = {"2024-01-01", "2024-01-02", "2024-01-03"};
            for (String day : days) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '" + day + "'");
            }

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File[] partDirs = new File[days.length];
            for (int i = 0; i < days.length; i++) {
                partDirs[i] = findParquetPartitionDir(tableDir, days[i]);
            }

            engine.clear();

            // Tear partition 2's _pm to force the regenerate arm; partitions 1 and
            // 3 keep intact sidecars, so the worker mixes the fast-path and the
            // regenerate-path across reused partitions.
            File tornPm = new File(partDirs[1], "_pm");
            long tornPmSizeBefore = tornPm.length();
            Assert.assertTrue("_pm too small to truncate", tornPmSizeBefore > 16);
            try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(tornPm, "rw")) {
                raf.setLength(tornPmSizeBefore / 2);
            }

            // Pin the recovery pool to 2 workers (threadCount = max(2, min(2, cpus)) = 2).
            CairoConfiguration pinnedPoolConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public int getCheckpointRecoveryThreadpoolMax() {
                    return 2;
                }

                @Override
                public int getCheckpointRecoveryThreadpoolMin() {
                    return 2;
                }
            };

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(pinnedPoolConfig)
            ) {
                // rebuildPartitionColumnIndexes = false: the OSS recovery default.
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }

            // The torn sidecar must have been regenerated, and every sidecar must
            // be present and non-empty after a single worker validated them.
            for (int i = 0; i < partDirs.length; i++) {
                File pm = new File(partDirs[i], "_pm");
                Assert.assertTrue("_pm missing for " + days[i], pm.exists());
                Assert.assertTrue("_pm empty for " + days[i], pm.length() > 0);
            }
            Assert.assertTrue("torn _pm not regenerated", tornPm.length() > tornPmSizeBefore / 2);

            // All partitions remain readable through their sidecars; a metaReader
            // leak across the reuse boundary would surface as a resolve failure.
            assertQuery("SELECT sum(val) FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedSum);
        });
    }

    private static void deleteFilesWithPrefix(File dir, String prefix) {
        File[] files = dir.listFiles((_, name) -> name.startsWith(prefix));
        if (files != null) {
            for (File f : files) {
                Assert.assertTrue("failed to delete " + f, f.delete());
            }
        }
    }

    private void assertIndexedSymCount(String whereClause, long expected) throws Exception {
        assertQuery("SELECT count() FROM t WHERE " + whereClause)
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n" + expected + "\n");
    }

    @Test
    public void testCheckpointRestoreGeneratesMissingParquetMetaFileMultiPartition() throws Exception {
        // Two parquet partitions: delete _pm from only one. Verify the
        // missing one is regenerated and the existing one is untouched.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z'),
                    (4.0, 'B', '2024-01-02T12:00:00.000000Z'),
                    (5.0, 'A', '2024-01-03T00:00:00.000000Z')
                    """);

            sink.clear();
            printSql("SELECT count() FROM t");
            final String expectedTotal = sink.toString();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());

            File part1Dir = findParquetPartitionDir(tableDir, "2024-01-01");
            File part2Dir = findParquetPartitionDir(tableDir, "2024-01-02");

            engine.clear();

            // Delete _pm from partition 1 only.
            File pm1 = new File(part1Dir, "_pm");
            Assert.assertTrue("failed to delete _pm from part1", pm1.delete());

            // Record partition 2's _pm size to verify it is untouched.
            File pm2 = new File(part2Dir, "_pm");
            long pm2SizeBefore = pm2.length();
            Assert.assertTrue("part2 _pm should exist", pm2.exists());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            Assert.assertTrue("part1 _pm not regenerated", pm1.exists());
            Assert.assertTrue("part1 _pm is empty", pm1.length() > 0);
            Assert.assertEquals("part2 _pm was modified", pm2SizeBefore, pm2.length());
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedTotal);
        });
    }

    @Test
    public void testCheckpointRestoreIndexNonPartitioned() throws Exception {
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174000";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            final String tableName = getTestTableName();
            execute(
                    "create table " + tableName + " as (" +
                            "select rnd_symbol('A','B','C') sym1, " +
                            "rnd_symbol('X','Y','Z') sym2, " +
                            "x " +
                            "from long_sequence(1000)" +
                            "), index(sym1), index(sym2)"
            );

            // Query using indexes before checkpoint to get expected counts
            sink.clear();
            printSql("select count() from " + tableName + " where sym1 = 'A'");
            final String sym1ACountBefore = sink.toString();

            sink.clear();
            printSql("select count() from " + tableName + " where sym2 = 'X'");
            final String sym2XCountBefore = sink.toString();

            execute("checkpoint create");

            // Insert more data after checkpoint
            execute(
                    "insert into " + tableName +
                            " select rnd_symbol('A','B','C') sym1, " +
                            "rnd_symbol('X','Y','Z') sym2, " +
                            "x + 1000 " +
                            "from long_sequence(500)"
            );

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // Verify index queries return correct results (pre-checkpoint data only)
            assertQuery("select count() from " + tableName + " where sym1 = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sym1ACountBefore);
            assertQuery("select count() from " + tableName + " where sym2 = 'X'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sym2XCountBefore);

            // Verify new inserts work correctly with rebuilt indexes
            execute("insert into " + tableName + " values('A', 'X', 9999)");

            final long expectedSym1A = Long.parseLong(sym1ACountBefore.split("\n")[1].trim()) + 1;
            final long expectedSym2X = Long.parseLong(sym2XCountBefore.split("\n")[1].trim()) + 1;
            assertQuery("select count() from " + tableName + " where sym1 = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + expectedSym1A + "\n");
            assertQuery("select count() from " + tableName + " where sym2 = 'X'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + expectedSym2X + "\n");

            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreIndexWithColumnTop() throws Exception {
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174000";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            final String tableName = getTestTableName();
            // Fewer day partitions on slow CI runners; the index-rebuild assertions are computed
            // from the data, so they hold at any size.
            final int rowCount = Os.isLinux() ? 500 : 100;
            // Create table without indexed columns initially
            execute(
                    "create table " + tableName + " as (" +
                            "select x, " +
                            "timestamp_sequence(0, 100000000000) ts " +
                            "from long_sequence(" + rowCount + ")" +
                            ") timestamp(ts) PARTITION BY DAY"
            );

            // Add indexed symbol columns (creates column top)
            execute("alter table " + tableName + " add column sym1 symbol index");
            execute("alter table " + tableName + " add column sym2 symbol index");

            // Insert data with the new columns
            execute(
                    "insert into " + tableName +
                            " select x + 500, " +
                            "timestamp_sequence(50000000000000, 100000000000) ts, " +
                            "rnd_symbol('A','B','C') sym1, " +
                            "rnd_symbol('X','Y','Z') sym2 " +
                            "from long_sequence(" + rowCount + ")"
            );

            // Query using indexes before checkpoint to get expected counts
            sink.clear();
            printSql("select count() from " + tableName + " where sym1 = 'A'");
            final String sym1ACountBefore = sink.toString();

            sink.clear();
            printSql("select count() from " + tableName + " where sym2 = 'X'");
            final String sym2XCountBefore = sink.toString();

            execute("checkpoint create");

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // Verify index queries return correct results
            assertQuery("select count() from " + tableName + " where sym1 = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sym1ACountBefore);
            assertQuery("select count() from " + tableName + " where sym2 = 'X'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sym2XCountBefore);

            // Verify new inserts work correctly with rebuilt indexes
            execute("insert into " + tableName + " values(9999, now(), 'A', 'X')");

            final long expectedSym1A = Long.parseLong(sym1ACountBefore.split("\n")[1].trim()) + 1;
            final long expectedSym2X = Long.parseLong(sym2XCountBefore.split("\n")[1].trim()) + 1;
            assertQuery("select count() from " + tableName + " where sym1 = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + expectedSym1A + "\n");
            assertQuery("select count() from " + tableName + " where sym2 = 'X'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + expectedSym2X + "\n");

            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreOrphanDirRemovalFailure() throws Exception {
        final String snapshotId = "id1";
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean rmdir(Path name, boolean lazy) {
                if (Utf8s.containsAscii(name, "tiesto~")) {
                    return false;
                }
                return super.rmdir(name, lazy);
            }
        };

        assertMemoryLeak(ff, () -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            // 1. Create base table with data
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:00:00.000000Z', 'a', 10);");
            drainWalQueue();

            // 2. Checkpoint
            execute("checkpoint create");

            // 3. Drop table and create a new one after checkpoint
            execute("drop table test");
            drainWalQueue();
            drainPurgeJob();

            execute("create table tiesto (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");


            // 4. Restore from the checkpoint - rmdir for tiesto will fail but restore should complete
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            try {
                engine.checkpointRecover();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "Aborting QuestDB startup; could not remove orphan table directory, remove it manually to continue");
                TestUtils.assertContains(e.getFlyweightMessage(), "dbRoot/tiesto~");
            } finally {
                execute("checkpoint release");
            }
        });
    }

    @Test
    public void testCheckpointRecoverClearsStaleAdaptiveEpochAnchor() throws Exception {
        // Pinned rather than skipped, so it runs under every sweep: only a writer on an adaptive instance enrols
        // the restored table.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // A checkpoint restore over an existing table rewrites _txn and _cv but does not capture the save point. A
        // save point left in place would let recovery rewind the restored files to a cut of another lineage, so
        // checkpoint recover removes it. The restored table then has no save point, so it is not enrolled: the
        // restore syncs its files, and its next writer enrols it.
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:00:00.000000Z', 'a', 10);");
            drainWalQueue();

            execute("checkpoint create");

            final TableToken token = engine.getTableTokenIfExists("test");
            Assert.assertNotNull(token);

            // Fabricate a stale save point at the table root (a table that had run in adaptive commit mode). The
            // checkpoint does not carry it, so a restore-over-existing leaves it.
            fabricateStaleEpochTrio(token);
            Assert.assertTrue("precondition: fabricated epoch trio must exist", staleSavePointExists(token));

            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            try {
                engine.checkpointRecover();
            } finally {
                execute("checkpoint release");
            }

            Assert.assertFalse("checkpoint recover must remove the stale save point", staleSavePointExists(token));
            try (Path tablePath = new Path()) {
                tablePath.of(configuration.getDbRoot()).concat(token);
                Assert.assertFalse(
                        "the restored table has no save point until its next writer",
                        DurableEpochManifest.exists(ff, tablePath, tablePath.size())
                );
                assertQuery("select * from test")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tname\tval
                                2023-09-20T12:00:00.000000Z\ta\t10
                                """);

                execute("insert into test values ('2023-09-21T12:00:00.000000Z', 'b', 20);");
                drainWalQueue();
                Assert.assertTrue(
                        "the next writer enrols the restored table with a valid save point",
                        DurableEpochManifest.loadCandidates(ff, tablePath, tablePath.size(), token.getTableId()).length > 0
                );
                assertQuery("select * from test")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tname\tval
                                2023-09-20T12:00:00.000000Z\ta\t10
                                2023-09-21T12:00:00.000000Z\tb\t20
                                """);
            }
        });
    }

    // Restore resets a saved lag, and the apply job re-applies the lag's transactions from the copied WAL.
    private void assertCheckpointRestoreReappliesSavedLag(boolean negativeLagChecksum) throws Exception {
        // A merge-append table keeps no WAL lag, and the suite turns merge-append on.
        setProperty(CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        execute("create table t (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
        drainWalQueue();
        final TableToken token = engine.verifyTableName("t");
        if (negativeLagChecksum) {
            // A table with many commits: every txn from 73,046 to 145,130 has a negative empty-lag checksum.
            engine.releaseInactive();
            try (TxWriter txWriter = new TxWriter(configuration.getFilesFacade(), configuration)) {
                txWriter.ofRW(Path.getThreadLocal(configuration.getDbRoot()).concat(token).concat(TableUtils.TXN_FILE_NAME).$());
                final ObjList<SymbolCountProvider> symbolCounts = new ObjList<>();
                while (txWriter.getTxn() < 73_100) {
                    txWriter.commit(symbolCounts);
                }
            }
        }
        execute("insert into t values (1, '2022-02-24T00:00:00.000000Z')");
        execute("insert into t values (2, '2022-02-24T01:00:00.000000Z')");
        execute("insert into t values (3, '2022-02-24T02:00:00.000000Z')");
        execute("insert into t values (4, '2022-02-24T03:00:00.000000Z')");
        // Out of order: the transaction before it stays in the lag.
        execute("insert into t values (5, '2022-02-24T02:30:00.000000Z')");

        // One transaction per pass, until a pass ends with a lag saved in _txn, as the apply job leaves it when
        // its time quota runs out.
        setProperty(CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        try (ApplyWal2TableJob applyJob = createWalApplyJob()) {
            for (int i = 0; i < 20 && readSavedLagTxnCount(token, negativeLagChecksum) == 0; i++) {
                engine.getTableSequencerAPI().getTxnTracker(token).getMemPressureControl().setMaxBlockRowCount(1);
                applyJob.run();
            }
        }
        engine.releaseInactive();
        Assert.assertTrue("the checkpoint must hold a saved lag", readSavedLagTxnCount(token, negativeLagChecksum) > 0);

        execute("checkpoint create");
        engine.clear();
        createTriggerFile();
        engine.checkpointRecover();

        setProperty(CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, -1);
        drainWalQueueBounded();
        assertQuery("t")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns("""
                        x\tts
                        1\t2022-02-24T00:00:00.000000Z
                        2\t2022-02-24T01:00:00.000000Z
                        3\t2022-02-24T02:00:00.000000Z
                        5\t2022-02-24T02:30:00.000000Z
                        4\t2022-02-24T03:00:00.000000Z
                        """);
        assertQuery("select suspended, writerTxn = sequencerTxn caught_up from wal_tables() where name = 't'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("suspended\tcaught_up\nfalse\ttrue\n");
        engine.checkpointRelease();
    }

    private void fabricateStaleEpochTrio(TableToken token) {
        try (Path src = new Path(); Path dst = new Path()) {
            final String dbRoot = configuration.getDbRoot();
            final int s = src.of(dbRoot).concat(token).size();
            final int d = dst.of(dbRoot).concat(token).size();
            // A generation-one save point file; its content is irrelevant to the clear.
            Assert.assertTrue(ff.copy(
                    src.trimTo(s).concat(TableUtils.TXN_FILE_NAME).$(),
                    dst.trimTo(d).concat(DurableEpochManifest.FILE_NAME).put(".1").$()) >= 0);
        }
    }


    private int readSavedLagTxnCount(TableToken token, boolean negativeLagChecksum) {
        try (TxReader txReader = new TxReader(configuration.getFilesFacade())) {
            txReader.ofRO(Path.getThreadLocal(configuration.getDbRoot()).concat(token).concat(TableUtils.TXN_FILE_NAME).$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            Assert.assertTrue(txReader.unsafeLoadAll());
            final int emptyLagChecksum = TableUtils.calculateTxnLagChecksum(txReader.getTxn(), 0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0);
            Assert.assertEquals("txn=" + txReader.getTxn(), negativeLagChecksum, emptyLagChecksum < 0);
            return txReader.getLagTxnCount();
        }
    }

    // The fresh baseline that checkpoint recovery publishes is generation zero; generation one is the stale one.
    private boolean staleSavePointExists(TableToken token) {
        try (Path p = new Path()) {
            return ff.exists(p.of(configuration.getDbRoot()).concat(token).concat(DurableEpochManifest.FILE_NAME).put(".1").$());
        }
    }

    @Test
    public void testCheckpointRestoreReappliesSavedLag() throws Exception {
        assertMemoryLeak(() -> assertCheckpointRestoreReappliesSavedLag(false));
    }

    @Test
    public void testCheckpointRestoreReappliesSavedLagNegativeLagChecksum() throws Exception {
        assertMemoryLeak(() -> assertCheckpointRestoreReappliesSavedLag(true));
    }

    @Test
    public void testCheckpointRestoreRebuildsBitmapIndexes() throws Exception {
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174000";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            final String tableName = getTestTableName();
            // Fewer day partitions on slow CI runners (each row lands in its own daily partition);
            // the index-rebuild assertions are computed from the data, so they hold at any size.
            final int rowCount = Os.isLinux() ? 1000 : 200;
            execute(
                    "create table " + tableName + " as (" +
                            "select rnd_symbol('A','B','C') sym1, " +
                            "rnd_symbol('X','Y','Z') sym2, " +
                            "x, " +
                            "timestamp_sequence(0, 100000000000) ts " +
                            "from long_sequence(" + rowCount + ")" +
                            "), index(sym1), index(sym2) timestamp(ts) PARTITION BY DAY"
            );

            // Query using indexes before checkpoint to get expected counts
            sink.clear();
            printSql("select count() from " + tableName + " where sym1 = 'A'");
            final String sym1ACountBefore = sink.toString();

            sink.clear();
            printSql("select count() from " + tableName + " where sym2 = 'X'");
            final String sym2XCountBefore = sink.toString();

            execute("checkpoint create");

            // Insert more data after checkpoint
            execute(
                    "insert into " + tableName +
                            " select rnd_symbol('A','B','C') sym1, " +
                            "rnd_symbol('X','Y','Z') sym2, " +
                            "x + 1000, " +
                            "timestamp_sequence(100000000000000, 100000000000) ts " +
                            "from long_sequence(" + (rowCount / 2) + ")"
            );

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // Verify index queries return correct results (pre-checkpoint data only)
            assertQuery("select count() from " + tableName + " where sym1 = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sym1ACountBefore);
            assertQuery("select count() from " + tableName + " where sym2 = 'X'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sym2XCountBefore);

            // Verify new inserts work correctly with rebuilt indexes
            execute("insert into " + tableName + " values('A', 'X', 9999, now())");

            // Count should increase by 1 for both
            final long expectedSym1A = Long.parseLong(sym1ACountBefore.split("\n")[1].trim()) + 1;
            final long expectedSym2X = Long.parseLong(sym2XCountBefore.split("\n")[1].trim()) + 1;
            assertQuery("select count() from " + tableName + " where sym1 = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + expectedSym1A + "\n");
            assertQuery("select count() from " + tableName + " where sym2 = 'X'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + expectedSym2X + "\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsBitmapIndexesOnParquetAfterDropColumn() throws Exception {
        // Exercises two bugs in the parquet bitmap index rebuild during
        // checkpoint/backup recovery: (a) getIndexedParquetColumnIndex
        // comparing reader index with parquet column ID (writer index),
        // and (b) the doubled parquet path causing rebuilds to be silently
        // skipped.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        dummy DOUBLE,
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (0.0, 1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (0.0, 2.0, 'B', '2024-01-01T06:00:00.000000Z'),
                    (0.0, 3.0, 'A', '2024-01-01T12:00:00.000000Z'),
                    (0.0, 4.0, 'B', '2024-01-01T18:00:00.000000Z'),
                    (0.0, 5.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);

            execute("ALTER TABLE t DROP COLUMN dummy");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            // Find the native partition directory for the parquet partition.
            // After parquet conversion the directory has a txn suffix (e.g.
            // "2024-01-01.2"), so we locate it by prefix.
            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File[] partDirs = tableDir.listFiles((_, name) -> name.startsWith("2024-01-01"));
            Assert.assertNotNull(partDirs);
            Assert.assertTrue("partition directory not found", partDirs.length > 0);
            File partDir = partDirs[0];

            // Release all readers and writers before deleting index files
            // and rebuilding. rebuildTableFiles is designed for checkpoint
            // recovery where the engine restarts.
            engine.clear();

            // Delete any existing bitmap index files for the parquet partition
            // so we can verify the rebuild actually creates them.
            File[] oldKeyFiles = partDir.listFiles((_, name) -> name.startsWith("sym.k"));
            if (oldKeyFiles != null) {
                for (File f : oldKeyFiles) {
                    Assert.assertTrue("failed to delete " + f, f.delete());
                }
            }
            File[] oldValFiles = partDir.listFiles((_, name) -> name.startsWith("sym.v"));
            if (oldValFiles != null) {
                for (File f : oldValFiles) {
                    Assert.assertTrue("failed to delete " + f, f.delete());
                }
            }

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            // Verify the bitmap index files were actually created by the rebuild.
            // Without both fixes, the rebuild is silently skipped (path doubling
            // makes ff.exists() return false) and these files would not exist.
            File[] keyFiles = partDir.listFiles((_, name) -> name.startsWith("sym.k"));
            Assert.assertNotNull("bitmap index .k file not created for sym column", keyFiles);
            Assert.assertTrue("bitmap index .k file not created for sym column", keyFiles.length > 0);
            File[] valFiles = partDir.listFiles((_, name) -> name.startsWith("sym.v"));
            Assert.assertNotNull("bitmap index .v file not created for sym column", valFiles);
            Assert.assertTrue("bitmap index .v file not created for sym column", valFiles.length > 0);

            assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n3\n");
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsBitmapIndexesOnParquetAllNullChunk() throws Exception {
        // Red regression for the all-null chunk bug in TableSnapshotRestore.
        // When the _pm decoder fast-paths an all-null SYMBOL chunk to
        // size == 0 (per RowGroupBuffers javadoc), the bitmap rebuild loop
        // walks zero bytes and emits no entries for the NULL key. Indexed
        // WHERE sym = null on the restored parquet partition then silently
        // returns no rows, even though the pre-rebuild index served the
        // same query correctly.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Entire '2024-01-01' partition has NULL symbols: the parquet
            // row group stats report null_count == num_values, triggering
            // the _pm decoder's size == 0 fast path.
            execute("""
                    INSERT INTO t VALUES
                    (null, '2024-01-01T00:00:00.000000Z'),
                    (null, '2024-01-01T06:00:00.000000Z'),
                    (null, '2024-01-01T12:00:00.000000Z'),
                    ('k1', '2024-01-05T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();

            // Release all readers and writers before rebuilding files on
            // disk; rebuildTableFiles is designed for checkpoint recovery
            // where the engine restarts, so cached readers must be released.
            engine.clear();

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            assertQuery("SELECT count() FROM t WHERE sym = null")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n3\n");
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsBitmapIndexesOnParquetMultiColumn() throws Exception {
        // Reproduces the enterprise backup test setup: 9 columns with an
        // indexed SYMBOL, convert a partition to parquet, then rebuild.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x AS c1,
                            rnd_symbol('AB', 'BC', 'CD') c2,
                            timestamp_sequence('2022-02-24', 1_000_000) ts,
                            rnd_symbol('DE', null, 'EF', 'FG') sym2,
                            x::INT c3,
                            rnd_bin() c4,
                            to_long128(3 * x, 6 * x) c5,
                            rnd_str('a', 'bdece', null, ' asdflakji idid', 'dk') c6,
                            rnd_boolean() bool1
                        FROM long_sequence(1000)
                    ), INDEX(sym2) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            drainWalQueue();

            // Capture expected count before rebuild to verify bitmap index
            sink.clear();
            printSql("SELECT count() FROM t WHERE sym2 = 'DE'");
            final String sym2DECountBefore = sink.toString();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2022-02-24'");
            drainWalQueue();

            TableToken tableToken = engine.verifyTableName("t");

            // Release all readers and writers before rebuilding files on disk.
            // rebuildTableFiles is designed for checkpoint recovery where the
            // engine restarts, so cached readers must be released first.
            engine.clear();

            try (
                    Path tablePath = new Path().of(engine.getConfiguration().getDbRoot()).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            assertQuery("SELECT count() FROM t WHERE sym2 = 'DE'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sym2DECountBefore);
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsBitmapIndexesOnParquetMultiTable() throws Exception {
        // Exercises the race condition fix: without draining parallel tasks
        // between tables, a parquet bitmap rebuild task from table t1 can
        // still be running when rebuildTableFiles loads t2's metadata into
        // the shared tableMetadata/columnVersionReader objects.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t1 (
                        sym SYMBOL INDEX,
                        val DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t1 VALUES
                    ('A', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2.0, '2024-01-01T12:00:00.000000Z'),
                    ('A', 3.0, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t1 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            execute("""
                    CREATE TABLE t2 (
                        tag SYMBOL INDEX,
                        x LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    ('X', 10, '2024-02-01T00:00:00.000000Z'),
                    ('Y', 20, '2024-02-01T12:00:00.000000Z'),
                    ('X', 30, '2024-02-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t2 CONVERT PARTITION TO PARQUET LIST '2024-02-01'");

            String dbRoot = engine.getConfiguration().getDbRoot();
            TableToken token1 = engine.verifyTableName("t1");
            TableToken token2 = engine.verifyTableName("t2");

            // Release all readers and writers before rebuilding files on disk.
            engine.clear();

            // Process both tables through the same TableSnapshotRestore
            // instance — this is how DatabaseCheckpointAgent.recover() works.
            try (TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)) {
                try (Path tablePath = new Path().of(dbRoot).concat(token1).slash()) {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                }
                try (Path tablePath = new Path().of(dbRoot).concat(token2).slash()) {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                }
            }

            assertQuery("SELECT count() FROM t1 WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n2\n");
            assertQuery("SELECT count() FROM t2 WHERE tag = 'X'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n2\n");
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsIndexOverCompositePartitionExtent() throws Exception {
        // A COMPOSITE partition's column files reach E, and a merge-append relocates a live piece
        // into [liveRows, E). TableSnapshotRestore used to size its index rebuild by the LIVE row
        // count, so every row of the relocated piece got no index entry and index-driven queries
        // quietly returned a subset after a restore. The oracle is a twin table built from the same
        // statements without the index: it answers by full scan and therefore cannot be wrong.
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174003";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            // The rebuild is off by default; the defect only exists on the rebuild path.
            setProperty(PropertyKey.CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES, "true");
            // A production-sized partition pre-splits on its own at the 50MB default; shrink the
            // threshold so a fixture small enough to read still ends up composite.
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 512);
            setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);

            createCompositeIndexedDay("ci_indexed", ", INDEX(s CAPACITY 8)", true);
            createCompositeIndexedDay("ci_plain", "", true);

            // The fixture is only worth anything while the day's files really do reach past its
            // live rows - that gap is exactly what the rebuild used to leave unindexed.
            try (TableReader reader = engine.getReader(engine.verifyTableName("ci_indexed"))) {
                final long liveRows = reader.getTxFile().getPartitionSize(0);
                final long e = reader.getGeometry().getE(0);
                Assert.assertTrue("fixture needs a piece above the live rows, got E=" + e + " live=" + liveRows, e > liveRows);
            }

            // 'kz' is carried only by the two backdated strides, so every one of its rows is a
            // relocated row - a row whose file row differs from its partition row.
            final String countQuery = "SELECT count(), sum(v) FROM %s WHERE s = 'kz'";
            printSql(String.format(countQuery, "ci_plain"));
            final String expected = sink.toString();

            assertQuery(String.format(countQuery, "ci_indexed"))
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("Index forward scan")
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation    | Table      | Workers |
                            --------------------------------------------
                            |  0 | Group By     |            |       1 |
                            |* 1 | └─Index Scan | ci_indexed |       1 |
                            --------------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'kz'
                            """)
                    .returns(expected);

            execute("checkpoint create");
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();
            drainWalQueue();

            // The unindexed twin is the oracle: it never had an index to rebuild.
            assertQuery(String.format(countQuery, "ci_plain"))
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);
            assertQuery(String.format(countQuery, "ci_indexed"))
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("Index forward scan")
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation    | Table      | Workers |
                            --------------------------------------------
                            |  0 | Group By     |            |       1 |
                            |* 1 | └─Index Scan | ci_indexed |       1 |
                            --------------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'kz'
                            """)
                    .returns(expected);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreAutoSealMissingValueFile() throws Exception {
        testCheckpointRestoreAutoSealValueFile(false);
    }

    @Test
    public void testCheckpointRestoreAutoSealShortValueFile() throws Exception {
        testCheckpointRestoreAutoSealValueFile(true);
    }

    @Test
    public void testCheckpointRestorePostingIndexOpenFailureDoesNotRebuild() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING, v INT)");
            execute("INSERT INTO t VALUES ('a', 1), (null, 2)");
            final TableToken token = engine.verifyTableName("t");
            engine.clear();
            final AtomicInteger removedIndexFiles = new AtomicInteger();
            final FilesFacade failingFacade = new TestFilesFacadeImpl() {
                // Restore reads the chain head before it opens the writer; fail both opens
                @Override
                public long openRO(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, "s.pk")) {
                        return -1;
                    }
                    return super.openRO(name);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, "s.pk")) {
                        return -1;
                    }
                    return super.openRW(name, opts);
                }

                @Override
                public boolean removeQuiet(LPSZ name) {
                    if (Utf8s.containsAscii(name, "s.p")) {
                        removedIndexFiles.incrementAndGet();
                    }
                    return super.removeQuiet(name);
                }
            };
            final CairoConfiguration wrappedConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return failingFacade;
                }
            };
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(wrappedConfig)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
                    Assert.fail("expected posting index open failure");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open read-write");
                    TestUtils.assertContains(e.getFlyweightMessage(), "s.pk");
                }
            }
            Assert.assertEquals("an unrelated I/O error must not trigger a destructive rebuild", 0, removedIndexFiles.get());
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess().expectSize().returns("count\tsum\n1\t1\n");
            execute("INSERT INTO t VALUES ('a', 3)");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess().expectSize().returns("count\tsum\n2\t4\n");
        });
    }

    @Test
    public void testCheckpointRestoreDropsPostingIndexGenerationNewerThanCheckpoint() throws Exception {
        // A small commit appends a generation to the head entry instead of a new entry. A commit after the
        // checkpoint leaves a head whose own txn is old and whose last generation is newer than the checkpoint.
        // Restore must drop that generation, though the head entry itself is old enough to keep.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "checkpoint");
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            for (int i = 1; i <= 3; i++) {
                execute("INSERT INTO t VALUES ('a', " + i + ", '2024-01-01'::TIMESTAMP + " + i + ")");
                drainWalQueue();
            }
            final File keyFile = new File(new File(new File(configuration.getDbRoot(), token.getDirName()), "2024-01-01"), "s.pk");
            execute("CHECKPOINT CREATE");
            final long[] checkpointHead = readPostingHead(keyFile);
            execute("INSERT INTO t VALUES ('a', 4, '2024-01-01'::TIMESTAMP + 4)");
            drainWalQueue();
            engine.clear();
            final long[] liveHead = readPostingHead(keyFile);
            // The commit extended the head: same entry, one more generation
            Assert.assertEquals(checkpointHead[0], liveHead[0]);
            Assert.assertEquals(checkpointHead[1] + 1, liveHead[1]);
            Assert.assertTrue(liveHead[2] > checkpointHead[2]);

            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "restored");
            engine.checkpointRecover();
            Assert.assertArrayEquals(checkpointHead, readPostingHead(keyFile));

            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Index forward scan on: s")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Frame Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - filter: s = 'a'
                                  selectivity: at least 3 of 3 sampled rows, threshold 1/4
                            """)
                    .returns("count\tsum\n3\t6\n");
            execute("INSERT INTO t VALUES ('b', 5, '2024-01-01'::TIMESTAMP + 5)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess().expectSize().returns("count\tsum\n3\t6\n");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'b'")
                    .noRandomAccess().expectSize().returns("count\tsum\n1\t5\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreDoesNotOpenUnchangedPostingIndexesForWriting() throws Exception {
        // Opening a writer per POSTING index per partition made restore time grow with partitions times
        // columns. An index with nothing newer than the checkpoint needs only a read of its head.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING INCLUDE(v), q SYMBOL INDEX TYPE POSTING, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 'x', 1, '2024-01-01'),
                    ('b', 'y', 2, '2024-01-01T01:00:00'),
                    ('a', null, 3, '2024-01-02'),
                    (null, 'x', 4, '2024-01-03')
                    """);
            execute("INSERT INTO t VALUES ('a', 'y', 5, '2024-01-03T01:00:00')");
            final TableToken token = engine.verifyTableName("t");
            engine.clear();
            final AtomicInteger keyFileWriteOpens = new AtomicInteger();
            final AtomicInteger keyFileReadOpens = new AtomicInteger();
            final FilesFacade countingFacade = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (Utf8s.containsAscii(name, ".pk")) {
                        keyFileReadOpens.incrementAndGet();
                    }
                    return super.openRO(name);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.containsAscii(name, ".pk")) {
                        keyFileWriteOpens.incrementAndGet();
                    }
                    return super.openRW(name, opts);
                }
            };
            final CairoConfiguration countingConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return countingFacade;
                }
            };
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(countingConfig)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            Assert.assertEquals(0, keyFileWriteOpens.get());
            // 3 partitions x 2 columns
            Assert.assertEquals(6, keyFileReadOpens.get());
            assertQuery("SELECT v FROM t WHERE s = 'a'").noRandomAccess().expectSize().returns("v\n1\n3\n5\n");
            assertQuery("SELECT v FROM t WHERE q = 'y'").returns("v\n2\n5\n");
            execute("INSERT INTO t VALUES ('a', 'y', 6, '2024-01-03T02:00:00')");
            assertQuery("SELECT v FROM t WHERE s = 'a' AND q = 'y'").returns("v\n5\n6\n");
        });
    }

    @Test
    public void testCheckpointRestoreDoesNotReadGeometryOfCompositePartitionForColumnTopBelowLiveRows() throws Exception {
        // A column that starts below the live rows of a partition has rows there whatever the geometry says. The
        // restore reads the geometry of a COMPOSITE partition only for a column at or past its live rows: a read per
        // partition and POSTING column would make restore time grow with both.
        assertMemoryLeak(() -> {
            createCompositeIndexedDay("t", ", INDEX(s TYPE POSTING)", false);
            final TableToken token = engine.verifyTableName("t");
            try (TableReader reader = engine.getReader(token)) {
                final TxReader txFile = reader.getTxFile();
                final TableReaderMetadata metadata = reader.getMetadata();
                final long columnTopOfS = reader.getColumnVersionReader().getColumnTop(
                        txFile.getPartitionTimestampByIndex(0),
                        metadata.getWriterIndex(metadata.getColumnIndex("s"))
                );
                Assert.assertTrue(txFile.isPartitionComposite(0));
                Assert.assertEquals("setup: s must start at the first row of the day", 0, columnTopOfS);
            }
            engine.clear();
            final AtomicInteger geometryReadOpens = new AtomicInteger();
            final AtomicInteger keyFileReadOpens = new AtomicInteger();
            final FilesFacade countingFacade = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (Utf8s.containsAscii(name, Files.SEPARATOR + "_geometry")) {
                        geometryReadOpens.incrementAndGet();
                    } else if (Utf8s.containsAscii(name, Files.SEPARATOR + "s.pk")) {
                        keyFileReadOpens.incrementAndGet();
                    }
                    return super.openRO(name);
                }
            };
            final CairoConfiguration countingConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return countingFacade;
                }
            };
            restoreTableFiles(countingConfig, token);
            // The restore read the head of the index of s in the day, and nothing of the day's geometry
            Assert.assertEquals(1, keyFileReadOpens.get());
            Assert.assertEquals(0, geometryReadOpens.get());
            // v 800001..800010 and 810001..810010
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'kz'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Index forward scan on: s")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'kz'
                            """)
                    .returns("count\tsum\n20\t16100110\n");
        });
    }

    @Test
    public void testCheckpointRestoreFailsOnCorruptPostingKeyFile() throws Exception {
        // The head check reads what it can and leaves every unreadable .pk to the writer, which names the problem
        testCheckpointRestoreCorruptPostingKeyFile(100, "Index file too short");
        testCheckpointRestoreCorruptPostingKeyFile(-1, "Unsupported Posting index version");
    }

    @Test
    public void testCheckpointRestoreFailsToReadGeometryOfCompositePartition() throws Exception {
        // Column q starts past the live rows of the COMPOSITE day, so the restore reads the day's geometry to learn
        // whether q has file rows there. The read fails after PartitionGeometryFile allocated its buffer, so a geometry
        // left open would leak it. The repeated restore must rebuild the index the copy lost.
        assertMemoryLeak(() -> {
            createCompositeIndexedDay("t", "", false);
            execute("ALTER TABLE t ADD COLUMN q SYMBOL INDEX TYPE POSTING");
            drainWalQueue();
            insertRowsOfQ();
            final TableToken token = engine.verifyTableName("t");
            final CompositeDayLayout day = readCompositeDayLayout(token);
            assertColumnPastLiveRows(day);
            engine.clear();
            final String[] keyFiles = listFiles(day.dir(), "q.pk");
            Assert.assertEquals(1, keyFiles.length);
            Assert.assertTrue(new File(day.dir(), keyFiles[0]).delete());
            final String[] valueFiles = listFiles(day.dir(), "q.pv");
            final AtomicLong geometryFd = new AtomicLong(-1);
            final AtomicInteger failures = new AtomicInteger();
            final FilesFacade failingFacade = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    final long fd = super.openRO(name);
                    if (Utf8s.containsAscii(name, Files.SEPARATOR + "_geometry")) {
                        geometryFd.set(fd);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long size, long offset) {
                    if (fd == geometryFd.get()) {
                        failures.incrementAndGet();
                        return -1;
                    }
                    return super.read(fd, buf, size, offset);
                }
            };
            final CairoConfiguration failingConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return failingFacade;
                }
            };
            try {
                restoreTableFiles(failingConfig, token);
                Assert.fail("expected the restore to fail");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not read partition geometry header");
                TestUtils.assertContains(e.getFlyweightMessage(), "2024-01-01");
            }
            Assert.assertEquals(1, failures.get());
            // Neither a key file nor the marker of a rebuild: the restore failed before it chose what to do
            Assert.assertArrayEquals(new String[0], listFiles(day.dir(), "q.pk"));
            Assert.assertArrayEquals(valueFiles, listFiles(day.dir(), "q.pv"));

            restoreTableFiles(configuration, token);
            Assert.assertArrayEquals(keyFiles, listFiles(day.dir(), "q.pk"));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Index forward scan on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v, ts]
                              1 - keys: q = 'k'
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(ROWS_OF_K);
            execute("INSERT INTO t (v, s, ts, q) VALUES (900_010, 'k1', '2024-01-01T06:00:30', 'k')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(ROWS_OF_K + "900010\t2024-01-01T06:00:30.000000Z\n");
        });
    }

    @Test
    public void testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRows() throws Exception {
        // The first write of a column into a partition creates its .pk anew. The copy can catch it empty or before
        // its header is written, and the column has nothing to index either way.
        testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRows(0, false);
        testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRows(100, false);
        testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRows(16_384, false);
        // A readable .pk goes too, and so does the marker of an interrupted rebuild
        testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRows(-1, false);
        testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRows(-1, true);
    }

    @Test
    public void testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRowsFailsToRemoveKeyFile() throws Exception {
        testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRowsFailure(".pk", "could not remove file");
    }

    @Test
    public void testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRowsFailsToRemoveValueFile() throws Exception {
        testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRowsFailure(".pv", "could not remove posting index files of a column with no rows");
    }

    @Test
    public void testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRows() throws Exception {
        testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRows("POSTING", false);
    }

    @Test
    public void testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRowsOfOlderDay() throws Exception {
        testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRows("POSTING", true);
    }

    @Test
    public void testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRowsPostingDelta() throws Exception {
        testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRows("POSTING DELTA", false);
    }

    @Test
    public void testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRowsPostingEf() throws Exception {
        testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRows("POSTING EF", false);
    }

    @Test
    public void testCheckpointRestorePostingIndexRebuildMarkerCreateFailure() throws Exception {
        testCheckpointRestoreRepeatsInterruptedPostingIndexRebuild(false, "s.pk.rebuild", "could not create posting index rebuild marker");
    }

    @Test
    public void testCheckpointRestoreRepeatsParquetPostingIndexRebuildStoppedAtKeyFile() throws Exception {
        testCheckpointRestoreRepeatsInterruptedPostingIndexRebuild(true, "s.pk", "could not open");
    }

    @Test
    public void testCheckpointRestoreRepeatsParquetPostingIndexRebuildStoppedAtValueFile() throws Exception {
        testCheckpointRestoreRepeatsInterruptedPostingIndexRebuild(true, "s.pv.0", "could not create index");
    }

    @Test
    public void testCheckpointRestoreRepeatsPostingIndexRebuildStoppedAtColumnData() throws Exception {
        testCheckpointRestoreRepeatsInterruptedPostingIndexRebuild(false, "s.d", "could not open");
    }

    @Test
    public void testCheckpointRestoreRepeatsPostingIndexRebuildStoppedAtKeyFile() throws Exception {
        testCheckpointRestoreRepeatsInterruptedPostingIndexRebuild(false, "s.pk", "could not open");
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingCompositeValueFile() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 512);
            setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
            createCompositeIndexedDay("ci_indexed", ", INDEX(s TYPE POSTING)", true);
            createCompositeIndexedDay("ci_plain", "", true);
            final TableToken token = engine.verifyTableName("ci_indexed");
            final File partDir;
            try (TableReader reader = engine.getReader(token); Path partitionPath = new Path().of(configuration.getDbRoot()).concat(token)) {
                Assert.assertTrue(reader.getTxFile().isPartitionComposite(0));
                TableUtils.setPathForNativePartition(partitionPath, reader.getMetadata().getTimestampType(), PartitionBy.DAY,
                        reader.getTxFile().getPartitionTimestampByIndex(0), reader.getTxFile().getPartitionNameTxn(0));
                partDir = new File(partitionPath.toString());
            }
            engine.clear();
            removePostingValueFiles(partDir);
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext,
                    "SELECT v, ts FROM ci_plain WHERE s = 'kz'", "SELECT v, ts FROM ci_indexed WHERE s = 'kz'", LOG);
            replaceRangeOfCompositeDay("ci_indexed");
            replaceRangeOfCompositeDay("ci_plain");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext,
                    "SELECT v, ts FROM ci_plain WHERE s = 'kz'", "SELECT v, ts FROM ci_indexed WHERE s = 'kz'", LOG);
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsCoveringIndexMissingKeyFileOfColumnPastLiveRows() throws Exception {
        // The rebuild writes the covering sidecars of q over the file rows [top, E) of the COMPOSITE day too
        assertMemoryLeak(() -> {
            createCompositeIndexedDay("t", "", false);
            execute("ALTER TABLE t ADD COLUMN q SYMBOL");
            drainWalQueue();
            execute("ALTER TABLE t ALTER COLUMN q ADD INDEX TYPE POSTING INCLUDE (v)");
            drainWalQueue();
            insertRowsOfQ();
            final TableToken token = engine.verifyTableName("t");
            final CompositeDayLayout day = readCompositeDayLayout(token);
            assertColumnPastLiveRows(day);
            engine.clear();
            final String[] keyFiles = listFiles(day.dir(), "q.pk");
            Assert.assertEquals(1, keyFiles.length);
            Assert.assertTrue(new File(day.dir(), keyFiles[0]).delete());
            restoreTableFiles(configuration, token);
            Assert.assertArrayEquals(keyFiles, listFiles(day.dir(), "q.pk"));
            assertQuery("SELECT v FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v]
                              1 - keys: q = 'k'
                                  covering index: q
                            """)
                    .returns("""
                            v
                            900001
                            900002
                            """);
            execute("INSERT INTO t (v, s, ts, q) VALUES (900_010, 'k1', '2024-01-01T06:00:30', 'k')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT v FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v]
                              1 - keys: q = 'k'
                                  covering index: q
                            """)
                    .returns("""
                            v
                            900001
                            900002
                            900010
                            """);
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRows() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRows("POSTING", false);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRowsOfOlderDay() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRows("POSTING", true);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRowsPostingDelta() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRows("POSTING DELTA", false);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRowsPostingEf() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRows("POSTING EF", false);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnWithOneRowPastLiveRows() throws Exception {
        // The one row of q is the last file row of the COMPOSITE day
        assertMemoryLeak(() -> {
            createCompositeIndexedDay("t", "", false);
            execute("ALTER TABLE t ADD COLUMN q SYMBOL INDEX TYPE POSTING");
            drainWalQueue();
            execute("INSERT INTO t (v, s, ts, q) VALUES (900_001, 'k1', '2024-01-01T05:00:30', 'k')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            final CompositeDayLayout day = readCompositeDayLayout(token);
            Assert.assertTrue(day.toString(), day.isComposite());
            Assert.assertTrue("setup: q must start at or past the live rows, " + day, day.columnTopOfQ() >= day.liveRows());
            Assert.assertEquals("setup: q must have one file row in the day, " + day, day.e() - 1, day.columnTopOfQ());
            engine.clear();
            final String[] keyFiles = listFiles(day.dir(), "q.pk");
            Assert.assertEquals(1, keyFiles.length);
            Assert.assertTrue(new File(day.dir(), keyFiles[0]).delete());
            restoreTableFiles(configuration, token);
            Assert.assertArrayEquals(keyFiles, listFiles(day.dir(), "q.pk"));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Index forward scan on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v, ts]
                              1 - keys: q = 'k'
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            v\tts
                            900001\t2024-01-01T05:00:30.000000Z
                            """);
            // v 1..240, 800001..800010 and 810001..810010
            assertQuery("SELECT count(), sum(v) FROM t WHERE q IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n260\t16129030\n");
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnWithOnlyDeadRows() throws Exception {
        // A write inside the rows of q moves them to a split partition, and leaves the COMPOSITE day with only dead
        // file rows of q, past every live piece. The next O3 write into the day opens the index of q there.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 512);
            setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
            createCompositeIndexedDay("t", "", false);
            replaceRangeOfCompositeDay("t");
            drainWalQueue();
            execute("ALTER TABLE t ADD COLUMN q SYMBOL INDEX TYPE POSTING");
            drainWalQueue();
            insertRowsOfQ();
            execute("INSERT INTO t (v, s, ts, q) VALUES (900_004, 'k2', '2024-01-01T05:01:00', 'k')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            final CompositeDayLayout day = readCompositeDayLayout(token);
            assertColumnPastLiveRows(day);
            Assert.assertTrue("setup: no live piece may reach the rows of q, " + day, day.liveFileExtent() <= day.columnTopOfQ());
            engine.clear();
            final String[] keyFiles = listFiles(day.dir(), "q.pk");
            Assert.assertEquals(1, keyFiles.length);
            Assert.assertTrue(new File(day.dir(), keyFiles[0]).delete());
            restoreTableFiles(configuration, token);
            Assert.assertArrayEquals(keyFiles, listFiles(day.dir(), "q.pk"));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Index forward scan on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v, ts]
                              1 - keys: q = 'k'
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            v\tts
                            900001\t2024-01-01T05:00:30.000000Z
                            900004\t2024-01-01T05:01:00.000000Z
                            900002\t2024-01-01T05:01:30.000000Z
                            """);
            // v 1..60 and 181..240 outlive the replaced range, which holds 830000..830002
            assertQuery("SELECT count(), sum(v) FROM t WHERE q IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n123\t2504463\n");
            execute("INSERT INTO t (v, s, ts, q) VALUES (900_020, 'k1', '2024-01-01T00:30:30', 'k')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            900020\t2024-01-01T00:30:30.000000Z
                            900001\t2024-01-01T05:00:30.000000Z
                            900004\t2024-01-01T05:01:00.000000Z
                            900002\t2024-01-01T05:01:30.000000Z
                            """);
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingNonPartitionedKeyFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexNonPartitioned(true);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingNonPartitionedValueFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexNonPartitioned(false);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexShortKeyFile() throws Exception {
        // A .pk that ends before its chain region lost the head entry. Restore must not read past the end of the
        // file, and must rebuild the index from the column data.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final int rowCount = 400;
            long sumA = 0;
            for (int i = 1; i <= rowCount; i++) {
                final boolean isA = i % 2 == 1;
                execute("INSERT INTO t VALUES ('" + (isA ? "a" : "b") + "', " + i + ", '2024-01-01'::TIMESTAMP + " + i + ")");
                if (isA) {
                    sumA += i;
                }
            }
            execute("INSERT INTO t VALUES ('b', 0, '2024-01-02')");
            final TableToken token = engine.verifyTableName("t");
            engine.clear();
            final File keyFile = new File(new File(new File(configuration.getDbRoot(), token.getDirName()), "2024-01-01"), "s.pk");
            final long headEntryOffset;
            try (
                    Path path = new Path().of(keyFile.getAbsolutePath());
                    MemoryCMR keyMem = Vm.getCMRInstance(configuration.getFilesFacade(), path.$(), keyFile.length(), MemoryTag.MMAP_DEFAULT)
            ) {
                final PostingIndexChainWriter chain = new PostingIndexChainWriter();
                chain.openExisting(keyMem);
                headEntryOffset = chain.getHeadEntryOffset();
            }
            final long truncatedLength = PostingIndexUtils.KEY_FILE_RESERVED * 2L;
            Assert.assertTrue("the head entry must lie past the truncated length", headEntryOffset >= truncatedLength);
            try (java.io.RandomAccessFile file = new java.io.RandomAccessFile(keyFile, "rw")) {
                file.setLength(truncatedLength);
            }
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Index forward scan on: s")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Frame Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - filter: s = 'a'
                                  selectivity: at least 200 of 400 sampled rows, threshold 1/4
                            """)
                    .returns("count\tsum\n" + rowCount / 2 + "\t" + sumA + "\n");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'b'")
                    .noRandomAccess().expectSize().returns("count\tsum\n" + (rowCount / 2 + 1) + "\t" + (rowCount * (rowCount + 1L) / 2 - sumA) + "\n");
            execute("INSERT INTO t VALUES ('a', 1000, '2024-01-01T01:00:00')");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess().expectSize().returns("count\tsum\n" + (rowCount / 2 + 1) + "\t" + (sumA + 1000) + "\n");
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingCommittedValueFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexValueFile(false, false);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexShortCommittedValueFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexValueFile(false, true);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingCommittedKeyFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexValueFile(false, false, true);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingParquetKeyFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexValueFile(true, false, true);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexMissingParquetValueFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexValueFile(true, false);
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexShortParquetValueFile() throws Exception {
        testCheckpointRestoreRebuildsPostingIndexValueFile(true, true);
    }

    @Test
    public void testCheckpointRestoreDropsPostingIndexEntriesNewerThanCheckpoint() throws Exception {
        // A composite partition takes merge-appends in place, so a commit that runs while a checkpoint is
        // copied rewrites the posting index .pk of a partition the checkpoint also holds. A copy taken
        // after the .pk changed but before the new value file appeared restored a chain whose head named
        // a missing .pv, and the first commit to touch that partition after the restore suspended the table.
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174005";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 512);
            setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
            // createCompositeIndexedDay writes 3 generations to s.pv.0; threshold 3 keeps s.pv.1 absent
            // before the checkpoint and triggers an in-place seal into s.pv.1 on the post-checkpoint commit.
            setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, 3);

            createCompositeIndexedDay("ci_indexed", ", INDEX(s TYPE POSTING)", true);
            createCompositeIndexedDay("ci_plain", "", true);

            final TableToken token = engine.verifyTableName("ci_indexed");
            final String dayDir;
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertTrue(reader.getTxFile().isPartitionComposite(0));
                final Path p = Path.getThreadLocal(configuration.getDbRoot()).concat(token);
                TableUtils.setPathForNativePartition(p, reader.getMetadata().getTimestampType(), PartitionBy.DAY,
                        reader.getTxFile().getPartitionTimestampByIndex(0), reader.getTxFile().getPartitionNameTxn(0));
                dayDir = p.toString();
            }
            Assert.assertFalse(new File(dayDir, "s.pv.1").exists());

            execute("checkpoint create");

            // The day is not the last partition and the commit shrinks it, so the posting seal
            // rebuilds the chain in place into a new value file
            replaceRangeOfCompositeDay("ci_indexed");
            replaceRangeOfCompositeDay("ci_plain");
            drainWalQueue();

            // The copy captured the rewritten .pk, but not the value file the commit added
            Assert.assertTrue(new File(dayDir, "s.pv.1").delete());

            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // The restore rewound both tables to the checkpoint; this commit opens the day's posting index
            replaceRangeOfCompositeDay("ci_indexed");
            replaceRangeOfCompositeDay("ci_plain");
            drainWalQueue();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("ci_indexed")));
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("ci_plain")));
            // The range [01:00, 03:00) lost both 'kz' strides and holds the 3 rows the commit wrote
            final String expected = """
                    count\tsum
                    3\t2490003
                    """;
            for (String table : new String[]{"ci_plain", "ci_indexed"}) {
                assertQuery("SELECT count(), sum(v) FROM " + table + " WHERE s = 'kz'")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns(expected);
            }
            assertQuery("SELECT count(), sum(v) FROM ci_indexed WHERE s = 'kz'")
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation    | Table      | Workers |
                            --------------------------------------------
                            |  0 | Group By     |            |       1 |
                            |* 1 | └─Index Scan | ci_indexed |       1 |
                            --------------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'kz'
                            """)
                    .assertsPlanContaining("Index forward scan");
            printSql("SELECT count(), sum(v), min(ts), max(ts) FROM ci_plain WHERE s = 'k1'");
            assertQuery("SELECT count(), sum(v), min(ts), max(ts) FROM ci_indexed WHERE s = 'k1'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(sink.toString());
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreDropsPostingIndexEntriesSkipsTablesWithoutIndexFiles() throws Exception {
        // The restore walks every posting index the checkpoint holds and passes over what has none:
        // a table without partitions, a non-partitioned table, a BITMAP index, a dropped indexed
        // column, a column added after a partition was written, a parquet partition and a column
        // with no rows in a partition that has no index files for it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_empty (s SYMBOL, ts TIMESTAMP), INDEX(s TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_none (s SYMBOL, d SYMBOL, b SYMBOL, v INT), INDEX(s TYPE POSTING), INDEX(d TYPE POSTING), INDEX(b)");
            execute("INSERT INTO t_none VALUES ('a', 'x', 'm', 1), ('b', 'y', 'n', 2), ('a', 'z', 'm', 3)");
            execute("ALTER TABLE t_none DROP COLUMN d");
            execute("CREATE TABLE t_add (s SYMBOL, v INT, ts TIMESTAMP), INDEX(s TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_add VALUES
                    ('a', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 2, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t_add ADD COLUMN q SYMBOL INDEX TYPE POSTING");
            // A parquet partition keeps its posting index files next to data.parquet
            execute("CREATE TABLE t_pq (s SYMBOL, v INT, ts TIMESTAMP), INDEX(s TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_pq VALUES
                    ('a', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 2, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            // A column with no rows in a partition need not have a .pk there, so restore must not build one
            execute("CREATE TABLE t_nopk (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_nopk VALUES ('a', '2024-01-01T00:00:00.000000Z'), ('b', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE t_nopk ADD COLUMN q SYMBOL INDEX TYPE POSTING");
            final File noPkDir = new File(new File(configuration.getDbRoot(), engine.verifyTableName("t_nopk").getDirName()), "2024-01-02");
            engine.clear();
            removeFiles(noPkDir, "q.p");

            for (String table : new String[]{"t_empty", "t_none", "t_add", "t_pq", "t_nopk"}) {
                final TableToken token = engine.verifyTableName(table);
                try (
                        Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                        TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
                ) {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
                }
            }
            Assert.assertEquals(0, removeFiles(noPkDir, "q.p"));

            execute("INSERT INTO t_empty VALUES ('a', '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO t_none VALUES ('a', 'n', 4)");
            execute("INSERT INTO t_add VALUES ('a', 3, '2024-01-02T01:00:00.000000Z', 'k')");
            execute("INSERT INTO t_nopk VALUES ('c', '2024-01-02T01:00:00.000000Z', 'k')");
            assertQuery("SELECT s, ts FROM t_nopk WHERE q = 'k'")
                    .timestamp("ts")
                    .returns("""
                            s\tts
                            c\t2024-01-02T01:00:00.000000Z
                            """);
            assertQuery("SELECT count() FROM t_empty WHERE s = 'a'")
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            assertQuery("SELECT v FROM t_none WHERE s = 'a'")
                    .returns("v\n1\n3\n4\n");
            assertQuery("SELECT v FROM t_none WHERE b = 'n'")
                    .returns("v\n2\n4\n");
            assertQuery("SELECT v, ts FROM t_add WHERE s = 'a'")
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            3\t2024-01-02T01:00:00.000000Z
                            """);
            assertQuery("SELECT v, ts FROM t_add WHERE q = 'k'")
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            3\t2024-01-02T01:00:00.000000Z
                            """);
            assertQuery("SELECT v, ts FROM t_pq WHERE s = 'a'")
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsIndexesOfMultiByteNames() throws Exception {
        // The restore logs the table whose symbol maps it rebuilds and each column whose index it rebuilds, from native
        // and parquet partitions alike. Names with 2-, 3- and 4-byte UTF-8 characters must reach the log as valid UTF-8:
        // test log paranoia fails the restore on any other record.
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174004";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            setProperty(PropertyKey.CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES, "true");
            execute("""
                    CREATE TABLE "cotações_日本" (
                        "prix_unité" SYMBOL INDEX,
                        "код" SYMBOL INDEX TYPE POSTING,
                        "符号😀" SYMBOL INDEX TYPE POSTING INCLUDE (v),
                        v LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO "cotações_日本" VALUES
                    ('a', 'x', 'p', 1, '2024-01-01T00:00'),
                    ('b', 'y', 'q', 2, '2024-01-01T12:00'),
                    ('a', 'x', 'q', 3, '2024-01-02T00:00'),
                    ('b', 'y', 'p', 4, '2024-01-02T12:00')
                    """);
            // The restore rebuilds the indexes of 2024-01-01 from parquet, and those of 2024-01-02 from native files.
            execute("ALTER TABLE \"cotações_日本\" CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            execute("CHECKPOINT CREATE");
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            assertQuery("SELECT v FROM \"cotações_日本\" WHERE \"prix_unité\" = 'a'")
                    .noLeakCheck()
                    .withPlanContaining("on: prix_unité")
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation    | Table       | Workers |
                            ---------------------------------------------
                            |  0 | Projection   |             |       1 |
                            |* 1 | └─Frame Scan | cotações_日本 |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [v]
                              1 - filter: prix_unité = 'a'
                                  selectivity: at least 1 of 2 sampled rows, threshold 1/4
                            """)
                    .returns("""
                            v
                            1
                            3
                            """);
            assertQuery("SELECT v FROM \"cotações_日本\" WHERE \"код\" = 'y'")
                    .noLeakCheck()
                    .withPlanContaining("on: код")
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation    | Table       | Workers |
                            ---------------------------------------------
                            |  0 | Projection   |             |       1 |
                            |* 1 | └─Frame Scan | cotações_日本 |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [v]
                              1 - filter: код = 'y'
                                  selectivity: at least 1 of 2 sampled rows, threshold 1/4
                            """)
                    .returns("""
                            v
                            2
                            4
                            """);
            assertQuery("SELECT v FROM \"cotações_日本\" WHERE \"符号😀\" = 'p'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex on: 符号😀")
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation    | Table       | Workers |
                            ---------------------------------------------
                            |  0 | Projection   |             |       1 |
                            |* 1 | └─Index Scan | cotações_日本 |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [v]
                              1 - keys: 符号😀 = 'p'
                                  covering index: 符号😀
                            """)
                    .returns("""
                            v
                            1
                            4
                            """);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsIndexesOfParquetPartitionWithIndexRowMap() throws Exception {
        // An in-place O3 update moves the row groups it rewrites to fresh index rows, so the footer carries an
        // index row map. The restore must build the indexes in index rows, not in partition rows.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val LONG,
                        s1 SYMBOL INDEX,
                        s2 SYMBOL INDEX TYPE POSTING,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t
                    SELECT
                        x,
                        CASE x % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END,
                        CASE x % 4 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END,
                        dateadd('h', x::INT, '2024-01-01')
                    FROM long_sequence(12)
                    """);
            execute("INSERT INTO t VALUES (100, 'a', 'a', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            // Rewrites the first and the second row group in place.
            execute("INSERT INTO t VALUES (-1, 'b', 'c', '2024-01-01T00:30:00.000000Z'), (-2, 'a', 'b', '2024-01-01T06:30:00.000000Z')");

            TableToken tableToken = engine.verifyTableName("t");
            try (TableReader reader = engine.getReader(tableToken)) {
                reader.openPartition(0);
                Assert.assertTrue("the footer must carry an index row map", reader.getAndInitParquetPartitionDecoder(0).metadata().hasIndexRowMap());
            }

            String dbRoot = engine.getConfiguration().getDbRoot();
            File partDir = findParquetPartitionDir(new File(dbRoot, tableToken.getDirName()), "2024-01-01");
            engine.clear();
            // Delete the index files so the restore has to build them.
            deleteFilesWithPrefix(partDir, "s1.k");
            deleteFilesWithPrefix(partDir, "s1.v");
            deleteFilesWithPrefix(partDir, "s2.p");
            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            for (String column : new String[]{"s1", "s2"}) {
                for (String key : new String[]{"a", "b", "c"}) {
                    final String select = "SELECT val, ts FROM t WHERE ts IN '2024-01-01' AND " + column;
                    printSql(select + "::STRING = '" + key + "'");
                    assertQuery(select + " = '" + key + "'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("on: " + column)
                            .withBatchPlanContaining(
                                    "Projection",
                                    column.equals("s2") && key.equals("a") ? "Index Scan" : "Frame Scan",
                                    column + " = '" + key + "'",
                                    "intervals: ts in [2024-01-01, 2024-01-02)"
                            )
                            .returns(sink.toString());
                }
            }
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndex() throws Exception {
        // Regression: TableSnapshotRestore must produce sealed posting index
        // generations and covering sidecars after rebuild, parallel to how it
        // produces bitmap .k/.v files. Without the fix, rebuild calls
        // indexer.index(...) but never seal()/configureCovering(), so .pv
        // stays at sealTxn=0 and no .pci/.pc<N> files exist. After restore
        // the table is queryable through the bitmap-style fallback path but
        // the covering fast path is silently disabled.
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174000";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            // Force the rebuild path during recovery so the fix in
            // TableSnapshotRestore is exercised.
            setProperty(PropertyKey.CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES, "true");

            execute("""
                    CREATE TABLE t_pi (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (price),
                        price DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            // Two partitions, each with several rows of 'A' so the seal
            // produces measurable sidecar data.
            execute("""
                    INSERT INTO t_pi VALUES
                    ('2024-01-01T00:00:00', 'A', 1.0),
                    ('2024-01-01T01:00:00', 'B', 2.0),
                    ('2024-01-01T02:00:00', 'A', 3.0),
                    ('2024-01-02T00:00:00', 'A', 4.0),
                    ('2024-01-02T01:00:00', 'B', 5.0),
                    ('2024-01-02T02:00:00', 'A', 6.0)
                    """);
            engine.releaseAllWriters();

            String expected = """
                    price
                    1.0
                    3.0
                    4.0
                    6.0
                    """;
            assertQuery("SELECT price FROM t_pi WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);

            execute("checkpoint create");
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // After restore the data must still be queryable.
            assertQuery("SELECT price FROM t_pi WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);

            // File-level invariant: every partition must have a sealed
            // value file (sym.pv.<sealTxn> with sealTxn > 0) and a covering
            // info sidecar (sym.pci...). Rebuild without seal leaves only
            // the unsealed sym.pv.0.
            TableToken tableToken = engine.verifyTableName("t_pi");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            for (String partitionPrefix : new String[]{"2024-01-01", "2024-01-02"}) {
                File[] partDirs = tableDir.listFiles((_, n) -> n.startsWith(partitionPrefix));
                Assert.assertNotNull("partition dir missing: " + partitionPrefix, partDirs);
                Assert.assertTrue("partition dir missing: " + partitionPrefix, partDirs.length > 0);
                File partDir = partDirs[0];

                File[] sealedPv = partDir.listFiles((_, n) -> {
                    if (!n.startsWith("sym.pv")) return false;
                    int lastDot = n.lastIndexOf('.');
                    if (lastDot < 0) return false;
                    String sealTxn = n.substring(lastDot + 1);
                    try {
                        return Long.parseLong(sealTxn) > 0;
                    } catch (NumberFormatException e) {
                        return false;
                    }
                });
                Assert.assertNotNull(partitionPrefix + ": sealed .pv file missing", sealedPv);
                Assert.assertTrue(partitionPrefix + ": sealed .pv file missing (only unsealed sym.pv.0 exists)",
                        sealedPv.length > 0);

                File[] pci = partDir.listFiles((_, n) -> n.startsWith("sym.pci"));
                Assert.assertNotNull(partitionPrefix + ": sym.pci sidecar missing", pci);
                Assert.assertTrue(partitionPrefix + ": sym.pci sidecar missing", pci.length > 0);
            }
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexOfPartitionThatPredatesCoveredColumn() throws Exception {
        // price was added after 2024-01-01 was written, so that partition has no file of it. The rebuild must take
        // that from the column version and index every row there with a NULL price.
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174000";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            setProperty(PropertyKey.CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES, "true");

            execute("CREATE TABLE t_top (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_top VALUES ('2024-01-01T00:00:00', 'A'), ('2024-01-02T00:00:00', 'A')");
            execute("ALTER TABLE t_top ADD COLUMN price DOUBLE");
            execute("ALTER TABLE t_top ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (price)");
            execute("INSERT INTO t_top VALUES ('2024-01-02T01:00:00', 'A', 5.0)");
            engine.releaseAllWriters();

            final String expected = """
                    price
                    null
                    null
                    5.0
                    """;
            assertQuery("SELECT price FROM t_top WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);

            execute("checkpoint create");
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            assertQuery("SELECT price FROM t_top WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexAfterDropColumn() throws Exception {
        // Regression: TableSnapshotRestore.configureCoveringForPosting()
        // dereferences entries in coveringColumnIndices as dense column
        // indices, but the IntList stores them as writer indices. Once a
        // table has had any column dropped, dense != writer for columns
        // that lived after the dropped slot, so the rebuild wires the
        // .pci sidecar to the wrong covered column.
        //
        // Schema below: junk=0, pad=1, sym=2, qty=3, ts=4 (writer indices).
        // After DROP junk, dense indices become pad=0, sym=1, qty=2, ts=3,
        // but the on-disk coveringCols entry for sym is still [3] = writer
        // index of qty. configureCoveringForPosting reads
        // tableMetadata.getColumnType(3)/getColumnName(3) which now points
        // at ts. Without the fix, sym.pci is rewritten with ts's writer
        // index (4) instead of qty's (3).
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174001";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            setProperty(PropertyKey.CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES, "true");
            // Disable auto-include so the INCLUDE list is exactly (qty), making
            // it possible to assert .pci content without coupling to the
            // designated-timestamp auto-include behavior.
            setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, "false");

            execute("""
                    CREATE TABLE t_pi_drop (
                        junk DOUBLE,
                        pad LONG,
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (qty),
                        qty LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_pi_drop VALUES
                    (0.0, 0, 'A', 100, '2024-01-01T00:00:00'),
                    (0.0, 0, 'B', 200, '2024-01-01T01:00:00'),
                    (0.0, 0, 'A', 300, '2024-01-01T02:00:00')
                    """);
            execute("ALTER TABLE t_pi_drop DROP COLUMN junk");
            engine.releaseAllWriters();

            final TableToken tableToken = engine.verifyTableName("t_pi_drop");

            // Resolve qty's and ts's writer indices via the live metadata
            // so the assertion does not silently flip if the schema changes.
            final int qtyWriterIdx;
            final int tsWriterIdx;
            try (TableReaderMetadata md = new TableReaderMetadata(configuration, tableToken)) {
                md.loadMetadata();
                qtyWriterIdx = md.getWriterIndex(md.getColumnIndex("qty"));
                tsWriterIdx = md.getWriterIndex(md.getColumnIndex("ts"));
            }
            Assert.assertNotEquals("setup error: column drop did not shift dense vs. writer indices",
                    qtyWriterIdx, tsWriterIdx);

            execute("checkpoint create");
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File[] partDirs = tableDir.listFiles((_, n) -> n.startsWith("2024-01-01"));
            Assert.assertNotNull("partition dir missing", partDirs);
            Assert.assertTrue("partition dir missing", partDirs.length > 0);
            File partDir = partDirs[0];

            File[] pci = partDir.listFiles((_, n) -> n.startsWith("sym.pci"));
            Assert.assertNotNull("sym.pci sidecar missing", pci);
            Assert.assertTrue("sym.pci sidecar missing", pci.length > 0);

            int[] coverIndices = readPciCoverIndices(pci[0]);
            Assert.assertEquals("sym.pci must record exactly one INCLUDE column",
                    1, coverIndices.length);
            Assert.assertEquals(
                    "sym.pci must reference qty's writer index, not ts's. "
                            + "Got " + coverIndices[0] + " (ts writer idx=" + tsWriterIdx + ")",
                    qtyWriterIdx, coverIndices[0]);

            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexOnParquetPartition() throws Exception {
        // Regression: TableSnapshotRestore.rebuildParquetPartitionIndexes()
        // rebuilds POSTING indexes as if they were plain bitmap indexes:
        // it opens an index writer, feeds row ids, and only does
        // setMaxValue() + commit(). It never calls configureCovering(...) or
        // seal(), so .pci / .pc<N> covering sidecars are never produced for
        // parquet partitions. Worse, removeIndexFiles() (called before the
        // rebuild) wipes the .pci/.pc<N> that parquet conversion had
        // originally produced — leaving the partition with no covering
        // sidecars at all. The reader silently treats missing .pci as "no
        // sidecars" and the cursor falls back to tableReader.getColumn(...)
        // which returns null for parquet partitions.
        assertMemoryLeak(() -> {
            // Disable auto-include of the designated timestamp so the .pci
            // contains exactly the explicit INCLUDE column (price).
            setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, "false");

            execute("""
                    CREATE TABLE t_pi_parquet (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (price),
                        price DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO t_pi_parquet VALUES
                    ('2024-01-01T00:00:00', 'A', 1.0),
                    ('2024-01-01T01:00:00', 'B', 2.0),
                    ('2024-01-01T02:00:00', 'A', 3.0),
                    ('2024-01-01T03:00:00', 'A', 4.0)
                    """);
            drainWalQueue();
            execute("ALTER TABLE t_pi_parquet CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // Sanity: covering query works against the parquet partition
            // before the rebuild, and the .pci sidecar exists.
            String expected = """
                    price
                    1.0
                    3.0
                    4.0
                    """;
            assertQuery("SELECT price FROM t_pi_parquet WHERE sym = 'A' ORDER BY ts")
                    .noLeakCheck()
                    .returns(expected);

            TableToken tableToken = engine.verifyTableName("t_pi_parquet");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            File[] pciBefore = partDir.listFiles((_, n) -> n.startsWith("sym.pci"));
            Assert.assertNotNull("setup: sym.pci must exist after parquet conversion", pciBefore);
            Assert.assertTrue("setup: sym.pci must exist after parquet conversion",
                    pciBefore.length > 0);

            // Release all readers and writers before rebuilding files on
            // disk. rebuildTableFiles is designed for checkpoint recovery
            // where the engine restarts, so cached readers must be released
            // first.
            engine.clear();

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            // .pci must still exist after the rebuild. Without the fix,
            // removeIndexFiles wipes it and the parquet rebuild path never
            // recreates it.
            File[] pciAfter = partDir.listFiles((_, n) -> n.startsWith("sym.pci"));
            Assert.assertNotNull("sym.pci must exist after parquet partition rebuild", pciAfter);
            Assert.assertTrue("sym.pci must exist after parquet partition rebuild "
                            + "(parquet rebuild path is missing seal()/configureCovering)",
                    pciAfter.length > 0);

            // .pc0 must also exist (the actual covered column data file).
            File[] pc0After = partDir.listFiles((_, n) -> n.startsWith("sym.pc0"));
            Assert.assertNotNull("sym.pc0 must exist after parquet partition rebuild", pc0After);
            Assert.assertTrue("sym.pc0 must exist after parquet partition rebuild",
                    pc0After.length > 0);

            // Covering query must keep returning the same rows.
            assertQuery("SELECT price FROM t_pi_parquet WHERE sym = 'A' ORDER BY ts")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexOnParquetPartitionKeepsCoveredValues() throws Exception {
        // A parquet partition has no native column files, so the restore rebuild of its POSTING index must decode
        // the covered values from the parquet file. Read from the missing .d files instead, every covered value,
        // the auto-included designated timestamp too, came back as NULL through the covering index.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_pi_parquet_cov (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (price),
                        price DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO t_pi_parquet_cov VALUES
                    ('2024-01-01T00:00:00', 'A', 1.0),
                    ('2024-01-01T01:00:00', 'B', 2.0),
                    ('2024-01-01T02:00:00', 'A', 3.0),
                    ('2024-01-01T03:00:00', 'A', 4.0),
                    ('2024-01-02T00:00:00', 'A', 5.0)
                    """);
            drainWalQueue();
            execute("ALTER TABLE t_pi_parquet_cov CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            final String query = "SELECT ts, price FROM t_pi_parquet_cov WHERE sym = 'A' AND ts IN '2024-01-01'";
            final String expected = """
                    ts\tprice
                    2024-01-01T00:00:00.000000Z\t1.0
                    2024-01-01T02:00:00.000000Z\t3.0
                    2024-01-01T03:00:00.000000Z\t4.0
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex")
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation    | Table            | Workers |
                            --------------------------------------------------
                            |  0 | Projection   |                  |       1 |
                            |* 1 | └─Index Scan | t_pi_parquet_cov |       1 |
                            --------------------------------------------------
                            
                              0 - columns: [ts, price]
                              1 - keys: sym = 'A'
                                  covering index: sym
                                  intervals: ts in [2024-01-01, 2024-01-02)
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(expected);

            final TableToken tableToken = engine.verifyTableName("t_pi_parquet_cov");
            engine.clear();
            try (
                    Path tablePath = new Path().of(engine.getConfiguration().getDbRoot()).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex")
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation    | Table            | Workers |
                            --------------------------------------------------
                            |  0 | Projection   |                  |       1 |
                            |* 1 | └─Index Scan | t_pi_parquet_cov |       1 |
                            --------------------------------------------------
                            
                              0 - columns: [ts, price]
                              1 - keys: sym = 'A'
                                  covering index: sym
                                  intervals: ts in [2024-01-01, 2024-01-02)
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(expected);
        });
    }

    @Test
    public void testCheckpointRestoreRebuildsPostingIndexWithTwoCoveringIndexes() throws Exception {
        // Regression: TableSnapshotRestore.configureCoveringForPosting()
        // returns the first indexed-symbol column that has a non-empty
        // covering list, regardless of which indexer is being configured.
        // With two POSTING+INCLUDE columns, the second indexer wires its
        // sidecars to the first column's INCLUDE list.
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174002";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            setProperty(PropertyKey.CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES, "true");
            // Disable auto-include of the designated timestamp so each .pci
            // records exactly the explicit INCLUDE column.
            setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, "false");

            execute("""
                    CREATE TABLE t_pi_two (
                        ts TIMESTAMP,
                        sym1 SYMBOL INDEX TYPE POSTING INCLUDE (price),
                        sym2 SYMBOL INDEX TYPE POSTING INCLUDE (qty),
                        price DOUBLE,
                        qty LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_pi_two VALUES
                    ('2024-01-01T00:00:00', 'A', 'X', 1.0, 10),
                    ('2024-01-01T01:00:00', 'B', 'Y', 2.0, 20),
                    ('2024-01-01T02:00:00', 'A', 'X', 3.0, 30),
                    ('2024-01-01T03:00:00', 'B', 'Y', 4.0, 40)
                    """);
            engine.releaseAllWriters();

            final TableToken tableToken = engine.verifyTableName("t_pi_two");
            final int priceWriterIdx;
            final int qtyWriterIdx;
            try (TableReaderMetadata md = new TableReaderMetadata(configuration, tableToken)) {
                md.loadMetadata();
                priceWriterIdx = md.getWriterIndex(md.getColumnIndex("price"));
                qtyWriterIdx = md.getWriterIndex(md.getColumnIndex("qty"));
            }
            Assert.assertNotEquals(priceWriterIdx, qtyWriterIdx);

            execute("checkpoint create");
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File[] partDirs = tableDir.listFiles((_, n) -> n.startsWith("2024-01-01"));
            Assert.assertNotNull("partition dir missing", partDirs);
            Assert.assertTrue("partition dir missing", partDirs.length > 0);
            File partDir = partDirs[0];

            File[] sym1Pci = partDir.listFiles((_, n) -> n.startsWith("sym1.pci"));
            File[] sym2Pci = partDir.listFiles((_, n) -> n.startsWith("sym2.pci"));
            Assert.assertNotNull("sym1.pci missing", sym1Pci);
            Assert.assertTrue("sym1.pci missing", sym1Pci.length > 0);
            Assert.assertNotNull("sym2.pci missing", sym2Pci);
            Assert.assertTrue("sym2.pci missing", sym2Pci.length > 0);

            int[] sym1Indices = readPciCoverIndices(sym1Pci[0]);
            int[] sym2Indices = readPciCoverIndices(sym2Pci[0]);

            Assert.assertEquals("sym1.pci must record exactly one INCLUDE column",
                    1, sym1Indices.length);
            Assert.assertEquals("sym2.pci must record exactly one INCLUDE column",
                    1, sym2Indices.length);
            Assert.assertEquals("sym1.pci must reference price",
                    priceWriterIdx, sym1Indices[0]);
            Assert.assertEquals("sym2.pci must reference qty (not price). Bug: every "
                            + "indexer receives the first non-empty covering list.",
                    qtyWriterIdx, sym2Indices[0]);

            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreRefusesDeltaFlaggedOnlyInCheckpoint() throws Exception {
        // The partition was Delta at the capture and dropped before the copy: only the checkpoint
        // _txn flags it, and restore must still find its Delta files.
        assertRestoreRefusesDelta(true);
    }

    @Test
    public void testCheckpointRestoreRefusesDeltaFlaggedOnlyInLiveTxn() throws Exception {
        // The partition switched to Delta after the capture: only the live _txn flags it.
        assertRestoreRefusesDelta(false);
    }

    @Test
    public void testCheckpointRestoreRegeneratesPmFromCommittedParquetSize() throws Exception {
        // A snapshot may capture data.parquet mid-append: bytes past the
        // committed size exist on disk but are not part of the MVCC-visible
        // state. generateMissingParquetMetaFiles must rebuild _pm from the
        // committed size stored in _txn, not from ff.length(), and must not
        // clobber _txn's recorded size with the on-disk size.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T06:00:00.000000Z'),
                    (3.0, 'A', '2024-01-01T12:00:00.000000Z'),
                    (4.0, 'B', '2024-01-01T18:00:00.000000Z'),
                    (5.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            File dataParquet = new File(partDir, "data.parquet");
            long committedSize = dataParquet.length();

            // Simulate an uncommitted append captured by the snapshot: pad
            // data.parquet with garbage past the committed boundary.
            try (java.io.FileOutputStream fos = new java.io.FileOutputStream(dataParquet, true)) {
                byte[] garbage = new byte[4096];
                java.util.Arrays.fill(garbage, (byte) 0xAB);
                fos.write(garbage);
            }
            Assert.assertEquals(committedSize + 4096, dataParquet.length());

            File parquetMetaFile = new File(partDir, "_pm");
            Assert.assertTrue("failed to delete _pm", parquetMetaFile.delete());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            Assert.assertTrue("_pm not regenerated", parquetMetaFile.exists());
            // The row count survives round-trip, which it only does if _pm
            // was built over the committed prefix. If the fix regressed and
            // _pm included the garbage tail, decode would fail or return
            // wrong rows.
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n5\n");
        });
    }

    @Test
    public void testCheckpointRestoreRegeneratesStalePmSidecar() throws Exception {
        // A _pm sidecar from a different parquet generation resolves no footer
        // at the committed size from _txn: in-place parquet regeneration (the
        // O3 update path) rewrites data.parquet and _pm together, so a copy can
        // pair _txn and data.parquet from one generation with _pm from another.
        // The restore must detect the unresolvable sidecar and regenerate it
        // from data.parquet instead of deferring the failure to the first read
        // of the partition.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z'),
                    (4.0, 'B', '2024-01-02T06:00:00.000000Z'),
                    (5.0, 'A', '2024-01-02T12:00:00.000000Z'),
                    (6.0, 'B', '2024-01-02T18:00:00.000000Z'),
                    (7.0, 'A', '2024-01-03T00:00:00.000000Z')
                    """);

            sink.clear();
            printSql("SELECT count() FROM t WHERE sym = 'A'");
            final String expectedCount = sink.toString();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File part1Dir = findParquetPartitionDir(tableDir, "2024-01-01");
            File part2Dir = findParquetPartitionDir(tableDir, "2024-01-02");

            engine.clear();

            // The stale-sidecar simulation relies on the partitions having
            // different committed parquet sizes; with equal sizes the foreign
            // _pm would resolve and the test would assert nothing.
            File dataParquet1 = new File(part1Dir, "data.parquet");
            File dataParquet2 = new File(part2Dir, "data.parquet");
            Assert.assertNotEquals(
                    "partitions must differ in parquet size for this scenario",
                    dataParquet1.length(),
                    dataParquet2.length()
            );

            // Replace partition 1's _pm with partition 2's: a structurally
            // valid sidecar whose footer chain resolves only partition 2's
            // parquet size.
            File pm1 = new File(part1Dir, "_pm");
            File pm2 = new File(part2Dir, "_pm");
            java.nio.file.Files.copy(pm2.toPath(), pm1.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            long pm2SizeBefore = pm2.length();

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            Assert.assertTrue("part1 _pm not regenerated", pm1.exists());
            Assert.assertTrue("part1 _pm is empty", pm1.length() > 0);
            Assert.assertEquals("part2 _pm was modified", pm2SizeBefore, pm2.length());
            // The indexed query reads both parquet partitions through their
            // _pm sidecars; a surviving stale sidecar would fail to resolve
            // the footer at query time.
            assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedCount);
        });
    }

    @Test
    public void testCheckpointRestoreRegeneratesStalePmSidecarWithoutIndexRebuild() throws Exception {
        // Same stale-sidecar scenario, but with rebuildPartitionColumnIndexes
        // disabled (the checkpoint recovery default). The bitmap index rebuild
        // pass that would otherwise trip over the bad _pm never runs, so the
        // generateMissingParquetMetaFiles validation is the only restore-time
        // protection against deferring the failure to query time.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z'),
                    (4.0, 'B', '2024-01-02T06:00:00.000000Z'),
                    (5.0, 'A', '2024-01-02T12:00:00.000000Z'),
                    (6.0, 'B', '2024-01-02T18:00:00.000000Z'),
                    (7.0, 'A', '2024-01-03T00:00:00.000000Z')
                    """);

            // sum(val) reads column data from every partition, forcing the
            // reader to open the parquet partitions through their _pm
            // sidecars; count() would be answered from _txn row counts
            // without ever touching _pm.
            sink.clear();
            printSql("SELECT sum(val) FROM t");
            final String expectedSum = sink.toString();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File part1Dir = findParquetPartitionDir(tableDir, "2024-01-01");
            File part2Dir = findParquetPartitionDir(tableDir, "2024-01-02");

            engine.clear();

            File dataParquet1 = new File(part1Dir, "data.parquet");
            File dataParquet2 = new File(part2Dir, "data.parquet");
            Assert.assertNotEquals(
                    "partitions must differ in parquet size for this scenario",
                    dataParquet1.length(),
                    dataParquet2.length()
            );

            File pm1 = new File(part1Dir, "_pm");
            File pm2 = new File(part2Dir, "_pm");
            java.nio.file.Files.copy(pm2.toPath(), pm1.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }

            Assert.assertTrue("part1 _pm not regenerated", pm1.exists());
            Assert.assertTrue("part1 _pm is empty", pm1.length() > 0);
            assertQuery("SELECT sum(val) FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedSum);
        });
    }

    @Test
    public void testCheckpointRestoreRegeneratesTruncatedPmSidecar() throws Exception {
        // A truncated _pm (torn copy: the header still claims the full
        // committed size, but the file holds fewer bytes) must be regenerated
        // during restore. Opening it throws rather than returning a resolve
        // failure, so this pins the exception arm of the validation.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);

            // sum(val) reads column data from every partition, forcing the
            // reader to open the parquet partitions through their _pm
            // sidecars; count() would be answered from _txn row counts
            // without ever touching _pm.
            sink.clear();
            printSql("SELECT sum(val) FROM t");
            final String expectedSum = sink.toString();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            File parquetMetaFile = new File(partDir, "_pm");
            long pmSizeBefore = parquetMetaFile.length();
            Assert.assertTrue("_pm too small to truncate", pmSizeBefore > 16);
            try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(parquetMetaFile, "rw")) {
                raf.setLength(pmSizeBefore / 2);
            }

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            Assert.assertTrue("_pm not regenerated", parquetMetaFile.exists());
            Assert.assertTrue("_pm still truncated", parquetMetaFile.length() > pmSizeBefore / 2);
            assertQuery("SELECT sum(val) FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedSum);
        });
    }

    @Test
    public void testCheckpointRestoreRegeneratesZeroLengthPmSidecar() throws Exception {
        // A zero-length _pm is exactly what a crashed restore leaves behind:
        // generateMissingParquetMetaFiles creates the file with openRW before
        // writing any content, so a crash between creation and fsync orphans
        // an empty sidecar. The retry must regenerate it instead of trusting
        // bare existence.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);

            // sum(val) reads column data from every partition, forcing the
            // reader to open the parquet partitions through their _pm
            // sidecars; count() would be answered from _txn row counts
            // without ever touching _pm.
            sink.clear();
            printSql("SELECT sum(val) FROM t");
            final String expectedSum = sink.toString();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            File parquetMetaFile = new File(partDir, "_pm");
            try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(parquetMetaFile, "rw")) {
                raf.setLength(0);
            }
            Assert.assertEquals("_pm must be empty for this scenario", 0, parquetMetaFile.length());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
            }

            Assert.assertTrue("_pm not regenerated", parquetMetaFile.exists());
            Assert.assertTrue("_pm is empty", parquetMetaFile.length() > 0);
            assertQuery("SELECT sum(val) FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expectedSum);
        });
    }

    @Test
    public void testCheckpointRestoreRejectsTruncatedParquetFile() throws Exception {
        // If data.parquet on disk is SHORTER than _txn's recorded committed
        // size, the snapshot is truncated and the restore must fail with a
        // clear diagnostic rather than silently generating a malformed _pm.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            File dataParquet = new File(partDir, "data.parquet");
            // Truncate 32 bytes off to simulate a snapshot captured before the
            // parquet append completed.
            try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(dataParquet, "rw")) {
                raf.setLength(Math.max(0, dataParquet.length() - 32));
            }

            File parquetMetaFile = new File(partDir, "_pm");
            Assert.assertTrue("failed to delete _pm", parquetMetaFile.delete());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                    Assert.fail("should have thrown CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "restored parquet file is shorter than committed size");
                    // The diagnostic must name the failing partition, not just the table root.
                    TestUtils.assertContains(e.getFlyweightMessage(), partDir.getName());
                }
            }
        });
    }

    @Test
    public void testCheckpointRestoreRejectsTruncatedParquetFileWithPmPresent() throws Exception {
        // The committed-size check must fire even when the _pm sidecar was
        // restored alongside the partition: a snapshot can pair _txn with a
        // stale or truncated data.parquet (plus its matching old _pm), and
        // skipping the check would let the partition read garbage at query
        // time instead of failing the restore.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        val DOUBLE,
                        sym SYMBOL INDEX,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1.0, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2.0, 'B', '2024-01-01T12:00:00.000000Z'),
                    (3.0, 'A', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            TableToken tableToken = engine.verifyTableName("t");
            String dbRoot = engine.getConfiguration().getDbRoot();
            File tableDir = new File(dbRoot, tableToken.getDirName());
            File partDir = findParquetPartitionDir(tableDir, "2024-01-01");

            engine.clear();

            File dataParquet = new File(partDir, "data.parquet");
            try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(dataParquet, "rw")) {
                raf.setLength(Math.max(0, dataParquet.length() - 32));
            }

            Assert.assertTrue("_pm must exist for this scenario", new File(partDir, "_pm").exists());

            try (
                    Path tablePath = new Path().of(dbRoot).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
                    Assert.fail("should have thrown CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "restored parquet file is shorter than committed size");
                    // The diagnostic must name the failing partition, not just the table root.
                    TestUtils.assertContains(e.getFlyweightMessage(), partDir.getName());
                }
            }
        });
    }

    @Test
    public void testCheckpointRestoreReportsIndexRebuildFailureOfMultiByteColumn() throws Exception {
        // The restore logs the column of an index it cannot rebuild, then fails with the rebuild's error. A column name
        // with multi-byte characters must leave that log record valid UTF-8, or test log paranoia raises an error of
        // its own in place of the rebuild's.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE x (
                        "prix_unité" SYMBOL INDEX,
                        "符号😀" SYMBOL INDEX TYPE POSTING INCLUDE (v),
                        v LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO x VALUES
                    ('a', 'p', 1, '2024-01-01T00:00'),
                    ('b', 'q', 2, '2024-01-01T12:00'),
                    ('a', 'q', 3, '2024-01-02T00:00'),
                    ('b', 'p', 4, '2024-01-02T12:00')
                    """);
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final TableToken tableToken = engine.verifyTableName("x");
            final File tableDir = new File(configuration.getDbRoot(), tableToken.getDirName());
            final String parquetDir = findParquetPartitionDir(tableDir, "2024-01-01").getName();
            final String nativeDir = findNativePartitionDir(tableDir, "2024-01-02", "prix_unité.d").getName();
            final IndexFileFailingFacade failingFf = new IndexFileFailingFacade();
            final CairoConfiguration failingConfiguration = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return failingFf;
                }
            };
            // The partition directory and the file that cannot be created or opened, whether its creation (touch) fails
            // rather than its open, and the error the restore reports.
            final Object[][] failures = {
                    // the key file of a native partition's index
                    {nativeDir, "prix_unité.k", false, "could not open read-write [file="},
                    // the value file of a native partition's index
                    {nativeDir, "prix_unité.v", true, "could not create index value file [path="},
                    // the writer of a native partition's index
                    {nativeDir, "prix_unité.v", false, "could not open read-write [file="},
                    // the writer of a parquet partition's index
                    {parquetDir, "prix_unité.v", false, "could not open read-write [file="},
                    // the writer of a parquet partition's covering index
                    {parquetDir, "符号😀.pv.0", false, "could not open read-write [file="}
            };
            for (Object[] failure : failures) {
                final String file = Files.SEPARATOR + (String) failure[0] + Files.SEPARATOR + failure[1];
                engine.clear();
                failingFf.arm(file, (Boolean) failure[2]);
                try {
                    rebuildIndexesOnRestore(failingConfiguration, tableToken);
                    Assert.fail("the restore must fail on " + file);
                } catch (CairoException e) {
                    // The rebuild's own error, not one that a log record raised.
                    TestUtils.assertContains(e.getFlyweightMessage(), "error in parallel task: [");
                    TestUtils.assertContains(e.getFlyweightMessage(), "] " + failure[3]);
                    TestUtils.assertContains(e.getFlyweightMessage(), file + ']');
                } finally {
                    failingFf.disarm();
                }

                // Once the file can be created and opened again, the restore rebuilds every index.
                engine.clear();
                rebuildIndexesOnRestore(configuration, tableToken);
                assertQuery("SELECT v FROM x WHERE \"prix_unité\" = 'a'")
                        .noLeakCheck()
                        .withPlanContaining("on: prix_unité")
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |* 1 | └─Frame Scan | x     |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [v]
                                  1 - filter: prix_unité = 'a'
                                      selectivity: at least 1 of 2 sampled rows, threshold 1/4
                                """)
                        .returns("""
                                v
                                1
                                3
                                """);
                assertQuery("SELECT v FROM x WHERE \"符号😀\" = 'p'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("CoveringIndex on: 符号😀")
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |* 1 | └─Index Scan | x     |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [v]
                                  1 - keys: 符号😀 = 'p'
                                      covering index: 符号😀
                                """)
                        .returns("""
                                v
                                1
                                4
                                """);
            }
        });
    }

    @Test
    public void testCheckpointRestoreSkipsDeltaProbeWithoutDeltaState() throws Exception {
        // Neither the checkpoint nor the live _txn flags Delta state, so restore looks into no
        // partition directory for Delta files.
        final AtomicInteger deltaProbes = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                if (Utf8s.endsWithAscii(path, Files.SEPARATOR + DeltaCheckpoint.DIRECTORY_NAME)) {
                    deltaProbes.incrementAndGet();
                }
                return super.exists(path);
            }
        };
        assertMemoryLeak(ff, () -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id1");
            execute("create table test (ts timestamp, x long) timestamp(ts) partition by day");
            execute("insert into test select timestamp_sequence('2023-09-20', 86400000000L), x from long_sequence(5)");
            execute("checkpoint create");
            execute("insert into test values ('2023-09-30', 6)");

            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id2");
            deltaProbes.set(0);
            engine.checkpointRecover();
            Assert.assertEquals(0, deltaProbes.get());

            assertQuery("select count() from test").noLeakCheck().expectSize().noRandomAccess().returns("count\n5\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoresDroppedView() throws Exception {
        final String snapshotId = "id1";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:39:01.933062Z', 'foobar', 42);");
            drainWalQueue();

            execute("create view v as select * from test where val > 0;");

            drainViewQueue();

            // sanity check: the view exists and works
            assertQuery("select count() from views() where view_name = 'v';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            assertQuery("select count() from v;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");

            execute("checkpoint create;");

            // drop the view after checkpoint
            execute("drop view v;");
            drainWalAndViewQueues();

            assertQuery("select count() from views() where view_name = 'v';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            // the dropped view should be restored
            assertQuery("select count() from views() where view_name = 'v';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            assertQuery("v;")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tname\tval
                            2023-09-20T12:39:01.933062Z\tfoobar\t42
                            """);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoresDroppedWalTable() throws Exception {
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:39:01.933062Z', 'foobar', 42);");
            drainWalQueue();

            execute("checkpoint create;");

            execute("drop table test;");
            drainWalQueue();

            assertQuery("select count() from tables() where table_name = 'test';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            // Release readers, writers and table name registry files, but keep the snapshot dir around.
            engine.clear();
            engine.closeNameRegistry();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();

            drainWalQueue();

            // Dropped table should be there.
            assertQuery("select count() from tables() where table_name = 'test';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            assertQuery("test;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tname\tval
                            2023-09-20T12:39:01.933062Z\tfoobar\t42
                            """);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoresLiveView() throws Exception {
        final String snapshotId = "id1";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            execute("CREATE TABLE trades (symbol SYMBOL, price DOUBLE, ts TIMESTAMP)" +
                    " TIMESTAMP(ts) PARTITION BY HOUR WAL");
            drainWalQueue();

            execute("CREATE LIVE VIEW live_rn FLUSH EVERY 1s START FROM NOW AS" +
                    " SELECT symbol, price, ts, row_number() OVER w AS rn" +
                    " FROM trades" +
                    " WINDOW w AS (PARTITION BY symbol ORDER BY ts ANCHOR DAILY '00:00')");

            execute("CHECKPOINT CREATE;");

            // Restore from the checkpoint.
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            // The live view token should be restored and identified as LIVE_VIEW.
            TableToken lvToken = engine.getTableTokenIfExists("live_rn");
            Assert.assertNotNull("live view token should be restored", lvToken);
            Assert.assertTrue("restored token should be a live view", lvToken.isLiveView());

            // _lv definition file should exist in db root.
            try (Path p = new Path()) {
                p.of(configuration.getDbRoot()).concat(lvToken.getDirName()).concat(LiveViewDefinition.LIVE_VIEW_DEFINITION_FILE_NAME).$();
                Assert.assertTrue("_lv file should exist after restore", TestFilesFacadeImpl.INSTANCE.exists(p.$()));
            }

            // _lv.s state file should exist in db root.
            try (Path p = new Path()) {
                p.of(configuration.getDbRoot()).concat(lvToken.getDirName()).concat(io.questdb.cairo.lv.LiveViewState.LIVE_VIEW_STATE_FILE_NAME).$();
                Assert.assertTrue("_lv.s file should exist after restore", TestFilesFacadeImpl.INSTANCE.exists(p.$()));
            }

            // _meta file should exist in db root.
            try (Path p = new Path()) {
                p.of(configuration.getDbRoot()).concat(lvToken.getDirName()).concat(TableUtils.META_FILE_NAME).$();
                Assert.assertTrue("_meta file should exist after restore", TestFilesFacadeImpl.INSTANCE.exists(p.$()));
            }

            execute("CHECKPOINT RELEASE;");
        });
    }

    @Test
    public void testCheckpointRestoreLoadsUnappliedRefreshBelowViewChange() throws Exception {
        // A checkpoint taken while the view's WAL holds a refresh commit and a view SET TTL above it, both unapplied,
        // restores them unapplied. The restored view loads the refresh commit's position, not the older one of the
        // checkpoint's _mv.s, applies its WAL and refreshes on.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price VALUES('a', 1.0, '2024-09-13T00:10')");
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("price_1h");
            Assert.assertEquals(1, engine.getMatViewStateStore().getViewState(viewToken).getLastRefreshBaseTxn());
            execute("INSERT INTO base_price VALUES('b', 2.0, '2024-09-13T01:10')");
            drainWalQueue();
            // the refresh job commits the refresh of base txn 2, the WAL apply job does not apply it
            drainMatViewQueue(engine);
            Assert.assertEquals(2, engine.getMatViewStateStore().getViewState(viewToken).getLastRefreshBaseTxn());
            execute("ALTER MATERIALIZED VIEW price_1h SET TTL 1000 DAYS");
            Assert.assertTrue(engine.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn() < engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn());
            final int baseTableId = engine.verifyTableName("base_price").getTableId();

            execute("CHECKPOINT CREATE");

            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            final MatViewState viewState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            Assert.assertNotNull(viewState);
            Assert.assertFalse(viewState.isInvalid());
            Assert.assertEquals(2, viewState.getLastRefreshBaseTxn());
            Assert.assertEquals(baseTableId, viewState.getBaseTableId());
            execute("CHECKPOINT RELEASE");

            drainWalAndMatViewQueues();
            execute("INSERT INTO base_price VALUES('c', 3.0, '2024-09-13T02:10')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT view_status, refresh_base_table_txn, base_table_txn FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_status\trefresh_base_table_txn\tbase_table_txn
                            valid\t3\t3
                            """);
            assertQuery("price_1h ORDER BY ts")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-13T00:00:00.000000Z
                            b\t2.0\t2024-09-13T01:00:00.000000Z
                            c\t3.0\t2024-09-13T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCheckpointRestoresMatViewBaseTableId() throws Exception {
        // The view's persisted base table id survives a checkpoint restore, so the restored view keeps refreshing
        // from its base table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h AS SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h");
            drainWalAndMatViewQueues();
            final int baseTableId = engine.verifyTableName("base_price").getTableId();
            Assert.assertEquals(baseTableId, engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h")).getBaseTableId());

            execute("CHECKPOINT CREATE");

            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            final MatViewState viewState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            Assert.assertNotNull(viewState);
            Assert.assertEquals(baseTableId, viewState.getBaseTableId());
            Assert.assertFalse(viewState.isInvalid());
            execute("CHECKPOINT RELEASE");

            execute("INSERT INTO base_price VALUES('a', 10.0, '2024-09-13T13:00')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT view_status FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\nvalid\n");
            assertQuery("price_1h ORDER BY ts")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tprice\tts
                            a\t9.0\t2024-09-13T12:00:00.000000Z
                            a\t10.0\t2024-09-13T13:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCheckpointRestoresMatViewFrozenBoundaryFloor() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z");
            execute(
                    "CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) " +
                            "TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-13T12:00')");
            drainWalQueue();
            execute(
                    "CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS " +
                            "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h"
            );
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            final long expectedFloor = parseFloorPartialTimestamp("2024-09-11T12:00:00.000000Z");
            TableToken viewToken = engine.verifyTableName("price_1h");
            MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertEquals(expectedFloor, viewState.getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(48, viewState.getLastRefreshFrozenBoundaryLimitHoursOrMonths());

            execute("CHECKPOINT CREATE");

            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            viewToken = engine.verifyTableName("price_1h");
            viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertEquals(expectedFloor, viewState.getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(48, viewState.getLastRefreshFrozenBoundaryLimitHoursOrMonths());
            execute("CHECKPOINT RELEASE");
        });
    }

    @Test
    public void testCheckpointRestoresMatViewFrozenZoneState() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z");
            execute(
                    "CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) " +
                            "TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute(
                    "INSERT INTO base_price VALUES" +
                            "('a', 5.0, '2024-09-10T12:00')" +
                            ",('a', 7.0, '2024-09-12T12:00')" +
                            ",('a', 9.0, '2024-09-13T12:00')"
            );
            drainWalQueue();
            execute(
                    "CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS " +
                            "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h"
            );
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalQueue();

            // Checkpoint the bootstrap window before the first refresh. The apply
            // path must persist the frontier even though no refresh state exists yet.
            execute("INSERT INTO price_1h VALUES('a', 1.0, '2024-09-10T18:00')");
            drainWalQueue();

            final long expectedFloor = Numbers.LONG_NULL;
            final long expectedFrontier = parseFloorPartialTimestamp("2024-09-12T19:00:00.000000Z");
            TableToken viewToken = engine.verifyTableName("price_1h");
            MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertEquals(expectedFloor, viewState.getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(expectedFrontier, viewState.getBackfillFrontier());

            execute("CHECKPOINT CREATE");

            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            viewToken = engine.verifyTableName("price_1h");
            viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertEquals(expectedFloor, viewState.getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(expectedFrontier, viewState.getBackfillFrontier());

            // Retreat max(base_ts) after restore and verify the restored frozen
            // state still prevents FULL refresh from deleting the backfill.
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-13'");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            assertQuery("price_1h ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T18:00:00.000000Z
                            a\t7.0\t2024-09-12T12:00:00.000000Z
                            """);
            execute("CHECKPOINT RELEASE");
        });
    }

    @Test
    public void testCheckpointRestoresMatViewMetaFiles() throws Exception {
        assertMemoryLeak(() -> {
            testCheckpointCreateCheckTableMetadataFiles(
                    "create table base_price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL",
                    null,
                    "base_price"
            );
            String viewSql = "select sym, last(price) as price, ts from base_price sample by 1h";
            String sql = "create materialized view price_1h as (" + viewSql + ") partition by DAY";

            execute(sql);

            assertQuery("select view_name,refresh_type,base_table_name from materialized_views();")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name
                            price_1h\timmediate\tbase_price
                            """);

            execute("checkpoint create");

            execute("alter materialized view price_1h SET REFRESH MANUAL");
            drainWalQueue();

            assertQuery("select view_name,refresh_type,base_table_name from materialized_views();")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name
                            price_1h\tmanual\tbase_price
                            """);


            // Release readers, writers and table name registry files, but keep the snapshot dir around.
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            assertQuery("select view_name,refresh_type,base_table_name from materialized_views();")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\trefresh_type\tbase_table_name
                            price_1h\timmediate\tbase_price
                            """);


            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointRestoresNestedViews() throws Exception {
        final String snapshotId = "id1";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            // 1. Create base table with data
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:00:00.000000Z', 'a', 10);");
            execute("insert into test values ('2023-09-20T13:00:00.000000Z', 'b', 20);");
            execute("insert into test values ('2023-09-20T14:00:00.000000Z', 'c', 30);");
            drainWalQueue();

            // 2. Create view_a: selects rows with val > 5 (returns a, b, c)
            execute("create view view_a as select name, val from test where val > 5;");
            drainViewQueue();

            // 3. Create view_b: selects from view_a with val > 15 (returns b, c)
            execute("create view view_b as select name, val from view_a where val > 15;");
            drainViewQueue();

            // 4. Verify both views work correctly
            assertQuery("view_a;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            a\t10
                            b\t20
                            c\t30
                            """);
            assertQuery("view_b;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            b\t20
                            c\t30
                            """);

            // 5. Checkpoint
            execute("checkpoint create;");

            // 6. Drop both views
            execute("drop view view_b;");
            execute("drop view view_a;");
            drainViewQueue();

            // 7. Verify neither view exists
            assertQuery("select count() from views() where view_name = 'view_a';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");
            assertQuery("select count() from views() where view_name = 'view_b';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            // 8. Restore from checkpoint
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            // 9. Verify both views are restored
            assertQuery("select count() from views() where view_name = 'view_a';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            assertQuery("select count() from views() where view_name = 'view_b';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");

            // 10. Verify view_a returns correct data (a, b, c)
            assertQuery("view_a;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            a\t10
                            b\t20
                            c\t30
                            """);

            // 11. Verify view_b returns correct data (b, c) - the nested view chain works
            assertQuery("view_b;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            b\t20
                            c\t30
                            """);

            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoresPreferencesStore() throws Exception {
        File dir1 = temp.newFolder("server1_prefs");
        File dir2 = temp.newFolder("server2_prefs");

        // Server 1: Set preferences and create checkpoint
        try (TestServerMain server1 = startServerMain(dir1.getAbsolutePath())) {
            SettingsStore settingsStore = server1.getEngine().getSettingsStore();

            // Set preferences
            try (DirectUtf8Sink preferencesJson = new DirectUtf8Sink(128)) {
                preferencesJson.put("{\"instance_name\":\"My Test Instance\",\"instance_type\":\"production\"}");
                settingsStore.save(preferencesJson, SettingsStore.Mode.OVERWRITE, 0L);
            }

            // Verify preferences were saved (using observe() to avoid registering persistent listener)
            Assert.assertEquals(1, settingsStore.getVersion());
            settingsStore.observe(prefs -> {
                Assert.assertEquals("My Test Instance", prefs.get("instance_name").toString());
                Assert.assertEquals("production", prefs.get("instance_type").toString());
            });

            server1.execute("CHECKPOINT CREATE");
            copyDirectory(dir1, dir2);
            server1.execute("CHECKPOINT RELEASE");

            // Modify preferences after checkpoint (in source dir - won't affect dir2)
            try (DirectUtf8Sink preferencesJson = new DirectUtf8Sink(128)) {
                preferencesJson.put("{\"instance_name\":\"Modified Instance\",\"instance_type\":\"development\"}");
                settingsStore.save(preferencesJson, SettingsStore.Mode.OVERWRITE, 1L);
            }
            Assert.assertEquals(2, settingsStore.getVersion());
        }

        // Manually modify the preferences file in dir2 to simulate post-checkpoint changes
        try (SettingsStore tempStore = new SettingsStore(
                new DefaultCairoConfiguration(dir2.getAbsolutePath() + Files.SEPARATOR + "db"))) {
            tempStore.init();
            try (DirectUtf8Sink preferencesJson = new DirectUtf8Sink(128)) {
                preferencesJson.put("{\"instance_name\":\"Modified Instance\",\"instance_type\":\"development\"}");
                tempStore.save(preferencesJson, SettingsStore.Mode.OVERWRITE, 1L);
            }
            Assert.assertEquals(2, tempStore.getVersion());
        }

        // Create trigger file to force checkpoint recovery in dir2
        try (Path triggerPath = new Path().of(dir2.getAbsolutePath()).concat(TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME)) {
            Files.touch(triggerPath.$());
        }

        // Server 2: Start with trigger file - should restore preferences from checkpoint
        try (TestServerMain server2 = startServerMain(dir2.getAbsolutePath())) {
            SettingsStore settingsStore = server2.getEngine().getSettingsStore();

            // Verify preferences were restored to checkpoint state
            Assert.assertEquals("Preferences version should be restored", 1, settingsStore.getVersion());
            settingsStore.registerListener(prefs -> {
                Assert.assertEquals("My Test Instance", prefs.get("instance_name").toString());
                Assert.assertEquals("production", prefs.get("instance_type").toString());
            });
        }
    }

    @Test
    public void testCheckpointRestoresRenamedWalTableName() throws Exception {
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:39:01.933062Z', 'foobar', 42);");
            drainWalQueue();

            execute("checkpoint create;");

            execute("rename table test to test2;");

            drainWalQueue();

            assertQuery("select count() from tables() where table_name = 'test';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");
            assertQuery("select count() from tables() where table_name = 'test2';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");

            // Release readers, writers and table name registry files, but keep the snapshot dir around.
            engine.clear();
            engine.closeNameRegistry();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();

            drainWalQueue();

            // Renamed table should be there under the original name.
            assertQuery("select count() from tables() where table_name = 'test';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            assertQuery("select count() from tables() where table_name = 'test2';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoresTruncatedWalTable() throws Exception {
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values (now(), 'foobar', 42);");
            drainWalQueue();

            execute("checkpoint create;");

            execute("truncate table test;");
            drainWalQueue();

            assertQuery("select count() from test;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            drainWalQueue();

            // Dropped rows should be there.
            assertQuery("select count() from test;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoreRollsBackV1TxnLog() throws Exception {
        // Recovery rolls the V1 txnlog's tail back to the checkpoint and leaves the dropped record past the
        // tail. The txn number it held must go to the next commit, with the next commit's content.
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            execute("CREATE TABLE test (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO test VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            execute("INSERT INTO test VALUES ('2024-01-02T00:00:00.000000Z', 2)");
            drainWalQueue();
            execute("CHECKPOINT CREATE");
            execute("INSERT INTO test VALUES ('2024-01-03T00:00:00.000000Z', 3)");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("test");
            Assert.assertEquals(WalUtils.WAL_SEQUENCER_FORMAT_VERSION_V1, readSeqFileInt(tableToken, WalUtils.TXNLOG_FILE_NAME, 0));

            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();
            Assert.assertEquals(2, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogFile.MAX_TXN_OFFSET_64));

            drainWalQueue();
            assertQuery("SELECT count() FROM test")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n2\n");
            engine.checkpointRelease();

            execute("INSERT INTO test VALUES ('2024-01-04T00:00:00.000000Z', 4)");
            drainWalQueue();
            Assert.assertEquals(3, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogFile.MAX_TXN_OFFSET_64));
            assertQuery("SELECT val FROM test")
                    .noLeakCheck()
                    .expectSize()
                    .returns("val\n1\n2\n4\n");
        });
    }

    @Test
    public void testCheckpointRestoreLeavesNoRolledBackRecordUnderTheNextAppend() throws Exception {
        // The restore lowers the V1 tail and leaves the rolled-back record past it. The next append writes over
        // it; a power loss that persists the header but not that record's sector must show zeros there.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 0);
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id1");
            execute("CREATE TABLE test (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 0; i < 20; i++) {
                execute("INSERT INTO test VALUES (" + i + ", " + i + ")");
            }
            drainWalQueue();
            execute("CHECKPOINT CREATE");
            execute("INSERT INTO test VALUES (100, 100)");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("test");
            final java.nio.file.Path txnLog = java.nio.file.Paths.get(configuration.getDbRoot(), tableToken.getDirName(), WalUtils.SEQ_DIR, WalUtils.TXNLOG_FILE_NAME);

            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id2");
            engine.checkpointRecover();
            final long keptTxn = readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogFile.MAX_TXN_OFFSET_64);
            final int recordSize = (int) TableTransactionLogV1.RECORD_SIZE;
            final int offset = (int) (TableTransactionLogFile.HEADER_SIZE + keptTxn * recordSize);
            Assert.assertTrue("the record must not share the header's sector", offset >= 512);
            final byte[] rolledBack = Arrays.copyOfRange(java.nio.file.Files.readAllBytes(txnLog), offset, offset + recordSize);
            Assert.assertFalse("precondition: the restore leaves the rolled-back record", Arrays.equals(rolledBack, new byte[recordSize]));

            // The record's bytes as of the last flush of the log, which is what a power loss leaves. NOSYNC
            // flushes the log only with fdatasync here.
            final byte[][] onDisk = {rolledBack};
            final FilesFacade ffBefore = AbstractCairoTest.ff;
            AbstractCairoTest.ff = new TestFilesFacadeImpl() {
                private final Set<Long> fds = new HashSet<>();

                @Override
                public boolean close(long fd) {
                    fds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public void fdatasync(long fd) {
                    super.fdatasync(fd);
                    onFlush(fd);
                }

                @Override
                public void fsync(long fd) {
                    super.fsync(fd);
                    onFlush(fd);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    return track(name, super.openRW(name, opts));
                }

                @Override
                public long openRWExisting(LPSZ name) {
                    return track(name, super.openRWExisting(name));
                }

                private void onFlush(long fd) {
                    if (fds.contains(fd)) {
                        try {
                            onDisk[0] = Arrays.copyOfRange(java.nio.file.Files.readAllBytes(txnLog), offset, offset + recordSize);
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }
                }

                private long track(LPSZ name, long fd) {
                    if (fd > -1 && Utf8s.containsAscii(name, tableToken.getDirName()) && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME)) {
                        fds.add(fd);
                    }
                    return fd;
                }
            };
            final byte[] image;
            final byte[] recordOnDisk;
            try {
                // The first open after the restore, and the append over the rolled-back record.
                execute("INSERT INTO test VALUES (200, 200)");
                Assert.assertEquals(keptTxn + 1, engine.getTableSequencerAPI().lastTxn(tableToken));
                // The power loss comes before the sequencer's clean close, whose flush covers the appended record.
                image = java.nio.file.Files.readAllBytes(txnLog);
                recordOnDisk = onDisk[0];
                engine.releaseInactive();
                engine.getTableSequencerAPI().releaseAll();
            } finally {
                AbstractCairoTest.ff = ffBefore;
            }
            engine.checkpointRelease();

            System.arraycopy(recordOnDisk, 0, image, offset, recordSize);
            java.nio.file.Files.write(txnLog, image);
            Assert.assertEquals("the rolled-back record came back after a torn append", keptTxn, engine.getTableSequencerAPI().lastTxn(tableToken));
        });
    }

    @Test
    public void testCheckpointRestoreLowersTheV2FieldAndSlotWithTheMaxTxn() throws Exception {
        // The restore lowers a V2 log's max txn under records an ADAPTIVE run flushed. The flushed-through field and
        // the slot next to it go down with it, in the same sector: the records an older binary appends after a
        // downgrade then sit above the slot and are trusted at the next open, instead of being cut as torn.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 0);
            setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 4);
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id1");
            execute("CREATE TABLE test (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 0; i < 10; i++) {
                execute("INSERT INTO test VALUES (" + i + ", " + i + ")");
            }
            drainWalQueue();
            execute("CHECKPOINT CREATE");
            for (int i = 10; i < 13; i++) {
                execute("INSERT INTO test VALUES (" + i + ", " + i + ")");
            }
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("test");
            Assert.assertEquals(13, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogFile.MAX_TXN_OFFSET_64));
            Assert.assertEquals(14, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogV2.UNSYNCED_FROM_TXN_OFFSET_64));
            Assert.assertEquals(13, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogV2.KNOWN_MAX_TXN_OFFSET_64));

            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id2");
            engine.checkpointRecover();
            Assert.assertEquals(10, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogFile.MAX_TXN_OFFSET_64));
            Assert.assertEquals("the field follows the max txn", 11, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogV2.UNSYNCED_FROM_TXN_OFFSET_64));
            Assert.assertEquals("the slot follows the max txn", 10, readSeqFileLong(tableToken, WalUtils.TXNLOG_FILE_NAME, TableTransactionLogV2.KNOWN_MAX_TXN_OFFSET_64));
            engine.checkpointRelease();

            execute("INSERT INTO test VALUES (100, 100)");
            Assert.assertEquals(11, engine.getTableSequencerAPI().lastTxn(tableToken));
        });
    }

    @Test
    public void testCheckpointRestoresViewDefinition() throws Exception {
        final String snapshotId = "id1";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            // 1. Create base table with data
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:00:00.000000Z', 'a', 10);");
            execute("insert into test values ('2023-09-20T13:00:00.000000Z', 'b', 20);");
            execute("insert into test values ('2023-09-20T14:00:00.000000Z', 'c', 30);");
            drainWalQueue();

            // 2. Create view with predicate (val > 15) - should return 'b' and 'c'
            execute("create view v as select name, val from test where val > 15;");
            drainViewQueue();

            // Validate the view returns expected data
            assertQuery("v;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            b\t20
                            c\t30
                            """);

            // 3. Checkpoint
            execute("checkpoint create;");

            // 4. Drop the view and create a new one with the same name but different predicate (val > 25)
            execute("drop view v;");
            drainViewQueue();

            execute("create view v as select name, val from test where val > 25;");
            drainViewQueue();

            // 5. Validate the new view returns different data (only 'c')
            assertQuery("v;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            c\t30
                            """);

            // 6. Restore from the checkpoint
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            // 7. Validate the view uses the predicate from before the checkpoint (val > 15)
            assertQuery("v;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            b\t20
                            c\t30
                            """);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRestoresViewWithBaseTableData() throws Exception {
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:00:00.000000Z', 'a', 10);");
            execute("insert into test values ('2023-09-20T13:00:00.000000Z', 'b', 20);");
            drainWalQueue();

            execute("create view test_view as select name, val from test where val > 15;");

            assertQuery("test_view;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            b\t20
                            """);

            execute("checkpoint create;");

            // insert more data after checkpoint
            execute("insert into test values ('2023-09-20T14:00:00.000000Z', 'c', 30);");
            drainWalQueue();

            // view should now show 2 rows
            assertQuery("select count() from test_view;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n2\n");

            // Recover from checkpoint
            engine.clear();
            engine.closeNameRegistry();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            // After recovery, view should only show data from checkpoint time (1 row)
            assertQuery("test_view;")
                    .noLeakCheck()
                    .returns("""
                            name\tval
                            b\t20
                            """);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointRetriesLockedNeverRefreshedMatView() throws Exception {
        // CHECKPOINT CREATE waits for a never-refreshed view whose readers are locked, and once they unlock, writes the
        // view again, into the checkpoint: the live view keeps no state file and stays valid, the checkpoint holds the
        // view's definition and no state, and the next checkpoint succeeds.
        assertMemoryLeak(() -> {
            final String viewSql = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h";
            createNeverRefreshedMatView(viewSql);
            final TableToken viewToken = engine.verifyTableName("price_1h");
            engine.releaseInactive();
            Assert.assertTrue(engine.lockReadersByTableToken(viewToken));
            final AtomicBoolean isUnlockedAtCheck = new AtomicBoolean();
            // the checkpoint's first check is the one of its wait for the locked view
            try (NetworkSqlExecutionCircuitBreaker unlockingCircuitBreaker = new NetworkSqlExecutionCircuitBreaker(engine, circuitBreakerConfiguration) {
                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    if (!isUnlockedAtCheck.get()) {
                        engine.unlockReaders(viewToken);
                        isUnlockedAtCheck.set(true);
                    }
                }

                @Override
                protected boolean testConnection(long fd) {
                    return false;
                }
            }) {
                engine.checkpointCreate(unlockingCircuitBreaker, false);
            } finally {
                if (!isUnlockedAtCheck.get()) {
                    engine.unlockReaders(viewToken);
                }
            }
            Assert.assertTrue(isUnlockedAtCheck.get());
            assertNoLiveMatViewState(viewToken);
            path.trimTo(rootLen).concat(viewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
            Assert.assertFalse(TestFilesFacadeImpl.INSTANCE.exists(path.$()));
            Assert.assertEquals(viewSql, readCheckpointedMatViewDefinition(configuration.getCheckpointRoot(), viewToken).getMatViewSql());
            assertMatViewValid();
            execute("CHECKPOINT RELEASE");
            execute("CHECKPOINT CREATE");
            execute("CHECKPOINT RELEASE");
        });
    }

    @Test
    public void testCheckpointStatus() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            in_progress\tstarted_at
                            false\t
                            """);

            execute("checkpoint create");

            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            in_progress\tstarted_at
                            true\t1970-01-01T00:00:00.000000Z
                            """);

            execute("checkpoint release");

            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            in_progress\tstarted_at
                            false\t
                            """);
        });
    }

    @Test
    public void testValidateCheckpointCreateDoesNotCreate() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            final String notInProgress = """
                    in_progress\tstarted_at
                    false\t
                    """;
            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(notInProgress);

            // Validation compiles CHECKPOINT CREATE but must not start a checkpoint.
            validateOnly("checkpoint create");
            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(notInProgress);

            // Real execution starts the checkpoint.
            execute("checkpoint create");
            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            in_progress\tstarted_at
                            true\t1970-01-01T00:00:00.000000Z
                            """);

            execute("checkpoint release");
        });
    }

    @Test
    public void testValidateCheckpointReleaseDoesNotRelease() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("checkpoint create");
            final String inProgress = """
                    in_progress\tstarted_at
                    true\t1970-01-01T00:00:00.000000Z
                    """;
            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(inProgress);

            // Validation compiles CHECKPOINT RELEASE but must not end the checkpoint.
            validateOnly("checkpoint release");
            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(inProgress);

            // Real execution releases the checkpoint.
            execute("checkpoint release");
            assertQuery("select * from checkpoint_status();")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            in_progress\tstarted_at
                            false\t
                            """);
        });
    }

    @Test
    public void testCheckpointUnknownSubOptionFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");
            assertQuery("checkpoint commit")
                    .fails(11, "'create' or 'release' expected");
        });
    }

    @Test
    public void testCheckpointViewMetadataFiles() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("create view test_view as select * from test;");

            execute("checkpoint create;");

            // view directory exists in checkpoint
            TableToken viewToken = engine.getTableTokenIfExists("test_view");
            Assert.assertNotNull(viewToken);

            path.trimTo(rootLen).concat(viewToken.getDirName()).slash$();
            Assert.assertTrue("View directory should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // _view file exists
            path.trimTo(rootLen).concat(viewToken.getDirName()).concat("_view").$();
            Assert.assertTrue("_view file should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // check txn_seq directory exists (views have sequencers)
            path.trimTo(rootLen).concat(viewToken.getDirName()).concat(WalUtils.SEQ_DIR).slash$();
            Assert.assertTrue("txn_seq directory should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            // check txn_seq/_meta file exists
            path.trimTo(rootLen).concat(viewToken.getDirName()).concat(WalUtils.SEQ_DIR).concat(TableUtils.META_FILE_NAME).$();
            Assert.assertTrue("txn_seq/_meta file should exist in checkpoint", TestFilesFacadeImpl.INSTANCE.exists(path.$()));

            execute("checkpoint release;");
        });
    }

    @Test
    public void testCheckpointWithTableDropAndTableCreate() throws Exception {
        final String snapshotId = "id1";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            // 1. Create base table with data
            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:00:00.000000Z', 'a', 10);");
            execute("insert into test values ('2023-09-20T13:00:00.000000Z', 'b', 20);");
            execute("insert into test values ('2023-09-20T14:00:00.000000Z', 'c', 30);");
            drainWalQueue();

            // 2. Checkpoint
            execute("checkpoint create;");

            // 3. Drop table and create a new one after checkpoint
            execute("drop table test;");
            drainWalQueue();
            drainPurgeJob();

            execute("create table tiesto (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");

            // 4. Restore from the checkpoint
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            execute("CHECKPOINT RELEASE;");

            // 5. Validate the restored table exists and new table does not
            assertQuery("test;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts	name	val
                            2023-09-20T12:00:00.000000Z	a	10
                            2023-09-20T13:00:00.000000Z	b	20
                            2023-09-20T14:00:00.000000Z	c	30
                            """);

            assertQuery("tiesto;")
                    .fails(0, "table does not exist [table=tiesto]");
        });
    }

    @Test
    public void testCheckpointWithViewAlters() throws Exception {
        final String snapshotId = "id1";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            execute("create table test (ts timestamp, name symbol, val int) timestamp(ts) partition by day wal;");
            execute("insert into test values ('2023-09-20T12:39:01.933062Z', 'foobar', 42);");
            execute("create view v as select * from test where val > 0;");
            drainWalAndViewQueues();

            execute("alter view v as select * from test where val > 18;");
            drainWalAndViewQueues();

            // sanity check: the view exists and works
            assertQuery("select count() from views() where view_name = 'v';")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
            assertQuery("select count() from v;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");

            execute("checkpoint create;");

            execute("alter view v as select * from test where val > 100;");
            drainWalAndViewQueues();

            assertQuery("select count() from v;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();

            // the dropped view should be restored
            assertQuery("select count() from v;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");

            final TableToken viewToken = engine.getTableTokenIfExists("v");
            final ViewDefinition viewDefinition = engine.getViewGraph().getViewDefinition(viewToken);
            Assert.assertNotNull(viewDefinition);
            Assert.assertEquals("select * from test where val > 18;", viewDefinition.getViewSql());
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken));

            engine.checkpointRelease();
            assertQuery("select count() from v;")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n1\n");
        });
    }

    @Test
    public void testFailFastWhenCannotCopyRegistryFile() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select rnd_str(2,3,0) a, rnd_symbol('A','B','C') b, x c from long_sequence(3))"
            );

            execute("checkpoint create");

            engine.clear();
            createTriggerFile();
            testFilesFacade.errorOnRegistryFileCopy = true;
            try {
                engine.checkpointRecover();
                Assert.fail("Exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getMessage(), "Could not copy registry file");
            } finally {
                testFilesFacade.errorOnRegistryFileCopy = false;
            }
            engine.checkpointRelease();
        });
    }

    @Test
    public void testFailFastWhenCannotRemoveRegistryFile() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select rnd_str(2,3,0) a, rnd_symbol('A','B','C') b, x c from long_sequence(3))"
            );

            execute("checkpoint create");

            engine.clear();
            createTriggerFile();
            testFilesFacade.errorOnRegistryFileRemoval = true;
            try {
                engine.checkpointRecover();
                Assert.fail("Exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getMessage(), "Could not remove registry file");
            } finally {
                testFilesFacade.errorOnRegistryFileRemoval = false;
            }
            engine.checkpointRelease();
        });
    }

    @Test
    public void testFailFastWhenCannotRemoveTriggerFile() throws Exception {
        assertMemoryLeak(() -> {
            testFilesFacade.errorOnTriggerFileRemoval = true;

            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select rnd_str(2,3,0) a, rnd_symbol('A','B','C') b, x c from long_sequence(3))"
            );

            execute("checkpoint create");

            engine.clear();
            createTriggerFile();
            try {
                engine.checkpointRecover();
                Assert.fail("Exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getMessage(), "could not remove restore trigger file");
            }
            engine.checkpointRelease();
        });
    }

    @Test
    public void testFailFastWhenTriggerFailExistsButThereIsNoCheckpointDirectory() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select rnd_str(2,3,0) a, rnd_symbol('A','B','C') b, x c from long_sequence(3))"
            );

            engine.clear();
            createTriggerFile();
            try {
                engine.checkpointRecover();
                Assert.fail("Exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getMessage(), "checkpoint directory does not exist");
            }
        });
    }

    @Test
    public void testFailFastWhenTriggerFailExistsButThereIsNoCheckpointMetadataFile() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select rnd_str(2,3,0) a, rnd_symbol('A','B','C') b, x c from long_sequence(3))"
            );

            execute("checkpoint create");

            Assert.assertTrue(engine.isWalPurgeJobLocked());

            path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory());
            FilesFacade ff = configuration.getFilesFacade();
            ff.removeQuiet(path.concat(TableUtils.CHECKPOINT_META_FILE_NAME).$());

            engine.clear();
            createTriggerFile();
            try {
                engine.checkpointRecover();
                Assert.fail("Exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getMessage(), "checkpoint metadata file does not exist");
            }
            engine.checkpointRelease();

            Assert.assertFalse(engine.isWalPurgeJobLocked());
        });
    }

    @Test
    public void testIncrementalCheckpointPrepareCutsMatViewIntervalsAtTruncate() throws Exception {
        // The checkpoint merges the base's WAL gap into the view's cached intervals with the refresh's TRUNCATE cut:
        // the interval of the row written before the truncate goes, from the cache and from the gap, and only the
        // interval of the row written after it stays. The restored view keeps its rows from before the truncate.
        assertMemoryLeak(() -> assertCheckpointCutsMatViewIntervalsAtTruncate(true));
    }

    @Test
    public void testIncrementalCheckpointPrepareCutsMatViewIntervalsAtTruncateWithoutLaterRows() throws Exception {
        // With no row after the truncate, the cut leaves the checkpointed cache empty.
        assertMemoryLeak(() -> assertCheckpointCutsMatViewIntervalsAtTruncate(false));
    }

    @Test
    public void testIncrementalCheckpointPrepareKeepsMatViewIntervalsWithoutDataInGap() throws Exception {
        // A gap that holds no data transaction and no truncate adds no interval: the checkpoint keeps the view's
        // cached interval and moves its cache position to the checkpoint's base txn.
        assertMemoryLeak(() -> {
            execute("create table base_price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("create materialized view price_1h refresh manual as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY");
            execute("insert into base_price values ('BTC', 100.0, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            execute("refresh materialized view price_1h incremental");
            drainWalAndMatViewQueues();

            final TableToken baseTableToken = engine.verifyTableName("base_price");
            final TableToken matViewToken = engine.verifyTableName("price_1h");
            execute("insert into base_price values ('BTC', 200.0, '2024-01-01T01:00:00.000000Z')");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueUpdateRefreshIntervals(matViewToken);
            drainWalAndMatViewQueues();

            // An UPDATE that changes no row is a SQL transaction without data.
            execute("update base_price set price = 0 where price < 0");
            drainWalQueue();
            final long seqTxn = engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getSeqTxn();

            engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
            try (
                    Path checkpointPath = new Path();
                    io.questdb.cairo.file.BlockFileReader reader = new io.questdb.cairo.file.BlockFileReader(configuration)
            ) {
                checkpointPath.of(configuration.getCheckpointRoot())
                        .concat(configuration.getDbDirectory())
                        .concat(matViewToken)
                        .concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
                reader.of(checkpointPath.$());
                final io.questdb.cairo.mv.MatViewStateReader stateReader = new io.questdb.cairo.mv.MatViewStateReader();
                stateReader.of(reader, matViewToken);

                Assert.assertEquals(seqTxn, stateReader.getRefreshIntervalsBaseTxn());
                final long cachedTs = MicrosTimestampDriver.floor("2024-01-01T01:00:00.000000Z");
                Assert.assertEquals(2, stateReader.getRefreshIntervals().size());
                Assert.assertEquals(cachedTs, stateReader.getRefreshIntervals().getQuick(0));
                Assert.assertEquals(cachedTs, stateReader.getRefreshIntervals().getQuick(1));
            }
            execute("checkpoint release");
        });
    }

    @Test
    public void testIncrementalCheckpointKeepsMatViewBackfillBucketEnd() throws Exception {
        // The view's refresh lags its base at an incremental checkpoint, so the checkpoint rewrites the view's state
        // with the base changes it misses. The rewrite keeps the bucket end of the applied backfill, [18:00, 19:00),
        // which the period timer's refresh folds.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z");
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-10T12:00'), ('a', 9.0, '2024-09-13T12:00')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            // boundary min(09-13T12:00, 09-13T12:30) - 48h = 09-11T12:00
            execute("INSERT INTO price_1h VALUES ('a', 1.0, '2024-09-10T18:00')");
            execute("INSERT INTO base_price VALUES ('a', 10.0, '2024-09-13T13:00')");
            drainWalQueue();
            final long expectedBucketEnd = parseFloorPartialTimestamp("2024-09-10T19:00:00.000000Z");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertNotNull(viewState);
            Assert.assertEquals(expectedBucketEnd, viewState.getBackfillBucketEnd());
            final long baseSeqTxn = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("base_price")).getSeqTxn();
            Assert.assertTrue(viewState.getLastRefreshBaseTxn() < baseSeqTxn);

            engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
            try (Path checkpointPath = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                checkpointPath.of(configuration.getCheckpointRoot())
                        .concat(configuration.getDbDirectory())
                        .concat(viewToken)
                        .concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
                reader.of(checkpointPath.$());
                final MatViewStateReader stateReader = new MatViewStateReader().of(reader, viewToken);
                // the checkpoint merged the missed base change into the view's refresh intervals
                Assert.assertEquals(baseSeqTxn, stateReader.getRefreshIntervalsBaseTxn());
                Assert.assertEquals(expectedBucketEnd, stateReader.getBackfillBucketEnd());
                Assert.assertEquals(viewState.getBackfillFrontier(), stateReader.getBackfillFrontier());
            }
            execute("CHECKPOINT RELEASE");
        });
    }

    @Test
    public void testIncrementalCheckpointPrepareRefreshesMatViewIntervals() throws Exception {
        assertMemoryLeak(() -> {

            // Create base table and mat view
            execute("create table base_price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
            String viewSql = "select sym, last(price) as price, ts from base_price sample by 1h";
            execute("create materialized view price_1h as (" + viewSql + ") partition by DAY");
            drainWalQueue();

            // Insert data into base table and refresh mat view
            execute("insert into base_price values ('BTC', 100.0, '2024-01-01T00:00:00.000000Z')");
            drainWalAndMatViewQueues();

            TableToken baseTableToken = engine.verifyTableName("base_price");
            TableToken matViewToken = engine.verifyTableName("price_1h");

            // Insert more data without refreshing the mat view
            execute("insert into base_price values ('BTC', 200.0, '2024-01-01T01:00:00.000000Z')");
            execute("insert into base_price values ('BTC', 300.0, '2024-01-01T02:00:00.000000Z')");
            drainWalQueue();

            // Get the base table's seqTxn after additional inserts
            long seqTxnAfterMoreInserts = engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getSeqTxn();

            // Create incremental checkpoint
            engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);

            // Check that WAL purge job lock is released after checkpoint is done, no need to keep it until checkpoint release
            Assert.assertFalse(engine.isWalPurgeJobLocked());

            // Read the mat view state from the checkpoint
            try (
                    Path checkpointPath = new Path();
                    io.questdb.cairo.file.BlockFileReader reader = new io.questdb.cairo.file.BlockFileReader(configuration)
            ) {
                checkpointPath.of(configuration.getCheckpointRoot())
                        .concat(configuration.getDbDirectory())
                        .concat(matViewToken)
                        .concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();

                reader.of(checkpointPath.$());
                io.questdb.cairo.mv.MatViewStateReader stateReader = new io.questdb.cairo.mv.MatViewStateReader();
                stateReader.of(reader, matViewToken);

                // Verify that the checkpoint mat view state has updated refreshIntervalsBaseTxn
                // It should match the base table's seqTxn at checkpoint time
                Assert.assertEquals("Checkpoint mat view state should have refreshIntervalsBaseTxn updated to checkpoint base table txn",
                        seqTxnAfterMoreInserts, stateReader.getRefreshIntervalsBaseTxn());

                // Verify that refresh intervals were loaded (should not be empty since we have unrefreshed data)
                Assert.assertTrue("Checkpoint mat view state should have refresh intervals",
                        stateReader.getRefreshIntervals().size() > 0);
            }

            execute("checkpoint release");
        });
    }

    @Test
    public void testRecoverCheckpointForDefaultCheckpointId() throws Exception {
        testRecoverCheckpoint("", "id1", false, false);
    }

    @Test
    public void testRecoverCheckpointForDefaultCheckpointIdAndTriggerFile() throws Exception {
        testRecoverCheckpoint("", "id1", true, true);
    }

    @Test
    public void testRecoverCheckpointForDefaultInstanceIds() throws Exception {
        testRecoverCheckpoint("", "", false, false);
    }

    @Test
    public void testRecoverCheckpointForDefaultInstanceIdsAndTriggerFile() throws Exception {
        testRecoverCheckpoint("", "", true, true);
    }

    @Test
    public void testRecoverCheckpointForDefaultRestartedId() throws Exception {
        testRecoverCheckpoint("id1", "", false, false);
    }

    @Test
    public void testRecoverCheckpointForDefaultRestartedIdAndTriggerFile() throws Exception {
        testRecoverCheckpoint("id1", "", true, true);
    }

    @Test
    public void testRecoverCheckpointForDifferentInstanceIds() throws Exception {
        testRecoverCheckpoint("id1", "id2", false, true);
    }

    @Test
    public void testRecoverCheckpointForDifferentInstanceIdsAndTriggerFile() throws Exception {
        testRecoverCheckpoint("id1", "id2", true, true);
    }

    @Test
    public void testRecoverCheckpointForDifferentInstanceIdsAndTriggerFileWhenRecoveryIsDisabled() throws Exception {
        node1.setProperty(CAIRO_CHECKPOINT_RECOVERY_ENABLED, "false");
        testRecoverCheckpoint("id1", "id2", true, false);
    }

    @Test
    public void testRecoverCheckpointForDifferentInstanceIdsAndTriggerFileWhenRecoveryIsDisabledViaLegacy() throws Exception {
        node1.setProperty(CAIRO_LEGACY_SNAPSHOT_RECOVERY_ENABLED, "false");
        testRecoverCheckpoint("id1", "id2", true, false);
    }

    @Test
    public void testRecoverCheckpointForDifferentInstanceIdsWhenRecoveryIsDisabled() throws Exception {
        node1.setProperty(CAIRO_CHECKPOINT_RECOVERY_ENABLED, "false");
        testRecoverCheckpoint("id1", "id2", false, false);
    }

    @Test
    public void testRecoverCheckpointForDifferentInstanceIdsWhenRecoveryIsDisabledViaLegacy() throws Exception {
        node1.setProperty(CAIRO_LEGACY_SNAPSHOT_RECOVERY_ENABLED, "false");
        testRecoverCheckpoint("id1", "id2", false, false);
    }

    @Test
    public void testRecoverCheckpointForEqualInstanceIds() throws Exception {
        testRecoverCheckpoint("id1", "id1", false, false);
    }

    @Test
    public void testRecoverCheckpointForEqualInstanceIdsAndTriggerFile() throws Exception {
        testRecoverCheckpoint("id1", "id1", true, true);
    }

    @Test
    public void testRecoverCheckpointLargePartitionCount() throws Exception {
        // Fewer partitions on slow CI runners; still large enough to exercise the recovery path.
        final int partitionCount = Os.isLinux() ? 2000 : 400;
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select x, timestamp_sequence(0, 100000000000) ts from long_sequence(" + partitionCount + ")) timestamp(ts) partition by day"
            );

            execute("checkpoint create");

            execute(
                    "insert into " + tableName +
                            " select x+20 x, timestamp_sequence(100000000000, 100000000000) ts from long_sequence(3)"
            );

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // Data inserted after PREPARE SNAPSHOT should be discarded.
            assertQuery("select count() from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" +
                            partitionCount + "\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testRecoverCheckpointRestoresDroppedColumns() throws Exception {
        final String snapshotId = "00000000-0000-0000-0000-000000000000";
        final String restartedId = "123e4567-e89b-12d3-a456-426614174000";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select rnd_str(2,3,0) a, rnd_symbol('A','B','C') b, x c from long_sequence(3))"
            );

            execute("checkpoint create");

            final String expectedAllColumns = """
                    a\tb\tc
                    JW\tC\t1
                    WH\tB\t2
                    PE\tB\t3
                    """;
            assertQuery("select * from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedAllColumns);

            execute("alter table " + tableName + " drop column b");
            assertQuery("select * from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tc
                            JW\t1
                            WH\t2
                            PE\t3
                            """);

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // Dropped column should be there.
            assertQuery("select * from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedAllColumns);
            engine.checkpointRelease();
        });
    }

    @Test
    public void testRecoverCheckpointSupportsCheckpointTxtFile() throws Exception {
        final int partitionCount = 10;
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "");
            final String tableName = "t";
            execute(
                    "create table " + tableName + " as " +
                            "(select x, timestamp_sequence(0, 100000000000) ts from long_sequence(" + partitionCount + ")) timestamp(ts) partition by day"
            );

            execute("checkpoint create");

            execute(
                    "insert into " + tableName +
                            " select x+20 x, timestamp_sequence(100000000000, 100000000000) ts from long_sequence(3)"
            );

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();

            // create snapshot.txt file
            FilesFacade ff = configuration.getFilesFacade();
            path.trimTo(rootLen).concat(TableUtils.CHECKPOINT_LEGACY_META_FILE_NAME_TXT);
            long fd = ff.openRW(path.$(), configuration.getWriterFileOpenOpts());
            Assert.assertTrue(fd > 0);

            try {
                try (DirectUtf8Sink utf8 = new DirectUtf8Sink(3)) {
                    utf8.put(snapshotId);
                    ff.write(fd, utf8.ptr(), utf8.size(), 0);
                    ff.truncate(fd, utf8.size());
                }
            } finally {
                ff.close(fd);
            }
            Assert.assertEquals(ff.length(path.$()), restartedId.length());

            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // Data inserted after PREPARE SNAPSHOT should be discarded.
            assertQuery("select count() from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" +
                            partitionCount + "\n");
            engine.checkpointRelease();
        });
    }

    @Test
    public void testRestoreOntoAnotherColdRootKeepsTxnVerifying() throws Exception {
        // A restore onto another cold storage root clears REMOTE in _txn's live record in place, with no commit.
        // The next open must still verify that record.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE remote_cleared (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO remote_cleared VALUES (1, '2020-01-01T00:00'), (2, '2020-01-02T00:00')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("remote_cleared");
            try (TableWriter writer = engine.getWriter(token, "upload")) {
                writer.getTxWriter().setPartitionRemote(0, true);
                writer.getTxWriter().bumpPartitionTableVersion();
                writer.commit();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration);
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash()
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false, true);
            }
            TxReader.resetBodyChecksumFallbackCount();
            try (
                    Path txnPath = new Path().of(configuration.getDbRoot()).concat(token).concat(TableUtils.TXN_FILE_NAME);
                    TxReader reader = new TxReader(configuration.getFilesFacade())
            ) {
                reader.ofRO(txnPath.$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
                Assert.assertTrue(reader.unsafeLoadAll());
                Assert.assertFalse(reader.unsafeIsLiveAreaTorn());
                Assert.assertFalse(reader.isPartitionRemote(0));
            }
            Assert.assertEquals(0, TxReader.getBodyChecksumFallbackCount());
            assertQuery("SELECT x FROM remote_cleared").expectSize().returns("x\n1\n2\n");
        });
    }

    @Test
    public void testRunWalPurgeJobLockTimeout() throws Exception {
        configureCircuitBreakerTimeoutOnFirstCheck(); // trigger timeout on first check
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");
            SOCountDownLatch latch1 = new SOCountDownLatch(1);
            SOCountDownLatch latch2 = new SOCountDownLatch(1);

            Thread t = new Thread(() -> {
                engine.tryLockWalPurgeJob(0, TimeUnit.SECONDS); // emulate WalPurgeJob running with lock
                latch2.countDown();
                try {
                    latch1.await();
                } finally {
                    engine.unlockWalPurgeJob();
                }
            });

            try {
                t.start();
                latch2.await();
                assertExceptionNoLeakCheck("checkpoint create");
            } catch (CairoException ex) {
                latch1.countDown();
                t.join();
                Assert.assertFalse(engine.isWalPurgeJobLocked());
                TestUtils.assertContains(ex.getFlyweightMessage(), "timeout, query aborted [fd=-1");
            } finally {
                execute("checkpoint release");
                Assert.assertFalse(engine.isWalPurgeJobLocked());
            }
        });
    }

    @Test
    public void testSnapshotPrepareRetriesAlteredNeverRefreshedMatView() throws Exception {
        // When an ALTER makes SNAPSHOT PREPARE write a never-refreshed view again, it writes the view into the legacy
        // snapshot, not into the live view: the snapshot holds the altered definition and no state, the live view keeps
        // no state file and stays valid, and the next snapshot succeeds.
        assertMemoryLeak(() -> {
            createNeverRefreshedMatView("SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final AtomicBoolean isSeamRun = new AtomicBoolean();
            DatabaseCheckpointAgent.setOnMatViewDefinitionCheckpointedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
                drainWalQueue();
                isSeamRun.set(true);
            });
            execute("SNAPSHOT PREPARE");
            Assert.assertTrue(isSeamRun.get());
            Assert.assertEquals(1, readCheckpointedMatViewDefinition(configuration.getLegacyCheckpointRoot(), viewToken).getRefreshLimitHoursOrMonths());
            try (Path snapshotStatePath = new Path()) {
                snapshotStatePath.of(configuration.getLegacyCheckpointRoot()).concat(configuration.getDbDirectory())
                        .concat(viewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                Assert.assertFalse(TestFilesFacadeImpl.INSTANCE.exists(snapshotStatePath.$()));
            }
            assertNoLiveMatViewState(viewToken);
            assertMatViewValid();
            execute("SNAPSHOT COMPLETE");
            execute("SNAPSHOT PREPARE");
            execute("SNAPSHOT COMPLETE");
        });
    }

    @Test
    public void testSnapshotPrepareSavesToSnapshotFolder() throws Exception {
        final String tableName = "test";
        path.of(configuration.getDbRoot()).concat("empty_folder").slash$();
        TestFilesFacadeImpl.INSTANCE.mkdirs(path, configuration.getMkDirMode());

        assertMemoryLeak(() -> {
            try (Path path = new Path(); Path copyPath = new Path()) {
                if (rnd.nextBoolean()) {
                    // Create .checkpoint folder sometimes
                    path.of(configuration.getCheckpointRoot()).slash$();
                    TestFilesFacadeImpl.INSTANCE.mkdirs(path, configuration.getMkDirMode());
                    Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.exists(
                            path.of(configuration.getCheckpointRoot()).slash$()
                    ));
                }


                path.of(configuration.getDbRoot());
                copyPath.of(configuration.getLegacyCheckpointRoot()).concat(configuration.getDbDirectory());

                execute("create table " + tableName + " (a symbol index capacity 128, b double, c long)");

                execute("snapshot prepare");

                TableToken tableToken = engine.verifyTableName(tableName);
                path.concat(tableToken);
                int tableNameLen = path.size();
                copyPath.concat(tableToken);
                int copyTableNameLen = copyPath.size();

                // _meta
                path.concat(TableUtils.META_FILE_NAME).$();
                copyPath.concat(TableUtils.META_FILE_NAME).$();
                TestUtils.assertFileContentsEquals(path, copyPath);
                // _txn
                path.trimTo(tableNameLen).concat(TableUtils.TXN_FILE_NAME).$();
                copyPath.trimTo(copyTableNameLen).concat(TableUtils.TXN_FILE_NAME).$();
                TestUtils.assertFileContentsEquals(path, copyPath);
                // _cv
                path.trimTo(tableNameLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$();
                copyPath.trimTo(copyTableNameLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$();
                TestUtils.assertFileContentsEquals(path, copyPath);

                // Assert snapshot folder exists
                Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.exists(
                        path.of(configuration.getLegacyCheckpointRoot()).slash$()
                ));
                // Assert snapshot folder is not empty
                Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.exists(
                        path.of(configuration.getLegacyCheckpointRoot()).concat(configuration.getDbDirectory()).slash$()
                ));
                // Assert .checkpoint folder DOES NOT exist
                Assert.assertFalse(TestFilesFacadeImpl.INSTANCE.exists(
                        path.of(configuration.getCheckpointRoot()).slash$()
                ));

                execute("checkpoint release");

                // Assert snapshot folder exists
                Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.exists(
                        path.of(configuration.getLegacyCheckpointRoot()).slash$()
                ));
                // Assert snapshot folder is EMPTY!
                Assert.assertFalse(TestFilesFacadeImpl.INSTANCE.exists(
                        path.of(configuration.getLegacyCheckpointRoot()).concat(configuration.getDbDirectory()).slash$()
                ));
            }
        });
    }

    @Test
    public void testSuspendResumeWalPurgeJob() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            String tableName = getTestTableName();
            execute(
                    "create table " + tableName + " as (" +
                            "select x, " +
                            " timestamp_sequence('2022-02-24', 1000000L) ts " +
                            " from long_sequence(5)" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            drainWalQueue();

            assertWalExistence(true, tableName, 1);

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            2\t2022-02-24T00:00:01.000000Z
                            3\t2022-02-24T00:00:02.000000Z
                            4\t2022-02-24T00:00:03.000000Z
                            5\t2022-02-24T00:00:04.000000Z
                            """);

            if (engine.getConfiguration().getCommitMode() == CommitMode.ADAPTIVE) {
                // The WAL purge keeps the WAL above the older of the two save points, which recovery falls back
                // to; one more save point at the applied cut leaves only the checkpoint holding the segment.
                try (TableWriter writer = getWriter(tableName)) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                }
            }

            final long interval = engine.getConfiguration().getWalPurgeInterval() * 1000;
            final WalPurgeJob job = new WalPurgeJob(engine);

            execute("checkpoint create");
            Thread controlThread1 = new Thread(() -> {
                setCurrentMicros(interval);
                job.drain(0);
                Path.clearThreadLocals();
            });

            controlThread1.start();
            controlThread1.join();

            assertSegmentExistence(true, tableName, 1, 0);
            assertWalExistence(true, tableName, 1);

            engine.releaseInactive();

            execute("checkpoint release");
            Thread controlThread2 = new Thread(() -> {
                setCurrentMicros(2 * interval);
                job.drain(0);
                Path.clearThreadLocals();
            });

            controlThread2.start();
            controlThread2.join();

            job.close();

            assertSegmentExistence(false, tableName, 1, 0);
            assertWalExistence(false, tableName, 1);
        });
    }

    @Test
    public void testViewDoesNotObstructCheckpointCreation() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (ts timestamp, name symbol, val int)");
            execute("create view test_view as select * from test");
            execute("checkpoint create");
            execute("checkpoint release");
        });
    }

    @Test
    public void testCheckpointRestorePreservesWalPostingIncludeSequencerMetadata() throws Exception {
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, "false");

            String tableName = getTestTableName() + "_pi";
            execute(
                    "create table " + tableName + " (" +
                            "ts timestamp, " +
                            "sym symbol index type posting include (price), " +
                            "price double, " +
                            "qty int" +
                            ") timestamp(ts) partition by day wal"
            );
            execute(
                    "insert into " + tableName + " values " +
                            "('2024-01-01T00:00:00.000000Z', 'A', 1.0, 10), " +
                            "('2024-01-01T01:00:00.000000Z', 'B', 2.0, 20), " +
                            "('2024-01-01T02:00:00.000000Z', 'A', 3.0, 30)"
            );
            drainWalQueue();

            execute("alter table " + tableName + " alter column qty type long");
            drainWalQueue();

            TableToken tableToken = engine.verifyTableName(tableName);
            assertSequencerReadColumnOrder(tableToken, 0, 1, 2, 3, 3);
            try (TableReader reader = engine.getReader(tableName)) {
                assertPostingIncludeMetadata(reader.getMetadata());
            }
            try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
                assertPostingIncludeMetadata(metadata);
            }

            execute("checkpoint create");

            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            tableToken = engine.verifyTableName(tableName);
            assertSequencerReadColumnOrder(tableToken, 0, 1, 2, 3, 3);
            try (TableReader reader = engine.getReader(tableName)) {
                assertPostingIncludeMetadata(reader.getMetadata());
            }
            try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
                assertPostingIncludeMetadata(metadata);
            }

            engine.checkpointRelease();
        });
    }

    @Test
    public void testWalMetadataRecovery() throws Exception {
        final String snapshotId = "id1";
        final String restartedId = "id2";
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            String tableName = getTestTableName() + "_abc";
            execute(
                    "create table " + tableName + " as (" +
                            "select x, " +
                            " rnd_symbol('AB', 'BC', 'CD') sym, " +
                            " timestamp_sequence('2022-02-24', 1000000L) ts, " +
                            " rnd_symbol('DE', null, 'EF', 'FG') sym2 " +
                            " from long_sequence(5)" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute("alter table " + tableName + " add column iii int");
            execute("insert into " + tableName + " values (101, 'dfd', '2022-02-24T01', 'asd', 41)");
            execute("alter table " + tableName + " add column jjj int");
            execute("insert into " + tableName + " values (102, 'dfd', '2022-02-24T02', 'asd', 41, 42)");
            update("UPDATE " + tableName + " SET iii = 0 where iii = null");
            update("UPDATE " + tableName + " SET jjj = 0 where iii = null");

            drainWalQueue();

            // all updates above should be applied to table
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2\tiii\tjjj
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF\t0\tnull
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG\t0\tnull
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG\t0\tnull
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG\t0\tnull
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE\t0\tnull
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd\t41\tnull
                            102\tdfd\t2022-02-24T02:00:00.000000Z\tasd\t41\t42
                            """);


            execute("alter table " + tableName + " add column kkk int");
            execute("insert into " + tableName + " values (103, 'dfd', '2022-02-24T03', 'xyz', 41, 42, 43)");

            // the updates above should apply to WAL, not table
            execute("checkpoint create");

            // these updates are lost during the snapshotting
            execute("alter table " + tableName + " add column lll int");
            execute("insert into " + tableName + " values (104, 'dfd', '2022-02-24T04', 'asdf', 1, 2, 3, 4)");
            execute("insert into " + tableName + " values (105, 'dfd', '2022-02-24T05', 'asdf', 5, 6, 7, 8)");

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            engine.checkpointRecover();

            // apply updates from WAL
            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2\tiii\tjjj\tkkk
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF\t0\tnull\tnull
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG\t0\tnull\tnull
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG\t0\tnull\tnull
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG\t0\tnull\tnull
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE\t0\tnull\tnull
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd\t41\tnull\tnull
                            102\tdfd\t2022-02-24T02:00:00.000000Z\tasd\t41\t42\tnull
                            103\tdfd\t2022-02-24T03:00:00.000000Z\txyz\t41\t42\t43
                            """);

            // check for updates to the restored table
            execute("alter table " + tableName + " add column lll int");
            execute("insert into " + tableName + " values (104, 'dfd', '2022-02-24T04', 'asdf', 1, 2, 3, 4)");
            execute("insert into " + tableName + " values (105, 'dfd', '2022-02-24T05', 'asdf', 5, 6, 7, 8)");
            update("UPDATE " + tableName + " SET jjj = 0 where iii = 0");

            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2\tiii\tjjj\tkkk\tlll
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF\t0\t0\tnull\tnull
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG\t0\t0\tnull\tnull
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG\t0\t0\tnull\tnull
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG\t0\t0\tnull\tnull
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE\t0\t0\tnull\tnull
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd\t41\tnull\tnull\tnull
                            102\tdfd\t2022-02-24T02:00:00.000000Z\tasd\t41\t42\tnull\tnull
                            103\tdfd\t2022-02-24T03:00:00.000000Z\txyz\t41\t42\t43\tnull
                            104\tdfd\t2022-02-24T04:00:00.000000Z\tasdf\t1\t2\t3\t4
                            105\tdfd\t2022-02-24T05:00:00.000000Z\tasdf\t5\t6\t7\t8
                            """);

            // WalWriter.applyMetadataChangeLog should be triggered
            try (WalWriter walWriter1 = getWalWriter(tableName)) {
                try (WalWriter walWriter2 = getWalWriter(tableName)) {
                    walWriter1.addColumn("C", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                    walWriter1.commit();

                    TableWriter.Row row = walWriter1.newRow(MicrosFormatUtils.parseTimestamp("2022-02-24T06:00:00.000000Z"));

                    row.putLong(0, 777L);
                    row.putSym(1, "XXX");
                    row.putSym(3, "YYY");
                    row.putInt(4, 0);
                    row.putInt(5, 1);
                    row.putInt(6, 2);
                    row.putInt(7, 3);
                    row.putInt(8, 42);
                    row.append();
                    walWriter1.commit();

                    TableWriter.Row row2 = walWriter2.newRow(MicrosFormatUtils.parseTimestamp("2022-02-24T06:01:00.000000Z"));
                    row2.putLong(0, 999L);
                    row2.putSym(1, "AAA");
                    row2.putSym(3, "BBB");
                    row2.putInt(4, 10);
                    row2.putInt(5, 11);
                    row2.putInt(6, 12);
                    row2.putInt(7, 13);
                    row2.append();
                    walWriter2.commit();
                }
            }
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2\tiii\tjjj\tkkk\tlll\tC
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF\t0\t0\tnull\tnull\tnull
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG\t0\t0\tnull\tnull\tnull
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG\t0\t0\tnull\tnull\tnull
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG\t0\t0\tnull\tnull\tnull
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE\t0\t0\tnull\tnull\tnull
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd\t41\tnull\tnull\tnull\tnull
                            102\tdfd\t2022-02-24T02:00:00.000000Z\tasd\t41\t42\tnull\tnull\tnull
                            103\tdfd\t2022-02-24T03:00:00.000000Z\txyz\t41\t42\t43\tnull\tnull
                            104\tdfd\t2022-02-24T04:00:00.000000Z\tasdf\t1\t2\t3\t4\tnull
                            105\tdfd\t2022-02-24T05:00:00.000000Z\tasdf\t5\t6\t7\t8\tnull
                            777\tXXX\t2022-02-24T06:00:00.000000Z\tYYY\t0\t1\t2\t3\t42
                            999\tAAA\t2022-02-24T06:01:00.000000Z\tBBB\t10\t11\t12\t13\tnull
                            """);


            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointCreateConcurrentWithBaseFullRefreshThroughDefinitionRetryIncremental() throws Exception {
        assertCheckpointConcurrentWithBase(true, true, true);
    }

    @Test
    public void testCheckpointCreateConcurrentWithBaseFullRefreshThroughDefinitionRetryRegular() throws Exception {
        assertCheckpointConcurrentWithBase(false, true, true);
    }

    @Test
    public void testCheckpointCreateConcurrentWithBaseNewlyCreatedBase() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_b1 (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_b1 VALUES ('a', 1.0, '2024-09-10T00:00:00.000000Z')");
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT sym, last(price) AS price, ts FROM base_b1 SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            final AtomicBoolean isSeamRun = new AtomicBoolean();
            DatabaseCheckpointAgent.setOnMatViewDefinitionCheckpointedForTesting(() -> {
                try {
                    execute("CREATE TABLE base_b2_new (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO base_b2_new VALUES ('a', 10.0, '2024-09-10T00:00:00.000000Z'), ('b', 20.0, '2024-09-10T01:00:00.000000Z')");
                    drainWalQueue();
                    execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_b2_new AS (SELECT sym, last(price) AS price, ts FROM base_b2_new SAMPLE BY 1h)");
                    drainWalAndMatViewQueues();
                    execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                    drainWalAndMatViewQueues();
                    isSeamRun.set(true);
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
            });

            execute("CHECKPOINT CREATE");
            Assert.assertTrue(isSeamRun.get());

            // Restore from checkpoint and verify newly created base_b2_new is included and price_1h is valid.
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();
            drainWalAndMatViewQueues();

            final TableToken restoredViewToken = engine.verifyTableName("price_1h");
            final TableToken restoredBaseToken = engine.verifyTableName("base_b2_new");
            final MatViewState restoredState = engine.getMatViewStateStore().getViewState(restoredViewToken);
            Assert.assertNotNull(restoredState);
            Assert.assertFalse(restoredState.isInvalid());
            Assert.assertEquals("base_b2_new", restoredState.getViewDefinition().getBaseTableName());
            Assert.assertTrue(restoredState.getLastRefreshBaseTxn() <= engine.getTableSequencerAPI().lastTxn(restoredBaseToken));

            assertQuery("price_1h ORDER BY ts, sym")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tprice\tts
                            a\t10.0\t2024-09-10T00:00:00.000000Z
                            b\t20.0\t2024-09-10T01:00:00.000000Z
                            """);

            engine.checkpointRelease();
        });
    }

    @Test
    public void testCheckpointCreateConcurrentWithBaseResumeSkipBacklogIncremental() throws Exception {
        assertCheckpointConcurrentWithBase(true, false, false);
    }

    @Test
    public void testCheckpointCreateConcurrentWithBaseResumeSkipBacklogRegular() throws Exception {
        assertCheckpointConcurrentWithBase(false, false, false);
    }

    @Test
    public void testCheckpointCreateWithDependencyLoopDoesNotHang() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_loop (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_loop VALUES ('a', 1.0, '2024-09-10T00:00:00.000000Z')");
            execute("CREATE MATERIALIZED VIEW v1 AS (SELECT sym, last(price) AS price, ts FROM base_loop SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW v2 AS (SELECT sym, last(price) AS price, ts FROM v1 SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            final TableToken v1Token = engine.verifyTableName("v1");
            final MatViewDefinition v1Def = engine.getDependentViewGraph().getViewDefinition(v1Token);
            Assert.assertNotNull(v1Def);
            final MatViewDefinition cyclicV1Def = v1Def.updateSql(
                    "v2",
                    "SELECT sym, last(price) AS price, ts FROM v2 SAMPLE BY 1h",
                    ColumnType.TIMESTAMP,
                    v1Def.getSqlDefinitionSeqTxn() + 1
            );
            engine.getDependentViewGraph().updateViewDefinition(v1Token, cyclicV1Def);
            Assert.assertTrue(engine.getDependentViewGraph().isOnDependencyLoop(cyclicV1Def));

            execute("CHECKPOINT CREATE");
            execute("CHECKPOINT RELEASE");
        });
    }

    @Test
    public void testCheckpointCreateWithMissingNonWalOrRegularViewBaseDoesNotRetry() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_src (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_src VALUES ('a', 1.0, '2024-09-10T00:00:00.000000Z')");
            execute("CREATE MATERIALIZED VIEW mv_missing AS (SELECT sym, last(price) AS price, ts FROM base_src SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE TABLE base_nonwal (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_nonwal AS (SELECT sym, last(price) AS price, ts FROM base_nonwal SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE TABLE base_view (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_view AS (SELECT sym, last(price) AS price, ts FROM base_view SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE TABLE helper (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();

            // Drop all three base tables and replace two with a non-WAL table and a regular view.
            execute("DROP TABLE base_src");
            execute("DROP TABLE base_nonwal");
            execute("DROP TABLE base_view");
            drainWalAndMatViewQueues();
            execute("CREATE TABLE base_nonwal (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE VIEW base_view AS (SELECT ts, x FROM helper)");
            drainWalAndViewQueues();

            final AtomicInteger helperCheckpoints = new AtomicInteger();
            DatabaseCheckpointAgent.setOnTableCheckpointedForTesting(token -> {
                if ("helper".equals(token.getTableName())) {
                    helperCheckpoints.incrementAndGet();
                }
            });
            try {
                execute("CHECKPOINT CREATE");
            } finally {
                DatabaseCheckpointAgent.setOnTableCheckpointedForTesting(null);
            }
            Assert.assertEquals("Phase 1 must not retry when base is missing, non-WAL, or a regular view", 1, helperCheckpoints.get());
            execute("CHECKPOINT RELEASE");
        });
    }

    private static void assertNoLiveMatViewState(TableToken viewToken) {
        try (Path statePath = new Path()) {
            Assert.assertFalse(TableUtils.isMatViewStateFileExists(configuration, statePath, viewToken.getDirName()));
        }
    }

    private void assertCheckpointConcurrentWithBase(
            boolean isIncrementalBackup,
            boolean isDefinitionRetryPath,
            boolean useRefreshFull
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_b1 (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_b1 VALUES ('a', 1.0, '2024-09-10T00:00:00.000000Z')");
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT sym, last(price) AS price, ts FROM base_b1 SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.verifyTableName("price_1h");
            final TableToken b2Token = createBaseOrderedBeforeView(viewToken);
            final String b2Name = b2Token.getTableName();
            execute("INSERT INTO " + b2Name + " VALUES ('a', 10.0, '2024-09-10T00:00:00.000000Z')");
            drainWalQueue();
            Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(b2Token));

            final AtomicBoolean isRaceInjected = new AtomicBoolean();
            final AtomicInteger b2CheckpointCount = new AtomicInteger();
            final Runnable injectRace = () -> {
                if (!isRaceInjected.compareAndSet(false, true)) {
                    return;
                }
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h WITH BASE " + b2Name + " AS (SELECT sym, last(price) AS price, ts FROM " + b2Name + " SAMPLE BY 1h)");
                    execute("INSERT INTO " + b2Name + " VALUES ('b', 20.0, '2024-09-10T01:00:00.000000Z')");
                    drainWalAndMatViewQueues();
                    if (useRefreshFull) {
                        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                    } else {
                        execute("REFRESH MATERIALIZED VIEW price_1h RESUME SKIP BACKLOG");
                    }
                    drainWalAndMatViewQueues();
                    execute("INSERT INTO " + b2Name + " VALUES ('c', 30.0, '2024-09-10T02:00:00.000000Z')");
                    drainWalAndMatViewQueues();
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
            };

            if (isDefinitionRetryPath) {
                DatabaseCheckpointAgent.setOnTableCheckpointedForTesting(token -> {
                    if (token.equals(b2Token)) {
                        b2CheckpointCount.incrementAndGet();
                    }
                });
                DatabaseCheckpointAgent.setOnMatViewDefinitionCheckpointedForTesting(injectRace);
            } else {
                DatabaseCheckpointAgent.setOnTableCheckpointedForTesting(token -> {
                    if (token.equals(b2Token)) {
                        if (b2CheckpointCount.incrementAndGet() == 1) {
                            injectRace.run();
                        }
                    }
                });
            }

            try {
                if (isIncrementalBackup) {
                    engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
                } else {
                    execute("CHECKPOINT CREATE");
                }
            } finally {
                DatabaseCheckpointAgent.setOnTableCheckpointedForTesting(null);
                DatabaseCheckpointAgent.setOnMatViewDefinitionCheckpointedForTesting(null);
            }

            Assert.assertTrue("race seam must have fired", isRaceInjected.get());
            Assert.assertEquals("base table must have been checkpointed twice (Pass 1 + Pass 2)", 2, b2CheckpointCount.get());
            final long expectedB2SeqTxn = engine.getTableSequencerAPI().lastTxn(b2Token);
            Assert.assertEquals(3, expectedB2SeqTxn);
            if (isIncrementalBackup) {
                Assert.assertEquals(expectedB2SeqTxn, engine.getBackupSeqPartLock().getLockedSeqTxn(b2Token));
            }

            // Write an extra post-checkpoint row to b2 and price_1h so recovery genuinely rolls back to the checkpoint cut.
            execute("INSERT INTO " + b2Name + " VALUES ('d', 40.0, '2024-09-10T03:00:00.000000Z')");
            drainWalAndMatViewQueues();

            // Restore from checkpoint.
            engine.clear();
            engine.closeNameRegistry();
            createTriggerFile();
            engine.checkpointRecover();
            engine.reloadTableNames();
            engine.getMetadataCache().onStartupAsyncHydrator();
            engine.buildViewGraphs();
            drainWalAndMatViewQueues();

            final TableToken restoredViewToken = engine.verifyTableName("price_1h");
            final TableToken restoredB2Token = engine.verifyTableName(b2Name);
            final MatViewState restoredState = engine.getMatViewStateStore().getViewState(restoredViewToken);
            Assert.assertNotNull(restoredState);
            Assert.assertFalse("restored view must remain valid", restoredState.isInvalid());
            Assert.assertEquals(b2Name, restoredState.getViewDefinition().getBaseTableName());
            Assert.assertEquals(expectedB2SeqTxn, engine.getTableSequencerAPI().lastTxn(restoredB2Token));
            Assert.assertEquals(expectedB2SeqTxn, restoredState.getLastRefreshBaseTxn());

            assertQuery(b2Name + " ORDER BY ts, sym")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tprice\tts
                            a\t10.0\t2024-09-10T00:00:00.000000Z
                            b\t20.0\t2024-09-10T01:00:00.000000Z
                            c\t30.0\t2024-09-10T02:00:00.000000Z
                            """);

            assertQuery("price_1h ORDER BY ts, sym")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(useRefreshFull ? """
                            sym\tprice\tts
                            a\t10.0\t2024-09-10T00:00:00.000000Z
                            b\t20.0\t2024-09-10T01:00:00.000000Z
                            c\t30.0\t2024-09-10T02:00:00.000000Z
                            """ : """
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T00:00:00.000000Z
                            c\t30.0\t2024-09-10T02:00:00.000000Z
                            """);

            engine.checkpointRelease();
        });
    }

    private TableToken createBaseOrderedBeforeView(TableToken viewToken) throws SqlException {
        final ObjHashSet<TableToken> tables = new ObjHashSet<>();
        final ObjList<TableToken> ordered = new ObjList<>();
        for (int i = 0; i < 64; i++) {
            final String name = "base_b2_" + i;
            execute("CREATE TABLE " + name + " (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken candidate = engine.verifyTableName(name);
            engine.getTableTokens(tables, false);
            engine.getDependentViewGraph().orderByDependentViews(tables, ordered);
            if (ordered.indexOf(candidate) < ordered.indexOf(viewToken)) {
                return candidate;
            }
        }
        throw new AssertionError("could not place a replacement base table before " + viewToken);
    }

    private static void configureCircuitBreakerTimeoutOnFirstCheck() {
        circuitBreaker.setTimeout(-100);
        circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public long getQueryTimeout() {
                return 1;
            }
        };
    }

    private static void copyDirectory(File source, File target) throws IOException {
        java.nio.file.Files.walkFileTree(source.toPath(), new SimpleFileVisitor<>() {
            @Override
            public @NotNull FileVisitResult preVisitDirectory(java.nio.file.@NotNull Path dir, @NotNull BasicFileAttributes attrs) throws IOException {
                java.nio.file.Path targetDir = target.toPath().resolve(source.toPath().relativize(dir));
                java.nio.file.Files.createDirectories(targetDir);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public @NotNull FileVisitResult visitFile(java.nio.file.@NotNull Path file, @NotNull BasicFileAttributes attrs) throws IOException {
                try {
                    java.nio.file.Files.copy(file, target.toPath().resolve(source.toPath().relativize(file)),
                            java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                } catch (java.nio.file.NoSuchFileException ignore) {
                    // The source is a live server: a background job's table lock file can vanish between the
                    // listing and the copy. A checkpoint does not carry lock files.
                }
                return FileVisitResult.CONTINUE;
            }

            @Override
            public @NotNull FileVisitResult visitFileFailed(java.nio.file.@NotNull Path file, @NotNull IOException exc) throws IOException {
                if (exc instanceof java.nio.file.NoSuchFileException) {
                    return FileVisitResult.CONTINUE;
                }
                throw exc;
            }
        });
    }

    private static void corruptIndexKeyEntry(String dbRoot, String tableDirName) {
        File tableDir = new File(dbRoot, "db/" + tableDirName);
        File partDir = new File(tableDir, "1970");
        File[] keyFiles = partDir.listFiles((_, name) -> name.startsWith("sym" + ".k"));
        if (keyFiles == null || keyFiles.length == 0) {
            throw new IllegalStateException("No key file found for column: " + "sym");
        }
        File keyFile = keyFiles[0];

        FilesFacade ff = TestFilesFacadeImpl.INSTANCE;
        try (
                Path keyPath = new Path().of(keyFile.getAbsolutePath());
                MemoryCMARW mem = Vm.getCMARWInstance()
        ) {
            mem.of(ff, keyPath.$(), ff.getMapPageSize(), keyFile.length(), MemoryTag.MMAP_DEFAULT, CairoConfiguration.O_NONE, -1);

            // Key 1 entry starts at offset 64 (header) + 32 (key 0) = 96
            long keyEntryOffset = BitmapIndexUtils.KEY_FILE_RESERVED + BitmapIndexUtils.KEY_ENTRY_SIZE;

            // Read current valueCount (at offset 0 within key entry)
            long valueCount = mem.getLong(keyEntryOffset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);

            // Increment valueCount but NOT countCheck - creates inconsistency
            mem.putLong(keyEntryOffset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT, valueCount + 1);

            // countCheck at offset +24 remains unchanged
            // This creates: valueCount=11, countCheck=10 (torn write simulation)
        }
    }

    // The Delta catalog owns a Delta-active partition's base and indexes. A base that a compaction retired leaves
    // neither its POSTING index nor its data in the partition directory, and a partition whose catalog setup has not
    // committed HAS_DELTA keeps its base data. The restore repairs the ordinary partition's missing .pk only.
    private void assertRestoreLeavesCatalogOwnedPartition(
            boolean isParquet,
            boolean hasDelta,
            boolean isRebuildingIndexes,
            boolean isRemotelyServed,
            String expectedDeltaPartitionFiles
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING INCLUDE (v), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 1, '2024-01-01T00:00:00'),
                    ('b', 2, '2024-01-01T01:00:00'),
                    ('a', 3, '2024-01-02T00:00:00'),
                    ('b', 4, '2024-01-02T01:00:00')
                    """);
            if (isParquet) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            }
            final long deltaPartitionTimestamp = MicrosTimestampDriver.floor("2024-01-01");
            try (TableWriter writer = getWriter("t")) {
                final int partitionIndex = writer.getPartitionIndexByTimestamp(deltaPartitionTimestamp);
                if (!isParquet) {
                    // The Delta switch stamps a native base; the offset-3 word of a parquet partition is its file size.
                    writer.getTxWriter().setPartitionSeqTxn(partitionIndex, 1);
                }
                if (isRemotelyServed) {
                    writer.getTxWriter().setPartitionParquetGenerated(partitionIndex, false);
                    writer.getTxWriter().setPartitionRemote(partitionIndex, true);
                } else {
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(deltaPartitionTimestamp);
                    writer.getTxWriter().setPartitionHasDelta(partitionIndex, hasDelta);
                }
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            final TableToken tableToken = engine.verifyTableName("t");
            final File tableDir = new File(configuration.getDbRoot(), tableToken.getDirName());
            final File deltaPartitionDir = isParquet
                    ? findParquetPartitionDir(tableDir, "2024-01-01")
                    : findNativePartitionDir(tableDir, "2024-01-01", "s.d");
            final File ordinaryPartitionDir = findNativePartitionDir(tableDir, "2024-01-02", "s.d");
            engine.clear();
            Assert.assertTrue(new File(deltaPartitionDir, "s.pk").delete());
            if (hasDelta) {
                Assert.assertTrue(new File(deltaPartitionDir, isParquet ? "data.parquet" : "s.d").delete());
            }
            Assert.assertTrue(new File(ordinaryPartitionDir, "s.pk").delete());
            Assert.assertEquals(expectedDeltaPartitionFiles, Arrays.toString(listFiles(deltaPartitionDir, "")));

            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(tableToken).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), isRebuildingIndexes);
            }

            Assert.assertEquals(expectedDeltaPartitionFiles, Arrays.toString(listFiles(deltaPartitionDir, "")));
            Assert.assertTrue(new File(ordinaryPartitionDir, "s.pk").exists());
            // The Delta catalog serves the Delta-active partition, and OSS has no Delta reader: query the ordinary one.
            assertQuery("SELECT count(), sum(v) FROM t WHERE ts IN '2024-01-02' AND s = 'a'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'a'
                                  covering index: s
                                  intervals: ts in [2024-01-02, 2024-01-03)
                            """)
                    .returns("count\tsum\n1\t3\n");
        });
    }

    private void assertRestoreLeavesDeltaActivePartition(
            boolean isParquet,
            boolean hasDelta,
            boolean isRebuildingIndexes,
            String expectedDeltaPartitionFiles
    ) throws Exception {
        assertRestoreLeavesCatalogOwnedPartition(isParquet, hasDelta, isRebuildingIndexes, false, expectedDeltaPartitionFiles);
    }

    private void assertRestoreRefusesDelta(boolean flaggedAtCapture) throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id1");
            execute("create table test (ts timestamp, x long) timestamp(ts) partition by day");
            execute("insert into test select timestamp_sequence('2023-09-20', 86400000000L), x from long_sequence(3)");
            final TableToken tableToken = engine.verifyTableName("test");
            final long partitionTimestamp = MicrosTimestampDriver.floor("2023-09-21");
            if (flaggedAtCapture) {
                setPartitionDeltaActive(partitionTimestamp);
            }
            final File partitionDir = findNativePartitionDir(
                    new File(configuration.getDbRoot(), tableToken.getDirName()), "2023-09-21", "x.d");
            execute("checkpoint create");
            try {
                if (flaggedAtCapture) {
                    execute("alter table test drop partition list '2023-09-21'");
                } else {
                    setPartitionDeltaActive(partitionTimestamp);
                }
                Assert.assertTrue(new File(partitionDir, DeltaCheckpoint.DIRECTORY_NAME).mkdirs());

                engine.clear();
                setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "id2");
                try {
                    engine.checkpointRecover();
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Delta checkpoint recovery is not supported");
                }
            } finally {
                engine.checkpointRelease();
            }
        });
    }

    // A base table with one row, and the view price_1h over it that has never refreshed: REFRESH MANUAL DEFERRED takes
    // no refresh at creation, so the view has no state file.
    private static void createNeverRefreshedMatView(String viewSql) throws SqlException {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-13T00:10')");
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + viewSql + ") PARTITION BY DAY");
        drainWalAndMatViewQueues();
        assertNoLiveMatViewState(engine.verifyTableName("price_1h"));
    }

    private static void createTableWithRowsAfterCheckpoint(String tableName) throws SqlException {
        execute("create table " + tableName + " as (select x from long_sequence(3))");
        execute("checkpoint create");
        execute("insert into " + tableName + " select x + 3 from long_sequence(2)");
    }

    private static void createTriggerFile() {
        Files.touch(triggerFilePath.$());
    }

    // drainWalQueue() with a bound: a writer that never reaches the sequencer txn re-queues its table on every
    // apply pass, so an unbounded drain would never return.
    private static void drainWalQueueBounded() {
        final CheckWalTransactionsJob checkJob = new CheckWalTransactionsJob(engine);
        try (ApplyWal2TableJob applyJob = createWalApplyJob()) {
            for (int i = 0; i < 20; i++) {
                if (!applyJob.run() && !checkJob.run()) {
                    return;
                }
            }
        }
        Assert.fail("WAL apply did not go idle in 20 passes");
    }

    private static File findNativePartitionDir(File tableDir, String partitionPrefix, String requiredFile) {
        File[] dirs = tableDir.listFiles((_, name) -> name.startsWith(partitionPrefix));
        Assert.assertNotNull("no directories matching " + partitionPrefix, dirs);
        for (File dir : dirs) {
            if (new File(dir, requiredFile).exists()) {
                return dir;
            }
        }
        Assert.fail("no partition directory with " + requiredFile + " for " + partitionPrefix);
        return null; // unreachable
    }

    private static File findParquetPartitionDir(File tableDir, String partitionPrefix) {
        File[] dirs = tableDir.listFiles((_, name) -> name.startsWith(partitionPrefix));
        Assert.assertNotNull("no directories matching " + partitionPrefix, dirs);
        for (File dir : dirs) {
            if (new File(dir, "data.parquet").exists()) {
                return dir;
            }
        }
        Assert.fail("no partition directory with data.parquet for " + partitionPrefix);
        return null; // unreachable
    }

    private static long getSeqTxnForTable(CharSequenceLongHashMap map, String tableNamePrefix) {
        for (int i = 0, n = map.size(); i < n; i++) {
            CharSequence dirName = map.keys().get(i);
            if (dirName.toString().startsWith(tableNamePrefix)) {
                return map.get(dirName);
            }
        }
        Assert.fail("Table not found in callback map: " + tableNamePrefix);
        return -1; // unreachable
    }

    private static int readSeqFileInt(TableToken tableToken, String fileName, long offset) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName()).concat(WalUtils.SEQ_DIR).concat(fileName);
            final long fd = TableUtils.openRO(ff, path.$(), LOG);
            try {
                return ff.readNonNegativeInt(fd, offset);
            } finally {
                ff.close(fd);
            }
        }
    }

    private static long readSeqFileLong(TableToken tableToken, String fileName, long offset) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName()).concat(WalUtils.SEQ_DIR).concat(fileName);
            final long fd = TableUtils.openRO(ff, path.$(), LOG);
            try {
                return ff.readNonNegativeLong(fd, offset);
            } finally {
                ff.close(fd);
            }
        }
    }

    // The definition that the checkpoint under the root, a checkpoint or a legacy snapshot, holds for the view.
    private static MatViewDefinition readCheckpointedMatViewDefinition(CharSequence checkpointRoot, TableToken viewToken) {
        try (Path checkpointDbPath = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
            checkpointDbPath.of(checkpointRoot).concat(configuration.getDbDirectory());
            final MatViewDefinition definition = new MatViewDefinition();
            MatViewDefinition.readFrom(engine, definition, reader, checkpointDbPath, checkpointDbPath.size(), viewToken);
            return definition;
        }
    }

    // Runs the restore's rebuild of the table's files, the indexes of every partition included.
    private static void rebuildIndexesOnRestore(CairoConfiguration restoreConfiguration, TableToken tableToken) {
        try (
                Path tablePath = new Path().of(restoreConfiguration.getDbRoot()).concat(tableToken).slash();
                TableSnapshotRestore restoreAgent = new TableSnapshotRestore(restoreConfiguration)
        ) {
            restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), true);
        }
    }

    private void assertMatViewValid() throws Exception {
        assertQuery("SELECT view_name, view_status, invalidation_reason FROM materialized_views()")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        view_name\tview_status\tinvalidation_reason
                        price_1h\tvalid\t
                        """);
    }

    private void assertSequencerReadColumnOrder(TableToken tableToken, int... expected) {
        try (Path path = new Path(); SequencerMetadata metadata = new SequencerMetadata(configuration, true)) {
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName()).concat(WalUtils.SEQ_DIR);
            metadata.openTableSequencerMetadata(path, path.size(), tableToken);
            IntList readColumnOrder = metadata.getReadColumnOrder();
            Assert.assertEquals("unexpected sequencer read-column order size", expected.length, readColumnOrder.size());
            for (int i = 0; i < expected.length; i++) {
                Assert.assertEquals("unexpected sequencer read-column order at " + i, expected[i], readColumnOrder.getQuick(i));
            }
        }
    }

    private static void assertPostingIncludeMetadata(TableRecordMetadata metadata) {
        int indexedColumnIndex = metadata.getColumnIndexQuiet("sym");
        int coveringColumnIndex = metadata.getColumnIndexQuiet("price");
        Assert.assertTrue("expected indexed column to exist: " + "sym", indexedColumnIndex > -1);
        Assert.assertTrue("expected covering column to exist: " + "price", coveringColumnIndex > -1);
        Assert.assertEquals(
                "expected POSTING index on " + "sym",
                IndexType.POSTING,
                metadata.getColumnIndexType(indexedColumnIndex)
        );

        IntList coveringIndices = metadata.getColumnMetadata(indexedColumnIndex).getCoveringColumnIndices();
        Assert.assertNotNull("expected INCLUDE list to exist for column: " + "sym", coveringIndices);
        Assert.assertEquals("expected exact INCLUDE list size for column: " + "sym", 1, coveringIndices.size());
        Assert.assertTrue(
                "expected INCLUDE list for " + "sym" + " to contain " + "price",
                coveringIndices.contains(metadata.getWriterIndex(coveringColumnIndex))
        );
    }

    private static LongList longList(long... values) {
        LongList list = new LongList(values.length);
        for (long v : values) {
            list.add(v);
        }
        return list;
    }

    private static int[] readPciCoverIndices(File pciFile) throws IOException {
        // .pci layout: magic(4B) + count(4B) + writerIndex[count](4B each).
        // Native byte order is little-endian on all platforms QuestDB targets.
        byte[] bytes = java.nio.file.Files.readAllBytes(pciFile.toPath());
        java.nio.ByteBuffer buf = java.nio.ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN);
        int magic = buf.getInt();
        Assert.assertEquals("bad .pci magic in " + pciFile, 0x50434931, magic);
        int count = buf.getInt();
        int[] out = new int[count];
        for (int i = 0; i < count; i++) {
            out[i] = buf.getInt();
        }
        return out;
    }

    private static void setPartitionDeltaActive(long partitionTimestamp) {
        try (TableWriter writer = getWriter("test")) {
            // The Delta switch stamps a native base, and a checkpoint keeps only stamped native words.
            writer.getTxWriter().setPartitionSeqTxn(writer.getPartitionIndexByTimestamp(partitionTimestamp), 1);
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(partitionTimestamp);
            writer.bumpPartitionTableVersion();
            writer.commit();
        }
    }

    private static TestServerMain startServerMain(String root, String... envKeyValues) {
        Map<String, String> env = new HashMap<>(System.getenv());
        for (int i = 0; i < envKeyValues.length; i += 2) {
            env.put(envKeyValues[i], envKeyValues[i + 1]);
        }
        env.put(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "false");
        // Disable HTTP and PG servers to avoid port conflicts
        env.put(PropertyKey.HTTP_ENABLED.getEnvVarName(), "false");
        env.put(PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false");
        env.put(PropertyKey.PG_ENABLED.getEnvVarName(), "false");
        env.put(PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false");

        TestServerMain serverMain = new TestServerMain(new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public Map<String, String> getEnv() {
                        return env;
                    }
                },
                Bootstrap.getServerMainArgs(root)
        ));
        try {
            serverMain.start();
            return serverMain;
        } catch (Throwable th) {
            serverMain.close();
            throw th;
        }
    }

    private static TestServerMain startServerMainWithListener(String root, CheckpointListener listener, String... envKeyValues) {
        Map<String, String> env = new HashMap<>(System.getenv());
        for (int i = 0; i < envKeyValues.length; i += 2) {
            env.put(envKeyValues[i], envKeyValues[i + 1]);
        }
        env.put(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "false");
        // Disable HTTP and PG servers to avoid port conflicts
        env.put(PropertyKey.HTTP_ENABLED.getEnvVarName(), "false");
        env.put(PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false");
        env.put(PropertyKey.PG_ENABLED.getEnvVarName(), "false");
        env.put(PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false");

        TestServerMain serverMain = new TestServerMain(new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public Map<String, String> getEnv() {
                        return env;
                    }

                    @Override
                    public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                        ServerConfiguration baseConfig = super.getServerConfiguration(bootstrap);
                        // Wrap the CairoConfiguration to inject our listener
                        CairoConfiguration wrappedCairoConfig = new CairoConfigurationWrapper(baseConfig.getCairoConfiguration()) {
                            @Override
                            public @NotNull CheckpointListener getCheckpointListener() {
                                return listener;
                            }
                        };
                        return new ServerConfigurationWrapper(baseConfig, wrappedCairoConfig);
                    }
                },
                Bootstrap.getServerMainArgs(root)
        ));
        try {
            serverMain.start();
            return serverMain;
        } catch (Throwable th) {
            serverMain.close();
            throw th;
        }
    }

    private String getTestTableName() {
        return testName.getMethodName().replace('[', '_').replace(']', '_');
    }

    private void testCheckpointCreateCheckTableMetadataFiles(String ddl, String ddl2, String tableName) throws Exception {
        try (Path path = new Path(); Path copyPath = new Path()) {
            path.of(configuration.getDbRoot());
            copyPath.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory());

            execute(ddl);
            if (ddl2 != null) {
                execute(ddl2);
            }

            execute("checkpoint create");

            TableToken tableToken = engine.verifyTableName(tableName);
            path.concat(tableToken);
            int tableNameLen = path.size();
            copyPath.concat(tableToken);
            int copyTableNameLen = copyPath.size();

            // _meta
            path.concat(TableUtils.META_FILE_NAME).$();
            copyPath.concat(TableUtils.META_FILE_NAME).$();
            TestUtils.assertFileContentsEquals(path, copyPath);
            // _txn
            path.trimTo(tableNameLen).concat(TableUtils.TXN_FILE_NAME).$();
            copyPath.trimTo(copyTableNameLen).concat(TableUtils.TXN_FILE_NAME).$();
            TestUtils.assertFileContentsEquals(path, copyPath);
            // _cv
            path.trimTo(tableNameLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$();
            copyPath.trimTo(copyTableNameLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$();
            TestUtils.assertFileContentsEquals(path, copyPath);

            if (tableToken.isMatView()) {
                path.trimTo(tableNameLen).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$();
                copyPath.trimTo(copyTableNameLen).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$();
                TestUtils.assertFileContentsEquals(path, copyPath);
                path.trimTo(tableNameLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
                if (configuration.getFilesFacade().exists(path.$())) {
                    copyPath.trimTo(copyTableNameLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
                    TestUtils.assertFileContentsEquals(path, copyPath);
                }
            }
            execute("checkpoint release");
        }
    }

    private void testCheckpointPrepareCheckMetadataFile(String snapshotId) throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);

            try (Path path = new Path()) {
                execute("create table x as (select * from (select rnd_str(5,10,2) a, x b from long_sequence(20)))");
                execute("checkpoint create");

                path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory());
                FilesFacade ff = configuration.getFilesFacade();
                try (MemoryCMARW mem = Vm.getCMARWInstance()) {
                    mem.smallFile(ff, path.concat(TableUtils.CHECKPOINT_META_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);

                    CharSequence expectedId = configuration.getSnapshotInstanceId();
                    CharSequence actualId = mem.getStrA(0);
                    Assert.assertTrue(Chars.equals(actualId, expectedId));
                }

                execute("checkpoint release");
            }
        });
    }

    private void testCheckpointPrepareCheckTableMetadata(boolean generateColTops, boolean dropColumns) throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory());

                String tableName = "t";
                execute("create table " + tableName + " (a STRING, b LONG)");

                // Bump truncate version by truncating non-empty table
                execute("insert into " + tableName + " VALUES('abasd', 1L)");
                execute("truncate table " + tableName);

                execute(
                        "insert into " + tableName +
                                " select * from (select rnd_str(5,10,2) a, x b from long_sequence(20))"
                );
                if (generateColTops) {
                    execute("alter table " + tableName + " add column c int");
                }
                if (dropColumns) {
                    execute("alter table " + tableName + " drop column a");
                }

                execute("checkpoint create");

                TableToken tableToken = engine.verifyTableName(tableName);
                path.concat(tableToken);
                int tableNameLen = path.size();
                FilesFacade ff = configuration.getFilesFacade();
                try (TableReader tableReader = newOffPoolReader(configuration, "t")) {
                    try (TableReaderMetadata metadata0 = tableReader.getMetadata()) {
                        path.concat(TableUtils.META_FILE_NAME).$();
                        try (TableReaderMetadata metadata = new TableReaderMetadata(configuration)) {
                            metadata.loadMetadata(path.$());
                            // Assert _meta contents.

                            Assert.assertEquals(metadata0.getColumnCount(), metadata.getColumnCount());
                            Assert.assertEquals(metadata0.getPartitionBy(), metadata.getPartitionBy());
                            Assert.assertEquals(metadata0.getTimestampIndex(), metadata.getTimestampIndex());
                            Assert.assertEquals(metadata0.getTableId(), metadata.getTableId());
                            Assert.assertEquals(metadata0.getMaxUncommittedRows(), metadata.getMaxUncommittedRows());
                            Assert.assertEquals(metadata0.getO3MaxLag(), metadata.getO3MaxLag());
                            Assert.assertEquals(metadata0.getMetadataVersion(), metadata.getMetadataVersion());

                            for (int i = 0, n = metadata0.getColumnCount(); i < n; i++) {
                                TableColumnMetadata columnMetadata0 = metadata0.getColumnMetadata(i);
                                TableColumnMetadata columnMetadata1 = metadata0.getColumnMetadata(i);
                                Assert.assertEquals(columnMetadata0.getColumnName(), columnMetadata1.getColumnName());
                                Assert.assertEquals(columnMetadata0.getColumnType(), columnMetadata1.getColumnType());
                                Assert.assertEquals(columnMetadata0.getIndexValueBlockCapacity(), columnMetadata1.getIndexValueBlockCapacity());
                                Assert.assertEquals(columnMetadata0.isIndexed(), columnMetadata1.isIndexed());
                                Assert.assertEquals(columnMetadata0.isSymbolTableStatic(), columnMetadata1.isSymbolTableStatic());
                            }

                            // Assert _txn contents.
                            path.trimTo(tableNameLen).concat(TableUtils.TXN_FILE_NAME).$();
                            try (TxReader txReader0 = tableReader.getTxFile()) {
                                try (TxReader txReader1 = new TxReader(ff).ofRO(path.$(), metadata.getTimestampType(), metadata.getPartitionBy())) {
                                    TableUtils.safeReadTxn(txReader1, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());

                                    Assert.assertEquals(txReader0.getTxn(), txReader1.getTxn());
                                    Assert.assertEquals(txReader0.getTransientRowCount(), txReader1.getTransientRowCount());
                                    Assert.assertEquals(txReader0.getFixedRowCount(), txReader1.getFixedRowCount());
                                    Assert.assertEquals(txReader0.getMinTimestamp(), txReader1.getMinTimestamp());
                                    Assert.assertEquals(txReader0.getMaxTimestamp(), txReader1.getMaxTimestamp());
                                    Assert.assertEquals(txReader0.getMetadataVersion(), txReader1.getMetadataVersion());
                                    Assert.assertEquals(txReader0.getDataVersion(), txReader1.getDataVersion());
                                    Assert.assertEquals(txReader0.getPartitionTableVersion(), txReader1.getPartitionTableVersion());
                                    Assert.assertEquals(1, txReader0.getTruncateVersion());
                                    Assert.assertEquals(txReader0.getTruncateVersion(), txReader1.getTruncateVersion());
                                    for (int i = 0; i < txReader0.getSymbolColumnCount(); i++) {
                                        Assert.assertEquals(txReader0.getSymbolValueCount(i), txReader1.getSymbolValueCount(i));
                                    }
                                    for (int i = 0; i < txReader0.getPartitionCount(); i++) {
                                        Assert.assertEquals(txReader0.getPartitionNameTxn(i), txReader1.getPartitionNameTxn(i));
                                        Assert.assertEquals(txReader0.getPartitionSize(i), txReader1.getPartitionSize(i));
                                        Assert.assertEquals(txReader0.getPartitionTimestampByIndex(i), txReader1.getPartitionTimestampByIndex(i));
                                    }
                                }
                            }

                            // Assert _cv contents.
                            path.trimTo(tableNameLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$();
                            try (ColumnVersionReader cvReader0 = tableReader.getColumnVersionReader()) {
                                try (ColumnVersionReader cvReader1 = new ColumnVersionReader().ofRO(ff, path.$())) {
                                    cvReader1.readSafe(configuration.getMillisecondClock(), configuration.getSpinLockTimeout());

                                    Assert.assertEquals(cvReader0.getVersion(), cvReader1.getVersion());
                                    TestUtils.assertEquals(cvReader0.getCachedColumnVersionList(), cvReader1.getCachedColumnVersionList());
                                }
                            }
                        }
                    }
                }

                execute("checkpoint release");
            }
        });
    }

    // Column q of the COMPOSITE day starts at or past its live rows, and has file rows below E: rows the live row
    // count alone does not show
    private static void assertColumnPastLiveRows(CompositeDayLayout day) {
        Assert.assertTrue(day.toString(), day.isComposite());
        Assert.assertTrue("setup: q must start at or past the live rows, " + day, day.columnTopOfQ() >= day.liveRows());
        Assert.assertTrue("setup: q must have file rows in the day, " + day, day.columnTopOfQ() < day.e());
    }

    /**
     * A day of one row a minute, then two backdated strides rewritten at the shared files' tail. The
     * strides carry a key of their own, 'kz', and land at :30 seconds so no two 'kz' rows share a
     * timestamp. Same shape as {@code CompositeIndexedAsOfJoinTest.createCompositeQuotes}: the day ends
     * up several pieces over one set of column files, with the relocated pieces above the live rows.
     * Without {@code hasLaterDay}, 2024-01-01 stays the last partition, and the strides are still O3
     * into it.
     */
    private static void createCompositeIndexedDay(String table, String index, boolean hasLaterDay) throws Exception {
        execute("CREATE TABLE " + table + " AS (" +
                " SELECT x::INT v, ('k' || ((x % 2) + 1))::SYMBOL s," +
                " timestamp_sequence('2024-01-01', 60_000_000L) ts" +
                " FROM long_sequence(240))" + index + " TIMESTAMP(ts) PARTITION BY DAY WAL");
        if (hasLaterDay) {
            // A later day, so 2024-01-01 is never the active partition and the batches below are O3.
            execute("INSERT INTO " + table + " VALUES (90_000, 'k1', '2024-01-03T00:00:00.000000Z')");
            drainWalQueue();
        }
        execute("INSERT INTO " + table + " SELECT x::INT + 800_000, 'kz'," +
                " timestamp_sequence('2024-01-01T02:00:30', 60_000_000L) FROM long_sequence(10)");
        drainWalQueue();
        execute("INSERT INTO " + table + " SELECT x::INT + 810_000, 'kz'," +
                " timestamp_sequence('2024-01-01T01:00:30', 60_000_000L) FROM long_sequence(10)");
        drainWalQueue();
    }

    // Rows of table t past every other row of 2024-01-01: two of key 'k' and one of key 'j'
    private static void insertRowsOfQ() throws Exception {
        execute("""
                INSERT INTO t (v, s, ts, q) VALUES
                (900_001, 'k1', '2024-01-01T05:00:30', 'k'),
                (900_002, 'k2', '2024-01-01T05:01:30', 'k'),
                (900_003, 'k1', '2024-01-01T05:02:30', 'j')
                """);
        drainWalQueue();
    }

    // Removes the files of partitionDir whose names start with prefix and returns how many it removed
    private static int removeFiles(File partitionDir, String prefix) throws IOException {
        try (var files = java.nio.file.Files.list(partitionDir.toPath())) {
            final AtomicInteger removed = new AtomicInteger();
            files.filter(file -> file.getFileName().toString().startsWith(prefix))
                    .forEach(file -> {
                        Assert.assertTrue(file.toFile().delete());
                        removed.incrementAndGet();
                    });
            return removed.get();
        }
    }

    private static String[] listFiles(File partitionDir, String prefix) {
        final String[] names = partitionDir.list((_, name) -> name.startsWith(prefix));
        Assert.assertNotNull(names);
        Arrays.sort(names);
        return names;
    }

    private static void removePostingValueFiles(File partitionDir) throws IOException {
        Assert.assertTrue("partition must have a posting value file", removeFiles(partitionDir, "s.pv.") > 0);
    }

    // The first partition of the table and the top of its column q there, a file row
    private static CompositeDayLayout readCompositeDayLayout(TableToken token) {
        try (TableReader reader = engine.getReader(token); Path partitionPath = new Path().of(configuration.getDbRoot()).concat(token)) {
            final TxReader txFile = reader.getTxFile();
            final TableReaderMetadata metadata = reader.getMetadata();
            final long partitionTimestamp = txFile.getPartitionTimestampByIndex(0);
            TableUtils.setPathForNativePartition(partitionPath, metadata.getTimestampType(), PartitionBy.DAY,
                    partitionTimestamp, txFile.getPartitionNameTxn(0));
            return new CompositeDayLayout(
                    txFile.isPartitionComposite(0),
                    txFile.getPartitionSize(0),
                    reader.getGeometry().getLiveFileExtent(0),
                    reader.getGeometry().getE(0),
                    reader.getColumnVersionReader().getColumnTop(partitionTimestamp, metadata.getWriterIndex(metadata.getColumnIndex("q"))),
                    new File(partitionPath.toString())
            );
        }
    }

    // Returns the head entry txn, its generation count and the txn of its last generation
    private static long[] readPostingHead(File keyFile) {
        try (
                Path path = new Path().of(keyFile.getAbsolutePath());
                MemoryCMR keyMem = Vm.getCMRInstance(configuration.getFilesFacade(), path.$(), keyFile.length(), MemoryTag.MMAP_DEFAULT)
        ) {
            final PostingIndexChainWriter chain = new PostingIndexChainWriter();
            chain.openExisting(keyMem);
            Assert.assertTrue(chain.hasHead());
            final PostingIndexChainEntry.Snapshot head = new PostingIndexChainEntry.Snapshot();
            chain.loadHeadEntry(keyMem, head);
            final long lastGenTxn = keyMem.getLong(PostingIndexChainEntry.resolveGenDirOffset(
                    chain.getHeadEntryOffset(), head.genCount - 1, head.coveringFormat, head.coverCount
            ) + PostingIndexUtils.GEN_DIR_OFFSET_TXN_AT_SEAL);
            return new long[]{head.txnAtSeal, head.genCount, lastGenTxn};
        }
    }

    private static void replaceRangeOfCompositeDay(String table) {
        try (WalWriter ww = engine.getWalWriter(engine.verifyTableName(table))) {
            final long lo = MicrosTimestampDriver.floor("2024-01-01T01:00:00.000000Z");
            for (int i = 0; i < 3; i++) {
                final TableWriter.Row row = ww.newRow(lo + 15 * 60_000_000L + 30_000_000L + i * 30 * 60_000_000L);
                row.putInt(0, 830_000 + i);
                row.putSym(1, "kz");
                row.append();
            }
            ww.commitWithParams(lo, MicrosTimestampDriver.floor("2024-01-01T03:00:00.000000Z"), WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
        }
    }

    private static void restoreTableFiles(CairoConfiguration restoreConfiguration, TableToken token) {
        try (
                Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                TableSnapshotRestore restoreAgent = new TableSnapshotRestore(restoreConfiguration)
        ) {
            restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
        }
    }

    private void testCheckpointRestoreAutoSealValueFile(boolean isValueFileShort) throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "checkpoint");
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING INCLUDE(v), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final File partDir = new File(new File(configuration.getDbRoot(), token.getDirName()), "2024-01-01");
            for (int i = 1; i <= 127; i++) {
                execute("INSERT INTO t VALUES (" + (i % 2 == 0 ? "null" : "'a'") + ", " + i + ", '2024-01-01'::TIMESTAMP + " + i + ")");
                drainWalQueue();
            }
            Assert.assertTrue(new File(partDir, "s.pv.0").exists());
            final File newValueFile = new File(partDir, "s.pv.1");
            Assert.assertFalse(newValueFile.exists());
            execute("CHECKPOINT CREATE");
            execute("INSERT INTO t VALUES (null, 128, '2024-01-01'::TIMESTAMP + 128)");
            drainWalQueue();
            engine.clear();
            Assert.assertTrue(newValueFile.exists());
            // The live copy captured .pk after the seal but missed all or part of its new value file.
            if (isValueFileShort) {
                try (java.io.RandomAccessFile file = new java.io.RandomAccessFile(newValueFile, "rw")) {
                    file.setLength(1);
                }
            } else {
                Assert.assertTrue(newValueFile.delete());
            }
            Assert.assertTrue(new File(partDir, "s.pv.0").exists());
            setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, "restored");
            engine.checkpointRecover();
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex on: s")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'a'
                                  covering index: s
                            """)
                    .returns("count\tsum\n64\t4096\n");
            assertQuery("SELECT count() FROM t WHERE s IS NULL")
                    .noRandomAccess().expectSize().returns("count\n63\n");
            execute("INSERT INTO t VALUES ('a', 129, '2024-01-01'::TIMESTAMP + 129)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess().expectSize().returns("count\tsum\n65\t4225\n");
            // Recovery discards the post-checkpoint WAL transaction; only the new insert survives.
            assertQuery("SELECT count() FROM t WHERE s IS NULL")
                    .noRandomAccess().expectSize().returns("count\n63\n");
            engine.checkpointRelease();
        });
    }

    // Corrupts the .pk of the first partition: truncates it to keyFileLength, or with -1 overwrites its
    // format version, then expects restore to fail with expectedError.
    private void testCheckpointRestoreCorruptPostingKeyFile(long keyFileLength, String expectedError) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01'), ('b', 2, '2024-01-02')");
            final TableToken token = engine.verifyTableName("t");
            engine.clear();
            final File keyFile = new File(new File(new File(configuration.getDbRoot(), token.getDirName()), "2024-01-01"), "s.pk");
            try (java.io.RandomAccessFile file = new java.io.RandomAccessFile(keyFile, "rw")) {
                if (keyFileLength >= 0) {
                    file.setLength(keyFileLength);
                } else {
                    // Both header pages carry the format version
                    for (long page : new long[]{PostingIndexUtils.PAGE_A_OFFSET, PostingIndexUtils.PAGE_B_OFFSET}) {
                        file.seek(page + PostingIndexUtils.V2_HEADER_OFFSET_FORMAT_VERSION);
                        file.writeLong(-1L);
                    }
                }
            }
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
                    Assert.fail("expected the restore to fail");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                }
            }
            execute("DROP TABLE t");
        });
    }

    // q is added after the rows of both partitions, so it has no rows in either; only the active partition
    // 2024-01-02 has index files for it
    private File createTableWithEmptyPostingColumn(boolean hasRebuildMarker) throws Exception {
        execute("CREATE TABLE t (s SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t VALUES ('a', 1, '2024-01-01'), ('b', 2, '2024-01-02')");
        execute("ALTER TABLE t ADD COLUMN q SYMBOL INDEX TYPE POSTING");
        engine.clear();
        final File partDir = new File(new File(configuration.getDbRoot(), engine.verifyTableName("t").getDirName()), "2024-01-02");
        final String[] keyFiles = listFiles(partDir, "q.pk");
        Assert.assertEquals(1, keyFiles.length);
        Assert.assertTrue("setup: q must have a value file", listFiles(partDir, "q.pv").length > 0);
        if (hasRebuildMarker) {
            // An earlier restore that stopped inside a rebuild of the index leaves its marker
            Assert.assertTrue(new File(partDir, keyFiles[0] + ".rebuild").createNewFile());
        }
        return partDir;
    }

    private void assertEmptyPostingColumnRestored(File partDir) throws Exception {
        Assert.assertArrayEquals(new String[0], listFiles(partDir, "q.p"));
        execute("INSERT INTO t VALUES ('c', 3, '2024-01-02T01:00:00', 'k')");
        assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                .timestamp("ts")
                .withPlanContaining("on: q")
                .withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Projection   |       |       1 |
                        |* 1 | └─Frame Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - columns: [v, ts]
                          1 - filter: q = 'k'
                              selectivity: at least 1 of 3 sampled rows, threshold 1/4
                        
                        Note
                          - output ordered by ts
                        """)
                .returns("""
                        v\tts
                        3\t2024-01-02T01:00:00.000000Z
                        """);
        assertQuery("SELECT v FROM t WHERE q IS NULL")
                .returns("v\n1\n2\n");
        execute("DROP TABLE t");
    }

    private void testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRows(long keyFileLength, boolean hasRebuildMarker) throws Exception {
        assertMemoryLeak(() -> {
            final File partDir = createTableWithEmptyPostingColumn(hasRebuildMarker);
            if (keyFileLength >= 0) {
                // Zero bytes after the length cut: no header
                try (java.io.RandomAccessFile file = new java.io.RandomAccessFile(new File(partDir, listFiles(partDir, "q.pk")[0]), "rw")) {
                    file.setLength(0);
                    file.setLength(keyFileLength);
                }
            }
            final TableToken token = engine.verifyTableName("t");
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            assertEmptyPostingColumnRestored(partDir);
        });
    }

    // The first restore fails to remove a file whose name ends in failingSuffix; the repeated restore removes it
    private void testCheckpointRestoreRemovesPostingIndexOfColumnWithNoRowsFailure(
            String failingSuffix,
            String expectedError
    ) throws Exception {
        assertMemoryLeak(() -> {
            final File partDir = createTableWithEmptyPostingColumn(true);
            final String[] keyAndMarkerFiles = listFiles(partDir, "q.pk");
            final AtomicInteger failures = new AtomicInteger();
            final FilesFacade failingFacade = new TestFilesFacadeImpl() {
                @Override
                public boolean removeQuiet(LPSZ name) {
                    if (Utf8s.containsAscii(name, Files.SEPARATOR + "q" + failingSuffix)) {
                        failures.incrementAndGet();
                        return false;
                    }
                    return super.removeQuiet(name);
                }
            };
            final CairoConfiguration failingConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return failingFacade;
                }
            };
            final TableToken token = engine.verifyTableName("t");
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(failingConfig)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
                    Assert.fail("expected the restore to fail");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                    TestUtils.assertContains(e.getFlyweightMessage(), "2024-01-02");
                }
            }
            Assert.assertEquals(1, failures.get());
            // The .pk and the marker go last, so the repeated restore finds the column again
            Assert.assertArrayEquals(keyAndMarkerFiles, listFiles(partDir, "q.pk"));

            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            assertEmptyPostingColumnRestored(partDir);
        });
    }

    // Column q of the COMPOSITE day starts at the day's file extent E: ADD COLUMN sets that top, as does the first
    // O3 write of q into the day when the day is not the last partition. The rows of q then sit at file rows past
    // the live row count, and the copy lost the .pk of q. The last of them holds NULL, so the rebuild must index
    // key 0 past the top too.
    private void testCheckpointRestoreRebuildsPostingIndexMissingKeyFileOfColumnPastLiveRows(String indexType, boolean hasLaterDay) throws Exception {
        assertMemoryLeak(() -> {
            createCompositeIndexedDay("t", "", hasLaterDay);
            execute("ALTER TABLE t ADD COLUMN q SYMBOL INDEX TYPE " + indexType);
            drainWalQueue();
            execute("""
                    INSERT INTO t (v, s, ts, q) VALUES
                    (900_001, 'k1', '2024-01-01T05:00:30', 'k'),
                    (900_002, 'k2', '2024-01-01T05:01:30', 'k'),
                    (900_003, 'k1', '2024-01-01T05:02:30', 'j'),
                    (900_004, 'k2', '2024-01-01T05:03:30', NULL)
                    """);
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            final CompositeDayLayout day = readCompositeDayLayout(token);
            assertColumnPastLiveRows(day);
            engine.clear();
            final String[] keyFiles = listFiles(day.dir(), "q.pk");
            Assert.assertEquals(1, keyFiles.length);
            Assert.assertTrue(new File(day.dir(), keyFiles[0]).delete());
            restoreTableFiles(configuration, token);
            Assert.assertArrayEquals(keyFiles, listFiles(day.dir(), "q.pk"));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Index forward scan on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v, ts]
                              1 - keys: q = 'k'
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(ROWS_OF_K);
            assertQuery("SELECT v, ts FROM t WHERE q = 'j'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Index forward scan on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v, ts]
                              1 - keys: q = 'j'
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            v\tts
                            900003\t2024-01-01T05:02:30.000000Z
                            """);
            // v 1..240, 800001..800010 and 810001..810010 below the top, 900004 past it, and 90000 on the later day
            assertQuery("SELECT count(), sum(v) FROM t WHERE q IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Index forward scan on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Frame Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - filter: q = null
                                  selectivity: at least 261 of 264 sampled rows, threshold 1/4
                            """)
                    .returns(hasLaterDay ? "count\tsum\n262\t17119034\n" : "count\tsum\n261\t17029034\n");
            execute("INSERT INTO t (v, s, ts, q) VALUES (900_010, 'k1', '2024-01-01T06:00:30', 'k')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(ROWS_OF_K + "900010\t2024-01-01T06:00:30.000000Z\n");
        });
    }

    // Column q, added to the COMPOSITE last day, starts at the day's file extent E and has no rows there, yet ADD
    // COLUMN created its index files. The copy caught its .pk before the header was written. With hasLaterDay, a
    // row of 2024-01-03 makes the write after the restore O3 into the day.
    private void testCheckpointRestoreRemovesPostingIndexOfCompositeColumnWithNoRows(String indexType, boolean hasLaterDay) throws Exception {
        assertMemoryLeak(() -> {
            createCompositeIndexedDay("t", "", false);
            execute("ALTER TABLE t ADD COLUMN q SYMBOL INDEX TYPE " + indexType);
            drainWalQueue();
            if (hasLaterDay) {
                execute("INSERT INTO t (v, s, ts, q) VALUES (90_000, 'k1', '2024-01-03T00:00:00.000000Z', 'x')");
                drainWalQueue();
            }
            final TableToken token = engine.verifyTableName("t");
            final CompositeDayLayout day = readCompositeDayLayout(token);
            Assert.assertTrue(day.toString(), day.isComposite());
            Assert.assertTrue("setup: q must start past the live rows, " + day, day.columnTopOfQ() > day.liveRows());
            Assert.assertEquals("setup: q must have no file rows in the day, " + day, day.e(), day.columnTopOfQ());
            engine.clear();
            final String[] keyFiles = listFiles(day.dir(), "q.pk");
            Assert.assertEquals(1, keyFiles.length);
            Assert.assertTrue("setup: q must have a value file", listFiles(day.dir(), "q.pv").length > 0);
            try (java.io.RandomAccessFile file = new java.io.RandomAccessFile(new File(day.dir(), keyFiles[0]), "rw")) {
                file.setLength(0);
            }
            restoreTableFiles(configuration, token);
            Assert.assertArrayEquals(new String[0], listFiles(day.dir(), "q.p"));
            // v 1..240, 800001..800010 and 810001..810010
            final String nullCountAndSum = "count\tsum\n260\t16129030\n";
            assertQuery("SELECT count(), sum(v) FROM t WHERE q IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(nullCountAndSum);
            insertRowsOfQ();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT v, ts FROM t WHERE q = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Index forward scan on: q")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [v, ts]
                              1 - keys: q = 'k'
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(ROWS_OF_K);
            assertQuery("SELECT count(), sum(v) FROM t WHERE q IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(nullCountAndSum);
        });
    }

    // The first restore fails on failingFile while it rebuilds the index of a partition that lost its value
    // file, as a crash or an I/O error would stop it. The failure can leave an index that opens without
    // error and misses rows; the repeated restore must rebuild it again.
    private void testCheckpointRestoreRepeatsInterruptedPostingIndexRebuild(
            boolean isParquet,
            String failingFile,
            String expectedError
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING INCLUDE(v), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01'), (null, 2, '2024-01-01T01:00:00'), ('b', 3, '2024-01-02')");
            if (isParquet) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            }
            final TableToken token = engine.verifyTableName("t");
            final File partDir;
            try (TableReader reader = engine.getReader(token); Path partitionPath = new Path().of(configuration.getDbRoot()).concat(token)) {
                TableUtils.setPathForNativePartition(partitionPath, reader.getMetadata().getTimestampType(), PartitionBy.DAY,
                        reader.getTxFile().getPartitionTimestampByIndex(0), reader.getTxFile().getPartitionNameTxn(0));
                partDir = new File(partitionPath.toString());
            }
            engine.clear();
            Assert.assertTrue(new File(partDir, "s.pv.0").delete());
            final File markerFile = new File(partDir, "s.pk.rebuild");

            // The marker is created before the rebuild starts; every other failure waits for the rebuild
            // to remove the old .pk
            final boolean isMarkerFailure = failingFile.endsWith(".rebuild");
            // The restore checks the other partition on a parallel worker, which opens its own .pk while
            // this one rebuilds; only the files of the partition under rebuild arm and fail
            final String keyFileSuffix = Files.SEPARATOR + partDir.getName() + Files.SEPARATOR + "s.pk";
            final String failingFileSuffix = Files.SEPARATOR + partDir.getName() + Files.SEPARATOR + failingFile;
            final AtomicBoolean isArmed = new AtomicBoolean(isMarkerFailure);
            final AtomicInteger failures = new AtomicInteger();
            final FilesFacade failingFacade = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    return fails(name) ? -1 : super.openRO(name);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    return fails(name) ? -1 : super.openRW(name, opts);
                }

                @Override
                public boolean removeQuiet(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, keyFileSuffix)) {
                        isArmed.set(true);
                    }
                    return super.removeQuiet(name);
                }

                @Override
                public boolean touch(LPSZ name) {
                    return !fails(name) && super.touch(name);
                }

                private boolean fails(LPSZ name) {
                    if (isArmed.get() && Utf8s.endsWithAscii(name, failingFileSuffix)) {
                        failures.incrementAndGet();
                        return true;
                    }
                    return false;
                }
            };
            final CairoConfiguration failingConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return failingFacade;
                }
            };
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(failingConfig)
            ) {
                try {
                    restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
                    Assert.fail("expected the rebuild to fail");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                    TestUtils.assertContains(e.getFlyweightMessage(), failingFile);
                }
            }
            Assert.assertEquals(1, failures.get());
            // A failed marker leaves the old index files alone; a failed rebuild leaves its marker
            Assert.assertEquals(!isMarkerFailure, markerFile.exists());
            Assert.assertEquals(!"s.pk".equals(failingFile), new File(partDir, "s.pk").exists());

            // The repeated restore
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            Assert.assertFalse(markerFile.exists());
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex on: s")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'a'
                                  covering index: s
                            """)
                    .returns("count\tsum\n1\t1\n");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s IS NULL")
                    .noRandomAccess().expectSize().returns("count\tsum\n1\t2\n");
            execute("INSERT INTO t VALUES ('a', 4, '2024-01-02T01:00:00')");
            assertQuery("SELECT v FROM t WHERE s = 'a' ORDER BY v").expectSize().returns("v\n1\n4\n");
        });
    }

    private void testCheckpointRestoreRebuildsPostingIndexNonPartitioned(boolean isKeyFileMissing) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT)");
            execute("INSERT INTO t VALUES (1), (2)");
            execute("ALTER TABLE t ADD COLUMN s SYMBOL INDEX TYPE POSTING");
            execute("INSERT INTO t VALUES (3, 'a'), (4, null)");
            final TableToken token = engine.verifyTableName("t");
            engine.clear();
            final File partDir = new File(new File(configuration.getDbRoot(), token.getDirName()), "default");
            removePostingValueFiles(partDir);
            if (isKeyFileMissing) {
                Assert.assertEquals(1, removeFiles(partDir, "s.pk"));
            }
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            assertQuery("SELECT count(), sum(v) FROM t WHERE s IS NULL")
                    .noRandomAccess().expectSize().returns("count\tsum\n3\t7\n");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess().expectSize().returns("count\tsum\n1\t3\n");
            execute("INSERT INTO t VALUES (5, 'a')");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess().expectSize().returns("count\tsum\n2\t8\n");
        });
    }

    private void testCheckpointRestoreRebuildsPostingIndexValueFile(boolean isParquet, boolean isValueFileShort) throws Exception {
        testCheckpointRestoreRebuildsPostingIndexValueFile(isParquet, isValueFileShort, false);
    }

    private void testCheckpointRestoreRebuildsPostingIndexValueFile(boolean isParquet, boolean isValueFileShort, boolean isKeyFileMissing) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX TYPE POSTING INCLUDE(v), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01'), (null, 2, '2024-01-01T01:00:00'), ('b', 3, '2024-01-02')");
            if (isParquet) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            }
            final TableToken token = engine.verifyTableName("t");
            final File partDir;
            try (TableReader reader = engine.getReader(token); Path partitionPath = new Path().of(configuration.getDbRoot()).concat(token)) {
                TableUtils.setPathForNativePartition(partitionPath, reader.getMetadata().getTimestampType(), PartitionBy.DAY,
                        reader.getTxFile().getPartitionTimestampByIndex(0), reader.getTxFile().getPartitionNameTxn(0));
                partDir = new File(partitionPath.toString());
            }
            engine.clear();
            final File valueFile = new File(partDir, "s.pv.0");
            Assert.assertTrue(valueFile.exists());
            if (isValueFileShort) {
                try (java.io.RandomAccessFile file = new java.io.RandomAccessFile(valueFile, "rw")) {
                    file.setLength(1);
                }
            } else {
                Assert.assertTrue(valueFile.delete());
            }
            final File keyFile = new File(partDir, "s.pk");
            if (isKeyFileMissing) {
                Assert.assertTrue(keyFile.delete());
            }
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restoreAgent = new TableSnapshotRestore(configuration)
            ) {
                restoreAgent.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            Assert.assertTrue(keyFile.exists());
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = 'a'")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex on: s")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count(), sum(v)]
                              1 - keys: s = 'a'
                                  covering index: s
                            """)
                    .returns("count\tsum\n1\t1\n");
            assertQuery("SELECT count(), sum(v) FROM t WHERE s IS NULL")
                    .noRandomAccess().expectSize().returns("count\tsum\n1\t2\n");
            execute("INSERT INTO t VALUES ('a', 4, '2024-01-02T01:00:00')");
            assertQuery("SELECT v FROM t WHERE s = 'a' ORDER BY v").expectSize().returns("v\n1\n4\n");
        });
    }

    private void testCheckpointRecoveryTornKeyEntry(boolean rebuildColumnIndexes) throws Exception {
        assertMemoryLeak(() -> {
            // Test that checkpoint recovery correctly handles corrupted (torn) index key entries.
            //
            // Scenario: Simulate a torn write by corrupting the .k index file such that
            // valueCount != countCheck for a key entry. This represents an incomplete write
            // that could occur during a crash.
            //
            // - When rebuildColumnIndexes=TRUE: Index is rebuilt from scratch, corruption fixed
            // - When rebuildColumnIndexes=FALSE: Corrupted index is preserved

            Assume.assumeTrue(Os.type != Os.WINDOWS);

            File dir1 = temp.newFolder("server1_torn_" + rebuildColumnIndexes);
            File dir2 = temp.newFolder("server2_torn_" + rebuildColumnIndexes);
            String tableDirName;

            // Server 1: Create data + checkpoint
            try (TestServerMain server1 = startServerMain(dir1.getAbsolutePath())) {
                server1.execute("CREATE TABLE t (sym SYMBOL INDEX, x LONG, ts TIMESTAMP) " +
                        "TIMESTAMP(ts) PARTITION BY YEAR WAL");
                server1.execute("INSERT INTO t SELECT 'SYM', x, timestamp_sequence(0, 100000000000) " +
                        "FROM long_sequence(10)");

                // Wait for WAL to flush
                TestUtils.assertEventually(() -> server1.assertSql(
                        "SELECT sym, x FROM t ORDER BY x",
                        """
                                sym\tx
                                SYM\t1
                                SYM\t2
                                SYM\t3
                                SYM\t4
                                SYM\t5
                                SYM\t6
                                SYM\t7
                                SYM\t8
                                SYM\t9
                                SYM\t10
                                """
                ));

                server1.execute("CHECKPOINT CREATE");
                tableDirName = server1.getEngine().verifyTableName("t").getDirName();
                copyDirectory(dir1, dir2);
                server1.execute("CHECKPOINT RELEASE");
            }

            // Verify index is valid before corruption
            IndexSnapshot beforeCorruption = IndexSnapshot.read(dir2.getAbsolutePath(), tableDirName);
            Assert.assertEquals("Index should have 10 entries", 10, beforeCorruption.getRowIds().size());
            TestUtils.assertEquals(longList(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), beforeCorruption.getRowIds());

            // Corrupt the index in dir2: make valueCount != countCheck
            corruptIndexKeyEntry(dir2.getAbsolutePath(), tableDirName);

            // Verify corruption was applied - IndexSnapshot reads valueCount, which we incremented to 11
            IndexSnapshot afterCorruption = IndexSnapshot.read(dir2.getAbsolutePath(), tableDirName);
            Assert.assertEquals("Corrupted index should show 11 entries (valueCount)", 11,
                    afterCorruption.getRowIds().size());

            // Create trigger file to force checkpoint recovery
            try (Path triggerPath = new Path().of(dir2.getAbsolutePath()).concat(TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME)) {
                Files.touch(triggerPath.$());
            }

            // Server 2: Start with corrupted index
            try (TestServerMain server2 = startServerMain(
                    dir2.getAbsolutePath(),
                    CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES.getEnvVarName(), String.valueOf(rebuildColumnIndexes)
            )) {
                IndexSnapshot afterRecovery = IndexSnapshot.read(dir2.getAbsolutePath(), tableDirName);

                if (rebuildColumnIndexes) {
                    // With rebuild=true, index is rebuilt from data files, corruption fixed
                    Assert.assertEquals("Rebuilt index should have 10 entries", 10, afterRecovery.getRowIds().size());
                    TestUtils.assertEquals(longList(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), afterRecovery.getRowIds());

                    // Queries should work correctly
                    server2.assertSql(
                            "SELECT count() FROM t WHERE sym = 'SYM'",
                            "count\n10\n"
                    );
                } else {
                    // With rebuild=false, corrupted index is preserved
                    // valueCount=11 but countCheck=10 - the index file still has the corruption
                    Assert.assertEquals("Corrupted index should still show 11 entries", 11,
                            afterRecovery.getRowIds().size());

                    // Query using the corrupted index throws CairoException due to consistency check
                    try {
                        server2.assertSql(
                                "SELECT count() FROM t WHERE sym = 'SYM'",
                                "count\n10\n"
                        );
                        Assert.fail("Expected CairoException due to corrupted index");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getMessage(), "cursor could not consistently read index header [corrupt?]");
                    }
                }
            }
        });
    }

    private void testCheckpointRecoveryWithStaleIndex(boolean rebuildColumnIndexes) throws Exception {
        // Test that checkpoint recovery correctly handles stale index entries.
        //
        // Scenario: User creates checkpoint, then more data is written to the db.
        // User copies the ENTIRE db directory (with stale index files that contain
        // entries beyond the checkpoint's row_count). On restore, the index state
        // depends on the CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES setting:
        //
        // - When rebuildColumnIndexes=TRUE: Checkpoint recovery rebuilds the index
        //   from scratch, so the index immediately has only 10 entries (correct state).
        //
        // - When rebuildColumnIndexes=FALSE: The index file on disk retains the stale
        //   15 entries. However, TableWriter.rollbackIndexes() will clean them up when
        //   the table is first opened for writing (triggered by the lock file presence).
        //
        // This test verifies the index state BEFORE any writes to show the difference.

        Assume.assumeTrue(Os.type != Os.WINDOWS);

        File dir1 = temp.newFolder("server1_" + rebuildColumnIndexes);
        File dir2 = temp.newFolder("server2_" + rebuildColumnIndexes);
        String tableDirName;

        // Server 1: Create data + checkpoint + more data
        try (TestServerMain server1 = startServerMain(dir1.getAbsolutePath())) {
            server1.execute("CREATE TABLE t (sym SYMBOL INDEX, x LONG, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY YEAR WAL");
            server1.execute("INSERT INTO t SELECT 'OLD_SYM', x, timestamp_sequence(0, 100000000000) " +
                    "FROM long_sequence(10)");

            // Wait for WAL to flush and assert full data
            TestUtils.assertEventually(() -> server1.assertSql(
                    "SELECT sym, x FROM t ORDER BY x",
                    """
                            sym\tx
                            OLD_SYM\t1
                            OLD_SYM\t2
                            OLD_SYM\t3
                            OLD_SYM\t4
                            OLD_SYM\t5
                            OLD_SYM\t6
                            OLD_SYM\t7
                            OLD_SYM\t8
                            OLD_SYM\t9
                            OLD_SYM\t10
                            """
            ));

            server1.execute("CHECKPOINT CREATE");

            // Insert MORE of the SAME symbol - this updates the live index
            // The index now has entries for OLD_SYM pointing to row IDs 0-14
            server1.execute("INSERT INTO t SELECT 'OLD_SYM', x + 10, timestamp_sequence(1000000000000, 100000000000) " +
                    "FROM long_sequence(5)");

            // Wait for WAL to flush the new data
            TestUtils.assertEventually(() -> server1.assertSql(
                    "SELECT sym, x FROM t ORDER BY x",
                    """
                            sym\tx
                            OLD_SYM\t1
                            OLD_SYM\t2
                            OLD_SYM\t3
                            OLD_SYM\t4
                            OLD_SYM\t5
                            OLD_SYM\t6
                            OLD_SYM\t7
                            OLD_SYM\t8
                            OLD_SYM\t9
                            OLD_SYM\t10
                            OLD_SYM\t11
                            OLD_SYM\t12
                            OLD_SYM\t13
                            OLD_SYM\t14
                            OLD_SYM\t15
                            """
            ));

            // Get the table directory name for later index reading
            tableDirName = server1.getEngine().verifyTableName("t").getDirName();

            // Copy entire dir1 to dir2 - this simulates a backup AFTER more writes
            // The copied db has:
            // - _txn metadata that says row_count=10 (from checkpoint)
            // - Index files that have entries for OLD_SYM pointing to row IDs 0-14
            copyDirectory(dir1, dir2);

            server1.execute("CHECKPOINT RELEASE");
        }

        // Verify the STALE index state before server2 starts
        // Key 0 is null symbol, Key 1 is OLD_SYM
        IndexSnapshot staleIndex = IndexSnapshot.read(dir2.getAbsolutePath(), tableDirName);
        Assert.assertEquals("Stale index should have maxValue=14 (row IDs 0-14)", 14, staleIndex.maxValue);
        Assert.assertEquals("Stale index should have 2 keys", 2, staleIndex.keyCount);
        TestUtils.assertEquals(longList(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14), staleIndex.getRowIds());

        // Create the trigger file in dir2 to force checkpoint recovery on startup
        try (Path triggerPath = new Path().of(dir2.getAbsolutePath()).concat(TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME)) {
            Files.touch(triggerPath.$());
        }

        // Server 2: Start with the specified rebuild setting
        try (TestServerMain ignored = startServerMain(
                dir2.getAbsolutePath(),
                CAIRO_CHECKPOINT_RECOVERY_REBUILD_COLUMN_INDEXES.getEnvVarName(), String.valueOf(rebuildColumnIndexes)
        )) {
            // Read the index AFTER checkpoint recovery but BEFORE any writes.
            // This shows the difference between rebuild=true and rebuild=false.
            IndexSnapshot afterRecoveryIndex = IndexSnapshot.read(dir2.getAbsolutePath(), tableDirName);

            if (rebuildColumnIndexes) {
                // With rebuild=true, checkpoint recovery rebuilt the index from scratch.
                // It should have exactly 10 entries (matching the checkpoint row count) and maxValue=9.
                Assert.assertEquals("With rebuild=true, maxValue should be 9", 9, afterRecoveryIndex.maxValue);
                TestUtils.assertEquals(longList(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), afterRecoveryIndex.getRowIds());
            } else {
                // With rebuild=false, the index file on disk STILL has the stale 15 entries.
                // They will be cleaned up by TableWriter.rollbackIndexes() on first write.
                Assert.assertEquals("With rebuild=false, maxValue still stale at 14", 14, afterRecoveryIndex.maxValue);
                TestUtils.assertEquals(longList(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14), afterRecoveryIndex.getRowIds());
            }
        }
    }

    private void testRecoverCheckpoint(
            String snapshotId,
            String restartedId,
            boolean createTriggerFile,
            boolean expectRecovery
    ) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, snapshotId);
            Assert.assertEquals(engine.getConfiguration().getSnapshotInstanceId(), snapshotId);

            final String nonPartitionedTable = "npt";
            execute(
                    "create table " + nonPartitionedTable + " as " +
                            "(select rnd_str(5,10,2) a, x b from long_sequence(20))",
                    sqlExecutionContext
            );
            final String partitionedTable = "pt";
            execute(
                    "create table " + partitionedTable + " as " +
                            "(select x, timestamp_sequence(0, 100000000000) ts from long_sequence(20)) timestamp(ts) partition by hour"
            );

            if (rnd.nextBoolean()) {
                execute("checkpoint create");
                // also rename ".checkpoint" dir to the legacy "snapshot"
                try (
                        Path p1 = new Path();
                        Path p2 = new Path()
                ) {
                    p1.of(configuration.getDbRoot()).concat(TableUtils.LEGACY_CHECKPOINT_DIRECTORY);
                    p2.of(configuration.getDbRoot()).concat(TableUtils.CHECKPOINT_DIRECTORY);
                    Assert.assertEquals(0, ff.rename(p2.$(), p1.$()));
                    path.of(p1).concat(configuration.getDbDirectory());
                    rootLen = path.size();
                }
            } else {
                execute("snapshot prepare");
                path.of(configuration.getDbRoot()).concat(TableUtils.LEGACY_CHECKPOINT_DIRECTORY).concat(configuration.getDbDirectory());
                rootLen = path.size();
            }

            path.trimTo(rootLen).slash$();
            Assert.assertTrue(Utf8s.toString(path), configuration.getFilesFacade().exists(path.$()));

            execute(
                    "insert into " + nonPartitionedTable +
                            " select rnd_str(3,6,2) a, x+20 b from long_sequence(20)"
            );
            execute(
                    "insert into " + partitionedTable +
                            " select x+20 x, timestamp_sequence(100000000000, 100000000000) ts from long_sequence(20)"
            );

            // Release all readers and writers, but keep the snapshot dir around.
            engine.clear();
            node1.setProperty(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID, restartedId);
            Assert.assertEquals(engine.getConfiguration().getSnapshotInstanceId(), restartedId);

            if (createTriggerFile) {
                createTriggerFile();
            }

            engine.checkpointRecover();

            // In case of recovery, data inserted after PREPARE SNAPSHOT should be discarded.
            int expectedCount = expectRecovery ? 20 : 40;
            assertQuery("select count() from " + nonPartitionedTable)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" +
                            expectedCount + "\n");

            assertQuery("select count() from " + partitionedTable)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" +
                            expectedCount + "\n");

            // Recovery should delete the snapshot dir. Otherwise, the dir should be kept as is.
            path.trimTo(rootLen).slash$();
            if (expectRecovery == configuration.getFilesFacade().exists(path.$())) {
                if (expectRecovery) {
                    Assert.fail("Recovery should happen but the snapshot path still exists:" + Utf8s.toString(path));
                } else {
                    Assert.fail("Recovery shouldn't happen but the snapshot path does not exist:" + Utf8s.toString(path));
                }
            }

            engine.checkpointRelease();
        });
    }

    private record CheckpointReleaseEvent(long timestampMicros, CharSequenceLongHashMap tableDirNamesToSeqTxn) {
    }

    // A partition: its live row count, the furthest file row a live piece reaches (liveFileExtent), the furthest file
    // row it ever held (e), the file row where its column q starts, and its directory
    private record CompositeDayLayout(boolean isComposite, long liveRows, long liveFileExtent, long e,
                                      long columnTopOfQ, File dir) {
    }

    /**
     * Snapshot of a bitmap index file contents for testing purposes.
     * Reads the .k and .v files and extracts all key entries with their row IDs.
     */
    private record IndexSnapshot(IntObjHashMap<LongList> entries, int keyCount, long sequence, long maxValue) {
        private static final long MAX_VALUE_OFFSET = 37L;

        @Override
        public @NotNull String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append("IndexSnapshot{keyCount=").append(keyCount)
                    .append(", sequence=").append(sequence)
                    .append(", maxValue=").append(maxValue)
                    .append(", entries={\n");
            for (int i = 0; i < keyCount; i++) {
                LongList rowIds = entries.get(i);
                sb.append("  key ").append(i).append(": ").append(rowIds != null ? rowIds.size() : 0).append(" entries");
                if (rowIds != null && rowIds.size() > 0) {
                    sb.append(" [");
                    for (int j = 0; j < Math.min(rowIds.size(), 20); j++) {
                        if (j > 0) sb.append(", ");
                        sb.append(rowIds.get(j));
                    }
                    if (rowIds.size() > 20) sb.append(", ...");
                    sb.append("]");
                }
                sb.append("\n");
            }
            sb.append("}}");
            return sb.toString();
        }

        /**
         * Reads index from the standard location in a QuestDB data directory.
         */
        static IndexSnapshot read(String dbRoot, String tableDirName) {
            File tableDir = new File(dbRoot, "db/" + tableDirName);
            File partDir = new File(tableDir, "1970");

            // Find .k file (may have txn suffix)
            File[] keyFiles = partDir.listFiles((_, name) -> name.startsWith("sym" + ".k"));
            if (keyFiles == null || keyFiles.length == 0) {
                throw new IllegalStateException("No key file found for column: " + "sym" + " in " + partDir);
            }
            File keyFile = keyFiles[0];
            String vFileName = keyFile.getName().replace(".k", ".v");
            File valueFile = new File(partDir, vFileName);

            try (
                    MemoryMR keyMem = Vm.getCMRInstance();
                    MemoryMR valueMem = Vm.getCMRInstance()
            ) {
                FilesFacade ff = TestFilesFacadeImpl.INSTANCE;

                try (Path keyPath = new Path().of(keyFile.getAbsolutePath())) {
                    keyMem.of(ff, keyPath.$(), ff.getMapPageSize(), keyFile.length(),
                            MemoryTag.MMAP_DEFAULT, CairoConfiguration.O_NONE, -1);
                }

                long sequence = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE);
                int blockValueCount = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_BLOCK_VALUE_COUNT);
                int keyCount = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_KEY_COUNT);
                long maxValue = keyMem.getLong(MAX_VALUE_OFFSET);

                try (Path valuePath = new Path().of(valueFile.getAbsolutePath())) {
                    valueMem.of(ff, valuePath.$(), valueFile.length(), valueFile.length(), MemoryTag.MMAP_DEFAULT);
                }

                IntObjHashMap<LongList> entries = new IntObjHashMap<>();

                // Read each key entry
                for (int key = 0; key < keyCount; key++) {
                    long keyEntryOffset = BitmapIndexUtils.getKeyEntryOffset(key);
                    long valueCount = keyMem.getLong(keyEntryOffset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);
                    long firstBlockOffset = keyMem.getLong(keyEntryOffset + BitmapIndexUtils.KEY_ENTRY_OFFSET_FIRST_VALUE_BLOCK_OFFSET);

                    LongList rowIds = new LongList();
                    if (valueCount > 0 && firstBlockOffset < valueMem.size()) {
                        long remaining = valueCount;
                        long blockOffset = firstBlockOffset;
                        int blockValueCountMod = blockValueCount - 1;

                        while (remaining > 0 && blockOffset < valueMem.size()) {
                            long cellCount = Math.min(remaining, blockValueCount);
                            for (int i = 0; i < cellCount; i++) {
                                long rowId = valueMem.getLong(blockOffset + i * 8L);
                                rowIds.add(rowId);
                            }
                            remaining -= cellCount;
                            if (remaining > 0) {
                                // Next block pointer is after the values
                                long nextBlockPtrOffset = (blockValueCountMod + 1) * 8L + 8;
                                blockOffset = valueMem.getLong(blockOffset + nextBlockPtrOffset);
                            }
                        }
                    }
                    entries.put(key, rowIds);
                }

                return new IndexSnapshot(entries, keyCount, sequence, maxValue);
            }
        }

        LongList getRowIds() {
            return entries.get(1);
        }
    }

    /**
     * Wrapper for ServerConfiguration that allows overriding the CairoConfiguration.
     */
    private record ServerConfigurationWrapper(ServerConfiguration delegate,
                                              CairoConfiguration cairoConfig) implements ServerConfiguration {

        @Override
        public CairoConfiguration getCairoConfiguration() {
            return cairoConfig;
        }

        @Override
        public WorkerPoolConfiguration getExportPoolConfiguration() {
            return delegate.getExportPoolConfiguration();
        }

        @Override
        public FactoryProvider getFactoryProvider() {
            return delegate.getFactoryProvider();
        }

        @Override
        public HttpServerConfiguration getHttpMinServerConfiguration() {
            return delegate.getHttpMinServerConfiguration();
        }

        @Override
        public HttpFullFatServerConfiguration getHttpServerConfiguration() {
            return delegate.getHttpServerConfiguration();
        }

        @Override
        public LineTcpReceiverConfiguration getLineTcpReceiverConfiguration() {
            return delegate.getLineTcpReceiverConfiguration();
        }

        @Override
        public LineUdpReceiverConfiguration getLineUdpReceiverConfiguration() {
            return delegate.getLineUdpReceiverConfiguration();
        }

        @Override
        public WorkerPoolConfiguration getLiveViewRefreshPoolConfiguration() {
            return delegate.getLiveViewRefreshPoolConfiguration();
        }

        @Override
        public WorkerPoolConfiguration getMatViewRefreshPoolConfiguration() {
            return delegate.getMatViewRefreshPoolConfiguration();
        }

        @Override
        public MemoryConfiguration getMemoryConfiguration() {
            return delegate.getMemoryConfiguration();
        }

        @Override
        public Metrics getMetrics() {
            return delegate.getMetrics();
        }

        @Override
        public MetricsConfiguration getMetricsConfiguration() {
            return delegate.getMetricsConfiguration();
        }

        @Override
        public PGConfiguration getPGWireConfiguration() {
            return delegate.getPGWireConfiguration();
        }

        @Override
        public PublicPassthroughConfiguration getPublicPassthroughConfiguration() {
            return delegate.getPublicPassthroughConfiguration();
        }

        @Override
        public WorkerPoolConfiguration getSharedWorkerPoolNetworkConfiguration() {
            return delegate.getSharedWorkerPoolNetworkConfiguration();
        }

        @Override
        public WorkerPoolConfiguration getSharedWorkerPoolQueryConfiguration() {
            return delegate.getSharedWorkerPoolQueryConfiguration();
        }

        @Override
        public WorkerPoolConfiguration getSharedWorkerPoolWriteConfiguration() {
            return delegate.getSharedWorkerPoolWriteConfiguration();
        }

        @Override
        public WorkerPoolConfiguration getViewCompilerPoolConfiguration() {
            return delegate.getViewCompilerPoolConfiguration();
        }

        @Override
        public WorkerPoolConfiguration getWalApplyPoolConfiguration() {
            return delegate.getWalApplyPoolConfiguration();
        }

        @Override
        public void init(CairoEngine engine, FreeOnExit freeOnExit) {
            delegate.init(engine, freeOnExit);
        }
    }

    private static void validateOnly(String sql) throws SqlException {
        final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) sqlExecutionContext;
        ctx.setValidationOnly(true);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.compile(sql, ctx);
        } finally {
            ctx.setValidationOnly(false);
        }
    }

    // While armed, fails the open of one file, or its creation with touch().
    private static class IndexFileFailingFacade extends TestFilesFacadeImpl {
        private volatile Utf8String failingFile;
        private volatile boolean isTouchFailing;

        @Override
        public long openRW(LPSZ name, int opts) {
            final Utf8String file = failingFile;
            if (file != null && !isTouchFailing && Utf8s.endsWith(name, file)) {
                return -1;
            }
            return super.openRW(name, opts);
        }

        @Override
        public boolean touch(LPSZ path) {
            final Utf8String file = failingFile;
            if (file != null && isTouchFailing && Utf8s.endsWith(path, file)) {
                return false;
            }
            return super.touch(path);
        }

        private void arm(String file, boolean isTouchFailing) {
            this.isTouchFailing = isTouchFailing;
            failingFile = new Utf8String(file);
        }

        private void disarm() {
            failingFile = null;
        }
    }

    private static class TestFilesFacade extends TestFilesFacadeImpl {

        // Names the dir each fd was opened for, while isSyncfsForced records syncfs targets.
        private final LongObjHashMap<String> openedPaths = new LongObjHashMap<>();
        final ObjList<String> syncfsDirs = new ObjList<>();
        boolean errorOnRegistryFileCopy = false;
        boolean errorOnRegistryFileRemoval = false;
        boolean errorOnSync = false;
        boolean errorOnSyncfs = false;
        boolean errorOnTriggerFileRemoval = false;
        // Fails the opening for writing of this file, while set.
        volatile Utf8String failingOpenRwFile;
        // Reports every entry the volume flush lists as of unknown type, as a file system without entry types does.
        boolean isEntryTypeUnknown = false;
        // Takes the syncfs(2) path on any OS, and records the dir behind every syncfs call.
        boolean isSyncfsForced = false;
        // Plays Windows: no filesystem-wide syncfs, a restricted file system, and a sync() that returns -1.
        boolean isWindowsSyncSimulated = false;
        // The unknown types findType returned, so a test can see that the method it selects still lists.
        int unknownTypes = 0;

        @Override
        public int copy(LPSZ from, LPSZ to) {
            if (errorOnRegistryFileCopy
                    && Utf8s.endsWithAscii(from, WalUtils.TABLE_REGISTRY_NAME_FILE + ".0")
                    && Utf8s.endsWithAscii(to, WalUtils.TABLE_REGISTRY_NAME_FILE + ".0")
            ) {
                return -1;
            }
            return super.copy(from, to);
        }

        @Override
        public int findType(long findPtr) {
            if (isEntryTypeUnknown && StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> frame.getClassName().endsWith(".DatabaseCheckpointAgent") && frame.getMethodName().equals("syncVolumes")))) {
                unknownTypes++;
                return Files.DT_UNKNOWN;
            }
            return super.findType(findPtr);
        }

        @Override
        public boolean removeQuiet(LPSZ name) {
            if (errorOnTriggerFileRemoval && Utf8s.endsWithAscii(name, TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME)) {
                return false;
            }
            if (errorOnRegistryFileRemoval && Utf8s.endsWithAscii(name, WalUtils.TABLE_REGISTRY_NAME_FILE + ".0")) { // version 0
                return false;
            }
            return super.removeQuiet(name);
        }

        @Override
        public boolean isRestrictedFileSystem() {
            return isWindowsSyncSimulated || super.isRestrictedFileSystem();
        }

        @Override
        public boolean isSyncfsFileSystemWide() {
            if (isWindowsSyncSimulated) {
                return false;
            }
            return isSyncfsForced || super.isSyncfsFileSystemWide();
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            if (isSyncfsForced && fd > -1) {
                openedPaths.put(fd, Utf8s.stringFromUtf8Bytes(name));
            }
            return fd;
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final Utf8String file = failingOpenRwFile;
            if (file != null && Utf8s.equals(file, name)) {
                return -1;
            }
            return super.openRW(name, opts);
        }

        @Override
        public int sync() {
            if (!errorOnSync && !isWindowsSyncSimulated) {
                return super.sync();
            }
            return -1;
        }

        @Override
        public void syncfs(long fd) {
            if (isSyncfsForced) {
                syncfsDirs.add(openedPaths.get(fd));
            }
            if (errorOnSyncfs) {
                throw CairoException.dataSyncFailure(this, 5, "syncfs", "could not syncfs [fd=" + fd + ']');
            }
            super.syncfs(fd);
        }

        void reset() {
            errorOnSync = false;
            errorOnSyncfs = false;
            errorOnTriggerFileRemoval = false;
            errorOnRegistryFileRemoval = false;
            errorOnRegistryFileCopy = false;
            failingOpenRwFile = null;
            isEntryTypeUnknown = false;
            isSyncfsForced = false;
            isWindowsSyncSimulated = false;
            openedPaths.clear();
            syncfsDirs.clear();
        }
    }
}
