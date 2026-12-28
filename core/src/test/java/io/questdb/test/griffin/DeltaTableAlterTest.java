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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.TableModeState;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriteMode;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.wal.UnsupportedWalTxnTypeHandler;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.mp.SCSequence;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.tasks.TableWriterTask;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static io.questdb.cairo.sql.AsyncWriterCommand.Error.CAIRO_ERROR;
import static io.questdb.cairo.wal.WalUtils.CONVERT_FILE_NAME;
import static io.questdb.tasks.TableWriterTask.TSK_COMPLETE;

public class DeltaTableAlterTest extends AbstractCairoTest {
    private static boolean isDeltaSupported;
    private static boolean isEmptySwitchHandlerEnabled;
    private static boolean isReadOnly;
    // Runs once, after SUSPEND WAL has checked the table's mode and before it suspends the table.
    private static Runnable onSuspend;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public void addWalApplySuspended(TableToken tableToken) {
                final Runnable hook = onSuspend;
                if (hook != null) {
                    onSuspend = null;
                    hook.run();
                }
                super.addWalApplySuspended(tableToken);
            }

            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                if (!isEmptySwitchHandlerEnabled) {
                    return super.getWalTxnTypeHandler();
                }
                return new WalTxnTypeHandler() {
                    @Override
                    public void applyDeltaTableSwitch(TableWriter writer, long seqTxn) {
                        Assert.assertEquals(0, writer.getTxWriter().getPartitionCount());
                        writer.completeDeltaTableSwitch(seqTxn);
                    }

                    @Override
                    public int applyUnknownWalTxn(byte type, TableWriter writer, WalEventCursor cursor, long seqTxn) {
                        return UnsupportedWalTxnTypeHandler.INSTANCE.applyUnknownWalTxn(type, writer, cursor, seqTxn);
                    }
                };
            }

            @Override
            public boolean isDeltaTableSupported() {
                return isDeltaSupported;
            }

            @Override
            public boolean isReadOnlyMode() {
                return isReadOnly || super.isReadOnlyMode();
            }

            @Override
            protected TableWriterAPI createDeltaTableWriter(TableToken token, String reason) {
                return (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(), new Class<?>[]{TableWriterAPI.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("close")) {
                                return null;
                            }
                            throw new UnsupportedOperationException("OSS empty-table fixture cannot write");
                        }
                );
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        isDeltaSupported = true;
        isEmptySwitchHandlerEnabled = false;
        isReadOnly = false;
        onSuspend = null;
        super.setUp();
    }

    @Test
    public void testAlreadyDeltaAlterDoesNotMintSwitch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY DELTA");
            TableToken token = engine.verifyTableName("x");
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)
            ) {
                Assert.assertEquals(OperationFuture.QUERY_COMPLETE, future.getStatus());
            }
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertTrue(engine.getTableModeState(token).isDelta());
        });
    }

    @Test
    public void testBorrowedWalWriterRefusesSchemaAndDataWritesDuringAndAfterSwitch() throws Exception {
        assertMemoryLeak(() -> {
            isEmptySwitchHandlerEnabled = true;
            TableToken token = createWalTable();
            try (
                    WalWriter borrowed = engine.getWalWriter(token);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)
            ) {
                // During SwitchPending, committing on a borrowed WalWriter must fail fast with tableModeTransition.
                TableWriter.Row row = borrowed.newRow(1000);
                row.putInt(1, 7);
                row.append();
                CairoException pendingCommit = Assert.assertThrows(CairoException.class, borrowed::commit);
                Assert.assertTrue(pendingCommit.isTableModeTransition());
                borrowed.rollback();

                drainWalQueue();
                Assert.assertEquals(OperationFuture.QUERY_COMPLETE, future.await(1));
                Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));
                AlterOperationBuilder builder = new AlterOperationBuilder().ofAddColumn(0, token, token.getTableId());
                builder.addColumnToList("late_column", 0, ColumnType.LONG, 0, false, IndexType.NONE, 0, false);
                try (AlterOperation operation = builder.build()) {
                    operation.withSecurityContext(sqlExecutionContext.getSecurityContext());
                    CairoException error = Assert.assertThrows(CairoException.class, () -> borrowed.apply(operation, true));
                    Assert.assertTrue(error.isTableModeTransition());
                    TestUtils.assertContains(error.getFlyweightMessage(), "WAL schema changes are not supported for Delta tables");
                }
                Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(token));
                try (TableReader reader = engine.getReader(token); var metadata = engine.getSequencerMetadata(token)) {
                    Assert.assertEquals(2, reader.getMetadata().getColumnCount());
                    Assert.assertEquals(0, reader.getMetadataVersion());
                    Assert.assertEquals(-1, reader.getMetadata().getColumnIndexQuiet("late_column"));
                    Assert.assertEquals(2, metadata.getColumnCount());
                    Assert.assertEquals(0, metadata.getMetadataVersion());
                    Assert.assertEquals(-1, metadata.getColumnIndexQuiet("late_column"));
                }
            }
        });
    }

    @Test
    public void testCheckpointAndSwitchMutualExclusion() throws Exception {
        assertMemoryLeak(() -> {
            isEmptySwitchHandlerEnabled = true;
            TableToken token = createWalTable();
            // 1. Active checkpoint blocks SET TYPE DELTA.
            execute("CHECKPOINT CREATE");
            try {
                CairoException switchErr = Assert.assertThrows(
                        CairoException.class,
                        () -> engine.getDeltaTableCoordinator().beginSwitch(token)
                );
                Assert.assertTrue(switchErr.isTableModeTransition());
                TestUtils.assertContains(switchErr.getFlyweightMessage(), "checkpoint is in progress");
                Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
            } finally {
                execute("CHECKPOINT RELEASE");
            }
            // 2. Active SwitchPending blocks CHECKPOINT CREATE.
            long switchTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            Assert.assertEquals(1, switchTxn);
            CairoException cpErr = Assert.assertThrows(CairoException.class, () -> execute("CHECKPOINT CREATE"));
            Assert.assertTrue(cpErr.isTableModeTransition());
            TestUtils.assertContains(cpErr.getFlyweightMessage(), "Delta table switch is pending");
            // 3. Once switch completes in OSS (without Enterprise DeltaCheckpoint), CHECKPOINT CREATE
            // refuses with the Delta-table unsupported error rather than switch-pending.
            drainWalQueue();
            Assert.assertTrue(engine.getTableModeState(token).isDelta());
            CairoException afterErr = Assert.assertThrows(CairoException.class, () -> execute("CHECKPOINT CREATE"));
            Assert.assertFalse(afterErr.isTableModeTransition());
            TestUtils.assertContains(afterErr.getFlyweightMessage(), "checkpoint and backup are not supported for Delta tables");
        });
    }

    @Test
    public void testCompileDoesNotSubmitSwitch() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery query = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext);
                Assert.assertEquals(CompiledQuery.ALTER, query.getType());
                Assert.assertEquals(AlterOperation.SET_TABLE_TYPE_DELTA, query.getAlterOperation().getCommand());
                query.closeAllButSelect();
            }
            assertWalUnchanged(token);
        });
    }

    @Test
    public void testDropTableFailsAwaitingSwitchFuture() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)
            ) {
                Assert.assertEquals(new TableModeState.SwitchPending(1), engine.getTableModeState(token));
                execute("DROP TABLE x");
                CairoException error = Assert.assertThrows(CairoException.class, () -> future.await(10_000));
                TestUtils.assertContains(error.getFlyweightMessage(), "table does not exist");
            }
            drainWalQueue();
            assertTableDirectoryRemoved(token);
        });
    }

    @Test
    public void testDropTableWithSuspendedPendingSwitch() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            execute("INSERT INTO x VALUES ('2020-01-01', 42)");
            drainWalQueue();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)
            ) {
                drainWalQueue();
                Assert.assertThrows(SqlException.class, () -> future.await(1));
            }
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(new TableModeState.SwitchPending(2), engine.getTableModeState(token));
            execute("DROP TABLE x");
            Assert.assertTrue(engine.isTableDropped(token));
            drainWalQueue();
            assertTableDirectoryRemoved(token);
            TableToken recreated = createWalTable();
            Assert.assertNotEquals(token.getTableId(), recreated.getTableId());
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(recreated));
            execute("INSERT INTO x VALUES ('2020-01-02', 7)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(recreated));
            assertQuery("SELECT v FROM x").noLeakCheck().expectSize().returns("v\n7\n");
        });
    }

    @Test
    public void testExecutionReauthorizesCachedAlter() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
            ) {
                CompiledQuery query = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext);
                context.with(ReadOnlySecurityContext.INSTANCE);
                Assert.assertThrows(CairoException.class, () -> query.execute(context, null, true));
            }
            assertWalUnchanged(token);
        });
    }

    @Test
    public void testForceDropRefusesFinalizedAndSwitchPendingTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY DELTA");
            TableToken deltaToken = engine.verifyTableName("x");
            assertForceDropRefused("x");
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(deltaToken));

            execute("CREATE TABLE y (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken walToken = engine.verifyTableName("y");
            execute("INSERT INTO y VALUES ('2020-01-01', 42)");
            drainWalQueue();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE y SET TYPE DELTA", sqlExecutionContext).execute(null)
            ) {
                drainWalQueue();
                Assert.assertThrows(SqlException.class, () -> future.await(1));
                assertForceDropRefused("y");
                Assert.assertEquals(new TableModeState.SwitchPending(2), engine.getTableModeState(walToken));
                Assert.assertEquals(2, engine.getTableSequencerAPI().lastTxn(walToken));
                assertQuery("SELECT count() FROM y").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            }
        });
    }

    @Test
    public void testGetSequencedWriterRefusesReadOnlyAfterDeltaSwitch() throws Exception {
        assertMemoryLeak(() -> {
            isEmptySwitchHandlerEnabled = true;
            TableToken token = createWalTable();
            engine.getDeltaTableCoordinator().beginSwitch(token);
            drainWalQueue();
            Assert.assertTrue(engine.getTableModeState(token).isDelta());
            isReadOnly = true;
            try {
                CairoException error = Assert.assertThrows(
                        CairoException.class,
                        () -> engine.getTableWriterAPI(token, "read-only-delta")
                );
                Assert.assertTrue(error.isReadOnlyAccessRefusal());
            } finally {
                isReadOnly = false;
            }
        });
    }

    @Test
    public void testInlineCommandRefusesDeltaWriterAfterStaleAdmissionCheck() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            try (TableWriter writer = engine.getWriter(token, "test")) {
                writer.completeDeltaTableSwitch(0);
            }
            Assert.assertFalse(engine.getTableModeState(token).isDelta());
            for (boolean hasWriterIdSink : new boolean[]{false, true}) {
                try (AlterOperation operation = new AlterOperationBuilder()
                        .ofSetParamUncommittedRows(0, token, token.getTableId(), 99)
                        .build()) {
                    CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        try (TableWriter ignored = hasWriterIdSink
                                ? engine.getWriterOrPublishCommand(token, operation, writerId -> Assert.fail("command was queued"))
                                : engine.getWriterOrPublishCommand(token, operation)) {
                            Assert.fail("acquired native writer for Delta command");
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "legacy writer commands are not supported for Delta tables");
                }
                try (TableWriter writer = engine.getWriter(token, "test")) {
                    Assert.assertNotEquals(99, writer.getMetadata().getMaxUncommittedRows());
                }
            }
        });
    }

    @Test
    public void testMissingProviderRefusesBeforeSwitch() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            isDeltaSupported = false;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery query = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext);
                Assert.assertThrows(CairoException.class, () -> query.execute(null));
            }
            assertWalUnchanged(token);
        });
    }

    @Test
    public void testPendingBacklogAndSuspendedTableRefusedAtEntry() throws Exception {
        assertMemoryLeak(() -> {
            isEmptySwitchHandlerEnabled = true;
            TableToken token = createWalTable();
            // 1. Unapplied WAL backlog refuses entry cleanly without minting SWITCH.
            execute("INSERT INTO x VALUES ('2020-01-01', 1)");
            CairoException backlogErr = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().beginSwitch(token)
            );
            TestUtils.assertContains(backlogErr.getFlyweightMessage(), "WAL transactions are pending");
            Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));

            // 2. Suspended table refuses entry cleanly without minting SWITCH.
            drainWalQueue();
            execute("ALTER TABLE x SUSPEND WAL");
            CairoException suspendedErr = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().beginSwitch(token)
            );
            TestUtils.assertContains(suspendedErr.getFlyweightMessage(), "suspended");
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
        });
    }

    @Test
    public void testPendingFutureAndCloseDoNotAcknowledgeOrCancelSwitch() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            TableSequencerAPI api = engine.getTableSequencerAPI();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)) {
                    Assert.assertEquals(1, api.lastTxn(token));
                    Assert.assertEquals(OperationFuture.QUERY_STARTED, future.await(1));
                }
                try (OperationFuture retry = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)) {
                    Assert.assertEquals(1, api.lastTxn(token));
                    Assert.assertEquals(OperationFuture.QUERY_STARTED, retry.await(1));
                }
            }
            Assert.assertThrows(CairoException.class, () -> api.nextTxn(token, 1, 0, 0, 0, 0, 0, 1));
            Assert.assertEquals(new TableModeState.SwitchPending(1), engine.getTableModeState(token));
        });
    }

    @Test
    public void testQueuedCommandDefersUntilSwitchAndThenFailsWithoutMutation() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            SCSequence events = new SCSequence();
            engine.getMessageBus().getTableWriterEventFanOut().and(events);
            try (AlterOperation operation = new AlterOperationBuilder()
                    .ofSetParamUncommittedRows(0, token, token.getTableId(), 99)
                    .build()) {
                final long correlation = engine.getCommandCorrelationId();
                operation.setCommandCorrelationId(correlation);
                final long seqTxn;
                final int originalMaxUncommittedRows;
                try (TableWriter writer = engine.getWriter(token, "hold for queued command")) {
                    originalMaxUncommittedRows = writer.getMetadata().getMaxUncommittedRows();
                    Assert.assertNotEquals(99, originalMaxUncommittedRows);
                    AtomicReference<Throwable> error = new AtomicReference<>();
                    Thread publisher = new Thread(() -> {
                        try (TableWriter acquired = engine.getWriterOrPublishCommand(token, operation)) {
                            Assert.assertNull("another thread owns the writer, so command must queue", acquired);
                        } catch (Throwable th) {
                            error.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    }, "delta-queued-command");
                    publisher.start();
                    publisher.join(30_000);
                    Assert.assertFalse(publisher.isAlive());
                    if (error.get() != null) {
                        throw new AssertionError(error.get());
                    }
                    seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
                    writer.tick();
                    Assert.assertEquals(-1, events.next());
                    Assert.assertEquals(originalMaxUncommittedRows, writer.getMetadata().getMaxUncommittedRows());
                    writer.completeDeltaTableSwitch(seqTxn);
                }
                engine.getDeltaTableCoordinator().finishSwitch(token);
                try (TableWriter writer = engine.getWriter(token, "drain legacy command")) {
                    writer.tick();
                    Assert.assertEquals(originalMaxUncommittedRows, writer.getMetadata().getMaxUncommittedRows());
                    Assert.assertEquals(seqTxn, writer.getSeqTxn());
                }
                boolean isRejected = false;
                long cursor;
                while ((cursor = events.next()) >= 0) {
                    try {
                        TableWriterTask event = engine.getMessageBus().getTableWriterEventQueue().get(cursor);
                        if (event.getInstance() == correlation && event.getType() == TSK_COMPLETE) {
                            Assert.assertEquals(CAIRO_ERROR, Unsafe.getInt(event.getData()));
                            isRejected = true;
                        }
                    } finally {
                        events.done(cursor);
                    }
                }
                Assert.assertTrue("the queued command must receive an explicit rejection", isRejected);
                Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
            } finally {
                engine.getMessageBus().getTableWriterEventFanOut().remove(events);
            }
        });
    }

    @Test
    public void testReadOnlyExecutionRefusesBeforeSwitch() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery query = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext);
                isReadOnly = true;
                try {
                    CairoException error = Assert.assertThrows(CairoException.class, () -> query.execute(null));
                    Assert.assertTrue(error.isReadOnlyAccessRefusal());
                } finally {
                    isReadOnly = false;
                }
            }
            assertWalUnchanged(token);
        });
    }

    @Test
    public void testRemotelyServedUploadedAndReadOnlyPartitionsRefusedForDeltaSwitch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x_remote (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x_remote VALUES ('2020-01-01T00:00:00.000000Z', 1)");
            execute("CREATE TABLE x_ro (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x_ro VALUES ('2020-01-01T00:00:00.000000Z', 1)");
            execute("CREATE TABLE x_uploaded (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x_uploaded VALUES ('2020-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            TableToken remoteToken = engine.verifyTableName("x_remote");
            try (TableWriter writer = engine.getWriter(remoteToken, "mark-remotely-served")) {
                writer.getTxWriter().setPartitionParquet(writer.getPartitionTimestamp(0), 1024L);
                writer.getTxWriter().setPartitionParquetGenerated(0, false);
                writer.getTxWriter().setPartitionRemote(0, true);
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            CairoException remoteErr = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().validateSwitchOnly(remoteToken)
            );
            TestUtils.assertContains(remoteErr.getFlyweightMessage(), "Delta conversion requires a local table");

            TableToken roToken = engine.verifyTableName("x_ro");
            try (TableWriter writer = engine.getWriter(roToken, "mark-read-only")) {
                writer.getTxWriter().setPartitionReadOnly(0, true);
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            CairoException roErr = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().validateSwitchOnly(roToken)
            );
            TestUtils.assertContains(roErr.getFlyweightMessage(), "Delta conversion requires local partition sources");

            TableToken uploadedToken = engine.verifyTableName("x_uploaded");
            try (TableWriter writer = engine.getWriter(uploadedToken, "mark-uploaded")) {
                writer.getTxWriter().setPartitionRemote(0, true);
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            CairoException uploadedErr = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().validateSwitchOnly(uploadedToken)
            );
            TestUtils.assertContains(uploadedErr.getFlyweightMessage(), "Delta conversion requires a local table");
        });
    }

    @Test
    public void testRenameTableCopyPreservesDeltaWriteMode() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY DELTA");
            TableToken deltaToken = engine.verifyTableName("x");
            try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                CairoTable deltaTable = metadataRO.getTable(deltaToken);
                Assert.assertNotNull(deltaTable);
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, deltaTable.getWriteMode());
                CairoTable copied = new CairoTable(deltaToken.renamed("x_renamed"), deltaTable);
                Assert.assertEquals("x_renamed", copied.getTableToken().getTableName());
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, copied.getWriteMode());
            }
        });
    }

    @Test
    public void testResumeFromTxnPastSwitchRefused() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            long switchTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            Assert.assertEquals(1, switchTxn);
            // OSS handler suspends on apply.
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            // Attempting to skip SWITCH via RESUME WAL FROM TRANSACTION > S must be refused.
            CairoException err = Assert.assertThrows(
                    CairoException.class,
                    () -> execute("ALTER TABLE x RESUME WAL FROM TRANSACTION " + (switchTxn + 1))
            );
            Assert.assertTrue(err.isTableModeTransition());
            TestUtils.assertContains(err.getFlyweightMessage(), "cannot skip a pending Delta table switch");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
        });
    }

    @Test
    public void testSwitchPendingRefusesConcurrentAdminDdlAndViews() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            isEmptySwitchHandlerEnabled = true;
            TableToken token = createWalTable();
            long switchTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            Assert.assertEquals(1, switchTxn);

            // RENAME TABLE refused during SwitchPending
            CairoException renameErr = Assert.assertThrows(CairoException.class, () -> execute("RENAME TABLE x TO x2"));
            Assert.assertTrue(renameErr.isTableModeTransition());

            // SUSPEND WAL refused during SwitchPending
            CairoException suspendErr = Assert.assertThrows(CairoException.class, () -> execute("ALTER TABLE x SUSPEND WAL"));
            Assert.assertTrue(suspendErr.isTableModeTransition());

            // SET TYPE WAL / BYPASS WAL refused during SwitchPending
            SqlException walErr = Assert.assertThrows(SqlException.class, () -> execute("ALTER TABLE x SET TYPE WAL"));
            TestUtils.assertContains(walErr.getFlyweightMessage(), "cannot change table type of a Delta table");
            SqlException bypassErr = Assert.assertThrows(SqlException.class, () -> execute("ALTER TABLE x SET TYPE BYPASS WAL"));
            TestUtils.assertContains(bypassErr.getFlyweightMessage(), "cannot change table type of a Delta table");
            try (Path path = new Path()) {
                Assert.assertFalse(configuration.getFilesFacade().exists(path.of(root).concat(token).concat(CONVERT_FILE_NAME).$()));
            }

            // CREATE MATERIALIZED VIEW / LIVE VIEW refused during SwitchPending
            CairoException mvErr = Assert.assertThrows(
                    CairoException.class,
                    () -> execute("CREATE MATERIALIZED VIEW mv WITH BASE x REFRESH MANUAL AS (SELECT ts, count() c FROM x SAMPLE BY 1h)")
            );
            Assert.assertTrue(mvErr.isTableModeTransition());
            CairoException lvErr = Assert.assertThrows(
                    CairoException.class,
                    () -> execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS (SELECT ts, avg(v) OVER (ORDER BY ts ROWS 10 PRECEDING) a FROM x)")
            );
            Assert.assertTrue(lvErr.isTableModeTransition());

            // REBASE WAL refused even if hard-suspended during SwitchPending
            engine.addWalApplySuspended(token);
            engine.getTableSequencerAPI().suspendTable(token, io.questdb.cairo.ErrorTag.NONE, "injected");
            CairoException rebaseErr = Assert.assertThrows(CairoException.class, () -> execute("ALTER TABLE x REBASE WAL"));
            Assert.assertTrue(rebaseErr.isTableModeTransition());
            engine.getTableSequencerAPI().resumeTable(token, -1);

            drainWalQueue();
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));
            engine.getTableNameRegistry().reconcile();

            // After completion, SET TYPE WAL and SET TYPE BYPASS WAL stay refused.
            SqlException afterWalErr = Assert.assertThrows(SqlException.class, () -> execute("ALTER TABLE x SET TYPE WAL"));
            TestUtils.assertContains(afterWalErr.getFlyweightMessage(), "cannot change table type of a Delta table");
            SqlException afterBypassErr = Assert.assertThrows(SqlException.class, () -> execute("ALTER TABLE x SET TYPE BYPASS WAL"));
            TestUtils.assertContains(afterBypassErr.getFlyweightMessage(), "cannot change table type of a Delta table");
        });
    }

    @Test
    public void testSuspendAndSwitchCannotBothTakeEffect() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            final ReentrantLock ddlGate = (ReentrantLock) engine.getDeltaTableCoordinator().getDdlGateLock();
            final AtomicReference<Throwable> switchError = new AtomicReference<>();
            final Thread switcher = new Thread(() -> {
                try {
                    engine.getDeltaTableCoordinator().beginSwitch(token);
                } catch (Throwable th) {
                    switchError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "begin-switch");
            // The switch arrives in the middle of SUSPEND WAL: it runs to its end, or waits for the statement.
            onSuspend = () -> {
                switcher.start();
                while (switcher.isAlive() && !ddlGate.hasQueuedThread(switcher)) {
                    Os.pause();
                }
            };
            execute("ALTER TABLE x SUSPEND WAL");
            switcher.join();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
            Assert.assertEquals("no SWITCH is in the log", 0, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertTrue(String.valueOf(switchError.get()), switchError.get() instanceof CairoException);
            TestUtils.assertContains(((CairoException) switchError.get()).getFlyweightMessage(), "suspended");
        });
    }

    @Test
    public void testSuspendedApplyFailsFutureWithoutCompletingSwitch() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)
            ) {
                drainWalQueue();
                SqlException error = Assert.assertThrows(SqlException.class, () -> future.await(1));
                TestUtils.assertContains(error.getFlyweightMessage(), "Delta table switch is suspended");
                TestUtils.assertContains(error.getFlyweightMessage(), "cairo.wal.apply.suspended.tables");
                TestUtils.assertContains(error.getFlyweightMessage(), "ALTER TABLE RESUME WAL [table=x, error=");
                Assert.assertEquals(OperationFuture.QUERY_STARTED, future.getStatus());
                Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(token));
                Assert.assertEquals(new TableModeState.SwitchPending(1), engine.getTableModeState(token));
            }
        });
    }

    @Test
    public void testSuspendedFutureCompletesAfterResume() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)
            ) {
                drainWalQueue();
                Assert.assertThrows(SqlException.class, () -> future.await(1));
                isEmptySwitchHandlerEnabled = true;
                engine.getTableSequencerAPI().resumeTable(token, 0);
                drainWalQueue();
                Assert.assertEquals(OperationFuture.QUERY_COMPLETE, future.await(1));
                Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(token));
                Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));
            }
        });
    }

    @Test
    public void testTimedOutFutureCompletesAndRepeatDoesNotMintSwitch() throws Exception {
        assertMemoryLeak(() -> {
            isEmptySwitchHandlerEnabled = true;
            TableToken token = createWalTable();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)) {
                    Assert.assertEquals(OperationFuture.QUERY_STARTED, future.await(1));
                    drainWalQueue();
                    Assert.assertEquals(OperationFuture.QUERY_COMPLETE, future.await(1));
                }
                try (OperationFuture repeat = compiler.compile("ALTER TABLE x SET TYPE DELTA", sqlExecutionContext).execute(null)) {
                    Assert.assertEquals(OperationFuture.QUERY_COMPLETE, repeat.getStatus());
                }
            }
            Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));
        });
    }

    @Test
    public void testValidationOnlyExecutionDoesNotSubmitSwitch() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createWalTable();
            SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            context.setValidationOnly(true);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    OperationFuture future = compiler.compile("ALTER TABLE x SET TYPE DELTA", context).execute(null)
            ) {
                Assert.assertEquals(OperationFuture.QUERY_COMPLETE, future.getStatus());
            } finally {
                context.setValidationOnly(false);
            }
            assertWalUnchanged(token);
        });
    }

    private static void assertForceDropRefused(String tableName) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            CompiledQuery query = compiler.compile("ALTER TABLE " + tableName + " FORCE DROP PARTITION LIST '2020-01-01'", sqlExecutionContext);
            CairoException error = Assert.assertThrows(CairoException.class, () -> query.execute(null));
            TestUtils.assertContains(error.getFlyweightMessage(), "force WAL bypass is not supported for Delta tables");
        }
    }

    private static void assertTableDirectoryRemoved(TableToken token) {
        try (Path path = new Path()) {
            Assert.assertFalse(configuration.getFilesFacade().exists(path.of(root).concat(token).concat(TableUtils.TXN_FILE_NAME).$()));
            engine.releaseInactiveTableSequencers();
            try (WalPurgeJob job = new WalPurgeJob(engine, configuration.getFilesFacade(), configuration.getMicrosecondClock())) {
                job.run();
            }
            Assert.assertFalse(configuration.getFilesFacade().exists(path.of(root).concat(token).$()));
        }
    }

    private static void assertWalUnchanged(TableToken token) {
        Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(token));
        Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
        try (Path path = new Path()) {
            Assert.assertFalse(configuration.getFilesFacade().exists(path.of(root).concat(token).concat(CONVERT_FILE_NAME).$()));
        }
    }

    private static TableToken createWalTable() throws SqlException {
        execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        return engine.verifyTableName("x");
    }
}
