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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.AlterTableContextException;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.ColumnIndexerJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolCountProvider;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.MetadataService;
import io.questdb.cairo.wal.TableWriterPressureControl;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TableWriterPressureControlImpl;
import io.questdb.cutlass.line.udp.DefaultLineUdpReceiverConfiguration;
import io.questdb.cutlass.line.udp.LineUdpLexer;
import io.questdb.cutlass.line.udp.LineUdpParserImpl;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static io.questdb.cairo.ErrorTag.*;
import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;
import static io.questdb.cairo.TableUtils.META_FILE_NAME;
import static io.questdb.cairo.wal.WalUtils.WAL_NAME_BASE;
import static io.questdb.std.Files.SEPARATOR;
import static io.questdb.test.tools.TestUtils.assertEventually;

public class WalTableFailureTest extends AbstractCairoTest {
    private static final String SAVED_LAG_INSERT = "INSERT INTO %s SELECT timestamp_sequence('2022-02-25T01:00', 1_000_000L), x, 'k' || (x %% 7), 'r' || x FROM long_sequence(1_000)";
    private boolean isWalApplyStarted;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
    }

    @Test
    public void testAddColumnFailToApplySequencerMetadataStructureChangeTransaction() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            try (TableWriterAPI twa = engine.getTableWriterAPI(tableToken, "test")) {
                AtomicInteger counter = new AtomicInteger(2);
                AlterOperation dodgyAlterOp = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
                        if (counter.decrementAndGet() == 0) {
                            throw new IndexOutOfBoundsException();
                        }
                        svc.addColumn(
                                "new_column",
                                ColumnType.INT,
                                0,
                                false,
                                IndexType.NONE,
                                12,
                                false,
                                false,
                                null
                        );
                        return 0;
                    }

                    @Override
                    public @NotNull TableToken getTableToken() {
                        return tableToken;
                    }

                    @Override
                    public boolean isStructural() {
                        return true;
                    }
                };
                dodgyAlterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);

                try {
                    twa.apply(dodgyAlterOp, true);
                    Assert.fail("Expected exception is missing");
                } catch (CairoException ex) {
                    //expected
                    TestUtils.assertContains(ex.getFlyweightMessage(), "invalid alter table command");
                }
            }

            drainWalQueue();
            execute("insert into " + tableToken.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testAddColumnFailToSerialiseToSequencerTransactionLog() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            try (TableWriterAPI twa = engine.getTableWriterAPI(tableToken, "test")) {
                AlterOperation dodgyAlterOp = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
                        svc.addColumn(
                                "new_column",
                                ColumnType.INT,
                                0,
                                false,
                                IndexType.NONE,
                                12,
                                false,
                                false,
                                null
                        );
                        return 0;
                    }

                    @Override
                    public @NotNull TableToken getTableToken() {
                        return tableToken;
                    }

                    @Override
                    public boolean isStructural() {
                        return true;
                    }

                    @Override
                    public void serializeBody(MemoryA sink) {
                        throw new IndexOutOfBoundsException();
                    }
                };
                dodgyAlterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);

                try {
                    twa.apply(dodgyAlterOp, true);
                    Assert.fail("Expected exception is missing");
                } catch (IndexOutOfBoundsException ex) {
                    //expected
                }
            }

            drainWalQueue();
            execute("insert into " + tableToken.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testAlterTableSetTypeSqlSyntaxErrors() throws Exception {
        assertMemoryLeak(ff, () -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " set", "'param', 'ttl', 'format' or 'type' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " set typ", "'param', 'ttl', 'format' or 'type' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " set type", "'bypass' or 'wal' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " set type byoass", "'bypass' or 'wal' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " set type bypass", "'wal' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " set type wall", "'bypass' or 'wal' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " set type bypass wa", "'wal' expected");
        });
    }

    @Test
    public void testApplyJobFailsToApplyDataFirstTime() throws Exception {
        FilesFacade dodgyFacade = new TestFilesFacadeImpl() {
            int counter = 0;

            @Override
            public long openRW(LPSZ name, int mode) {
                if (Utf8s.endsWithAscii(name, "2022-02-25" + Files.SEPARATOR + "x.d.1") && counter++ < 2) {
                    return -1;
                }
                return super.openRW(name, mode);
            }
        };

        assertMemoryLeak(dodgyFacade, () -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            drainWalQueue();
            execute("insert into " + tableName.getTableName() + " values (1, 'ab', '2022-02-25', 'ef')");

            // Data is not there, job failed to apply the data.
            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            """);

            drainWalQueue();

            // Second time lucky, 2 line in.
            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-25T00:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testConvertActivePartitionOfSuspendedTableWithSavedLag() throws Exception {
        assertMemoryLeak(() -> {
            final String committed = "('2022-02-24', 1_000_000, 'c', 'c1'), ('2022-02-25', 2_000_000, 'c', 'c2')";
            final TableToken token = saveWalLag(committed);
            // a suspended table denies WAL writes, so the ALTER runs on the pooled writer, which holds the lag
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
            execute("ALTER TABLE x SUSPEND WAL");
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2022-02-25'");
            execute("ALTER TABLE x RESUME WAL");
            // the first pass must apply the rest: a later pass opens a fresh writer, which hides a failed one
            setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, -1);
            tickWalQueue(1);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertSavedLagRows(committed);
        });
    }

    @Test
    public void testConvertMissingPartitionDoesNotSuspendWalTable() throws Exception {
        // #8161: CONVERT of a day with no partition used to suspend the WAL table; DROP of the same day did not.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (value LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES (1, '2020-01-01T00:00:00.000000Z'), (2, '2020-01-02T00:00:00.000000Z')");
            drainWalQueue();

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2019-06-01'");
            execute("INSERT INTO x VALUES (3, '2020-01-03T00:00:00.000000Z')");
            drainWalQueue();

            TableToken token = engine.verifyTableName("x");
            Assert.assertFalse(
                    "CONVERT of a missing partition must not suspend the table",
                    engine.getTableSequencerAPI().isSuspended(token)
            );
            assertQuery("SELECT count() FROM x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            3
                            """);

            // Same for CONVERT TO NATIVE of a missing day.
            execute("ALTER TABLE x CONVERT PARTITION TO NATIVE LIST '2019-06-01'");
            execute("INSERT INTO x VALUES (4, '2020-01-04T00:00:00.000000Z')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT count() FROM x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);
        });
    }

    @Test
    public void testDataTxnFailToCommitInWalWriter() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            drainWalQueue();

            IntHashSet badWalIds = new IntHashSet();

            try (
                    WalWriter walWriter1 = engine.getWalWriter(tableToken);
                    WalWriter walWriter2 = engine.getWalWriter(tableToken);
                    WalWriter walWriter3 = engine.getWalWriter(tableToken)
            ) {
                Assert.assertEquals(1, walWriter1.getWalId());
                Assert.assertEquals(2, walWriter2.getWalId());
                Assert.assertEquals(3, walWriter3.getWalId());
            }

            AlterOperationBuilder alterOpBuilder = new AlterOperationBuilder().ofDropColumn(1, tableToken, 0);
            AlterOperation alterOp = alterOpBuilder.ofDropColumn("non_existing_column").build();
            alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);

            int badWriterId;
            try (
                    TableWriterAPI alterWriter = engine.getTableWriterAPI(tableToken, "test");
                    TableWriterAPI insertWriter = engine.getTableWriterAPI(tableToken, "test")
            ) {

                badWalIds.add(badWriterId = ((WalWriter) alterWriter).getWalId());

                // Serialize into WAL sequencer a drop column operation of non-existing column
                // So that it will fail during application to WAL sequencer
                AlterOperation dodgyAlter = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
                        svc.removeColumn("x");
                        return 0;
                    }

                    @Override
                    public @NotNull TableToken getTableToken() {
                        return tableToken;
                    }

                    @Override
                    public boolean isStructural() {
                        return true;
                    }

                    @Override
                    public void serializeBody(MemoryA sink) {
                        alterOp.serializeBody(sink);
                    }
                };
                dodgyAlter.withSecurityContext(AllowAllSecurityContext.INSTANCE);

                try {
                    alterWriter.apply(dodgyAlter, true);
                    Assert.fail();
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "Column not found: non_existing_column");
                }

                TableWriter.Row row = insertWriter.newRow(MicrosTimestampDriver.floor("2022-02-25"));
                row.putLong(0, 123L);
                row.append();
                insertWriter.commit();

            } finally {
                Misc.free(alterOp);
            }

            try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                Assert.assertTrue(badWalIds.excludes(walWriter1.getWalId()));

                // Assert wal writer 2 is not in the pool after failure to apply structure change
                // wal writer 3 will fail to go active because of dodgy Alter in the WAL sequencer

                try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                    Assert.assertTrue(badWalIds.excludes(walWriter2.getWalId()));

                    try (WalWriter walWriter3 = engine.getWalWriter(tableToken)) {
                        Assert.assertTrue(badWalIds.excludes(walWriter3.getWalId()));
                        Assert.assertNotEquals(badWriterId, walWriter3.getWalId());
                    }
                }
            }
        });
    }

    @Test
    public void testDataTxnFailToHardLinkSymbolCharFile() throws Exception {
        testFailToLinkSymbolFile("sym.c");
    }

    @Test
    public void testDataTxnFailToHardLinkSymbolKeyFile() throws Exception {
        testFailToLinkSymbolFile("sym.k");
    }

    @Test
    public void testDataTxnFailToHardLinkSymbolOffsetFile() throws Exception {
        testFailToLinkSymbolFile("sym.o");
    }

    @Test
    public void testDataTxnFailToHardLinkSymbolValueFile() throws Exception {
        testFailToLinkSymbolFile("sym.v");
    }

    @Test
    public void testDataTxnFailToRenameWalColumnOnCommit() throws Exception {
        FilesFacade dodgyFf = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (Utf8s.endsWithAscii(from, "wal2" + Files.SEPARATOR + "0" + Files.SEPARATOR + "x.d")) {
                    return -1;
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(dodgyFf, () -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            drainWalQueue();

            AlterOperation alterOp = null;
            try (
                    TableWriterAPI alterWriter = engine.getTableWriterAPI(tableToken, "test");
                    TableWriterAPI insertWriter = engine.getTableWriterAPI(tableToken, "test")
            ) {

                AlterOperationBuilder alterBuilder = new AlterOperationBuilder().ofRenameColumn(1, tableToken, 0);
                alterBuilder.ofRenameColumn("x", "x2");
                alterOp = alterBuilder.build();
                alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                alterWriter.apply(alterOp, true);

                TableWriter.Row row = insertWriter.newRow(MicrosTimestampDriver.floor("2022-02-25"));
                row.putLong(0, 123L);
                row.append();

                try {
                    insertWriter.commit();
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not rename WAL column file");
                }

            } finally {
                Misc.free(alterOp);
            }

            try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                Assert.assertEquals(1, walWriter1.getWalId());

                // Assert wal writer 2 is not in the pool after failure to apply structure change
                try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                    Assert.assertEquals(3, walWriter2.getWalId());
                }
            }

            execute("insert into " + tableToken.getTableName() + " values (3, 'ab', '2022-02-25', 'abcd')");
            drainWalQueue();

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x2\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            3\tab\t2022-02-25T00:00:00.000000Z\tabcd
                            """);
        });
    }

    @Test
    public void testDodgyAddColumDoesNotChangeMetadata() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            try (TableWriterAPI twa = engine.getTableWriterAPI(tableToken, "test")) {
                AtomicInteger counter = new AtomicInteger(2);
                AlterOperation dodgyAlterOp = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
                        if (counter.decrementAndGet() == 0) {
                            return 0;
                        }
                        svc.addColumn(
                                "new_column",
                                ColumnType.INT,
                                0,
                                false,
                                IndexType.NONE,
                                12,
                                false,
                                false,
                                null
                        );
                        return 0;
                    }

                    @Override
                    public @NotNull TableToken getTableToken() {
                        return tableToken;
                    }

                    @Override
                    public boolean isStructural() {
                        return true;
                    }
                };
                dodgyAlterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);

                try {
                    twa.apply(dodgyAlterOp, true);
                    Assert.fail();
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "invalid alter table command [code=0]");
                }
            }

            drainWalQueue();
            execute("insert into " + tableToken.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testDodgyAlterSerializesBrokenStructureChange() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createStandardWalTable(tableName);

            try (TableWriterAPI twa = engine.getTableWriterAPI(tableToken, "test")) {
                AlterOperation dodgyAlterOp = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
                        svc.addColumn(
                                "new_column",
                                ColumnType.INT,
                                0,
                                false,
                                IndexType.NONE,
                                12,
                                false,
                                false,
                                null
                        );
                        return 0;
                    }

                    @Override
                    public @NotNull TableToken getTableToken() {
                        return tableToken;
                    }

                    @Override
                    public boolean isStructural() {
                        return true;
                    }

                    @Override
                    public void serializeBody(MemoryA sink) {
                        // Do nothing, deserialization should fail
                    }
                };
                dodgyAlterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);

                try {
                    twa.apply(dodgyAlterOp, true);
                    Assert.fail("Dodgy alter application should fail");
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "cannot read alter statement serialized, data is too short to read 10 bytes header");
                }
            }

            drainWalQueue();
            execute("insert into " + tableName + " values (1, 'ab', '2022-02-24T23', 'ef')");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testDropDesignatedTimestampFails() throws Exception {
        failToApplyAlter("cannot remove designated timestamp column", token -> {
            AlterOperationBuilder alterBuilder = new AlterOperationBuilder().ofDropColumn(1, token, 0);
            alterBuilder.ofDropColumn("ts");
            AlterOperation alterOp = alterBuilder.build();
            alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            return alterOp;
        });
    }

    @Test
    public void testDropPartitionRangeNotOnDisk() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            execute("insert into " + tableName.getTableName() + " " +
                    "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-24T01', 1000000L * 60 * 60 * 6), rnd_symbol('DE', null, 'EF', 'FG') " +
                    "from long_sequence(10 * 4)");
            drainWalQueue();
            Path tempPath = Path.getThreadLocal(root).concat(tableName);
            long initialTs = MicrosTimestampDriver.floor("2022-02-24");
            FilesFacade ff = engine.getConfiguration().getFilesFacade();

            int dropPartitions = 5;
            for (int i = 0; i < dropPartitions; i++) {
                long ts = initialTs + i * Micros.DAY_MICROS;
                tempPath.concat(Micros.toString(ts).substring(0, 10)).$();
                Assert.assertTrue(ff.rmdir(tempPath));
                tempPath.of(root).concat(tableName);
            }

            execute("alter table " + tableName.getTableName() + " drop partition WHERE ts <= '"
                    + Micros.toString(initialTs + (dropPartitions - 3) * Micros.DAY_MICROS) + "'");

            drainWalQueue();

            try {
                try (RecordCursorFactory factory = select(tableName.getTableName())) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                        Assert.fail();
                    }
                }
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "Partition '2022-02-27' does not exist in table '" + tableName.getTableName() + "'");
            }

            execute("alter table " + tableName.getTableName() + " drop partition WHERE ts <= '"
                    + Micros.toString(initialTs + dropPartitions * Micros.DAY_MICROS) + "'");

            drainWalQueue();

            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            25\tBC\t2022-03-02T01:00:00.000000Z\tFG
                            26\tCD\t2022-03-02T07:00:00.000000Z\tEF
                            27\tBC\t2022-03-02T13:00:00.000000Z\tDE
                            28\tCD\t2022-03-02T19:00:00.000000Z\tFG
                            29\tCD\t2022-03-03T01:00:00.000000Z\tDE
                            30\tCD\t2022-03-03T07:00:00.000000Z\tDE
                            31\tAB\t2022-03-03T13:00:00.000000Z\tEF
                            32\tCD\t2022-03-03T19:00:00.000000Z\tEF
                            33\tCD\t2022-03-04T01:00:00.000000Z\tDE
                            34\tCD\t2022-03-04T07:00:00.000000Z\tEF
                            35\tCD\t2022-03-04T13:00:00.000000Z\tFG
                            36\tBC\t2022-03-04T19:00:00.000000Z\tDE
                            37\tCD\t2022-03-05T01:00:00.000000Z\tFG
                            38\tAB\t2022-03-05T07:00:00.000000Z\t
                            39\tBC\t2022-03-05T13:00:00.000000Z\tFG
                            40\tBC\t2022-03-05T19:00:00.000000Z\tFG
                            """);

            assertQuery("select min(ts), max(ts) from " + tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            min\tmax
                            2022-03-02T01:00:00.000000Z\t2022-03-05T19:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testErrorReadingWalEFileSuspendTable() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();

            TableToken tableToken = createStandardWalTable(tableName);

            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    final String eventIndexName = SEPARATOR + tableToken.getDirName() +
                            SEPARATOR + "wal1" +
                            SEPARATOR + "0" +
                            SEPARATOR + "_event.i";
                    if (Utf8s.endsWithAscii(name, eventIndexName)) {
                        return -1;
                    }

                    return super.openRO(name);
                }
            };

            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tableName)));
        });
    }

    @Test
    public void testFailToRollUncommittedToNewWalSegmentDesignatedTimestamp() throws Exception {
        String failToRollFile = "ts.d";
        failToCopyDataToFile(failToRollFile);
    }

    @Test
    public void testFailToRollUncommittedToNewWalSegmentFixedColumn() throws Exception {
        String failToRollFile = "sym.d";
        failToCopyDataToFile(failToRollFile);
    }

    @Test
    public void testFailToRollUncommittedToNewWalSegmentVarLenDataFile() throws Exception {
        String failToRollFile = "str.d";
        failToCopyDataToFile(failToRollFile);
    }

    @Test
    public void testFailToRollUncommittedToNewWalSegmentWhenFlushesFail() throws Exception {
        // The disk fails the copy and then every flush of the new segment's files: the roll still closes them all.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        failToCopyDataToFile("sym.d", true);
    }

    @Test
    public void testForceDropActivePartitionWithSavedLag() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = saveWalLag("('2022-02-24', 1_000_000, 'c', 'c1'), ('2022-02-25', 2_000_000, 'c', 'c2')");
            // FORCE DROP bypasses the WAL and runs on the pooled writer, which holds the saved lag
            execute("ALTER TABLE x FORCE DROP PARTITION LIST '2022-02-25'");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            // the committed day-2 row is dropped on purpose; the lag transaction and the out-of-order row
            // were not committed when the partition was dropped, so they must all be there
            assertSavedLagRows("('2022-02-24', 1_000_000, 'c', 'c1')");
        });
    }

    @Test
    public void testForceDropLagPartitionOfEmptyTableWithSavedLag() throws Exception {
        assertMemoryLeak(() -> {
            // the table has no committed rows: the lag sits in the 0-row partition it created
            final TableToken token = saveWalLag(null);
            execute("ALTER TABLE x FORCE DROP PARTITION LIST '2022-02-25'");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertSavedLagRows(null);
        });
    }

    @Test
    public void testForceDropPartitionFailsAndRolledBack() throws Exception {
        assertMemoryLeak(this::assertForceDropPartitionFailsAndRolledBack);
    }

    @Test
    public void testForceDropPartitionFailsAndRolledBackWithoutFsWideSyncfs() throws Exception {
        // The macOS and Windows save point on every platform: syncfs flushes one file, so the save point flushes the
        // files of every attached partition. The failed drop still reports its own error.
        assertMemoryLeak(new TestFilesFacadeImpl() {
            @Override
            public boolean isSyncfsFileSystemWide() {
                return false;
            }
        }, this::assertForceDropPartitionFailsAndRolledBack);
    }

    @Test
    public void testForceDropPartitionRangeNotOnDisk() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            execute("insert into " + tableName.getTableName() + " " +
                    "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-24T01', 1000000L * 60 * 60 * 6), rnd_symbol('DE', null, 'EF', 'FG') " +
                    "from long_sequence(10 * 4)");

            drainWalQueue();

            Path tempPath = Path.getThreadLocal(root).concat(tableName);
            long initialTs = MicrosTimestampDriver.floor("2022-02-24");
            FilesFacade ff = engine.getConfiguration().getFilesFacade();

            int dropPartitions = 5;
            for (int i = 0; i < dropPartitions; i++) {
                long ts = initialTs + i * Micros.DAY_MICROS;
                tempPath.concat(Micros.toString(ts).substring(0, 10)).$();
                Assert.assertTrue(ff.rmdir(tempPath));
                tempPath.of(root).concat(tableName);
            }

            // This should execute immediately
            execute("alter table " + tableName.getTableName() + " force drop partition list '2022-02-24', '2022-02-25', '2022-02-26', '2022-02-27', '2022-02-28'");

            assertQuery("select count(), min(ts), max(ts) from " + tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            20\t2022-03-01T01:00:00.000000Z\t2022-03-05T19:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testForceDropPartitionRangeNotOnDiskWithSplits() throws Exception {
        // Force-drop removes the partition dir synchronously "at the end of the alter" under nosync; under
        // adaptive the physical cleanup is deferred, so the immediate assertFalse(dir exists) needs nosync.
        // The test covers drop mechanics, not durability.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        // Merge-append folds the O3 split into pieces in the same directory instead of a new one,
        // so the split-directory name this test deletes to simulate a missing partition never exists.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            execute("insert into " + tableName.getTableName() + " " +
                    "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-24', 1000000L * 60), rnd_symbol('DE', null, 'EF', 'FG') " +
                    "from long_sequence(60 * 24 * 3 - 1)");

            drainWalQueue();

            execute("insert into " + tableName.getTableName() + " " +
                    "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-26T19', 1000000L * 60), rnd_symbol('DE', null, 'EF', 'FG') " +
                    "from long_sequence(60)");

            drainWalQueue();

            execute("insert into " + tableName.getTableName() + " " +
                    "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-26T16', 1000000L * 60), rnd_symbol('DE', null, 'EF', 'FG') " +
                    "from long_sequence(60)");

            drainWalQueue();

            Path tempPath = Path.getThreadLocal(root).concat(tableName).concat("2022-02-26T155900-000001.2");
            FilesFacade ff = engine.getConfiguration().getFilesFacade();
            Assert.assertTrue(ff.rmdir(tempPath));

            // This should execute immediately
            execute("alter table " + tableName.getTableName() + " force drop partition list '2022-02-26T155900-000001'");

            assertQuery("select count(), min(ts), max(ts) from " + tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            4200\t2022-02-24T00:00:00.000000Z\t2022-02-26T23:58:00.000000Z
                            """);

            // Drop last partition
            execute("alter table " + tableName.getTableName() + " force drop partition list '2022-02-26T185900-000001', '2022-02-26'");

            assertQuery("select count(), min(ts), max(ts) from " + tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            2881\t2022-02-24T00:00:00.000000Z\t2022-02-25T23:59:00.000000Z
                            """);

            // Insert more data
            execute("insert into " + tableName.getTableName() + " " +
                    "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-26T16', 1000000L * 60), rnd_symbol('DE', null, 'EF', 'FG') " +
                    "from long_sequence(60)");

            drainWalQueue();

            // Drop all partitions
            execute("alter table " + tableName.getTableName() + " force drop partition list '2022-02-25', '2022-02-24', '2022-02-26'");
            assertQuery("select count(), min(ts), max(ts) from " + tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            0\t\t
                            """);

            // Insert more data
            execute("insert into " + tableName.getTableName() + " " +
                    "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-26T16', 1000000L * 60), rnd_symbol('DE', null, 'EF', 'FG') " +
                    "from long_sequence(60 * 24)");

            drainWalQueue();

            assertQuery("select count(), min(ts), max(ts) from " + tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            1440\t2022-02-26T16:00:00.000000Z\t2022-02-27T15:59:00.000000Z
                            """);

            // Force drop first partition, but keep last
            if (Os.isWindows()) {
                engine.releaseInactive();
            }
            tempPath = Path.getThreadLocal(root).concat(tableName).concat("2022-02-26.6");
            Assert.assertTrue(ff.exists(tempPath.$()));
            execute("alter table " + tableName.getTableName() + " force drop partition list '2022-02-26'");

            assertQuery("select count(), min(ts), max(ts) from " + tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            960\t2022-02-27T00:00:00.000000Z\t2022-02-27T15:59:00.000000Z
                            """);

            // Check that partitions are removed from disk, there are no open readers, directory removal should happen at the end
            // of alter table operation
            tempPath = Path.getThreadLocal(root).concat(tableName).concat("2022-02-26.6");
            Assert.assertFalse(ff.exists(tempPath.$()));
        });
    }

    @Test
    public void testIndexOomOnInOrderApplySuspendsTableWithItsError() throws Exception {
        // The server default: the writer indexes in-order rows of the last partition itself, without an O3 merge
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        final SymbolReadHookFacade ff = new SymbolReadHookFacade();
        assertMemoryLeak(ff, () -> {
            final long backoffMicros = (configuration.getWriteBackOffTimeoutOnMemPressureMs() + 1) * 1000;
            long micros = 0;
            for (String indexType : new String[]{"BITMAP", "POSTING"}) {
                // With one index the writer thread indexes alone; with two it queues one for the indexer workers
                for (int indexCount = 1; indexCount <= 2; indexCount++) {
                    final String table = "idx_oom_" + indexType.toLowerCase() + '_' + indexCount;
                    setCurrentMicros(micros);
                    execute("CREATE TABLE " + table + " (a_sym SYMBOL INDEX TYPE " + indexType + ", b_sym SYMBOL"
                            + (indexCount == 2 ? " INDEX TYPE " + indexType : "")
                            + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + table + " VALUES ('a', 'x', '2024-01-01T00:00'), ('b', 'y', '2024-01-01T01:00')");
                    drainWalQueue();
                    execute("INSERT INTO " + table + " VALUES ('a', 'y', '2024-01-01T02:00'), ('c', 'x', '2024-01-01T03:00')");
                    ff.onRead = fileName -> {
                        throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory indexing symbols");
                    };
                    drainWalQueue();
                    ff.onRead = null;
                    assertQuery("SELECT suspended, errorTag, errorMessage, memoryPressure FROM wal_tables() WHERE name = '" + table + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("""
                                    suspended\terrorTag\terrorMessage\tmemoryPressure
                                    true\tOUT OF MEMORY\tout of memory indexing symbols\t2
                                    """);

                    micros += backoffMicros;
                    setCurrentMicros(micros);
                    execute("ALTER TABLE " + table + " RESUME WAL");
                    drainWalQueue();
                    assertQuery("SELECT suspended, memoryPressure FROM wal_tables() WHERE name = '" + table + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("suspended\tmemoryPressure\nfalse\t1\n");
                    assertQuery("SELECT ts FROM " + table + " WHERE a_sym = 'a'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Index forward scan on: a_sym")
                            .returns("""
                                    ts
                                    2024-01-01T00:00:00.000000Z
                                    2024-01-01T02:00:00.000000Z
                                    """);
                    if (indexCount == 2) {
                        assertQuery("SELECT ts FROM " + table + " WHERE b_sym = 'y'")
                                .noLeakCheck()
                                .timestamp("ts")
                                .withPlanContaining("Index forward scan on: b_sym")
                                .returns("""
                                        ts
                                        2024-01-01T01:00:00.000000Z
                                        2024-01-01T02:00:00.000000Z
                                        """);
                    }
                }
            }
        });
    }

    @Test
    public void testIndexReadFailureOnInOrderApplySuspendsTableWithItsMessage() throws Exception {
        // A failure other than a CairoException suspends the table with its message, no tag and no memory pressure
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_PARALLEL_INDEXING_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_PARALLEL_INDEX_THRESHOLD, 1);
        final SymbolReadHookFacade ff = new SymbolReadHookFacade();
        assertMemoryLeak(ff, () -> {
            final ColumnIndexerJob indexerJob = new ColumnIndexerJob(engine.getMessageBus());
            for (String indexType : new String[]{"BITMAP", "POSTING"}) {
                for (int indexCount = 1; indexCount <= 2; indexCount++) {
                    final String table = "idx_failure_" + indexType.toLowerCase() + '_' + indexCount;
                    execute("CREATE TABLE " + table + " (a_sym SYMBOL INDEX TYPE " + indexType + ", b_sym SYMBOL"
                            + (indexCount == 2 ? " INDEX TYPE " + indexType : "")
                            + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + table + " VALUES ('a', 'x', '2024-01-01T00:00'), ('b', 'y', '2024-01-01T01:00')");
                    drainWalQueue();
                    execute("INSERT INTO " + table + " VALUES ('a', 'y', '2024-01-01T02:00'), ('c', 'x', '2024-01-01T03:00')");
                    ff.onRead = fileName -> {
                        throw new RuntimeException("symbol read failed");
                    };
                    drainWalQueue();
                    ff.onRead = null;
                    // The writer waited for the indexer it queued before WAL apply closed it
                    Assert.assertEquals(0, runIndexerJob(indexerJob));
                    assertQuery("SELECT suspended, errorTag, errorMessage, memoryPressure FROM wal_tables() WHERE name = '" + table + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("""
                                    suspended\terrorTag\terrorMessage\tmemoryPressure
                                    true\t\tjava.lang.RuntimeException: symbol read failed\t0
                                    """);

                    execute("ALTER TABLE " + table + " RESUME WAL");
                    drainWalQueue();
                    assertQuery("SELECT suspended FROM wal_tables() WHERE name = '" + table + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("suspended\nfalse\n");
                    assertQuery("SELECT ts FROM " + table + " WHERE a_sym = 'a'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Index forward scan on: a_sym")
                            .returns("""
                                    ts
                                    2024-01-01T00:00:00.000000Z
                                    2024-01-01T02:00:00.000000Z
                                    """);
                }
            }
        });
    }

    @Test
    public void testIndexerWorkerFailureSuspendsTable() throws Exception {
        // An indexer worker that fails fails the commit, which must not publish an index that misses its rows
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_PARALLEL_INDEXING_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_PARALLEL_INDEX_THRESHOLD, 1);
        final SymbolReadHookFacade ff = new SymbolReadHookFacade();
        assertMemoryLeak(ff, () -> {
            final ColumnIndexerJob indexerJob = new ColumnIndexerJob(engine.getMessageBus());
            for (String indexType : new String[]{"BITMAP", "POSTING"}) {
                final String table = "idx_worker_failure_" + indexType.toLowerCase();
                execute("CREATE TABLE " + table + " (a_sym SYMBOL INDEX TYPE " + indexType + ", b_sym SYMBOL INDEX TYPE "
                        + indexType + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + table + " VALUES ('a', 'x', '2024-01-01T00:00'), ('b', 'y', '2024-01-01T01:00')");
                drainWalQueue();
                // Consumes the queue slots of the tasks that the writer took back
                Assert.assertEquals(0, runIndexerJob(indexerJob));

                execute("INSERT INTO " + table + " VALUES ('a', 'y', '2024-01-01T02:00'), ('c', 'x', '2024-01-01T03:00')");
                // The writer queues a_sym and indexes b_sym itself. While it reads b_sym, a worker runs the a_sym
                // task, and fails.
                final int[] workerTaskCount = {0};
                ff.onRead = fileName -> {
                    if (fileName.equals("a_sym.d")) {
                        throw new RuntimeException("a_sym read failed");
                    }
                    workerTaskCount[0] += runIndexerJob(indexerJob);
                };
                drainWalQueue();
                ff.onRead = null;
                Assert.assertEquals(1, workerTaskCount[0]);
                assertQuery("SELECT suspended, errorTag, errorMessage, memoryPressure FROM wal_tables() WHERE name = '" + table + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                suspended\terrorTag\terrorMessage\tmemoryPressure
                                true\t\tjava.lang.RuntimeException: a_sym read failed\t0
                                """);

                execute("ALTER TABLE " + table + " RESUME WAL");
                drainWalQueue();
                assertQuery("SELECT suspended FROM wal_tables() WHERE name = '" + table + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("suspended\nfalse\n");
                assertQuery("SELECT ts, a_sym FROM " + table + " WHERE a_sym IN ('a', 'c')")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Index forward scan on: a_sym")
                        .returns("""
                                ts\ta_sym
                                2024-01-01T00:00:00.000000Z\ta
                                2024-01-01T02:00:00.000000Z\ta
                                2024-01-01T03:00:00.000000Z\tc
                                """);
            }
        });
    }

    @Test
    public void testInvalidNonStructureAlter() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            try (TableWriterAPI twa = engine.getTableWriterAPI(tableToken, "test")) {
                AlterOperation dodgyAlterOp = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
                        return 0;
                    }

                    @Override
                    public @NotNull TableToken getTableToken() {
                        return tableToken;
                    }

                    @Override
                    public boolean isStructural() {
                        return false;
                    }
                };
                dodgyAlterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);

                try {
                    twa.apply(dodgyAlterOp, true);
                    Assert.fail();
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "failed to commit ALTER SQL to WAL, sql context is empty ");
                }
            }

            drainWalQueue();
            execute("insert into " + tableToken.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testInvalidNonStructureChangeMakeWalWriterDistressed() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                Assert.assertEquals(1, walWriter.getWalId());

                AlterOperation dodgyAlterOp = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
                        return 0;
                    }

                    @Override
                    public CharSequence getSqlText() {
                        throw new IndexOutOfBoundsException();
                    }

                    @Override
                    public int getTableId() {
                        return 1;
                    }

                    @Override
                    public @NotNull TableToken getTableToken() {
                        return tableToken;
                    }

                    @Override
                    public boolean isStructural() {
                        return false;
                    }
                };
                dodgyAlterOp.withContext(new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE));

                try {
                    walWriter.apply(dodgyAlterOp, true);
                    Assert.fail("Expected exception is missing");
                } catch (IndexOutOfBoundsException ex) {
                    //expected
                }
            }

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                // Wal Writer 1 is not pooled
                Assert.assertEquals(2, walWriter.getWalId());
            }

            execute("insert into " + tableToken.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testMainAddDuplicateColumnSequentiallyFailsWithSqlException() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            execute("alter table " + tableToken.getTableName() + " add column new_column int");

            try {
                execute("alter table " + tableToken.getTableName() + " add column new_column int");
            } catch (SqlException ex) {
                // Critical error
                TestUtils.assertContains(ex.getFlyweightMessage(), "column 'new_column' already exists");
            }
        });
    }

    @Test
    public void testMainAndWalTableAddColumnFailed() throws Exception {
        AtomicBoolean fail = new AtomicBoolean(true);

        FilesFacade ffOverride = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "new_column.d") && fail.get()) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ffOverride, () -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());
            String tableName = tableToken.getTableName();

            execute("alter table " + tableName + " add column new_column int");

            try {
                execute("insert into " + tableName +
                        " values (101, 'dfd', '2022-02-24T01', 'asd', 123)");
                Assert.fail();
            } catch (CairoException ex) {
                // Critical error
                Assert.assertTrue(ex.getErrno() >= 0);
                TestUtils.assertContains(ex.getFlyweightMessage(), "could not open read-write");
            }

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2\tnew_column
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF\tnull
                            """);

            fail.set(false);
            execute("insert into " + tableName +
                    " values (102, 'dfd', '2022-02-24T01', 'asd', 123)");
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2\tnew_column
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF\tnull
                            102\tdfd\t2022-02-24T01:00:00.000000Z\tasd\t123
                            """);
        });
    }

    @Test
    public void testMainTableAddColumnFailed() throws Exception {
        AtomicBoolean fail = new AtomicBoolean(true);

        FilesFacade ffOverride = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "new_column.d.1") && fail.get()) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ffOverride, () -> {
            String tableName = testName.getMethodName();
            createStandardWalTable(tableName);

            execute("alter table " + tableName + " add column new_column int");

            execute("insert into " + tableName + " values (101, 'dfd', '2022-02-24T01', 'asd', 123)");
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            """);

            fail.set(false);

            execute("insert into " + tableName + " values (102, 'dfd', '2022-02-24T01', 'asd', 123)");
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            """);
        });
    }

    @Test
    public void testMissingWalSegmentColumnFile() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            execute("insert into " + tableToken.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");

            engine.releaseInactive();
            Path path = Path.getThreadLocal(root).concat(tableToken).concat("wal1").concat("0").concat("x.d");
            Assert.assertTrue(configuration.getFilesFacade().removeQuiet(path.$()));

            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            execute("insert into " + tableToken.getTableName() + " values (1, 'ac', '2022-02-24T23', 'ef')");
            execute("ALTER TABLE " + tableToken.getTableName() + " RESUME WAL FROM TXN 3");

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tac\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testNonWalTableTransactionNotificationIsIgnored() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken ignored = new TableToken(tableName, tableName, null, 123, false, false, false);
            createStandardWalTable(tableName);

            drainWalQueue();
            engine.notifyWalTxnCommitted(ignored);

            execute("insert into " + tableName + " values (1, 'ab', '2022-02-24T23', 'ef')");
            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testRecompileUpdateWithOutOfDateStructure() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            drainWalQueue();

            try (WalWriter writer = engine.getWalWriter(tableName)) {
                UpdateOperation updateOperation = new UpdateOperation(tableName, 1, 22, 1, new ObjList<>("x"));
                updateOperation.withContext(sqlExecutionContext);
                writer.apply(updateOperation);
                Assert.fail();
            } catch (TableReferenceOutOfDateException ignore) {
            }

            execute("insert into " + tableName.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");
            drainWalQueue();

            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testRenameColumnDoesNotExist() throws Exception {
        failToApplyDoubleAlter(
                tableToken -> {
                    AlterOperationBuilder alterBuilder = new AlterOperationBuilder()
                            .ofRenameColumn(1, tableToken, 0);
                    alterBuilder.ofRenameColumn("x", "x2");
                    AlterOperation alterOp = alterBuilder.build();
                    alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                    return alterOp;
                }
        );
    }

    @Test
    public void testOomInAlterAfterTxnBlockSuspendsTable() throws Exception {
        AtomicBoolean failIndexOpen = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                // The table directory holds the symbol table's sym.k too, which the writer opens
                if (failIndexOpen.get() && Utf8s.endsWithAscii(name, Files.SEPARATOR + "sym.k")
                        && Utf8s.containsAscii(name, Files.SEPARATOR + "2024-01-01")) {
                    throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory creating index");
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            final long backoffMicros = (configuration.getWriteBackOffTimeoutOnMemPressureMs() + 1) * 1000;
            long micros = 0;
            // The ALTER that fails holds one transaction, whether the block before it applied in an earlier run or in
            // the same one, so the apply that meets the error suspends the table instead of retrying it
            for (boolean isSameRun : new boolean[]{false, true}) {
                final String table = isSameRun ? "alter_oom_same_run" : "alter_oom_later_run";
                setCurrentMicros(micros);
                execute("CREATE TABLE " + table + " (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + table + " VALUES ('a', '2024-01-01T00:00')");
                execute("INSERT INTO " + table + " VALUES ('b', '2024-01-01T01:00')");
                if (!isSameRun) {
                    drainWalQueue();
                }
                execute("ALTER TABLE " + table + " ALTER COLUMN sym ADD INDEX");
                failIndexOpen.set(true);
                try (ApplyWal2TableJob job = createWalApplyJob()) {
                    Assert.assertTrue(job.run());
                }
                failIndexOpen.set(false);
                assertQuery("SELECT suspended, errorTag, errorMessage, memoryPressure FROM wal_tables() WHERE name = '" + table + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                suspended\terrorTag\terrorMessage\tmemoryPressure
                                true\tOUT OF MEMORY\tout of memory creating index\t2
                                """);

                micros += backoffMicros;
                setCurrentMicros(micros);
                execute("ALTER TABLE " + table + " RESUME WAL");
                drainWalQueue();
                assertQuery("SELECT suspended, memoryPressure FROM wal_tables() WHERE name = '" + table + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("suspended\tmemoryPressure\nfalse\t1\n");
                assertQuery("SELECT ts FROM " + table + " WHERE sym = 'b'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Index forward scan on: sym")
                        .returns("ts\n2024-01-01T01:00:00.000000Z\n");
            }
        });
    }

    @Test
    public void testOomInColumnTaskSuspendsTableWithItsError() throws Exception {
        // The column task that appends in-order WAL rows to the last partition writes the column file through the
        // facade under mixed IO, so the facade fails the task rather than the writer thread
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, "true");
        final AtomicBoolean isColumnWriteFailing = new AtomicBoolean();
        final LongHashSet partitionColumnFds = new LongHashSet();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (partitionColumnFds) {
                    partitionColumnFds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long copyData(long srcFd, long destFd, long offsetSrc, long destOffset, long length) {
                checkColumnWrite(destFd);
                return super.copyData(srcFd, destFd, offsetSrc, destOffset, length);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1 && Utf8s.endsWithAscii(name, Files.SEPARATOR + "v.d") && Utf8s.containsAscii(name, Files.SEPARATOR + "2024-01-01")) {
                    synchronized (partitionColumnFds) {
                        partitionColumnFds.add(fd);
                    }
                }
                return fd;
            }

            @Override
            public long write(long fd, long address, long len, long offset) {
                checkColumnWrite(fd);
                return super.write(fd, address, len, offset);
            }

            private void checkColumnWrite(long fd) {
                if (isColumnWriteFailing.get()) {
                    synchronized (partitionColumnFds) {
                        if (partitionColumnFds.contains(fd)) {
                            throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory writing column");
                        }
                    }
                }
            }
        };
        assertMemoryLeak(ff, () -> {
            setCurrentMicros(0);
            execute("CREATE TABLE column_task_oom (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO column_task_oom VALUES (1, '2024-01-01T00:00')");
            drainWalQueue();
            // One transaction into one partition leaves nothing to reduce, so the error suspends the table
            execute("INSERT INTO column_task_oom VALUES (2, '2024-01-01T01:00'), (3, '2024-01-01T02:00')");
            isColumnWriteFailing.set(true);
            drainWalQueue();
            isColumnWriteFailing.set(false);
            // Before, the writer replaced the task's error with "commit failed, see logs for details"
            assertQuery("SELECT suspended, errorTag, errorMessage, memoryPressure FROM wal_tables() WHERE name = 'column_task_oom'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            suspended\terrorTag\terrorMessage\tmemoryPressure
                            true\tOUT OF MEMORY\tout of memory writing column\t2
                            """);

            setCurrentMicros((configuration.getWriteBackOffTimeoutOnMemPressureMs() + 1) * 1000);
            execute("ALTER TABLE column_task_oom RESUME WAL");
            drainWalQueue();
            assertQuery("SELECT suspended, memoryPressure FROM wal_tables() WHERE name = 'column_task_oom'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\tmemoryPressure\nfalse\t1\n");
            assertQuery("SELECT v, ts FROM column_task_oom")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOomOpeningWriterSuspendsTable() throws Exception {
        AtomicBoolean failWriterOpen = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failWriterOpen.get() && Utf8s.endsWithAscii(name, SEPARATOR + TableUtils.TXN_FILE_NAME)) {
                    throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory opening table writer");
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            setCurrentMicros(0);
            execute("CREATE TABLE oom_open (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO oom_open VALUES (1, '2024-01-01T00:00')");
            execute("INSERT INTO oom_open VALUES (2, '2024-01-01T01:00')");
            execute("INSERT INTO oom_open VALUES (3, '2024-01-01T02:00')");
            drainWalQueue();
            engine.releaseAllWriters();
            execute("INSERT INTO oom_open VALUES (4, '2024-01-01T03:00')");
            // The last apply ran a block of three transactions, but the apply that cannot open the writer has
            // nothing in flight to reduce
            failWriterOpen.set(true);
            drainWalQueue();
            failWriterOpen.set(false);
            assertQuery("SELECT suspended, errorTag, errorMessage, memoryPressure FROM wal_tables() WHERE name = 'oom_open'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            suspended\terrorTag\terrorMessage\tmemoryPressure
                            true\tOUT OF MEMORY\tout of memory opening table writer\t2
                            """);

            setCurrentMicros((configuration.getWriteBackOffTimeoutOnMemPressureMs() + 1) * 1000);
            execute("ALTER TABLE oom_open RESUME WAL");
            drainWalQueue();
            assertQuery("SELECT suspended, memoryPressure FROM wal_tables() WHERE name = 'oom_open'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\tmemoryPressure\nfalse\t1\n");
            assertQuery("SELECT v FROM oom_open")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n1\n2\n3\n4\n");
        });
    }

    @Test
    public void testOomReducesBlockWhenAnotherApplyStarts() throws Exception {
        AtomicBoolean failNextOpen = new AtomicBoolean();
        AtomicBoolean isOomThrown = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "v.d") && failNextOpen.compareAndSet(true, false)) {
                    isOomThrown.set(true);
                    throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory opening column");
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE oom_race (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY WEEK WAL");
            execute("INSERT INTO oom_race VALUES (0, '2024-01-01'), (1, '2024-01-22')");
            drainWalQueue();
            execute("INSERT INTO oom_race SELECT x, timestamp_sequence('2024-01-08', 1) FROM long_sequence(259)");
            execute("INSERT INTO oom_race SELECT x, timestamp_sequence('2024-01-08T00:01', 1) FROM long_sequence(259)");
            final TableWriterPressureControlImpl pressureControl = engine.getTableSequencerAPI()
                    .getTxnTracker(engine.verifyTableName("oom_race"))
                    .getMemPressureControl();
            // Once the failed apply returns the writer, another apply of the table can take it and start with
            // nothing in flight. The block of two transactions that failed still has to be reduced.
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_WRITER && event == PoolListener.EV_RETURN && isOomThrown.compareAndSet(true, false)) {
                    pressureControl.onApplyStart();
                }
            });
            try (
                    ApplyWal2TableJob apply = createWalApplyJob();
                    CheckWalTransactionsJob check = new CheckWalTransactionsJob(engine)
            ) {
                failNextOpen.set(true);
                apply.run();
                engine.setPoolListener(null);
                Assert.assertFalse(failNextOpen.get());
                Assert.assertFalse(isOomThrown.get());
                assertQuery("SELECT suspended, memoryPressure FROM wal_tables() WHERE name = 'oom_race'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("suspended\tmemoryPressure\nfalse\t1\n");
                check.run();
                apply.drain(0);
            } finally {
                engine.setPoolListener(null);
            }
            assertQuery("SELECT count(), sum(v) FROM oom_race")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\tsum\n520\t" + (1 + 2 * 259 * 260 / 2) + "\n");
        });
    }

    @Test
    public void testOomSuspendsTableAfterEveryBackoff() throws Exception {
        AtomicBoolean failOpen = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failOpen.get() && Utf8s.endsWithAscii(name, "v.d")) {
                    throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory opening column");
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            setCurrentMicros(0);
            execute("create table oom_backoff (v long, ts timestamp) timestamp(ts) partition by week wal");
            execute("insert into oom_backoff values (0, '2024-01-01'), (1, '2024-01-22')");
            drainWalQueue();
            // One transaction into one partition leaves nothing to reduce, so each failure backs off
            execute("insert into oom_backoff values (2, '2024-01-08')");
            failOpen.set(true);
            final long backoffMicros = (configuration.getWriteBackOffTimeoutOnMemPressureMs() + 1) * 1000;
            // more failures than the five backoffs after which the table used to retry in a loop, unsuspended
            for (int failure = 1; failure <= 7; failure++) {
                drainWalQueue();
                assertQuery("select suspended, errorTag, errorMessage, memoryPressure from wal_tables()")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                suspended\terrorTag\terrorMessage\tmemoryPressure
                                true\tOUT OF MEMORY\tout of memory opening column\t2
                                """);
                setCurrentMicros(failure * backoffMicros);
                execute("alter table oom_backoff resume wal");
            }
            failOpen.set(false);
            drainWalQueue();
            assertQuery("select suspended, memoryPressure from wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\tmemoryPressure\nfalse\t1\n");
            assertQuery("select v from oom_backoff order by ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n0\n2\n1\n");
        });
    }

    @Test
    public void testPendingRowsAfterOomRetry() throws Exception {
        AtomicBoolean failNextOpen = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "v.d") && failNextOpen.compareAndSet(true, false)) {
                    throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory opening column");
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("create table oom_retry (v long, ts timestamp) timestamp(ts) partition by week wal");
            execute("insert into oom_retry values (0, '2024-01-01'), (1, '2024-01-22')");
            drainWalQueue();
            execute("insert into oom_retry select x, timestamp_sequence('2024-01-08', 1) from long_sequence(259)");
            execute("insert into oom_retry select x, timestamp_sequence('2024-01-08T00:01', 1) from long_sequence(259)");

            try (
                    ApplyWal2TableJob apply = createWalApplyJob();
                    CheckWalTransactionsJob check = new CheckWalTransactionsJob(engine)
            ) {
                failNextOpen.set(true);
                apply.run();
                Assert.assertFalse(failNextOpen.get());
                assertQuery("select suspended, memoryPressure from wal_tables() where name = 'oom_retry'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("suspended\tmemoryPressure\nfalse\t1\n");
                check.run();
                apply.drain(0);
            }
            assertQuery("select table_row_count, wal_pending_row_count from tables() where table_name = 'oom_retry'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("table_row_count\twal_pending_row_count\n520\t0\n");
        });
    }

    @Test
    public void testPostingIndexOomReportedInWalTables() throws Exception {
        AtomicBoolean failIndexOpen = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failIndexOpen.get() && Utf8s.endsWithAscii(name, "sym.pk")) {
                    throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory opening posting index");
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            setCurrentMicros(0);
            execute("create table events (sym symbol index type posting, ts timestamp) timestamp(ts) partition by week wal");
            execute("insert into events values ('a', '2024-01-01'), ('c', '2024-01-15')");
            drainWalQueue();
            execute("insert into events values ('b', '2024-01-08')");
            failIndexOpen.set(true);
            drainWalQueue();
            failIndexOpen.set(false);

            assertQuery("select suspended, errorTag, errorMessage from wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\terrorTag\terrorMessage\ntrue\tOUT OF MEMORY\tout of memory opening posting index\n");
            setCurrentMicros((configuration.getWriteBackOffTimeoutOnMemPressureMs() + 1) * 1000);
            execute("alter table events resume wal");
            drainWalQueue();
            assertQuery("select sym from events order by ts").noLeakCheck().expectSize().returns("sym\na\nb\nc\n");
        });
    }

    @Test
    public void testRenameDesignatedTimestampFails() throws Exception {
        failToApplyAlter(
                "cannot rename designated timestamp column",
                tableToken -> {
                    AlterOperationBuilder alterBuilder = new AlterOperationBuilder()
                            .ofRenameColumn(1, tableToken, 0);
                    alterBuilder.ofRenameColumn("ts", "ts2");
                    AlterOperation alterOp = alterBuilder.build();
                    alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                    return alterOp;
                }
        );
    }

    @Test
    public void testRenameToExistingNameFails() throws Exception {
        failToApplyAlter(
                "cannot rename, column with the name already exists",
                tableToken -> {
                    AlterOperationBuilder alterBuilder = new AlterOperationBuilder()
                            .ofRenameColumn(1, tableToken, 0);
                    alterBuilder.ofRenameColumn("x", "sym");
                    AlterOperation alterOp = alterBuilder.build();
                    alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                    return alterOp;
                }
        );
    }

    @Test
    public void testRenameToInvalidColumnNameFails() throws Exception {
        failToApplyAlter(
                "invalid column name",
                tableToken -> {
                    AlterOperationBuilder alterBuilder = new AlterOperationBuilder()
                            .ofRenameColumn(1, tableToken, 0);
                    alterBuilder.ofRenameColumn("x", "/../tb");
                    AlterOperation alterOp = alterBuilder.build();
                    alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                    return alterOp;
                }
        );
    }

    @Test
    public void testResumeSkipDedupLag() throws Exception {
        // Merge-append takes no WAL lag; this test exercises recovery with pending lag.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            execute("create table d (x long, k symbol, s varchar, ts timestamp) timestamp(ts) partition by DAY WAL dedup upsert keys(ts, k)");
            execute("insert into d values (0, 'z', 'seed', '2020-01-10T00:00:00')");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("d");

            // txns 2 and 3 write two versions of one key, txn 4 is skipped
            execute("insert into d values (1, 'a', 'first version longer than inline', '2020-01-10T01:00:00')");
            execute("insert into d values (2, 'a', 'second version longer than inline', '2020-01-10T01:00:00')");
            execute("insert into d values (3, 'b', 'skipped', '2020-01-10T02:00:00')");

            // zero time quota and one-row blocks make WAL apply save txns 2 and 3 as lag
            final Overrides overrides = node1.getConfigurationOverrides();
            final TableWriterPressureControl pressureControl = engine.getTableSequencerAPI().getTxnTracker(tableToken).getMemPressureControl();
            final MicrosecondClock savedClock = testMicrosClock;
            overrides.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
            pressureControl.setMaxBlockRowCount(1);
            testMicrosClock = () -> currentMicros++;
            try (ApplyWal2TableJob job = createWalApplyJob()) {
                job.run();
                job.run();
            } finally {
                testMicrosClock = savedClock;
                overrides.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, -1);
                pressureControl.setMaxBlockRowCount(Integer.MAX_VALUE);
            }
            try (TableWriter writer = getWriter(tableToken)) {
                Assert.assertEquals(2, writer.getTxWriter().getLagTxnCount());
            }

            engine.getTableSequencerAPI().suspendTable(tableToken, NONE, "test");
            execute("alter table d resume wal from txn 5");
            drainWalQueue();

            // no key may appear twice after the skip
            assertQuery("select * from (select ts, k, count() c from d) where c > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("ts\tk\tc\n");
        });
    }

    @Test
    public void testResumeWalDuringParkedApplyLeavesTableRunning() throws Exception {
        // SUSPEND WAL and then RESUME WAL both land while an apply that passed the hard-suspension check
        // is parked. RESUME clears the hard flag before it clears the suspended state, so the parked
        // apply's progress finds the table running, as RESUME left it, and later commits apply.
        final ParkedDayTwoApply parked = new ParkedDayTwoApply();
        assertMemoryLeak(parked.facade(), () -> {
            parked.run(() -> {
                execute("ALTER TABLE t SUSPEND WAL WITH 'DISK FULL', 'manual halt'");
                execute("ALTER TABLE t RESUME WAL");
            });
            assertSuspensionReport("t\tfalse\t2\t2\t\t\n");
            execute("INSERT INTO t VALUES ('2026-04-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            assertSuspensionReport("t\tfalse\t3\t3\t\t\n");
            assertParkedApplyRows("1\n2\n3\n");
        });
    }

    @Test
    public void testResumeWalFromTxnAfterSuspendDuringApplySkips() throws Exception {
        // RESUME WAL FROM TXN n skips the transactions below n only on a suspended table. An apply
        // that was in flight when SUSPEND landed must leave the table suspended, so the statement
        // skips txn 3 here exactly as it does when no apply is in flight.
        final ParkedDayTwoApply parked = new ParkedDayTwoApply();
        assertMemoryLeak(parked.facade(), () -> {
            parked.run(() -> execute("ALTER TABLE t SUSPEND WAL WITH 'DISK FULL', 'manual halt'"));
            execute("INSERT INTO t VALUES ('2026-04-03T00:00:00.000000Z', 3)");
            execute("INSERT INTO t VALUES ('2026-04-04T00:00:00.000000Z', 4)");
            drainWalQueue();
            assertSuspensionReport("t\ttrue\t2\t4\tDISK FULL\tmanual halt\n");
            execute("ALTER TABLE t RESUME WAL FROM TXN 4");
            engine.releaseInactive();
            drainWalQueue();
            assertParkedApplyRows("1\n2\n4\n");
            assertSuspensionReport("t\tfalse\t4\t4\t\t\n");
        });
    }

    @Test
    public void testRollbackSupport() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            int counter = 0;

            @Override
            public long openRW(LPSZ name, int mode) {
                if (Utf8s.containsAscii(name, "b.d.") && counter++ == 0) {
                    return -1;
                }
                return super.openRW(name, mode);
            }
        };
        assertMemoryLeak(ff, () -> {

            execute("create table tab (b boolean, ts timestamp, sym symbol) timestamp(ts) partition by DAY WAL");
            TableToken tt = engine.verifyTableName("tab");

            execute("insert into tab select true, (1)::timestamp, null from long_sequence(1)");
            execute("insert into tab select true, (2)::timestamp, null from long_sequence(1)");
            execute("insert into tab select true, (3)::timestamp, null from long_sequence(1)");
            execute("insert into tab select true, (4)::timestamp, null from long_sequence(1)");
            update("update tab set b=false");
            execute("insert into tab select true, (5)::timestamp, null from long_sequence(1)");
            drainWalQueue();

            assertEventually(() -> Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tt)));

            execute("alter table tab resume wal");
            execute("insert into tab select true, (6)::timestamp, null from long_sequence(1)");
            drainWalQueue();

            assertQuery("tab")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            b\tts\tsym
                            false\t1970-01-01T00:00:00.000001Z\t
                            false\t1970-01-01T00:00:00.000002Z\t
                            false\t1970-01-01T00:00:00.000003Z\t
                            false\t1970-01-01T00:00:00.000004Z\t
                            true\t1970-01-01T00:00:00.000005Z\t
                            true\t1970-01-01T00:00:00.000006Z\t
                            """);
        });
    }

    @Test
    public void testSuspendNonWalTable() throws Exception {
        assertMemoryLeak(() -> {
            final String nonWalTable = "tab1";
            createStandardNonWalTable(nonWalTable);

            assertAlterTableTypeFail("alter table " + nonWalTable + " suspend wal", nonWalTable + " is not a WAL table");
        });
    }

    @Test
    public void testSuspendWal() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // deterministic: adaptive adds a non-deterministic epoch (wall-clock lastEpochTs) / epoch-gated purge; this test asserts mode-independent behavior
        assertMemoryLeak(() -> {
            final TableToken tableToken = createStandardWalTable(testName.getMethodName());

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs\n" +
                            tableToken.getTableName() + "\tfalse\t1\t0\t1\t\t\t0\t0\t0\t-1\t\n");

            execute("alter table " + tableToken.getTableName() + " suspend wal");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs\n" +
                            tableToken.getTableName() + "\ttrue\t1\t0\t1\t\t\t0\t0\t0\t-1\t\n");

            execute("update " + tableToken.getTableName() + " set x = 1111;");
            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");

            execute("alter table " + tableToken.getTableName() + " suspend wal with "
                    + (Os.isWindows() ? 112 : 28) + ", 'test error message'");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs\n" +
                            tableToken.getTableName() + "\ttrue\t1\t0\t2\tDISK FULL\ttest error message\t0\t0\t0\t-1\t\n");

            execute("alter table " + tableToken.getTableName() + " resume wal;");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs\n" +
                            tableToken.getTableName() + "\tfalse\t1\t0\t2\t\t\t0\t0\t0\t-1\t\n");

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1111\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");
        });
    }

    @Test
    public void testSuspendWalAlterAdvancesSequencerTxn() throws Exception {
        // A structure txn on a suspended table moves the tracker's seqTxn like a data
        // txn does (QwpTudCache.advanceStructureCheckGate relies on it), while the
        // apply job stays asleep until RESUME.
        assertMemoryLeak(() -> {
            final TableToken tableToken = createStandardWalTable(testName.getMethodName());
            drainWalQueue();

            execute("ALTER TABLE " + tableToken.getTableName() + " SUSPEND WAL");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));

            execute("ALTER TABLE " + tableToken.getTableName() + " ADD COLUMN y INT");
            execute("ALTER TABLE " + tableToken.getTableName() + " DROP COLUMN sym2");
            Assert.assertEquals(3, engine.getTableSequencerAPI().lastTxn(tableToken));
            Assert.assertEquals(3, engine.getTableSequencerAPI().getTxnTracker(tableToken).getSeqTxn());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            // The durability columns depend on the commit mode and the clock; this test is about the others.
            assertQuery("select name, suspended, writerTxn, bufferedTxnSize, sequencerTxn, errorTag, errorMessage, memoryPressure from wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\n" +
                            tableToken.getTableName() + "\ttrue\t1\t0\t3\t\t\t0\n");

            // Nothing applied while suspended: the ALTERs are logged, not applied.
            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");

            execute("ALTER TABLE " + tableToken.getTableName() + " RESUME WAL");
            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\ty\n1\tAB\t2022-02-24T00:00:00.000000Z\tnull\n");
        });
    }

    @Test
    public void testSuspendWalDuringApplyStaysSuspended() throws Exception {
        // SUSPEND WAL lands while an apply that already passed the hard-suspension check is parked in
        // its open of the day-2 partition. The parked apply finishes, and its progress must not take
        // the table out of the suspended state: only RESUME WAL lifts an operator's suspension, so
        // wal_tables() keeps the operator's tag and message until then.
        final ParkedDayTwoApply parked = new ParkedDayTwoApply();
        assertMemoryLeak(parked.facade(), () -> {
            parked.run(() -> {
                execute("ALTER TABLE t SUSPEND WAL WITH 'DISK FULL', 'manual halt'");
                assertSuspensionReport("t\ttrue\t1\t2\tDISK FULL\tmanual halt\n");
            });
            assertSuspensionReport("t\ttrue\t2\t2\tDISK FULL\tmanual halt\n");

            execute("INSERT INTO t VALUES ('2026-04-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            assertSuspensionReport("t\ttrue\t2\t3\tDISK FULL\tmanual halt\n");
            assertParkedApplyRows("1\n2\n");

            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            assertParkedApplyRows("1\n2\n3\n");
            assertSuspensionReport("t\tfalse\t3\t3\t\t\n");
        });
    }

    @Test
    public void testSuspendWalFailure() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken tableToken = createStandardWalTable(testName.getMethodName());

            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspen wal", SqlCompilerImpl.ALTER_TABLE_EXPECTED_TOKEN_DESCR);
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wall", "'wal' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal witj", "'with' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with", "error code/tag expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 24a", "invalid value [value=24a]");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with '24a'", "invalid value [value=24a]");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 24", "',' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 'DISK FULL'", "',' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 24 'test error'", "',' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 'DISK FULL' 'test error'", "',' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 24,", "error message expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 'DISK FULL',", "error message expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 24, 'test error' hoppa", "unexpected token [token=hoppa]");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 'DISK FULL', 'test error' hoppa", "unexpected token [token=hoppa]");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 24, test error", "unexpected token [token=error]");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " suspend wal with 'DISK FULL', test error", "unexpected token [token=error]");
        });
    }

    @Test
    public void testTableWriterDirectAddColumnStopsWal() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            drainWalQueue();
            try (TableWriter writer = getWriter(tableName)) {
                writer.addColumn("abcd", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
            }

            execute("alter table " + tableName.getTableName() + " add column dddd2 long");
            execute("insert into " + tableName.getTableName() + " values (1, 'ab', '2022-02-25', 'abcd', 123)");
            drainWalQueue();

            // No SQL applied
            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2\tabcd
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF\tnull
                            """);
        });
    }

    @Test
    public void testTableWriterDirectDropColumnStopsWal() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            drainWalQueue();
            try (TableWriter writer = getWriter(tableName)) {
                writer.removeColumn("x");
                writer.removeColumn("sym");
            }

            execute("insert into " + tableName.getTableName() + " values (1, 'ab', '2022-02-25', 'abcde')");
            execute("insert into " + tableName.getTableName() + " values (2, 'ab', '2022-02-25', 'abcdr')");
            // inserts do not check structure version
            // it fails only when structure is changing through the WAL
            execute("alter table " + tableName.getTableName() + " add column dddd2 long");
            execute("insert into " + tableName.getTableName() + " values (3, 'ab', '2022-02-25', 'abcdt', 123L)");

            drainWalQueue();
            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym2
                            2022-02-24T00:00:00.000000Z\tEF
                            2022-02-25T00:00:00.000000Z\tabcde
                            2022-02-25T00:00:00.000000Z\tabcdr
                            """);
        });
    }

    @Test
    public void testWaitWalTableEndsOnTableSuspendedDuringApply() throws Exception {
        // wait_wal_table() and tables() read the suspended state that the progress of an apply in
        // flight at SUSPEND WAL used to clear. A wait for a transaction the suspension holds back must
        // end on its first look with the suspension, and tables() must report the table suspended.
        final ParkedDayTwoApply parked = new ParkedDayTwoApply();
        assertMemoryLeak(parked.facade(), () -> {
            parked.run(() -> execute("ALTER TABLE t SUSPEND WAL WITH 'DISK FULL', 'manual halt'"));
            execute("INSERT INTO t VALUES ('2026-04-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            assertQuery("SELECT table_name, table_suspended FROM tables() WHERE table_name = 't'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            table_name\ttable_suspended
                            t\ttrue
                            """);

            // The breaker ends a wait that never sees the suspension after a bounded number of checks,
            // so such a wait fails the test with the bound's message rather than hanging it.
            final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, 2_000);
            try (
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1)
                            .with(securityContext, bindVariableService, null, -1, breaker)
            ) {
                TestUtils.printSql(engine, context, "SELECT wait_wal_table('t')", new StringSink());
                Assert.fail("the wait must end on the suspension");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "table is suspended [tableName=t]");
            }
            Assert.assertEquals("the wait must see the suspension on its first look", 1, breaker.getChecks());
        });
    }

    @Test
    public void testWalApplyMetrics() throws Exception {
        FilesFacade filesFacade = new TestFilesFacadeImpl() {
            private int attempt = 0;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "x.d.1") && attempt++ == 0) {
                    return -1;
                }
                return Files.openRW(name, opts);
            }
        };
        assertMemoryLeak(filesFacade, () -> {
            assertWalApplyMetrics(0, 0, 0);

            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            assertWalApplyMetrics(0, 1, 0);

            execute("update " + tableToken.getTableName() + " set x = 11;");
            execute("update " + tableToken.getTableName() + " set x = 111;");
            execute("update " + tableToken.getTableName() + " set x = 1111;");
            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertWalApplyMetrics(1, 4, 1);

            execute("alter table " + tableToken.getTableName() + " resume wal;");

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            drainWalQueue();
            assertWalApplyMetrics(0, 4, 4);
        });
    }

    @Test
    public void testWalMultipleColumnConversions() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
            execute("create table abc (x0 symbol, x string, y string, y1 symbol, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("insert into abc values('aa', 'a', 'b', 'bb', '2022-02-24T01')");
            drainWalQueue();

            execute("alter table abc add column new_col SYMBOL INDEX");
            execute("update abc set new_col = x");
            execute("alter table abc drop column x");
            execute("alter table abc rename column new_col to x");

            execute("alter table abc add column new_col SYMBOL INDEX");
            execute("update abc set new_col = y");
            execute("alter table abc drop column y");
            execute("alter table abc rename column new_col to y");

            drainWalQueue();

            assertQuery("abc")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x0\ty1\tts\tx\ty
                            aa\tbb\t2022-02-24T01:00:00.000000Z\ta\tb
                            """);
        });
    }

    @Test
    public void testWalTableAddColumnFailedNoDiskSpaceShouldSuspendTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "alter table " + tableName + " ADD COLUMN sym5 SYMBOL CAPACITY 1024";
        runCheckTableSuspended(tableName, query, new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "sym5.c")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testWalTableAttachFailedDoesNotSuspendTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "alter table " + tableName + " attach partition list '2022-02-25'";
        assertMemoryLeak(() -> runCheckTableNonSuspended(tableName, query));
    }

    @Test
    public void testWalTableCannotOpenSeqTxnFileToCheckTransactions() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, META_FILE_NAME)) {
                    fd = super.openRO(name);
                    return fd;
                }
                return super.openRO(name);
            }

            @Override
            public int readNonNegativeInt(long fd, long offset) {
                if (fd == this.fd) {
                    return -1;
                }
                return super.readNonNegativeInt(fd, offset);
            }
        };

        assertMemoryLeak(ff, () -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            drainWalQueue();

            engine.getTableSequencerAPI().releaseInactive();
            final CheckWalTransactionsJob checkWalTransactionsJob = new CheckWalTransactionsJob(engine);
            checkWalTransactionsJob.run();

            execute("insert into " + tableName.getTableName() + " values (1, 'ab', '2022-02-24T23', 'ef')");
            drainWalQueue();

            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tab\t2022-02-24T23:00:00.000000Z\tef
                            """);
        });
    }

    @Test
    public void testWalTableDropNonExistingIndexDoesNotSuspendTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "alter table " + tableName + " ALTER COLUMN sym DROP INDEX";
        assertMemoryLeak(() -> runCheckTableNonSuspended(tableName, query));
    }

    @Test
    public void testWalTableDropPartitionFailedDoesNotSuspendTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "alter table " + tableName + " drop partition list '2022-02-25'";
        assertMemoryLeak(() -> runCheckTableNonSuspended(tableName, query));
    }

    @Test
    public void testWalTableDropPartitionFailedDoesNotSuspendTable3() throws Exception {
        String tableName = testName.getMethodName();
        String query = "alter table " + tableName + " drop partition list '2022'";
        assertMemoryLeak(() -> {
            try {
                runCheckTableNonSuspended(tableName, query);
                Assert.fail();
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "'yyyy-MM-dd' expected, found [ts=2022]");
            }
        });
    }

    @Test
    public void testWalTableEmptyUpdateDoesNotSuspendTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "update " + tableName + " set x = 1 where x < 0";
        assertMemoryLeak(() -> runCheckTableNonSuspended(tableName, query));
    }

    @Test
    public void testWalTableIndexCachedFailedDoesNotSuspendTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "alter table " + tableName + " alter column sym NOCACHE";
        assertMemoryLeak(() -> runCheckTableNonSuspended(tableName, query));
    }

    @Test
    public void testWalTableMultiColumnAddNotSupported() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            execute("insert into " + tableToken.getTableName() +
                    " values (101, 'dfd', '2022-02-24T01', 'asd')");

            try {
                execute("alter table " + tableToken.getTableName() + " add column jjj int, column2 long");
                Assert.fail();
            } catch (CairoException ex) {
                TestUtils.assertContains(
                        ex.getFlyweightMessage(), "statement is either no-op," +
                                " or contains multiple transactions, such as 'alter table add column col1, col2'," +
                                " and currently not supported for WAL tables" +
                                " [table=testWalTableMultiColumnAddNotSupported, oldStructureVersion=0, newStructureVersion=2]"
                );
            }

            execute("insert into " + tableToken.getTableName() +
                    " values (101, 'dfd', '2022-02-24T01', 'asd')");
            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd
                            """);

        });
    }

    @Test
    public void testWalTableResumeAfterFailedLagConsumingCommit() throws Exception {
        testWalTableResumeAfterFailedLagConsumingCommit0(false);
    }

    @Test
    public void testWalTableResumeAfterFailedLagConsumingCommitNegativeLagChecksum() throws Exception {
        testWalTableResumeAfterFailedLagConsumingCommit0(true);
    }

    @Test
    public void testWalTableResumeContinuesAfterEject() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // deterministic: adaptive adds a non-deterministic epoch (wall-clock lastEpochTs) / epoch-gated purge; this test asserts mode-independent behavior
        FilesFacade filesFacade = new TestFilesFacadeImpl() {
            private int attempt = 0;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "x.d.") && attempt++ < 2) {
                    return -1;
                }
                return Files.openRW(name, opts);
            }
        };

        assertMemoryLeak(filesFacade, () -> {
            Overrides overrides = node1.getConfigurationOverrides();
            overrides.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);

            //1
            TableToken tableToken = createStandardWalTable(testName.getMethodName());
            //2 fail
            execute("update " + tableToken.getTableName() + " set x = 1111");
            //3
            execute("insert into " + tableToken.getTableName() + "(x, sym, sym2, ts) values (1, 'AB', 'EF', '2022-02-24T01')");
            //4
            execute("insert into " + tableToken.getTableName() + "(x, sym, sym2, ts) values (2, 'AB', 'EF', '2022-02-24T02')");

            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");

            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            engine.getTableSequencerAPI().releaseAll();

            drainWalQueue();

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");

            engine.getTableSequencerAPI().releaseAll();
            execute("alter table " + tableToken.getTableName() + " resume wal");

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            drainWalQueue();

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1111\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            1\tAB\t2022-02-24T01:00:00.000000Z\tEF
                            2\tAB\t2022-02-24T02:00:00.000000Z\tEF
                            """);
            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs\n" +
                            tableToken.getTableName() + "\tfalse\t4\t0\t4\t\t\t0\t0\t0\t-1\t\n");
        });
    }

    @Test
    public void testWalTableRollbackDropsSavedLag() throws Exception {
        assertMemoryLeak(() -> {
            // seqTxn 1 the committed row, seqTxn 2 the lag, seqTxn 3 the out-of-order row
            final TableToken token = saveWalLag("('2022-02-25', 1_000_000, 'c', 'c1')");
            try (TableWriter writer = getWriter(token)) {
                Assert.assertEquals("the pooled writer does not hold the lag", 2, writer.getAppliedSeqTxn());
                // a commit that consumes the lag rewrites its bytes in place; model a failed one: zero the lag
                // rows of column v, leave the writer in a transaction and roll it back
                final File[] partitionDirs = new File(engine.getConfiguration().getDbRoot().toString(), token.getDirName())
                        .listFiles((dir, name) -> name.startsWith("2022-02-25"));
                Assert.assertNotNull(partitionDirs);
                Arrays.sort(partitionDirs);
                try (RandomAccessFile file = new RandomAccessFile(new File(partitionDirs[partitionDirs.length - 1], "v.d"), "rw")) {
                    file.seek(Long.BYTES);
                    file.write(new byte[1_000 * Long.BYTES]);
                }
                // A WAL table refuses TableWriter rows, so an uncommitted column version change, as an UPDATE
                // leaves one, puts the writer in the transaction
                writer.upsertColumnVersion(parseFloorPartialTimestamp("2022-02-25"), writer.getColumnIndex("v"), 0);
                Assert.assertTrue("the writer is not in a transaction to roll back", writer.inTransaction());
                writer.rollback();
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertSavedLagRows("('2022-02-25', 1_000_000, 'c', 'c1')");
        });
    }

    @Test
    public void testWalTableSuspendResume() throws Exception {
        FilesFacade filesFacade = new TestFilesFacadeImpl() {
            private int attempt = 0;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "x.d.1") && attempt++ == 0) {
                    return -1;
                }
                return Files.openRW(name, opts);
            }
        };

        assertMemoryLeak(filesFacade, () -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());

            execute("update " + tableToken.getTableName() + " set x = 1111;");
            execute("update " + tableToken.getTableName() + " set sym = 'XXX';");
            execute("update " + tableToken.getTableName() + " set sym2 = 'YYY';");

            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");

            execute("alter table " + tableToken.getTableName() + " resume wal;");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));

            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1111\tXXX\t2022-02-24T00:00:00.000000Z\tYYY\n");
        });
    }

    @Test
    public void testWalTableSuspendResumeFromTxn() throws Exception {
        FilesFacade filesFacade = new TestFilesFacadeImpl() {
            private int attempt = 0;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "x.d.1") && attempt++ == 0) {
                    return -1;
                }
                return Files.openRW(name, opts);
            }
        };

        assertMemoryLeak(filesFacade, () -> {
            //1
            TableToken tableToken = createStandardWalTable(testName.getMethodName());
            //2 fail
            execute("update " + tableToken.getTableName() + " set x = 1111");
            //3
            execute("update " + tableToken.getTableName() + " set sym = 'XXX'");
            //4
            execute("update " + tableToken.getTableName() + " set sym2 = 'YYY'");

            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n");

            try {
                execute("alter table " + tableToken.getTableName() + " resume wal from transaction 999;"); // fails
                Assert.fail();
            } catch (CairoException ex) {
                TestUtils.assertContains(ex.getMessage(), "[-1] resume txn is higher than next available transaction [resumeFromTxn=999, nextTxn=5]");
            }

            execute("alter table " + tableToken.getTableName() + " resume wal from txn 3;");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            engine.releaseInactive(); // release writer from the pool
            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1\tXXX\t2022-02-24T00:00:00.000000Z\tYYY\n");
        });
    }

    @Test
    public void testWalTableSuspendResumeSql() throws Exception {
        assertMemoryLeak(ff, () -> {
            TableToken tableToken = createStandardWalTable(testName.getMethodName());
            String nonWalTable = "W";
            createStandardNonWalTable(nonWalTable);

            assertAlterTableTypeFail("alter table " + nonWalTable + " resume wal", nonWalTable + " is not a WAL table");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resum wal", SqlCompilerImpl.ALTER_TABLE_EXPECTED_TOKEN_DESCR);
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resume wall", "'wal' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resume wal frol", "'from' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resume wal from", "'transaction' or 'txn' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resume wal from tx", "'transaction' or 'txn' expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resume wal from txn", "transaction value expected");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resume wal from txn -10", "invalid value [value=-]");
            assertAlterTableTypeFail("alter table " + tableToken.getTableName() + " resume wal from txn 10AA", "invalid value [value=10AA]");

            engine.getTableSequencerAPI().suspendTable(tableToken, NONE, "wal apply error");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertAlterTableTypeFail(
                    "alter table " + tableToken.getTableName() + "ererer resume wal from txn 2",
                    "table does not exist [table=" + tableToken.getTableName() + "ererer]"
            );
        });
    }

    @Test
    public void testWalTableSuspendResumeStatusTable() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // deterministic: adaptive adds a non-deterministic epoch (wall-clock lastEpochTs) / epoch-gated purge; this test asserts mode-independent behavior
        testWalTableSuspendResumeStatusTable("1\tAB\t2022-02-24T00:00:00.000000Z\tEF\n", "table1", 999, NONE.text());
        if (Os.isWindows()) {
            testWalTableSuspendResumeStatusTable("1\tBC\t2022-02-24T00:00:00.000000Z\tFG\n", "table3", 39, DISK_FULL.text());
            testWalTableSuspendResumeStatusTable("1\tCD\t2022-02-24T00:00:00.000000Z\tFG\n", "table4", 112, DISK_FULL.text());
            testWalTableSuspendResumeStatusTable("1\tCD\t2022-02-24T00:00:00.000000Z\tFG\n", "table5", 4, TOO_MANY_OPEN_FILES.text());
            testWalTableSuspendResumeStatusTable("1\tAB\t2022-02-24T00:00:00.000000Z\tDE\n", "table6", 8, OUT_OF_MMAP_AREAS.text());
        } else {
            testWalTableSuspendResumeStatusTable("1\tBC\t2022-02-24T00:00:00.000000Z\tFG\n", "table3", 28, DISK_FULL.text());
            testWalTableSuspendResumeStatusTable("1\tCD\t2022-02-24T00:00:00.000000Z\tFG\n", "table4", 24, TOO_MANY_OPEN_FILES.text());
            testWalTableSuspendResumeStatusTable("1\tCD\t2022-02-24T00:00:00.000000Z\tFG\n", "table5", 12, OUT_OF_MMAP_AREAS.text());
        }
    }

    @Test
    public void testWalTableUdpRollbackDropsSavedLag() throws Exception {
        assertMemoryLeak(() -> {
            // outside ADAPTIVE the old UDP receiver appends to a WAL table's writer directly
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            final TableToken token = saveWalLag("('2022-02-25', 1_000_000, 'c', 'c1')");
            // a fresh writer drops the saved lag in memory only and appends at the committed rows, over the
            // lag's bytes; the receiver closes without a commit, so the pool's rollback reloads the lag from _txn
            engine.releaseAllWriters();
            try (
                    LineUdpParserImpl parser = new LineUdpParserImpl(engine, new DefaultLineUdpReceiverConfiguration());
                    LineUdpLexer lexer = new LineUdpLexer(4096)
            ) {
                lexer.withParser(parser);
                final byte[] lines = """
                        x v=7i 1645830000000000000
                        x v=8i 1645830060000000000
                        x v=9i 1645830120000000000
                        """.getBytes(Files.UTF_8);
                final long mem = Unsafe.malloc(lines.length, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < lines.length; i++) {
                        Unsafe.putByte(mem + i, lines[i]);
                    }
                    lexer.parse(mem, mem + lines.length);
                } finally {
                    Unsafe.free(mem, lines.length, MemoryTag.NATIVE_DEFAULT);
                }
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertSavedLagRows("('2022-02-25', 1_000_000, 'c', 'c1')");
        });
    }

    @Test
    public void testWalUpdateFailedCompilationSuspendsTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "update " + tableName + " set x = 1111";
        Overrides overrides = node1.getConfigurationOverrides();
        overrides.setProperty(PropertyKey.CAIRO_SPIN_LOCK_TIMEOUT, 1);
        spinLockTimeout = 1;
        runCheckTableSuspended(tableName, query, new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                // Fails _meta opens only once runCheckTableSuspended starts the WAL apply, so the
                // UPDATE fails when the apply job compiles it. The number of earlier opens depends on
                // the commit mode: table creation opens _meta more often under adaptive commit mode
                // (epoch baseline copy and checksum) than under nosync, and compiling the UPDATE
                // opens a reader to reject parquet partitions.
                if (isWalApplyStarted && Utf8s.containsAscii(name, "_meta")) {
                    if (!engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tableName))) {
                        return -1;
                    }
                }
                return super.openRO(name);
            }
        });
    }

    @Test
    public void testWalUpdateFailedSuspendsTable() throws Exception {
        String tableName = testName.getMethodName();
        String query = "update " + tableName + " set x = 1111";
        runCheckTableSuspended(tableName, query, new TestFilesFacadeImpl() {
            private int attempt = 0;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "x.d.1") && attempt++ == 0) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    private static void assertAlterTableTypeFail(String alterStmt, String expected) {
        try {
            execute(alterStmt);
            Assert.fail("expected SQLException is not thrown");
        } catch (SqlException ex) {
            TestUtils.assertContains(ex.getFlyweightMessage(), expected);
        }
    }

    // The table and the reference hold the same rows: the committed ones (null for none), the lag
    // transaction's 1,000 and the out-of-order row.
    private static void assertSavedLagRows(String committedValues) throws Exception {
        execute("CREATE TABLE x_expected (ts TIMESTAMP, v LONG, s SYMBOL, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        if (committedValues != null) {
            execute("INSERT INTO x_expected VALUES " + committedValues);
        }
        execute(String.format(SAVED_LAG_INSERT, "x_expected"));
        execute("INSERT INTO x_expected VALUES ('2022-02-25T00:30', -1, 'neg', 'neg')");
        assertSqlCursors("SELECT count(), sum(v) FROM x_expected", "SELECT count(), sum(v) FROM x");
        assertSqlCursors("x_expected", "x");
    }

    private void assertForceDropPartitionFailsAndRolledBack() throws Exception {
        TableToken tableToken = createStandardWalTable(testName.getMethodName());

        execute("insert into " + tableToken.getTableName() + " " +
                "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-02-24T01', 1000000L * 60 * 60 * 6), rnd_symbol('DE', null, 'EF', 'FG') " +
                "from long_sequence(10 * 4)");

        drainWalQueue();

        assertQuery("select count(), min(ts), max(ts) from " + tableToken.getTableName() +
                " where ts not in '2022-03-04' and ts not in '2022-03-02'")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("""
                        count\tmin\tmax
                        33\t2022-02-24T00:00:00.000000Z\t2022-03-05T19:00:00.000000Z
                        """);
        // Evict reader to simulate reader that is not able to read partition
        engine.releaseInactive();

        // Remove one but last partition from the disk
        Path tempPath = Path.getThreadLocal(root).concat(tableToken).concat("2022-03-04");
        FilesFacade ff = engine.getConfiguration().getFilesFacade();
        Assert.assertTrue(ff.rmdir(tempPath));

        try {
            // This should execute immediately, drop partition before the last one
            execute("alter table " + tableToken.getTableName() + " force drop partition list '2022-03-05'");
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "could not open, file does not exist:");
            TestUtils.assertContains(e.getFlyweightMessage(), "2022-03-04");
        }

        try {
            assertQuery("select count(), min(ts), max(ts) from " + tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            20\t2022-03-01T01:00:00.000000Z\t2022-03-05T19:00:00.000000Z
                            """);
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "Partition '2022-03-04' does not exist in table");
        }

        // Previous command to delete 2022-03-05 is not executed because writer rolled back correctly
        final CairoConfiguration config = engine.getConfiguration();
        if (config.getCommitMode() == CommitMode.ADAPTIVE && !config.getFilesFacade().isSyncfsFileSystemWide()) {
            // A save point that flushes the files of every attached partition, as on macOS and Windows, stops at the
            // missing one: the drop is committed, but the statement fails and names that partition.
            try {
                execute("alter table " + tableToken.getTableName() + " force drop partition list '2022-03-02'");
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not enumerate adaptive directory for fsync");
                TestUtils.assertContains(e.getFlyweightMessage(), "2022-03-04");
            }
        } else {
            execute("alter table " + tableToken.getTableName() + " force drop partition list '2022-03-02'");
        }
        tempPath = Path.getThreadLocal(root).concat(tableToken).concat("2022-03-05");
        Assert.assertTrue(ff.exists(tempPath.$()));

        // Force delete partition that is not on disk to unblock reading
        execute("alter table " + tableToken.getTableName() + " force drop partition list '2022-03-04'");

        assertQuery("select count(), min(ts), max(ts) from " + tableToken.getTableName())
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("""
                        count\tmin\tmax
                        33\t2022-02-24T00:00:00.000000Z\t2022-03-05T19:00:00.000000Z
                        """);

        // Check writer is healthy and can insert records to the last partition
        execute("insert into " + tableToken.getTableName() + " " +
                "select x, rnd_symbol('AB', 'BC', 'CD'), timestamp_sequence('2022-03-05', 1000000L * 60 * 60 * 6), rnd_symbol('DE', null, 'EF', 'FG') " +
                "from long_sequence(10 * 4)");
        drainWalQueue();
        assertQuery("select count(), min(ts), max(ts) from " + tableToken.getTableName() + " where ts not in '2022-03-04'")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("""
                        count\tmin\tmax
                        73\t2022-02-24T00:00:00.000000Z\t2022-03-14T18:00:00.000000Z
                        """);
    }

    private void assertWalApplyMetrics(int suspendedTables, int seqTxn, int writerTxn) {
        String tagSuspendedTables = "questdb_suspended_tables";
        String tagSeqTxn = "questdb_wal_apply_seq_txn";
        String tagWriterTxn = "questdb_wal_apply_writer_txn";
        Assert.assertEquals(tagSuspendedTables, suspendedTables, TestUtils.getMetricValue(engine, tagSuspendedTables));
        Assert.assertEquals(tagSeqTxn, seqTxn, TestUtils.getMetricValue(engine, tagSeqTxn));
        Assert.assertEquals(tagWriterTxn, writerTxn, TestUtils.getMetricValue(engine, tagWriterTxn));
    }

    private void createStandardNonWalTable(String tableName) throws SqlException {
        createStandardTable(tableName, false);
    }

    private TableToken createStandardTable(String tableName, boolean isWal) throws SqlException {
        execute("create table " + tableName + " as (" +
                "select x, " +
                " rnd_symbol('AB', 'BC', 'CD') sym, " +
                " timestamp_sequence('2022-02-24', 1000000L) ts, " +
                " rnd_symbol('DE', null, 'EF', 'FG') sym2 " +
                " from long_sequence(1)" +
                ") timestamp(ts) partition by DAY " + (isWal ? "" : "BYPASS ") + "WAL");
        return engine.verifyTableName(tableName);
    }

    private TableToken createStandardWalTable(String tableName) throws SqlException {
        return createStandardTable(tableName, true);
    }

    private void failToApplyAlter(String error, Function<TableToken, AlterOperation> alterOperationFunc) throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createStandardWalTable(tableName);
            drainWalQueue();

            AlterOperation alterOperation = null;
            try (TableWriterAPI alterWriter2 = engine.getTableWriterAPI(tableToken, "test")) {
                try {
                    alterOperation = alterOperationFunc.apply(tableToken);
                    alterWriter2.apply(alterOperation, true);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), error);
                }
            } finally {
                Misc.free(alterOperation);
            }
        });
    }

    private void failToApplyDoubleAlter(Function<TableToken, AlterOperation> alterOperationFunc) throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createStandardWalTable(tableName);
            drainWalQueue();

            AlterOperation alterOperation = null;
            try (TableWriterAPI alterWriter1 = engine.getTableWriterAPI(tableToken, "test");
                 TableWriterAPI alterWriter2 = engine.getTableWriterAPI(tableToken, "test")) {

                alterOperation = alterOperationFunc.apply(tableToken);
                alterWriter1.apply(alterOperation, true);
                try {
                    alterOperation = alterOperationFunc.apply(tableToken);
                    alterWriter2.apply(alterOperation, true);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot rename, column does not exist");
                }
            } finally {
                Misc.free(alterOperation);
            }
        });
    }

    private void failToCopyDataToFile(String failToRollFile) throws Exception {
        failToCopyDataToFile(failToRollFile, false);
    }

    private void failToCopyDataToFile(String failToRollFile, boolean failNewSegmentFlushes) throws Exception {
        final LongHashSet newSegmentFds = new LongHashSet();
        final AtomicBoolean copyFailed = new AtomicBoolean();
        FilesFacade dodgyFf = new TestFilesFacadeImpl() {

            @Override
            public long copyData(long srcFd, long destFd, long offsetSrc, long length) {
                if (destFd == fd) {
                    copyFailed.set(true);
                    return -1;
                }
                return super.copyData(srcFd, destFd, offsetSrc, length);
            }

            @Override
            public void fsyncAndClose(long fd) {
                if (failNewSegmentFlushes && copyFailed.get() && newSegmentFds.contains(fd)) {
                    // as the real facade does, the fd is closed before the failure is thrown
                    close(fd);
                    throw CairoException.critical(5).put("could not fsync [fd=").put(fd).put(']');
                }
                super.fsyncAndClose(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, Files.SEPARATOR + "1" + Files.SEPARATOR)) {
                    final long newSegmentFd = super.openRW(name, opts);
                    newSegmentFds.add(newSegmentFd);
                    if (Utf8s.endsWithAscii(name, "1" + Files.SEPARATOR + failToRollFile)) {
                        fd = newSegmentFd;
                    }
                    return newSegmentFd;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(dodgyFf, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "x long," +
                    "sym symbol," +
                    "str string," +
                    "ts timestamp," +
                    "sym2 symbol" +
                    ") timestamp(ts) partition by DAY WAL");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery compiledQuery = compiler.compile("insert into " + tableName +
                        " values (101, 'a1a1', 'str-1', '2022-02-24T01', 'a2a2')", sqlExecutionContext);
                try (
                        InsertOperation insertOperation = compiledQuery.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {
                    insertMethod.execute(sqlExecutionContext);
                    insertMethod.execute(sqlExecutionContext);
                    insertMethod.commit();

                    insertMethod.execute(sqlExecutionContext);
                    execute("alter table " + tableName + " add column new_column int");

                    try {
                        insertMethod.commit();
                    } catch (CairoException e) {
                        // todo: check all assertContains() usages
                        TestUtils.assertContains(
                                e.getFlyweightMessage(),
                                failNewSegmentFlushes ? "could not fsync" : "failed to copy column file to new segment"
                        );
                    }
                }
            }

            execute("insert into " + tableName + " values (103, 'dfd', 'str-2', '2022-02-24T02', 'asdd', 1234)");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tstr\tts\tsym2\tnew_column
                            101\ta1a1\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull
                            101\ta1a1\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull
                            103\tdfd\tstr-2\t2022-02-24T02:00:00.000000Z\tasdd\t1234
                            """);
        });
    }

    private void runCheckTableNonSuspended(String tableName, String query) throws Exception {
        createStandardWalTable(tableName);

        // Drop partition which does not exist
        execute(query);

        // Table should not be suspended
        execute("insert into " + tableName +
                " values (101, 'dfd', '2022-02-25T01', 'asd')");

        drainWalQueue();

        assertQuery(tableName)
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns("""
                        x\tsym\tts\tsym2
                        1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                        101\tdfd\t2022-02-25T01:00:00.000000Z\tasd
                        """);
    }

    private void runCheckTableSuspended(String tableName, String query, FilesFacade ff) throws Exception {
        assertMemoryLeak(ff, () -> {
            createStandardWalTable(tableName);

            // Drop partition which does not exist
            execute(query);

            // Table should be suspended
            execute("update " + tableName + " set x = 1111");

            // minimize time spent opening metadata that cannot be opened
            spinLockTimeout = 100;
            isWalApplyStarted = true;
            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tableName)));

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            """);

        });
    }

    // Runs the indexer job over every slot of the queue and returns how many indexing tasks it ran. Like an
    // indexer worker, it counts and goes on past a task that fails.
    private static int runIndexerJob(ColumnIndexerJob indexerJob) {
        int taskCount = 0;
        for (int i = 0, n = configuration.getColumnIndexerQueueCapacity(); i < n; i++) {
            try {
                if (indexerJob.run()) {
                    taskCount++;
                }
            } catch (Throwable th) {
                taskCount++;
            }
        }
        return taskCount;
    }

    // The lag transaction holds the table's lag limit of rows (maxUncommittedRows=50 times the lag
    // multiplier, 20) and the out-of-order row sorts below them, so one apply pass with a zero time quota
    // applies the lag transaction on its own, keeps its rows in WAL lag and saves the lag in _txn. The
    // out-of-order row goes through a second WAL, so no later transaction shares the lag transaction's WAL
    // segment; the WAL purge that runs after the lag is saved must not take that segment.
    private static TableToken saveWalLag(String committedValues) throws Exception {
        return saveWalLag(committedValues, false);
    }

    private static TableToken saveWalLag(String committedValues, boolean negativeLagChecksum) throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        // A merge-append table keeps no WAL lag, and the suite turns merge-append on.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        // Only a one-txn block keeps lag. With cairo.wal.apply.block.size on, the block row limit dwarfs the
        // 1,000-row txn, so the out-of-order txn would join it in one block and commit it in full.
        setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        execute("CREATE TABLE x (ts TIMESTAMP, v LONG, s SYMBOL, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL WITH maxUncommittedRows=50");
        final TableToken token = engine.verifyTableName("x");
        if (committedValues != null) {
            execute("INSERT INTO x VALUES " + committedValues);
            drainWalQueue();
        }
        if (negativeLagChecksum) {
            // A table with many commits: the empty-lag checksum of every txn from 73,046 to 145,130 is negative.
            engine.releaseInactive();
            try (TxWriter txWriter = new TxWriter(engine.getConfiguration().getFilesFacade(), engine.getConfiguration())) {
                txWriter.ofRW(Path.getThreadLocal(engine.getConfiguration().getDbRoot()).concat(token).concat(TableUtils.TXN_FILE_NAME).$());
                txWriter.setCommitMode(CommitMode.NOSYNC);
                final ObjList<SymbolCountProvider> symbolCounts = new ObjList<>();
                for (int i = 0, n = txWriter.getSymbolColumnCount(); i < n; i++) {
                    final int symbolCount = txWriter.getSymbolValueCount(i);
                    symbolCounts.add(() -> symbolCount);
                }
                while (TableUtils.calculateTxnLagChecksum(txWriter.getTxn(), 0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0) >= 0) {
                    txWriter.commit(symbolCounts);
                }
            }
        }
        execute(String.format(SAVED_LAG_INSERT, "x"));
        try (WalWriter ignore = engine.getWalWriter(token)) {
            execute("INSERT INTO x VALUES ('2022-02-25T00:30', -1, 'neg', 'neg')");
        }
        tickWalQueue(1);
        Assert.assertEquals("_txn does not hold the saved WAL lag", 1_000, savedLagRows(token));
        engine.releaseAllWalWriters();
        drainPurgeJob();
        return token;
    }

    private static int savedLagRows(TableToken token) {
        try (TxReader txReader = new TxReader(engine.getConfiguration().getFilesFacade()); Path path = new Path()) {
            path.of(engine.getConfiguration().getDbRoot()).concat(token).concat(TableUtils.TXN_FILE_NAME);
            txReader.ofRO(path.$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            txReader.unsafeLoadAll();
            return txReader.getLagRowCount();
        }
    }

    private void testFailToLinkSymbolFile(String fileName) throws Exception {
        FilesFacade dodgyFf = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                if (Utf8s.endsWithAscii(src, Files.SEPARATOR + fileName)) {
                    return -1;
                }
                return Files.hardLink(src, hardLink);
            }
        };

        assertMemoryLeak(dodgyFf, () -> {
            TableToken tableName = createStandardWalTable(testName.getMethodName());

            drainWalQueue();

            try (WalWriter ignore = engine.getWalWriter(tableName)) {
                execute("insert into " + tableName.getTableName() + " values (3, 'ab', '2022-02-25', 'abcd')");
                try (WalWriter insertedWriter = engine.getWalWriter(tableName)) {
                    try (Path path = new Path()) {
                        String columnName = "sym";
                        path.of(engine.getConfiguration().getDbRoot()).concat(tableName).put(Files.SEPARATOR).put(WAL_NAME_BASE).put(insertedWriter.getWalId());
                        int trimTo = path.size();

                        if (Os.type != Os.WINDOWS) {
                            // TODO: find out why files remain on Windows. They are not opened by anything
                            Assert.assertFalse(ff.exists(TableUtils.charFileName(path.trimTo(trimTo), columnName, COLUMN_NAME_TXN_NONE)));
                            Assert.assertFalse(ff.exists(TableUtils.offsetFileName(path.trimTo(trimTo), columnName, COLUMN_NAME_TXN_NONE)));
                            Assert.assertFalse(ff.exists(BitmapIndexUtils.keyFileName(path.trimTo(trimTo), columnName, COLUMN_NAME_TXN_NONE)));
                            Assert.assertFalse(ff.exists(BitmapIndexUtils.valueFileName(path.trimTo(trimTo), columnName, COLUMN_NAME_TXN_NONE)));
                        }
                    }

                }
            }

            execute("insert into " + tableName.getTableName() + " values (3, 'ab', '2022-02-25', 'abcd')");
            drainWalQueue();

            assertQuery(tableName.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            3\tab\t2022-02-25T00:00:00.000000Z\tabcd
                            3\tab\t2022-02-25T00:00:00.000000Z\tabcd
                            """);
        });
    }

    private static void testWalTableResumeAfterFailedLagConsumingCommit0(boolean negativeLagChecksum) throws Exception {
        final MsyncFailureAfterWalReadFacade ff = new MsyncFailureAfterWalReadFacade();
        assertMemoryLeak(ff, () -> {
            // commit00 msyncs the column files before it writes _txn in SYNC mode only
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
            // seqTxn 1 the committed row, seqTxn 2 the lag, seqTxn 3 the out-of-order row
            final TableToken token = saveWalLag("('2022-02-25', 1_000_000, 'c', 'c1')", negativeLagChecksum);

            // the consuming commit appends the merged rows in place over the lag, then its msync fails
            ff.arm(token);
            drainWalQueue();
            Assert.assertTrue("msync did not fail", ff.hasFailed);
            Assert.assertTrue("the failed commit did not suspend the table", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals("the failed commit wrote _txn", 1_000, savedLagRows(token));

            execute("ALTER TABLE x RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertSavedLagRows("('2022-02-25', 1_000_000, 'c', 'c1')");
        });
    }

    private void testWalTableSuspendResumeStatusTable(String startState, String tableName, int errorCode, String expectedTag) throws Exception {
        final FilesFacade filesFacade = new TestFilesFacadeImpl() {
            private int attempt = 0;

            @Override
            public int errno() {
                return errorCode;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "x.d.1") && attempt++ == 0) {
                    return -1;
                }
                return Files.openRW(name, opts);
            }
        };

        assertMemoryLeak(filesFacade, () -> {
            //1
            final TableToken tableToken = createStandardWalTable(tableName);
            //2 fail
            execute("update " + tableToken.getTableName() + " set x = 1111");
            //3
            execute("update " + tableToken.getTableName() + " set sym = 'XXX'");
            //4
            execute("update " + tableToken.getTableName() + " set sym2 = 'YYY'");

            drainWalQueue();

            final String errorMessage = "could not open read-write [file=" + root + SEPARATOR +
                    tableToken.getDirName() + SEPARATOR + "2022-02-24" + SEPARATOR + "x.d.1]";

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n" + startState);

            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs\n" +
                            tableToken.getTableName() + "\ttrue\t1\t0\t4\t" + expectedTag +
                            "\t" + errorMessage + "\t0\t0\t0\t-1\t\n");

            execute("alter table " + tableToken.getTableName() + " resume wal");
            execute("alter table " + tableToken.getTableName() + " resume wal from transaction 0"); // ignored
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));

            engine.releaseInactive(); // release writer from the pool
            drainWalQueue();
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("x\tsym\tts\tsym2\n1111\tXXX\t2022-02-24T00:00:00.000000Z\tYYY\n");
            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs\n" +
                            tableToken.getTableName() + "\tfalse\t4\t0\t4\t\t\t0\t0\t0\t-1\t\n");

            execute("drop table " + tableToken.getTableName());
        });
    }

    private void assertParkedApplyRows(String expectedX) throws Exception {
        assertQuery("SELECT x FROM t")
                .noLeakCheck()
                .expectSize()
                .returns("x\n" + expectedX);
    }

    private void assertSuspensionReport(String expectedRow) throws Exception {
        assertQuery("SELECT name, suspended, writerTxn, sequencerTxn, errorTag, errorMessage FROM wal_tables() WHERE name = 't'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("name\tsuspended\twriterTxn\tsequencerTxn\terrorTag\terrorMessage\n" + expectedRow);
    }

    // Counts the checks a statement makes while it waits, and ends the statement once it made
    // maxChecks of them.
    private static class CountingCircuitBreaker extends AtomicBooleanCircuitBreaker {
        private final int maxChecks;
        private int checks;

        CountingCircuitBreaker(CairoEngine engine, int maxChecks) {
            super(engine);
            this.maxChecks = maxChecks;
        }

        int getChecks() {
            return checks;
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
            if (++checks >= maxChecks) {
                throw CairoException.nonCritical().put("the wait never saw the suspension [checks=").put(checks).put(']');
            }
        }
    }

    // Fails the first msync after the apply job closes a WAL column file it read, which in SYNC mode
    // falls in commit00 after the data write and before the _txn write.
    private static class MsyncFailureAfterWalReadFacade extends TestFilesFacadeImpl {
        private final LongHashSet walColumnFds = new LongHashSet();
        private volatile boolean hasFailed;
        private volatile boolean isArmed;
        private volatile boolean isMsyncFailureArmed;
        private String walDirMarker;

        @Override
        public boolean close(long fd) {
            final boolean isWalColumn;
            synchronized (walColumnFds) {
                isWalColumn = walColumnFds.remove(fd) > -1;
            }
            if (isWalColumn && isArmed) {
                isArmed = false;
                isMsyncFailureArmed = true;
            }
            return super.close(fd);
        }

        @Override
        public void msync(long addr, long len, boolean async) {
            if (isMsyncFailureArmed) {
                isMsyncFailureArmed = false;
                hasFailed = true;
                throw CairoException.critical(5).put("could not msync");
            }
            super.msync(addr, len, async);
        }

        @Override
        public long openRO(LPSZ name) {
            return trackWalColumn(name, super.openRO(name));
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return trackWalColumn(name, super.openRONoCache(name));
        }

        void arm(TableToken token) {
            walDirMarker = token.getDirName() + SEPARATOR + WAL_NAME_BASE;
            isArmed = true;
        }

        private long trackWalColumn(LPSZ name, long fd) {
            if (fd > -1 && walDirMarker != null && Utf8s.containsAscii(name, walDirMarker) && Utf8s.endsWithAscii(name, ".d")) {
                synchronized (walColumnFds) {
                    walColumnFds.add(fd);
                }
            }
            return fd;
        }
    }

    // Parks the apply of table t's second transaction, on another thread, in its open of the day-2
    // partition's x.d, and runs an action while it is parked: an apply already past the
    // hard-suspension check of ApplyWal2TableJob.doRun when the action lands.
    private static class ParkedDayTwoApply {
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final CountDownLatch parked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private volatile String dirName;

        FilesFacade facade() {
            return new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    final String dir = dirName;
                    if (dir != null
                            && Utf8s.endsWithAscii(name, "x.d")
                            && Utf8s.containsAscii(name, dir)
                            && Utf8s.containsAscii(name, "2026-04-02")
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
        }

        // Creates t (ts, x) with its first transaction applied and its second, on day 2, committed,
        // then runs whileParked while another thread's apply of the second is parked.
        void run(TestUtils.LeakProneCode whileParked) throws Exception {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            dirName = engine.verifyTableName("t").getDirName();
            execute("INSERT INTO t VALUES ('2026-04-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("INSERT INTO t VALUES ('2026-04-02T00:00:00.000000Z', 2)");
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
                Assert.assertTrue("the apply never reached the day-2 open", parked.await(30, TimeUnit.SECONDS));
                whileParked.run();
            } finally {
                release.countDown();
                applier.join();
            }
            if (applyError.get() != null) {
                throw new AssertionError("the parked apply failed", applyError.get());
            }
        }
    }

    // Calls the hook a test sets, with the file name, such as a_sym.d, before every read of a symbol column of
    // the 2024-01-01 partition, which is how the indexers read the rows of an in-order commit
    private static class SymbolReadHookFacade extends TestFilesFacadeImpl {
        private final LongObjHashMap<String> partitionSymbolFiles = new LongObjHashMap<>();
        private volatile Consumer<String> onRead;

        @Override
        public boolean close(long fd) {
            synchronized (partitionSymbolFiles) {
                partitionSymbolFiles.remove(fd);
            }
            return super.close(fd);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            if (fd > -1 && Utf8s.endsWithAscii(name, "_sym.d") && Utf8s.containsAscii(name, Files.SEPARATOR + "2024-01-01")) {
                final String path = Utf8s.stringFromUtf8Bytes(name);
                synchronized (partitionSymbolFiles) {
                    partitionSymbolFiles.put(fd, path.substring(path.lastIndexOf(Files.SEPARATOR) + 1));
                }
            }
            return fd;
        }

        @Override
        public long read(long fd, long buf, long len, long offset) {
            final Consumer<String> onRead = this.onRead;
            if (onRead != null) {
                final String fileName;
                synchronized (partitionSymbolFiles) {
                    fileName = partitionSymbolFiles.get(fd);
                }
                if (fileName != null) {
                    onRead.accept(fileName);
                }
            }
            return super.read(fd, buf, len, offset);
        }
    }
}
