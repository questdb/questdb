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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolCountProvider;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.rnd.SharedRandom;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.mp.Job;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.PropertyKey.CAIRO_WAL_TXN_NOTIFICATION_QUEUE_CAPACITY;
import static io.questdb.cairo.TableUtils.COLUMN_VERSION_FILE_NAME;
import static io.questdb.cairo.TableUtils.META_FILE_NAME;
import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;
import static io.questdb.cairo.wal.WalUtils.SEQ_DIR;
import static io.questdb.cairo.wal.WalUtils.TXNLOG_FILE_NAME;

@SuppressWarnings({"SameParameterValue", "resource"})
public class WalTableSqlTest extends AbstractCairoTest {
    private static final boolean[] LARGE_VARCHAR_MERGE_APPEND = {false, false, true};
    private static final String[] LARGE_VARCHAR_MODES = {"BYPASS WAL", "WAL", "WAL"};
    private static final int LARGE_VARCHAR_16M = 1 << 24;

    /**
     * Drops a table after each kind of damage to its sequencer files. The first DROP may report the damage, but it
     * has to release the name: otherwise the table can neither be dropped nor created again.
     */
    public static void assertDropReleasesDamagedTable(String writeMode) throws Exception {
        final String[] damages = {
                "missing table directory",
                "missing txn_seq",
                "missing txn_seq/_meta",
                "missing txn_seq/_txnlog",
                "truncated txn_seq/_txnlog",
                "negative txn_seq/_txnlog version",
                "unknown txn_seq/_txnlog version",
                "zeroed txn_seq/_meta"
        };
        final String ddl = "CREATE TABLE damaged (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY " + writeMode;
        for (String damage : damages) {
            execute(ddl);
            final TableToken token = engine.verifyTableName("damaged");
            // The next use has to open the damaged files.
            engine.clear();
            engine.getTableSequencerAPI().releaseAll();
            damageSequencer(token, damage);
            try {
                execute("DROP TABLE damaged");
            } catch (CairoException e) {
                LOG.info().$("DROP reported the damage [damage=").$(damage).$(", error=").$safe(e.getFlyweightMessage()).I$();
            }
            Assert.assertNull(damage, engine.getTableTokenIfExists("damaged"));

            execute(ddl);
            Assert.assertNotEquals(damage, token, engine.verifyTableName("damaged"));
            execute("DROP TABLE damaged");
            drainWalQueue();
            drainPurgeJob();
        }
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        setProperty(CAIRO_WAL_TXN_NOTIFICATION_QUEUE_CAPACITY, 8);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void test2InsertsAtSameTime() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute(
                    "create table " + tableName + " (" +
                            "x long," +
                            "sym symbol," +
                            "ts timestamp," +
                            "sym2 symbol" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery compiledQuery = compiler.compile("insert into " + tableName +
                        " values (101, 'a1a1', '2022-02-24T01', 'a2a2')", sqlExecutionContext);
                try (
                        InsertOperation insertOperation = compiledQuery.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {
                    insertMethod.execute(sqlExecutionContext);

                    CompiledQuery compiledQuery2 = compiler.compile("insert into " + tableName +
                            " values (102, 'bbb', '2022-02-24T02', 'ccc')", sqlExecutionContext);
                    try (InsertOperation insertOperation2 = compiledQuery2.popInsertOperation();
                         InsertMethod insertMethod2 = insertOperation2.createMethod(sqlExecutionContext)) {
                        insertMethod2.execute(sqlExecutionContext);
                        insertMethod2.commit();
                    }
                    insertMethod.commit();
                }
            }

            execute("insert into " + tableName + " values (103, 'dfd', '2022-02-24T01', 'asdd')");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2
                            103\tdfd\t2022-02-24T01:00:00.000000Z\tasdd
                            102\tbbb\t2022-02-24T02:00:00.000000Z\tccc
                            """);
        });
    }

    @Test
    public void testAddColumnRefusesTypeWithoutStorage() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // ILP derives the type of a new column from the value: a null array has element type NULL.
            for (int type : new int[]{ColumnType.UNDEFINED, ColumnType.NULL, ColumnType.INTERVAL}) {
                try (WalWriter writer = engine.getWalWriter(engine.verifyTableName("t"))) {
                    writer.addColumn("c", type, AllowAllSecurityContext.INSTANCE);
                    Assert.fail("expected a refusal [type=" + type + ']');
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "invalid column type");
                }
            }
            execute("INSERT INTO t VALUES (1, '2020-01-01')");
            drainWalQueue();
            assertQuery("SELECT * FROM t").timestamp("ts").expectSize().returns("x\tts\n1\t2020-01-01T00:00:00.000000Z\n");
        });
    }

    @Test
    public void testAddColumnWalRollsWalSegment() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute(
                    "create table " + tableName + " (" +
                            "x long," +
                            "sym symbol," +
                            "str string," +
                            "ts timestamp," +
                            "sym2 symbol" +
                            ") timestamp(ts) partition by DAY WAL"
            );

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
                    insertMethod.commit();
                }
            }

            execute("insert into " + tableName + " values (103, 'dfd', 'str-2', '2022-02-24T02', 'asdd', 1234)");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tstr\tts\tsym2\tnew_column
                            101\ta1a1\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull
                            101\ta1a1\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull
                            101\ta1a1\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull
                            103\tdfd\tstr-2\t2022-02-24T02:00:00.000000Z\tasdd\t1234
                            """);
        });
    }

    @Test
    public void testAddFixedSizeColumnBeforeInsertCommit() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "x long," +
                    "sym symbol," +
                    "ts timestamp," +
                    "sym2 symbol" +
                    ") timestamp(ts) partition by DAY WAL");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery compiledQuery = compiler.compile("insert into " + tableName +
                        " values (101, 'a1a1', '2022-02-24T01', 'a2a2')", sqlExecutionContext);
                try (
                        InsertOperation insertOperation = compiledQuery.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {

                    insertMethod.execute(sqlExecutionContext);
                    execute("alter table " + tableName + " add column jjj int");
                    insertMethod.commit();
                }
            }

            execute("insert into " + tableName + " values (103, 'dfd', '2022-02-24T01', 'asdd', 1234)");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2\tjjj
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull
                            103\tdfd\t2022-02-24T01:00:00.000000Z\tasdd\t1234
                            """);
        });
    }

    @Test
    public void testAddMultipleWalColumnsBeforeCommit() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "x long," +
                    "sym symbol," +
                    "ts timestamp," +
                    "sym2 symbol" +
                    ") timestamp(ts) partition by DAY WAL");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery compiledQuery = compiler.compile("insert into " + tableName +
                        " values (101, 'a1a1', '2022-02-24T01', 'a2a2')", sqlExecutionContext);
                try (
                        InsertOperation insertOperation = compiledQuery.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {

                    insertMethod.execute(sqlExecutionContext);
                    execute("alter table " + tableName + " add column jjj int");
                    execute("alter table " + tableName + " add column col_str string");
                    execute("alter table " + tableName + " add column col_var varchar");
                    insertMethod.commit();
                }
            }

            execute("insert into " + tableName + " values (103, 'dfd', '2022-02-24T01', 'asdd', 1234, 'sss-value', 'var-val')");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2\tjjj\tcol_str\tcol_var
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull\t\t
                            103\tdfd\t2022-02-24T01:00:00.000000Z\tasdd\t1234\tsss-value\tvar-val
                            """);
        });
    }

    @Test
    public void testAddWalColumnAfterCommit() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "x long," +
                    "sym symbol," +
                    "ts timestamp," +
                    "sym2 symbol" +
                    ") timestamp(ts) partition by DAY WAL");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery compiledQuery = compiler.compile("insert into " + tableName +
                        " values (101, 'a1a1', '2022-02-24T01', 'a2a2')", sqlExecutionContext);
                try (
                        InsertOperation insertOperation = compiledQuery.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {
                    insertMethod.execute(sqlExecutionContext);
                    insertMethod.commit();
                    execute("alter table " + tableName + " add column jjj int");
                }
            }

            execute("insert into " + tableName + " values (103, 'dfd', '2022-02-24T01', 'asdd', 1234)");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2\tjjj
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2\tnull
                            103\tdfd\t2022-02-24T01:00:00.000000Z\tasdd\t1234
                            """);
        });
    }

    @Test
    public void testAddWalTxnsExceedingSequencerChunks() throws Exception {
        assertMemoryLeak(() -> {
            int txnChunk = 64;
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, txnChunk);
            String tableName = testName.getMethodName() + "Â";
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            int n = (int) (2.5 * txnChunk);
            for (int i = 0; i < n; i++) {
                execute("insert into " + tableName + " values (" + i + ", '2022-02-24T01')");
            }
            drainWalQueue();

            assertQuery("select count(*) from " + tableName)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + (n + 1) + "\n");
        });
    }

    @Test
    public void testAlterIgnoresUnusedIndexCapacity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // No index is created, so the capacity below the minimum has no effect.
            execute("ALTER TABLE t ADD COLUMN c SYMBOL CACHE CAPACITY 1");
            execute("ALTER TABLE t ADD COLUMN IF NOT EXISTS s SYMBOL INDEX CAPACITY 1");
            execute("ALTER TABLE t ALTER COLUMN v TYPE SYMBOL CACHE CAPACITY 1");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            assertQuery("SELECT \"column\", type, indexed FROM table_columns('t') ORDER BY \"column\"")
                    .returns("""
                            column\ttype\tindexed
                            c\tSYMBOL\tfalse
                            s\tSYMBOL\tfalse
                            ts\tTIMESTAMP\tfalse
                            v\tSYMBOL\tfalse
                            """);
        });
    }

    @Test
    public void testAlterRefusesIndexCapacityBelowMinimum() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String sql : new String[]{
                    "ALTER TABLE t ADD COLUMN c SYMBOL INDEX CAPACITY ",
                    "ALTER TABLE t ALTER COLUMN s ADD INDEX CAPACITY "
            }) {
                // Accepted, these would suspend the table when the WAL applies them.
                assertExceptionNoLeakCheck(sql + 0, sql.length(), sql.contains("ADD INDEX")
                        ? "positive integer literal expected as index capacity" : "min index block capacity is 2");
                assertExceptionNoLeakCheck(sql + 1, sql.length(), "min index block capacity is 2");
                execute(sql + 2);
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            assertQuery("SELECT \"column\", indexed, indexBlockCapacity FROM table_columns('t')")
                    .noRandomAccess()
                    .returns("""
                            column\tindexed\tindexBlockCapacity
                            s\ttrue\t2
                            ts\tfalse\t0
                            c\ttrue\t2
                            """);
        });
    }

    @Test
    public void testApplyFromLag() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            Rnd rnd = TestUtils.generateRandom(LOG);
            execute("create table " + tableName + " (" +
                    "x long," +
                    "ts timestamp" +
                    ") timestamp(ts) partition by HOUR WAL WITH maxUncommittedRows=" + rnd.nextInt(20));

            int count = rnd.nextInt(22);
            long rowCount = 0;
            for (int i = 0; i < 2; i++) {
                int rows = rnd.nextInt(200);
                execute("insert into " + tableName +
                        " select x, timestamp_sequence('2022-02-24T0" + i + "', 1000000*60) from long_sequence(" + rows + ")");
                rowCount += rows;

            }

            // Eject after every transaction
            Overrides overrides1 = node1.getConfigurationOverrides();
            overrides1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 1);

            try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
                for (int i = 0; i < count; i++) {
                    walApplyJob.run();
                    engine.releaseInactive();
                    int rows = rnd.nextInt(200);
                    execute("insert into " + tableName +
                            " select x, timestamp_sequence('2022-02-24T" + String.format("%02d", i + 2) + "', 1000000*60) from long_sequence(" + rows + ")");
                    rowCount += rows;
                }
            }
            Overrides overrides = node1.getConfigurationOverrides();
            overrides.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, Micros.MINUTE_MICROS);
            drainWalQueue();

            assertQuery("select count(*) from " + tableName)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + rowCount + "\n");
        });
    }

    @Test
    public void testCanApplyTransactionWhenWritingAnotherOne() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute(
                    "create table " + tableName + " (" +
                            "x long," +
                            "sym symbol," +
                            "ts timestamp," +
                            "sym2 symbol" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery compiledQuery = compiler.compile("insert into " + tableName +
                        " values (101, 'a1a1', '2022-02-24T01', 'a2a2')", sqlExecutionContext);
                try (
                        InsertOperation insertOperation = compiledQuery.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {
                    // 3 transactions
                    for (int i = 0; i < 3; i++) {
                        insertMethod.execute(sqlExecutionContext);
                        insertMethod.commit();
                    }
                }
            }

            // Add indicator that _event file has more transaction than _event.i.
            // Apply Job should handle inconsistencies between _event and _event.i files
            // as long as both have the committed transactions.
            try (Path path = new Path()) {
                path.concat(configuration.getDbRoot()).concat(engine.verifyTableName(tableName))
                        .concat(WalUtils.WAL_NAME_BASE).put("1").concat("0")
                        .concat(WalUtils.EVENT_FILE_NAME).$();
                FilesFacade ff = engine.getConfiguration().getFilesFacade();
                long fd = TableUtils.openRW(ff, path.$(), LOG, configuration.getWriterFileOpenOpts());
                long intAddr = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                Unsafe.putInt(intAddr, 10);
                ff.write(fd, intAddr, 4, 0);
                Unsafe.free(intAddr, 4, MemoryTag.NATIVE_DEFAULT);
                ff.close(fd);
            }
            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2
                            """);
        });
    }

    @Test
    public void testConvertToFromWalWithLagSet() throws Exception {
        testConvertToFromWalWithLagSet0(false);
    }

    @Test
    public void testConvertToFromWalWithLagSetNegativeLagChecksum() throws Exception {
        testConvertToFromWalWithLagSet0(true);
    }

    @Test
    public void testConvertToWalAfterAlter() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute(
                    "create table " + tableName + " as (" +
                            "select x, " +
                            " rnd_symbol('AB', 'BC', 'CD') sym, " +
                            " timestamp_sequence('2022-02-24', 1000000L) ts " +
                            " from long_sequence(1)" +
                            ") timestamp(ts) partition by DAY BYPASS WAL"
            );
            execute("alter table " + tableName + " add col1 int");
            execute("alter table " + tableName + " set type wal", sqlExecutionContext);
            engine.releaseInactive();
            engine.load();

            execute("alter table " + tableName + " add col2 int");
            execute("insert into " + tableName + "(ts, col1, col2) values('2022-02-24T01', 1, 2)");
            drainWalQueue();

            assertQuery("select ts, col1, col2 from " + tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tcol1\tcol2
                            2022-02-24T00:00:00.000000Z\tnull\tnull
                            2022-02-24T01:00:00.000000Z\t1\t2
                            """);

            execute("alter table " + tableName + " set type bypass wal");
            engine.releaseInactive();
            engine.load();

            execute("alter table " + tableName + " drop column col2");
            execute("alter table " + tableName + " add col3 int");
            execute("insert into " + tableName + "(ts, col1, col3) values('2022-02-24T01', 3, 4)");

            assertQuery("select ts, col1, col3 from " + tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tcol1\tcol3
                            2022-02-24T00:00:00.000000Z\tnull\tnull
                            2022-02-24T01:00:00.000000Z\t1\tnull
                            2022-02-24T01:00:00.000000Z\t3\t4
                            """);
        });
    }

    @Test
    public void testCreateDropCreate() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute(
                    "create table " + tableName + " as (" +
                            "select x, " +
                            " rnd_symbol('AB', 'BC', 'CD') sym, " +
                            " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                            " timestamp_sequence('2022-02-24', 1000000L) ts " +
                            " from long_sequence(1)" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            TableToken sysTableName1 = engine.verifyTableName(tableName);
            execute("drop table " + tableName);

            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            TableToken sysTableName2 = engine.verifyTableName(tableName);
            Assert.assertNotEquals(sysTableName2, sysTableName1);

            engine.releaseInactive();
            drainWalQueue();

            checkTableFilesExist(sysTableName1, "2022-02-24", "x.d", false);
            checkWalFilesRemoved(sysTableName1);

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCreateDropCreateWalNonWal() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String createSql = "create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY";

            execute(createSql + " WAL");
            execute("drop table " + tableName);

            SharedRandom.RANDOM.get().reset();
            execute(createSql);
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tsym2\tts
                            1\tAB\tEF\t2022-02-24T00:00:00.000000Z
                            """);

            execute("drop table " + tableName);
            SharedRandom.RANDOM.get().reset();
            execute(createSql + " WAL");
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tsym2\tts
                            1\tAB\tEF\t2022-02-24T00:00:00.000000Z
                            """);

            execute("drop table " + tableName);
            SharedRandom.RANDOM.get().reset();
            execute(createSql);
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tsym2\tts
                            1\tAB\tEF\t2022-02-24T00:00:00.000000Z
                            """);

            execute("drop table " + tableName);
            SharedRandom.RANDOM.get().reset();
            execute(createSql + " WAL");
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tsym2\tts
                            1\tAB\tEF\t2022-02-24T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCreateDropRestartRestart() throws Exception {
        testCreateDropRestartRestart0();
    }

    @Test
    public void testCreateDropRestartRestartNoRegistryCompaction() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_TABLE_REGISTRY_COMPACTION_THRESHOLD, 100);
        testCreateDropRestartRestart0();
    }

    @Test
    public void testCreateDropWalReuseCreate() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName() + "Â";
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    WalWriter walWriter1 = engine.getWalWriter(tableToken);
                    WalWriter walWriter2 = engine.getWalWriter(tableToken);
                    WalWriter walWriter3 = engine.getWalWriter(tableToken)
            ) {
                execute("insert into " + tableName + " values(1, 'A', 'B', '2022-02-24T01')");

                execute("drop table " + tableName);
                try {
                    assertExceptionNoLeakCheck("insert into " + tableName + " values(1, 'A', 'B', '2022-02-24T01')");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "able does not exist");
                }

                TableWriter.Row row = walWriter1.newRow(MicrosTimestampDriver.floor("2022-02-24T01"));
                row.putLong(1, 1);
                row.append();

                try {
                    walWriter1.commit();
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table is dropped ");
                }
                Assert.assertTrue(walWriter1.isDistressed());

                // Structural change
                try {
                    addColumn(walWriter2, "sym3", ColumnType.SYMBOL);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table is dropped ");
                }
                Assert.assertTrue(walWriter2.isDistressed());

                // Nonstructural change
                try {
                    AlterOperationBuilder dropPartition = new AlterOperationBuilder().ofDropPartition(0, tableToken, 1);
                    dropPartition.addPartitionToList(MicrosTimestampDriver.floor("2022-02-24"), 0);
                    AlterOperation dropAlter = dropPartition.build();
                    dropAlter.withContext(new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE));
                    dropAlter.withSqlStatement("alter table " + tableName + " drop partition list '2022-02-24'");
                    walWriter3.apply(dropAlter, true);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table is dropped ");
                }
                Assert.assertTrue(walWriter3.isDistressed());

                execute("create table " + tableName + " as (" +
                        "select x, " +
                        " timestamp_sequence('2022-02-24', 1000000L) ts " +
                        " from long_sequence(1)" +
                        ") timestamp(ts) partition by DAY WAL"
                );

                TableToken sysTableName2 = engine.verifyTableName(tableName);
                Assert.assertNotEquals(sysTableName2, tableToken);

                engine.releaseAllReaders();
                drainWalQueue();

                checkTableFilesExist(tableToken, "2022-02-24", "x.d", false);
            }
            checkWalFilesRemoved(tableToken);

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCreateWalAndInsertFromSql() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName() + "_लаблअца";
            execute(
                    "create table " + tableName + " as (" +
                            "select x, " +
                            " rnd_symbol('AB', 'BC', 'CD') sym, " +
                            " timestamp_sequence('2022-02-24', 1000000L) ts, " +
                            " rnd_symbol('DE', null, 'EF', 'FG') sym2 " +
                            " from long_sequence(5)" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            execute(
                    "insert into " + tableName +
                            " values (101, 'dfd', '2022-02-24T01', 'asd')"
            );

            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd
                            """);
        });
    }

    @Test
    public void testCreateWalDropColumnInsert() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            execute("alter table " + tableName + " drop column sym");
            execute("insert into " + tableName + "(x, ts) values (2, '2022-02-24T23:00:01')");
            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym2\tts
                            1\tEF\t2022-02-24T00:00:00.000000Z
                            2\t\t2022-02-24T23:00:01.000000Z
                            """);
        });
    }

    @Test
    public void testCreateWalTableAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2 " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE
                            """);
        });
    }

    @Test
    public void testCreateWalTableAsSelectAndInsertAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2 " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName +
                    " select x + 100, rnd_symbol('AB2', 'BC2', 'CD2') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts, " +
                    " rnd_symbol('DE2', null, 'EF2', 'FG2') sym2 " +
                    " from long_sequence(3)");

            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            101\tBC2\t2022-02-24T00:00:00.000000Z\tDE2
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG
                            102\tBC2\t2022-02-24T00:00:01.000000Z\tFG2
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG
                            103\tBC2\t2022-02-24T00:00:02.000000Z\tDE2
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE
                            """);
        });
    }

    @Test
    public void testDropFailedWhileSymbolFileLocked() throws Exception {
        testDropRetriedWhenFileLocked("sym.c", true);
    }

    @Test
    public void testDropPartitionRenameTable() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String newTableName = testName.getMethodName() + "_new";
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 24 * 60 * 60 * 1000000L) ts " +
                    " from long_sequence(2)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            execute("alter table " + tableName + " drop partition list '2022-02-24'");
            TableToken table2directoryName = engine.verifyTableName(tableName);
            execute("rename table " + tableName + " to " + newTableName);

            TableToken newTableDirectoryName = engine.verifyTableName(newTableName);
            Assert.assertEquals(table2directoryName.getDirName(), newTableDirectoryName.getDirName());

            drainWalQueue();

            assertQuery(newTableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym2\tts
                            2\tEF\t2022-02-25T00:00:00.000000Z
                            """);
            Assert.assertEquals(3, engine.getTableSequencerAPI().getTxnTracker(newTableDirectoryName).getWriterTxn());
            Assert.assertEquals(3, engine.getTableSequencerAPI().getTxnTracker(newTableDirectoryName).getSeqTxn());
        });
    }

    @Test
    public void testDropPartitionWithNullBinaryParameter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES (1, '2020-01-01'), (2, '2020-01-02')");
            bindVariableService.clear();
            bindVariableService.setBin(0, null);
            bindVariableService.setBin("b", null);
            bindVariableService.setInt(1, 7);
            execute("ALTER TABLE t DROP PARTITION WHERE ts < '2020-01-02' AND $1 IS NULL AND :b IS NULL AND $2 = 7");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            assertQuery("t").timestamp("ts").expectSize().returns("""
                    x\tts
                    2\t2020-01-02T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testDropRemovesFromCatalogFunctions() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String tableNameNonWal = testName.getMethodName() + "_non_wal";

            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            execute("create table " + tableNameNonWal + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY BYPASS WAL"
            );

            assertQuery("all_tables() order by table_name")
                    .noLeakCheck()
                    .returns("table_name\n" +
                            tableName + "\n" +
                            tableNameNonWal + "\n");
            assertQuery("select table_name from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\n" +
                            tableName + "\n" +
                            tableNameNonWal + "\n");
            assertQuery("select relname from pg_class() order by relname")
                    .noLeakCheck()
                    .returns("relname\npg_class\n" +
                            tableName + "\n" +
                            tableNameNonWal + "\n");

            execute("drop table " + tableName);

            assertQuery("all_tables() order by table_name")
                    .noLeakCheck()
                    .returns("table_name\n" +
                            tableNameNonWal + "\n");
            assertQuery("select table_name from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\n" +
                            tableNameNonWal + "\n");
            assertQuery("select relname from pg_class() order by relname")
                    .noLeakCheck()
                    .returns("relname\npg_class\n" +
                            tableNameNonWal + "\n");

            drainWalQueue();

            assertQuery("all_tables() order by table_name")
                    .noLeakCheck()
                    .returns("table_name\n" +
                            tableNameNonWal + "\n");
            assertQuery("select table_name from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\n" +
                            tableNameNonWal + "\n");
            assertQuery("select relname from pg_class() order by relname")
                    .noLeakCheck()
                    .returns("relname\npg_class\n" +
                            tableNameNonWal + "\n");

            refreshTablesInBaseEngine();

            assertQuery("all_tables() order by table_name")
                    .noLeakCheck()
                    .returns("table_name\n" +
                            tableNameNonWal + "\n");
            assertQuery("select table_name from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\n" +
                            tableNameNonWal + "\n");
            assertQuery("select relname from pg_class() order by relname")
                    .noLeakCheck()
                    .returns("relname\npg_class\n" +
                            tableNameNonWal + "\n");

            execute("drop table " + tableNameNonWal);

            assertQuery("all_tables() order by table_name")
                    .noLeakCheck()
                    .returns("table_name\n");
            assertQuery("select table_name from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\n");
            assertQuery("select relname from pg_class() order by relname")
                    .noLeakCheck()
                    .returns("relname\npg_class\n");
        });
    }

    @Test
    public void testDropRetriedWhenColumnVersionFileLocked() throws Exception {
        testDropRetriedWhenFileLocked(TableUtils.COLUMN_VERSION_FILE_NAME, false);
    }

    @Test
    public void testDropRetriedWhenReaderOpen() throws Exception {
        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            drainWalQueue();
            TableToken sysTableName1 = engine.verifyTableName(tableName);

            try (TableReader ignore = sqlExecutionContext.getReader(sysTableName1)) {
                execute("drop table " + tableName);
                drainWalQueue();
                checkTableFilesExist(sysTableName1, "2022-02-24", "x.d", true);
            }
            drainWalQueue();

            checkTableFilesExist(sysTableName1, "2022-02-24", "x.d", false);
            checkWalFilesRemoved(sysTableName1);
        });
    }

    @Test
    public void testDropRetriedWhenTxnFileLocked() throws Exception {
        testDropRetriedWhenFileLocked(TableUtils.TXN_FILE_NAME, false);
    }

    @Test
    public void testDropRetriedWhenWriterEntryBusy() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (x long, sym symbol, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("insert into " + tableName + " values (1, 'a', '2022-02-24T00:00:00.000000Z')");
            drainWalQueue();
            TableToken tableToken = engine.verifyTableName(tableName);
            execute("drop table " + tableName);

            // Another thread owns the writer pool entry with no writer in it, as an apply job does while it
            // opens the writer. The purge must back off quietly: a busy WAL table writer is business as usual.
            final CountDownLatch locked = new CountDownLatch(1);
            final CountDownLatch purged = new CountDownLatch(1);
            final AtomicReference<Throwable> holderError = new AtomicReference<>();
            final Thread holder = new Thread(() -> {
                try {
                    Assert.assertNull(engine.lockTableWriter(tableToken, "test"));
                    locked.countDown();
                    purged.await();
                    engine.unlockTableWriter(tableToken);
                } catch (Throwable th) {
                    holderError.set(th);
                } finally {
                    locked.countDown();
                    Path.clearThreadLocals();
                }
            });
            holder.start();
            try {
                locked.await();
                Assert.assertNull(holderError.get());
                final LogCapture capture = new LogCapture();
                capture.start();
                try {
                    drainWalQueue();
                } finally {
                    capture.stop();
                }
                capture.assertLogged("I i.q.c.p.WriterPool could not lock, busy [table=");
                capture.assertNotLogged("E i.q.c.p.WriterPool could not lock, busy");
                checkTableFilesExist(tableToken, "2022-02-24", "x.d", true);
            } finally {
                purged.countDown();
                holder.join();
            }
            Assert.assertNull(holderError.get());

            drainWalQueue();
            checkTableFilesExist(tableToken, "2022-02-24", "x.d", false);
            checkWalFilesRemoved(tableToken);
            assertQuery(tableName).fails(0, "does not exist");
        });
    }

    @Test
    public void testDropSymbolColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE 'weather' (
                              city SYMBOL capacity 256,
                              temperature DOUBLE,
                              humidity DOUBLE,
                              timestamp TIMESTAMP,
                              country SYMBOL capacity 256 CACHE
                            ) timestamp (timestamp) PARTITION BY DAY WAL"""
            );

            execute("insert into weather values('city', 1, 1, '1982-01-01', 'abc')");

            drainWalQueue();
            assertQuery("select * from weather")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns("""
                            city\ttemperature\thumidity\ttimestamp\tcountry
                            city\t1.0\t1.0\t1982-01-01T00:00:00.000000Z\tabc
                            """);

            engine.releaseInactive();

            execute("alter table weather drop column city");
            execute("insert into weather values(1, 1, '1982-01-01', 'abc')");
            drainWalQueue();

            engine.releaseInactive();
            execute("alter table weather add column city symbol");
            execute("insert into weather values(1, 1, '1982-01-01', 'abc', 'city')");
            drainWalQueue();

            engine.releaseInactive();
            execute("alter table weather drop column city");
        });
    }

    @Test
    public void testDropTableAndConvertAnother() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            TableToken sysTableName1 = engine.verifyTableName(tableName);

            execute("create table " + tableName + "2 as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY"
            );
            TableToken sysTableName2 = engine.verifyTableName(tableName + "2");

            execute("alter table " + tableName + "2 set type wal", sqlExecutionContext);
            execute("drop table " + tableName);
            engine.releaseInactive();

            final ObjList<TableToken> convertedTables = new ObjList<>();
            convertedTables.add(sysTableName2);
            engine.reloadTableNames(convertedTables);

            drainWalQueue();
            drainPurgeJob();

            engine.releaseInactive();

            drainWalQueue();
            drainPurgeJob();

            checkTableFilesExist(sysTableName1, "2022-02-24", "sym.d", false);
        });
    }

    @Test
    public void testDropDamagedTableReleasesName() throws Exception {
        assertMemoryLeak(() -> assertDropReleasesDamagedTable("WAL"));
    }

    @Test
    public void testDropTableHalfDeleted() throws Exception {
        AtomicReference<String> pretendNotExist = new AtomicReference<>("<>");
        FilesFacade ff = new TestFilesFacadeImpl() {
            int count = 0;

            @Override
            public boolean exists(LPSZ name) {
                if (Utf8s.startsWithAscii(name, pretendNotExist.get()) && count++ == 0) {
                    return false;
                }
                return super.exists(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            TableToken sysTableName1 = engine.verifyTableName(tableName);
            execute("drop table " + tableName);

            pretendNotExist.set(Path.getThreadLocal(root).concat(sysTableName1).toString());
            engine.reloadTableNames();

            drainPurgeJob();

            engine.reloadTableNames();

            drainWalQueue();
            drainPurgeJob();

            checkTableFilesExist(sysTableName1, "2022-02-24", "sym.d", false);
        });
    }

    @Test
    public void testDropTableLeftSomeFilesOnDisk() throws Exception {
        AtomicReference<String> pretendNotExist = new AtomicReference<>("<>");
        FilesFacade ff = new TestFilesFacadeImpl() {
            int count = 0;

            @Override
            public boolean rmdir(Path path, boolean lazy) {
                if (Utf8s.equalsAscii(pretendNotExist.get(), path) && count++ == 0) {
                    super.rmdir(Path.getThreadLocal(pretendNotExist.get()).concat(SEQ_DIR));
                    return false;
                }
                return super.rmdir(path, lazy);
            }
        };

        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            TableToken sysTableName1 = engine.verifyTableName(tableName);
            execute("drop table " + tableName);

            pretendNotExist.set(Path.getThreadLocal(root).concat(sysTableName1).slash$().toString());
            engine.reloadTableNames();

            drainPurgeJob();

            drainWalQueue();
            drainPurgeJob();

            checkTableFilesExist(sysTableName1, "2022-02-24", "sym.d", false);
        });
    }

    @Test
    public void testDropTxnNotificationQueueOverflow() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + "1 as (" +
                    "select x, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            execute("create table " + tableName + "2 as (" +
                    "select x, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            drainWalQueue();

            for (int i = 0; i < configuration.getWalTxnNotificationQueueCapacity(); i++) {
                execute("insert into " + tableName + "1 values (101, 'a1a1', '2022-02-24T01')");
            }

            TableToken table2directoryName = engine.verifyTableName(tableName + "2");
            execute("drop table " + tableName + "2");

            drainWalQueue();

            checkTableFilesExist(table2directoryName, "2022-02-24", "x.d", false);
        });
    }

    @Test
    public void testDroppedTableHappendInTheMiddleOfWalApplication() throws Exception {
        String tableName = testName.getMethodName();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "0" + Files.SEPARATOR + "sym.d")) {
                    TestUtils.unchecked(() -> execute("drop table " + tableName));
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            TableToken sysTableName1 = engine.verifyTableName(tableName);

            drainWalQueue();

            if (Os.type == Os.WINDOWS) {
                // Release WAL writers
                engine.releaseInactive();
                drainWalQueue();
            }

            checkTableFilesExist(sysTableName1, "2022-02-24", "x.d", false);
            checkWalFilesRemoved(sysTableName1);
        });
    }

    @Test
    public void testDroppedTableSequencerRecreated() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            drainWalQueue();

            TableToken sysTableName1 = engine.verifyTableName(tableName);
            engine.getTableSequencerAPI().releaseInactive();
            execute("drop table " + tableName);

            if (Os.type == Os.WINDOWS) {
                // Release WAL writers
                engine.releaseInactive();
            }
            drainWalQueue();

            checkTableFilesExist(sysTableName1, "2022-02-24", "x.d", false);
            checkWalFilesRemoved(sysTableName1);
        });
    }

    @Test
    public void testDroppedTableTriggersWalCheckJob() throws Exception {
        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            execute("drop table " + tableName);

            engine.reloadTableNames();

            long walNotification = engine.getMessageBus().getWalTxnNotificationPubSequence().current();
            CheckWalTransactionsJob checkWalTransactionsJob = new CheckWalTransactionsJob(engine);
            checkWalTransactionsJob.run();

            drainWalQueue();
            Assert.assertTrue(walNotification < engine.getMessageBus().getWalTxnNotificationPubSequence().current());
        });
    }

    @Test
    public void testEmptyTruncate() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // deterministic: adaptive adds a non-deterministic epoch (wall-clock lastEpochTs) / epoch-gated purge; this test asserts mode-independent behavior
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "A INT," +
                    "ts TIMESTAMP)" +
                    " timestamp(ts) partition by DAY WAL");

            execute("truncate table " + tableName);

            drainWalQueue();

            assertQuery("wal_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs
                            testEmptyTruncate\tfalse\t1\t0\t1\t\t\t0\t0\t0\t-1\t
                            """);
        });
    }

    @Test
    public void testInsertIntNoTimestampTableAsSelect() throws Exception {
        testInsertAsSelectBatched(false);
    }

    @Test
    public void testInsertIntoWalTableAsSelect() throws Exception {
        testInsertAsSelectBatched(true);
    }

    @Test
    public void testInsertManyThenDrop() throws Exception {
        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            TableToken tableToken = engine.verifyTableName(tableName);

            execute("drop table " + tableName);
            drainWalQueue();

            engine.reloadTableNames();
            engine.notifyWalTxnCommitted(tableToken);
            drainWalQueue();

            checkTableFilesExist(tableToken, "2022-02-24", "x.d", false);
            checkWalFilesRemoved(tableToken);
        });
    }

    @Test
    public void testLargeVarcharDedupInOrderSingleRow() throws Exception {
        assertLargeVarcharRows(true, new LargeVarcharRow[][]{{largeVarchar("12:00", 'B', LARGE_VARCHAR_16M + 1, "0123456789")}});
    }

    @Test
    public void testLargeVarcharDedupReplacesLargeValue() throws Exception {
        assertLargeVarcharRows(
                true,
                new LargeVarcharRow[][]{
                        largeVarcharCommitted(),
                        {largeVarchar("12:00", 'C', LARGE_VARCHAR_16M + 1, "abcdefghij"), largeVarchar("13:00", 'n', 20, "nn")}
                }
        );
    }

    @Test
    public void testLargeVarcharInMergeRange() throws Exception {
        assertLargeVarcharRows(false, new LargeVarcharRow[][]{largeVarcharCommitted(), {largeVarchar("11:00", 'm', 20, "mm"), largeVarchar("13:00", 'n', 20, "nn")}});
    }

    @Test
    public void testLargeVarcharInPrefix() throws Exception {
        assertLargeVarcharRows(false, new LargeVarcharRow[][]{largeVarcharCommitted(), {largeVarchar("13:00", 'm', 20, "mm"), largeVarchar("15:00", 'n', 20, "nn")}});
    }

    @Test
    public void testLargeVarcharInSuffix() throws Exception {
        assertLargeVarcharRows(false, new LargeVarcharRow[][]{largeVarcharCommitted(), {largeVarchar("09:00", 'm', 20, "mm"), largeVarchar("11:00", 'n', 20, "nn")}});
    }

    @Test
    public void testLargeVarcharMergeBelowColumnTop() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 64 * Numbers.SIZE_1MB);
        assertMemoryLeak(() -> {
            for (int m = 0; m < LARGE_VARCHAR_MODES.length; m++) {
                setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(LARGE_VARCHAR_MERGE_APPEND[m]));
                execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY " + LARGE_VARCHAR_MODES[m]);
                execute("INSERT INTO t VALUES ('2024-01-01T09:00:00.000000Z', 1)");
                execute("ALTER TABLE t ADD COLUMN v VARCHAR");
                final LargeVarcharRow[] committed = {largeVarchar("12:00", 'B', LARGE_VARCHAR_16M + 1, "0123456789"), largeVarchar("14:00", 'q', 20, "p2")};
                final LargeVarcharRow[] outOfOrder = {largeVarchar("08:30", 'm', 20, "mm"), largeVarchar("13:00", 'n', 20, "nn")};
                execute("INSERT INTO t (ts, v) VALUES " + largeVarcharValues(committed));
                drainWalQueue();
                execute("INSERT INTO t (ts, v) VALUES " + largeVarcharValues(outOfOrder));
                drainWalQueue();
                assertQuery("SELECT ts, length(v) len, md5(v) h FROM t WHERE v IS NOT NULL")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(largeVarcharExpected(false, committed, outOfOrder));
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testLargeVarcharOutOfOrder() throws Exception {
        assertLargeVarcharRows(
                false,
                new LargeVarcharRow[][]{
                        {largeVarchar("10:00", 'p', 20, "p1"), largeVarchar("14:00", 'q', 20, "p2")},
                        {largeVarchar("12:00", 'B', LARGE_VARCHAR_16M + 1, "0123456789")}
                }
        );
    }

    @Test
    public void testLargeVarcharSortInOneTransaction() throws Exception {
        for (int size : new int[]{LARGE_VARCHAR_16M - 1, LARGE_VARCHAR_16M, LARGE_VARCHAR_16M + 1, 20 * Numbers.SIZE_1MB}) {
            assertLargeVarcharRows(
                    false,
                    new LargeVarcharRow[][]{{largeVarchar("12:00", 'B', size, "0123456789"), largeVarchar("11:00", 'x', 1, "x"), largeVarchar("13:00", 'n', 20, "nn")}}
            );
        }
    }

    @Test
    public void testLargeVarcharWalBlockApply() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 64 * Numbers.SIZE_1MB);
        assertMemoryLeak(() -> {
            for (int m = 1; m < LARGE_VARCHAR_MODES.length; m++) {
                setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(LARGE_VARCHAR_MERGE_APPEND[m]));
                final LargeVarcharRow[] first = {largeVarchar("12:00", 'B', LARGE_VARCHAR_16M + 1, "0123456789")};
                final LargeVarcharRow[] second = {largeVarchar("11:00", 'm', 20, "mm"), largeVarchar("13:00", 'n', 20, "nn")};
                execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + LARGE_VARCHAR_MODES[m]);
                execute("INSERT INTO t VALUES " + largeVarcharValues(first));
                execute("INSERT INTO t VALUES " + largeVarcharValues(second));
                drainWalQueue();
                assertQuery("SELECT ts, length(v) len, md5(v) h FROM t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(largeVarcharExpected(false, first, second));
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testNoLagUsedWhenDataIsInOrder() throws Exception {
        // Merge-append refuses WAL lag for the whole table, which this test's lag-scheduling assertions need.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "x long," +
                    "sym symbol," +
                    "str string," +
                    "ts timestamp," +
                    "sym2 symbol" +
                    ") timestamp(ts) partition by DAY WAL");

            // In order
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T00', 'a2a2')");
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T01', 'a2a2')");
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T02', 'a2a2')");
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T03', 'a2a2')");
            // Out of order
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T02', 'a2a2')");


            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
            TableToken token = engine.verifyTableName(tableName);
            runApplyOnce(token);

            int timestampType;
            int partitionBy;

            try (TableMetadata m = engine.getTableMetadata(token)) {
                timestampType = m.getTimestampType();
                partitionBy = m.getPartitionBy();
            }

            try (TxReader txReader = new TxReader(engine.getConfiguration().getFilesFacade())) {
                txReader.ofRO(Path.getThreadLocal(root).concat(token).concat(TXN_FILE_NAME).$(), timestampType, partitionBy);
                txReader.unsafeLoadAll();

                Assert.assertEquals(0, txReader.getLagTxnCount());
                Assert.assertEquals(0, txReader.getLagRowCount());
                Assert.assertEquals("2022-02-24T00:00:00.000Z", Micros.toString(txReader.getMaxTimestamp()));

                runApplyOnce(token);
                txReader.unsafeLoadAll();

                Assert.assertEquals(0, txReader.getLagTxnCount());
                Assert.assertEquals(0, txReader.getLagRowCount());
                Assert.assertEquals("2022-02-24T01:00:00.000Z", Micros.toString(txReader.getMaxTimestamp()));

                runApplyOnce(token);
                txReader.unsafeLoadAll();

                Assert.assertEquals(0, txReader.getLagTxnCount());
                Assert.assertEquals(0, txReader.getLagRowCount());
                Assert.assertEquals("2022-02-24T02:00:00.000Z", Micros.toString(txReader.getMaxTimestamp()));

                runApplyOnce(token);
                txReader.unsafeLoadAll();

                Assert.assertEquals(1, txReader.getLagTxnCount());
                Assert.assertEquals(1, txReader.getLagRowCount());
                Assert.assertEquals("2022-02-24T02:00:00.000Z", Micros.toString(txReader.getMaxTimestamp()));

                runApplyOnce(token);
                txReader.unsafeLoadAll();

                Assert.assertEquals(0, txReader.getLagTxnCount());
                Assert.assertEquals(0, txReader.getLagRowCount());
                Assert.assertEquals("2022-02-24T03:00:00.000Z", Micros.toString(txReader.getMaxTimestamp()));
            }
        });
    }

    @Test
    public void testQueryNullSymbols() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();

            execute("create table temp as (" +
                    "select " +
                    " cast(case when x % 2 = 0 then null else 'abc' end as symbol) sym, " +
                    " x," +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ")");

            execute("create table " + tableName + " as (" +
                    "select * from temp), index(sym) timestamp(ts) partition by DAY WAL");

            drainWalQueue();

            String allRows = """
                    sym\tx\tts
                    abc\t1\t2022-02-24T00:00:00.000000Z
                    \t2\t2022-02-24T00:00:01.000000Z
                    abc\t3\t2022-02-24T00:00:02.000000Z
                    \t4\t2022-02-24T00:00:03.000000Z
                    abc\t5\t2022-02-24T00:00:04.000000Z
                    """;

            assertQuery("temp")
                    .noLeakCheck()
                    .expectSize()
                    .returns(allRows);
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(allRows);

            assertQuery("select * from " + tableName + " where sym != 'abc'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            sym\tx\tts
                            \t2\t2022-02-24T00:00:01.000000Z
                            \t4\t2022-02-24T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testRebaseWalNegativeLagChecksum() throws Exception {
        // REBASE WAL requires suspension to block writes.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            drainWalQueue();
            engine.releaseInactive();
            // The clone keeps the source's txn and resets its lag at it.
            try (TxWriter tw = new TxWriter(engine.getConfiguration().getFilesFacade(), engine.getConfiguration())) {
                Path p = Path.getThreadLocal(engine.getConfiguration().getDbRoot()).concat(engine.verifyTableName(tableName)).concat(TXN_FILE_NAME);
                tw.ofRW(p.$());
                commitUntilNegativeEmptyLagChecksum(tw);
            }

            execute("alter table " + tableName + " suspend wal");
            execute("alter table " + tableName + " rebase wal");
            // Before any apply, the clone's _txn holds seqTxn 0 and an empty lag. A lag transaction count of 1
            // would make the writer skip the first of the two empty seed transactions the rebase commits.
            try (TxReader txReader = new TxReader(engine.getConfiguration().getFilesFacade())) {
                Path p = Path.getThreadLocal(engine.getConfiguration().getDbRoot()).concat(engine.verifyTableName(tableName)).concat(TXN_FILE_NAME);
                txReader.ofRO(p.$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
                Assert.assertTrue(txReader.unsafeLoadAll());
                Assert.assertEquals(0, txReader.getSeqTxn());
                Assert.assertEquals(0, txReader.getLagTxnCount());
                Assert.assertTrue(txReader.isLagOrdered());
                Assert.assertEquals(0, txReader.getLagRowCount());
            }
            drainWalQueueBounded();
            execute("insert into " + tableName + " values (2, '2022-02-24T01:00:00.000000Z')");
            drainWalQueueBounded();

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            2\t2022-02-24T01:00:00.000000Z
                            """);
            assertQuery("select suspended, writerTxn = sequencerTxn caught_up from wal_tables() where name = '" + tableName + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\tcaught_up\nfalse\ttrue\n");
        });
    }

    @Test
    public void testRebaseWalVarSizeColumns() throws Exception {
        assertRebaseWalVarSizeColumns(false);
    }

    @Test
    public void testRebaseWalVarSizeColumnsBlockApply() throws Exception {
        setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, "true");
        assertRebaseWalVarSizeColumns(false);
    }

    @Test
    public void testRebaseWalVarSizeColumnsMergeAppend() throws Exception {
        assertRebaseWalVarSizeColumns(true);
    }

    @Test
    public void testRemoveColumnWalRollsWalSegment() throws Exception {
        assertMemoryLeak(() -> {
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
                    execute("alter table " + tableName + " drop column sym");
                    insertMethod.commit();
                }
            }

            execute("insert into " + tableName + " values (103, 'str-2', '2022-02-24T02', 'asdd')");

            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tstr\tts\tsym2
                            101\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2
                            101\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2
                            101\tstr-1\t2022-02-24T01:00:00.000000Z\ta2a2
                            103\tstr-2\t2022-02-24T02:00:00.000000Z\tasdd
                            """);
        });
    }

    @Test
    public void testRenameDropTable() throws Exception {
        String tableName = testName.getMethodName();
        String newTableName = testName.getMethodName() + "_new";

        FilesFacade ff = new TestFilesFacadeImpl() {
            int i = 0;

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (Utf8s.containsAscii(name, "2022-02-25") && i++ == 0) {
                    TestUtils.unchecked(() -> execute("drop table " + newTableName));
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 24 * 60 * 60 * 1000000L) ts " +
                    " from long_sequence(2)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            TableToken table2directoryName = engine.verifyTableName(tableName);
            execute("insert into " + tableName + " values (1, 'abc', '2022-02-25')");
            execute("rename table " + tableName + " to " + newTableName);

            TableToken newTableDirectoryName = engine.verifyTableName(newTableName);
            Assert.assertEquals(table2directoryName.getDirName(), newTableDirectoryName.getDirName());

            drainWalQueue();

            assertQuery(newTableName)
                    .noLeakCheck()
                    .failsWith("does not exist");
        });
    }

    @Test
    public void testRenameNonWalTable() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String newTableName = testName.getMethodName() + "_new中";
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY BYPASS WAL"
            );

            drainWalQueue();

            TableToken table2directoryName = engine.verifyTableName(tableName);
            execute("rename table " + tableName + " to " + newTableName);
            execute("insert into " + newTableName + "(x, ts) values (100, '2022-02-25')");

            TableToken newTabledirectoryName = engine.verifyTableName(newTableName);
            Assert.assertNotEquals(table2directoryName.getDirName(), newTabledirectoryName.getDirName());

            drainWalQueue();

            try (TableWriter writer = getWriter(newTableName)) {
                Assert.assertEquals(newTableName, writer.getTableToken().getTableName());
            }

            assertQuery(newTableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym2\tts
                            1\tDE\t2022-02-24T00:00:00.000000Z
                            100\t\t2022-02-25T00:00:00.000000Z
                            """);

            assertQuery("select table_name from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\n" +
                            newTableName + "\n");

            for (int i = 0; i < 2; i++) {
                engine.releaseInactive();
                refreshTablesInBaseEngine();

                TableToken newTableDirectoryName2 = engine.verifyTableName(newTableName);
                Assert.assertEquals(newTabledirectoryName, newTableDirectoryName2);
                assertQuery(newTableName)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tsym2\tts
                                1\tDE\t2022-02-24T00:00:00.000000Z
                                100\t\t2022-02-25T00:00:00.000000Z
                                """);
            }

            assertQuery("select table_name, directoryName from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\tdirectoryName\n" +
                            newTableName + "\t" + newTabledirectoryName.getDirName() + "\n");
            assertQuery("select table_name from all_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("table_name\n" +
                            newTableName + "\n");
            assertQuery("select relname from pg_class() order by relname")
                    .noLeakCheck()
                    .returns("relname\npg_class\n" +
                            newTableName + "\n");
        });
    }

    @Test
    public void testRenameTable() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String newTableName = testName.getMethodName() + "_new中";
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            drainWalQueue();

            TableToken table2directoryName = engine.verifyTableName(tableName);
            execute("rename table " + tableName + " to " + newTableName);
            execute("insert into " + newTableName + "(x, ts) values (100, '2022-02-25')");

            TableToken newTableDirectoryName = engine.verifyTableName(newTableName);
            Assert.assertEquals(table2directoryName.getDirName(), newTableDirectoryName.getDirName());

            drainWalQueue();

            try (TableWriter writer = getWriter(newTableName)) {
                Assert.assertEquals(newTableName, writer.getTableToken().getTableName());
            }

            assertQuery(newTableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym2\tts
                            1\tDE\t2022-02-24T00:00:00.000000Z
                            100\t\t2022-02-25T00:00:00.000000Z
                            """);

            assertQuery("select table_name from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\n" +
                            newTableName + "\n");

            for (int i = 0; i < 2; i++) {
                engine.releaseInactive();
                refreshTablesInBaseEngine();

                TableToken newTableDirectoryName2 = engine.verifyTableName(newTableName);
                Assert.assertEquals(newTableDirectoryName, newTableDirectoryName2);
                assertQuery(newTableName)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tsym2\tts
                                1\tDE\t2022-02-24T00:00:00.000000Z
                                100\t\t2022-02-25T00:00:00.000000Z
                                """);
            }

            assertQuery("select table_name, directoryName from tables() order by table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("table_name\tdirectoryName\n" +
                            newTableName + "\t" + newTableDirectoryName.getDirName() + "\n");
            assertQuery("select table_name from all_tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("table_name\n" +
                            newTableName + "\n");
            assertQuery("select relname from pg_class() order by relname")
                    .noLeakCheck()
                    .returns("relname\npg_class\n" +
                            newTableName + "\n");
        });
    }

    @Test
    public void testRenameTableToCaseInsensitive() throws Exception {
        String tableName = testName.getMethodName();
        String upperCaseName = testName.getMethodName().toUpperCase();
        String newTableName = testName.getMethodName() + "_new";

        assertMemoryLeak(ff, () -> {
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2, " +
                    " timestamp_sequence('2022-02-24', 24 * 60 * 60 * 1000000L) ts " +
                    " from long_sequence(2)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            TableToken table2directoryName = engine.verifyTableName(tableName);
            execute("rename table " + tableName + " to " + upperCaseName);
            execute("insert into " + upperCaseName + " values (1, 'abc', '2022-02-25')");
            execute("insert into " + tableName + " values (1, 'abc', '2022-02-25')");

            TableToken newTableDirectoryName = engine.verifyTableName(upperCaseName);
            Assert.assertEquals(table2directoryName.getDirName(), newTableDirectoryName.getDirName());

            drainWalQueue();

            assertQuery("select * from " + upperCaseName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym2\tts
                            1\tDE\t2022-02-24T00:00:00.000000Z
                            2\tEF\t2022-02-25T00:00:00.000000Z
                            1\tabc\t2022-02-25T00:00:00.000000Z
                            1\tabc\t2022-02-25T00:00:00.000000Z
                            """);

            execute("rename table " + upperCaseName + " to " + newTableName);

            assertQuery("select * from " + newTableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym2\tts
                            1\tDE\t2022-02-24T00:00:00.000000Z
                            2\tEF\t2022-02-25T00:00:00.000000Z
                            1\tabc\t2022-02-25T00:00:00.000000Z
                            1\tabc\t2022-02-25T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testReplaySkipsIndexCapacityBelowMinimum() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a SYMBOL INDEX, b SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            // Older versions accepted this statement, so their WAL can still hold it after an upgrade.
            for (String column : new String[]{"a", "b"}) {
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        AlterOperation alter = compiler.compile("ALTER TABLE t ALTER COLUMN b ADD INDEX CAPACITY 2", sqlExecutionContext).getAlterOperation();
                        WalWriter writer = engine.getWalWriter(token)
                ) {
                    alter.withSqlStatement("ALTER TABLE t ALTER COLUMN " + column + " ADD INDEX CAPACITY 1");
                    alter.withContext(sqlExecutionContext);
                    writer.apply(alter, true);
                }
            }
            execute("INSERT INTO t VALUES ('x', 'y', '2024-01-01')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("t").timestamp("ts").expectSize().returns("""
                    a\tb\tts
                    x\ty\t2024-01-01T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRogueTableWriterBlocksApplyJob() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2 " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName +
                    " values (101, 'dfd', '2022-02-24T01', 'asd')");

            try (TableWriter ignore = getWriter(tableName)) {
                drainWalQueue();
                assertQuery(tableName)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("x\tsym\tts\tsym2\n");
            }

            drainWalQueue();
            execute("insert into " + tableName +
                    " values (102, 'dfd', '2022-02-24T01', 'asd')");

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2
                            1\tAB\t2022-02-24T00:00:00.000000Z\tEF
                            2\tBC\t2022-02-24T00:00:01.000000Z\tFG
                            3\tCD\t2022-02-24T00:00:02.000000Z\tFG
                            4\tCD\t2022-02-24T00:00:03.000000Z\tFG
                            5\tAB\t2022-02-24T00:00:04.000000Z\tDE
                            101\tdfd\t2022-02-24T01:00:00.000000Z\tasd
                            """);
        });
    }

    @Test
    public void testSavedDataInTxnFile() throws Exception {
        // Merge-append refuses WAL lag for the whole table, which this test's lag-count assertion needs.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "x long," +
                    "sym symbol," +
                    "str string," +
                    "ts timestamp," +
                    "sym2 symbol" +
                    ") timestamp(ts) partition by DAY WAL");

            // In order
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T01', 'a2a2')");

            // Out of order
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T00', 'a2a2')");

            // In order
            execute("insert into " + tableName + " values (101, 'a1a1', 'str-1', '2022-02-24T02', 'a2a2')");

            Overrides overrides = node1.getConfigurationOverrides();
            overrides.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);

            TableToken token = engine.verifyTableName(tableName);
            runApplyOnce(token);

            int timestampType;
            int partitionBy;

            try (TableMetadata m = engine.getTableMetadata(token)) {
                timestampType = m.getTimestampType();
                partitionBy = m.getPartitionBy();
            }

            try (TxReader txReader = new TxReader(engine.getConfiguration().getFilesFacade())) {
                txReader.ofRO(Path.getThreadLocal(root).concat(token).concat(TXN_FILE_NAME).$(), timestampType, partitionBy);
                txReader.unsafeLoadAll();

                Assert.assertEquals(1, txReader.getLagTxnCount());
                Assert.assertEquals(1, txReader.getLagRowCount());
                Assert.assertTrue(txReader.isLagOrdered());
                Assert.assertEquals("2022-02-24T01:00:00.000Z", Micros.toString(txReader.getLagMinTimestamp()));
                Assert.assertEquals("2022-02-24T01:00:00.000Z", Micros.toString(txReader.getLagMaxTimestamp()));

                runApplyOnce(token);
                txReader.unsafeLoadAll();

                Assert.assertEquals(2, txReader.getLagTxnCount());
                Assert.assertEquals(2, txReader.getLagRowCount());
                Assert.assertFalse(txReader.isLagOrdered());
                Assert.assertEquals(MicrosTimestampDriver.floor("2022-02-24T00"), txReader.getLagMinTimestamp());
                Assert.assertEquals(MicrosTimestampDriver.floor("2022-02-24T01"), txReader.getLagMaxTimestamp());

                runApplyOnce(token);
                txReader.unsafeLoadAll();

                Assert.assertEquals(0, txReader.getLagTxnCount());
                Assert.assertEquals(0, txReader.getLagRowCount());
                Assert.assertTrue(txReader.isLagOrdered());
                Assert.assertEquals(Long.MAX_VALUE, txReader.getLagMinTimestamp());
                Assert.assertEquals(Long.MIN_VALUE, txReader.getLagMaxTimestamp());
            }
        });
    }

    @Test
    public void testSuspendedTablesTriedOnceOnStart() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "fail.d")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            execute("insert into " + tableName + " values (101, 'dfd', '2022-02-24T01')");
            execute("insert into " + tableName + " values (101, 'dfd', '2022-02-24T02')");
            execute("insert into " + tableName + " values (101, 'dfd', '2022-02-24T03')");
            execute("alter table " + tableName + " add column fail int");
            long walNotification = engine.getMessageBus().getWalTxnNotificationPubSequence().current();

            drainWalQueue();
            TableToken tableToken = engine.verifyTableName(tableName);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            Assert.assertEquals(4, engine.getTableSequencerAPI().getTxnTracker(tableToken).getWriterTxn());
            Assert.assertEquals(5, engine.getTableSequencerAPI().getTxnTracker(tableToken).getSeqTxn());

            long notifications = engine.getMessageBus().getWalTxnNotificationPubSequence().current();
            Assert.assertEquals(walNotification, notifications);

            engine.getTableSequencerAPI().releaseAll();
            drainWalQueue();
            notifications = engine.getMessageBus().getWalTxnNotificationPubSequence().current();
            Assert.assertTrue(walNotification < notifications);

            // No notification second time
            drainWalQueue();
            Assert.assertEquals(notifications, engine.getMessageBus().getWalTxnNotificationPubSequence().current());
        });
    }

    @Test
    public void testVarSizeColumnBeforeInsertCommit() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (" +
                    "x long," +
                    "sym symbol," +
                    "ts timestamp," +
                    "sym2 symbol" +
                    ") timestamp(ts) partition by DAY WAL");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery compiledQuery = compiler.compile("insert into " + tableName +
                        " values (101, 'a1a1', '2022-02-24T01', 'a2a2')", sqlExecutionContext);
                try (
                        InsertOperation insertOperation = compiledQuery.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {

                    insertMethod.execute(sqlExecutionContext);
                    execute("alter table " + tableName + " add column sss string");
                    insertMethod.commit();
                }
            }

            execute("insert into " + tableName + " values (103, 'dfd', '2022-02-24T01', 'asdd', '1234')");
            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts\tsym2\tsss
                            101\ta1a1\t2022-02-24T01:00:00.000000Z\ta2a2\t
                            103\tdfd\t2022-02-24T01:00:00.000000Z\tasdd\t1234
                            """);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeDedup() throws Exception {
        // Dedup sorts every block, even in-order txns from a single segment,
        // so the sort key capacity must bound the block
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos(" DEDUP UPSERT KEYS(ts)");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                commitBackfillRowsNanos(walWriter, 0, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeEarlyOutOfOrderTxn() throws Exception {
        // 10 in-order txns, a txn with rows in reverse order, then 288 in-order txns.
        // TableWriter sorts any block that includes the reversed txn, however many
        // in-order txns follow, so the sort key capacity must bound the whole block
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos("");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                commitBackfillRowsNanos(walWriter, 0, 10);
                appendBackfillRowNanos(walWriter, 11);
                appendBackfillRowNanos(walWriter, 10);
                walWriter.commit();
                commitBackfillRowsNanos(walWriter, 12, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeEarlyOverlappingTxn() throws Exception {
        // 10 in-order txns, a txn that overlaps them, then 289 in-order txns. TableWriter
        // sorts any block that includes the overlapping txn, however many in-order txns
        // follow, so the sort key capacity must bound the whole block
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos("");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                commitBackfillRowsNanos(walWriter, 0, 5);
                commitBackfillRowsNanos(walWriter, 6, 11);
                commitBackfillRowsNanos(walWriter, 5, 6);
                commitBackfillRowsNanos(walWriter, 11, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeEarlySegmentChange() throws Exception {
        // 10 in-order txns from one WAL, then 290 in-order txns from another WAL. TableWriter
        // sorts any block that spans both WAL segments, however many txns from the second
        // segment follow, so the sort key capacity must bound the whole block
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos("");
            try (
                    WalWriter walWriter1 = engine.getWalWriter(tableToken);
                    WalWriter walWriter2 = engine.getWalWriter(tableToken)
            ) {
                commitBackfillRowsNanos(walWriter2, 0, 10);
                commitBackfillRowsNanos(walWriter1, 10, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeOutOfOrderFirstTxn() throws Exception {
        // A txn with rows in reverse order, then 298 in-order txns. TableWriter sorts a
        // block that starts with the reversed txn, so the sort key capacity must bound
        // the block
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos("");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                appendBackfillRowNanos(walWriter, 1);
                appendBackfillRowNanos(walWriter, 0);
                walWriter.commit();
                commitBackfillRowsNanos(walWriter, 2, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeOutOfOrderTxn() throws Exception {
        // 280 in-order txns, then a txn with rows in reverse order. TableWriter sorts a
        // block that includes that txn, so the sort key capacity must bound the whole
        // block, including the in-order txns before it
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos("");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                commitBackfillRowsNanos(walWriter, 0, 280);
                appendBackfillRowNanos(walWriter, 281);
                appendBackfillRowNanos(walWriter, 280);
                walWriter.commit();
                commitBackfillRowsNanos(walWriter, 282, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeOverlappingTxn() throws Exception {
        // 279 in-order txns, then a txn that overlaps them. TableWriter sorts a block
        // that includes that txn, so the sort key capacity must bound the whole block,
        // including the in-order txns before it
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos("");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                commitBackfillRowsNanos(walWriter, 0, 140);
                commitBackfillRowsNanos(walWriter, 141, 280);
                commitBackfillRowsNanos(walWriter, 140, 141);
                commitBackfillRowsNanos(walWriter, 280, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyBackfillWideTimestampRangeSegmentChange() throws Exception {
        // 280 in-order txns from one WAL, then in-order txns from another WAL. TableWriter
        // sorts a block that spans both WAL segments, so the sort key capacity must bound
        // the whole block, including the txns from the first segment
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final TableToken tableToken = createWideBackfillTableNanos("");
            try (
                    WalWriter walWriter1 = engine.getWalWriter(tableToken);
                    WalWriter walWriter2 = engine.getWalWriter(tableToken)
            ) {
                commitBackfillRowsNanos(walWriter1, 0, 280);
                commitBackfillRowsNanos(walWriter2, 280, 300);
            }
            drainAndAssertWideBackfillNanos(tableToken);
        });
    }

    @Test
    public void testWalBlockApplyInOrderBackfillWideTimestampRangeMicros() throws Exception {
        // 300 hours in micros need 5 bytes, 300 txns need 2 bytes: 5 + 2 fits the sort key
        testWalBlockApplyInOrderBackfillWideTimestampRange(
                "TIMESTAMP",
                MicrosTimestampDriver.floor("2026-01-02"),
                Micros.HOUR_MICROS,
                1,
                0,
                MicrosTimestampDriver.floor("2026-01-31"),
                "301\t2026-01-02T00:00:00.000000Z\t2026-01-31T00:00:00.000000Z\t45850\n"
        );
    }

    @Test
    public void testWalBlockApplyInOrderBackfillWideTimestampRangeMultiRowNanos() throws Exception {
        // Same backlog with two rows per txn, one hour apart. Each txn spans a range,
        // so its min is below its own max: the sort-free check must compare a txn's min
        // against the max of the txns before it, not against a max that includes the txn.
        // Each txn's first row shares the timestamp of the previous txn's last row, as when
        // a client splits rows with equal timestamps across commits. The txns still do
        // not overlap, so the block applies without the sort.
        testWalBlockApplyInOrderBackfillWideTimestampRange(
                "TIMESTAMP_NS",
                NanosTimestampDriver.floor("2026-01-02"),
                Nanos.HOUR_NANOS,
                2,
                Nanos.HOUR_NANOS,
                NanosTimestampDriver.floor("2026-01-31"),
                "601\t2026-01-02T00:00:00.000000000Z\t2026-01-31T00:00:00.000000000Z\t90700\n"
        );
    }

    @Test
    public void testWalBlockApplyInOrderBackfillWideTimestampRangeNanos() throws Exception {
        // 300 hours in nanos need 7 bytes, 300 txns need 2 bytes: 7 + 2 does not fit the
        // sort key. In-order txns from a single segment apply without the sort, so the
        // sort key capacity must not split them.
        testWalBlockApplyInOrderBackfillWideTimestampRange(
                "TIMESTAMP_NS",
                NanosTimestampDriver.floor("2026-01-02"),
                Nanos.HOUR_NANOS,
                1,
                0,
                NanosTimestampDriver.floor("2026-01-31"),
                "301\t2026-01-02T00:00:00.000000000Z\t2026-01-31T00:00:00.000000000Z\t45850\n"
        );
    }

    @Test
    public void testWalBlockApplyManySmallTxnsWideTimestampRangeMicros() throws Exception {
        // 300 txns need 2 bytes, 10 years in micros (> 2^48) need 7 bytes: 2 + 7 > 8
        testWalBlockApplyManySmallTxnsWideTimestampRange(
                "TIMESTAMP",
                MicrosTimestampDriver.floor("2016-01-01"),
                MicrosTimestampDriver.floor("2026-01-01"),
                Micros.MILLI_MICROS,
                "300\t2016-01-01T00:00:00.001000Z\t2026-01-01T00:00:00.298000Z\t44850\n"
        );
    }

    @Test
    public void testWalBlockApplyManySmallTxnsWideTimestampRangeNanos() throws Exception {
        // 300 txns need 2 bytes, 4 days in nanos (> 2^48) need 7 bytes: 2 + 7 > 8.
        // The same spread in micros needs only 5 bytes and sorts fine.
        testWalBlockApplyManySmallTxnsWideTimestampRange(
                "TIMESTAMP_NS",
                NanosTimestampDriver.floor("2026-01-01"),
                NanosTimestampDriver.floor("2026-01-05"),
                Nanos.MILLI_NANOS,
                "300\t2026-01-01T00:00:00.001000000Z\t2026-01-05T00:00:00.298000000Z\t44850\n"
        );
    }

    @Test
    public void testWhenApplyJobTerminatesEarlierLagCommitted() throws Exception {
        AtomicBoolean isTerminating = new AtomicBoolean();
        Job.WorkerContext runStatus = new Job.WorkerContext() {
            @Override
            public int carrierId() {
                return 0;
            }

            @Override
            public boolean isTerminating() {
                return isTerminating.get();
            }
        };

        FilesFacade ff = new TestFilesFacadeImpl() {
            // terminate WAL apply Job as soon as first wal segment is opened.
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, Files.SEPARATOR + "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR + "x.d")) {
                    isTerminating.set(true);
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName() + "_लаблअца";
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24T02', 1000000L) ts, " +
                    " rnd_symbol('DE', null, 'EF', 'FG') sym2 " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName +
                    " values (101, 'dfd', '2022-02-24T01:01', 'asd')");

            execute("insert into " + tableName +
                    " values (102, 'dfd', '2022-02-24T01:02', 'asd')");

            execute("insert into " + tableName +
                    " values (103, 'dfd', '2022-02-24T01:03', 'asd')");

            try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
                walApplyJob.run(runStatus);
                engine.releaseInactive();
                isTerminating.set(false);

                // Run one more time, we want to be on seqTxn 2 for the next step
                walApplyJob.run(runStatus);
                isTerminating.set(false);

                //noinspection StatementWithEmptyBody
                while (walApplyJob.run(runStatus)) ;

                engine.releaseInactive();

                assertQuery(tableName)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tsym\tts\tsym2
                                101\tdfd\t2022-02-24T01:01:00.000000Z\tasd
                                102\tdfd\t2022-02-24T01:02:00.000000Z\tasd
                                103\tdfd\t2022-02-24T01:03:00.000000Z\tasd
                                1\tAB\t2022-02-24T02:00:00.000000Z\tEF
                                """);
            }
        });
    }

    private void appendBackfillRowNanos(WalWriter walWriter, int i) {
        TableWriter.Row row = walWriter.newRow(NanosTimestampDriver.floor("2026-01-02") + i * Nanos.HOUR_NANOS);
        row.putLong(0, i);
        row.append();
    }

    private void assertLargeVarcharRows(boolean dedup, LargeVarcharRow[][] transactions) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 64 * Numbers.SIZE_1MB);
        assertMemoryLeak(() -> {
            for (int m = dedup ? 1 : 0; m < LARGE_VARCHAR_MODES.length; m++) {
                setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(LARGE_VARCHAR_MERGE_APPEND[m]));
                execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + LARGE_VARCHAR_MODES[m]
                        + (dedup ? " DEDUP UPSERT KEYS(ts)" : ""));
                for (LargeVarcharRow[] transaction : transactions) {
                    execute("INSERT INTO t VALUES " + largeVarcharValues(transaction));
                    drainWalQueue();
                }
                assertQuery("SELECT ts, length(v) len, md5(v) h FROM t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(largeVarcharExpected(dedup, transactions));
                execute("DROP TABLE t");
            }
        });
    }

    private void assertRebaseCaughtUp() throws Exception {
        assertQuery("SELECT suspended, writerTxn = sequencerTxn caught_up FROM wal_tables() WHERE name = 't'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("suspended\tcaught_up\nfalse\ttrue\n");
    }

    private void assertRebaseWalVarSizeColumns(boolean mergeAppend) throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(mergeAppend));
        final String[][] types = {
                {"VARCHAR", "'v1'", "'v2'", "'v3'", "'v4'", "v1", "v2", "v3", "v4"},
                {"STRING", "'v1'", "'v2'", "'v3'", "'v4'", "v1", "v2", "v3", "v4"},
                {"BINARY", "null", "null", "null", "null", "", "", "", ""},
                {"DOUBLE[]", "ARRAY[1.0]", "ARRAY[2.0]", "ARRAY[3.0, 3.5]", "ARRAY[4.0]", "[1.0]", "[2.0]", "[3.0,3.5]", "[4.0]"},
        };
        assertMemoryLeak(() -> {
            for (String[] type : types) {
                for (boolean dedup : new boolean[]{true, false}) {
                    execute("CREATE TABLE t (k SYMBOL, ts TIMESTAMP, v " + type[0] + ") TIMESTAMP(ts) PARTITION BY DAY WAL"
                            + (dedup ? " DEDUP UPSERT KEYS(k, ts)" : ""));
                    execute("INSERT INTO t VALUES ('a', '2026-01-01T00:00:00.000000Z', " + type[1] + ")");
                    drainWalQueue();

                    execute("ALTER TABLE t SUSPEND WAL");
                    execute("ALTER TABLE t REBASE WAL");
                    drainWalQueueBounded();
                    assertRebaseCaughtUp();
                    assertQuery("t")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("k\tts\tv\na\t2026-01-01T00:00:00.000000Z\t" + type[5] + "\n");

                    execute("INSERT INTO t VALUES ('b', '2026-01-01T01:00:00.000000Z', " + type[2] + "), ('c', '2025-12-31T23:00:00.000000Z', " + type[3] + ")");
                    drainWalQueueBounded();
                    engine.releaseAllWriters();
                    execute("INSERT INTO t VALUES ('a', '2026-01-01T00:00:00.000000Z', " + type[4] + ")");
                    drainWalQueueBounded();
                    assertRebaseCaughtUp();
                    assertQuery("t")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(
                                    "k\tts\tv\n"
                                            + "c\t2025-12-31T23:00:00.000000Z\t" + type[7] + "\n"
                                            + (dedup ? "" : "a\t2026-01-01T00:00:00.000000Z\t" + type[5] + "\n")
                                            + "a\t2026-01-01T00:00:00.000000Z\t" + type[8] + "\n"
                                            + "b\t2026-01-01T01:00:00.000000Z\t" + type[6] + "\n"
                            );
                    execute("DROP TABLE t");
                }
            }
        });
    }

    private void checkTableFilesExist(TableToken sysTableName, String partition, String fileName, boolean value) {
        Path sysPath = Path.PATH.get().of(configuration.getDbRoot()).concat(sysTableName).concat(TXN_FILE_NAME);
        Assert.assertEquals(Utf8s.toString(sysPath), value, Files.exists(sysPath.$()));

        sysPath = Path.PATH.get().of(configuration.getDbRoot()).concat(sysTableName).concat(COLUMN_VERSION_FILE_NAME);
        Assert.assertEquals(Utf8s.toString(sysPath), value, Files.exists(sysPath.$()));

        sysPath.of(configuration.getDbRoot()).concat(sysTableName).concat("sym.c");
        Assert.assertEquals(Utf8s.toString(sysPath), value, Files.exists(sysPath.$()));

        sysPath = Path.PATH.get().of(configuration.getDbRoot()).concat(sysTableName).concat(partition).concat(fileName);
        Assert.assertEquals(Utf8s.toString(sysPath), value, Files.exists(sysPath.$()));
    }

    private void checkWalFilesRemoved(TableToken sysTableName) {
        Path sysPath = Path.PATH.get().of(configuration.getDbRoot()).concat(sysTableName).concat(WalUtils.WAL_NAME_BASE).put(1);
        Assert.assertTrue(Utf8s.toString(sysPath), Files.exists(sysPath.$()));

        engine.releaseInactiveTableSequencers();
        try (WalPurgeJob job = new WalPurgeJob(engine, configuration.getFilesFacade(), configuration.getMicrosecondClock())) {
            job.run();
        }

        sysPath.of(configuration.getDbRoot()).concat(sysTableName).concat(WalUtils.WAL_NAME_BASE).put(1);
        Assert.assertFalse(Utf8s.toString(sysPath), Files.exists(sysPath.$()));

        sysPath.of(configuration.getDbRoot()).concat(sysTableName).concat(SEQ_DIR);
        Assert.assertFalse(Utf8s.toString(sysPath), Files.exists(sysPath.$()));
    }

    private void commitBackfillRowsNanos(WalWriter walWriter, int lo, int hi) {
        for (int i = lo; i < hi; i++) {
            appendBackfillRowNanos(walWriter, i);
            walWriter.commit();
        }
    }

    // MONTH partitioned table with one row later than the backfill rows of
    // appendBackfillRowNanos(), so every backfill row lands in the existing partition
    private TableToken createWideBackfillTableNanos(String dedupClause) throws Exception {
        execute("CREATE TABLE t (v LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY MONTH WAL" + dedupClause);
        execute("INSERT INTO t VALUES (1000, '2026-01-31T00:00:00.000000000Z')");
        drainWalQueue();
        return engine.verifyTableName("t");
    }

    // Rows 0..299 of appendBackfillRowNanos() plus the row of createWideBackfillTableNanos()
    private void drainAndAssertWideBackfillNanos(TableToken tableToken) throws Exception {
        drainWalQueue();
        Assert.assertFalse(
                "WAL block apply failed and suspended the table",
                engine.getTableSequencerAPI().isSuspended(tableToken)
        );
        assertQuery("SELECT count(), min(ts), max(ts), sum(v) FROM t")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count\tmin\tmax\tsum
                        301\t2026-01-02T00:00:00.000000000Z\t2026-01-31T00:00:00.000000000Z\t45850
                        """);
    }

    private long getTableTxn(TableToken tableToken) {
        try (TableReader reader = engine.getReader(tableToken)) {
            return reader.getTxn();
        }
    }

    // The empty-lag checksum of every txn below 73,046 is positive; 73,046 is the first negative one.
    private static void commitUntilNegativeEmptyLagChecksum(TxWriter txWriter) {
        final ObjList<SymbolCountProvider> symbolCounts = new ObjList<>();
        do {
            txWriter.commit(symbolCounts);
        } while (TableUtils.calculateTxnLagChecksum(txWriter.getTxn(), 0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0) >= 0);
    }

    // drainWalQueue() with a bound: a writer that never reaches the sequencer txn re-queues its table on every
    // apply pass, so an unbounded drain would never return.
    private static void damageSequencer(TableToken token, String damage) throws IOException {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(token);
            switch (damage) {
                case "missing table directory" -> Assert.assertTrue(ff.rmdir(path.slash()));
                case "missing txn_seq" -> Assert.assertTrue(ff.rmdir(path.concat(SEQ_DIR).slash()));
                case "missing txn_seq/_meta" ->
                        Assert.assertTrue(ff.removeQuiet(path.concat(SEQ_DIR).concat(META_FILE_NAME).$()));
                case "missing txn_seq/_txnlog" ->
                        Assert.assertTrue(ff.removeQuiet(path.concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$()));
                case "truncated txn_seq/_txnlog" -> {
                    try (RandomAccessFile file = new RandomAccessFile(path.concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).toString(), "rw")) {
                        file.setLength(0);
                    }
                }
                case "negative txn_seq/_txnlog version", "unknown txn_seq/_txnlog version" -> {
                    try (RandomAccessFile file = new RandomAccessFile(path.concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).toString(), "rw")) {
                        file.writeInt(damage.startsWith("negative") ? -77 : 77);
                    }
                }
                case "zeroed txn_seq/_meta" -> {
                    try (RandomAccessFile file = new RandomAccessFile(path.concat(SEQ_DIR).concat(META_FILE_NAME).toString(), "rw")) {
                        file.write(new byte[(int) file.length()]);
                    }
                }
                default -> throw new IllegalArgumentException(damage);
            }
        }
    }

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

    private static LargeVarcharRow largeVarchar(String ts, char fill, int size, String prefix) {
        return new LargeVarcharRow(ts, fill, size, prefix);
    }

    private static LargeVarcharRow[] largeVarcharCommitted() {
        return new LargeVarcharRow[]{largeVarchar("10:00", 'p', 20, "p1"), largeVarchar("12:00", 'B', LARGE_VARCHAR_16M + 1, "0123456789"), largeVarchar("14:00", 'q', 20, "p2")};
    }

    private static String largeVarcharExpected(boolean dedup, LargeVarcharRow[]... transactions) throws Exception {
        final ObjList<LargeVarcharRow> rows = new ObjList<>();
        for (LargeVarcharRow[] transaction : transactions) {
            for (LargeVarcharRow r : transaction) {
                if (dedup) {
                    for (int i = rows.size() - 1; i > -1; i--) {
                        if (rows.getQuick(i).ts.equals(r.ts)) {
                            rows.remove(i);
                        }
                    }
                }
                rows.add(r);
            }
        }
        rows.sort(Comparator.comparing(LargeVarcharRow::ts));
        final StringBuilder sb = new StringBuilder("ts\tlen\th\n");
        final MessageDigest md5 = MessageDigest.getInstance("MD5");
        for (int i = 0, n = rows.size(); i < n; i++) {
            final LargeVarcharRow r = rows.getQuick(i);
            sb.append("2024-01-01T").append(r.ts).append(":00.000000Z\t").append(r.size).append('\t');
            for (byte b : md5.digest(r.value().getBytes(StandardCharsets.US_ASCII))) {
                sb.append(String.format("%02x", b));
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static String largeVarcharValues(LargeVarcharRow[] rows) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < rows.length; i++) {
            final LargeVarcharRow r = rows[i];
            sb.append(i > 0 ? ", " : "")
                    .append("('2024-01-01T").append(r.ts).append(":00.000000Z', rpad('")
                    .append(r.prefix).append("', ").append(r.size).append(", '").append(r.fill).append("')::varchar)");
        }
        return sb.toString();
    }

    private void runApplyOnce(TableToken token) {
        var control = engine.getTableSequencerAPI().getTxnTracker(token).getMemPressureControl();
        control.setMaxBlockRowCount(1);

        try (ApplyWal2TableJob walApplyJob = createWalApplyJob(engine)) {
            walApplyJob.run();
        }
    }

    private void testConvertToFromWalWithLagSet0(boolean negativeLagChecksum) throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1_000_000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            drainWalQueue();

            TableToken tt = engine.verifyTableName(tableName);
            try (TxWriter tw = new TxWriter(engine.getConfiguration().getFilesFacade(), engine.getConfiguration())) {
                Path p = Path.getThreadLocal(engine.getConfiguration().getDbRoot()).concat(tt).concat(TXN_FILE_NAME);
                tw.ofRW(p.$());
                tw.setLagTxnCount(1);
                tw.setLagRowCount(1000);
                tw.setLagMinTimestamp(1_000_000L);
                tw.setLagMaxTimestamp(100_000_000L);
                tw.commit(new ObjList<>());
            }

            execute("alter table " + tableName + " set type bypass wal");
            engine.releaseInactive();
            engine.load();

            try (TxWriter tw = new TxWriter(engine.getConfiguration().getFilesFacade(), engine.getConfiguration())) {
                Path p = Path.getThreadLocal(engine.getConfiguration().getDbRoot()).concat(tt).concat(TXN_FILE_NAME);
                tw.ofRW(p.$());
                Assert.assertEquals(0, tw.getLagRowCount());
                Assert.assertEquals(0, tw.getLagTxnCount());
                Assert.assertEquals(Long.MAX_VALUE, tw.getLagMinTimestamp());
                Assert.assertEquals(Long.MIN_VALUE, tw.getLagMaxTimestamp());
                // Mess again

                tw.setLagTxnCount(1);
                tw.setLagRowCount(1000);
                tw.setLagMinTimestamp(1_000_000L);
                tw.setLagMaxTimestamp(100_000_000L);
                if (negativeLagChecksum) {
                    // A table with many commits: the conversion resets the lag at a negative empty-lag checksum.
                    commitUntilNegativeEmptyLagChecksum(tw);
                } else {
                    tw.commit(new ObjList<>());
                }
            }

            execute("alter table " + tableName + " set type wal", sqlExecutionContext);
            engine.releaseInactive();
            // The conversion runs at startup, where no transaction tracker is left from the table's first WAL life.
            engine.getTableSequencerAPI().purgeTxnTracker(tt.getDirName());
            engine.load();

            try (TxWriter tw = new TxWriter(engine.getConfiguration().getFilesFacade(), engine.getConfiguration())) {
                Path p = Path.getThreadLocal(engine.getConfiguration().getDbRoot()).concat(tt).concat(TXN_FILE_NAME);
                tw.ofRW(p.$());
                Assert.assertEquals(0, tw.getLagRowCount());
                Assert.assertEquals(0, tw.getLagTxnCount());
                Assert.assertEquals(Long.MAX_VALUE, tw.getLagMinTimestamp());
                Assert.assertEquals(Long.MIN_VALUE, tw.getLagMaxTimestamp());
                Assert.assertEquals(0, tw.getSeqTxn());
            }

            // The first WAL transaction after the conversion is applied, and the apply job goes idle.
            execute("insert into " + tableName + " values (2, '2022-02-24T01:00:00.000000Z')");
            drainWalQueueBounded();
            assertQuery(tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            2\t2022-02-24T01:00:00.000000Z
                            """);
            assertQuery("select suspended, writerTxn = sequencerTxn caught_up from wal_tables() where name = '" + tableName + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\tcaught_up\nfalse\ttrue\n");
        });
    }

    private void testCreateDropRestartRestart0() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            execute("create table " + tableName + "2 as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            TableToken sysTableName1 = engine.verifyTableName(tableName);
            TableToken sysTableName2 = engine.verifyTableName(tableName + "2");

            // Fully delete table2
            execute("drop table " + tableName + "2");
            engine.releaseInactive();
            drainWalQueue();
            drainPurgeJob();
            checkTableFilesExist(sysTableName2, "2022-02-24", "sym.d", false);

            // Mark table1 as deleted
            execute("drop table " + tableName);

            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " rnd_symbol('AB', 'BC', 'CD') sym, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(1)" +
                    ") timestamp(ts) partition by DAY WAL"
            );

            engine.reloadTableNames();
            engine.reloadTableNames();
            engine.reloadTableNames();
            engine.reloadTableNames();
            engine.reloadTableNames();

            engine.releaseInactive();

            drainWalQueue();
            drainPurgeJob();

            checkTableFilesExist(sysTableName1, "2022-02-24", "sym.d", false);
        });
    }

    // The first purge of the dropped table fails to remove fileName, a file in the table directory, as Windows does on
    // a file still open, and goes on to delete the partitions. The retries must not open a writer over the half-deleted
    // table: _txn still counts the rows of the deleted VARCHAR column files. Such a writer fails sooner, on the deleted
    // symbol files, when the table has SYMBOL columns, so only the symbol file case, hasSymbols, creates them.
    private void testDropRetriedWhenFileLocked(final String fileName, boolean hasSymbols) throws Exception {
        // a merge-append table keeps the last partition's columns closed, so a writer open would not map them
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        AtomicBoolean latch = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.endsWithAscii(name, fileName) && latch.get()) {
                    return false;
                }
                return super.removeQuiet(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    (hasSymbols ? " rnd_symbol('AB', 'BC', 'CD') sym, rnd_symbol('DE', null, 'EF', 'FG') sym2, " : "") +
                    " rnd_varchar(1, 40, 1) v, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(6)" +
                    ") timestamp(ts) partition by DAY WAL"
            );
            drainWalQueue();

            TableToken tableToken = engine.verifyTableName(tableName);
            execute("drop table " + tableName);

            latch.set(true);
            drainWalQueue();
            Path path = Path.PATH.get().of(configuration.getDbRoot()).concat(tableToken).concat(fileName);
            Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
            path.of(configuration.getDbRoot()).concat(tableToken).concat("2022-02-24").concat("v.d");
            Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

            latch.set(false);
            if (Os.type == Os.WINDOWS) {
                // Release WAL writers
                engine.releaseInactive();
            }
            drainWalQueue();

            checkTableFilesExist(tableToken, "2022-02-24", "x.d", false);
            checkTableFilesExist(tableToken, "2022-02-24", "v.d", false);
            checkWalFilesRemoved(tableToken);
            assertQuery(tableName).fails(0, "does not exist");
        });
    }

    private void testInsertAsSelectBatched(boolean hasTimestampClause) throws Exception {
        var destTableCreateAttr = hasTimestampClause ? "timestamp (timestamp) PARTITION BY DAY WAL DEDUP UPSERT KEYS(timestamp, nuuid)" : "";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"nhs\" (\n" +
                    "  nuuid SYMBOL capacity 256 CACHE index capacity 256,\n" +
                    "  lns LONG,\n" +
                    "  hst STRING,\n" +
                    "  slt LONG,\n" +
                    "  ise BOOLEAN,\n" +
                    "  vvv STRING,\n" +
                    "  cut DOUBLE,\n" +
                    "  mup DOUBLE,\n" +
                    "  mub DOUBLE,\n" +
                    "  nrb DOUBLE,\n" +
                    "  ntb DOUBLE,\n" +
                    "  dup DOUBLE,\n" +
                    "  timestamp TIMESTAMP\n" +
                    ") " + destTableCreateAttr + ";");

            execute("""
                    CREATE TABLE 'nhs2' (
                      nuuid SYMBOL capacity 256 CACHE,
                      lns LONG,
                      hst STRING,
                      slt LONG,
                      vvv STRING,
                      timestamp TIMESTAMP,
                      ise BOOLEAN
                    ) timestamp (timestamp) PARTITION BY DAY BYPASS WAL;""");

            execute("""
                    insert batch 100000 into nhs(nuuid, lns, hst, slt, ise, vvv, \s
                    timestamp)
                    select nuuid, lns, hst, slt, ise, vvv,\s
                    timestamp
                    from nhs2""");

            drainWalQueue();

            execute("insert into nhs2(nuuid, lns, hst, slt, ise, vvv, timestamp)\n" +
                    "values('asdf', 123, 'asdff', 222, true, '1.2.3', 12321312321L)");

            execute("""
                    insert batch 100000 into nhs(nuuid, lns, hst, slt, ise, vvv, \s
                    timestamp)
                    select nuuid, lns, hst, slt, ise, vvv,\s
                    timestamp
                    from nhs2""");

            drainWalQueue();

            var a = assertQuery("nhs")
                    .noLeakCheck()
                    .expectSize();

            if (hasTimestampClause) {
                a.timestamp("timestamp");
            }
            a.returns("""
                    nuuid\tlns\thst\tslt\tise\tvvv\tcut\tmup\tmub\tnrb\tntb\tdup\ttimestamp
                    asdf\t123\tasdff\t222\ttrue\t1.2.3\tnull\tnull\tnull\tnull\tnull\tnull\t1970-01-01T03:25:21.312321Z
                    """
            );
        });
    }

    private void testWalBlockApplyInOrderBackfillWideTimestampRange(
            String timestampType,
            long backfillLo,
            long tsStep,
            int rowsPerTxn,
            long rowStep,
            long existingTs,
            String expectedSummary
    ) throws Exception {
        // A backlog of txns from one WAL segment, each later than the previous, all
        // earlier than the table max timestamp. TableWriter applies such a block
        // without the O3 sort, so the whole backlog applies as one block: one table commit.
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            // A negative quota gives ApplyWal2TableJob a one-day time limit, so a slow
            // run cannot cut the lookahead pre-read or the apply loop short and split
            // the backlog across commits
            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, -1);
            final int txnCount = 300;
            execute("CREATE TABLE t (v LONG, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY MONTH WAL");
            final TableToken tableToken = engine.verifyTableName("t");

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                TableWriter.Row row = walWriter.newRow(existingTs);
                row.putLong(0, 1000);
                row.append();
                walWriter.commit();
            }
            drainWalQueue();
            final long txnBefore = getTableTxn(tableToken);

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                for (int i = 0; i < txnCount; i++) {
                    for (int j = 0; j < rowsPerTxn; j++) {
                        TableWriter.Row row = walWriter.newRow(backfillLo + i * tsStep + j * rowStep);
                        row.putLong(0, i);
                        row.append();
                    }
                    walWriter.commit();
                }
            }
            drainWalQueue();

            Assert.assertFalse(
                    "WAL block apply failed and suspended the table",
                    engine.getTableSequencerAPI().isSuspended(tableToken)
            );
            Assert.assertEquals("table commits to apply the backlog", 1, getTableTxn(tableToken) - txnBefore);
            assertQuery("SELECT count(), min(ts), max(ts), sum(v) FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\tsum\n" + expectedSummary);
        });
    }

    private void testWalBlockApplyManySmallTxnsWideTimestampRange(
            String timestampType,
            long lateTs,
            long newTs,
            long tsStep,
            String expectedSummary
    ) throws Exception {
        // Reproduces https://github.com/questdb/questdb/issues/7989
        // A backlog of tiny O3 transactions with a wide timestamp spread used to
        // build a WAL block whose radix sort key (timestamp offset + txn index)
        // did not fit 64 bits. The sort failed with
        // error_sort_timestamp_txn_range_overflow and TableWriter fell back to
        // 1-by-1 apply. The test disables that fallback, so a block apply
        // failure suspends the table instead of being silently retried.
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
            final int txnCount = 300;
            execute("CREATE TABLE t (v LONG, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("t");

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                for (int i = 0; i < txnCount; i++) {
                    // alternate between fresh rows and late rows
                    long ts = ((i & 1) == 0 ? newTs : lateTs) + i * tsStep;
                    TableWriter.Row row = walWriter.newRow(ts);
                    row.putLong(0, i);
                    row.append();
                    walWriter.commit();
                }
            }

            drainWalQueue();

            Assert.assertFalse(
                    "WAL block apply failed and suspended the table",
                    engine.getTableSequencerAPI().isSuspended(tableToken)
            );
            assertQuery("SELECT count(), min(ts), max(ts), sum(v) FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\tsum\n" + expectedSummary);
        });
    }

    private record LargeVarcharRow(String ts, char fill, int size, String prefix) {
        String value() {
            return prefix + String.valueOf(fill).repeat(size - prefix.length());
        }
    }
}
