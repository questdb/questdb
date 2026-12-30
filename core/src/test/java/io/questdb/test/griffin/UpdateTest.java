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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.mp.SCSequence;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;

public class UpdateTest extends AbstractCairoTest {
    private static final long DEFAULT_CIRCUIT_BREAKER_TIMEOUT = 300_000L;
    protected final SCSequence eventSubSequence = new SCSequence();
    private final boolean walEnabled;

    public UpdateTest() {
        this.walEnabled = TestUtils.isWal();
    }

    @Override
    @Before
    public void setUp() {
        circuitBreaker = new NetworkSqlExecutionCircuitBreaker(engine,
                new DefaultSqlExecutionCircuitBreakerConfiguration() {
                    @Override
                    public boolean checkConnection() {
                        return false;
                    }
                }
        ) {
        };
        circuitBreaker.setTimeout(DEFAULT_CIRCUIT_BREAKER_TIMEOUT);
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
        super.setUp();
    }

    @Test
    public void testInsertAfterFailedUpdate() throws Exception {
        testInsertAfterFailed(false);
    }

    @Test
    public void testInsertAfterFailedUpdateWriterReopened() throws Exception {
        testInsertAfterFailed(true);
    }

    @Test
    public void testInsertAfterUpdate() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 1000000) ts," +
                            " cast(x as int) v," +
                            " cast(x as int) x," +
                            " cast(x as int) z" +
                            " from long_sequence(5))" +
                            " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : "")
            );

            update("UPDATE up SET x = 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t1\t1\t1
                            1970-01-01T00:00:01.000000Z\t2\t1\t2
                            1970-01-01T00:00:02.000000Z\t3\t1\t3
                            1970-01-01T00:00:03.000000Z\t4\t1\t4
                            1970-01-01T00:00:04.000000Z\t5\t1\t5
                            """);

            update("UPDATE up SET z = 2");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t1\t1\t2
                            1970-01-01T00:00:01.000000Z\t2\t1\t2
                            1970-01-01T00:00:02.000000Z\t3\t1\t2
                            1970-01-01T00:00:03.000000Z\t4\t1\t2
                            1970-01-01T00:00:04.000000Z\t5\t1\t2
                            """);

            update("UPDATE up SET v = 33");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t33\t1\t2
                            1970-01-01T00:00:01.000000Z\t33\t1\t2
                            1970-01-01T00:00:02.000000Z\t33\t1\t2
                            1970-01-01T00:00:03.000000Z\t33\t1\t2
                            1970-01-01T00:00:04.000000Z\t33\t1\t2
                            """);

            execute("INSERT INTO up VALUES('1970-01-01T00:00:05.000000Z', 10.0, 10.0, 10.0)");
            execute("INSERT INTO up VALUES('1970-01-01T00:00:06.000000Z', 100.0, 100.0, 100.0)");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t33\t1\t2
                            1970-01-01T00:00:01.000000Z\t33\t1\t2
                            1970-01-01T00:00:02.000000Z\t33\t1\t2
                            1970-01-01T00:00:03.000000Z\t33\t1\t2
                            1970-01-01T00:00:04.000000Z\t33\t1\t2
                            1970-01-01T00:00:05.000000Z\t10\t10\t10
                            1970-01-01T00:00:06.000000Z\t100\t100\t100
                            """);
        });
    }

    @Test
    public void testNoRowsUpdated() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 1000000) ts," +
                            " cast(x as int) v," +
                            " cast(x as int) x," +
                            " cast(x as int) z" +
                            " from long_sequence(5))" +
                            " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : "")
            );

            update("UPDATE up SET x = 1 WHERE x > 10");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t1\t1\t1
                            1970-01-01T00:00:01.000000Z\t2\t2\t2
                            1970-01-01T00:00:02.000000Z\t3\t3\t3
                            1970-01-01T00:00:03.000000Z\t4\t4\t4
                            1970-01-01T00:00:04.000000Z\t5\t5\t5
                            """);
        });
    }

    @Test
    public void testNoRowsUpdated_TrivialNotEqualsFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 1000000) ts," +
                            " cast(x as int) v," +
                            " cast(x as int) x," +
                            " cast(x as int) z" +
                            " from long_sequence(5))" +
                            " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : "")
            );

            update("UPDATE up SET x = 1 WHERE 1 != 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t1\t1\t1
                            1970-01-01T00:00:01.000000Z\t2\t2\t2
                            1970-01-01T00:00:02.000000Z\t3\t3\t3
                            1970-01-01T00:00:03.000000Z\t4\t4\t4
                            1970-01-01T00:00:04.000000Z\t5\t5\t5
                            """);
        });
    }

    @Test
    public void testResumeWalAppliesAllNullCaseUpdate() throws Exception {
        // The WAL keeps the UPDATE's SQL, and the apply job compiles it again when RESUME WAL applies
        // the transactions a suspension held back, here after a restart. A version whose all-NULL
        // CASE threw on read suspended the table again on every RESUME WAL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (ts TIMESTAMP, c INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO u VALUES ('2026-04-01T00:00:00.000000Z', 7), ('2026-04-01T00:01:00.000000Z', -7)");
            drainWalQueue();
            execute("ALTER TABLE u SUSPEND WAL");
            execute("UPDATE u SET c = CASE WHEN c > 0 THEN NULL END");
            execute("INSERT INTO u VALUES ('2026-04-01T00:02:00.000000Z', 8)");
            drainWalQueue();

            engine.releaseAllReaders();
            engine.releaseAllWriters();
            engine.releaseAllWalWriters();
            engine.releaseInactiveTableSequencers();
            engine.clear();

            execute("ALTER TABLE u RESUME WAL");
            drainWalQueue();
            assertQuery("SELECT ts, c FROM u")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tc
                            2026-04-01T00:00:00.000000Z\tnull
                            2026-04-01T00:01:00.000000Z\tnull
                            2026-04-01T00:02:00.000000Z\t8
                            """);
            assertQuery("SELECT suspended FROM wal_tables() WHERE name = 'u'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            suspended
                            false
                            """);
        });
    }

    @Test
    public void testStringToIPv4() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 1000000) ts," +
                            " cast(case when x = 1 then null else rnd_ipv4() end as string) as str," +
                            " cast(null as ipv4) as ip " +
                            " from long_sequence(5))" +
                            " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : "")
            );

            update("UPDATE up SET ip = str");

            String data = """
                    ts\tstr\tip
                    1970-01-01T00:00:00.000000Z\t\t
                    1970-01-01T00:00:01.000000Z\t187.139.150.80\t187.139.150.80
                    1970-01-01T00:00:02.000000Z\t18.206.96.238\t18.206.96.238
                    1970-01-01T00:00:03.000000Z\t92.80.211.65\t92.80.211.65
                    1970-01-01T00:00:04.000000Z\t212.159.205.29\t212.159.205.29
                    """;
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(data);

            update("UPDATE up set str = 'abc'");
            update("UPDATE up set str = ip");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(data);
        });
    }

    @Test
    public void testSymbolIndexCopyOnWrite() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)" +
                    "), index(symCol) timestamp(ts)" + (walEnabled ? " partition by DAY WAL" : ""));
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            try (RecordCursorFactory factory = select("up where symCol = 'WCP'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    update("update up set symCol = null");
                    // Index is updated
                    assertQuery("up where symCol = null")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("""
                                    symCol\tts\tx
                                    \t1970-01-01T00:00:00.000000Z\t1
                                    \t1970-01-01T00:00:01.000000Z\t2
                                    \t1970-01-01T00:00:02.000000Z\t3
                                    \t1970-01-01T00:00:03.000000Z\t4
                                    \t1970-01-01T00:00:04.000000Z\t5
                                    """);

                    // Old index is still working
                    assertCursor(
                            """
                                    symCol\tts\tx
                                    WCP\t1970-01-01T00:00:00.000000Z\t1
                                    WCP\t1970-01-01T00:00:01.000000Z\t2
                                    WCP\t1970-01-01T00:00:02.000000Z\t3
                                    """,
                            cursor,
                            factory.getMetadata(),
                            true
                    );
                }
            }
        });
    }

    @Test
    public void testSymbolIndexRebuiltOnAffectedPartitionsOnly() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public boolean removeQuiet(LPSZ name) {
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return false;
                    }
                    return super.removeQuiet(name);
                }
            };
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 60*60*1000000L) ts," +
                    " x" +
                    " from long_sequence(5)" +
                    "), index(symCol) timestamp(ts) Partition by hour" + (walEnabled ? " WAL" : ""));

            try (
                    RecordCursorFactory factory = select("up where symCol = 'WCP'");
                    RecordCursor ignored = factory.getCursor(sqlExecutionContext)
            ) {

                update("update up set symCol = null where ts >= '1970-01-01T03'");
                // Index is updated
                assertQuery("up")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                symCol\tts\tx
                                WCP\t1970-01-01T00:00:00.000000Z\t1
                                WCP\t1970-01-01T01:00:00.000000Z\t2
                                WCP\t1970-01-01T02:00:00.000000Z\t3
                                \t1970-01-01T03:00:00.000000Z\t4
                                \t1970-01-01T04:00:00.000000Z\t5
                                """);
            }
        });
    }

    @Test
    public void testSymbolIndexRebuiltOnColumnWithTopOverwrittenInO3() throws Exception {
        assertMemoryLeak(() -> {
            // Fill every second min from 00:00 to 02:30
            execute(
                    "create table symInd as" +
                            " (select " +
                            "timestamp_sequence(0, 2*60*1000000L) ts," +
                            " x" +
                            " from long_sequence(75)" +
                            ") timestamp(ts) Partition by hour" + (walEnabled ? " WAL" : "")
            );

            // Add indexed column in last partition
            execute("alter table symInd add column sym_index symbol index");

            // More data in order
            execute(
                    "insert into symInd " +
                            " select " +
                            " timestamp_sequence('1970-01-01T02:30', 60*1000000L) ts," +
                            " x," +
                            " cast(x as symbol)" +
                            " from long_sequence(45)"
            );

            // O3 data in the first partition
            execute(
                    "insert into symInd " +
                            " select " +
                            " timestamp_sequence(1, 2 * 60*1000000L) ts," +
                            " x," +
                            " cast(x as symbol)" +
                            " from long_sequence(20)"
            );

            // Update column to itself. Should rebuild whole index
            update("update symInd set sym_index = sym_index");

            assertQuery("select count(), min(ts), max(ts) from symInd where sym_index = null")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            75\t1970-01-01T00:00:00.000000Z\t1970-01-01T02:28:00.000000Z
                            """);

            for (int i = 0; i < 60; i += 10) {
                // Index is updated
                assertSqlCursors(
                        "symInd where (sym_index || '') = '" + i + "'",
                        "symInd where sym_index = '" + i + "'"
                );
            }
        });
    }

    @Test
    public void testSymbolReplaceDistinctQueryIndexed() throws Exception {
        testSymbolsReplacedDistinct(true);
    }

    @Test
    public void testSymbolReplaceDistinctQueryNotIndexed() throws Exception {
        testSymbolsReplacedDistinct(false);
    }

    @Test
    public void testSymbolsIndexed_UpdateNull() throws Exception {
        testSymbols_UpdateNull(true);
    }

    @Test
    public void testSymbolsIndexed_UpdateWithExistingValue() throws Exception {
        testSymbol_UpdateWithExistingValue(true);
    }

    @Test
    public void testSymbolsIndexed_UpdateWithNewValue() throws Exception {
        testSymbols_UpdateWithNewValue(true);
    }

    @Test
    public void testSymbolsRolledBackOnFailedUpdate() throws Exception {
        //this test makes sense for non-WAL tables only, WAL tables behave differently
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, "s1.d.1") && Utf8s.containsAscii(name, "1970-01-03")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRW(name, opts);
                }
            };
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 24*60*60*1000000L) ts," +
                            " cast(x as int) v," +
                            " cast('a' as SYMBOL) s1, " +
                            " cast('b' as SYMBOL) s2 " +
                            " from long_sequence(5))" +
                            " ,index(s1) timestamp(ts) partition by DAY"
            );

            try (TableWriter writer = getWriter("up")) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    CompiledQuery cq = compiler.compile("UPDATE up SET s1 = '11', s2 = '22'", sqlExecutionContext);
                    Assert.assertEquals(CompiledQuery.UPDATE, cq.getType());
                    try (OperationFuture fut = cq.execute(eventSubSequence)) {
                        writer.tick();
                        fut.await();
                    }
                    Assert.fail();
                } catch (SqlException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "could not open read-write");
                }

                try (TableReader reader = getReader("up")) {
                    Assert.assertEquals(1, reader.getSymbolMapReader(2).getSymbolCount());
                    Assert.assertEquals(1, reader.getSymbolMapReader(3).getSymbolCount());
                }

                try (TxReader txReader = new TxReader(ff)) {
                    TableToken tableToken = engine.verifyTableName("up");
                    txReader.ofRO(
                            Path.getThreadLocal(configuration.getDbRoot()).concat(tableToken).concat(TXN_FILE_NAME).$(),
                            writer.getMetadata().getTimestampType(),
                            PartitionBy.DAY
                    );
                    txReader.unsafeLoadAll();
                    Assert.assertEquals(1, txReader.unsafeReadSymbolTransientCount(0));
                    Assert.assertEquals(1, txReader.unsafeReadSymbolTransientCount(1));
                }
            }
        });
    }

    @Test
    public void testSymbols_UpdateNull() throws Exception {
        testSymbols_UpdateNull(false);
    }

    @Test
    public void testSymbols_UpdateWithExistingValue() throws Exception {
        testSymbol_UpdateWithExistingValue(false);
    }

    @Test
    public void testSymbols_UpdateWithNewValue() throws Exception {
        testSymbols_UpdateWithNewValue(false);
    }

    @Test
    public void testUpdate2ColumnsWith2TableJoinInWithClause() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            createTablesToJoin("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " rnd_symbol('a', 'b', null) s," +
                    " x," +
                    " x + 1 as y" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            update(
                    "WITH jn AS (select down1.y + down2.y AS sm, down1.s, down2.y FROM down1 JOIN down2 ON down1.s = down2.s)" +
                            "UPDATE up SET x = sm, y = jn.y" +
                            " FROM jn " +
                            " WHERE up.s = jn.s"
            );

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ts\tx\ty
                            1970-01-01T00:00:00.000000Z\ta\t101\t100
                            1970-01-01T00:00:01.000000Z\ta\t101\t100
                            1970-01-01T00:00:02.000000Z\tb\t303\t300
                            1970-01-01T00:00:03.000000Z\t\t505\t500
                            1970-01-01T00:00:04.000000Z\t\t505\t500
                            """);
        });
    }

    @Test
    public void testUpdateAddedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table testUpdateAddedColumn as" +
                            " (select timestamp_sequence(0, 6*60*60*1000000L) ts," +
                            " cast(x - 1 as int) x" +
                            " from long_sequence(10))" +
                            " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : "")
            );

            // Bump table version
            execute("alter table testUpdateAddedColumn add column y long", sqlExecutionContext);
            update("UPDATE testUpdateAddedColumn SET y = x + 1 WHERE ts between '1970-01-01T12' and '1970-01-02T12'");

            assertQuery("testUpdateAddedColumn")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t0\tnull
                            1970-01-01T06:00:00.000000Z\t1\tnull
                            1970-01-01T12:00:00.000000Z\t2\t3
                            1970-01-01T18:00:00.000000Z\t3\t4
                            1970-01-02T00:00:00.000000Z\t4\t5
                            1970-01-02T06:00:00.000000Z\t5\t6
                            1970-01-02T12:00:00.000000Z\t6\t7
                            1970-01-02T18:00:00.000000Z\t7\tnull
                            1970-01-03T00:00:00.000000Z\t8\tnull
                            1970-01-03T06:00:00.000000Z\t9\tnull
                            """);

            execute("alter table testUpdateAddedColumn drop column y");
            execute("alter table testUpdateAddedColumn add column y int");
            update("UPDATE testUpdateAddedColumn SET y = COALESCE(y, x + 2) WHERE x%2 = 0");

            assertQuery("testUpdateAddedColumn")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t0\t2
                            1970-01-01T06:00:00.000000Z\t1\tnull
                            1970-01-01T12:00:00.000000Z\t2\t4
                            1970-01-01T18:00:00.000000Z\t3\tnull
                            1970-01-02T00:00:00.000000Z\t4\t6
                            1970-01-02T06:00:00.000000Z\t5\tnull
                            1970-01-02T12:00:00.000000Z\t6\t8
                            1970-01-02T18:00:00.000000Z\t7\tnull
                            1970-01-03T00:00:00.000000Z\t8\t10
                            1970-01-03T06:00:00.000000Z\t9\tnull
                            """);

            execute("alter table testUpdateAddedColumn drop column x");
            update("UPDATE testUpdateAddedColumn SET y = COALESCE(y, 1)");

            assertQuery("testUpdateAddedColumn")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ty
                            1970-01-01T00:00:00.000000Z\t2
                            1970-01-01T06:00:00.000000Z\t1
                            1970-01-01T12:00:00.000000Z\t4
                            1970-01-01T18:00:00.000000Z\t1
                            1970-01-02T00:00:00.000000Z\t6
                            1970-01-02T06:00:00.000000Z\t1
                            1970-01-02T12:00:00.000000Z\t8
                            1970-01-02T18:00:00.000000Z\t1
                            1970-01-03T00:00:00.000000Z\t10
                            1970-01-03T06:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testUpdateAllowedOnWalTableWithParquetPartitionWhenConfigured() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO up VALUES ('2024-01-01T00:00:00', 1), ('2024-01-02T00:00:00', 2)");
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // No compile-time rejection: an UPDATE restricted to native partitions applies.
            update("UPDATE up SET x = 10 WHERE ts = '2024-01-02T00:00:00'");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("up");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));

            // An UPDATE reaching the parquet partition is accepted, and converts the partition back to native when
            // applied, as an instance that holds it native updates it.
            update("UPDATE up SET x = 20");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            try (TableReader reader = getReader(tableToken)) {
                Assert.assertFalse("the update must convert the partition back to native", reader.getTxFile().isPartitionParquet(0));
            }
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t20
                            2024-01-02T00:00:00.000000Z\t20
                            """);
        });
    }

    @Test
    public void testUpdateBeforeTrailingParquetSkipsPreScanForBoundedInterval() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger p0ReadOpens = new AtomicInteger();
        final AtomicInteger p1ParquetOpens = new AtomicInteger();
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (counting.get()) {
                        if (Utf8s.containsAscii(name, "2024-01-02") && Utf8s.endsWithAscii(name, "data.parquet")) {
                            p1ParquetOpens.incrementAndGet();
                        } else if (Utf8s.containsAscii(name, "2024-01-01") && Utf8s.containsAscii(name, "x.d")) {
                            p0ReadOpens.incrementAndGet();
                        }
                    }
                    return super.openRO(name);
                }
            };
            execute("CREATE TABLE up (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO up VALUES ('2024-01-01T00:00:00', 1), ('2024-01-01T01:00:00', 2), ('2024-01-02T00:00:00', 3)");
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();

            // Close readers so openRO counts reflect the UPDATE pass itself.
            engine.releaseInactive();
            counting.set(true);
            try {
                update("UPDATE up SET x = 10 WHERE ts IN '2024-01-01' AND x = 1");
                drainWalQueue();
            } finally {
                counting.set(false);
            }

            Assert.assertEquals("bounded interval ending before P1 must never open P1", 0, p1ParquetOpens.get());
            // 1 open by TableReader for the single write pass + 1 open by UpdateOperatorImpl srcColumns (not 2x reader scans).
            Assert.assertTrue("bounded interval must not double-scan P0, got " + p0ReadOpens.get(), p0ReadOpens.get() <= 2);
            final TableToken tt = engine.verifyTableName("up");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(0));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(1));
            }
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t10
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-02T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testUpdateBeforeTrailingParquetCapsPass2AtPreScanLastRowId() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger p1ParquetOpens = new AtomicInteger();
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (counting.get() && Utf8s.containsAscii(name, "2024-01-02") && Utf8s.endsWithAscii(name, "data.parquet")) {
                        p1ParquetOpens.incrementAndGet();
                    }
                    return super.openRO(name);
                }
            };
            execute("CREATE TABLE up (ts TIMESTAMP, x INT, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO up VALUES ('2024-01-01T00:00:00', 1, 'p0_only'), ('2024-01-01T01:00:00', 2, 'other'), ('2024-01-02T00:00:00', 3, 'p1_only')");
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();

            engine.releaseInactive();
            counting.set(true);
            try {
                update("UPDATE up SET x = 99 WHERE tag = 'p0_only'");
                drainWalQueue();
            } finally {
                counting.set(false);
            }

            Assert.assertEquals("Pass 2 must stop at Pass 1's lastRowId and not reopen trailing Parquet P1", 1, p1ParquetOpens.get());
            final TableToken tt = engine.verifyTableName("up");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(0));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(1));
            }
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ttag
                            2024-01-01T00:00:00.000000Z\t99\tp0_only
                            2024-01-01T01:00:00.000000Z\t2\tother
                            2024-01-02T00:00:00.000000Z\t3\tp1_only
                            """);
        });
    }

    @Test
    public void testUpdateBeforeTrailingParquetCapsPass2ForNowSetAndIndexedSymbolFilters() throws Exception {
        // D2: SET expressions (e.g. now()) do not affect row selection, and indexed SYMBOL filters
        // with deterministic keys are deterministic; Pass 2 must stop at preScanLastRowId rather than
        // re-opening/re-decoding trailing Parquet partitions.
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger p1ParquetOpens = new AtomicInteger();
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (counting.get() && Utf8s.containsAscii(name, "2024-01-02") && Utf8s.endsWithAscii(name, "data.parquet")) {
                        p1ParquetOpens.incrementAndGet();
                    }
                    return super.openRO(name);
                }
            };
            execute("CREATE TABLE up_idx (ts TIMESTAMP, x INT, updated_at TIMESTAMP, sym SYMBOL INDEX, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO up_idx VALUES
                        ('2024-01-01T00:00:00', 1, NULL, 'p0_a', 'p0_only'),
                        ('2024-01-01T01:00:00', 2, NULL, 'p0_b', 'other'),
                        ('2024-01-02T00:00:00', 3, NULL, 'p1_only', 'p1_only')
                    """);
            execute("ALTER TABLE up_idx CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();

            // Verify selection factories report determinism accurately: deterministic indexed SYMBOL
            // filters report false, while non-deterministic indexed keys remain fail-safe true.
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (RecordCursorFactory eqFactory = compiler.compile("SELECT * FROM up_idx WHERE sym = 'p0_a'", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertFalse("deterministic single indexed SYMBOL filter must be deterministic", eqFactory.isNonDeterministic());
                }
                try (RecordCursorFactory inFactory = compiler.compile("SELECT * FROM up_idx WHERE sym IN ('p0_a', 'p0_b')", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertFalse("deterministic indexed SYMBOL IN filter must be deterministic", inFactory.isNonDeterministic());
                }
                try (RecordCursorFactory rndFactory = compiler.compile("SELECT * FROM up_idx WHERE sym = rnd_symbol('p0_a', 'p0_b')", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue("non-deterministic indexed SYMBOL filter must stay non-deterministic", rndFactory.isNonDeterministic());
                }
                try (RecordCursorFactory rndEqFilteredFactory = compiler.compile("SELECT * FROM up_idx WHERE sym = 'p0_a' AND rnd_double() > 0.5", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue("non-deterministic residual filter on indexed SYMBOL scan must stay non-deterministic", rndEqFilteredFactory.isNonDeterministic());
                }
                try (RecordCursorFactory rndInFactory = compiler.compile("SELECT * FROM up_idx WHERE sym IN ('p0_a', 'p0_b') AND rnd_double() > 0.5", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue("non-deterministic residual filter on indexed SYMBOL IN must stay non-deterministic", rndInFactory.isNonDeterministic());
                }
            }

            // 1. Non-deterministic SET (now()) with deterministic WHERE caps Pass 2.
            engine.releaseInactive();
            p1ParquetOpens.set(0);
            counting.set(true);
            try {
                update("UPDATE up_idx SET updated_at = now() WHERE tag = 'p0_only'");
                drainWalQueue();
            } finally {
                counting.set(false);
            }
            Assert.assertEquals("SET now() with deterministic WHERE must cap Pass 2", 1, p1ParquetOpens.get());

            // 2. Deterministic indexed SYMBOL equality filter caps Pass 2.
            engine.releaseInactive();
            p1ParquetOpens.set(0);
            counting.set(true);
            try {
                update("UPDATE up_idx SET x = 10 WHERE sym = 'p0_a'");
                drainWalQueue();
            } finally {
                counting.set(false);
            }
            Assert.assertEquals("deterministic indexed SYMBOL equality must cap Pass 2", 1, p1ParquetOpens.get());

            // 3. Deterministic indexed SYMBOL IN filter (FilterOnValuesRecordCursorFactory) caps Pass 2.
            engine.releaseInactive();
            p1ParquetOpens.set(0);
            counting.set(true);
            try {
                update("UPDATE up_idx SET x = 20 WHERE sym IN ('p0_a', 'p0_b')");
                drainWalQueue();
            } finally {
                counting.set(false);
            }
            Assert.assertEquals("deterministic indexed SYMBOL IN filter must cap Pass 2", 1, p1ParquetOpens.get());

            final TableToken tt = engine.verifyTableName("up_idx");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(0));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(1));
            }
            assertQuery("SELECT ts, x, updated_at IS NOT NULL AS has_updated, sym, tag FROM up_idx")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\thas_updated\tsym\ttag
                            2024-01-01T00:00:00.000000Z\t20\ttrue\tp0_a\tp0_only
                            2024-01-01T01:00:00.000000Z\t20\tfalse\tp0_b\tother
                            2024-01-02T00:00:00.000000Z\t3\tfalse\tp1_only\tp1_only
                            """);
        });
    }

    @Test
    public void testUpdateAlternatingNativeParquetSkipsPreScanWhenBoundPrecedesTrailingParquet() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger p1ParquetOpens = new AtomicInteger();
        final AtomicInteger p2ReadOpens = new AtomicInteger();
        final AtomicInteger p3ParquetOpens = new AtomicInteger();
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (counting.get()) {
                        if (Utf8s.containsAscii(name, "2024-01-02") && Utf8s.endsWithAscii(name, "data.parquet")) {
                            p1ParquetOpens.incrementAndGet();
                        } else if (Utf8s.containsAscii(name, "2024-01-04") && Utf8s.endsWithAscii(name, "data.parquet")) {
                            p3ParquetOpens.incrementAndGet();
                        } else if (Utf8s.containsAscii(name, "2024-01-03") && Utf8s.containsAscii(name, "x.d")) {
                            p2ReadOpens.incrementAndGet();
                        }
                    }
                    return super.openRO(name);
                }
            };
            execute("CREATE TABLE up (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO up VALUES
                    ('2024-01-01T00:00:00', 1),
                    ('2024-01-02T00:00:00', 2),
                    ('2024-01-03T00:00:00', 3),
                    ('2024-01-03T01:00:00', 4),
                    ('2024-01-04T00:00:00', 5)
                    """);
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-02', '2024-01-04'");
            drainWalQueue();

            engine.releaseInactive();
            counting.set(true);
            try {
                update("UPDATE up SET x = 30 WHERE ts IN '2024-01-03' AND x = 3");
                drainWalQueue();
            } finally {
                counting.set(false);
            }

            Assert.assertEquals("P1 must not be opened", 0, p1ParquetOpens.get());
            Assert.assertEquals("P3 must not be opened", 0, p3ParquetOpens.get());
            // 1 open by TableReader for the single write pass + 1 open by UpdateOperatorImpl srcColumns (not 2x reader scans).
            Assert.assertTrue("bounded interval ending before P3 must not double-scan P2, got " + p2ReadOpens.get(), p2ReadOpens.get() <= 2);
            final TableToken tt = engine.verifyTableName("up");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(0));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(1));
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(2));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(3));
            }
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-03T00:00:00.000000Z\t30
                            2024-01-03T01:00:00.000000Z\t4
                            2024-01-04T00:00:00.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateFoundParquetCapsPass2AtPreScanLastRowId() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger trailingParquetOpens = new AtomicInteger();
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (counting.get()
                            && Utf8s.endsWithAscii(name, "data.parquet")
                            && (Utf8s.containsAscii(name, "2024-01-03")
                            || Utf8s.containsAscii(name, "2024-01-04")
                            || Utf8s.containsAscii(name, "2024-01-05"))) {
                        trailingParquetOpens.incrementAndGet();
                    }
                    return super.openRO(name);
                }
            };
            execute("CREATE TABLE up (ts TIMESTAMP, x INT, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO up VALUES
                    ('2024-01-01T00:00:00', 1, 'hit'),
                    ('2024-01-02T00:00:00', 2, 'hit'),
                    ('2024-01-03T00:00:00', 3, 'miss'),
                    ('2024-01-04T00:00:00', 4, 'miss'),
                    ('2024-01-05T00:00:00', 5, 'miss')
                    """);
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05'");
            drainWalQueue();

            engine.releaseInactive();
            counting.set(true);
            try {
                update("UPDATE up SET x = 99 WHERE tag = 'hit'");
                drainWalQueue();
            } finally {
                counting.set(false);
            }

            // Each of the 3 trailing untouched Parquet partitions (P2, P3, P4) is opened once in Pass 1
            // and must not be reopened in Pass 2 after P1 is converted back to native.
            Assert.assertEquals("Pass 2 must stop at Pass 1's lastRowId after converting P1", 3, trailingParquetOpens.get());
            final TableToken tt = engine.verifyTableName("up");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(0));
                Assert.assertFalse("matched P1 must be converted to native", reader.getTxFile().isPartitionParquet(1));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(2));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(3));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(4));
            }
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ttag
                            2024-01-01T00:00:00.000000Z\t99\thit
                            2024-01-02T00:00:00.000000Z\t99\thit
                            2024-01-03T00:00:00.000000Z\t3\tmiss
                            2024-01-04T00:00:00.000000Z\t4\tmiss
                            2024-01-05T00:00:00.000000Z\t5\tmiss
                            """);
        });
    }

    @Test
    public void testUpdateScalarSubqueryIntervalEvaluatesSubqueryOnceWhenBoundBeforeParquet() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger p1ParquetOpens = new AtomicInteger();
        final AtomicInteger evTsOpens = new AtomicInteger();
        final AtomicInteger readerGets = new AtomicInteger();
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (counting.get()) {
                        if (Utf8s.containsAscii(name, "2024-01-02") && Utf8s.endsWithAscii(name, "data.parquet")) {
                            p1ParquetOpens.incrementAndGet();
                        } else if (Utf8s.containsAscii(name, "2024-01-01") && Utf8s.containsAscii(name, "ev_ts.d")) {
                            evTsOpens.incrementAndGet();
                        }
                    }
                    return super.openRO(name);
                }
            };
            execute("CREATE TABLE up (ts TIMESTAMP, ev_ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO up VALUES
                    ('2024-01-01T00:00:00', '2024-01-01T01:00:00', 1),
                    ('2024-01-01T01:00:00', '2024-01-01T01:00:00', 2),
                    ('2024-01-02T00:00:00', '2024-01-02T00:00:00', 3)
                    """);
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();

            // Sequence the WAL UPDATE before enabling counters so counts measure WAL apply execution only.
            update("UPDATE up SET x = 10 WHERE ts <= (SELECT max(ev_ts) FROM up WHERE ts IN '2024-01-01')");
            engine.releaseInactive();
            final PoolListener previousListener = engine.getPoolListener();
            engine.setPoolListener((factoryType, thread, token, event, segment, position) -> {
                if (counting.get()
                        && factoryType == PoolListener.SRC_READER
                        && event == PoolListener.EV_GET
                        && token != null
                        && "up".equals(token.getTableName())) {
                    readerGets.incrementAndGet();
                }
            });
            try {
                counting.set(true);
                drainWalQueue();
            } finally {
                counting.set(false);
                engine.setPoolListener(previousListener);
            }

            Assert.assertEquals("bounded subquery ending before P1 must never open P1", 0, p1ParquetOpens.get());
            Assert.assertEquals("scalar subquery column must be opened once", 1, evTsOpens.get());
            // Outer cursor + 1 scalar subquery evaluation = 2 reader acquisitions (no pre-cursor re-evaluation).
            Assert.assertEquals("scalar subquery must be evaluated once", 2, readerGets.get());
            final TableToken tt = engine.verifyTableName("up");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(0));
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(1));
            }
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tev_ts\tx
                            2024-01-01T00:00:00.000000Z\t2024-01-01T01:00:00.000000Z\t10
                            2024-01-01T01:00:00.000000Z\t2024-01-01T01:00:00.000000Z\t10
                            2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testUpdateWalSubqueryRndIntervalMatchesNativeAndParquet() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up_native (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE up_parquet (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String seedData = """
                    ('2024-01-01T00:00:00', 1, 10),
                    ('2024-01-01T01:00:00', 2, 20),
                    ('2024-01-02T00:00:00', 3, 30),
                    ('2024-01-02T01:00:00', 4, 40)
                    """;
            execute("INSERT INTO up_native VALUES " + seedData);
            execute("INSERT INTO up_parquet VALUES " + seedData);
            execute("ALTER TABLE up_parquet CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();

            // 1. Nested random scalar subquery interval + random SET value across multiple pinned seeds.
            for (long seed = 1; seed <= 8; seed++) {
                sqlExecutionContext.getRandom().reset(seed, seed * 31L + 7L);
                update("UPDATE up_native SET v = rnd_int(0, 10000, 0) "
                        + "WHERE ts <= (SELECT ts FROM up_native WHERE k = (SELECT rnd_int(1, 4, 0) FROM up_native LIMIT 1) LIMIT 1)");
                sqlExecutionContext.getRandom().reset(seed, seed * 31L + 7L);
                update("UPDATE up_parquet SET v = rnd_int(0, 10000, 0) "
                        + "WHERE ts <= (SELECT ts FROM up_parquet WHERE k = (SELECT rnd_int(1, 4, 0) FROM up_parquet LIMIT 1) LIMIT 1)");
                drainWalQueue();

                // Re-convert P1 on up_parquet when updated so subsequent seeds also exercise the native+parquet layout.
                try (TableReader reader = getReader("up_parquet")) {
                    if (!reader.getTxFile().isPartitionParquet(1)) {
                        execute("ALTER TABLE up_parquet CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
                        drainWalQueue();
                    }
                }
            }

            // 2. Deterministic SET with nested random scalar subquery interval and direct random interval bound.
            sqlExecutionContext.getRandom().reset(1234L, 5678L);
            update("UPDATE up_native SET v = 999 "
                    + "WHERE ts <= (SELECT dateadd('h', 0, ts) FROM up_native WHERE k = (SELECT rnd_int(1, 4, 0) FROM up_native LIMIT 1) LIMIT 1)");
            sqlExecutionContext.getRandom().reset(1234L, 5678L);
            update("UPDATE up_parquet SET v = 999 "
                    + "WHERE ts <= (SELECT dateadd('h', 0, ts) FROM up_parquet WHERE k = (SELECT rnd_int(1, 4, 0) FROM up_parquet LIMIT 1) LIMIT 1)");
            drainWalQueue();

            try (TableReader reader = getReader("up_parquet")) {
                if (!reader.getTxFile().isPartitionParquet(1)) {
                    execute("ALTER TABLE up_parquet CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
                    drainWalQueue();
                }
            }

            sqlExecutionContext.getRandom().reset(4321L, 8765L);
            update("UPDATE up_native SET v = 777 "
                    + "WHERE ts <= dateadd('d', rnd_int(0, 1, 0), '2024-01-01T00:00:00')");
            sqlExecutionContext.getRandom().reset(4321L, 8765L);
            update("UPDATE up_parquet SET v = 777 "
                    + "WHERE ts <= dateadd('d', rnd_int(0, 1, 0), '2024-01-01T00:00:00')");
            drainWalQueue();

            sink.clear();
            engine.print("SELECT ts, k, v FROM up_native", sink, sqlExecutionContext);
            final String expected = sink.toString();
            assertQuery("SELECT ts, k, v FROM up_parquet")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
        });
    }

    @Test
    public void testUpdateWalRndSetAndWherePass2RollbackLeavesNoOrphanedFiles() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO up VALUES ('2024-01-01T00:00:00', 1), ('2024-01-02T00:00:00', 2)");
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();

            // Find a seed where Pass 1 (rnd_boolean() alone -> false) misses P1 while Pass 2
            // (rnd_long() on P0 followed by rnd_boolean() -> true) hits P1 and triggers Pass-2 rollback.
            long seed0 = 0;
            long seed1 = 0;
            for (long s = 1; s < 10_000; s++) {
                long s0 = s * 0x9E3779B97F4A7C15L;
                long s1 = (s + 1) * 0xBF58476D1CE4E5B9L;
                Rnd r1 = new Rnd(s0, s1);
                boolean pass1MatchesP1 = r1.nextBoolean();
                Rnd r2 = new Rnd(s0, s1);
                r2.nextLong(); // SET x = rnd_long() on P0
                boolean pass2MatchesP1 = r2.nextBoolean();
                if (!pass1MatchesP1 && pass2MatchesP1) {
                    seed0 = s0;
                    seed1 = s1;
                    break;
                }
            }
            Assert.assertNotEquals("must find divergent Rnd seed", 0L, seed0);

            sqlExecutionContext.getRandom().reset(seed0, seed1);
            execute("UPDATE up SET x = rnd_long() WHERE ts < '2024-01-02' OR (ts < '2024-01-03' AND rnd_boolean())");
            drainWalQueue();

            final TableToken tt = engine.verifyTableName("up");
            Assert.assertFalse("WAL table must not suspend on Pass-2 rollback", engine.getTableSequencerAPI().isSuspended(tt));

            final long p0NameTxn;
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse("P1 must be converted back to native", reader.getTxFile().isPartitionParquet(1));
                p0NameTxn = reader.getTxFile().getPartitionNameTxn(0);
            }

            // Verify P0 has no orphaned x.d.<T> files left from the rolled-back Pass 2.
            // Pass 2 wrote version 2 (unlinked on rollback), Pass 3 committed version 3 (x.d.3),
            // and the original committed x.d may still await ColumnPurgeJob.
            try (Path p0Path = new Path()) {
                p0Path.of(configuration.getDbRoot()).concat(tt);
                TableUtils.setPathForNativePartition(p0Path, ColumnType.TIMESTAMP, PartitionBy.DAY, MicrosTimestampDriver.floor("2024-01-01"), p0NameTxn);
                File dir = new File(p0Path.toString());
                String[] xFiles = dir.list((d, name) -> name.startsWith("x.d."));
                Assert.assertNotNull(xFiles);
                Assert.assertEquals("expected only the committed x.d.3 version in P0 (no orphaned x.d.2), found: " + java.util.Arrays.toString(xFiles), 1, xFiles.length);
            }

            // convertPartitionParquetToNativeForUpdate must skip an absent partition without throwing.
            try (TableWriter writer = getWriter(tt)) {
                writer.convertPartitionParquetToNativeForUpdate(MicrosTimestampDriver.floor("2099-01-01"));
            }
        });
    }

    @Test
    public void testUpdateNonWalPass2RollbackLeavesNoOrphansAndPreservesParquetTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean hookArmed = new AtomicBoolean();
            final AtomicBoolean insertedOther = new AtomicBoolean();
            final AtomicInteger p0WriteOpens = new AtomicInteger();
            final AtomicReference<Throwable> hookError = new AtomicReference<>();
            final AtomicReference<OperationFuture> queuedUpdateFuture = new AtomicReference<>();
            final SCSequence queuedSubSeq = new SCSequence();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (hookArmed.get()
                            && Utf8s.containsAscii(name, "2024-01-02")
                            && Utf8s.endsWithAscii(name, "data.parquet")
                            && insertedOther.compareAndSet(false, true)) {
                        // Pass 1 (pre-scan) is reading P1 after building its join over `other` (which only
                        // contains 2024-01-01). Commit a row for 2024-01-02 into `other` now so Pass 2's
                        // cursor sees P1 after already writing P0, triggering Pass-2 rollback.
                        try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine)) {
                            engine.execute("INSERT INTO other VALUES ('2024-01-02T00:00:00', 200)", ctx);
                        } catch (Throwable th) {
                            hookError.set(th);
                        }
                    }
                    return super.openRO(name);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    if (hookArmed.get() && Utf8s.containsAscii(name, "2024-01-01") && Utf8s.containsAscii(name, "x.d.")) {
                        if (p0WriteOpens.incrementAndGet() == 1) {
                            // Pass 2 just started writing P0. Enqueue a second UPDATE onto
                            // TableWriter.commandQueue to verify Pass-2 rollback does not drain
                            // commandQueue re-entrantly and clobber parquetPartitionTimestamps.
                            try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                                 SqlCompiler compiler = engine.getSqlCompiler()) {
                                CompiledQuery cq = compiler.compile("UPDATE up SET x = x + 1 WHERE ts = '2024-01-01T00:00:00'", ctx);
                                OperationFuture fut = cq.execute(queuedSubSeq);
                                queuedUpdateFuture.set(fut);
                            } catch (Throwable th) {
                                hookError.set(th);
                            }
                        }
                    }
                    return super.openRW(name, opts);
                }
            };

            execute("CREATE TABLE up (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // Include a 3rd partition so 2024-01-02 is non-active and CONVERT PARTITION TO PARQUET converts it.
            execute("INSERT INTO up VALUES ('2024-01-01T00:00:00', 1), ('2024-01-02T00:00:00', 2), ('2024-01-03T00:00:00', 3)");
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            final TableToken tt = engine.verifyTableName("up");
            // License P1 so non-WAL UPDATE converts it back to native on reach.
            try (TableWriter writer = getWriter(tt)) {
                Assert.assertTrue("fixture: P1 must be parquet", writer.getTxWriter().isPartitionParquet(1));
                writer.getTxWriter().setPartitionConversionLicensed(1, true);
                writer.commit();
            }

            execute("CREATE TABLE other (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO other VALUES ('2024-01-01T00:00:00', 100)");
            engine.releaseAllReaders();

            hookArmed.set(true);
            try {
                execute("UPDATE up SET x = o.v FROM other o WHERE up.ts = o.ts");
            } finally {
                hookArmed.set(false);
            }
            if (hookError.get() != null) {
                throw new AssertionError("hook failed", hookError.get());
            }

            // Drain the queued second UPDATE now that the first UPDATE has completed.
            try (OperationFuture fut = queuedUpdateFuture.get()) {
                Assert.assertNotNull("second UPDATE must have been queued", fut);
                try (TableWriter writer = getWriter(tt)) {
                    writer.tick();
                }
                fut.await(10 * Micros.SECOND_MILLIS);
            }

            // 1 open for rolled-back Pass 2 + 1 for Pass 3 + 1 for the queued second UPDATE drained on closeWriter
            // (with the bug, re-entrant drain clobbered parquetPartitionTimestamps and caused a 4th open).
            Assert.assertEquals("Pass-2 rollback must not clobber parquetPartitionTimestamps and force a Pass-3 rollback",
                    3, p0WriteOpens.get());

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t101
                            2024-01-02T00:00:00.000000Z\t200
                            2024-01-03T00:00:00.000000Z\t3
                            """);

            // P0 must have no orphaned x.d.<T> files from the rolled-back Pass 2.
            final long p0NameTxn;
            try (TableReader reader = getReader(tt)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(1));
                p0NameTxn = reader.getTxFile().getPartitionNameTxn(0);
            }
            try (Path p0Path = new Path()) {
                p0Path.of(configuration.getDbRoot()).concat(tt);
                TableUtils.setPathForNativePartition(p0Path, ColumnType.TIMESTAMP, PartitionBy.DAY, MicrosTimestampDriver.floor("2024-01-01"), p0NameTxn);
                File dir = new File(p0Path.toString());
                String[] xFiles = dir.list((d, name) -> name.startsWith("x.d"));
                Assert.assertNotNull(xFiles);
                Assert.assertEquals("expected only the single committed x.d file in P0, found: " + java.util.Arrays.toString(xFiles), 1, xFiles.length);
            }
        });
    }

    @Test
    public void testUpdateNonWalSubqueryBeforeLicensedParquetDoesNotCommitTornUpdate() throws Exception {
        // Subqueries compile through CursorFunction, which deliberately returns isNonDeterministic() == false
        // for materialized-view guards. UpdateOperatorImpl must not cap Pass 2 at preScanLastRowId when an
        // UPDATE contains a subquery or cursor function, otherwise an expanding subquery between Pass 1 and
        // Pass 2 commits a torn partial update matching neither snapshot.
        assertMemoryLeak(() -> {
            final AtomicBoolean hookArmed = new AtomicBoolean();
            final AtomicBoolean mutatedOther = new AtomicBoolean();
            final AtomicReference<Throwable> hookError = new AtomicReference<>();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (hookArmed.get()
                            && Utf8s.containsAscii(name, "2024-01-02")
                            && Utf8s.endsWithAscii(name, "data.parquet")
                            && mutatedOther.compareAndSet(false, true)) {
                        try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine)) {
                            engine.execute("INSERT INTO other VALUES (100)", ctx);
                            engine.execute("INSERT INTO other_sym VALUES ('b')", ctx);
                        } catch (Throwable th) {
                            hookError.set(th);
                        }
                    }
                    return super.openRO(name);
                }
            };

            // 1. Scalar subquery (x <= (SELECT max(v) FROM other)).
            execute("CREATE TABLE up_sub (ts TIMESTAMP, x LONG, tag SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO up_sub VALUES
                    ('2024-01-01T00:00:00', 5, 'b'),
                    ('2024-01-01T01:00:00', 2, 'a'),
                    ('2024-01-01T02:00:00', 10, 'b'),
                    ('2024-01-02T00:00:00', 20, 'b'),
                    ('2024-01-03T00:00:00', 30, 'c')
                    """);
            execute("ALTER TABLE up_sub CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            final TableToken subToken = engine.verifyTableName("up_sub");
            try (TableWriter writer = getWriter(subToken)) {
                writer.getTxWriter().setPartitionConversionLicensed(1, true);
                writer.commit();
            }

            execute("CREATE TABLE other (v LONG)");
            execute("INSERT INTO other VALUES (1)");
            execute("CREATE TABLE other_sym (s SYMBOL)");
            execute("INSERT INTO other_sym VALUES ('a')");
            engine.releaseAllReaders();

            hookArmed.set(true);
            try {
                execute("UPDATE up_sub SET x = 999 WHERE x = 2 OR x <= (SELECT max(v) FROM other)");
            } finally {
                hookArmed.set(false);
            }
            if (hookError.get() != null) {
                throw new AssertionError("hook failed", hookError.get());
            }

            // Pass 2 must see the full Pass-2 snapshot (all 5 rows updated, P1 converted to native), never torn.
            try (TableReader reader = getReader(subToken)) {
                Assert.assertFalse("P1 must be converted back to native", reader.getTxFile().isPartitionParquet(1));
            }
            assertQuery("SELECT ts, x FROM up_sub")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t999
                            2024-01-01T01:00:00.000000Z\t999
                            2024-01-01T02:00:00.000000Z\t999
                            2024-01-02T00:00:00.000000Z\t999
                            2024-01-03T00:00:00.000000Z\t999
                            """);

            // 2. SYMBOL IN (SELECT ...) subquery.
            execute("CREATE TABLE up_in (ts TIMESTAMP, x LONG, tag SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO up_in VALUES
                    ('2024-01-01T00:00:00', 5, 'b'),
                    ('2024-01-01T01:00:00', 2, 'a'),
                    ('2024-01-01T02:00:00', 10, 'b'),
                    ('2024-01-02T00:00:00', 20, 'b'),
                    ('2024-01-03T00:00:00', 30, 'c')
                    """);
            execute("ALTER TABLE up_in CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            execute("TRUNCATE TABLE other_sym");
            execute("INSERT INTO other_sym VALUES ('a')");
            final TableToken inToken = engine.verifyTableName("up_in");
            try (TableWriter writer = getWriter(inToken)) {
                writer.getTxWriter().setPartitionConversionLicensed(1, true);
                writer.commit();
            }
            engine.releaseAllReaders();

            mutatedOther.set(false);
            hookArmed.set(true);
            try {
                execute("UPDATE up_in SET x = 999 WHERE tag = 'a' OR tag IN (SELECT s FROM other_sym)");
            } finally {
                hookArmed.set(false);
            }
            if (hookError.get() != null) {
                throw new AssertionError("hook failed", hookError.get());
            }

            assertQuery("SELECT ts, x FROM up_in")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t999
                            2024-01-01T01:00:00.000000Z\t999
                            2024-01-01T02:00:00.000000Z\t999
                            2024-01-02T00:00:00.000000Z\t999
                            2024-01-03T00:00:00.000000Z\t30
                            """);
        });
    }

    @Test
    public void testUpdateRollbackCleansUpVarSizeBitmapPostingAndChainedCoveringIndexes() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        assertMemoryLeak(() -> {
            // 1. WAL Pass-2 rollback across VARCHAR, STRING, BITMAP, POSTING, and covering POSTING indexes
            // (exercises PurgingOperator.removeFiles across all column and index types).
            execute("""
                    CREATE TABLE up_all_idx (
                        ts TIMESTAMP,
                        vc VARCHAR,
                        str STRING,
                        sb SYMBOL INDEX TYPE BITMAP,
                        sp SYMBOL INDEX TYPE POSTING,
                        v LONG,
                        sc SYMBOL INDEX TYPE POSTING INCLUDE (v, sb),
                        sc2 SYMBOL INDEX TYPE POSTING INCLUDE (sc)
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO up_all_idx VALUES
                    ('2024-01-01T00:00:00', 'v0', 's0', 'b0', 'p0', 10, 'c0', 'd0'),
                    ('2024-01-02T00:00:00', 'v1', 's1', 'b1', 'p1', 20, 'c1', 'd1'),
                    ('2024-01-03T00:00:00', 'v2', 's2', 'b2', 'p2', 30, 'c2', 'd2')
                    """);
            execute("ALTER TABLE up_all_idx CONVERT PARTITION TO PARQUET LIST '2024-01-03'");
            drainWalQueue();

            long seed0 = 0;
            long seed1 = 0;
            for (long s = 1; s < 10_000; s++) {
                long s0 = s * 0x9E3779B97F4A7C15L;
                long s1 = (s + 1) * 0xBF58476D1CE4E5B9L;
                Rnd r1 = new Rnd(s0, s1);
                boolean p1Hits = r1.nextBoolean();
                Rnd r2 = new Rnd(s0, s1);
                r2.nextLong(); // P0
                r2.nextLong(); // P1
                boolean p2Hits = r2.nextBoolean();
                if (!p1Hits && p2Hits) {
                    seed0 = s0;
                    seed1 = s1;
                    break;
                }
            }
            Assert.assertNotEquals(0L, seed0);

            sqlExecutionContext.getRandom().reset(seed0, seed1);
            execute("UPDATE up_all_idx SET vc = 'nv', str = 'ns', sb = 'nb', sp = 'np', v = rnd_long(), sc = 'nc' "
                    + "WHERE ts < '2024-01-03' OR (ts < '2024-01-04' AND rnd_boolean())");
            drainWalQueue();

            final TableToken allIdxToken = engine.verifyTableName("up_all_idx");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(allIdxToken));
            final long p0NameTxn;
            try (TableReader reader = getReader(allIdxToken)) {
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(2));
                p0NameTxn = reader.getTxFile().getPartitionNameTxn(0);
            }
            try (Path p0Path = new Path()) {
                p0Path.of(configuration.getDbRoot()).concat(allIdxToken);
                TableUtils.setPathForNativePartition(p0Path, ColumnType.TIMESTAMP, PartitionBy.DAY, MicrosTimestampDriver.floor("2024-01-01"), p0NameTxn);
                File dir = new File(p0Path.toString());
                // Pass-2 rolled-back version (txn 2) must leave zero orphaned files of any type.
                String[] leaked = dir.list((d, name) -> name.endsWith(".2") || name.contains(".2."));
                Assert.assertNotNull(leaked);
                Assert.assertEquals("unexpected Pass-2 rollback orphans: " + java.util.Arrays.toString(leaked), 0, leaked.length);
            }

            // 2. Chained covering posting indexes (s1 INCLUDE (v), s2 INCLUDE (v, s1)) on BYPASS WAL:
            // rollbackNoCommands() must run BEFORE unlinkCoveringSidecars() so s2 reverts to its
            // committed version and s2.pc1.<s2_old>.<T>.<seal> is unlinked cleanly.
            execute("""
                    CREATE TABLE up_chained (
                        ts TIMESTAMP,
                        s1 SYMBOL INDEX TYPE POSTING INCLUDE (v),
                        s2 SYMBOL INDEX TYPE POSTING INCLUDE (v, s1),
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO up_chained VALUES
                    ('2024-01-01T00:00:00', 'a1', 'b1', 10),
                    ('2024-01-02T00:00:00', 'a2', 'b2', 20),
                    ('2024-01-03T00:00:00', 'a3', 'b3', 30),
                    ('2024-01-04T00:00:00', 'a4', 'b4', 40)
                    """);
            execute("ALTER TABLE up_chained CONVERT PARTITION TO PARQUET LIST '2024-01-03'");

            final TableToken chainedToken = engine.verifyTableName("up_chained");
            final long chainedP0NameTxn;
            try (TableReader reader = getReader(chainedToken)) {
                chainedP0NameTxn = reader.getTxFile().getPartitionNameTxn(0);
            }
            final java.util.Set<String> beforeFiles = new java.util.TreeSet<>();
            try (Path p0Path = new Path()) {
                p0Path.of(configuration.getDbRoot()).concat(chainedToken);
                TableUtils.setPathForNativePartition(p0Path, ColumnType.TIMESTAMP, PartitionBy.DAY, MicrosTimestampDriver.floor("2024-01-01"), chainedP0NameTxn);
                String[] list = new File(p0Path.toString()).list();
                Assert.assertNotNull(list);
                java.util.Collections.addAll(beforeFiles, list);
            }

            try {
                execute("UPDATE up_chained SET v = 999 WHERE ts >= '2024-01-01'");
                Assert.fail("expected parquet update rejection on unlicensed P2");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "cannot update parquet-format partition");
            }

            try (Path p0Path = new Path()) {
                p0Path.of(configuration.getDbRoot()).concat(chainedToken);
                TableUtils.setPathForNativePartition(p0Path, ColumnType.TIMESTAMP, PartitionBy.DAY, MicrosTimestampDriver.floor("2024-01-01"), chainedP0NameTxn);
                String[] list = new File(p0Path.toString()).list();
                Assert.assertNotNull(list);
                final java.util.Set<String> afterFiles = new java.util.TreeSet<>();
                java.util.Collections.addAll(afterFiles, list);
                afterFiles.removeAll(beforeFiles);
                Assert.assertEquals("expected zero leaked covering sidecars in P0 after rollback", java.util.Collections.emptySet(), afterFiles);
            }
        });
    }

    @Test
    public void testUpdateRollbackUnlinkCoveringSidecarsFailurePreservesErrorAndPurgesFiles() throws Exception {
        final AtomicBoolean armFault = new AtomicBoolean();
        final AtomicInteger failedOpens = new AtomicInteger();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                // Fail 2 consecutive opens on P0's s2.pk so PostingIndexUtils.readLiveSealTxnFromKeyFileOrThrow
                // retries twice and then sees an initialized header on the 3rd open and throws CairoException.critical.
                if (armFault.get()
                        && Utf8s.containsAscii(name, "2024-01-01")
                        && Utf8s.endsWithAscii(name, "s2.pk")
                        && failedOpens.getAndIncrement() < 2) {
                    return -1;
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            // Declare s2 before s1 so forward execution moves s2 to its uncommitted version before
            // linkCoveringSidecars(s1) runs; committed s2.pk is then opened during rollback.
            execute("""
                    CREATE TABLE up_chained_fault (
                        ts TIMESTAMP,
                        s2 SYMBOL INDEX TYPE POSTING INCLUDE (v, s1),
                        s1 SYMBOL INDEX TYPE POSTING INCLUDE (v),
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO up_chained_fault VALUES
                    ('2024-01-01T00:00:00', 'b1', 'a1', 10),
                    ('2024-01-02T00:00:00', 'b2', 'a2', 20),
                    ('2024-01-03T00:00:00', 'b3', 'a3', 30),
                    ('2024-01-04T00:00:00', 'b4', 'a4', 40)
                    """);
            execute("ALTER TABLE up_chained_fault CONVERT PARTITION TO PARQUET LIST '2024-01-03'");

            final TableToken token = engine.verifyTableName("up_chained_fault");
            final long p1NameTxn;
            try (TableReader reader = getReader(token)) {
                p1NameTxn = reader.getTxFile().getPartitionNameTxn(1);
            }
            final java.util.Set<String> p1Before = new java.util.TreeSet<>();
            try (Path p1Path = new Path()) {
                p1Path.of(configuration.getDbRoot()).concat(token);
                TableUtils.setPathForNativePartition(p1Path, ColumnType.TIMESTAMP, PartitionBy.DAY, MicrosTimestampDriver.floor("2024-01-02"), p1NameTxn);
                String[] list = new File(p1Path.toString()).list();
                Assert.assertNotNull(list);
                java.util.Collections.addAll(p1Before, list);
            }

            armFault.set(true);
            try {
                execute("UPDATE up_chained_fault SET v = 999 WHERE ts >= '2024-01-01'");
                Assert.fail("expected parquet update rejection on unlicensed P2");
            } catch (CairoException expected) {
                Assert.assertFalse("unlink failure must not escalate to critical", expected.isCritical());
                TestUtils.assertContains(expected.getFlyweightMessage(), "cannot update parquet-format partition");
            } finally {
                armFault.set(false);
            }

            Assert.assertTrue("fault must have triggered 2 failed opens on P0 s2.pk", failedOpens.get() >= 2);

            // Remaining partitions must still unlink their covering sidecars and purge uncommitted files.
            try (Path p1Path = new Path()) {
                p1Path.of(configuration.getDbRoot()).concat(token);
                TableUtils.setPathForNativePartition(p1Path, ColumnType.TIMESTAMP, PartitionBy.DAY, MicrosTimestampDriver.floor("2024-01-02"), p1NameTxn);
                String[] list = new File(p1Path.toString()).list();
                Assert.assertNotNull(list);
                final java.util.Set<String> p1After = new java.util.TreeSet<>();
                java.util.Collections.addAll(p1After, list);
                p1After.removeAll(p1Before);
                Assert.assertEquals("expected zero leaked files in P1 after rollback", java.util.Collections.emptySet(), p1After);
            }
        });
    }

    @Test
    public void testUpdateAsyncMode() throws Exception {
        // this test makes sense for non-WAL tables only, UPDATE cannot go async in TableWriter for WAL tables
        Assume.assumeFalse(walEnabled);

        testUpdateAsyncMode(
                _ -> {
                },
                null,
                """
                        ts\tx
                        1970-01-01T00:00:00.000000Z\t1
                        1970-01-01T00:00:01.000000Z\t123
                        1970-01-01T00:00:02.000000Z\t123
                        1970-01-01T00:00:03.000000Z\t4
                        1970-01-01T00:00:04.000000Z\t5
                        """
        );
    }

    @Test
    public void testUpdateAsyncModeAddColumnInMiddle() throws Exception {
        //this test makes sense for non-WAL tables only, UPDATE cannot go async in TableWriter for WAL tables
        Assume.assumeFalse(walEnabled);

        testUpdateAsyncMode(
                tableWriter -> tableWriter.addColumn("newCol", ColumnType.INT, AllowAllSecurityContext.INSTANCE),
                "cached query plan cannot be used because table schema has changed [table=up]",
                """
                        ts\tx\tnewCol
                        1970-01-01T00:00:00.000000Z\t1\tnull
                        1970-01-01T00:00:01.000000Z\t2\tnull
                        1970-01-01T00:00:02.000000Z\t3\tnull
                        1970-01-01T00:00:03.000000Z\t4\tnull
                        1970-01-01T00:00:04.000000Z\t5\tnull
                        """
        );
    }

    @Test
    public void testUpdateAsyncModeFailed() throws Exception {
        // this test makes sense for non-WAL tables only, UPDATE cannot go async in TableWriter for WAL tables
        Assume.assumeFalse(walEnabled);

        final SqlExecutionContext oldContext = sqlExecutionContext;
        try {
            sqlExecutionContext = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public Rnd getAsyncRandom() {
                    throw new RuntimeException("test error");
                }
            }.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext());

            testUpdateAsyncMode(
                    _ -> {
                    },
                    "[43] test error",
                    """
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t2
                            1970-01-01T00:00:02.000000Z\t3
                            1970-01-01T00:00:03.000000Z\t4
                            1970-01-01T00:00:04.000000Z\t5
                            """
            );
        } finally {
            sqlExecutionContext = oldContext;
        }
    }

    @Test
    public void testUpdateAsyncModeRemoveColumnInMiddle() throws Exception {
        // this test makes sense for non-WAL tables only, UPDATE cannot go async in TableWriter for WAL tables
        Assume.assumeFalse(walEnabled);

        testUpdateAsyncMode(
                tableWriter -> tableWriter.removeColumn("x"),
                "cached query plan cannot be used because table schema has changed [table=up]",
                """
                        ts
                        1970-01-01T00:00:00.000000Z
                        1970-01-01T00:00:01.000000Z
                        1970-01-01T00:00:02.000000Z
                        1970-01-01T00:00:03.000000Z
                        1970-01-01T00:00:04.000000Z
                        """
        );
    }

    @Test
    public void testUpdateBinaryColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_bin(10, 20, 2) as bin1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET bin1 = cast(null as binary) WHERE ts > '1970-01-01T08' and lng2 % 2 = 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tbin1\tlng2
                            1970-01-01T00:00:00.000000Z\t00000000 41 1d 15 55 8a 17 fa d8 cc 14 ce f1 59 88 c4 91
                            00000010 3b 72 db f3\t1
                            1970-01-01T06:00:00.000000Z\t00000000 c7 88 de a0 79 3c 77 15 68 61 26 af 19 c4 95 94
                            00000010 36 53\t2
                            1970-01-01T12:00:00.000000Z\t\t3
                            1970-01-01T18:00:00.000000Z\t\t4
                            1970-01-02T00:00:00.000000Z\t\t5
                            1970-01-02T06:00:00.000000Z\t00000000 08 a1 1e 38 8d 1b 9e f4 c8 39 09 fe d8\t6
                            1970-01-02T12:00:00.000000Z\t\t7
                            1970-01-02T18:00:00.000000Z\t00000000 78 b5 b9 11 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b
                            00000010 b1 3e e3 f1\t8
                            1970-01-03T00:00:00.000000Z\t\t9
                            1970-01-03T06:00:00.000000Z\t00000000 9c 1d 06 ac 37 c8 cd 82 89 2b 4d 5f f6 46 90 c3\t10
                            """);
        });
    }

    @Test
    public void testUpdateBinaryColumnWithColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_bin(10, 20, 0) as bin1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            execute("alter table up add column bin2 binary");
            execute("insert into up select * from " +
                    " (select timestamp_sequence(6*100000000000L, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_bin(10, 20, 0) as bin1," +
                    " x + 10 as lng2," +
                    " rnd_bin(10, 20, 0) as bin2" +
                    " from long_sequence(5))");
            update("UPDATE up SET bin1 = cast(null as binary), bin2 = cast(null as binary) WHERE lng2 in (6,8,10,12,14)");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tbin1\tlng2\tbin2
                            1970-01-01T00:00:00.000000Z\t00000000 41 1d 15 55 8a 17 fa d8 cc 14 ce f1 59 88 c4 91
                            00000010 3b 72 db f3\t1\t
                            1970-01-01T06:00:00.000000Z\t00000000 c7 88 de a0 79 3c 77 15 68 61 26 af 19 c4 95 94
                            00000010 36 53\t2\t
                            1970-01-01T12:00:00.000000Z\t00000000 59 7e 3b 08 a1 1e 38 8d 1b 9e f4 c8 39 09 fe\t3\t
                            1970-01-01T18:00:00.000000Z\t00000000 30 78 36 6a 32 de e4 7c d2 35 07 42 fc 31 79\t4\t
                            1970-01-02T00:00:00.000000Z\t00000000 81 2b 93 4d 1a 8e 78 b5 b9 11 53 d0\t5\t
                            1970-01-02T06:00:00.000000Z\t\t6\t
                            1970-01-02T12:00:00.000000Z\t00000000 ac 37 c8 cd 82 89 2b 4d 5f f6 46\t7\t
                            1970-01-02T18:00:00.000000Z\t\t8\t
                            1970-01-03T00:00:00.000000Z\t00000000 d2 85 7f a5 b8 7b 4a 9d 46 7c 8d dd 93 e6 d0\t9\t
                            1970-01-03T06:00:00.000000Z\t\t10\t
                            1970-01-07T22:40:00.000000Z\t00000000 a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a e7
                            00000010 0c 89\t11\t00000000 63 b7 c2 9f 29 8e 29 5e 69 c6 eb ea c3 c9 73 93
                            00000010 46 fe
                            1970-01-08T04:40:00.000000Z\t\t12\t
                            1970-01-08T10:40:00.000000Z\t00000000 e0 b0 e9 98 f7 67 62 28 60 b0 ec 0b 92\t13\t00000000 24 bc 2e 60 6a 1c 0b 20 a2 86 89 37 11 2c
                            1970-01-08T16:40:00.000000Z\t\t14\t
                            1970-01-08T22:40:00.000000Z\t00000000 e4 35 e4 3a dc 5c 65 ff 27 67 77\t15\t00000000 52 d0 29 26 c5 aa da 18 ce 5f b2
                            """);
        });
    }

    @Test
    public void testUpdateBindArray() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x, Array[[1, 2], [3, 4]] as y" +
                    " from long_sequence(3))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            try (
                    DirectArray array = new DirectArray();
                    DirectArray array2 = new DirectArray()
            ) {
                array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 2));
                array.setDimLen(0, 2);
                array.setDimLen(1, 2);
                array.applyShape();
                MemoryA mem = array.startMemoryA();
                mem.putDouble(2);
                mem.putDouble(3);
                mem.putDouble(4);
                mem.putDouble(5);
                array2.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 2));
                array2.setDimLen(0, 0);
                array2.setDimLen(1, 0);
                array2.applyShape();
                sqlExecutionContext.getBindVariableService().setArray(0, array);
                sqlExecutionContext.getBindVariableService().setInt(1, 2);
                sqlExecutionContext.getBindVariableService().setArray(2, array2);
                sqlExecutionContext.getBindVariableService().setInt(3, 3);
                update("UPDATE tab SET y = $1 WHERE x = $2");
                update("UPDATE tab SET y = $3 WHERE x = $4");
            }

            assertQuery("tab")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t1\t[[1.0,2.0],[3.0,4.0]]
                            1970-01-01T00:00:01.000000Z\t2\t[[2.0,3.0],[4.0,5.0]]
                            1970-01-01T00:00:02.000000Z\t3\t[]
                            """);
        });
    }

    @Test
    public void testUpdateBindNullArrayOnWalTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT timestamp_sequence(0, 1_000_000) ts, x::INT x, ARRAY[[1.0, 2.0], [3.0, 4.0]] y
                        FROM long_sequence(3)
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            final BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
            try (DirectArray array = new DirectArray()) {
                array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 2));
                array.setDimLen(0, 1);
                array.setDimLen(1, 1);
                array.applyShape();
                array.startMemoryA().putDouble(5);

                bindVariableService.clear();
                bindVariableService.setArray(0, array);
                bindVariableService.setArray(0, null);
                update("UPDATE tab SET y = $1 WHERE x = 1");

                bindVariableService.clear();
                bindVariableService.define(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 2), 0);
                bindVariableService.setStr(0, null);
                update("UPDATE tab SET y = $1 WHERE x = 2");

                bindVariableService.clear();
                bindVariableService.setArray(0, array);
                update("UPDATE tab SET y = $1 WHERE x = 3");
            }
            execute("INSERT INTO tab VALUES ('1970-01-01T00:00:03.000000Z', 4, ARRAY[[6.0]])");
            drainWalQueue();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("tab")));
            assertQuery("tab")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t1\tnull
                            1970-01-01T00:00:01.000000Z\t2\tnull
                            1970-01-01T00:00:02.000000Z\t3\t[[5.0]]
                            1970-01-01T00:00:03.000000Z\t4\t[[6.0]]
                            """);
        });
    }

    @Test
    public void testUpdateBoolean() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 1000000) ts," +
                            " cast(x as int) xint," +
                            " cast(x as boolean) xbool" +
                            " from long_sequence(5))" +
                            " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : "")
            );

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\txint\txbool
                            1970-01-01T00:00:00.000000Z\t1\ttrue
                            1970-01-01T00:00:01.000000Z\t2\ttrue
                            1970-01-01T00:00:02.000000Z\t3\ttrue
                            1970-01-01T00:00:03.000000Z\t4\ttrue
                            1970-01-01T00:00:04.000000Z\t5\ttrue
                            """);

            update("UPDATE up SET xbool = false WHERE xint = 2");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\txint\txbool
                            1970-01-01T00:00:00.000000Z\t1\ttrue
                            1970-01-01T00:00:01.000000Z\t2\tfalse
                            1970-01-01T00:00:02.000000Z\t3\ttrue
                            1970-01-01T00:00:03.000000Z\t4\ttrue
                            1970-01-01T00:00:04.000000Z\t5\ttrue
                            """);
        });
    }

    @Test
    public void testUpdateColumnNameCaseInsensitive() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET X = null WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t2
                            1970-01-01T00:00:02.000000Z\tnull
                            1970-01-01T00:00:03.000000Z\tnull
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateColumnsTypeMismatch() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            createTablesToJoin("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " rnd_symbol('a', 'b', null) s," +
                    " x," +
                    " x + 1 as y" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            assertQuery("WITH jn AS (select down1.y + down2.y AS sm, down1.s, down2.y " +
                    "                         FROM down1 JOIN down2 ON down1.s = down2.s" +
                    ")" +
                    "UPDATE up SET s = sm, y = jn.y" +
                    " FROM jn " +
                    " WHERE jn.s = up.s")
                    .fails(147, "inconvertible types: LONG -> SYMBOL");
        });
    }

    @Test
    public void testUpdateDecimalColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as decimal(2, 1)) d8," +
                    " cast(x as decimal(4, 0)) d16," +
                    " cast(x as decimal(9, 3)) d32," +
                    " cast(x as decimal(15, 12)) d64," +
                    " cast(x as decimal(35, 0)) d128," +
                    " cast(x as decimal(64, 18)) d256" +
                    " from long_sequence(2))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up " +
                    "SET " +
                    "d8 = 3.30m, " +
                    "d16 = 0m, " +
                    "d32 = 128L, " +
                    "d64 = 123m, " +
                    "d128 = 123456789L, " +
                    "d256 = 123.456789m " +
                    "WHERE ts >= '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\td8\td16\td32\td64\td128\td256
                            1970-01-01T00:00:00.000000Z\t1.0\t1\t1.000\t1.000000000000\t1\t1.000000000000000000
                            1970-01-01T00:00:01.000000Z\t3.3\t0\t128.000\t123.000000000000\t123456789\t123.456789000000000000
                            """);
        });
    }

    @Test
    public void testUpdateDecimalColumnFromCharLiteral() throws Exception {
        // a one-character quoted literal types as CHAR and reaches the decimal column through
        // FunctionParser's implicit cast, the surface the row copier never sees
        assertMemoryLeak(() -> {
            for (String table : new String[]{"up_nowal", "up_wal"}) {
                execute("create table " + table + " as" +
                        " (select timestamp_sequence(0, 1000000) ts," +
                        " cast(x as decimal(10, 2)) d" +
                        " from long_sequence(2))" +
                        " timestamp(ts) partition by DAY" + (table.endsWith("_wal") ? " WAL" : ""));

                update("UPDATE " + table + " SET d = '5' WHERE ts = '1970-01-01T00:00:01.000000Z'");
                drainWalQueue();

                assertQuery(table)
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\td
                                1970-01-01T00:00:00.000000Z\t1.00
                                1970-01-01T00:00:01.000000Z\t5.00
                                """);

                String nonNumeric = "UPDATE " + table + " SET d = 'a'";
                assertQuery(nonNumeric)
                        .noLeakCheck()
                        .fails(nonNumeric.indexOf("'a'"), "inconvertible value: `a` [CHAR -> DECIMAL(10,2)]");

                String overflow = "UPDATE " + table + " SET d = '5'";
                execute("ALTER TABLE " + table + " ALTER COLUMN d TYPE DECIMAL(1,1)");
                drainWalQueue();
                assertQuery(overflow)
                        .noLeakCheck()
                        .fails(overflow.indexOf("'5'"), "inconvertible value: `5` [CHAR -> DECIMAL(1,1)]");
            }
        });
    }

    @Test
    public void testUpdateDifferentColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) xint," +
                    " cast(x as long) xlong," +
                    " cast(x as double) xdouble," +
                    " cast(x as short) xshort," +
                    " cast(x as byte) xbyte," +
                    " cast(x+48 as char) xchar," +
                    " cast(x as date) xdate," +
                    " cast(x as float) xfloat," +
                    " cast(x as timestamp) xts, " +
                    " cast(x as boolean) xbool," +
                    " cast(x as long256) xl256" +
                    " from long_sequence(2))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            // All combinations to update xint
            assertQuery("UPDATE up SET xint = xdouble")
                    .fails(21, "inconvertible types: DOUBLE -> INT [from=, to=xint]");
            assertQuery("UPDATE up SET xint = xlong")
                    .fails(21, "inconvertible types: LONG -> INT [from=, to=xint]");
            assertQuery("UPDATE up SET xshort = xlong")
                    .fails(23, "inconvertible types: LONG -> SHORT [from=, to=xshort]");
            assertQuery("UPDATE up SET xchar = xlong")
                    .fails(22, "inconvertible types: LONG -> CHAR [from=, to=xchar]");
            assertQuery("UPDATE up SET xbyte = xlong")
                    .fails(22, "inconvertible types: LONG -> BYTE [from=, to=xbyte]");
            assertQuery("UPDATE up SET xlong = xl256")
                    .fails(22, "inconvertible types: LONG256 -> LONG [from=, to=xlong]");
            assertQuery("UPDATE up SET xl256 = xlong")
                    .fails(22, "inconvertible types: LONG -> LONG256 [from=, to=xl256]");
            assertQuery("UPDATE up SET xchar = xlong")
                    .fails(22, "inconvertible types: LONG -> CHAR [from=, to=xchar]");

            String expected = """
                    ts\txint\txlong\txdouble\txshort\txbyte\txchar\txdate\txfloat\txts\txbool\txl256
                    1970-01-01T00:00:00.000000Z\t1\t1\t1.0\t1\t1\t1\t1970-01-01T00:00:00.001Z\t1.0\t1970-01-01T00:00:00.000001Z\ttrue\t0x01
                    1970-01-01T00:00:01.000000Z\t2\t2\t2.0\t2\t2\t2\t1970-01-01T00:00:00.002Z\t2.0\t1970-01-01T00:00:00.000002Z\ttrue\t0x02
                    """;

            update("UPDATE up SET xint=xshort");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xint=xshort WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);

            update("UPDATE up SET xlong=xshort");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xlong=xshort WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xlong=xchar");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xlong=xchar WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xfloat=xint");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xfloat=xint WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xdouble=xfloat");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xdouble=xfloat WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xdouble=xlong");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xdouble=xlong WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xshort=xbyte");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xshort=xbyte WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xshort=xchar");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xshort=xchar WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xchar=(xshort+48)::short");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xchar=(xshort+48)::short WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xint=xchar");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xint=xchar WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xdouble=xlong");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xdouble=xlong WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xlong=xts");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xlong=xts WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xdate=xlong");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xdate=xlong WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            update("UPDATE up SET xts=xdate");
            // above call modified data from micro to milli. Revert the data back
            update("UPDATE up SET xts=xlong");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
            update("UPDATE up SET xts=xlong WHERE ts='1970-01-01'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            // Update all at once
            update("UPDATE up SET xint=xshort, xfloat=xint, xdouble=xfloat, xshort=xbyte, xlong=xts, xts=xlong");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);

            // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
            if (!walEnabled) {
                // Update without conversion
                update("UPDATE up" +
                        " SET xint=up2.xint," +
                        " xfloat=up2.xfloat," +
                        " xdouble=up2.xdouble," +
                        " xshort=up2.xshort," +
                        " xlong=up2.xlong," +
                        " xts=up2.xts, " +
                        " xchar=up2.xchar, " +
                        " xbool=up2.xbool, " +
                        " xbyte=up2.xbyte " +
                        " FROM up up2 " +
                        " WHERE up.ts = up2.ts AND up.ts = '1970-01-01'");
                assertQuery("up")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testUpdateDoesNotRegisterPageFrameSequences() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE up AS (
                        SELECT x, timestamp_sequence(0, 3_600_000_000) ts FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final ObjList<PageFrameSequence<?>> registered = new ObjList<>();
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 2) {
                        @Override
                        public void registerPageFrameSequence(PageFrameSequence<?> frameSequence) {
                            registered.add(frameSequence);
                            super.registerPageFrameSequence(frameSequence);
                        }
                    }.with(AllowAllSecurityContext.INSTANCE)
            ) {
                TestUtils.printSql(engine, context, "EXPLAIN UPDATE up SET x = 0 WHERE x % 2 = 0", sink);
                TestUtils.assertContains(sink, "Async Filter");
                Assert.assertEquals(1, registered.size());
                registered.clear();

                execute("UPDATE up SET x = 0 WHERE x % 2 = 0", context);
                Assert.assertEquals(0, registered.size());
            }
            assertQuery("SELECT count() FROM up WHERE x = 0")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            50
                            """);
        });
    }

    @Test
    // Fixed-width (LONG) and var-size (STRING, VARCHAR) columns, all added after the table's first 75
    // rows (so each carries a column top), then an O3 insert lands inside the already-committed first
    // (hour 0) partition and forces a merge-append there - see testSymbolIndexRebuiltOnColumnWithTopOverwrittenInO3
    // for the same shape. The update touches every row, including the original 75 that predate every one
    // of these columns, so a wrong column top or a piece written to the wrong physical slot would show up
    // as a mismatched value anywhere in the table, not just in the composite partition.
    public void testUpdateFixedAndVarColumnsOnCompositePartition() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table cu as" +
                            " (select timestamp_sequence(0, 2*60*1000000L) ts, x from long_sequence(75))" +
                            " timestamp(ts) partition by hour" + (walEnabled ? " WAL" : "")
            );

            execute("alter table cu add column lv long");
            execute("alter table cu add column str1 string");
            execute("alter table cu add column varc1 varchar");

            // More data in order
            execute(
                    "insert into cu select" +
                            " timestamp_sequence('1970-01-01T02:30', 60*1000000L) ts, x," +
                            " x, 's' || x, 'v' || x" +
                            " from long_sequence(45)"
            );

            // O3 data landing inside the first (already committed) partition - forces a merge-append there
            execute(
                    "insert into cu select" +
                            " timestamp_sequence(1, 2*60*1000000L) ts, x," +
                            " x, 's' || x, 'v' || x" +
                            " from long_sequence(20)"
            );

            update("update cu set lv = x, str1 = 's' || x, varc1 = 'v' || x");

            assertQuery("select count() from cu where lv != x or str1 != 's' || x or varc1 != 'v' || x")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            assertQuery("select count() from cu")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n140\n");
        });
    }

    @Test
    public void testUpdateFromFailedOnBusyWriterClosesPlan() throws Exception {
        assertMemoryLeak(() -> {
            createUpdateFromTables();

            // The join plan holds native memory from the moment the compiler builds it. Without a
            // sequence to wait on, the statement fails when it cannot take the writer, and that
            // failure has to close the plan.
            try (TableWriter ignore = getWriter("upd")) {
                try {
                    execute("UPDATE upd SET w = src.v FROM src WHERE upd.k = src.k");
                    Assert.fail("UPDATE of a table with a busy writer should have failed");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table busy");
                }
            }

            assertQuery("upd")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tw
                            2024-01-01T00:00:00.000000Z\t1\t0
                            2024-01-02T00:00:00.000000Z\t2\t0
                            2024-01-03T00:00:00.000000Z\t3\t0
                            """);
        });
    }

    @Test
    public void testUpdateFromFailedOnParquetPartitionClosesPlan() throws Exception {
        assertMemoryLeak(() -> {
            createUpdateFromTables();
            execute("ALTER TABLE upd CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            // The join plan holds native memory from the moment the compiler builds it. The
            // statement fails once its cursor reaches the parquet partition, and that failure has
            // to close the plan.
            try {
                execute("UPDATE upd SET w = src.v FROM src WHERE upd.k = src.k");
                Assert.fail("UPDATE of a parquet partition should have failed");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "cannot update parquet-format partition [table=upd");
            }

            assertQuery("upd")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tw
                            2024-01-01T00:00:00.000000Z\t1\t0
                            2024-01-02T00:00:00.000000Z\t2\t0
                            2024-01-03T00:00:00.000000Z\t3\t0
                            """);
        });
    }

    @Test
    public void testUpdateFromViewRedefinedDuringStatementClosesStalePlan() throws Exception {
        // The first plan joins the target to the old view body. The view changes after the
        // statement compiled, so that plan refuses to open its cursor and the statement compiles
        // again. The retry has to close the first plan, and the rows have to come from the new body.
        assertUpdateClosesStalePlanAfterViewRedefined(
                "UPDATE upd SET w = vw.v FROM vw WHERE upd.k = vw.k",
                """
                        ts\tk\tw
                        2024-01-01T00:00:00.000000Z\t1\t110
                        2024-01-02T00:00:00.000000Z\t2\t120
                        2024-01-03T00:00:00.000000Z\t3\t130
                        """
        );
    }

    @Test
    public void testUpdateGeoHashColumnToLowerPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " rnd_geohash(5) g1c," +
                    " rnd_geohash(15) g3c," +
                    " rnd_geohash(25) g5c," +
                    " rnd_geohash(35) g7c" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up " +
                    "SET " +
                    "g1c = cast('questdb' as geohash(7c)), " +
                    "g3c = cast('questdb' as geohash(7c)), " +
                    "g5c = cast('questdb' as geohash(7c)), " +
                    "g7c = cast('questdb' as geohash(7c)) " +
                    "WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tg1c\tg3c\tg5c\tg7c
                            1970-01-01T00:00:00.000000Z\t9\t46s\tjnw97\tzfuqd3b
                            1970-01-01T00:00:01.000000Z\th\twh4\ts2z2f\t1cjjwk6
                            1970-01-01T00:00:02.000000Z\tq\tque\tquest\tquestdb
                            1970-01-01T00:00:03.000000Z\tq\tque\tquest\tquestdb
                            1970-01-01T00:00:04.000000Z\tx\t76u\tq0s5w\ts2vqs1b
                            """);
        });
    }

    @Test
    public void testUpdateGeoHashColumnToLowerPrecision2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " rnd_geohash(5) g1c," +
                    " rnd_geohash(15) g3c," +
                    " rnd_geohash(25) g5c," +
                    " rnd_geohash(35) g7c" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up " +
                    "SET " +
                    "g1c = g7c, " +
                    "g3c = g7c, " +
                    "g5c = g7c, " +
                    "g7c = g7c " +
                    "WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tg1c\tg3c\tg5c\tg7c
                            1970-01-01T00:00:00.000000Z\t9\t46s\tjnw97\tzfuqd3b
                            1970-01-01T00:00:01.000000Z\th\twh4\ts2z2f\t1cjjwk6
                            1970-01-01T00:00:02.000000Z\tq\tq4s\tq4s2x\tq4s2xyt
                            1970-01-01T00:00:03.000000Z\tb\tbuy\tbuyv3\tbuyv3pv
                            1970-01-01T00:00:04.000000Z\tx\t76u\tq0s5w\ts2vqs1b
                            """);
        });
    }

    @Test
    public void testUpdateFromOrderByNullsLast() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, v INT)");
            execute("INSERT INTO t VALUES (1, 20), (2, NULL), (3, 10), (4, 30), (5, NULL)");
            execute(
                    "CREATE TABLE up (ts TIMESTAMP, k INT, l INT) TIMESTAMP(ts) PARTITION BY DAY"
                            + (walEnabled ? " WAL" : "")
            );
            execute("INSERT INTO up VALUES ('2024-01-01', 1, 0)");
            drainWalQueue();
            final String update = "UPDATE up SET l = x.id FROM (SELECT id, 1 k FROM t ORDER BY v NULLS LAST LIMIT 1) x WHERE up.k = x.k";
            if (walEnabled) {
                // a WAL table takes no UPDATE with a join yet, whatever the sub-query holds
                assertException(update, 0, "UPDATE statements with join are not supported yet for WAL tables");
                return;
            }
            update(update);
            assertQuery("SELECT l FROM up").noLeakCheck().inferRandomAccess().sizeMayVary().returns("l\n3\n");
        });
    }

    @Test
    public void testUpdateGeohashColumnWithColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            execute("alter table up add column geo1 geohash(1c)", sqlExecutionContext);
            execute("alter table up add column geo2 geohash(2c)", sqlExecutionContext);
            execute("alter table up add column geo4 geohash(5c)", sqlExecutionContext);
            execute("alter table up add column geo8 geohash(8c)", sqlExecutionContext);
            execute("insert into up select * from " +
                    " (select timestamp_sequence(6*100000000000L, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x + 10 as lng2," +
                    " rnd_geohash(5) as geo1," +
                    " rnd_geohash(10) as geo2," +
                    " rnd_geohash(25) as geo4," +
                    " rnd_geohash(40) as geo8" +
                    " from long_sequence(5))", sqlExecutionContext);

            update("UPDATE up SET geo1 = cast('q' as geohash(1c)), geo2 = 'qu', geo4='quest', geo8='questdb0' WHERE lng2 in (6, 8, 10, 12, 14)");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tstr1\tlng2\tgeo1\tgeo2\tgeo4\tgeo8
                            1970-01-01T00:00:00.000000Z\t15\t1\t\t\t\t
                            1970-01-01T06:00:00.000000Z\t15\t2\t\t\t\t
                            1970-01-01T12:00:00.000000Z\t\t3\t\t\t\t
                            1970-01-01T18:00:00.000000Z\t1\t4\t\t\t\t
                            1970-01-02T00:00:00.000000Z\t1\t5\t\t\t\t
                            1970-01-02T06:00:00.000000Z\t1\t6\tq\tqu\tquest\tquestdb0
                            1970-01-02T12:00:00.000000Z\t190232\t7\t\t\t\t
                            1970-01-02T18:00:00.000000Z\t\t8\tq\tqu\tquest\tquestdb0
                            1970-01-03T00:00:00.000000Z\t15\t9\t\t\t\t
                            1970-01-03T06:00:00.000000Z\t\t10\tq\tqu\tquest\tquestdb0
                            1970-01-07T22:40:00.000000Z\t\t11\tn\tpn\t2gjm2\t7qgcr0y6
                            1970-01-08T04:40:00.000000Z\t\t12\tq\tqu\tquest\tquestdb0
                            1970-01-08T10:40:00.000000Z\t\t13\t8\t1y\tcd0fj\t5h18p8vz
                            1970-01-08T16:40:00.000000Z\t\t14\tq\tqu\tquest\tquestdb0
                            1970-01-08T22:40:00.000000Z\t\t15\t1\trc\t5vm2w\tz22qdyty
                            """);
        });
    }

    @Test
    public void testUpdateGeohashToStringLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " rnd_geohash(15) as geo3," +
                    " rnd_geohash(25) as geo5 " +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET geo3 = 'questdb', geo5 = 'questdb' WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tgeo3\tgeo5
                            1970-01-01T00:00:00.000000Z\t9v1\t46swg
                            1970-01-01T00:00:01.000000Z\tjnw\tzfuqd
                            1970-01-01T00:00:02.000000Z\tque\tquest
                            1970-01-01T00:00:03.000000Z\tque\tquest
                            1970-01-01T00:00:04.000000Z\tmmt\t71ftm
                            """);
        });
    }

    @Test
    public void testUpdateGeohashToVarcharConst() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " rnd_geohash(15) as geo3," +
                    " rnd_geohash(25) as geo5 " +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET geo3 = 'questdb'::varchar, geo5 = 'questdb'::varchar WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tgeo3\tgeo5
                            1970-01-01T00:00:00.000000Z\t9v1\t46swg
                            1970-01-01T00:00:01.000000Z\tjnw\tzfuqd
                            1970-01-01T00:00:02.000000Z\tque\tquest
                            1970-01-01T00:00:03.000000Z\tque\tquest
                            1970-01-01T00:00:04.000000Z\tmmt\t71ftm
                            """);
        });
    }

    @Test
    public void testUpdateIdentical() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET x = x WHERE x > 1 and x < 4");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t2
                            1970-01-01T00:00:02.000000Z\t3
                            1970-01-01T00:00:03.000000Z\t4
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateLongFromDesignatedTimestamp() throws Exception {
        // The UPDATE converts the designated timestamp it assigns to LONG, a column that designates no timestamp.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up (ts TIMESTAMP, l LONG) TIMESTAMP(ts) PARTITION BY DAY" + (walEnabled ? " WAL" : ""));
            execute("""
                    INSERT INTO up VALUES
                        ('1970-01-01T00:00:00.000001Z', 0),
                        ('2024-01-01T00:00:00.000000Z', 2),
                        ('2024-02-29T12:00:00.000001Z', 3)
                    """);
            assertUpdateTimestampIndex("UPDATE up SET l = ts", -1);

            update("UPDATE up SET l = ts WHERE l > 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tl
                            1970-01-01T00:00:00.000001Z\t0
                            2024-01-01T00:00:00.000000Z\t1704067200000000
                            2024-02-29T12:00:00.000001Z\t1709208000000001
                            """);

            update("UPDATE up SET l = ts");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tl
                            1970-01-01T00:00:00.000001Z\t1
                            2024-01-01T00:00:00.000000Z\t1704067200000000
                            2024-02-29T12:00:00.000001Z\t1709208000000001
                            """);
        });
    }

    @Test
    public void testUpdateMultiPartitionEmptyColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 25000000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(10))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            execute("alter table up add column y long", sqlExecutionContext);
            update("UPDATE up SET y = 42 where x = 2 or x = 4 or x = 6 or x = 8 or x = 13");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t1\tnull
                            1970-01-01T06:56:40.000000Z\t2\t42
                            1970-01-01T13:53:20.000000Z\t3\tnull
                            1970-01-01T20:50:00.000000Z\t4\t42
                            1970-01-02T03:46:40.000000Z\t5\tnull
                            1970-01-02T10:43:20.000000Z\t6\t42
                            1970-01-02T17:40:00.000000Z\t7\tnull
                            1970-01-03T00:36:40.000000Z\t8\t42
                            1970-01-03T07:33:20.000000Z\t9\tnull
                            1970-01-03T14:30:00.000000Z\t10\tnull
                            """);
        });
    }

    @Test
    public void testUpdateMultiPartitionedTableSamePartitionManyFrames() throws Exception {
        assertMemoryLeak(() -> {
            TableModel tml = new TableModel(configuration, "up", PartitionBy.DAY);
            tml.col("xint", ColumnType.INT).col("xsym", ColumnType.SYMBOL).indexed(true, 256).timestamp("ts");
            if (walEnabled) {
                tml.wal();
            }
            createPopulateTable(tml, 10, "2020-01-01", 2);

            update("UPDATE up SET xint = -1000 WHERE ts in '2020-01-01T00;6h;12h;24'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            xint\txsym\tts
                            -1000\tCPSW\t2020-01-01T04:47:59.900000Z
                            2\tHYRX\t2020-01-01T09:35:59.800000Z
                            -1000\t\t2020-01-01T14:23:59.700000Z
                            4\tVTJW\t2020-01-01T19:11:59.600000Z
                            5\tPEHN\t2020-01-01T23:59:59.500000Z
                            -1000\t\t2020-01-02T04:47:59.400000Z
                            7\tVTJW\t2020-01-02T09:35:59.300000Z
                            -1000\t\t2020-01-02T14:23:59.200000Z
                            9\tCPSW\t2020-01-02T19:11:59.100000Z
                            10\t\t2020-01-02T23:59:59.000000Z
                            """);

            update("UPDATE up SET xint = -1000 WHERE ts in '2020-01-01T06;6h;12h;24' and xint > 7");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            xint\txsym\tts
                            -1000\tCPSW\t2020-01-01T04:47:59.900000Z
                            2\tHYRX\t2020-01-01T09:35:59.800000Z
                            -1000\t\t2020-01-01T14:23:59.700000Z
                            4\tVTJW\t2020-01-01T19:11:59.600000Z
                            5\tPEHN\t2020-01-01T23:59:59.500000Z
                            -1000\t\t2020-01-02T04:47:59.400000Z
                            7\tVTJW\t2020-01-02T09:35:59.300000Z
                            -1000\t\t2020-01-02T14:23:59.200000Z
                            -1000\tCPSW\t2020-01-02T19:11:59.100000Z
                            -1000\t\t2020-01-02T23:59:59.000000Z
                            """);
        });
    }

    @Test
    public void testUpdateMultiPartitionsWithColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 25000000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(10))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            // Bump table version
            execute("alter table up add column y long", sqlExecutionContext);
            execute("insert into up select * from " +
                    " (select timestamp_sequence(250000000000, 25000000000) ts," +
                    " cast(x as int) + 10 as x," +
                    " cast(x as long) * 10 as y" +
                    " from long_sequence(10))", sqlExecutionContext);

            update("UPDATE up SET y = 42 where x = 2 or x = 4 or x = 9 or x = 6 or x = 13 or x = 20");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t1\tnull
                            1970-01-01T06:56:40.000000Z\t2\t42
                            1970-01-01T13:53:20.000000Z\t3\tnull
                            1970-01-01T20:50:00.000000Z\t4\t42
                            1970-01-02T03:46:40.000000Z\t5\tnull
                            1970-01-02T10:43:20.000000Z\t6\t42
                            1970-01-02T17:40:00.000000Z\t7\tnull
                            1970-01-03T00:36:40.000000Z\t8\tnull
                            1970-01-03T07:33:20.000000Z\t9\t42
                            1970-01-03T14:30:00.000000Z\t10\tnull
                            1970-01-03T21:26:40.000000Z\t11\t10
                            1970-01-04T04:23:20.000000Z\t12\t20
                            1970-01-04T11:20:00.000000Z\t13\t42
                            1970-01-04T18:16:40.000000Z\t14\t40
                            1970-01-05T01:13:20.000000Z\t15\t50
                            1970-01-05T08:10:00.000000Z\t16\t60
                            1970-01-05T15:06:40.000000Z\t17\t70
                            1970-01-05T22:03:20.000000Z\t18\t80
                            1970-01-06T05:00:00.000000Z\t19\t90
                            1970-01-06T11:56:40.000000Z\t20\t42
                            """);
        });
    }

    @Test
    public void testUpdateMultipartitionedTable() throws Exception {
        assertMemoryLeak(() -> {
            TableModel tml = new TableModel(configuration, "up", PartitionBy.DAY);
            tml.col("xint", ColumnType.INT).col("xsym", ColumnType.SYMBOL).indexed(true, 256).timestamp("ts");
            if (walEnabled) {
                tml.wal();
            }
            createPopulateTable(tml, 5, "2020-01-01", 2);

            update("UPDATE up SET xint = -1000 WHERE ts > '2020-01-02T14'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            xint\txsym\tts
                            1\tCPSW\t2020-01-01T09:35:59.800000Z
                            2\tHYRX\t2020-01-01T19:11:59.600000Z
                            3\t\t2020-01-02T04:47:59.400000Z
                            -1000\tVTJW\t2020-01-02T14:23:59.200000Z
                            -1000\tPEHN\t2020-01-02T23:59:59.000000Z
                            """);

            update("UPDATE up SET xint = -2000 WHERE ts > '2020-01-02T14' AND xsym = 'VTJW'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            xint\txsym\tts
                            1\tCPSW\t2020-01-01T09:35:59.800000Z
                            2\tHYRX\t2020-01-01T19:11:59.600000Z
                            3\t\t2020-01-02T04:47:59.400000Z
                            -2000\tVTJW\t2020-01-02T14:23:59.200000Z
                            -1000\tPEHN\t2020-01-02T23:59:59.000000Z
                            """);
        });
    }

    @Test
    public void testUpdateNoFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET x = 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t1
                            1970-01-01T00:00:02.000000Z\t1
                            1970-01-01T00:00:03.000000Z\t1
                            1970-01-01T00:00:04.000000Z\t1
                            """);
        });
    }

    @Test
    public void testUpdateNoFilterOnAlteredTable() throws Exception {
        // this test makes sense for non-WAL tables only, WAL tables behave differently
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(1))" +
                    " timestamp(ts) partition by DAY");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            """);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery cc = compiler.compile("UPDATE up SET x = 2", sqlExecutionContext);
                Assert.assertEquals(CompiledQuery.UPDATE, cc.getType());
                try (UpdateOperation updateOperation = cc.getUpdateOperation()) {
                    // Bump table version
                    execute("alter table up add column y long", sqlExecutionContext);
                    execute("alter table up drop column y", sqlExecutionContext);

                    applyUpdate(updateOperation);
                    Assert.fail();
                } catch (TableReferenceOutOfDateException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "table=up");
                }
            }
        });
    }

    @Test
    public void testUpdateNonPartitionedTable() throws Exception {
        // this test makes sense for non-WAL tables only, WAL table has to be partitioned
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" +
                    " timestamp(ts)");

            update("UPDATE up SET x = 123 WHERE x > 1 and x < 5");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t123
                            1970-01-01T00:00:02.000000Z\t123
                            1970-01-01T00:00:03.000000Z\t123
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    // The composite partition is also the ACTIVE (last, still open for append) one, so
    // TableWriter#compactPartitionNoCommit's compaction has to reopen the writer's own column handles
    // against the freshly compacted directory before the update can write to it - see
    // TableWriter#compactPartitionNoCommit. Appending one more row after the update, into the same
    // partition, checks that the reopen actually left the writer usable rather than just leaving the
    // update's own read/write happy by coincidence.
    public void testUpdateOnActiveCompositePartition() throws Exception {
        assertMemoryLeak(() -> {
            // A single PARTITION BY DAY partition is, by construction, the ACTIVE one throughout this
            // test - see O3PartitionPreSplitTest#testMergeAppendsActivePartition for the same shape and
            // the same defensive property set (a small backdated batch inside a much bigger partition
            // only ever qualifies for REWRITE, never a CUT, once that floor is in play).
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");

            execute(
                    "create table ac as" +
                            " (select timestamp_sequence(0, 15*1000000L) ts, x from long_sequence(400))" +
                            " timestamp(ts) partition by day" + (walEnabled ? " WAL" : "")
            );

            execute("alter table ac add column v long");
            if (walEnabled) {
                drainWalQueue();
            }

            // A small batch landing well inside the day's own range - forces a merge-append there,
            // leaving the ACTIVE partition composite.
            execute(
                    "insert into ac (ts, x) select" +
                            " timestamp_sequence('1970-01-01T00:20:07', 1000000L) ts, x + 10000" +
                            " from long_sequence(3)"
            );
            if (walEnabled) {
                drainWalQueue();
            }

            update("update ac set v = x * 10");

            // The writer must still be usable for ordinary appends after the update reopened it.
            execute("insert into ac values('1970-01-01T02:00:00.000000Z', 999, 9990)");

            assertQuery("select count() from ac where v != x * 10")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            assertQuery("select count() from ac")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n404\n");
        });
    }

    @Test
    public void testUpdateNonWalTableWithParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO up VALUES ('2024-01-01T00:00:00', 1), ('2024-01-02T00:00:00', 2)");
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            // Non-WAL has no suspension to prevent: an UPDATE restricted to native partitions applies.
            execute("UPDATE up SET x = 10 WHERE ts = '2024-01-02T00:00:00'");

            // An UPDATE reaching the parquet partition fails when applied and is rolled back.
            CairoException ex = Assert.assertThrows(CairoException.class, () -> execute("UPDATE up SET x = 20"));
            TestUtils.assertContains(ex.getFlyweightMessage(), "cannot update parquet-format partition [table=up");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t10
                            """);
        });
    }

    @Test
    public void testUpdateOnAlteredTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(1))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            // Bump table version
            execute("alter table up add column y long", sqlExecutionContext);
            execute("alter table up drop column y", sqlExecutionContext);

            update("UPDATE up SET x = 44");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t44
                            """);
        });
    }

    @Test
    // A WHERE-filtered update, so only some of a composite partition's rows are touched - both the
    // untouched LIVE rows (the rest of the merge-appended piece) and the compacted-away DEAD rows must
    // come through unharmed, not just the ones the update actually writes.
    public void testUpdatePartialRowsOnCompositePartition() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table pu as" +
                            " (select timestamp_sequence(0, 2*60*1000000L) ts, x from long_sequence(75))" +
                            " timestamp(ts) partition by hour" + (walEnabled ? " WAL" : "")
            );

            execute("alter table pu add column v long");

            // More data in order
            execute(
                    "insert into pu (ts, x) select timestamp_sequence('1970-01-01T02:30', 60*1000000L) ts, x" +
                            " from long_sequence(45)"
            );

            // O3 data landing inside the first (already committed) partition - forces a merge-append there
            execute(
                    "insert into pu (ts, x) select timestamp_sequence(1, 2*60*1000000L) ts, x" +
                            " from long_sequence(20)"
            );

            update("update pu set v = x * 100 where x <= 10");

            assertQuery("select count() from pu where (x <= 10 and v != x * 100) or (x > 10 and v is not null)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");

            assertQuery("select count() from pu where v is not null")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n30\n");
        });
    }

    @Test
    public void testUpdateReadonlyFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            SqlExecutionContext roExecutionContext = createReadOnlyExecutionContext();

            try {
                execute("UPDATE up SET x = x WHERE x > 1 and x < 4", roExecutionContext);
                Assert.fail();
            } catch (CairoException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "permission denied");
            }
        });
    }

    @Test
    public void testUpdateReadonlyFailsAtExecutionTime() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(2))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            if (walEnabled) {
                drainWalQueue();
            }

            SqlExecutionContext allowAllExecutionContext = createAllowAllExecutionContext();
            SqlExecutionContext readOnlyExecutionContext = createReadOnlyExecutionContext();

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery cc = compiler.compile("UPDATE up SET x = 10", allowAllExecutionContext);
                Assert.assertEquals(CompiledQuery.UPDATE, cc.getType());
                try (UpdateOperation updateOperation = cc.getUpdateOperation()) {
                    try {
                        applyUpdate(updateOperation, readOnlyExecutionContext);
                        Assert.fail();
                    } catch (CairoException ex) {
                        TestUtils.assertContains(ex.getFlyweightMessage(), "permission denied");
                    }
                }
            }

            if (walEnabled) {
                drainWalQueue();
            }

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t2
                            """);
        });
    }

    @Test
    public void testUpdateRejectsWalTableWithParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO up VALUES ('2024-01-01T00:00:00', 1), ('2024-01-02T00:00:00', 2)");
            execute("ALTER TABLE up CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // Rejected at compile time, even when the filter targets only the native partition:
            // the table has a read-only parquet partition.
            assertExceptionNoLeakCheck(
                    "UPDATE up SET x = 10 WHERE ts = '2024-01-02T00:00:00'",
                    7,
                    "cannot update table with parquet partitions [table=up, partition=2024-01-01]"
            );
            assertExceptionNoLeakCheck(
                    "UPDATE up SET x = 10",
                    7,
                    "cannot update table with parquet partitions [table=up, partition=2024-01-01]"
            );
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("up")));
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            """);

            // Once no parquet partition is left, UPDATE is accepted again.
            execute("ALTER TABLE up CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            drainWalQueue();
            update("UPDATE up SET x = 10");
            drainWalQueue();
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t10
                            2024-01-02T00:00:00.000000Z\t10
                            """);
        });
    }

    @Test
    public void testUpdateRenamedSymbol() throws Exception {
        Assume.assumeTrue(walEnabled);
        assertMemoryLeak(() -> {
            execute(
                    "create table test (ts timestamp, x int, y string, sym symbol, symi symbol index) timestamp(ts) partition by DAY WAL"
            );
            execute("insert into test select timestamp_sequence('2022-02-24T01:01', 1000000L * 60 * 60), x, 'a', 'abc', 'i' from long_sequence(5)");

            execute("alter table test add column abc int");
            execute("alter table test drop column x");
            execute("alter table test rename column y to xxx");
            execute("alter table test alter column sym add index");
            execute("alter table test dedup enable upsert keys(ts)");
            execute("alter table test dedup disable");
            execute("alter table test drop partition list '2022-02-23'");
            execute("alter table test detach partition list '2022-02-23'");
            execute("alter table test attach partition list '2022-02-23'");
            execute("alter table test alter column sym cache");
            execute("alter table test alter column symi drop index");
            execute("alter table test set type bypass wal");
            update("update test set sym = '2' where sym = '1'");

            drainWalQueue();

            assertQuery("test")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\txxx\tsym\tsymi\tabc
                            2022-02-24T01:01:00.000000Z\ta\tabc\ti\tnull
                            2022-02-24T02:01:00.000000Z\ta\tabc\ti\tnull
                            2022-02-24T03:01:00.000000Z\ta\tabc\ti\tnull
                            2022-02-24T04:01:00.000000Z\ta\tabc\ti\tnull
                            2022-02-24T05:01:00.000000Z\ta\tabc\ti\tnull
                            """);

        });
    }

    @Test
    public void testUpdateSetsAllNullCase() throws Exception {
        // UPDATE copies the all-NULL CASE into an INT column. On a WAL table the apply job runs the
        // copy, so a CASE that threw on read suspended the table and left the next INSERT unapplied.
        assertMemoryLeak(() -> {
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                for (String value : new String[]{"CASE WHEN c > 0 THEN NULL END", "(CASE WHEN c > 0 THEN NULL END)::int"}) {
                    execute("CREATE TABLE u (ts TIMESTAMP, c INT) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                    execute("""
                            INSERT INTO u VALUES
                              ('2026-04-01T00:00:00.000000Z', 7),
                              ('2026-04-01T00:01:00.000000Z', -7),
                              ('2026-04-01T00:02:00.000000Z', NULL)""");
                    drainWalQueue();
                    execute("UPDATE u SET c = " + value);
                    execute("INSERT INTO u VALUES ('2026-04-01T00:03:00.000000Z', 8)");
                    drainWalQueue();
                    assertQuery("SELECT ts, c FROM u")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    ts\tc
                                    2026-04-01T00:00:00.000000Z\tnull
                                    2026-04-01T00:01:00.000000Z\tnull
                                    2026-04-01T00:02:00.000000Z\tnull
                                    2026-04-01T00:03:00.000000Z\t8
                                    """);
                    if ("WAL".equals(walMode)) {
                        assertQuery("SELECT suspended FROM wal_tables() WHERE name = 'u'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .returns("""
                                        suspended
                                        false
                                        """);
                    }
                    execute("DROP TABLE u");
                }
            }
        });
    }

    @Test
    public void testUpdateSinglePartitionColumnTopAndAroundDense() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x - 1 as int) x" +
                    " from long_sequence(10))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            // Bump table version
            execute("alter table up add column y long");
            execute("insert into up select * from " +
                    " (select timestamp_sequence(100000000, 1000000) ts," +
                    " cast(x - 1 as int) + 10 as x," +
                    " cast(x * 10 as long) as y" +
                    " from long_sequence(5))");

            update("UPDATE up SET y = 42 where x = 9 or x = 10 or x = 11");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t0\tnull
                            1970-01-01T00:00:01.000000Z\t1\tnull
                            1970-01-01T00:00:02.000000Z\t2\tnull
                            1970-01-01T00:00:03.000000Z\t3\tnull
                            1970-01-01T00:00:04.000000Z\t4\tnull
                            1970-01-01T00:00:05.000000Z\t5\tnull
                            1970-01-01T00:00:06.000000Z\t6\tnull
                            1970-01-01T00:00:07.000000Z\t7\tnull
                            1970-01-01T00:00:08.000000Z\t8\tnull
                            1970-01-01T00:00:09.000000Z\t9\t42
                            1970-01-01T00:01:40.000000Z\t10\t42
                            1970-01-01T00:01:41.000000Z\t11\t42
                            1970-01-01T00:01:42.000000Z\t12\t30
                            1970-01-01T00:01:43.000000Z\t13\t40
                            1970-01-01T00:01:44.000000Z\t14\t50
                            """);
        });
    }

    @Test
    public void testUpdateSinglePartitionColumnTopAndAroundSparse() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x - 1 as int) x" +
                    " from long_sequence(10))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            // Bump table version
            execute("alter table up add column y long", sqlExecutionContext);
            execute("insert into up select * from " +
                    " (select timestamp_sequence(100000000, 1000000) ts," +
                    " cast(x - 1 as int) + 10 as x," +
                    " cast(x * 10 as long) as y" +
                    " from long_sequence(5))", sqlExecutionContext);

            update("UPDATE up SET y = 42 where x = 5 or x = 7 or x = 10 or x = 13 or x = 14");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t0\tnull
                            1970-01-01T00:00:01.000000Z\t1\tnull
                            1970-01-01T00:00:02.000000Z\t2\tnull
                            1970-01-01T00:00:03.000000Z\t3\tnull
                            1970-01-01T00:00:04.000000Z\t4\tnull
                            1970-01-01T00:00:05.000000Z\t5\t42
                            1970-01-01T00:00:06.000000Z\t6\tnull
                            1970-01-01T00:00:07.000000Z\t7\t42
                            1970-01-01T00:00:08.000000Z\t8\tnull
                            1970-01-01T00:00:09.000000Z\t9\tnull
                            1970-01-01T00:01:40.000000Z\t10\t42
                            1970-01-01T00:01:41.000000Z\t11\t20
                            1970-01-01T00:01:42.000000Z\t12\t30
                            1970-01-01T00:01:43.000000Z\t13\t42
                            1970-01-01T00:01:44.000000Z\t14\t42
                            """);
        });
    }

    @Test
    public void testUpdateSinglePartitionEmptyColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 100000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(10))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));
            execute("alter table up add column y long", sqlExecutionContext);

            update("UPDATE up SET y = 42 where x = 2 or x = 4 or x = 6 or x = 8 or x = 13");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t1\tnull
                            1970-01-01T00:01:40.000000Z\t2\t42
                            1970-01-01T00:03:20.000000Z\t3\tnull
                            1970-01-01T00:05:00.000000Z\t4\t42
                            1970-01-01T00:06:40.000000Z\t5\tnull
                            1970-01-01T00:08:20.000000Z\t6\t42
                            1970-01-01T00:10:00.000000Z\t7\tnull
                            1970-01-01T00:11:40.000000Z\t8\t42
                            1970-01-01T00:13:20.000000Z\t9\tnull
                            1970-01-01T00:15:00.000000Z\t10\tnull
                            """);
        });
    }

    @Test
    public void testUpdateSinglePartitionGapAroundColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x - 1 as int) x" +
                    " from long_sequence(10))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            // Bump table version
            execute("alter table up add column y long", sqlExecutionContext);
            execute("insert into up select * from " +
                    " (select timestamp_sequence(100000000, 1000000) ts," +
                    " cast(x - 1 as int) + 10 as x," +
                    " cast(x * 10 as long) as y" +
                    " from long_sequence(5))", sqlExecutionContext);

            update("UPDATE up SET y = 42 where x = 6 or x = 8 or x = 12 or x = 14");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t0\tnull
                            1970-01-01T00:00:01.000000Z\t1\tnull
                            1970-01-01T00:00:02.000000Z\t2\tnull
                            1970-01-01T00:00:03.000000Z\t3\tnull
                            1970-01-01T00:00:04.000000Z\t4\tnull
                            1970-01-01T00:00:05.000000Z\t5\tnull
                            1970-01-01T00:00:06.000000Z\t6\t42
                            1970-01-01T00:00:07.000000Z\t7\tnull
                            1970-01-01T00:00:08.000000Z\t8\t42
                            1970-01-01T00:00:09.000000Z\t9\tnull
                            1970-01-01T00:01:40.000000Z\t10\t10
                            1970-01-01T00:01:41.000000Z\t11\t20
                            1970-01-01T00:01:42.000000Z\t12\t42
                            1970-01-01T00:01:43.000000Z\t13\t40
                            1970-01-01T00:01:44.000000Z\t14\t42
                            """);
        });
    }

    @Test
    public void testUpdateString() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select" +
                            " rnd_str('foo','bar') as s," +
                            " timestamp_sequence(0, 1000000) ts," +
                            " x" +
                            " from long_sequence(5)) timestamp(ts)" + (walEnabled ? " partition by DAY WAL" : ""),
                    sqlExecutionContext
            );

            // char
            update("update up set s = 'a' where s = 'bar'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            s\tts\tx
                            foo\t1970-01-01T00:00:00.000000Z\t1
                            foo\t1970-01-01T00:00:01.000000Z\t2
                            a\t1970-01-01T00:00:02.000000Z\t3
                            a\t1970-01-01T00:00:03.000000Z\t4
                            a\t1970-01-01T00:00:04.000000Z\t5
                            """);

            // string
            update("update up set s = 'baz' where s = 'a'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            s\tts\tx
                            foo\t1970-01-01T00:00:00.000000Z\t1
                            foo\t1970-01-01T00:00:01.000000Z\t2
                            baz\t1970-01-01T00:00:02.000000Z\t3
                            baz\t1970-01-01T00:00:03.000000Z\t4
                            baz\t1970-01-01T00:00:04.000000Z\t5
                            """);

            // UUID
            update("update up set s = cast('11111111-1111-1111-1111-111111111111' as uuid) where s = 'baz'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            s\tts\tx
                            foo\t1970-01-01T00:00:00.000000Z\t1
                            foo\t1970-01-01T00:00:01.000000Z\t2
                            11111111-1111-1111-1111-111111111111\t1970-01-01T00:00:02.000000Z\t3
                            11111111-1111-1111-1111-111111111111\t1970-01-01T00:00:03.000000Z\t4
                            11111111-1111-1111-1111-111111111111\t1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateStringColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET str1 = 'questdb' WHERE ts > '1970-01-01T08' and lng2 % 2 = 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tstr1\tlng2
                            1970-01-01T00:00:00.000000Z\t15\t1
                            1970-01-01T06:00:00.000000Z\t15\t2
                            1970-01-01T12:00:00.000000Z\tquestdb\t3
                            1970-01-01T18:00:00.000000Z\t1\t4
                            1970-01-02T00:00:00.000000Z\tquestdb\t5
                            1970-01-02T06:00:00.000000Z\t1\t6
                            1970-01-02T12:00:00.000000Z\tquestdb\t7
                            1970-01-02T18:00:00.000000Z\t\t8
                            1970-01-03T00:00:00.000000Z\tquestdb\t9
                            1970-01-03T06:00:00.000000Z\t\t10
                            """);
        });
    }

    @Test
    public void testUpdateStringColumnPageSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x as lng2" +
                    " from long_sequence(100000)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET str1 = 'questdb' WHERE ts between '1970-01-01T08' and '1970-01-01T12' and lng2 % 2 = 1");
            assertQuery("select count() from up where str1 = 'questdb'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            7201
                            """);
            assertQuery("select count() from up where ts between '1970-01-01T08' and '1970-01-01T12' and lng2 % 2 = 1")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            7201
                            """);
        });
    }

    @Test
    public void testUpdateStringColumnUpdate1Value() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 30 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            execute("alter table up add column str2 string", sqlExecutionContext);

            execute("insert into up select * from " +
                    " (select timestamp_sequence('1970-01-01T00:30', 6 * 60 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x + 10 as lng2," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str2" +
                    " from long_sequence(10))", sqlExecutionContext);

            update("UPDATE up SET str1 = 'questdb2', str2 = 'questdb2' WHERE ts = '1970-01-01T01:18:00.000000Z'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tstr1\tlng2\tstr2
                            1970-01-01T00:00:00.000000Z\t15\t1\t
                            1970-01-01T00:03:00.000000Z\t15\t2\t
                            1970-01-01T00:06:00.000000Z\t\t3\t
                            1970-01-01T00:09:00.000000Z\t1\t4\t
                            1970-01-01T00:12:00.000000Z\t1\t5\t
                            1970-01-01T00:15:00.000000Z\t1\t6\t
                            1970-01-01T00:18:00.000000Z\t190232\t7\t
                            1970-01-01T00:21:00.000000Z\t\t8\t
                            1970-01-01T00:24:00.000000Z\t15\t9\t
                            1970-01-01T00:27:00.000000Z\t\t10\t
                            1970-01-01T00:30:00.000000Z\t\t11\t190232
                            1970-01-01T00:36:00.000000Z\t\t12\t
                            1970-01-01T00:42:00.000000Z\t\t13\t15
                            1970-01-01T00:48:00.000000Z\t15\t14\t
                            1970-01-01T00:54:00.000000Z\trdgb\t15\t
                            1970-01-01T01:00:00.000000Z\t\t16\trdgb
                            1970-01-01T01:06:00.000000Z\t15\t17\t1
                            1970-01-01T01:12:00.000000Z\trdgb\t18\t
                            1970-01-01T01:18:00.000000Z\tquestdb2\t19\tquestdb2
                            1970-01-01T01:24:00.000000Z\t\t20\t15
                            """);
        });
    }

    @Test
    public void testUpdateStringColumnWithColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            execute("alter table up add column str2 string", sqlExecutionContext);
            execute("insert into up select * from " +
                    " (select timestamp_sequence(6*100000000000L, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x + 10 as lng2," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str2" +
                    " from long_sequence(5))", sqlExecutionContext);

            update("UPDATE up SET str1 = 'questdb1', str2 = 'questdb2' WHERE lng2 in (6, 8, 10, 12, 14)");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tstr1\tlng2\tstr2
                            1970-01-01T00:00:00.000000Z\t15\t1\t
                            1970-01-01T06:00:00.000000Z\t15\t2\t
                            1970-01-01T12:00:00.000000Z\t\t3\t
                            1970-01-01T18:00:00.000000Z\t1\t4\t
                            1970-01-02T00:00:00.000000Z\t1\t5\t
                            1970-01-02T06:00:00.000000Z\tquestdb1\t6\tquestdb2
                            1970-01-02T12:00:00.000000Z\t190232\t7\t
                            1970-01-02T18:00:00.000000Z\tquestdb1\t8\tquestdb2
                            1970-01-03T00:00:00.000000Z\t15\t9\t
                            1970-01-03T06:00:00.000000Z\tquestdb1\t10\tquestdb2
                            1970-01-07T22:40:00.000000Z\t\t11\t190232
                            1970-01-08T04:40:00.000000Z\tquestdb1\t12\tquestdb2
                            1970-01-08T10:40:00.000000Z\t\t13\t15
                            1970-01-08T16:40:00.000000Z\tquestdb1\t14\tquestdb2
                            1970-01-08T22:40:00.000000Z\trdgb\t15\t
                            """);
        });
    }

    @Test
    public void testUpdateStringFixedColumnPageSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_str('15', null, '190232', 'rdgb', '', '1') as str1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET str1 = concat('questdb', str1), lng2 = -1 WHERE ts > '1970-01-01T08' and lng2 % 2 = 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tstr1\tlng2
                            1970-01-01T00:00:00.000000Z\t15\t1
                            1970-01-01T06:00:00.000000Z\t15\t2
                            1970-01-01T12:00:00.000000Z\tquestdb\t-1
                            1970-01-01T18:00:00.000000Z\t1\t4
                            1970-01-02T00:00:00.000000Z\tquestdb1\t-1
                            1970-01-02T06:00:00.000000Z\t1\t6
                            1970-01-02T12:00:00.000000Z\tquestdb190232\t-1
                            1970-01-02T18:00:00.000000Z\t\t8
                            1970-01-03T00:00:00.000000Z\tquestdb15\t-1
                            1970-01-03T06:00:00.000000Z\t\t10
                            """);
        });
    }

    @Test
    public void testUpdateStringToVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " timestamp_sequence(0, 1000000) ts1," +
                    " rnd_str(10,30,3) s" +
                    " from long_sequence(1000))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));
            execute("alter table up add column v varchar");

            update("UPDATE up SET v = s");

            final String expected = "count\n879\n";
            assertQuery("select count() from up where s is not null")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select count() from up where v is not null")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testUpdateSymbolToChar() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 1000000) ts," +
                            " rnd_symbol('ab', 'bc') sym," +
                            " cast(null as timestamp) ts2" +
                            " from long_sequence(5))" +
                            " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : "")
            );

            update("UPDATE up \n" +
                    "SET sym = NULLIF(CONCAT(to_str(ts2, 'yyyy-MM-dd'), 'n'), 'n')");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tts2
                            1970-01-01T00:00:00.000000Z\t\t
                            1970-01-01T00:00:01.000000Z\t\t
                            1970-01-01T00:00:02.000000Z\t\t
                            1970-01-01T00:00:03.000000Z\t\t
                            1970-01-01T00:00:04.000000Z\t\t
                            """);

            update("UPDATE up \n" +
                    "SET sym = COALESCE(CONCAT(to_str(ts2, 'yyyy-MM-dd'), 'n'), 'n')");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tts2
                            1970-01-01T00:00:00.000000Z\tn\t
                            1970-01-01T00:00:01.000000Z\tn\t
                            1970-01-01T00:00:02.000000Z\tn\t
                            1970-01-01T00:00:03.000000Z\tn\t
                            1970-01-01T00:00:04.000000Z\tn\t
                            """);
        });
    }

    @Test
    public void testUpdateSymbolToVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " timestamp_sequence(0, 1000000) ts1," +
                    " rnd_symbol(10,10,10,3) s" +
                    " from long_sequence(1000))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));
            execute("alter table up add column v varchar");

            update("UPDATE up SET v = s");

            final String expected = "count\n735\n";
            assertQuery("select count() from up where s is not null")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select count() from up where v is not null")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testUpdateSymbolWithNotEqualsInWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol)" +
                    " timestamp(ts)" + (walEnabled ? " partition by DAY WAL" : ""));
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            Assert.assertEquals(2, update("UPDATE up SET symCol = 'VTJ' WHERE symCol != 'WCP'"));

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            VTJ\t1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateTableNameCaseInsensitive() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("update UP set x = null where ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t2
                            1970-01-01T00:00:02.000000Z\tnull
                            1970-01-01T00:00:03.000000Z\tnull
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateTableNameContainsSpace() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table \"віт ер\" as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE \"віт ер\" SET X = null WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("\"віт ер\"")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t2
                            1970-01-01T00:00:02.000000Z\tnull
                            1970-01-01T00:00:03.000000Z\tnull
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateTableWithoutDesignatedTimestamp() throws Exception {
        //this test makes sense for non-WAL tables only, WAL table has to be partitioned
        // and table cannot be partitioned without designated timestamp
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))");

            update("UPDATE up SET x = 12");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t12
                            1970-01-01T00:00:01.000000Z\t12
                            1970-01-01T00:00:02.000000Z\t12
                            1970-01-01T00:00:03.000000Z\t12
                            1970-01-01T00:00:04.000000Z\t12
                            """);
        });
    }

    @Test
    public void testUpdateTimestampFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            assertQuery("UPDATE up SET ts = 1")
                    .fails(14, "Designated timestamp column cannot be updated");
        });
    }

    @Test
    public void testUpdateTimestampFromDesignatedTimestamp() throws Exception {
        // The UPDATE passes the designated timestamp it assigns to a TIMESTAMP or a TIMESTAMP_NS column through
        // unconverted, so the column keeps the designation, and converts its precision as it writes TIMESTAMP_NS.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up (ts TIMESTAMP, tsm TIMESTAMP, tsn TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY" + (walEnabled ? " WAL" : ""));
            execute("""
                    INSERT INTO up VALUES
                        ('1970-01-01T00:00:00.000001Z', NULL, NULL),
                        ('2024-01-01T00:00:00.000000Z', NULL, NULL),
                        ('2024-02-29T12:00:00.000001Z', NULL, NULL)
                    """);
            assertUpdateTimestampIndex("UPDATE up SET tsm = ts", 0);
            assertUpdateTimestampIndex("UPDATE up SET tsn = ts", 0);

            update("UPDATE up SET tsm = ts, tsn = ts WHERE ts > '1970-01-01T00:00:00.000001Z'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ttsm\ttsn
                            1970-01-01T00:00:00.000001Z\t\t
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000000Z
                            2024-02-29T12:00:00.000001Z\t2024-02-29T12:00:00.000001Z\t2024-02-29T12:00:00.000001000Z
                            """);

            update("UPDATE up SET tsn = ts");

            assertQuery("SELECT ts, tsn FROM up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ttsn
                            1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001000Z
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000000Z
                            2024-02-29T12:00:00.000001Z\t2024-02-29T12:00:00.000001000Z
                            """);
        });
    }

    @Test
    public void testUpdateTimestampToStringLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " timestamp_sequence(0, 1000000) ts1" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET ts1 = '1970-02-01' WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tts1
                            1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:01.000000Z
                            1970-01-01T00:00:02.000000Z\t1970-02-01T00:00:00.000000Z
                            1970-01-01T00:00:03.000000Z\t1970-02-01T00:00:00.000000Z
                            1970-01-01T00:00:04.000000Z\t1970-01-01T00:00:04.000000Z
                            """);
        });
    }

    @Test
    public void testUpdateTimestampToSymbolLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " timestamp_sequence(0, 1000000) ts1, " +
                    " cast(to_str(timestamp_sequence(1000000, 1000000), 'yyyy-MM-ddTHH:mm:ss.SSSz') as symbol) as sym" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET ts1 = sym WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tts1\tsym
                            1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:01.000Z
                            1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:02.000Z
                            1970-01-01T00:00:02.000000Z\t1970-01-01T00:00:03.000000Z\t1970-01-01T00:00:03.000Z
                            1970-01-01T00:00:03.000000Z\t1970-01-01T00:00:04.000000Z\t1970-01-01T00:00:04.000Z
                            1970-01-01T00:00:04.000000Z\t1970-01-01T00:00:04.000000Z\t1970-01-01T00:00:05.000Z
                            """);
        });
    }

    @Test
    public void testUpdateTimestampToVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " timestamp_sequence(0, 1000000) ts1," +
                    " '1970-02-01'::varchar v" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET ts1 = v WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tts1\tv
                            1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z\t1970-02-01
                            1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:01.000000Z\t1970-02-01
                            1970-01-01T00:00:02.000000Z\t1970-02-01T00:00:00.000000Z\t1970-02-01
                            1970-01-01T00:00:03.000000Z\t1970-02-01T00:00:00.000000Z\t1970-02-01
                            1970-01-01T00:00:04.000000Z\t1970-01-01T00:00:04.000000Z\t1970-02-01
                            """);
        });
    }

    @Test
    public void testUpdateToBindVar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(2))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            sqlExecutionContext.getBindVariableService().setInt(0, 100);
            update("UPDATE up SET x = $1 WHERE x > 1 and x < 4");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t100
                            """);
        });
    }

    @Test
    public void testUpdateToNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET x = null WHERE ts > '1970-01-01T00:00:01' and ts < '1970-01-01T00:00:04'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t2
                            1970-01-01T00:00:02.000000Z\tnull
                            1970-01-01T00:00:03.000000Z\tnull
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateUnsupportedKeyword() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol)" +
                    " timestamp(ts)" + (walEnabled ? " partition by DAY WAL" : ""));

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            execute("create table t2 as" +
                    " (select rnd_symbol(3,3,3,3) as symCol2, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol2)" +
                    " timestamp(ts)");

            assertQuery("t2")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol2\tts\tx
                            XUX\t1970-01-01T00:00:00.000000Z\t1
                            IBB\t1970-01-01T00:00:01.000000Z\t2
                            IBB\t1970-01-01T00:00:02.000000Z\t3
                            GZS\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            assertQuery("UPDATE up SET symCol = 'VTJ' JOIN t2 ON up.x = t2.x")
                    .fails(29, "FROM, WHERE or EOF expected");
        });
    }

    @Test
    public void testUpdateVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select" +
                            " rnd_varchar('foo','bar') as v," +
                            " timestamp_sequence(0, 1000000) ts," +
                            " x" +
                            " from long_sequence(5)) timestamp(ts)" + (walEnabled ? " partition by DAY WAL" : ""),
                    sqlExecutionContext
            );

            // char
            update("update up set v = 'a' where v = 'bar'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            v\tts\tx
                            foo\t1970-01-01T00:00:00.000000Z\t1
                            foo\t1970-01-01T00:00:01.000000Z\t2
                            a\t1970-01-01T00:00:02.000000Z\t3
                            a\t1970-01-01T00:00:03.000000Z\t4
                            a\t1970-01-01T00:00:04.000000Z\t5
                            """);

            // string
            update("update up set v = 'baz' where v = 'a'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            v\tts\tx
                            foo\t1970-01-01T00:00:00.000000Z\t1
                            foo\t1970-01-01T00:00:01.000000Z\t2
                            baz\t1970-01-01T00:00:02.000000Z\t3
                            baz\t1970-01-01T00:00:03.000000Z\t4
                            baz\t1970-01-01T00:00:04.000000Z\t5
                            """);

            // UUID
            update("update up set v = cast('11111111-1111-1111-1111-111111111111' as uuid) where v = 'baz'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            v\tts\tx
                            foo\t1970-01-01T00:00:00.000000Z\t1
                            foo\t1970-01-01T00:00:01.000000Z\t2
                            11111111-1111-1111-1111-111111111111\t1970-01-01T00:00:02.000000Z\t3
                            11111111-1111-1111-1111-111111111111\t1970-01-01T00:00:03.000000Z\t4
                            11111111-1111-1111-1111-111111111111\t1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateVarcharColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET v1 = 'questdb' WHERE ts > '1970-01-01T08' and lng2 % 2 = 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv1\tlng2
                            1970-01-01T00:00:00.000000Z\t15\t1
                            1970-01-01T06:00:00.000000Z\t15\t2
                            1970-01-01T12:00:00.000000Z\tquestdb\t3
                            1970-01-01T18:00:00.000000Z\t1\t4
                            1970-01-02T00:00:00.000000Z\tquestdb\t5
                            1970-01-02T06:00:00.000000Z\t1\t6
                            1970-01-02T12:00:00.000000Z\tquestdb\t7
                            1970-01-02T18:00:00.000000Z\t\t8
                            1970-01-03T00:00:00.000000Z\tquestdb\t9
                            1970-01-03T06:00:00.000000Z\t\t10
                            """);
        });
    }

    @Test
    public void testUpdateVarcharColumnPageSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000L) ts," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v1," +
                    " x as lng2" +
                    " from long_sequence(100000)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET v1 = 'questdb' WHERE ts between '1970-01-01T08' and '1970-01-01T12' and lng2 % 2 = 1");
            assertQuery("select count() from up where v1 = 'questdb'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            7201
                            """);
            assertQuery("select count() from up where ts between '1970-01-01T08' and '1970-01-01T12' and lng2 % 2 = 1")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            7201
                            """);
        });
    }

    @Test
    public void testUpdateVarcharColumnUpdate1Value() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 30 * 1000000L) ts," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            execute("alter table up add column v2 varchar", sqlExecutionContext);

            execute("insert into up select * from " +
                    " (select timestamp_sequence('1970-01-01T00:30', 6 * 60 * 1000000L) ts," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v1," +
                    " x + 10 as lng2," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v2" +
                    " from long_sequence(10))", sqlExecutionContext);

            update("UPDATE up SET v1 = 'questdb2', v2 = 'questdb2' WHERE ts = '1970-01-01T01:18:00.000000Z'");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv1\tlng2\tv2
                            1970-01-01T00:00:00.000000Z\t15\t1\t
                            1970-01-01T00:03:00.000000Z\t15\t2\t
                            1970-01-01T00:06:00.000000Z\t\t3\t
                            1970-01-01T00:09:00.000000Z\t1\t4\t
                            1970-01-01T00:12:00.000000Z\t1\t5\t
                            1970-01-01T00:15:00.000000Z\t1\t6\t
                            1970-01-01T00:18:00.000000Z\t190232\t7\t
                            1970-01-01T00:21:00.000000Z\t\t8\t
                            1970-01-01T00:24:00.000000Z\t15\t9\t
                            1970-01-01T00:27:00.000000Z\t\t10\t
                            1970-01-01T00:30:00.000000Z\t\t11\t190232
                            1970-01-01T00:36:00.000000Z\t\t12\t
                            1970-01-01T00:42:00.000000Z\t\t13\t15
                            1970-01-01T00:48:00.000000Z\t15\t14\t
                            1970-01-01T00:54:00.000000Z\trdgb\t15\t
                            1970-01-01T01:00:00.000000Z\t\t16\trdgb
                            1970-01-01T01:06:00.000000Z\t15\t17\t1
                            1970-01-01T01:12:00.000000Z\trdgb\t18\t
                            1970-01-01T01:18:00.000000Z\tquestdb2\t19\tquestdb2
                            1970-01-01T01:24:00.000000Z\t\t20\t15
                            """);
        });
    }

    @Test
    public void testUpdateVarcharColumnWithColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            execute("alter table up add column v2 varchar");
            execute("insert into up select * from " +
                    " (select timestamp_sequence(6*100000000000L, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v1," +
                    " x + 10 as lng2," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v2" +
                    " from long_sequence(5))");

            update("UPDATE up SET v1 = 'questdb1', v2 = 'questdb2' WHERE lng2 in (6, 8, 10, 12, 14)");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv1\tlng2\tv2
                            1970-01-01T00:00:00.000000Z\t15\t1\t
                            1970-01-01T06:00:00.000000Z\t15\t2\t
                            1970-01-01T12:00:00.000000Z\t\t3\t
                            1970-01-01T18:00:00.000000Z\t1\t4\t
                            1970-01-02T00:00:00.000000Z\t1\t5\t
                            1970-01-02T06:00:00.000000Z\tquestdb1\t6\tquestdb2
                            1970-01-02T12:00:00.000000Z\t190232\t7\t
                            1970-01-02T18:00:00.000000Z\tquestdb1\t8\tquestdb2
                            1970-01-03T00:00:00.000000Z\t15\t9\t
                            1970-01-03T06:00:00.000000Z\tquestdb1\t10\tquestdb2
                            1970-01-07T22:40:00.000000Z\t\t11\t190232
                            1970-01-08T04:40:00.000000Z\tquestdb1\t12\tquestdb2
                            1970-01-08T10:40:00.000000Z\t\t13\t15
                            1970-01-08T16:40:00.000000Z\tquestdb1\t14\tquestdb2
                            1970-01-08T22:40:00.000000Z\trdgb\t15\t
                            """);
        });
    }

    @Test
    public void testUpdateVarcharColumnWithColumnTopLoweredByLaterUpdate() throws Exception {
        assertMemoryLeak(() -> {
            final String wal = walEnabled ? " WAL" : "";
            execute("""
                    CREATE TABLE up AS (
                        SELECT timestamp_sequence(0, 4 * 60 * 60 * 1_000_000L) ts,
                            x lng2,
                            rnd_bin(10, 20, 2) b0,
                            rnd_double_array(1) a0
                        FROM long_sequence(12)
                    ) TIMESTAMP(ts) PARTITION BY DAY""" + wal);
            drainWalQueue();
            // The reference table has every column from the start, so it has no column tops.
            execute("""
                    CREATE TABLE ref (
                        ts TIMESTAMP, lng2 LONG, b0 BINARY, a0 DOUBLE[],
                        v VARCHAR, s STRING, b BINARY, a DOUBLE[]
                    ) TIMESTAMP(ts) PARTITION BY DAY""" + wal);
            execute("INSERT INTO ref(ts, lng2, b0, a0) SELECT ts, lng2, b0, a0 FROM up");

            execute("ALTER TABLE up ADD COLUMN v VARCHAR");
            execute("ALTER TABLE up ADD COLUMN s STRING");
            execute("ALTER TABLE up ADD COLUMN b BINARY");
            execute("ALTER TABLE up ADD COLUMN a DOUBLE[]");
            drainWalQueue();

            // The last partition gets two rows above its column top; a later update has to copy them.
            for (String table : new String[]{"ref", "up"}) {
                execute("INSERT INTO " + table + """
                         SELECT dateadd('h', x::INT, ts), 12 + x, b0, a0,
                            'pre-existing varchar value ' || x, 'pre-existing string value ' || x, b0, a0
                        FROM up CROSS JOIN long_sequence(2)
                        WHERE lng2 = 12""");
                drainWalQueue();
            }

            final String[] updates = {
                    // Create the column files in the first partition. In the second, lower the column top from row 6 to
                    // row 4 and write row 6, so the update copies row 7 while the new column top is still above row 0.
                    "SET v = 'long varchar value ' || lng2, s = 'long string value ' || lng2, b = b0, a = a0 WHERE lng2 IN (5, 11, 13)",
                    // Lower the column top of both partitions; the values above it move up the new files.
                    "SET v = 'another varchar value ' || lng2, s = 'another string value ' || lng2, b = b0, a = a0 WHERE lng2 IN (2, 8)",
                    // Write on both sides of the column top, adjacent rows and row 0 included, with NULL and empty values.
                    """
                    SET v = CASE lng2 % 3 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE 'third varchar value ' || lng2 END,
                        s = CASE lng2 % 3 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE 'third string value ' || lng2 END,
                        b = NULL, a = NULL
                    WHERE lng2 IN (1, 3, 4, 6, 7, 10, 13)""",
                    // The columns now start at row 0 of both partitions.
                    "SET v = 'final varchar value ' || lng2, s = 'final string value ' || lng2, b = b0, a = a0 WHERE lng2 IN (1, 9, 12, 14)",
            };
            for (String update : updates) {
                update("UPDATE ref " + update);
                update("UPDATE up " + update);
                drainWalQueue();
                assertSqlCursors("ref", "up");
            }
        });
    }

    @Test
    public void testUpdateVarcharFixedColumnPageSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 6 * 60 * 60 * 1000000L) ts," +
                    " rnd_varchar('15', null, '190232', 'rdgb', '', '1') as v1," +
                    " x as lng2" +
                    " from long_sequence(10)" +
                    " )" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET v1 = concat('questdb', v1), lng2 = -1 WHERE ts > '1970-01-01T08' and lng2 % 2 = 1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv1\tlng2
                            1970-01-01T00:00:00.000000Z\t15\t1
                            1970-01-01T06:00:00.000000Z\t15\t2
                            1970-01-01T12:00:00.000000Z\tquestdb\t-1
                            1970-01-01T18:00:00.000000Z\t1\t4
                            1970-01-02T00:00:00.000000Z\tquestdb1\t-1
                            1970-01-02T06:00:00.000000Z\t1\t6
                            1970-01-02T12:00:00.000000Z\tquestdb190232\t-1
                            1970-01-02T18:00:00.000000Z\t\t8
                            1970-01-03T00:00:00.000000Z\tquestdb15\t-1
                            1970-01-03T06:00:00.000000Z\t\t10
                            """);
        });
    }

    @Test
    public void testUpdateVarcharToString() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " timestamp_sequence(0, 1000000) ts1," +
                    " rnd_varchar(10,30,3) v" +
                    " from long_sequence(1000))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));
            execute("alter table up add column s string");

            update("UPDATE up SET s = v");

            final String expected = "count\n883\n";
            assertQuery("select count() from up where s is not null")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select count() from up where v is not null")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testUpdateWhereSubQueryOnViewRedefinedDuringStatementClosesStalePlan() throws Exception {
        // As testUpdateFromViewRedefinedDuringStatementClosesStalePlan, with the view read by a
        // sub-query of the WHERE clause. The sub-query joins, so its plan holds native memory from
        // the moment the compiler builds it, with or without JIT. The old view body yields no
        // value above 100, which updates no row, and the new body updates all three.
        assertUpdateClosesStalePlanAfterViewRedefined(
                "UPDATE upd SET w = 1 WHERE w < (SELECT count() FROM vw JOIN src ON vw.k = src.k WHERE vw.v > 100)",
                """
                        ts\tk\tw
                        2024-01-01T00:00:00.000000Z\t1\t1
                        2024-01-02T00:00:00.000000Z\t2\t1
                        2024-01-03T00:00:00.000000Z\t3\t1
                        """
        );
    }

    @Test
    public void testUpdateWith2TableJoinInWithClause() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            createTablesToJoin("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " rnd_symbol('a', 'b', 'c', null) s," +
                    " x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            update("WITH jn AS (select down1.y + down2.y AS sm, down1.s FROM down1 JOIN down2 ON down1.s = down2.s)" +
                    "UPDATE up SET x = sm" +
                    " FROM jn " +
                    " WHERE up.s = jn.s");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ts\tx
                            1970-01-01T00:00:00.000000Z\ta\t101
                            1970-01-01T00:00:01.000000Z\tc\t2
                            1970-01-01T00:00:02.000000Z\tb\t303
                            1970-01-01T00:00:03.000000Z\t\t505
                            1970-01-01T00:00:04.000000Z\tb\t303
                            """);
        });
    }

    @Test
    public void testUpdateWithBindVarInWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x" +
                    " from long_sequence(2))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            sqlExecutionContext.getBindVariableService().setInt(0, 2);
            update("UPDATE up SET x = 100 WHERE x < $1");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t100
                            1970-01-01T00:00:01.000000Z\t2
                            """);
        });
    }

    @Test
    public void testUpdateWithFilterAndFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x," +
                    " x as y" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET y = 10L * x WHERE x > 1 and x < 4");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t1\t1
                            1970-01-01T00:00:01.000000Z\t2\t20
                            1970-01-01T00:00:02.000000Z\t3\t30
                            1970-01-01T00:00:03.000000Z\t4\t4
                            1970-01-01T00:00:04.000000Z\t5\t5
                            """);
        });
    }

    @Test
    public void testUpdateWithFilterAndFunctionValueUpcast() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(x as int) x," +
                    " x as y" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET y = 10 * x WHERE x > 1 and x < 4");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            1970-01-01T00:00:00.000000Z\t1\t1
                            1970-01-01T00:00:01.000000Z\t2\t20
                            1970-01-01T00:00:02.000000Z\t3\t30
                            1970-01-01T00:00:03.000000Z\t4\t4
                            1970-01-01T00:00:04.000000Z\t5\t5
                            """);
        });
    }

    @Test
    public void testUpdateWithFullCrossJoin() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            execute("create table down as" +
                    " (select x * 100 as y," +
                    " timestamp_sequence(0, 1000000) ts" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            update("UPDATE up SET x = y" +
                    " FROM down " +
                    " WHERE up.x < 4;");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t100
                            1970-01-01T00:00:01.000000Z\t100
                            1970-01-01T00:00:02.000000Z\t100
                            1970-01-01T00:00:03.000000Z\t4
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateWithJoin() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            execute("create table down as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x * 100 as y" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            update("UPDATE up SET x = y + x" +
                    " FROM down " +
                    " WHERE up.ts = down.ts and x > 1 and x < 4");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t202
                            1970-01-01T00:00:02.000000Z\t303
                            1970-01-01T00:00:03.000000Z\t4
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateWithJoinAndPostJoinFilter() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            execute("create table down as" +
                    " (select x * 100 as y," +
                    " timestamp_sequence(0, 1000000) ts" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            update("UPDATE up SET x = y" +
                    " FROM down " +
                    " WHERE up.ts = down.ts and up.x < down.y and up.x < 4 and down.y > 100;");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t1
                            1970-01-01T00:00:01.000000Z\t200
                            1970-01-01T00:00:02.000000Z\t300
                            1970-01-01T00:00:03.000000Z\t4
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateWithJoinNoVirtual() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            execute("create table down as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x * 100 as y" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            update("UPDATE up SET x = y" +
                    " FROM down " +
                    " WHERE up.ts = down.ts and x < 4");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t100
                            1970-01-01T00:00:01.000000Z\t200
                            1970-01-01T00:00:02.000000Z\t300
                            1970-01-01T00:00:03.000000Z\t4
                            1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateWithJoinNotEquals() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " x * 100 as x" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            execute("create table down as" +
                    " (select x * 50 as y," +
                    " timestamp_sequence(0, 1000000) ts" +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY");

            update("UPDATE up SET x = y + 1" +
                    " FROM down " +
                    " WHERE up.x < down.y;");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            1970-01-01T00:00:00.000000Z\t151
                            1970-01-01T00:00:01.000000Z\t251
                            1970-01-01T00:00:02.000000Z\t300
                            1970-01-01T00:00:03.000000Z\t400
                            1970-01-01T00:00:04.000000Z\t500
                            """);
        });
    }

    @Test
    public void testUpdateWithJoinSetsColumnOfWiderType() throws Exception {
        // no joins in UPDATE for WAL tables yet
        assertMemoryLeak(() -> {
            execute("create table up (k int, l long, ts timestamp) timestamp(ts) partition by DAY BYPASS WAL");
            execute("create table down (k int, i int, l long, ts timestamp) timestamp(ts) partition by DAY BYPASS WAL");
            execute("insert into up values (1, 10, 0), (2, 20, 1_000_000), (3, 30, 2_000_000)");
            execute("insert into down values (1, 5, 500, 0), (3, null, 700, 1_000_000), (4, -7, 900, 2_000_000)");

            // the INT column of down widens to the LONG column of up, with NULL as NULL; k = 2 has no row in down
            update("UPDATE up SET l = down.i FROM down WHERE up.k = down.k");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            k\tl\tts
                            1\t5\t1970-01-01T00:00:00.000000Z
                            2\t20\t1970-01-01T00:00:01.000000Z
                            3\tnull\t1970-01-01T00:00:02.000000Z
                            """);

            // a LONG column of down sets the LONG column of up as it is
            update("UPDATE up SET l = down.l FROM down WHERE up.k = down.k");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            k\tl\tts
                            1\t500\t1970-01-01T00:00:00.000000Z
                            2\t20\t1970-01-01T00:00:01.000000Z
                            3\t700\t1970-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testUpdateWithJoinUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol)" +
                    " timestamp(ts)" + (walEnabled ? "partition by DAY WAL" : ""));

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            execute("create table t2 as" +
                    " (select rnd_symbol(3,3,3,3) as symCol2, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol2)" +
                    " timestamp(ts)");

            assertQuery("t2")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol2\tts\tx
                            XUX\t1970-01-01T00:00:00.000000Z\t1
                            IBB\t1970-01-01T00:00:01.000000Z\t2
                            IBB\t1970-01-01T00:00:02.000000Z\t3
                            GZS\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            assertQuery("UPDATE up SET symCol = 'VTJ' FROM t2 CROSS JOIN up ON up.x = t2.x")
                    .fails(37, "JOIN is not supported on UPDATE statement");
        });
    }

    @Test
    public void testUpdateWithLatestOnUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol)" +
                    " timestamp(ts)" + (walEnabled ? " partition by DAY WAL" : ""));

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            assertQuery("UPDATE up SET symCol = 'ABC' LATEST ON ts PARTITION BY symCol")
                    .fails(29, "FROM, WHERE or EOF expected");
        });
    }

    @Test
    public void testUpdateWithSubSelectUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol)" +
                    " timestamp(ts)" + (walEnabled ? " partition by DAY WAL" : ""));

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            execute("create table t2 as" +
                    " (select rnd_symbol(3,3,3,3) as symCol2, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol2)" +
                    " timestamp(ts)");

            assertQuery("t2")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol2\tts\tx
                            XUX\t1970-01-01T00:00:00.000000Z\t1
                            IBB\t1970-01-01T00:00:01.000000Z\t2
                            IBB\t1970-01-01T00:00:02.000000Z\t3
                            GZS\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            assertQuery("UPDATE up SET symCol = (select symCol2 from t2 where x = 4)")
                    .fails(24, "query is not allowed here");
        });
    }

    @Test
    public void testUpdateWithSymbolJoin() throws Exception {
        // this test makes sense for non-WAL tables only, no joins in UPDATE for WAL table yet
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol)" +
                    " timestamp(ts)");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            execute("create table t2 as" +
                    " (select rnd_symbol(3,3,3,3) as symCol2, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5)), index(symCol2)" +
                    " timestamp(ts)");

            assertQuery("t2")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol2\tts\tx
                            XUX\t1970-01-01T00:00:00.000000Z\t1
                            IBB\t1970-01-01T00:00:01.000000Z\t2
                            IBB\t1970-01-01T00:00:02.000000Z\t3
                            GZS\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            Assert.assertEquals(1, update("UPDATE up SET symCol = 'VTJ' FROM t2 WHERE up.symCol = t2.symCol2"));

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            VTJ\t1970-01-01T00:00:04.000000Z\t5
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampMicrosArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table metrics (id int, ts timestamp, value double, adjusted_ts timestamp) timestamp(ts) partition by day");

            long baseMicros = 1_704_067_200_000_000L; // 2024-01-01T00:00:00.000000

            execute("insert into metrics values " +
                    "(1, " + baseMicros + ", 10.0, null), " +
                    "(2, " + (baseMicros + 500_000L) + ", 20.0, null), " + // +500ms
                    "(3, " + (baseMicros + 1_000_000L) + ", 30.0, null)"); // +1s

            update("update metrics set adjusted_ts = ts + 2_000_000"); // +2 seconds in microseconds

            assertQuery("select * from metrics")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tts\tvalue\tadjusted_ts
                            1\t2024-01-01T00:00:00.000000Z\t10.0\t2024-01-01T00:00:02.000000Z
                            2\t2024-01-01T00:00:00.500000Z\t20.0\t2024-01-01T00:00:02.500000Z
                            3\t2024-01-01T00:00:01.000000Z\t30.0\t2024-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampMixedArithmetic_microsToNanos() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table metrics (id int, ts timestamp, value double, adjusted_ts_ns timestamp_ns) timestamp(ts) partition by day");

            long baseMicros = 1_704_067_200_000_000L; // 2024-01-01T00:00:00.000000

            execute("insert into metrics values " +
                    "(1, " + baseMicros + ", 10.0, null), " +
                    "(2, " + (baseMicros + 500_000L) + ", 20.0, null), " + // +500ms
                    "(3, " + (baseMicros + 1_000_000L) + ", 30.0, null)"); // +1s


            // +2 seconds in microseconds
            update("update metrics set adjusted_ts_ns = ts + 2_000_000");

            assertQuery("select * from metrics")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tts\tvalue\tadjusted_ts_ns
                            1\t2024-01-01T00:00:00.000000Z\t10.0\t2024-01-01T00:00:02.000000000Z
                            2\t2024-01-01T00:00:00.500000Z\t20.0\t2024-01-01T00:00:02.500000000Z
                            3\t2024-01-01T00:00:01.000000Z\t30.0\t2024-01-01T00:00:03.000000000Z
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampMixedArithmetic_nanosToMicros() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table metrics (id int, ts_ns timestamp_ns, value double, adjusted_ts timestamp) timestamp(ts_ns) partition by day");

            long baseNanos = 1_704_067_200_000_000_000L; // 2024-01-01T00:00:00.000000000

            execute("insert into metrics values " +
                    "(1, " + baseNanos + ", 10.0, null), " +
                    "(2, " + (baseNanos + 500_000_000L) + ", 20.0, null), " + // +500ms
                    "(3, " + (baseNanos + 1_000_000_000L) + ", 30.0, null)"); // +1s


            // +2 seconds in nanoseconds
            update("update metrics set adjusted_ts = ts_ns + 2_000_000_000");

            assertQuery("select * from metrics")
                    .noLeakCheck()
                    .timestamp("ts_ns")
                    .expectSize()
                    .returns("""
                            id\tts_ns\tvalue\tadjusted_ts
                            1\t2024-01-01T00:00:00.000000000Z\t10.0\t2024-01-01T00:00:02.000000Z
                            2\t2024-01-01T00:00:00.500000000Z\t20.0\t2024-01-01T00:00:02.500000Z
                            3\t2024-01-01T00:00:01.000000000Z\t30.0\t2024-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampNsArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table metrics (id int, ts timestamp_ns, value double, adjusted_ts timestamp_ns) timestamp(ts) partition by day");

            long baseNanos = 1_704_067_200_000_000_000L; // 2024-01-01T00:00:00.000000000

            execute("insert into metrics values " +
                    "(1, " + baseNanos + ", 10.0, null), " +
                    "(2, " + (baseNanos + 500_000_000L) + ", 20.0, null), " + // +500ms
                    "(3, " + (baseNanos + 1_000_000_000L) + ", 30.0, null)"); // +1s

            update("update metrics set adjusted_ts = ts + 2_000_000_000"); // +2 seconds in nanoseconds

            assertQuery("select * from metrics")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tts\tvalue\tadjusted_ts
                            1\t2024-01-01T00:00:00.000000000Z\t10.0\t2024-01-01T00:00:02.000000000Z
                            2\t2024-01-01T00:00:00.500000000Z\t20.0\t2024-01-01T00:00:02.500000000Z
                            3\t2024-01-01T00:00:01.000000000Z\t30.0\t2024-01-01T00:00:03.000000000Z
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampNsComparisons() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table sensors (sensor_id int, ts_nano timestamp_ns, reading double, status symbol) timestamp(ts_nano) partition by day");

            long baseNanos = 1_640_995_200_000_000_000L; // 2022-01-01T00:00:00.000000000

            execute("insert into sensors values " +
                    "(1, " + baseNanos + ", 25.5, 'active'), " +
                    "(2, " + (baseNanos + 1_111_111L) + ", 26.0, 'active'), " + // +1.111111ms
                    "(3, " + (baseNanos + 999_999_999L) + ", 27.0, 'active'), " + // +999.999999ms
                    "(4, " + (baseNanos + 1_000_000_000L) + ", 28.0, 'inactive'), " + // +1s exactly
                    "(5, " + (baseNanos + 1_000_000_123L) + ", 29.0, 'active')"); // +1.000000123s

            long result = update("update sensors set status = 'calibrated' " +
                    "where ts_nano < " + (baseNanos + 1_000_000_000L));

            Assert.assertEquals(3, result);

            assertQuery("select * from sensors")
                    .noLeakCheck()
                    .timestamp("ts_nano")
                    .expectSize()
                    .returns("""
                            sensor_id\tts_nano\treading\tstatus
                            1\t2022-01-01T00:00:00.000000000Z\t25.5\tcalibrated
                            2\t2022-01-01T00:00:00.001111111Z\t26.0\tcalibrated
                            3\t2022-01-01T00:00:00.999999999Z\t27.0\tcalibrated
                            4\t2022-01-01T00:00:01.000000000Z\t28.0\tinactive
                            5\t2022-01-01T00:00:01.000000123Z\t29.0\tactive
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampNsMixedPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table events (id int, ts_nano timestamp_ns, ts_micro timestamp, type symbol) timestamp(ts_nano) partition by day");

            long baseMicros = 1_577_836_800_123_456L; // 2020-01-01T00:00:00.123456
            long baseNanos = baseMicros * 1000;

            execute("insert into events values " +
                    "(1, " + baseNanos + ", " + baseMicros + ", 'A'), " +
                    "(2, " + (baseNanos + 789L) + ", " + baseMicros + ", 'B'), " + // +789ns (same microsecond)
                    "(3, " + ((baseMicros + 1000) * 1000) + ", " + (baseMicros + 1000) + ", 'C')"); // +1ms

            update("update events set type = 'precise' " +
                    "where ts_nano != ts_micro::timestamp_ns");

            assertQuery("select * from events")
                    .noLeakCheck()
                    .timestamp("ts_nano")
                    .expectSize()
                    .returns("""
                            id\tts_nano\tts_micro\ttype
                            1\t2020-01-01T00:00:00.123456000Z\t2020-01-01T00:00:00.123456Z\tA
                            2\t2020-01-01T00:00:00.123456789Z\t2020-01-01T00:00:00.123456Z\tprecise
                            3\t2020-01-01T00:00:00.124456000Z\t2020-01-01T00:00:00.124456Z\tC
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampNsNulls() throws Exception {
        assertMemoryLeak(() -> {
            long baseNanos = 1_672_531_200_000_000_000L; // 2023-01-01T00:00:00.000000000

            execute("create table logs (id int, ts_nano timestamp_ns, message string, level symbol)");

            execute("insert into logs values " +
                    "(1, " + baseNanos + ", 'Started', 'INFO'), " +
                    "(2, null, 'Error occurred', 'ERROR'), " +
                    "(3, " + (baseNanos + 1_000_000_000L) + ", 'Processing', 'DEBUG'), " +
                    "(4, null, 'Warning issued', 'WARN')");

            long result = update("update logs set level = 'UNKNOWN', ts_nano = " + (baseNanos + 5_000_000_000L) +
                    " where ts_nano is null");

            Assert.assertEquals(2, result);

            assertQuery("select * from logs")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tts_nano\tmessage\tlevel
                            1\t2023-01-01T00:00:00.000000000Z\tStarted\tINFO
                            2\t2023-01-01T00:00:05.000000000Z\tError occurred\tUNKNOWN
                            3\t2023-01-01T00:00:01.000000000Z\tProcessing\tDEBUG
                            4\t2023-01-01T00:00:05.000000000Z\tWarning issued\tUNKNOWN
                            """);
        });
    }

    @Test
    public void testUpdateWithTimestampNsWhereClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table events (id int, ts_nano timestamp_ns, status symbol, value double) timestamp(ts_nano) partition by day");

            long baseNanos = 1_577_836_800_000_000_000L; // 2020-01-01T00:00:00.000000000

            execute("insert into events values " +
                    "(1, " + baseNanos + ", 'pending', 100.0), " +
                    "(2, " + (baseNanos + 123_456_789L) + ", 'pending', 200.0), " + // +123.456789ms
                    "(3, " + (baseNanos + 500_000_000L) + ", 'completed', 300.0), " + // +500ms
                    "(4, " + (baseNanos + 1_000_000_000L) + ", 'pending', 400.0), " + // +1s
                    "(5, " + (baseNanos + 1_500_000_123L) + ", 'failed', 500.0)"); // +1.500000123s

            update("update events set status = 'processed' " +
                    "where ts_nano between " + baseNanos + " and " + (baseNanos + 600_000_000L));

            assertQuery("select * from events")
                    .noLeakCheck()
                    .timestamp("ts_nano")
                    .expectSize()
                    .returns("""
                            id\tts_nano\tstatus\tvalue
                            1\t2020-01-01T00:00:00.000000000Z\tprocessed\t100.0
                            2\t2020-01-01T00:00:00.123456789Z\tprocessed\t200.0
                            3\t2020-01-01T00:00:00.500000000Z\tprocessed\t300.0
                            4\t2020-01-01T00:00:01.000000000Z\tpending\t400.0
                            5\t2020-01-01T00:00:01.500000123Z\tfailed\t500.0
                            """);
        });
    }

    @Test
    public void testUpdateWithWindowOrAggregateUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE up (x INT, y INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY" + (walEnabled ? " WAL" : ""));
            assertQuery("UPDATE up SET x = row_number() OVER ()")
                    .fails(18, "window function called in non-window context, make sure to add OVER clause");
            assertQuery("UPDATE up SET y = 1, x = row_number() OVER ()")
                    .fails(25, "window function called in non-window context, make sure to add OVER clause");
            assertQuery("UPDATE up SET x = sum(y) OVER ()")
                    .fails(18, "Window function is not allowed in context of aggregation. Use sub-query.");
            assertQuery("UPDATE up SET x = abs(row_number() OVER ()), y = count()")
                    .fails(22, "Window function is not allowed in context of aggregation. Use sub-query.");
            assertQuery("UPDATE up SET y = count(), x = row_number() OVER ()")
                    .fails(31, "Window function is not allowed in context of aggregation. Use sub-query.");
            assertQuery("UPDATE up SET x = sum(row_number() OVER ())")
                    .fails(18, "Unsupported function in SET clause");
            assertQuery("UPDATE up SET x = row_number() OVER () + 1")
                    .fails(7, "Unsupported SQL complexity for the UPDATE statement");
            assertQuery("UPDATE up SET x = abs(sum(y) OVER ())")
                    .fails(7, "Unsupported SQL complexity for the UPDATE statement");
            assertQuery("UPDATE up SET x = abs(sum(y))")
                    .fails(7, "Unsupported SQL complexity for the UPDATE statement");
            assertQuery("UPDATE up SET x = count() + 1")
                    .fails(7, "Unsupported SQL complexity for the UPDATE statement");
        });
    }

    @Test
    public void testVarcharToIpv4() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select timestamp_sequence(0, 1000000) ts," +
                    " cast(case when x = 1 then null else rnd_ipv4() end as varchar) as v," +
                    " cast(null as ipv4) as ip " +
                    " from long_sequence(5))" +
                    " timestamp(ts) partition by DAY" + (walEnabled ? " WAL" : ""));

            update("UPDATE up SET ip = v");

            String data = """
                    ts\tv\tip
                    1970-01-01T00:00:00.000000Z\t\t
                    1970-01-01T00:00:01.000000Z\t187.139.150.80\t187.139.150.80
                    1970-01-01T00:00:02.000000Z\t18.206.96.238\t18.206.96.238
                    1970-01-01T00:00:03.000000Z\t92.80.211.65\t92.80.211.65
                    1970-01-01T00:00:04.000000Z\t212.159.205.29\t212.159.205.29
                    """;
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(data);

            update("UPDATE up set v = 'abc'");
            update("UPDATE up set v = ip");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(data);
        });
    }

    private void applyUpdate(UpdateOperation updateOperation) {
        applyUpdate(updateOperation, sqlExecutionContext);
    }

    private void applyUpdate(UpdateOperation updateOperation, SqlExecutionContext executionContext) {
        updateOperation.withContext(executionContext);
        try (TableWriterAPI writer = engine.getTableWriterAPI(updateOperation.getTableToken(), "test")) {
            writer.apply(updateOperation);
        }
    }

    /**
     * Runs {@code updateSql} through {@code CairoEngine.execute()} while another session redefines
     * the view it reads, between the statement's compile and its execution. The statement takes
     * the writer of its target only to execute a compiled plan, so the hook redefines the view the
     * first time the statement takes that writer. Nothing here waits on time: the hook returns
     * once the concurrent {@code ALTER VIEW} has committed.
     */
    private void assertUpdateClosesStalePlanAfterViewRedefined(String updateSql, String expected) throws Exception {
        assertMemoryLeak(() -> {
            createUpdateFromTables();
            execute("CREATE VIEW vw AS (SELECT k, v FROM src)");
            drainWalAndViewQueues();

            final long updateThreadId = Thread.currentThread().threadId();
            final AtomicInteger writerGetCount = new AtomicInteger();
            final AtomicReference<Throwable> alterViewFailure = new AtomicReference<>();
            final PoolListener previousListener = engine.getPoolListener();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (previousListener != null) {
                    previousListener.onEvent(factoryType, thread, tableToken, event, segment, position);
                }
                if (factoryType == PoolListener.SRC_WRITER
                        && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                        && thread == updateThreadId
                        && tableToken != null
                        && "upd".equals(tableToken.getTableName())
                        && writerGetCount.incrementAndGet() == 1) {
                    final Thread alterViewThread = new Thread(() -> {
                        try (SqlExecutionContext alterViewContext = TestUtils.createSqlExecutionCtx(engine)) {
                            engine.execute("ALTER VIEW vw AS (SELECT k, v + 100 AS v FROM src)", alterViewContext);
                        } catch (Throwable th) {
                            alterViewFailure.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    alterViewThread.start();
                    try {
                        alterViewThread.join();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        alterViewFailure.compareAndSet(null, e);
                    }
                }
            });
            try {
                execute(updateSql);
            } finally {
                engine.setPoolListener(previousListener);
            }
            if (alterViewFailure.get() != null) {
                throw new AssertionError("concurrent ALTER VIEW failed", alterViewFailure.get());
            }
            // The stale plan took the writer once and the recompiled plan took it once more.
            Assert.assertEquals(2, writerGetCount.get());
            drainWalAndViewQueues();

            assertQuery("upd")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expected);
        });
    }

    /**
     * Asserts the column the projection of the UPDATE's assigned values designates as its timestamp.
     */
    private void assertUpdateTimestampIndex(String updateSql, int expectedIndex) throws SqlException {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final CompiledQuery cq = compiler.compile(updateSql, sqlExecutionContext);
            try {
                Assert.assertEquals(updateSql, expectedIndex, compiler.getPlanForTesting().getOutput().getTimestampIndex());
            } finally {
                cq.closeAllButSelect();
            }
        }
    }

    private SqlExecutionContext createAllowAllExecutionContext() {
        return new SqlExecutionContextImpl(engine, 1).with(
                AllowAllSecurityContext.INSTANCE,
                bindVariableService,
                null,
                -1,
                null
        );
    }

    private SqlExecutionContext createReadOnlyExecutionContext() {
        return new SqlExecutionContextImpl(engine, 1).with(
                ReadOnlySecurityContext.INSTANCE,
                bindVariableService,
                null,
                -1,
                null
        );
    }

    private void createTablesToJoin(String createTableSql) throws Exception {
        execute(createTableSql);

        execute("create table down1 (s symbol index, y int)" + (walEnabled ? " WAL" : ""));
        execute("insert into down1 values ('a', 1)");
        execute("insert into down1 values ('a', 2)");
        execute("insert into down1 values ('b', 3)");
        execute("insert into down1 values ('b', 4)");
        execute("insert into down1 values (null, 5)");
        execute("insert into down1 values (null, 6)");

        execute("create table  down2 (s symbol index, y long)" + (walEnabled ? " WAL" : ""));
        execute("insert into down2 values ('a', 100)");
        execute("insert into down2 values ('b', 300)");
        execute("insert into down2 values (null, 500)");

        // Check what will be in JOIN between down1 and down2
        assertQuery("select down1.y + down2.y AS sm, down1.s FROM down1 JOIN down2 ON down1.s = down2.s")
                .noLeakCheck()
                .noRandomAccess()
                .noRandomAccess()
                .returns("""
                        sm\ts
                        101\ta
                        102\ta
                        303\tb
                        304\tb
                        505\t
                        506\t
                        """);
    }

    /**
     * Creates the non-WAL tables of an {@code UPDATE upd ... FROM src}: a WAL table refuses to
     * read another table in an UPDATE when the statement compiles.
     */
    private void createUpdateFromTables() throws Exception {
        execute("CREATE TABLE src (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("CREATE TABLE upd (ts TIMESTAMP, k INT, w INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO src VALUES
                ('2024-01-01T00:00:00', 1, 10),
                ('2024-01-02T00:00:00', 2, 20),
                ('2024-01-03T00:00:00', 3, 30)
                """);
        execute("""
                INSERT INTO upd VALUES
                ('2024-01-01T00:00:00', 1, 0),
                ('2024-01-02T00:00:00', 2, 0),
                ('2024-01-03T00:00:00', 3, 0)
                """);
    }

    private void testInsertAfterFailed(boolean closeWriter) throws Exception {
        //this test makes sense for non-WAL tables only, WAL tables behave differently
        Assume.assumeFalse(walEnabled);

        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, "x.d.1") && Utf8s.containsAscii(name, "1970-01-03")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRW(name, opts);
                }
            };
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 24*60*60*1000000L) ts," +
                            " cast(x as int) v," +
                            " cast(x as int) x," +
                            " cast(x as int) z" +
                            " from long_sequence(5))" +
                            " timestamp(ts) partition by DAY"
            );

            assertQuery("UPDATE up SET x = 1")
                    .fails(0, "could not open read-write");

            if (closeWriter) {
                engine.releaseInactive();
            }

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t1\t1\t1
                            1970-01-02T00:00:00.000000Z\t2\t2\t2
                            1970-01-03T00:00:00.000000Z\t3\t3\t3
                            1970-01-04T00:00:00.000000Z\t4\t4\t4
                            1970-01-05T00:00:00.000000Z\t5\t5\t5
                            """);

            execute("INSERT INTO up VALUES('1970-01-01T00:00:05.000000Z', 10.0, 10.0, 10.0)");
            execute("INSERT INTO up VALUES('1970-01-01T00:00:06.000000Z', 100.0, 100.0, 100.0)");

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tx\tz
                            1970-01-01T00:00:00.000000Z\t1\t1\t1
                            1970-01-01T00:00:05.000000Z\t10\t10\t10
                            1970-01-01T00:00:06.000000Z\t100\t100\t100
                            1970-01-02T00:00:00.000000Z\t2\t2\t2
                            1970-01-03T00:00:00.000000Z\t3\t3\t3
                            1970-01-04T00:00:00.000000Z\t4\t4\t4
                            1970-01-05T00:00:00.000000Z\t5\t5\t5
                            """);
        });
    }

    private void testSymbol_UpdateWithExistingValue(boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" + (indexed ? ", index(symCol)" : "") + " timestamp(ts)" +
                    (walEnabled ? " partition by DAY WAL" : ""));

            update("update up set symCol = 'VTJ' where symCol = 'WCP'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            VTJ\t1970-01-01T00:00:00.000000Z\t1
                            VTJ\t1970-01-01T00:00:01.000000Z\t2
                            VTJ\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            try (
                    RecordCursorFactory factory = select("up where symCol = 'VTJ'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(indexed, cursor.isUsingIndex());
                println(factory, cursor);
            }
            TestUtils.assertEquals(
                    """
                            symCol\tts\tx
                            VTJ\t1970-01-01T00:00:00.000000Z\t1
                            VTJ\t1970-01-01T00:00:01.000000Z\t2
                            VTJ\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            """,
                    sink
            );

            assertQuery("up where symCol = 'WCP'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("symCol\tts\tx\n");
        });
    }

    private void testSymbolsReplacedDistinct(boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" + (indexed ? ", index(symCol)" : "") + " timestamp(ts)" +
                    (walEnabled ? " partition by DAY WAL" : ""));

            update("update up set symCol = 'ABC' where symCol = 'WCP'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            ABC\t1970-01-01T00:00:00.000000Z\t1
                            ABC\t1970-01-01T00:00:01.000000Z\t2
                            ABC\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            assertQuery("select distinct symCol from up order by symCol")
                    .expectSize()
                    .returns("""
                            symCol
                            
                            ABC
                            VTJ
                            """);

            assertQuery("select symCol, count() from up order by symCol")
                    .noLeakCheck()
                    .expectSize()
                    .expectSize()
                    .returns("""
                            symCol\tcount
                            \t1
                            ABC\t3
                            VTJ\t1
                            """);
        });
    }

    private void testSymbols_UpdateNull(boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" + (indexed ? ", index(symCol)" : "") + " timestamp(ts)" +
                    (walEnabled ? " partition by DAY WAL" : ""));

            update("update up set symCol = 'ABC' where symCol is null");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            WCP\t1970-01-01T00:00:00.000000Z\t1
                            WCP\t1970-01-01T00:00:01.000000Z\t2
                            WCP\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            ABC\t1970-01-01T00:00:04.000000Z\t5
                            """);

            assertQuery("up where symCol = 'ABC'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            ABC\t1970-01-01T00:00:04.000000Z\t5
                            """);

            assertQuery("up where symCol is null")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("symCol\tts\tx\n");
        });
    }

    private void testSymbols_UpdateWithNewValue(boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table up as" +
                    " (select rnd_symbol(3,3,3,3) as symCol, timestamp_sequence(0, 1000000) ts," +
                    " x" +
                    " from long_sequence(5))" + (indexed ? ", index(symCol)" : "") + " timestamp(ts)" +
                    (walEnabled ? " partition by DAY WAL" : ""));

            update("update up set symCol = 'ABC' where symCol = 'WCP'");
            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            symCol\tts\tx
                            ABC\t1970-01-01T00:00:00.000000Z\t1
                            ABC\t1970-01-01T00:00:01.000000Z\t2
                            ABC\t1970-01-01T00:00:02.000000Z\t3
                            VTJ\t1970-01-01T00:00:03.000000Z\t4
                            \t1970-01-01T00:00:04.000000Z\t5
                            """);

            try (
                    RecordCursorFactory factory = select("up where symCol = 'ABC'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(indexed, cursor.isUsingIndex());
                println(factory, cursor);
            }
            TestUtils.assertEquals(
                    """
                            symCol\tts\tx
                            ABC\t1970-01-01T00:00:00.000000Z\t1
                            ABC\t1970-01-01T00:00:01.000000Z\t2
                            ABC\t1970-01-01T00:00:02.000000Z\t3
                            """,
                    sink
            );

            assertQuery("up where symCol = 'WCP'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("symCol\tts\tx\n");
        });
    }

    private void testUpdateAsyncMode(Consumer<TableWriter> writerConsumer, String errorMsg, String expectedData) throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table up as" +
                            " (select timestamp_sequence(0, 1000000) ts," +
                            " x" +
                            " from long_sequence(5))" +
                            " timestamp(ts)"
            );

            CyclicBarrier lockBarrier = new CyclicBarrier(2);
            AtomicBoolean updateFlag = new AtomicBoolean();

            final Thread th = new Thread(() -> {
                try (TableWriter tableWriter = getWriter("up")) {
                    lockBarrier.await(); // table is locked
                    while (!updateFlag.get()) { // update is on writer async cmd queue
                        Os.sleep(1);
                    }
                    writerConsumer.accept(tableWriter);
                    tableWriter.tick();
                } catch (Exception e) {
                    e.printStackTrace(System.out);
                    Assert.fail();
                } finally {
                    Path.clearThreadLocals();
                }
            });
            th.start();

            lockBarrier.await(); // table is locked

            try {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    CompiledQuery cq = compiler.compile("UPDATE up SET x = 123 WHERE x > 1 and x < 4", sqlExecutionContext);
                    try (OperationFuture fut = cq.execute(eventSubSequence)) {
                        Assert.assertEquals(OperationFuture.QUERY_NO_RESPONSE, fut.getStatus());
                        Assert.assertEquals(0, fut.getAffectedRowsCount());
                        updateFlag.set(true); // update is on writer async cmd queue

                        if (errorMsg == null) {
                            fut.await(10 * Micros.SECOND_MILLIS); // 10 seconds timeout
                            Assert.assertEquals(OperationFuture.QUERY_COMPLETE, fut.getStatus());
                            Assert.assertEquals(2, fut.getAffectedRowsCount());
                        } else {
                            try {
                                fut.await(10 * Micros.SECOND_MILLIS); // 10 seconds timeout
                                Assert.fail("Expected exception missing");
                            } catch (TableReferenceOutOfDateException | SqlException e) {
                                Assert.assertEquals(errorMsg, e.getMessage());
                                Assert.assertEquals(0, fut.getAffectedRowsCount());
                            }
                        }
                    }
                }
            } finally {
                updateFlag.set(true);
                th.join();
            }

            assertQuery("up")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(expectedData);
        });
    }

    @Override
    protected void prepareForQueryAssertion() {
        if (walEnabled) {
            drainWalQueue();
        }
    }

    @Override
    protected long update(CharSequence updateSql) throws SqlException {
        try {
            if (walEnabled) {
                circuitBreaker.setTimeout(1);
            }
            return super.update(updateSql);
        } finally {
            circuitBreaker.setTimeout(DEFAULT_CIRCUIT_BREAKER_TIMEOUT);
        }
    }
}
