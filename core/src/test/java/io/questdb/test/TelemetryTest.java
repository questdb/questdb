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

package io.questdb.test;

import io.questdb.BuildInformation;
import io.questdb.DefaultTelemetryConfiguration;
import io.questdb.PropertyKey;
import io.questdb.Telemetry;
import io.questdb.TelemetryConfigLogger;
import io.questdb.TelemetryConfiguration;
import io.questdb.TelemetryEvent;
import io.questdb.TelemetryJob;
import io.questdb.TelemetryOrigin;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.tasks.AbstractTelemetryTask;
import io.questdb.tasks.TelemetryTask;
import io.questdb.tasks.TelemetryWalTask;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestMicroClock;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.TelemetryEvent.SYSTEM_DB_SIZE_CLASS_BASE;
import static io.questdb.TelemetryEvent.SYSTEM_DB_SIZE_CLASS_UNKNOWN;
import static io.questdb.test.TelemetryTest.DBSizeTestType.*;

public class TelemetryTest extends AbstractCairoTest {
    private static final FilesFacade FF = TestFilesFacadeImpl.INSTANCE;
    private static final String TELEMETRY = TelemetryTask.TABLE_NAME;

    @Test
    public void testTelemetryClearAndJobCloseCleanUpAllTelemetriesWhenWriterCloseThrows() throws Exception {
        // When the 1st Telemetry.clear() hits fatal msync EIO closing its TableWriter under SYNC,
        // Telemetry.clear() must null writer and clear lastEventTimestamps, and TelemetryJob.close()
        // must still clear all remaining telemetries and free telemetryConfigLogger before rethrowing.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failTelemetryCloseMsync = new AtomicBoolean();
        final AtomicBoolean msyncFired = new AtomicBoolean();
        final FilesFacade customFf = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async
                        && StackWalker.getInstance().walk(s -> s.anyMatch(f -> "Telemetry".equals(f.getClassName().substring(f.getClassName().lastIndexOf('.') + 1)) && "clear".equals(f.getMethodName())))
                        && StackWalker.getInstance().walk(s -> s.anyMatch(f -> "freeColumns".equals(f.getMethodName())))
                        && failTelemetryCloseMsync.compareAndSet(true, false)) {
                    msyncFired.set(true);
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected telemetry close msync EIO");
                }
                super.msync(addr, len, async);
            }
        };
        try {
            assertMemoryLeak(customFf, () -> {
                final TelemetryJob telemetryJob = new TelemetryJob(engine);
                Assert.assertTrue("expected multiple enabled telemetries", engine.getTelemetries().size() >= 2);
                Assert.assertTrue("expected multiple open telemetry writers", engine.getBusyWriterCount() >= 2);
                Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison before telemetry close")
                ));
                failTelemetryCloseMsync.set(true);
                try {
                    telemetryJob.close();
                    Assert.fail("expected CairoError from TelemetryJob.close()");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "engine is poisoned by a failed durability barrier");
                    Assert.assertTrue("close msync EIO must be folded as suppressed", expected.getSuppressed().length >= 1);
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected.getSuppressed()[0]));
                } finally {
                    failTelemetryCloseMsync.set(false);
                    engine.resetDurabilityFailure();
                }
                Assert.assertTrue("telemetry close msync EIO must have fired", msyncFired.get());
                Assert.assertEquals("all remaining telemetry writers must be closed", 0, engine.getBusyWriterCount());
                // Subsequent clear() (as CairoEngine.close() invokes) must not dereference the closed writer.
                for (int i = 0, n = engine.getTelemetries().size(); i < n; i++) {
                    engine.getTelemetries().getQuick(i).clear();
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        }
    }

    @Test
    public void testTelemetryJobConstructorFoldsCloseFailureAndClosePromotesError() throws Exception {
        // Case 1: getTelemetries() throwing before telemetries field assignment must not NPE in close().
        assertMemoryLeak(() -> {
            try (CairoEngine failingEngine = new CairoEngine(configuration) {
                @Override
                public ObjList<Telemetry<? extends AbstractTelemetryTask>> getTelemetries() {
                    throw CairoException.critical(0).put("injected getTelemetries failure");
                }
            }) {
                try {
                    //noinspection resource
                    new TelemetryJob(failingEngine);
                    Assert.fail("expected CairoException from getTelemetries()");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected getTelemetries failure");
                    Assert.assertEquals("close() must not attach NPE when telemetries is null", 0, expected.getSuppressed().length);
                }
            }
        });

        // Case 2a & 2b: TelemetryJob.<init> failing with checked SqlException while close() throws
        // non-Error CairoException (must preserve SqlException with suppressed CairoException) vs
        // CairoError (must promote CairoError with suppressed SqlException).
        for (boolean isCloseError : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final AtomicBoolean isClearCalled = new AtomicBoolean();
                final AtomicBoolean isClearFailing = new AtomicBoolean(true);
                final Telemetry<TelemetryTask> failingTelemetry = new Telemetry<>(TelemetryTask.TELEMETRY, configuration) {
                    @Override
                    public void clear() {
                        isClearCalled.set(true);
                        super.clear();
                        if (isClearFailing.get()) {
                            if (isCloseError) {
                                throw new CairoError("injected telemetry ctor close Error");
                            }
                            throw CairoException.critical(0).put("injected telemetry ctor close non-error");
                        }
                    }

                    @Override
                    public void init(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext) throws SqlException {
                        throw SqlException.$(0, "injected telemetry init SqlException");
                    }
                };
                final ObjList<Telemetry<? extends AbstractTelemetryTask>> customList = new ObjList<>();
                customList.add(failingTelemetry);
                try (CairoEngine customEngine = new CairoEngine(configuration) {
                    @Override
                    public ObjList<Telemetry<? extends AbstractTelemetryTask>> getTelemetries() {
                        return customList;
                    }
                }) {
                    if (isCloseError) {
                        try {
                            //noinspection resource
                            new TelemetryJob(customEngine);
                            Assert.fail("expected CairoError promoted from TelemetryJob.<init>");
                        } catch (CairoError expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "injected telemetry ctor close Error");
                            Assert.assertEquals(1, expected.getSuppressed().length);
                            Assert.assertTrue(expected.getSuppressed()[0] instanceof SqlException);
                            TestUtils.assertContains(((SqlException) expected.getSuppressed()[0]).getFlyweightMessage(),
                                    "injected telemetry init SqlException");
                        }
                    } else {
                        try {
                            //noinspection resource
                            new TelemetryJob(customEngine);
                            Assert.fail("expected checked SqlException from TelemetryJob.<init>");
                        } catch (SqlException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "injected telemetry init SqlException");
                            Assert.assertEquals(1, expected.getSuppressed().length);
                            TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                                    "injected telemetry ctor close non-error");
                        }
                    }
                    Assert.assertTrue("Telemetry.clear() must run during TelemetryJob.<init> rollback", isClearCalled.get());
                } finally {
                    isClearFailing.set(false);
                    Misc.free(failingTelemetry);
                }
            });
        }

        // Case 3: TelemetryJob.close() where an earlier Telemetry.clear() throws non-Error CairoException
        // and a later Telemetry.clear() throws CairoError must promote CairoError with the first suppressed.
        assertMemoryLeak(() -> {
            final AtomicBoolean isFaultArmed = new AtomicBoolean();
            final Telemetry<TelemetryTask> firstTelemetry = new Telemetry<>(TelemetryTask.TELEMETRY, configuration) {
                @Override
                public void clear() {
                    super.clear();
                    if (isFaultArmed.get()) {
                        throw CairoException.critical(0).put("injected telemetry 1 clear non-error");
                    }
                }

                @Override
                public void init(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext) {
                }
            };
            final Telemetry<TelemetryTask> secondTelemetry = new Telemetry<>(TelemetryTask.TELEMETRY, configuration) {
                @Override
                public void clear() {
                    super.clear();
                    if (isFaultArmed.get()) {
                        throw new CairoError("injected telemetry 2 clear Error");
                    }
                }

                @Override
                public void init(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext) {
                }
            };
            final ObjList<Telemetry<? extends AbstractTelemetryTask>> twoTelemetries = new ObjList<>();
            twoTelemetries.add(firstTelemetry);
            twoTelemetries.add(secondTelemetry);
            try (CairoEngine customEngine = new CairoEngine(configuration) {
                @Override
                public ObjList<Telemetry<? extends AbstractTelemetryTask>> getTelemetries() {
                    return twoTelemetries;
                }
            }) {
                final TelemetryJob job = new TelemetryJob(customEngine);
                isFaultArmed.set(true);
                try {
                    job.close();
                    Assert.fail("expected CairoError promoted from second Telemetry.clear()");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected telemetry 2 clear Error");
                    Assert.assertEquals("first Telemetry.clear() non-Error must be suppressed under CairoError", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                            "injected telemetry 1 clear non-error");
                } finally {
                    isFaultArmed.set(false);
                }
            } finally {
                isFaultArmed.set(false);
                Misc.free(firstTelemetry);
                Misc.free(secondTelemetry);
            }
        });
    }

    @Test
    public void testTelemetryConfigUpgrade() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME + " (id long256, enabled boolean)");
            execute("INSERT INTO " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME + " values(CAST('0x01' AS LONG256), true)");

            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                String expected = """
                        column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                        id\tLONG256\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                        enabled\tBOOLEAN\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                        version\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        os\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        package\tSYMBOL\tfalse\t256\ttrue\t128\t1\tfalse\tfalse\t\t
                        instance_name\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        instance_type\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        instance_desc\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        """;
                assertQuery("SHOW COLUMNS FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(expected);
                expected = """
                        id\tversion
                        0x01\t
                        0x01\t[DEVELOPMENT]
                        """;
                assertQuery("SELECT id, version FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testTelemetryCreatesTablesWhenEnabled() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                try (
                        TelemetryJob ignore = new TelemetryJob(engine);
                        Path path = new Path()
                ) {
                    TableToken telemetry = engine.verifyTableName(TELEMETRY);
                    TableToken telemetry_config = engine.verifyTableName(TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME);
                    Assert.assertEquals(TableUtils.TABLE_EXISTS, TableUtils.exists(FF, path, root, telemetry.getDirName()));
                    Assert.assertEquals(TableUtils.TABLE_EXISTS, TableUtils.exists(FF, path, root, telemetry_config.getDirName()));
                }
            }
        });
    }

    @Test
    public void testTelemetryDBSize() throws Exception {
        testTelemetryDBSize(SUCCESS);
    }

    @Test
    public void testTelemetryDBSizeError() throws Exception {
        testTelemetryDBSize(ERROR);
    }

    @Test
    public void testTelemetryDBSizeTimeout() throws Exception {
        testTelemetryDBSize(TIMEOUT);
    }

    @Test
    public void testTelemetryDeduplication() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Telemetry<TelemetryTask> telemetry = engine.getTelemetry();

                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.QUERY_RESULT_EXPORT_CSV);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP_QUERY_VALIDATE, CompiledQuery.SELECT);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP_QUERY_VALIDATE, CompiledQuery.SELECT);
                telemetryJob.runSerially();
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.QUERY_RESULT_EXPORT_CSV);
                telemetryJob.runSerially();
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP_QUERY_VALIDATE, CompiledQuery.INSERT);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.QUERY_RESULT_EXPORT_CSV);
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();
                final String expectedEvent = """
                        100	1
                        112	2
                        110	2
                        1	7
                        2	7
                        101	1
                        """;
                assertEventAndOrigin(expectedEvent);
            }
        });
    }

    @Test
    public void testTelemetryDeduplication1() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull MicrosecondClock getMicrosecondClock() {
                    return TestUtils.unchecked(() -> new TestMicroClock(MicrosFormatUtils.parseTimestamp("2026-01-08T10:00:00.000Z"), 1));
                }

                @Override
                public @NotNull TelemetryConfiguration getTelemetryConfiguration() {
                    return new DefaultTelemetryConfiguration() {
                        @Override
                        public long getThrottleIntervalMicros() {
                            return 1500;
                        }
                    };
                }
            })) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Telemetry<TelemetryTask> telemetry = engine.getTelemetry();

                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT); // skip
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.SELECT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.INSERT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.INSERT); // skip
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.SELECT); // skip
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();
                final String expectedEvent = """
                        100	1
                        112	2
                        112	2
                        1	2
                        2	2
                        1	2
                        101	1
                        """;
                assertEventAndOrigin(expectedEvent);
            }
        });
    }

    @Test
    public void testTelemetryDoesntCreateTableWhenDisabled() throws Exception {
        final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull TelemetryConfiguration getTelemetryConfiguration() {
                return new DefaultTelemetryConfiguration() {
                    @Override
                    public boolean getEnabled() {
                        return false;
                    }
                };
            }
        };

        assertMemoryLeak(() -> {
            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    TelemetryJob ignored = new TelemetryJob(engine)
            ) {
                assertQuery("drop table telemetry")
                        .noLeakCheck()
                        .fails(11, "table does not exist [table=" + TELEMETRY + "]");
            }
        });
    }

    @Test
    public void testTelemetryStoresNonEvents() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();

                HashSet<Short> expectedClasses = new HashSet<>();
                expectedClasses.add(TelemetryEvent.SYSTEM_OS_CLASS_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_ENV_TYPE_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_CPU_CLASS_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_DB_SIZE_CLASS_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_TABLE_COUNT_CLASS_BASE);

                HashSet<Short> actualClasses = new HashSet<>();
                try (
                        TableReader reader = newOffPoolReader(configuration, TELEMETRY);
                        TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
                ) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final short event = record.getShort(1);
                        if (event >= 0) {
                            continue; // skip event entries
                        }
                        actualClasses.add((short) (event - event % 10));
                    }
                }

                Assert.assertEquals(expectedClasses, actualClasses);
            }
        });
    }

    @Test
    public void testTelemetryStoresUpAndDownEvents() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();

                final String expectedEvent = """
                        100\t1
                        101\t1
                        """;
                assertEventAndOrigin(expectedEvent);
            }
        });
    }

    @Test
    public void testTelemetryTableUpgrade() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE " + TelemetryTask.TABLE_NAME + " (" +
                    "created TIMESTAMP, " +
                    "event SHORT, " +
                    "origin SHORT" +
                    ") TIMESTAMP(created)");

            String showCreateTable = "SHOW CREATE TABLE " + TelemetryTask.TABLE_NAME;
            String start = "ddl\n" +
                    "CREATE TABLE '" + TelemetryTask.TABLE_NAME + "' ( \n" +
                    "\tcreated TIMESTAMP,\n" +
                    "\tevent SHORT,\n" +
                    "\torigin SHORT\n" +
                    ") timestamp(created)";
            String middle = " PARTITION BY NONE";
            String end = " BYPASS WAL;\n";

            assertQuery(showCreateTable)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(start + middle + end);
            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                assertQuery(showCreateTable)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(start + " PARTITION BY DAY TTL 4 WEEKS" + end);
            }
        });
    }

    @Test
    public void testTelemetryTableUpgrade1() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE " + TelemetryTask.TABLE_NAME + " (" +
                    "created TIMESTAMP, " +
                    "event SHORT, " +
                    "origin SHORT" +
                    ") TIMESTAMP(created) PARTITION BY DAY TTL 1 WEEK");

            String showCreateTable = "SHOW CREATE TABLE " + TelemetryTask.TABLE_NAME;
            String start = "ddl\n" +
                    "CREATE TABLE '" + TelemetryTask.TABLE_NAME + "' ( \n" +
                    "\tcreated TIMESTAMP,\n" +
                    "\tevent SHORT,\n" +
                    "\torigin SHORT\n" +
                    ") timestamp(created)";
            String middle = " PARTITION BY DAY TTL 1 WEEK";
            String end = " BYPASS WAL;\n";

            assertQuery(showCreateTable)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(start + middle + end);
            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                assertQuery(showCreateTable)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(start + " PARTITION BY DAY TTL 4 WEEKS" + end);
            }
        });
    }

    @Test
    public void testTelemetryUpdatesVersion() throws Exception {
        final AtomicReference<String> refVersion = new AtomicReference<>();
        final CairoConfiguration configuration = getCairoConfiguration(refVersion);

        assertMemoryLeak(() -> {
            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine)
            ) {
                String os = System.getProperty(TelemetryConfigLogger.OS_NAME);
                refVersion.set("1.0");

                try (TelemetryJob ignore = new TelemetryJob(engine)) {
                    String expectedSql = "count\n1\n";
                    assertQuery("SELECT count(*) FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expectedSql);
                    expectedSql = "version\tos\n" +
                            "1.0\t" + os + "\n";
                    assertQuery("SELECT version, os FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns(expectedSql);
                }

                try (TelemetryJob ignore = new TelemetryJob(engine)) {
                    String expectedSql = "count\n1\n";
                    assertQuery("SELECT count(*) FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expectedSql);
                }

                refVersion.set("1.1");
                try (TelemetryJob ignore = new TelemetryJob(engine)) {
                    String expectedSql = "count\n2\n";
                    assertQuery("SELECT count(*) FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expectedSql);
                    expectedSql = "version\tos\n" +
                            "1.1\t" + os + "\n";
                    assertQuery("SELECT version, os FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME + " LIMIT -1")
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns(expectedSql);
                }
            }
        });
    }

    @Test
    public void testTelemetryWalTableUpgrade() throws Exception {
        String tableName = configuration.getSystemTableNamePrefix() + TelemetryWalTask.TABLE_NAME;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE '" + tableName + "' (" +
                    "created TIMESTAMP, " +
                    "event SHORT, " +
                    "tableId INT, " +
                    "walId INT, " +
                    "seqTxn LONG, " +
                    "rowCount LONG," +
                    "physicalRowCount LONG," +
                    "latency FLOAT" +
                    ") TIMESTAMP(created) PARTITION BY MONTH BYPASS WAL");

            String showCreateTable = "SHOW CREATE TABLE '" + tableName + "'";
            String header = "ddl\n" +
                    "CREATE TABLE '" + tableName + "' ( \n" +
                    "\tcreated TIMESTAMP,\n" +
                    "\tevent SHORT,\n" +
                    "\ttableId INT,\n" +
                    "\twalId INT,\n" +
                    "\tseqTxn LONG,\n" +
                    "\trowCount LONG,\n" +
                    "\tphysicalRowCount LONG,\n" +
                    "\tlatency FLOAT\n";
            String end = " BYPASS WAL;\n";

            assertQuery(showCreateTable)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(header + ") timestamp(created) PARTITION BY MONTH" + end);
            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                assertQuery(showCreateTable)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(header.replace("\tlatency FLOAT\n", "\tlatency FLOAT,\n") +
                                "\tminTimestamp TIMESTAMP,\n" +
                                "\tmaxTimestamp TIMESTAMP\n" +
                                ") timestamp(created) PARTITION BY DAY TTL 1 WEEK" + end);
            }
        });
    }

    private static @NotNull CairoConfiguration getCairoConfiguration(AtomicReference<String> refVersion) {
        final BuildInformation buildInformation = new BuildInformation() {
            @Override
            public String getCommitHash() {
                return null;
            }

            @Override
            public String getJdkVersion() {
                return null;
            }

            @Override
            public String getSwName() {
                return null;
            }

            @Override
            public String getSwVersion() {
                return refVersion.get();
            }
        };
        return new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull BuildInformation getBuildInformation() {
                return buildInformation;
            }
        };
    }

    @SuppressWarnings("SameParameterValue")
    private void assertEventAndOrigin(CharSequence expected) {
        try (
                TableReader reader = newOffPoolReader(configuration, TELEMETRY);
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            sink.clear();
            printEventAndOrigin(cursor, reader.getMetadata());
            TestUtils.assertEquals(expected, sink);
            cursor.toTop();
            sink.clear();
            printEventAndOrigin(cursor, reader.getMetadata());
            TestUtils.assertEquals(expected, sink);
        }
    }

    private void printEventAndOrigin(RecordCursor cursor, RecordMetadata metadata) {
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            final short event = record.getShort(1);
            if (event < 0) {
                continue; // skip non-event entries
            }
            CursorPrinter.printColumn(record, metadata, 1, sink, false);
            sink.put('\t');
            CursorPrinter.printColumn(record, metadata, 2, sink, false);
            sink.put('\n');
        }
    }

    private void testTelemetryDBSize(DBSizeTestType type) throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CairoEngine engine = new CairoEngine(configuration) {
                        @Override
                        protected @NotNull <T extends AbstractTelemetryTask> Telemetry<T> createTelemetry(
                                Telemetry.TelemetryTypeBuilder<T> builder, CairoConfiguration configuration
                        ) {
                            return new Telemetry<>(builder, configuration) {
                                @Override
                                protected boolean hasTimedOut() {
                                    if (type == ERROR) {
                                        throw new RuntimeException("test");
                                    } else {
                                        return type == TIMEOUT;
                                    }
                                }
                            };
                        }
                    };
                    TelemetryJob ignored = new TelemetryJob(engine);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)
            ) {
                TestUtils.printSql(compiler, context, "select event, origin from " + TELEMETRY, sink);
                TestUtils.assertContains(
                        sink,
                        (type == SUCCESS ? SYSTEM_DB_SIZE_CLASS_BASE : SYSTEM_DB_SIZE_CLASS_UNKNOWN) + "\t1\n"
                );
            }
        });
    }

    enum DBSizeTestType {
        SUCCESS, TIMEOUT, ERROR
    }
}
