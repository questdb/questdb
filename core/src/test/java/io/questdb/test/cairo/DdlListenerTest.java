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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DdlListener;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.cutlass.text.TextLoader;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.metrics.QueryTracingJob;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.wal.FailingWalSegmentMetaFilesFacade;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.TableUtils.TABLE_DOES_NOT_EXIST;
import static io.questdb.test.tools.TestUtils.assertContains;
import static io.questdb.test.tools.TestUtils.assertEquals;

public class DdlListenerTest extends AbstractCairoTest {
    @After
    public void tearDown() throws Exception {
        // reset DDL listener
        engine.setDdlListener(DefaultDdlListener.INSTANCE);
        super.tearDown();
    }

    @Test
    public void testDdlListenerWithTable() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    assertEquals("admin", securityContext.getPrincipal());
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertTrue(Chars.equals("z", columnName));
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertTrue(Chars.equals("v", columnName));
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertTrue(Chars.equals("z", oldColumnName));
                    Assert.assertTrue(Chars.equals("v", newColumnName));
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    assertEquals("tab2", tableToken.getTableName());
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    assertEquals("admin", securityContext.getPrincipal());
                    assertEquals("tab", tableToken.getTableName());
                    // TABLE_KIND_REGULAR_TABLE is used for tables, views and mat views too
                    // table kind only distinguishes between regular vs. temp parquet export tables
                    Assert.assertEquals(TableUtils.TABLE_KIND_REGULAR_TABLE, tableKind);
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    assertEquals("tab", oldTableToken.getTableName());
                    assertEquals("tab2", newTableToken.getTableName());
                    callbackCounters[5]++;
                }
            });

            execute("CREATE TABLE tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("ALTER TABLE tab ADD COLUMN z VARCHAR");
            drainWalQueue();
            execute("ALTER TABLE tab RENAME COLUMN z TO v");
            drainWalQueue();
            execute("ALTER TABLE tab DROP COLUMN v");
            drainWalQueue();
            execute("RENAME TABLE tab TO tab2");
            drainWalQueue();
            execute("DROP TABLE tab2");
            drainWalQueue();

            for (int callbackCounter : callbackCounters) {
                Assert.assertEquals(1, callbackCounter);
            }
        });
    }

    @Test
    public void testDdlListenerDefaultToLiveSwapFencesDrop() throws Exception {
        // When GenericDropOperation starts while DefaultDdlListener.INSTANCE is installed (e.g. before a
        // replica-to-primary promotion) and a live listener is installed before compiler.execute(),
        // GenericDropOperation must bracket both the drop and onTableOrViewOrMatViewDropped() with
        // DropStarted/DropFinished on the newly installed live listener.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            final DefaultDdlListener liveListener = new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("live:finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("live:started ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    calls.put("live:dropped ").put(tableToken.getTableName()).put('\n');
                }
            };

            final CairoEngine swapEngine = new CairoEngine(
                    new DefaultTestCairoConfiguration(temp.newFolder("swap_ddl_listener").getAbsolutePath())
            ) {
                private boolean isArmed;

                @Override
                public DdlListener getDdlListener(String tableName) {
                    final DdlListener listener = super.getDdlListener(tableName);
                    if (isArmed && listener == DefaultDdlListener.INSTANCE) {
                        isArmed = false;
                        setDdlListener(liveListener);
                    }
                    return listener;
                }

                @Override
                public void setDdlListener(DdlListener ddlListener) {
                    super.setDdlListener(ddlListener);
                    if (ddlListener == DefaultDdlListener.INSTANCE) {
                        isArmed = true;
                    }
                }
            };
            try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(swapEngine)) {
                swapEngine.execute("CREATE TABLE tab_swap (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                swapEngine.setDdlListener(DefaultDdlListener.INSTANCE);
                swapEngine.execute("DROP TABLE tab_swap", ctx);
            } finally {
                swapEngine.close();
            }

            assertEquals(
                    """
                            live:started tab_swap
                            live:dropped tab_swap
                            live:finished tab_swap
                            """,
                    calls
            );
        });
    }

    @Test
    public void testDdlListenerFailureDoesNotHideTheFailureOfCreateTableAsSelect() throws Exception {
        // The drop that undoes a CREATE TABLE AS SELECT whose copy fails adds a failure of the listener to the failure of
        // the copy, which the statement reports, and drops the table all the same. A start of the pair of calls that
        // fails takes nothing, so no finish follows it.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            for (String failingCall : new String[]{"started", "rolled back", "finished"}) {
                engine.setDdlListener(newCreateAndDropRecorder(calls, failingCall));
                for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                    calls.clear();
                    try {
                        execute(
                                """
                                        CREATE TABLE x AS (SELECT CASE WHEN x = 2 THEN NULL ELSE x::TIMESTAMP END ts, x v FROM long_sequence(3))
                                        TIMESTAMP(ts) PARTITION BY DAY\s""" + walMode
                        );
                        Assert.fail("expected the copy to fail");
                    } catch (CairoException e) {
                        assertContains(e.getFlyweightMessage(), "designated timestamp column cannot be NULL");
                        Assert.assertEquals(13, e.getPosition());
                        final Throwable[] suppressed = e.getSuppressed();
                        Assert.assertEquals(1, suppressed.length);
                        Assert.assertEquals(failingCall, suppressed[0].getMessage());
                    }
                    assertEquals(
                            "started".equals(failingCall)
                                    ? """
                                    created x
                                    started x
                                    rolled back x
                                    """
                                    : """
                                    created x
                                    started x
                                    rolled back x
                                    finished x
                                    """,
                            calls
                    );
                    Assert.assertNull(engine.getTableTokenIfExists("x"));
                    drainWalQueue();
                }
            }
        });
    }

    @Test
    public void testDdlListenerFailureDoesNotHideTheWriterFailure() throws Exception {
        // The writer that fails to apply a column change reports its own failure, with that of the listener it calls
        // then, see testDdlListenerHearsOfColumnChangesTheWriterFailsToApply().
        final FailingWalSegmentMetaFilesFacade ff = new FailingWalSegmentMetaFilesFacade();
        // as the overload without a FilesFacade does, before the leak check counts the open files
        engine.clear();
        assertMemoryLeak(ff, () -> {
            final StringSink calls = new StringSink();
            engine.setDdlListener(newColumnChangeRecorder(calls, true));

            execute("CREATE TABLE tab (ts TIMESTAMP, x INT, y INT, z INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("tab");
            try (WalWriter laggingWriter = getWalWriter("tab")) {
                // keeps this writer busy, see testDdlListenerHearsOfColumnChangesTheWriterFailsToApply()
                final TableWriter.Row row = laggingWriter.newRow(0);
                row.putInt(1, 42);
                row.append();

                ff.arm(tableToken, laggingWriter.getWalId());
                assertWriterFailureWithListenerFailure("ALTER TABLE tab DROP COLUMN y", "onColumnDropped");
                ff.arm(tableToken, laggingWriter.getWalId());
                assertWriterFailureWithListenerFailure("ALTER TABLE tab RENAME COLUMN z TO v", "onColumnRenamed");
                Assert.assertEquals(2, ff.getFailureCount());
                laggingWriter.commit();
            }
            drainWalQueue();
            assertEquals(
                    """
                            dropped y
                            renamed z to v
                            """,
                    calls
            );
            assertQuery("SELECT * FROM tab").expectSize().timestamp("ts").returns("""
                    ts\tx\tv
                    1970-01-01T00:00:00.000000Z\t42\tnull
                    """);
        });
    }

    @Test
    public void testDdlListenerHearsOfColumnChangesTheWriterFailsToApply() throws Exception {
        // A WAL writer applies a column change to itself only once the sequencer has committed it, so the change stands
        // when the writer fails to apply it. No writer that replays the change calls the listener, see
        // testDdlListenerNotCalledWhenWalWriterReplaysColumnChanges(), so the writer that fails does.
        final FailingWalSegmentMetaFilesFacade ff = new FailingWalSegmentMetaFilesFacade();
        // as the overload without a FilesFacade does, before the leak check counts the open files
        engine.clear();
        assertMemoryLeak(ff, () -> {
            final StringSink calls = new StringSink();
            engine.setDdlListener(newColumnChangeRecorder(calls, false));

            execute("CREATE TABLE tab (ts TIMESTAMP, x INT, y INT, z INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("tab");
            try (WalWriter laggingWriter = getWalWriter("tab")) {
                // a row it has not committed keeps this writer busy, so each ALTER takes a writer of its own
                final TableWriter.Row row = laggingWriter.newRow(0);
                row.putInt(1, 42);
                row.append();

                ff.arm(tableToken, laggingWriter.getWalId());
                assertExceptionNoLeakCheck("ALTER TABLE tab DROP COLUMN y", 0, "could not open read-write");
                ff.arm(tableToken, laggingWriter.getWalId());
                assertExceptionNoLeakCheck("ALTER TABLE tab RENAME COLUMN z TO v", 0, "could not open read-write");
                Assert.assertEquals(2, ff.getFailureCount());
                assertEquals(
                        """
                                dropped y
                                renamed z to v
                                """,
                        calls
                );

                // replays both changes, and calls the listener for neither
                laggingWriter.commit();
            }
            drainWalQueue();
            assertEquals(
                    """
                            dropped y
                            renamed z to v
                            """,
                    calls
            );
            assertQuery("SELECT * FROM tab").expectSize().timestamp("ts").returns("""
                    ts\tx\tv
                    1970-01-01T00:00:00.000000Z\t42\tnull
                    """);
        });
    }

    @Test
    public void testDdlListenerHearsOfDropStatementsBeforeAndAfter() throws Exception {
        // The drop frees the name before it calls onTableOrViewOrMatViewDropped(), so a listener that keeps state by
        // name hears of each DROP statement before it drops anything, and once it is done, whether it dropped an object,
        // failed, or found nothing to drop. DROP ALL does so around the drop of each object.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("started ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    calls.put("dropped ").put(tableToken.getTableName()).put('\n');
                }
            });

            execute("CREATE TABLE tab (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tab_nw (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, avg(x) AS avg FROM tab SAMPLE BY 1m) PARTITION BY DAY");
            execute("CREATE VIEW v AS (SELECT ts, avg(x) FROM tab SAMPLE BY 1m)");
            drainWalQueue();

            execute("DROP VIEW V");
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE TAB_NW");
            execute("DROP TABLE IF EXISTS missing");
            assertException("DROP TABLE missing", 11, "table does not exist [table=missing]");
            // refused as it compiles, so it drops nothing
            assertException("DROP VIEW tab", 10, "view name expected, got table name");
            execute("DROP TABLE tab");
            drainWalQueue();
            assertEquals(
                    """
                            started V
                            dropped v
                            finished V
                            started mv
                            dropped mv
                            finished mv
                            started TAB_NW
                            dropped tab_nw
                            finished TAB_NW
                            started missing
                            finished missing
                            started missing
                            finished missing
                            started tab
                            dropped tab
                            finished tab
                            """,
                    calls
            );

            calls.clear();
            execute("CREATE TABLE tab1 (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("DROP ALL");
            drainWalQueue();
            assertEquals(
                    """
                            started tab1
                            dropped tab1
                            finished tab1
                            """,
                    calls
            );
        });
    }

    @Test
    public void testDdlListenerHearsOfTextImportOverwrite() throws Exception {
        // Overwriting an existing table via TextLoader / CairoTextWriter drops and recreates it; the DDL listener
        // must hear DropStarted, Dropped, and DropFinished around the drop before Created for the new table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE imp_ov (x INT)");
            final StringSink calls = new StringSink();
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    calls.put("created ").put(tableToken.getTableName()).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    Assert.assertEquals(1, engine.getRoleSwitchReadLockCount());
                    calls.put("finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    Assert.assertEquals(1, engine.getRoleSwitchReadLockCount());
                    calls.put("started ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    Assert.assertEquals(1, engine.getRoleSwitchReadLockCount());
                    calls.put("dropped ").put(tableToken.getTableName()).put('\n');
                }
            });

            final byte[] csv = "a,b\n1,2\n".getBytes(Files.UTF_8);
            final long buf = Unsafe.malloc(csv.length, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            try (TextLoader loader = new TextLoader(engine)) {
                for (int i = 0; i < csv.length; i++) {
                    Unsafe.putByte(buf + i, csv[i]);
                }
                loader.setState(TextLoader.ANALYZE_STRUCTURE);
                loader.configureDestination(new Utf8String("imp_ov"), true, Atomicity.SKIP_ROW, PartitionBy.NONE, null, null);
                loader.configureColumnDelimiter((byte) ',');
                loader.setForceHeaders(true);
                loader.parse(buf, buf + csv.length, AllowAllSecurityContext.INSTANCE);
                loader.wrapUp();
            } finally {
                Unsafe.free(buf, csv.length, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            }

            assertEquals(
                    """
                            started imp_ov
                            dropped imp_ov
                            finished imp_ov
                            created imp_ov
                            """,
                    calls
            );
            Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
        });
    }

    @Test
    public void testDdlListenerHearsOfTheDropOfAFailedCreateTableAsSelect() throws Exception {
        // CREATE TABLE AS SELECT tells the listener of the table it creates before it copies the rows, and drops the table
        // when the copy fails. The listener hears that the creation is rolled back, with the context of the creation,
        // between the pair of calls of a DROP statement, so that one that keeps state by name takes back what the
        // creation added rather than hand it to the next table of the name. A listener that does not tell a rolled back
        // creation from a DROP statement hears of a drop.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                calls.clear();
                engine.setDdlListener(newCreateAndDropRecorder(calls, null, false));
                assertExceptionNoLeakCheck(
                        """
                                CREATE TABLE x AS (SELECT CASE WHEN x = 2 THEN NULL ELSE x::TIMESTAMP END ts, x v FROM long_sequence(3))
                                TIMESTAMP(ts) PARTITION BY DAY\s""" + walMode,
                        13,
                        "designated timestamp column cannot be NULL"
                );
                assertEquals(
                        """
                                created x
                                started x
                                dropped x
                                finished x
                                """,
                        calls
                );
                Assert.assertNull(engine.getTableTokenIfExists("x"));

                engine.setDdlListener(newCreateAndDropRecorder(calls, null));
                calls.clear();
                // the second row has no designated timestamp
                assertExceptionNoLeakCheck(
                        """
                                CREATE TABLE x AS (SELECT CASE WHEN x = 2 THEN NULL ELSE x::TIMESTAMP END ts, x v FROM long_sequence(3))
                                TIMESTAMP(ts) PARTITION BY DAY\s""" + walMode,
                        13,
                        "designated timestamp column cannot be NULL"
                );
                // a value that the copy cannot cast
                assertExceptionNoLeakCheck(
                        """
                                CREATE TABLE y AS (SELECT x::TIMESTAMP ts, x * 500 v FROM long_sequence(3)), CAST(v AS BYTE)
                                TIMESTAMP(ts) PARTITION BY DAY\s""" + walMode,
                        0,
                        "inconvertible value: 500 [LONG -> BYTE]"
                );
                assertEquals(
                        """
                                created x
                                started x
                                rolled back x
                                finished x
                                created y
                                started y
                                rolled back y
                                finished y
                                """,
                        calls
                );
                Assert.assertNull(engine.getTableTokenIfExists("x"));
                Assert.assertNull(engine.getTableTokenIfExists("y"));

                // the names are free again
                execute("CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                execute("CREATE TABLE Y (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                execute("DROP TABLE x");
                execute("DROP TABLE Y");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDdlListenerHearsOfTheDropOfALiveViewOnceItsRefreshStops() throws Exception {
        // The drop of a live view waits for an in-flight refresh turn, which commits under the role-switch read lock that
        // it takes afresh, behind a pending role switch. A listener that took that lock at the start of the pair of calls
        // around the drop, and kept it to the end, would make the drop wait for the turn under it, so the engine starts
        // the pair only once the view is marked dropped and no turn runs, for DROP LIVE VIEW and DROP ALL alike, once per
        // view.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("started ").put(name);
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(name);
                    if (instance != null) {
                        calls.put(instance.isDropped() ? ", view dropped" : ", view not dropped");
                        if (instance.tryLockForRefresh()) {
                            instance.unlockAfterRefresh();
                            calls.put(", no refresh turn");
                        } else {
                            calls.put(", a refresh turn runs");
                        }
                    }
                    calls.put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    calls.put("dropped ").put(tableToken.getTableName()).put('\n');
                }
            });

            execute("CREATE TABLE tab (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS (SELECT ts, x, count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM tab)");
            drainWalQueue();
            execute("DROP LIVE VIEW lv");
            // a live view that does not exist drops nothing, and the listener hears of nothing
            execute("DROP LIVE VIEW IF EXISTS lv");
            drainWalQueue();
            assertEquals(
                    """
                            started lv, view dropped, no refresh turn
                            dropped lv
                            finished lv
                            """,
                    calls
            );

            calls.clear();
            execute("CREATE LIVE VIEW lv2 FLUSH EVERY 1s START FROM NOW AS (SELECT ts, x, count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM tab)");
            drainWalQueue();
            execute("DROP ALL");
            drainWalQueue();
            // DROP ALL drops the objects in no particular order
            final String[] lines = calls.toString().split("\n");
            Arrays.sort(lines);
            Assert.assertArrayEquals(
                    new String[]{
                            "dropped lv2",
                            "dropped tab",
                            "finished lv2",
                            "finished tab",
                            "started lv2, view dropped, no refresh turn",
                            "started tab"
                    },
                    lines
            );
        });
    }

    @Test
    public void testDdlListenerHearsOfTheDropOfARefusedLiveView() throws Exception {
        // CREATE LIVE VIEW tells the listener of the view it creates before registering the name or adding it to the
        // dependency graph, and rolls it back while the name is still locked when setup fails or the engine refuses a
        // dependency loop. The listener hears that the creation is rolled back, with the context of the creation and
        // without the DROP pair, and a failure of the listener is added to the refusal.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lv_target (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_cycle AS (SELECT ts, avg(x) AS avg_x FROM lv_target SAMPLE BY 1h) PARTITION BY DAY");
            execute("DROP TABLE lv_target");
            drainWalQueue();

            final StringSink calls = new StringSink();
            // default DdlListener treats rolled back creation as a drop
            engine.setDdlListener(newCreateAndDropRecorder(calls, null, false));
            try {
                execute("""
                        CREATE LIVE VIEW LV_TARGET FLUSH EVERY 1s START FROM NOW AS (
                            SELECT ts, avg_x, count(*) OVER (PARTITION BY avg_x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn
                            FROM mv_cycle
                        )""");
                Assert.fail("expected the loop to be refused");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "circular dependency detected for live view");
            }
            assertEquals(
                    """
                            created LV_TARGET
                            dropped LV_TARGET
                            """,
                    calls
            );
            Assert.assertNull(engine.getTableTokenIfExists("lv_target"));

            for (String failingCall : new String[]{null, "rolled back"}) {
                engine.setDdlListener(newCreateAndDropRecorder(calls, failingCall));
                calls.clear();
                try {
                    execute("""
                            CREATE LIVE VIEW LV_TARGET FLUSH EVERY 1s START FROM NOW AS (
                                SELECT ts, avg_x, count(*) OVER (PARTITION BY avg_x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn
                                FROM mv_cycle
                            )""");
                    Assert.fail("expected the loop to be refused");
                } catch (CairoException e) {
                    assertContains(e.getFlyweightMessage(), "circular dependency detected for live view");
                    final Throwable[] suppressed = e.getSuppressed();
                    Assert.assertEquals(failingCall == null ? 0 : 1, suppressed.length);
                    if (failingCall != null) {
                        Assert.assertEquals(failingCall, suppressed[0].getMessage());
                    }
                }
                assertEquals(
                        """
                                created LV_TARGET
                                rolled back LV_TARGET
                                """,
                        calls
                );
                Assert.assertNull(engine.getTableTokenIfExists("lv_target"));
                drainWalQueue();
            }

            // the name is free again
            execute("CREATE TABLE lv_target (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("DROP TABLE lv_target");
            drainWalQueue();
        });
    }

    @Test
    public void testDdlListenerHearsOfTheDropOfARefusedMaterializedView() throws Exception {
        // CREATE MATERIALIZED VIEW tells the listener of the view it creates before the engine registers the view, and
        // drops the view when the engine refuses it, as it refuses a view that would close a dependency loop. The
        // listener hears that the creation is rolled back, between the pair of calls of a DROP statement, and a failure
        // of the listener is added to the refusal, which the statement reports.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW a AS (SELECT ts, avg(x) AS x FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW b AS (SELECT ts, avg(x) AS x FROM a SAMPLE BY 2h) PARTITION BY DAY");
            execute("DROP MATERIALIZED VIEW a");
            drainWalQueue();

            final StringSink calls = new StringSink();
            for (String failingCall : new String[]{null, "started", "rolled back", "finished"}) {
                engine.setDdlListener(newCreateAndDropRecorder(calls, failingCall));
                calls.clear();
                try {
                    // A, on b, which is on the dropped a, would close the loop A -> b -> A
                    execute("CREATE MATERIALIZED VIEW A AS (SELECT ts, avg(x) AS x FROM b SAMPLE BY 4h) PARTITION BY DAY");
                    Assert.fail("expected the loop to be refused");
                } catch (CairoException e) {
                    assertContains(e.getFlyweightMessage(), "circular dependency detected for materialized view [view=A, baseTable=b]");
                    final Throwable[] suppressed = e.getSuppressed();
                    Assert.assertEquals(failingCall == null ? 0 : 1, suppressed.length);
                    if (failingCall != null) {
                        Assert.assertEquals(failingCall, suppressed[0].getMessage());
                    }
                }
                assertEquals(
                        "started".equals(failingCall)
                                ? """
                                created A
                                started A
                                rolled back A
                                """
                                : """
                                created A
                                started A
                                rolled back A
                                finished A
                                """,
                        calls
                );
                Assert.assertNull(engine.getTableTokenIfExists("a"));
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDdlListenerHearsTheEndOfAFailedDropOfAFailedCreateTableAsSelect() throws Exception {
        // When the drop that undoes a CREATE TABLE AS SELECT fails, the table stays, and the listener hears of no drop,
        // but the pair of calls around the drop ends all the same: a listener that holds the name back until then would
        // otherwise hold it back for good.
        final AtomicBoolean failNextTableRemoval = new AtomicBoolean();
        ff = new TestFilesFacadeImpl() {
            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                if (failNextTableRemoval.get()) {
                    final String pathStr = path.toString();
                    final String dirName = pathStr.substring(pathStr.lastIndexOf(Files.SEPARATOR) + 1);
                    // the directory of the table, rather than one of its partitions
                    if (dirName.equals("x") || dirName.startsWith("x~")) {
                        failNextTableRemoval.set(false);
                        return false;
                    }
                }
                return super.unlinkOrRemove(path, LOG);
            }
        };
        assertMemoryLeak(ff, () -> {
            final StringSink calls = new StringSink();
            engine.setDdlListener(newCreateAndDropRecorder(calls, null));
            failNextTableRemoval.set(true);
            try {
                execute("""
                        CREATE TABLE x AS (SELECT CASE WHEN x = 2 THEN NULL ELSE x::TIMESTAMP END ts, x v FROM long_sequence(3))
                        TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                Assert.fail("expected the drop to fail");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "could not remove table");
            }
            Assert.assertFalse(failNextTableRemoval.get());
            assertEquals(
                    """
                            created x
                            started x
                            finished x
                            """,
                    calls
            );
            Assert.assertNotNull(engine.getTableTokenIfExists("x"));
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testDdlListenerInterruptRetriesDropStartedOnFailedCreate() throws Exception {
        // When onTableOrViewOrMatViewDropStarted() fails because the calling thread was interrupted,
        // failed-CREATE cleanup must retry DropStarted uninterruptibly, avoid suppressing the interrupt
        // failure onto the create error, still run rollback + DropFinished, and preserve the thread's
        // interrupt status on exit.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                calls.clear();
                final AtomicBoolean hasInterruptedOnce = new AtomicBoolean(false);
                engine.setDdlListener(new DefaultDdlListener() {
                    @Override
                    public void onTableOrViewOrMatViewCreateRolledBack(SecurityContext securityContext, TableToken tableToken) {
                        calls.put("rolled back ").put(tableToken.getTableName()).put('\n');
                    }

                    @Override
                    public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                        calls.put("created ").put(tableToken.getTableName()).put('\n');
                    }

                    @Override
                    public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                        calls.put("finished ").put(name).put('\n');
                    }

                    @Override
                    public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                        calls.put("started ").put(name).put('\n');
                        if (hasInterruptedOnce.compareAndSet(false, true)) {
                            Thread.currentThread().interrupt();
                            throw CairoException.nonCritical().put("interrupted waiting for drop fence");
                        }
                    }
                });
                try {
                    execute(
                            """
                                    CREATE TABLE x AS (SELECT CASE WHEN x = 2 THEN NULL ELSE x::TIMESTAMP END ts, x v FROM long_sequence(3))
                                    TIMESTAMP(ts) PARTITION BY DAY\s""" + walMode
                    );
                    Assert.fail("expected the copy to fail");
                } catch (CairoException e) {
                    assertContains(e.getFlyweightMessage(), "designated timestamp column cannot be NULL");
                    Assert.assertEquals(0, e.getSuppressed().length);
                    Assert.assertTrue("interrupt status must be preserved on exit", Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
                assertEquals(
                        """
                                created x
                                started x
                                started x
                                rolled back x
                                finished x
                                """,
                        calls
                );
                Assert.assertNull(engine.getTableTokenIfExists("x"));
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDdlListenerNotCalledWhenWalWriterFailsToReplayColumnChanges() throws Exception {
        // A writer that fails to replay a column change does not call the listener either, as the writer that made the
        // change has, see testDdlListenerNotCalledWhenWalWriterReplaysColumnChanges().
        final FailingWalSegmentMetaFilesFacade ff = new FailingWalSegmentMetaFilesFacade();
        // as the overload without a FilesFacade does, before the leak check counts the open files
        engine.clear();
        assertMemoryLeak(ff, () -> {
            final StringSink calls = new StringSink();
            engine.setDdlListener(newColumnChangeRecorder(calls, false));

            execute("CREATE TABLE tab (ts TIMESTAMP, x INT, y INT, z INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("tab");
            for (String alter : new String[]{"ALTER TABLE tab DROP COLUMN y", "ALTER TABLE tab RENAME COLUMN z TO v"}) {
                try (WalWriter laggingWriter = getWalWriter("tab")) {
                    final TableWriter.Row row = laggingWriter.newRow(0);
                    row.putInt(1, 42);
                    row.append();
                    execute(alter);

                    ff.armForWal(tableToken, laggingWriter.getWalId());
                    try {
                        laggingWriter.commit();
                        Assert.fail("the replay of " + alter + " was expected to fail");
                    } catch (CairoException e) {
                        assertContains(e.getFlyweightMessage(), "could not open read-write");
                    }
                }
            }
            Assert.assertEquals(2, ff.getFailureCount());
            drainWalQueue();
            assertEquals(
                    """
                            dropped y
                            renamed z to v
                            """,
                    calls
            );
            // the rows of the writers that failed are not committed
            assertQuery("SELECT * FROM tab").expectSize().timestamp("ts").returns("""
                    ts\tx\tv
                    """);
        });
    }

    @Test
    public void testDdlListenerNotCalledWhenWalWriterReplaysColumnChanges() throws Exception {
        // A WAL writer that lags behind changes to the columns of its table replays them from the sequencer when it
        // commits next. Only the writer that made each change calls the listener: the column may have been added again
        // since, here in another case, and the listener would drop or move what it holds for that column.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    calls.put("added ").put(columnName).put('\n');
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    calls.put("dropped ").put(columnName).put('\n');
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    calls.put("renamed ").put(oldColumnName).put(" to ").put(newColumnName).put('\n');
                }
            });

            execute("CREATE TABLE tab (ts TIMESTAMP, x INT, y INT, z INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (WalWriter walWriter = getWalWriter("tab")) {
                final TableWriter.Row row = walWriter.newRow(0);
                row.putInt(1, 42);
                row.append();
                execute("ALTER TABLE tab DROP COLUMN y");
                execute("ALTER TABLE tab ADD COLUMN Y INT");
                execute("ALTER TABLE tab RENAME COLUMN z TO v");
                execute("ALTER TABLE tab ADD COLUMN z INT");
                walWriter.commit();
            }
            drainWalQueue();
            assertEquals(
                    """
                            dropped y
                            added Y
                            renamed z to v
                            added z
                            """,
                    calls
            );
            assertQuery("SELECT * FROM tab").expectSize().timestamp("ts").returns("""
                    ts\tx\tv\tY\tz
                    1970-01-01T00:00:00.000000Z\t42\tnull\tnull\tnull
                    """);
        });
    }

    @Test
    public void testDdlListenerReplacesListenerMidDrop() throws Exception {
        // A DROP statement can run across a listener replacement (for example, a role switch that replaces the
        // engine's DDL listener between onTableOrViewOrMatViewDropStarted() and completion of the drop). The
        // drop notification must be dispatched to the live listener, while DropFinished stays paired with the
        // listener that received DropStarted.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            final DefaultDdlListener replacementListener = new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("new:finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("new:started ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    calls.put("new:dropped ").put(tableToken.getTableName()).put('\n');
                }
            };
            final DefaultDdlListener startListener = new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("start:finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("start:started ").put(name).put('\n');
                    engine.setDdlListener(replacementListener);
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    calls.put("start:dropped ").put(tableToken.getTableName()).put('\n');
                }
            };

            execute("CREATE TABLE tab (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tab_nw (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, avg(x) AS avg FROM tab SAMPLE BY 1m) PARTITION BY DAY");
            execute("CREATE VIEW v AS (SELECT ts, avg(x) FROM tab SAMPLE BY 1m)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS (SELECT ts, x, count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM tab)");
            drainWalQueue();

            engine.setDdlListener(startListener);
            execute("DROP LIVE VIEW lv");
            engine.setDdlListener(startListener);
            execute("DROP VIEW v");
            engine.setDdlListener(startListener);
            execute("DROP MATERIALIZED VIEW mv");
            engine.setDdlListener(startListener);
            execute("DROP TABLE tab_nw");
            engine.setDdlListener(startListener);
            execute("DROP TABLE IF EXISTS missing");
            engine.setDdlListener(startListener);
            assertException("DROP TABLE missing", 11, "table does not exist [table=missing]");
            engine.setDdlListener(startListener);
            execute("DROP TABLE tab");
            drainWalQueue();

            assertEquals(
                    """
                            start:started lv
                            new:dropped lv
                            start:finished lv
                            start:started v
                            new:dropped v
                            start:finished v
                            start:started mv
                            new:dropped mv
                            start:finished mv
                            start:started tab_nw
                            new:dropped tab_nw
                            start:finished tab_nw
                            start:started missing
                            start:finished missing
                            start:started missing
                            start:finished missing
                            start:started tab
                            new:dropped tab
                            start:finished tab
                            """,
                    calls
            );

            // DROP ALL TABLES replaces the listener on each object's DropStarted: both live views
            // (through CairoEngine.dropLiveView) and regular WAL/non-WAL tables (through
            // SqlCompilerImpl.executeDropAllTables) must dispatch onDropped to the live listener
            // while keeping DropFinished paired with startListener.
            calls.clear();
            execute("CREATE TABLE tab_all (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tab_all_nw (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            drainWalQueue();
            execute("CREATE LIVE VIEW lv_all FLUSH EVERY 1s START FROM NOW AS (SELECT ts, x, count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM tab_all)");
            drainWalQueue();

            final DefaultDdlListener dropAllStartListener = new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("start:finished ").put(name).put('\n');
                    // Restore startListener so the next object in DROP ALL exercises a fresh swap.
                    engine.setDdlListener(this);
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("start:started ").put(name).put('\n');
                    engine.setDdlListener(replacementListener);
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    calls.put("start:dropped ").put(tableToken.getTableName()).put('\n');
                }
            };
            engine.setDdlListener(dropAllStartListener);
            execute("DROP ALL TABLES");
            drainWalQueue();

            final String dropAllCalls = calls.toString();
            for (String expectedName : new String[]{"lv_all", "tab_all", "tab_all_nw"}) {
                final String expectedTriplet = "start:started " + expectedName + '\n'
                        + "new:dropped " + expectedName + '\n'
                        + "start:finished " + expectedName + '\n';
                Assert.assertTrue("missing expected triplet for " + expectedName + " in:\n" + dropAllCalls, dropAllCalls.contains(expectedTriplet));
            }
            Assert.assertFalse("stale startListener received onDropped:\n" + dropAllCalls, dropAllCalls.contains("start:dropped "));
        });
    }

    @Test
    public void testDdlListenerReplacesListenerMidFailedCreate() throws Exception {
        // When the engine's DDL listener is replaced between onTableOrViewOrMatViewDropStarted() and
        // onTableOrViewOrMatViewCreateRolledBack() during failed-create cleanup, the rollback notification
        // must be dispatched to the live listener while DropFinished stays paired with startListener.
        assertMemoryLeak(() -> {
            final StringSink calls = new StringSink();
            final DefaultDdlListener replacementListener = new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewCreateRolledBack(SecurityContext securityContext, TableToken tableToken) {
                    calls.put("new:rolled back ").put(tableToken.getTableName()).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("new:finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("new:started ").put(name).put('\n');
                }
            };
            final DefaultDdlListener startListener = new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewCreateRolledBack(SecurityContext securityContext, TableToken tableToken) {
                    calls.put("start:rolled back ").put(tableToken.getTableName()).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    calls.put("start:created ").put(tableToken.getTableName()).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                    calls.put("start:finished ").put(name).put('\n');
                }

                @Override
                public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                    calls.put("start:started ").put(name).put('\n');
                    engine.setDdlListener(replacementListener);
                }
            };

            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                calls.clear();
                engine.setDdlListener(startListener);
                try {
                    execute(
                            "CREATE TABLE x AS (SELECT CASE WHEN x = 2 THEN NULL ELSE x::TIMESTAMP END ts, x v FROM long_sequence(3)) "
                                    + "TIMESTAMP(ts) PARTITION BY DAY " + walMode
                    );
                    Assert.fail("expected the copy to fail");
                } catch (CairoException e) {
                    assertContains(e.getFlyweightMessage(), "designated timestamp column cannot be NULL");
                }
                assertEquals(
                        """
                                start:created x
                                start:started x
                                new:rolled back x
                                start:finished x
                                """,
                        calls
                );
                Assert.assertNull(engine.getTableTokenIfExists("x"));
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDdlListenerTextImportOverwriteRefusedInReadOnlyMode() throws Exception {
        // When the engine enters read-only mode (for example on a replica demotion), an overwrite import must
        // refuse the drop under the role-switch read lock without firing DDL drop callbacks or dropping the table.
        assertMemoryLeak(() -> {
            final AtomicBoolean isReadOnly = new AtomicBoolean(false);
            final StringSink calls = new StringSink();
            final CairoEngine roEngine = new CairoEngine(
                    new DefaultTestCairoConfiguration(temp.newFolder("ro_imp_overwrite").getAbsolutePath())
            ) {
                @Override
                public boolean isReadOnlyMode() {
                    return isReadOnly.get();
                }
            };
            try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(roEngine)) {
                roEngine.execute("CREATE TABLE imp_ro (x INT)", ctx);
                roEngine.setDdlListener(new DefaultDdlListener() {
                    @Override
                    public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                        calls.put("finished ").put(name).put('\n');
                    }

                    @Override
                    public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                        calls.put("started ").put(name).put('\n');
                    }

                    @Override
                    public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                        calls.put("dropped ").put(tableToken.getTableName()).put('\n');
                    }
                });
                isReadOnly.set(true);

                final byte[] csv = "a,b\n1,2\n".getBytes(Files.UTF_8);
                final long buf = Unsafe.malloc(csv.length, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                try (TextLoader loader = new TextLoader(roEngine)) {
                    for (int i = 0; i < csv.length; i++) {
                        Unsafe.putByte(buf + i, csv[i]);
                    }
                    loader.setState(TextLoader.ANALYZE_STRUCTURE);
                    loader.configureDestination(new Utf8String("imp_ro"), true, Atomicity.SKIP_ROW, PartitionBy.NONE, null, null);
                    loader.configureColumnDelimiter((byte) ',');
                    loader.setForceHeaders(true);
                    try {
                        loader.parse(buf, buf + csv.length, AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected read-only refusal");
                    } catch (CairoException e) {
                        assertContains(e.getFlyweightMessage(), "read-only");
                    }
                } finally {
                    Unsafe.free(buf, csv.length, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                }
                Assert.assertEquals(0, roEngine.getRoleSwitchReadLockCount());
                Assert.assertEquals(0, calls.length());
                Assert.assertNotNull(roEngine.getTableTokenIfExists("imp_ro"));
            } finally {
                roEngine.close();
            }
        });
    }

    @Test
    public void testFailedCreateTableAsSelectLeavesTheNameLockOfAnotherCreate() throws Exception {
        // The drop that undoes a CREATE TABLE AS SELECT whose copy fails frees the name, and a CREATE of the name in
        // another session can lock it before the undo ends. The undo leaves that lock alone: the CREATE TABLE AS SELECT
        // registered the name before it copied the rows, which ended its own lock of the name.
        assertMemoryLeak(() -> {
            final Thread ctasThread = Thread.currentThread();
            final AtomicReference<Thread> createThread = new AtomicReference<>();
            final CountDownLatch isNameLocked = new CountDownLatch(1);
            final CountDownLatch isUndoDone = new CountDownLatch(1);
            final AtomicReference<Throwable> createFailure = new AtomicReference<>();
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    // The engine calls this once it has locked the name, and registers the name after it. The CREATE of
                    // the other session holds its lock here until the undo has ended.
                    if (Thread.currentThread() == createThread.get()) {
                        isNameLocked.countDown();
                        try {
                            Assert.assertTrue(isUndoDone.await(60, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                }
            });
            final AtomicBoolean isArmed = new AtomicBoolean(true);
            // runs on the thread of the drop of a WAL table, once the drop has freed the name
            CairoEngine.setRoleSwitchMintObserver(() -> {
                if (Thread.currentThread() == ctasThread && engine.getTableTokenIfExists("x") == null && isArmed.compareAndSet(true, false)) {
                    final Thread thread = new Thread(() -> {
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            engine.execute("CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", executionContext);
                        } catch (Throwable th) {
                            createFailure.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    createThread.set(thread);
                    thread.start();
                    try {
                        Assert.assertTrue(isNameLocked.await(60, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            try {
                // the second row has no designated timestamp
                assertExceptionNoLeakCheck(
                        """
                                CREATE TABLE x AS (SELECT CASE WHEN x = 2 THEN NULL ELSE x::TIMESTAMP END ts, x v FROM long_sequence(3))
                                TIMESTAMP(ts) PARTITION BY DAY WAL""",
                        13,
                        "designated timestamp column cannot be NULL"
                );
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
                isUndoDone.countDown();
            }
            Assert.assertFalse(isArmed.get());
            final Thread thread = createThread.get();
            thread.join(60_000);
            Assert.assertFalse(thread.isAlive());
            if (createFailure.get() != null) {
                throw new AssertionError("the CREATE of the other session failed", createFailure.get());
            }
            Assert.assertNotNull(engine.getTableTokenIfExists("x"));
            execute("DROP TABLE x");
            drainWalQueue();
        });
    }

    @Test
    public void testDdlListenerDropAllNonWal() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];
            final Set<String> droppedNames = new HashSet<>();

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    droppedNames.add(tableToken.getTableName());
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            // Create 2 non-WAL tables and 1 view
            execute("CREATE TABLE tab1 (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE tab2 (ts TIMESTAMP, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE VIEW v AS (SELECT ts, min(x) FROM tab1 SAMPLE BY 1m)");

            execute("DROP ALL");

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(3, callbackCounters[3]);
            Assert.assertEquals(3, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);
            Assert.assertEquals(Set.of("tab1", "tab2", "v"), droppedNames);

            droppedNames.clear();
            execute("CREATE TABLE tab1 (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE tab2 (ts TIMESTAMP, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            execute("DROP ALL TABLES");

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(5, callbackCounters[3]);
            Assert.assertEquals(5, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);
            Assert.assertEquals(Set.of("tab1", "tab2"), droppedNames);
        });
    }

    @Test
    public void testDdlListenerBypassedForSystemTables() throws Exception {
        assertMemoryLeak(() -> {
            final DdlListener custom = new DefaultDdlListener() {
            };
            engine.setDdlListener(custom);

            Assert.assertSame(DefaultDdlListener.INSTANCE, engine.getDdlListener(QueryTracingJob.TABLE_NAME));
            Assert.assertSame(custom, engine.getDdlListener("user_table"));
        });
    }

    @Test
    public void testDdlListenerDropAll() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];
            final Set<String> droppedNames = new HashSet<>();

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    droppedNames.add(tableToken.getTableName());
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            // Create 2 tables, 1 materialized view, 1 view
            execute("CREATE TABLE tab1 (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tab2 (ts TIMESTAMP, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, avg(x) AS avg FROM tab1 SAMPLE BY 1m) PARTITION BY DAY");
            drainWalQueue();
            execute("CREATE VIEW v AS (SELECT ts, avg(x) FROM tab1 SAMPLE BY 1m)");
            drainWalQueue();

            execute("DROP ALL");
            drainWalQueue();

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(4, callbackCounters[3]);
            Assert.assertEquals(4, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);
            Assert.assertEquals(Set.of("tab1", "tab2", "mv", "v"), droppedNames);

            droppedNames.clear();
            execute("CREATE TABLE tab1 (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tab2 (ts TIMESTAMP, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            execute("DROP ALL TABLES");
            drainWalQueue();

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(6, callbackCounters[3]);
            Assert.assertEquals(6, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);
            Assert.assertEquals(Set.of("tab1", "tab2"), droppedNames);
        });
    }

    @Test
    public void testDdlListenerOnColumnDrop() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callCount = new int[1];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertTrue(Chars.equals("z", columnName));
                    callCount[0]++;
                }
            });

            execute("CREATE TABLE tab(ts TIMESTAMP, x LONG, z INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            try (TableWriter writer = getWriter("tab")) {
                writer.removeColumn("z", AllowAllSecurityContext.INSTANCE);
            }

            Assert.assertEquals(1, callCount[0]);

            // cleanup
            execute("DROP TABLE tab");
        });
    }

    @Test
    public void testDdlListenerExceptionPropagation() throws Exception {
        assertMemoryLeak(() -> {
            final DefaultDdlListener throwingListener = new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    throw new RuntimeException("onColumnAdded");
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    throw new RuntimeException("onColumnDropped");
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    throw new RuntimeException("onColumnRenamed");
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    throw new RuntimeException("onTableOrViewOrMatViewCreated");
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    throw new RuntimeException("onTableOrViewOrMatViewDropped");
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    throw new RuntimeException("onTableRenamed");
                }
            };

            // set up table with no-op listener, then switch to the throwing one
            execute("CREATE TABLE tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            engine.setDdlListener(throwingListener);

            final TableToken tableToken = engine.verifyTableName("tab");

            // ADD COLUMN
            assertListenerException("onColumnAdded",
                    () -> execute("ALTER TABLE tab ADD COLUMN z VARCHAR"));
            drainWalQueue();
            // ADD COLUMN is not transactional, callback of the listener is fired after the column has been added.
            // The column should exist even when the callback fails.
            try (TableMetadata metadata = engine.getTableMetadata(tableToken)) {
                Assert.assertEquals(3, metadata.getColumnIndexQuiet("z"));
            }

            // RENAME COLUMN
            assertListenerException("onColumnRenamed",
                    () -> execute("ALTER TABLE tab RENAME COLUMN z TO v"));
            drainWalQueue();
            // RENAME COLUMN is not transactional, callback of the listener is fired after the column has been renamed.
            // The column should be renamed even when the callback fails.
            try (TableMetadata metadata = engine.getTableMetadata(tableToken)) {
                Assert.assertEquals(3, metadata.getColumnIndexQuiet("v"));
                Assert.assertEquals(-1, metadata.getColumnIndexQuiet("z"));
            }

            // DROP COLUMN
            assertListenerException("onColumnDropped",
                    () -> execute("ALTER TABLE tab DROP COLUMN v"));
            drainWalQueue();
            // DROP COLUMN is not transactional, callback of the listener is fired after the column has been dropped.
            // The column should be removed even when the callback fails.
            try (TableMetadata metadata = engine.getTableMetadata(tableToken)) {
                Assert.assertEquals(-1, metadata.getColumnIndexQuiet("v"));
            }

            // CREATE MATERIALIZED VIEW
            assertListenerException("onTableOrViewOrMatViewCreated",
                    () -> execute("CREATE MATERIALIZED VIEW mv3 AS (SELECT ts, avg(x) AS avg_x FROM tab SAMPLE BY 10m) PARTITION BY DAY"));
            drainWalQueue();
            // CREATE MATERIALIZED VIEW is transactional - the mat view is not created, if the DDL listener throws
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("mv3"));
            Assert.assertNull(engine.getTableTokenIfExists("mv3"));

            // CREATE VIEW
            assertListenerException("onTableOrViewOrMatViewCreated",
                    () -> execute("CREATE VIEW v3 AS (SELECT ts, avg(x) AS avg_x FROM tab SAMPLE BY 10m)"));
            drainWalQueue();
            // CREATE VIEW is transactional - the view is not created, if the DDL listener throws
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("v3"));
            Assert.assertNull(engine.getTableTokenIfExists("v3"));

            // RENAME TABLE
            assertListenerException("onTableRenamed",
                    () -> execute("RENAME TABLE tab TO tab2"));
            drainWalQueue();
            // RENAME TABLE is not transactional, callback of the listener is fired after the table has been renamed.
            // The rename should succeed even when the callback fails.
            Assert.assertNull(engine.getTableTokenIfExists("tab"));
            Assert.assertNotNull(engine.getTableTokenIfExists("tab2"));

            // DROP TABLE
            assertListenerException("onTableOrViewOrMatViewDropped",
                    () -> execute("DROP TABLE tab2"));
            drainWalQueue();
            // DROP TABLE is not transactional, callback of the listener is fired after the table has been dropped.
            // The drop should succeed even when the callback fails.
            Assert.assertNull(engine.getTableTokenIfExists("tab2"));

            // CREATE TABLE - non-WAL
            assertListenerException("onTableOrViewOrMatViewCreated",
                    () -> execute("CREATE TABLE tab3(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"));
            // CREATE TABLE is transactional - the table is not created, if the DDL listener throws
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("tab3"));
            Assert.assertNull(engine.getTableTokenIfExists("tab3"));

            // CREATE TABLE - WAL
            assertListenerException("onTableOrViewOrMatViewCreated",
                    () -> execute("CREATE TABLE tab3(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL"));
            drainWalQueue();
            // CREATE TABLE is transactional - the table is not created, if the DDL listener throws
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("tab3"));
            Assert.assertNull(engine.getTableTokenIfExists("tab3"));

            // cleanup
            engine.setDdlListener(DefaultDdlListener.INSTANCE);
        });
    }

    @Test
    public void testDdlListenerWithNonWalTable() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    assertEquals("admin", securityContext.getPrincipal());
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertTrue(Chars.equals("z", columnName));
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertTrue(Chars.equals("v", columnName));
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertTrue(Chars.equals("z", oldColumnName));
                    Assert.assertTrue(Chars.equals("v", newColumnName));
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    assertEquals("tab2", tableToken.getTableName());
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    assertEquals("admin", securityContext.getPrincipal());
                    assertEquals("tab", tableToken.getTableName());
                    Assert.assertEquals(TableUtils.TABLE_KIND_REGULAR_TABLE, tableKind);
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    assertEquals("tab", oldTableToken.getTableName());
                    assertEquals("tab2", newTableToken.getTableName());
                    callbackCounters[5]++;
                }
            });

            execute("CREATE TABLE tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("ALTER TABLE tab ADD COLUMN z VARCHAR");
            execute("ALTER TABLE tab RENAME COLUMN z TO v");
            execute("ALTER TABLE tab DROP COLUMN v");
            execute("RENAME TABLE tab TO tab2");
            execute("DROP TABLE tab2");

            for (int callbackCounter : callbackCounters) {
                Assert.assertEquals(1, callbackCounter);
            }
        });
    }

    @Test
    public void testDdlListenerWithLiveView() throws Exception {
        assertMemoryLeak(() -> {
            engine.setDdlListener(DefaultDdlListener.INSTANCE);

            execute("CREATE TABLE tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    assertEquals("lv", tableToken.getTableName());
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    assertEquals("admin", securityContext.getPrincipal());
                    assertEquals("lv", tableToken.getTableName());
                    // TABLE_KIND_REGULAR_TABLE is used for tables, views, mat views and live views too
                    // table kind only distinguishes between regular vs. temp parquet export tables
                    Assert.assertEquals(TableUtils.TABLE_KIND_REGULAR_TABLE, tableKind);
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS (SELECT ts, x, count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM tab)");
            drainWalQueue();
            execute("DROP LIVE VIEW lv");
            drainWalQueue();

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(1, callbackCounters[3]);
            Assert.assertEquals(1, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);

            // cleanup
            engine.setDdlListener(DefaultDdlListener.INSTANCE);
            execute("DROP TABLE tab");
            drainWalQueue();
        });
    }

    @Test
    public void testDdlListenerWithMatView() throws Exception {
        assertMemoryLeak(() -> {
            engine.setDdlListener(DefaultDdlListener.INSTANCE);

            execute("CREATE TABLE tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    assertEquals("mv", tableToken.getTableName());
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    assertEquals("admin", securityContext.getPrincipal());
                    assertEquals("mv", tableToken.getTableName());
                    // TABLE_KIND_REGULAR_TABLE is used for tables, views and mat views too
                    // table kind only distinguishes between regular vs. temp parquet export tables
                    Assert.assertEquals(TableUtils.TABLE_KIND_REGULAR_TABLE, tableKind);
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, avg(x) AS avg FROM tab SAMPLE BY 1m) PARTITION BY DAY");
            drainWalQueue();
            execute("DROP MATERIALIZED VIEW mv");
            drainWalQueue();

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(1, callbackCounters[3]);
            Assert.assertEquals(1, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);

            // cleanup
            engine.setDdlListener(DefaultDdlListener.INSTANCE);
            execute("DROP TABLE tab");
            drainWalQueue();
        });
    }

    @Test
    public void testDdlListenerWithView() throws Exception {
        assertMemoryLeak(() -> {
            engine.setDdlListener(DefaultDdlListener.INSTANCE);

            execute("CREATE TABLE tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    assertEquals("v", tableToken.getTableName());
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    assertEquals("admin", securityContext.getPrincipal());
                    assertEquals("v", tableToken.getTableName());
                    // TABLE_KIND_REGULAR_TABLE is used for tables, views and mat views too
                    // table kind only distinguishes between regular vs. temp parquet export tables
                    Assert.assertEquals(TableUtils.TABLE_KIND_REGULAR_TABLE, tableKind);
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            execute("CREATE VIEW v AS (SELECT ts, avg(x) FROM tab SAMPLE BY 1m)");
            drainWalQueue();
            execute("ALTER VIEW v AS (SELECT ts, max(x) FROM tab SAMPLE BY 10m)");
            drainWalQueue();
            execute("DROP VIEW v");
            drainWalQueue();

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(1, callbackCounters[3]);
            Assert.assertEquals(1, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);

            // cleanup
            engine.setDdlListener(DefaultDdlListener.INSTANCE);
            execute("DROP TABLE tab");
            drainWalQueue();
        });
    }

    @Test
    public void testDropIfExistsNonWal() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            // dropping non-existent table should not fire
            execute("DROP TABLE IF EXISTS tab");

            for (int callbackCounter : callbackCounters) {
                Assert.assertEquals(0, callbackCounter);
            }

            // create and then drop should fire
            execute("CREATE TABLE IF NOT EXISTS tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("DROP TABLE IF EXISTS tab");

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(1, callbackCounters[3]);
            Assert.assertEquals(1, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);
        });
    }

    @Test
    public void testDropIfExists() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            execute("DROP TABLE IF EXISTS tab");
            drainWalQueue();
            execute("DROP MATERIALIZED VIEW IF EXISTS mv");
            drainWalQueue();
            execute("DROP VIEW IF EXISTS v");
            drainWalQueue();

            for (int callbackCounter : callbackCounters) {
                Assert.assertEquals(0, callbackCounter);
            }

            execute("CREATE TABLE IF NOT EXISTS tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS (SELECT ts, avg(x) AS avg FROM tab SAMPLE BY 1m) PARTITION BY DAY");
            drainWalQueue();
            execute("CREATE VIEW IF NOT EXISTS v AS (SELECT ts, avg(x) FROM tab SAMPLE BY 1m)");
            drainWalQueue();

            execute("DROP VIEW IF EXISTS v");
            drainWalQueue();
            execute("DROP MATERIALIZED VIEW IF EXISTS mv");
            drainWalQueue();
            execute("DROP TABLE IF EXISTS tab");
            drainWalQueue();

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(3, callbackCounters[3]);
            Assert.assertEquals(3, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);
        });
    }

    @Test
    public void testCreateIfNotExistsNonWal() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            execute("CREATE TABLE IF NOT EXISTS tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(0, callbackCounters[3]);
            Assert.assertEquals(1, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);

            // clear counters
            callbackCounters[4] = 0;

            // second time should not fire
            execute("CREATE TABLE IF NOT EXISTS tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            for (int callbackCounter : callbackCounters) {
                Assert.assertEquals(0, callbackCounter);
            }

            // cleanup
            engine.setDdlListener(DefaultDdlListener.INSTANCE);
            execute("DROP TABLE tab");
        });
    }

    @Test
    public void testCreateIfNotExists() throws Exception {
        assertMemoryLeak(() -> {
            final int[] callbackCounters = new int[6];

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    callbackCounters[0]++;
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    callbackCounters[1]++;
                }

                @Override
                public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                    callbackCounters[2]++;
                }

                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    callbackCounters[3]++;
                }

                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    callbackCounters[4]++;
                }

                @Override
                public void onTableRenamed(TableToken oldTableToken, TableToken newTableToken) {
                    callbackCounters[5]++;
                }
            });

            execute("CREATE TABLE IF NOT EXISTS tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS (SELECT ts, avg(x) AS avg FROM tab SAMPLE BY 1m) PARTITION BY DAY");
            drainWalQueue();
            execute("CREATE VIEW IF NOT EXISTS v AS (SELECT ts, avg(x) FROM tab SAMPLE BY 1m)");
            drainWalQueue();

            Assert.assertEquals(0, callbackCounters[0]);
            Assert.assertEquals(0, callbackCounters[1]);
            Assert.assertEquals(0, callbackCounters[2]);
            Assert.assertEquals(0, callbackCounters[3]);
            Assert.assertEquals(3, callbackCounters[4]);
            Assert.assertEquals(0, callbackCounters[5]);

            // clear counters
            callbackCounters[4] = 0;

            // second time should not fire
            execute("CREATE TABLE IF NOT EXISTS tab(ts TIMESTAMP, x LONG, y BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS (SELECT ts, avg(x) AS avg FROM tab SAMPLE BY 1m) PARTITION BY DAY");
            drainWalQueue();
            execute("CREATE VIEW IF NOT EXISTS v AS (SELECT ts, avg(x) FROM tab SAMPLE BY 1m)");
            drainWalQueue();

            for (int callbackCounter : callbackCounters) {
                Assert.assertEquals(0, callbackCounter);
            }

            // cleanup
            engine.setDdlListener(DefaultDdlListener.INSTANCE);
            execute("DROP VIEW v");
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE tab");
            drainWalQueue();
        });
    }

    @Test
    public void testDropAllContinuesWhenListenerThrows() throws Exception {
        assertMemoryLeak(() -> {
            final Set<String> droppedNames = new HashSet<>();

            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                    droppedNames.add(tableToken.getTableName());
                    throw new RuntimeException("listener error on " + tableToken);
                }
            });

            execute("CREATE TABLE tab1 (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE tab2 (ts TIMESTAMP, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE tab3 (ts TIMESTAMP, z INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            try {
                execute("DROP ALL");
                Assert.fail("expected CairoException for listener failures");
            } catch (Exception e) {
                // DROP ALL collects listener failures and reports them
                assertContains(e.getMessage(), "Failures while dropping tables, views and materialized views [");
                assertContains(e.getMessage(), "'tab1': listener error");
                assertContains(e.getMessage(), "'tab2': listener error");
                assertContains(e.getMessage(), "'tab3': listener error");
            }

            // All 3 tables must have been dropped despite the listener throwing on each one
            Assert.assertEquals(Set.of("tab1", "tab2", "tab3"), droppedNames);
            Assert.assertNull(engine.getTableTokenIfExists("tab1"));
            Assert.assertNull(engine.getTableTokenIfExists("tab2"));
            Assert.assertNull(engine.getTableTokenIfExists("tab3"));
        });
    }

    private static void assertListenerException(String expectedMessage, ThrowingRunnable action) {
        try {
            action.run();
            Assert.fail("expected listener exception: " + expectedMessage);
        } catch (Throwable t) {
            for (Throwable cause = t; cause != null; cause = cause.getCause()) {
                if (expectedMessage.equals(cause.getMessage())) {
                    return;
                }
            }
            Assert.fail("expected cause with message '" + expectedMessage + "' but got: " + t);
        }
    }

    private static void assertWriterFailureWithListenerFailure(String sql, String listenerMessage) throws Exception {
        try {
            execute(sql);
            Assert.fail("expected the writer to fail: " + sql);
        } catch (CairoException e) {
            assertContains(e.getFlyweightMessage(), "could not open read-write");
            final Throwable[] suppressed = e.getSuppressed();
            Assert.assertEquals(1, suppressed.length);
            Assert.assertEquals(listenerMessage, suppressed[0].getMessage());
        }
    }

    // Records the column changes the listener hears of, and throws after each when isThrowing is set.
    private static DdlListener newColumnChangeRecorder(StringSink calls, boolean isThrowing) {
        return new DefaultDdlListener() {
            @Override
            public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                calls.put("dropped ").put(columnName).put('\n');
                if (isThrowing) {
                    throw new RuntimeException("onColumnDropped");
                }
            }

            @Override
            public void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName) {
                calls.put("renamed ").put(oldColumnName).put(" to ").put(newColumnName).put('\n');
                if (isThrowing) {
                    throw new RuntimeException("onColumnRenamed");
                }
            }
        };
    }

    // Records the creations and the drops the listener hears of, and throws after recording the call that failingCall
    // names, if any: started, dropped, rolled back or finished. A rollback of a creation is recorded with the context of
    // the creation it rolls back.
    private static DdlListener newCreateAndDropRecorder(StringSink calls, @Nullable String failingCall) {
        return newCreateAndDropRecorder(calls, failingCall, true);
    }

    // isRollbackHeard false leaves onTableOrViewOrMatViewCreateRolledBack() to its default.
    private static DdlListener newCreateAndDropRecorder(StringSink calls, @Nullable String failingCall, boolean isRollbackHeard) {
        return new DefaultDdlListener() {
            private SecurityContext creationContext;

            @Override
            public void onTableOrViewOrMatViewCreateRolledBack(SecurityContext securityContext, TableToken tableToken) {
                if (!isRollbackHeard) {
                    super.onTableOrViewOrMatViewCreateRolledBack(securityContext, tableToken);
                    return;
                }
                record(
                        securityContext == creationContext ? "rolled back" : "rolled back in another context",
                        tableToken.getTableName()
                );
            }

            @Override
            public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                creationContext = securityContext;
                record("created", tableToken.getTableName());
            }

            @Override
            public void onTableOrViewOrMatViewDropFinished(CharSequence name) {
                record("finished", name);
            }

            @Override
            public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                record("started", name);
            }

            @Override
            public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                record("dropped", tableToken.getTableName());
            }

            private void record(String call, CharSequence name) {
                calls.put(call).put(' ').put(name).put('\n');
                if (call.equals(failingCall)) {
                    throw new RuntimeException(call);
                }
            }
        };
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
