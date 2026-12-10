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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
import io.questdb.std.ObjHashSet;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static io.questdb.cairo.TableUtils.TABLE_DOES_NOT_EXIST;
import static io.questdb.cairo.TableUtils.TABLE_EXISTS;
import static io.questdb.test.tools.TestUtils.getSystemTablesCount;

/**
 * DROP can be followed by:
 * - TABLE name [;]
 * - TABLES name(,name)* [;]
 * - ALL [;] or legacy ALL TABLES [;]
 * - MATERIALIZED VIEW name [;] (these are in MatViewTest)
 */
public class DropStatementTest extends AbstractCairoTest {
    private static final String DROP_ALL_FAILURE_LINE = "Error while dropping table, view or materialized view [";
    private static final String DROP_ALL_FAILURES = "Failures while dropping tables, views and materialized views [";
    private final ObjHashSet<TableToken> tableBucket = new ObjHashSet<>();

    @Test
    public void testDropAllDropsTheRestWhenItCannotLockATableWithANonAsciiName() throws Exception {
        // The low byte of U+00F8 is no UTF-8 on its own. The failure line wrote the name a byte per
        // char, so under JUnit the log rejected the line with a LogError, which escaped the catch in
        // DROP ALL and left the remaining tables neither dropped nor reported.
        final String busyTable = "t\u00f8";
        final String cyrillicTable = "\u0436\u0438\u0432";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"" + busyTable + "\" (s STRING)");
            execute("CREATE TABLE \"" + cyrillicTable + "\" (s STRING)");
            execute("CREATE TABLE ascii_t (s STRING)");
            final LogCapture capture = startDropAllLogCapture();
            try (TableWriter ignored = getWriter(busyTable)) {
                try {
                    execute("DROP ALL");
                    Assert.fail("DROP ALL must report the table it cannot lock");
                } catch (CairoException e) {
                    TestUtils.assertEquals(
                            DROP_ALL_FAILURES + "'t\u00f8': [-1] could not lock 't\u00f8~' [reason='test']]",
                            e.getFlyweightMessage()
                    );
                }
                capture.waitFor(DROP_ALL_FAILURE_LINE + "t\u00f8, error=io.questdb.cairo.CairoException: [-1] could not lock 't\u00f8~' [reason='test']");
            } finally {
                stopDropAllLogCapture(capture);
            }
            tableBucket.clear();
            engine.getTableTokens(tableBucket, true);
            Assert.assertEquals(1 + getSystemTablesCount(engine), tableBucket.size());
            assertTableBucketContains(busyTable);
            execute("INSERT INTO \"" + busyTable + "\" VALUES ('a')");
            assertQuery("SELECT * FROM \"" + busyTable + "\"")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s
                            a
                            """);
        });
    }

    @Test
    public void testDropAllLogsTheNonAsciiNamesOfObjectsItMayNotDrop() throws Exception {
        // Each object kind takes a name of its own value class: a 2-byte char whose low byte is no
        // UTF-8 on its own; 2-byte chars whose low bytes are printable ASCII, which a byte-per-char
        // write garbles silently; 3-byte chars; a surrogate pair, 4 bytes; ASCII.
        final String walTable = "t\u00f8";
        final String nonWalTable = "\u0436\u0438\u0432";
        final String view = "\u89c6\u56fe";
        final String matView = "mv\uD83D\uDE00";
        final String liveView = "lv\u00f8";
        final String asciiTable = "ascii_t";
        final String[] names = {walTable, nonWalTable, view, matView, liveView, asciiTable};
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"" + walTable + "\" (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE \"" + nonWalTable + "\" (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE " + asciiTable + " (s STRING)");
            execute("CREATE VIEW \"" + view + "\" AS (SELECT ts, x FROM \"" + walTable + "\")");
            execute("CREATE MATERIALIZED VIEW \"" + matView + "\" AS (SELECT ts, max(x) mx FROM \"" + walTable
                    + "\" SAMPLE BY 1d) PARTITION BY DAY");
            execute("CREATE LIVE VIEW \"" + liveView + "\" FLUSH EVERY 1s START FROM NOW AS SELECT ts, x, "
                    + "count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM \"" + walTable + "\"");
            drainWalAndMatViewQueues();
            final LogCapture capture = startDropAllLogCapture();
            try (
                    SqlExecutionContext readOnlyContext = new SqlExecutionContextImpl(engine, 1)
                            .with(ReadOnlySecurityContext.INSTANCE, bindVariableService, null, -1, null)
            ) {
                try {
                    execute("DROP ALL", readOnlyContext);
                    Assert.fail("DROP ALL must report the objects a read-only user may not drop");
                } catch (CairoException e) {
                    assertDropAllFailures(e.getFlyweightMessage(), names, "[-1] Write permission denied");
                }
                for (String name : names) {
                    capture.waitFor(DROP_ALL_FAILURE_LINE + name + ", error=io.questdb.cairo.CairoException: [-1] Write permission denied");
                }
            } finally {
                stopDropAllLogCapture(capture);
            }
            for (String name : names) {
                Assert.assertNotNull(name, engine.getTableTokenIfExists(name));
            }
            execute("DROP ALL");
            drainWalAndMatViewQueues();
            for (String name : names) {
                Assert.assertNull(name, engine.getTableTokenIfExists(name));
            }
        });
    }

    @Test
    public void testDropDatabase0() throws Exception {
        String tab0 = "public table";
        String tab1 = "shy table";
        String tab2 = "japanese table 向上";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"" + tab0 + "\" (s string)");
            execute("CREATE TABLE \"" + tab1 + "\" (s string)");
            execute("CREATE TABLE \"" + tab2 + "\" (s string)");

            execute("DROP ALL TABLES");
            tableBucket.clear();
            engine.getTableTokens(tableBucket, true);
            Assert.assertEquals(getSystemTablesCount(engine), tableBucket.size());
        });
    }

    @Test
    public void testDropDatabase1() throws Exception {
        String tab0 = "public table";
        String tab1 = "shy table";
        String tab2 = "japanese table 向上";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"" + tab0 + "\" (s string)");
            execute("CREATE TABLE \"" + tab1 + "\" (s string)");
            execute("CREATE TABLE \"" + tab2 + "\" (s string)");

            execute("DROP ALL");
            tableBucket.clear();
            engine.getTableTokens(tableBucket, true);
            Assert.assertEquals(getSystemTablesCount(engine), tableBucket.size());
        });
    }

    @Test
    public void testDropTableBusyReader() throws Exception {
        String tab0 = "large table";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"" + tab0 + "\" (a int)");

            try (RecordCursorFactory factory = select("\"" + tab0 + '"')) {
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    execute("DROP TABLE \"" + tab0 + '"');
                }
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not lock");
            }
        });
    }

    @Test
    public void testDropTableBusyWriter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"large table\" (a int)");

            try (TableWriter ignored = getWriter("large table")) {
                assertExceptionNoLeakCheck("DROP TABLE \"large table\"");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not lock");
            }
        });
    }

    @Test
    public void testDropTableExisting() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instrument (a int)");
            Assert.assertEquals(TABLE_EXISTS, engine.getTableStatus("instrument"));
            execute("DROP TABLE instrument");
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("instrument"));
        });
    }

    @Test
    public void testDropTableIfExists() throws Exception {
        assertMemoryLeak(() -> {
            // non existing table, must not fail
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("una tabla de queso"));
            execute("DROP TABLE IF EXISTS \"una tabla de queso\";");
            execute("create table \"una tabla de queso\"(a int)");
            Assert.assertEquals(TABLE_EXISTS, engine.getTableStatus("una tabla de queso"));
            execute("DROP TABLE IF EXISTS \"una tabla de queso\";");
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("una tabla de queso"));
        });
    }

    @Test
    public void testDropTableMissingFrom() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("drop i_am_missing");
            } catch (SqlException e) {
                Assert.assertEquals(5, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "'table' or 'view' or 'materialized view' or 'all' expected");
            }
        });
    }

    @Test
    public void testDropTableQuoted() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"large table\" (a int)");
            Assert.assertEquals(TABLE_EXISTS, engine.getTableStatus("large table"));
            execute("DROP TABLE \"large table\"");
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("large table"));
        });
    }

    @Test
    public void testDropTableUtf8() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE научный (a int)");
            Assert.assertEquals(TABLE_EXISTS, engine.getTableStatus("научный"));

            execute("DROP TABLE научный");
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("научный"));
        });
    }

    @Test
    public void testDropTableUtf8Quoted() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"научный руководитель\"(a int)");
            Assert.assertEquals(TABLE_EXISTS, engine.getTableStatus("научный руководитель"));

            execute("DROP TABLE \"научный руководитель\"");
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("научный руководитель"));
        });
    }

    @Test
    public void testDropTableWithDotFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"x.csv\" (a int)");
            Assert.assertEquals(TABLE_EXISTS, engine.getTableStatus("x.csv"));

            try {
                assertExceptionNoLeakCheck("DROP TABLE x.csv");
            } catch (SqlException e) {
                Assert.assertEquals(12, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "unexpected token [.]");
            }

            execute("DROP TABLE \"x.csv\"");
            Assert.assertEquals(TABLE_DOES_NOT_EXIST, engine.getTableStatus("x.csv"));
        });
    }

    @Test
    public void testDropTablesBusyReader() throws Exception {
        String tab0 = "public table";
        String tab1 = "shy table";
        String tab2 = "japanese table 向上";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"" + tab0 + "\" (s string)");
            execute("CREATE TABLE \"" + tab1 + "\" (s string)");
            execute("CREATE TABLE \"" + tab2 + "\" (s string)");

            try (RecordCursorFactory factory = select("\"" + tab0 + '"')) {
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    assertExceptionNoLeakCheck("DROP ALL TABLES");
                }
            } catch (CairoException expected) {
                TestUtils.assertContains(
                        expected.getFlyweightMessage(),
                        "Failures while dropping tables, views and materialized views ['public table': [-1] could not lock 'public table~' [reason='busyReader']]"
                );
            }
            tableBucket.clear();
            engine.getTableTokens(tableBucket, true);
            Assert.assertEquals(1 + getSystemTablesCount(engine), tableBucket.size());
            assertTableBucketContains(tab0);
        });
    }

    @Test
    public void testDropTablesBusyWriter() throws Exception {
        String tab0 = "public table";
        String tab1 = "shy table";
        String tab2 = "japanese table 向上";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"" + tab0 + "\" (s string)", sqlExecutionContext);
            execute("CREATE TABLE \"" + tab1 + "\" (s string)", sqlExecutionContext);
            execute("CREATE TABLE \"" + tab2 + "\" (s string)", sqlExecutionContext);

            try (TableWriter ignored = getWriter(tab0)) {
                execute("DROP ALL TABLES;", sqlExecutionContext);
            } catch (CairoException expected) {
                TestUtils.assertContains(
                        expected.getFlyweightMessage(),
                        "Failures while dropping tables, views and materialized views ['public table': [-1] could not lock 'public table~' [reason='test']]"
                );
            }
            tableBucket.clear();
            engine.getTableTokens(tableBucket, true);
            Assert.assertEquals(1 + getSystemTablesCount(engine), tableBucket.size());
            assertTableBucketContains(tab0);
        });
    }

    // DROP ALL lists its failures in the order it meets the objects, which the table name registry's
    // hash order decides, so the comparison ignores the order.
    private static void assertDropAllFailures(CharSequence message, String[] names, String error) {
        final String text = message.toString();
        Assert.assertTrue(text, text.startsWith(DROP_ALL_FAILURES) && text.endsWith("]"));
        final List<String> actual = Arrays.asList(text.substring(DROP_ALL_FAILURES.length(), text.length() - 1).split(", "));
        final List<String> expected = new ArrayList<>();
        for (String name : names) {
            expected.add("'" + name + "': " + error);
        }
        Collections.sort(actual);
        Collections.sort(expected);
        Assert.assertEquals(text, expected, actual);
    }

    // SqlCompilerImpl logs a DROP ALL failure at ERROR, a level the async log drops when its ring is
    // full. Guaranteed logging makes the line wait for a ring slot, so the capture cannot miss it.
    private static LogCapture startDropAllLogCapture() {
        LogFactory.enableGuaranteedLogging(SqlCompilerImpl.class);
        final LogCapture capture = new LogCapture();
        capture.start();
        return capture;
    }

    private static void stopDropAllLogCapture(LogCapture capture) {
        try {
            capture.stop();
        } finally {
            LogFactory.disableGuaranteedLogging(SqlCompilerImpl.class);
        }
    }

    private void assertTableBucketContains(String tableName) {
        for (int i = 0, n = tableBucket.size(); i < n; i++) {
            if (tableName.equals(tableBucket.get(i).getTableName())) {
                return;
            }
        }

        Assert.fail("Table name: " + tableName + " not found in table bucket");
    }
}
