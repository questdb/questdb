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

package io.questdb.test.griffin.engine.functions.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlExecutionContextImpl;

public class WaitWalTableFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testNonWalUpdateRejectsLiveWalProgress() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE update_tab (v LONG)");
            final String sql = "UPDATE update_tab SET v = v + 1 WHERE wait_wal_table('update_tab')";
            assertException(
                    sql,
                    sql.indexOf("wait_wal_table"),
                    "UPDATE cannot require live WAL progress"
            );
        });
    }

    @Test
    public void testNonWalUpdateWithSeqTxnRejectsLiveWalProgress() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE update_tab (v LONG)");
            final String sql = "UPDATE update_tab SET v = v + 1 WHERE wait_wal_table('update_tab', 1L)";
            assertException(
                    sql,
                    sql.indexOf("wait_wal_table"),
                    "UPDATE cannot require live WAL progress"
            );
        });
    }

    @Test
    public void testWaitFunctionDoesNotDisableParallelFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal (v LONG)");
            try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE wait_wal_table('notwal')")) {
                Assert.assertTrue(containsFactory(factory, RuntimeConstGateRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                Assert.assertTrue(factory.supportsPageFrameCursor());
            }
            try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE wait_wal_table('notwal') AND v > 0")) {
                Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
            }
        });
    }

    @Test
    public void testWaitFunctionDoesNotDisableParallelGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal (v LONG)");
            try (RecordCursorFactory factory = select("SELECT first(wait_wal_table('notwal')) FROM notwal")) {
                Assert.assertTrue(
                        containsFactory(factory, AsyncGroupByNotKeyedRecordCursorFactory.class)
                                || containsFactory(factory, AsyncGroupByRecordCursorFactory.class)
                );
            }
        });
    }

    @Test
    public void testWaitFunctionInScalarSubQueryDoesNotDisableParallelFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal (v INT)");
            try (
                    RecordCursorFactory factory = select("""
                            SELECT *
                            FROM notwal
                            WHERE v = (
                                SELECT CASE
                                    WHEN wait_wal_table('notwal') THEN 1
                                    ELSE 0
                                END
                            )
                            """)
            ) {
                Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
            }
        });
    }

    @Test
    public void testNonExistentTable() throws Exception {
        // verifyTableName throws during init() for a table that was never created.
        assertMemoryLeak(() -> {
            try (RecordCursorFactory factory = select("select wait_wal_table('does_not_exist')")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected CairoException");
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("does not exist"));
                }
            }
        });
    }

    @Test
    public void testNonWalTableReturnsTrueImmediately() throws Exception {
        // On a non-WAL table init() leaves seqTxnTracker null, so getBool returns true
        // without ever parking.
        assertMemoryLeak(() -> {
            execute("create table notwal (v long)");
            try (RecordCursorFactory factory = select("select wait_wal_table('notwal')")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.getRecord().getBool(0));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testNullCharTableName() throws Exception {
        assertMemoryLeak(() -> assertException("select wait_wal_table(null::char)", 26, "table name cannot be NULL"));
    }

    @Test
    public void testNullTableNameOneArg() throws Exception {
        assertMemoryLeak(() -> {
            try {
                select("select wait_wal_table(null::string)").close();
                Assert.fail("expected SqlException");
            } catch (SqlException e) {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("table name cannot be NULL"));
            }
        });
    }

    @Test
    public void testNullTableNameTwoArg() throws Exception {
        assertMemoryLeak(() -> {
            try {
                select("select wait_wal_table(null::string, 1)").close();
                Assert.fail("expected SqlException");
            } catch (SqlException e) {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("table name cannot be NULL"));
            }
        });
    }

    @Test
    public void testSeqTxnAsColumnReferenceIsRejected() throws Exception {
        // A plain column reference is neither a constant nor a runtime constant. Overload resolution
        // admits it (the seq_txn slot is declared non-constant), so the factory's own guard rejects it
        // at compile time.
        assertMemoryLeak(() -> {
            execute("create table x (v long)");
            assertQuery("select wait_wal_table('x', v) from x")
                    .noLeakCheck()
                    .failsWith("seq_txn argument must be a constant or runtime constant");
        });
    }

    @Test
    public void testSeqTxnAsRuntimeConstantBindVariable() throws Exception {
        // $1 is a runtime constant (LONG bind variable), not a compile-time constant. Before the
        // seq_txn slot was declared non-constant, overload resolution rejected it as an unknown
        // signature; it must now reach newInstance() and pass the constant-or-runtime-constant guard.
        // A non-WAL table leaves seqTxnTracker null, so the function returns immediately and the wait
        // can never park -- the test verifies acceptance of the bind variable, not the wait mechanics.
        assertMemoryLeak(() -> {
            execute("create table notwal (v long)");
            bindVariableService.setLong(0, 42);
            assertQuery("select wait_wal_table('notwal', $1) waited")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            waited
                            true
                            """);
        });
    }

    @Test
    public void testSeqTxnFromSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal AS (SELECT x v FROM long_sequence(1_000))");
            execute("CREATE TABLE t2 (k INT, y INT)");
            execute("INSERT INTO t2 VALUES (1, 300), (2, 100)");
            assertQuery("SELECT count() FROM notwal WHERE wait_wal_table('notwal', CASE WHEN (SELECT max(y) > 200 FROM t2 WHERE k = 1) THEN 1 ELSE 2 END) AND v > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Async Filter", "[state-shared]")
                    .returns("""
                            count
                            1000
                            """);
            assertQuery("SELECT wait_wal_table('notwal', CASE WHEN (SELECT max(y) > 200 FROM t2 WHERE k = 1) THEN 1 ELSE 2 END) w, count() FROM notwal GROUP BY w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Group By", "[state-shared]")
                    .returns("""
                            w\tcount
                            true\t1000
                            """);
        });
    }

    @Test
    public void testWalUpdateRejectsLiveWalProgress() throws Exception {
        // Leak-checked like its two non-WAL siblings: this is the variant that reaches furthest
        // into generateUpdate, so it is the one that exercises the recordCursorFactory.close()
        // on the rejection path.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE update_tab (ts TIMESTAMP, v LONG)
                    TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            final String sql = "UPDATE update_tab SET v = v + 1 WHERE wait_wal_table('update_tab')";
            assertException(
                    sql,
                    sql.indexOf("wait_wal_table"),
                    "UPDATE cannot require live WAL progress"
            );
        });
    }

    private static boolean containsFactory(RecordCursorFactory factory, Class<?> factoryClass) {
        while (factory != null) {
            if (factoryClass.isInstance(factory)) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }

    @Test
    public void testWaitFunctionDoesNotDisableParallelFilter__pr7674() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal (v LONG)");
            try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE wait_wal_table('notwal')")) {
                Assert.assertTrue(containsFactory(factory, RuntimeConstGateRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                Assert.assertTrue(factory.supportsPageFrameCursor());
            }
            try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE wait_wal_table('notwal') AND v > 0")) {
                Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
            }
            // Two-arg overload keeps the same RuntimeConstGateRecordCursorFactory and parallel filter plans.
            try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE wait_wal_table('notwal', 1L)")) {
                Assert.assertTrue(containsFactory(factory, RuntimeConstGateRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                Assert.assertTrue(factory.supportsPageFrameCursor());
            }
            try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE wait_wal_table('notwal', 1L) AND v > 0")) {
                Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
            }
        });
    }

    @Test
    public void testTwoArgWaitInCompoundBoundaryDoesNotBlockWhenUnreached() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wal_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wal_tab VALUES (1, '2026-01-01T00:00:00.000000Z')");
            // Leave WAL unapplied so writerTxn (0) < seqTxn (1).

            execute("CREATE TABLE empty_wal_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE s (x INT)");
            execute("INSERT INTO s VALUES (0)");
            execute("CREATE TABLE s_match (x INT)");
            execute("INSERT INTO s_match VALUES (1)");
            execute("CREATE TABLE empty_s (x INT)");
            execute("CREATE TABLE sb (b BOOLEAN)");
            execute("INSERT INTO sb VALUES (false)");
            execute("CREATE TABLE empty_sb (b BOOLEAN)");

            final SqlExecutionCircuitBreaker prevBreaker = sqlExecutionContext.getCircuitBreaker();
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(
                    engine,
                    new DefaultSqlExecutionCircuitBreakerConfiguration()
            ) {
                @Override
                protected boolean testConnection(long fd) {
                    return false;
                }
            }) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try {
                    breaker.setTimeout(1_000);

                    // Unreached CASE branches: literal, NULL, real unapplied 1L, and bind variable.
                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 999_999L) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', NULL::LONG) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 1L) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    bindVariableService.clear();
                    bindVariableService.setLong(0, 999_999L);
                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', $1) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    // Empty table and LIMIT 0 (even on a matching row).
                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 999_999L) ELSE false END w FROM empty_s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 999_999L) ELSE false END w FROM s_match LIMIT 0")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    // SWITCH, short-circuit AND/OR (SELECT and WHERE), equality, and COALESCE.
                    breaker.resetTimer();
                    assertQuery("SELECT SWITCH(x, 1, wait_wal_table('wal_tab', 999_999L), false) w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 1) AND wait_wal_table('wal_tab', 999_999L) w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT x FROM s WHERE x = 1 AND wait_wal_table('wal_tab', 999_999L)")
                            .noLeakCheck()
                            .returns("x\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 0) OR wait_wal_table('wal_tab', 999_999L) w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\ntrue\n");

                    breaker.resetTimer();
                    assertQuery("SELECT x FROM s WHERE x = 0 OR wait_wal_table('wal_tab', 999_999L)")
                            .noLeakCheck()
                            .returns("x\n0\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 1) = wait_wal_table('wal_tab', 999_999L) w FROM empty_s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 1) = wait_wal_table('wal_tab', 999_999L) w FROM s LIMIT 0")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT coalesce(wait_wal_table('wal_tab', 999_999L), b) w FROM empty_sb")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT coalesce(b, wait_wal_table('wal_tab', 999_999L)) w FROM sb")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    // Practical triggers: guarded wal_tables() check and empty WAL table filter.
                    bindVariableService.clear();
                    bindVariableService.setLong(0, 999_999L);
                    breaker.resetTimer();
                    assertQuery(
                            "SELECT CASE WHEN sequencerTxn >= $1 THEN wait_wal_table('wal_tab', $1) ELSE false END w " +
                                    "FROM wal_tables() WHERE name = 'wal_tab'"
                    ).noLeakCheck().noRandomAccess().returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT v FROM empty_wal_tab WHERE wait_wal_table('empty_wal_tab', $1) AND v > 0")
                            .noLeakCheck()
                            .returns("v\n");

                    // Positive control: when a row actually reaches the wait branch with writerTxn < seqTxn,
                    // the wait engages and trips the timeout breaker.
                    breaker.setTimeout(150);
                    breaker.resetTimer();
                    try (RecordCursorFactory factory = select(
                            "SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 1L) ELSE false END w FROM s_match"
                    )) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            cursor.getRecord().getBool(0);
                            Assert.fail("expected timeout when wait branch is reached");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected timeout interruption: " + e.getMessage(), e.isInterruption());
                        }
                    }

                    // Once WAL applies txn 1, reusing one compiled factory across new rows and
                    // re-bound $1 values evaluates the wait only when a row reaches the branch.
                    drainWalQueue();
                    breaker.setTimeout(1_000);
                    try (RecordCursorFactory factory = select(
                            "SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', $1) ELSE false END w FROM s"
                    )) {
                        bindVariableService.clear();
                        bindVariableService.setLong(0, 999_999L);
                        breaker.resetTimer();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse(cursor.getRecord().getBool(0));
                            Assert.assertFalse(cursor.hasNext());
                        }

                        execute("INSERT INTO s VALUES (1)");
                        bindVariableService.setLong(0, 1L);
                        breaker.resetTimer();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse(cursor.getRecord().getBool(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue(cursor.getRecord().getBool(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                }
            }
        });
    }
}
