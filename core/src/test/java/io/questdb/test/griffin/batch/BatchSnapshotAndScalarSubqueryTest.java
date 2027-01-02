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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

public class BatchSnapshotAndScalarSubqueryTest extends AbstractCairoTest {

    @Test
    public void testIndexKeysInputToTopPreservesSnapshotAcrossConcurrentWrites() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE t (
                                sym SYMBOL INDEX TYPE POSTING,
                                v INT,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO t VALUES
                            ('a', 1, '2024-01-01T00:00:00.000000Z'),
                            ('b', 2, '2024-01-01T00:01:00.000000Z'),
                            ('a', 3, '2024-01-01T00:02:00.000000Z')
                            """
            );
            drainWalQueue();

            final String sql = "SELECT DISTINCT sym FROM t ORDER BY sym";
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Distinct Index Scan");
            }

            final String expectedBefore = "sym\na\nb\n";
            final String expectedAfter = "sym\na\nb\nc\nd\n";
            final StringSink actual = new StringSink();
            try (
                    RecordCursorFactory factory = select(sql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                TestUtils.assertEquals(expectedBefore, actual);

                execute(
                        """
                                INSERT INTO t VALUES
                                ('c', 4, '2024-01-01T00:03:00.000000Z'),
                                ('d', 5, '2024-01-01T00:04:00.000000Z')
                                """
                );
                drainWalQueue();

                cursor.toTop();
                actual.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                TestUtils.assertEquals(expectedBefore, actual);
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());

            assertQuery(sql).noLeakCheck().sizeMayVary().returns(expectedAfter);
        });
    }

    @Test
    public void testNativeBooleanScalarSubqueryNotLiftedInSelectAndGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE t (
                                ts TIMESTAMP,
                                k INT,
                                a BOOLEAN,
                                s STRING,
                                sym SYMBOL,
                                x DOUBLE,
                                y DOUBLE,
                                j VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute(
                    """
                            INSERT INTO t VALUES
                            ('2024-01-01T00:00:00', 1, true,  'a', 'a', 1.0, 1.0, '{"a":1,"b":2}'),
                            ('2024-01-01T00:00:01', 2, false, 'b', 'b', 2.5, 2.5, '{"a":3,"b":4}'),
                            ('2024-01-01T00:00:03', 3, true,  'c', 'c', 5.0, 5.0, '{"a":5,"b":2}')
                            """
            );
            execute("CREATE TABLE u (id INT, v INT)");
            execute("INSERT INTO u VALUES (1, 5), (2, 15), (3, 25)");
            execute("CREATE TABLE t_empty (k INT, b BOOLEAN)");

            final String sub = "(SELECT max(k) > 2 FROM t)";

            // 1. Uncorrelated BOOLEAN scalar subquery under NOT / AND / OR in plain SELECT and
            // implicit/explicit GROUP BY feeding runtime-constant args to regex, geo, and JSON functions.
            final String regexGroupBy = "SELECT s ~ CASE WHEN NOT " + sub + " THEN 'a' ELSE 'b' END m, count() FROM t ORDER BY m";
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + regexGroupBy, plan);
                TestUtils.assertContains(plan, "Group By");
                TestUtils.assertContains(plan, "Subquery #1");
                Assert.assertFalse("uncorrelated NOT(boolean subquery) must not lift to Cross Join:\n" + plan,
                        plan.toString().contains("Cross Join"));
            }

            assertQuery(regexGroupBy).noLeakCheck().sizeMayVary().returns("m\tcount\nfalse\t2\ntrue\t1\n");
            assertQuery("SELECT k, s ~ CASE WHEN NOT " + sub + " THEN 'a' ELSE 'b' END m FROM t ORDER BY k")
                    .noLeakCheck().sizeMayVary().returns("k\tm\n1\tfalse\n2\ttrue\n3\tfalse\n");
            assertQuery("SELECT k, s ~ CASE WHEN true AND " + sub + " THEN 'b' ELSE 'a' END m FROM t ORDER BY k")
                    .noLeakCheck().sizeMayVary().returns("k\tm\n1\tfalse\n2\ttrue\n3\tfalse\n");
            assertQuery("SELECT k, s ~ CASE WHEN false OR " + sub + " THEN 'b' ELSE 'a' END m FROM t ORDER BY k")
                    .noLeakCheck().sizeMayVary().returns("k\tm\n1\tfalse\n2\ttrue\n3\tfalse\n");
            assertQuery("SELECT regexp_replace(s, CASE WHEN false OR " + sub + " THEN 'b' ELSE 'a' END, 'z') m, count() FROM t ORDER BY m")
                    .noLeakCheck().sizeMayVary().returns("m\tcount\na\t1\nc\t1\nz\t1\n");
            assertQuery("SELECT within_box(x, y, CASE WHEN true AND " + sub + " THEN 2.0 ELSE 0.0 END, 0.0, 10.0, 10.0) m, count() FROM t ORDER BY m")
                    .noLeakCheck().sizeMayVary().returns("m\tcount\nfalse\t1\ntrue\t2\n");
            assertQuery("SELECT sym, sum(CASE WHEN geo_distance_meters(x, y, CASE WHEN NOT " + sub + " THEN 0.0 ELSE 1.0 END, 1.0) < 200_000 THEN 1 ELSE 0 END) n FROM t GROUP BY sym ORDER BY sym")
                    .noLeakCheck().sizeMayVary().returns("sym\tn\na\t1\nb\t0\nc\t0\n");
            assertQuery("SELECT sym, sum(json_extract(j, CASE WHEN true AND " + sub + " THEN '.b' ELSE '.a' END)::int) n FROM t GROUP BY sym ORDER BY sym")
                    .noLeakCheck().sizeMayVary().returns("sym\tn\na\t2\nb\t4\nc\t2\n");

            // 2. Nested boolean operators (including mixing a table column with the subquery).
            assertQuery("SELECT k, NOT (a AND " + sub + ") m FROM t ORDER BY k")
                    .noLeakCheck().sizeMayVary().returns("k\tm\n1\tfalse\n2\ttrue\n3\tfalse\n");
            assertQuery("SELECT NOT (a AND " + sub + ") m, count() FROM t ORDER BY m")
                    .noLeakCheck().sizeMayVary().returns("m\tcount\nfalse\t2\ntrue\t1\n");
            assertQuery("SELECT s ~ CASE WHEN NOT (true AND " + sub + ") THEN 'a' ELSE 'b' END m, count() FROM t ORDER BY m")
                    .noLeakCheck().sizeMayVary().returns("m\tcount\nfalse\t2\ntrue\t1\n");
            assertQuery("SELECT s ~ CASE WHEN " + sub + " OR (SELECT min(k) < 0 FROM t) THEN 'b' ELSE 'a' END m, count() FROM t ORDER BY m")
                    .noLeakCheck().sizeMayVary().returns("m\tcount\nfalse\t2\ntrue\t1\n");

            // 3. Empty (0-row) scalar subquery yields false -> NOT false = true.
            assertQuery("SELECT s ~ CASE WHEN NOT (SELECT max(k) > 2 FROM t_empty) THEN 'a' ELSE 'b' END m, count() FROM t ORDER BY m")
                    .noLeakCheck().sizeMayVary().returns("m\tcount\nfalse\t2\ntrue\t1\n");
            assertQuery("SELECT NOT (SELECT b FROM t_empty LIMIT 1) m, count() FROM t")
                    .noLeakCheck().sizeMayVary().noRandomAccess().returns("m\tcount\ntrue\t3\n");

            // 4. Multi-row scalar subquery under NOT must reject with cardinality error.
            try (RecordCursorFactory factory = select("SELECT NOT (SELECT k > 1 FROM t) FROM t")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected multi-row scalar subquery error");
                }
            } catch (SqlException | CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "scalar sub-query returned more than one row");
            }

            // 5. >1-column scalar subquery under NOT must fail with SqlException.
            try {
                select("SELECT NOT (SELECT k > 1, k > 2 FROM t LIMIT 1) FROM t").close();
                Assert.fail("expected SqlException for multi-column subquery under NOT");
            } catch (SqlException expected) {
                // expected on both engines
            }

            // 6. Cloned DECLARE occurrences: both under NOT stay runtime-constant; mixed with
            // non-logical occurrence lifts cleanly.
            assertQuery("DECLARE @flag := " + sub + " SELECT s ~ CASE WHEN NOT @flag AND NOT @flag THEN 'a' ELSE 'b' END m, count() FROM t ORDER BY m")
                    .noLeakCheck().sizeMayVary().returns("m\tcount\nfalse\t2\ntrue\t1\n");

            // 7. IN and EXISTS (SYMBOL IN works on both engines; INT IN, correlated EXISTS,
            // SELECT-list IN/EXISTS, correlated BOOLEAN under NOT/AND/OR, hidden-column BOOLEAN,
            // non-BOOLEAN scalar, direct CASE condition, and mixed DECLARE run on BATCH).
            assertQuery("SELECT k FROM t WHERE sym IN (SELECT s FROM t WHERE k >= 2) ORDER BY k")
                    .noLeakCheck().sizeMayVary().returns("k\n2\n3\n");

            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                assertQuery("SELECT k FROM t WHERE k IN (SELECT id FROM u WHERE v >= 15) ORDER BY k")
                        .noLeakCheck().sizeMayVary().returns("k\n2\n3\n");
                assertQuery("SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.k AND u.v >= 15) ORDER BY k")
                        .noLeakCheck().sizeMayVary().returns("k\n2\n3\n");
                assertQuery("SELECT k, sym IN (SELECT s FROM t WHERE k >= 2) m FROM t ORDER BY k")
                        .noLeakCheck().sizeMayVary().returns("k\tm\n1\tfalse\n2\ttrue\n3\ttrue\n");
                // Correlated BOOLEAN scalar subquery under NOT in plain SELECT and implicit GROUP BY.
                assertQuery("SELECT k, NOT (SELECT max(u.v) > 10 FROM u WHERE u.id = t.k) m FROM t ORDER BY k")
                        .noLeakCheck().sizeMayVary().returns("k\tm\n1\ttrue\n2\tfalse\n3\tfalse\n");
                assertQuery("SELECT k, NOT (SELECT max(u.v) > 10 FROM u WHERE u.id = t.k) m, count() n FROM t ORDER BY k")
                        .noLeakCheck().sizeMayVary().returns("k\tm\tn\n1\ttrue\t1\n2\tfalse\t1\n3\tfalse\t1\n");

                // Hidden-column BOOLEAN subquery (ORDER BY adds hidden column so columnCount == 2):
                // must NOT skip lifting, otherwise FunctionResolver cannot coerce a 2-column cursor.
                assertQuery("SELECT k, NOT (SELECT a FROM t ORDER BY k DESC LIMIT 1) m FROM t ORDER BY k")
                        .noLeakCheck().sizeMayVary().returns("k\tm\n1\tfalse\n2\tfalse\n3\tfalse\n");
                assertQuery("SELECT NOT (SELECT a FROM t ORDER BY k DESC LIMIT 1) m, count() n FROM t ORDER BY m")
                        .noLeakCheck().sizeMayVary().returns("m\tn\nfalse\t3\n");

                // Non-BOOLEAN scalar subquery, direct CASE condition, and mixed non-logical+NOT DECLARE.
                assertQuery("SELECT k + (SELECT max(k) FROM t) s, count() n FROM t ORDER BY s")
                        .noLeakCheck().sizeMayVary().returns("s\tn\n4\t1\n5\t1\n6\t1\n");
                assertQuery("SELECT k, CASE WHEN " + sub + " THEN 'yes' ELSE 'no' END c FROM t ORDER BY k")
                        .noLeakCheck().sizeMayVary().returns("k\tc\n1\tyes\n2\tyes\n3\tyes\n");
                assertQuery("DECLARE @flag := " + sub + " SELECT @flag = true f, NOT @flag nf FROM t LIMIT 1")
                        .noLeakCheck().sizeMayVary().returns("f\tnf\ntrue\tfalse\n");
            }
        });
    }

    @Test
    public void testTableScanKeySubqueryQueryPendingReleasesPreWaitSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE t (
                                sym SYMBOL INDEX TYPE POSTING,
                                v INT,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute("CREATE TABLE keys (sym SYMBOL)");
            execute("INSERT INTO keys VALUES ('a'), ('b')");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            // Commit a second row to WAL without draining yet so wait_wal_table('t') suspends
            // inside TableScan.open() -> index.open() after openTableCursor() opened a fresh snapshot.
            execute("INSERT INTO t VALUES ('b', 2, '2024-01-01T00:01:00.000000Z')");

            final String sql = "SELECT sym, v FROM t WHERE sym IN (SELECT sym FROM keys LIMIT CASE WHEN wait_wal_table('t') THEN 10 ELSE 10 END) ORDER BY v";
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Index Scan");
                try (
                        RecordCursorFactory factory = select(sql);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final AtomicReference<TaskWait> registered = new AtomicReference<>();
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
                    Assert.assertEquals(ResultBatch.Status.PENDING, batch.poll());
                    Assert.assertNotNull("expected WAL wait to suspend TableScan open", registered.getAndSet(null));

                    // Apply the pending WAL commit and resume; the scan must re-open at the post-wait snapshot
                    // and observe both ('a', 1) and ('b', 2).
                    drainWalQueue();

                    final StringSink actual = new StringSink();
                    actual.put("sym\tv\n");
                    while (true) {
                        final ResultBatch.Status status = batch.poll();
                        if (status == ResultBatch.Status.PENDING) {
                            registered.set(null);
                            continue;
                        }
                        if (status == ResultBatch.Status.READY) {
                            while (batch.remaining() > 0) {
                                final var rec = batch.nextRow();
                                actual.put(rec.getSymA(0)).put('\t').put(rec.getInt(1)).put('\n');
                            }
                            continue;
                        }
                        Assert.assertEquals(ResultBatch.Status.END, status);
                        break;
                    }
                    TestUtils.assertEquals("sym\tv\na\t1\nb\t2\n", actual);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
            } else {
                drainWalQueue();
                assertQuery(sql).noLeakCheck().returns("sym\tv\na\t1\nb\t2\n");
            }
        });
    }

    @Test
    public void testToTopFailureAndWaitWalTablePreserveSnapshotWithoutLeakingReaders() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE t (
                                sym SYMBOL INDEX TYPE POSTING,
                                v INT,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO t VALUES
                            ('a', 1, '2024-01-01T00:00:00.000000Z'),
                            ('b', 2, '2024-01-01T00:01:00.000000Z')
                            """
            );
            drainWalQueue();

            // 1. Circuit breaker cancelled before toTop() must fail cleanly and leak zero TableReaders.
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    statefulThrowExceptionIfTrippedNoThrottle();
                }
            };

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(
                    sqlExecutionContext.getSecurityContext(),
                    bindVariableService,
                    null,
                    -1,
                    breaker
            )) {
                ctx.setQueryEngine(sqlExecutionContext.getQueryEngine());
                final String sql = "SELECT sym, v FROM t WHERE sym = 'a' ORDER BY v";
                try (
                        RecordCursorFactory factory = select(sql, ctx);
                        RecordCursor cursor = factory.getCursor(ctx)
                ) {
                    final StringSink out = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), out);
                    TestUtils.assertEquals("sym\tv\na\t1\n", out);

                    breaker.cancel();
                    try {
                        cursor.toTop();
                        while (cursor.hasNext()) {
                            // Legacy toTop() resets position lazily; cancellation triggers on hasNext().
                        }
                        Assert.fail("expected query cancellation on toTop/hasNext");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected cancellation, got: " + e.getFlyweightMessage(), e.isCancellation());
                    }
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());

                // Table remains fully usable after failed toTop().
                breaker.reset();
                final StringSink afterCancel = new StringSink();
                try (
                        RecordCursorFactory factory = select(sql, ctx);
                        RecordCursor cursor = factory.getCursor(ctx)
                ) {
                    CursorPrinter.println(cursor, factory.getMetadata(), afterCancel);
                }
                TestUtils.assertEquals("sym\tv\na\t1\n", afterCancel);
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }

            // 2. Invalid runtime interval bind variable on toTop() throws inside Batch open()
            // and must release all snapshots cleanly with zero leaked readers.
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "2024-01-01");
                try (
                        RecordCursorFactory factory = select("SELECT v FROM t WHERE ts IN $1 ORDER BY v");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final StringSink out = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), out);
                    TestUtils.assertEquals("v\n1\n2\n", out);

                    bindVariableService.clear();
                    bindVariableService.setStr(0, "not_a_timestamp");
                    try {
                        cursor.toTop();
                        Assert.fail("expected invalid interval error during open() on toTop");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date");
                    }
                } finally {
                    bindVariableService.clear();
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }

            // 3. wait_wal_table + toTop() must NOT re-bind wait_wal_table to a newer unapplied txn
            // and must re-read the pinned pass-1 snapshot.
            final String waitSql = "SELECT count() FROM t WHERE wait_wal_table('t')";
            try (
                    RecordCursorFactory factory = select(waitSql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final StringSink out = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), out);
                TestUtils.assertEquals("count\n2\n", out);

                // Commit a new row WITHOUT draining WAL; toTop() must neither hang/re-wait nor see row 3.
                execute("INSERT INTO t VALUES ('c', 3, '2024-01-01T00:02:00.000000Z')");
                cursor.toTop();
                out.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), out);
                TestUtils.assertEquals("count\n2\n", out);
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());

            drainWalQueue();
            assertQuery(waitSql).noLeakCheck().sizeMayVary().noRandomAccess().returns("count\n3\n");
        });
    }
}
