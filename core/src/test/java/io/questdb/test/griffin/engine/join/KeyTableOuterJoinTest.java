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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * An outer hash join NULL-extended by its ON residual reads the key table of a later INNER hash join and skips the
 * key chains whose key that table does not hold. The reference query of each check computes the outer join behind a
 * LIMIT, so that no implied key, and so no key table, applies to it.
 */
public class KeyTableOuterJoinTest extends AbstractCairoTest {
    private static final String QUERY = "SELECT a.id, b.id, c.id FROM a %s JOIN b ON a.v < b.v JOIN c ON %s.k = c.k WHERE a.k = b.k ORDER BY 1, 2, 3";
    private static final String REFERENCE = """
            SELECT aid id, bid id1, c.id id2
            FROM (SELECT a.id aid, a.k ak, a.v av, b.id bid, b.k bk FROM a %s JOIN b ON a.v < b.v LIMIT 1_000_000) ab
            JOIN c ON ab.%sk = c.k
            WHERE ab.ak = ab.bk
            ORDER BY 1, 2, 3
            """;
    // the join type and the input of the outer join that the INNER join keys on, for each shape that reads a key table
    private static final String[][] SHAPES = {{"LEFT", "b"}, {"RIGHT", "a"}, {"FULL", "a"}, {"FULL", "b"}};

    @Test
    public void testCancelMidReadLeavesFactoryReusable() throws Exception {
        assertMemoryLeak(() -> {
            createKeyRows("INT", 40, 30);
            execute("INSERT INTO c VALUES (1, 1), (2, 3), (3, NULL)");
            final String query = QUERY.formatted("LEFT", "b");
            final String expected = referenceRows("LEFT", "b");
            final SqlExecutionCircuitBreaker original = sqlExecutionContext.getCircuitBreaker();
            for (boolean isFullFat : new boolean[]{false, true}) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.setFullFatJoins(isFullFat);
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertContains(planText(factory), "keyTable: c.k=b.k");
                        final AtomicLong checks = new AtomicLong();
                        final CountingSqlExecutionCircuitBreaker measure = new CountingSqlExecutionCircuitBreaker(original) {
                            @Override
                            public void statefulThrowExceptionIfTripped() {
                                super.statefulThrowExceptionIfTripped();
                                checks.incrementAndGet();
                            }
                        };
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(measure);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(original);
                        }
                        Assert.assertTrue(checks.get() > 2);
                        final long tripAt = checks.get() / 2;
                        final AtomicLong calls = new AtomicLong();
                        final CountingSqlExecutionCircuitBreaker tripping = new CountingSqlExecutionCircuitBreaker(original) {
                            @Override
                            public void statefulThrowExceptionIfTripped() {
                                super.statefulThrowExceptionIfTripped();
                                if (calls.incrementAndGet() == tripAt) {
                                    throw CairoException.nonCritical().put("key table trip");
                                }
                            }
                        };
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(tripping);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // drain until the breaker trips
                            }
                            Assert.fail("expected the breaker to trip");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "key table trip");
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(original);
                        }
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testInexactKeyPairReadsNoTableForMasterProbes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k TIMESTAMP_NS, v INT)");
            execute("CREATE TABLE b (id INT, k TIMESTAMP, v INT)");
            execute("CREATE TABLE c (id INT, k TIMESTAMP)");
            execute("""
                    INSERT INTO a SELECT x::INT, CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5 * 1_000)::TIMESTAMP_NS END, (x % 11)::INT
                    FROM long_sequence(40)
                    """);
            execute("""
                    INSERT INTO b SELECT (100 + x)::INT, CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 4)::TIMESTAMP END, (x % 13)::INT
                    FROM long_sequence(30)
                    """);
            execute("INSERT INTO c VALUES (1, 1::TIMESTAMP), (2, 3::TIMESTAMP), (3, NULL)");
            final String query = "SELECT a.id, b.id, c.id FROM a %s JOIN b ON a.v < b.v JOIN c ON a.k = c.k AND b.k = c.k ORDER BY 1, 2, 3";
            final String reference = """
                    SELECT aid id, bid id1, c.id id2
                    FROM (SELECT a.id aid, a.k ak, a.v av, b.id bid, b.k bk FROM a %s JOIN b ON a.v < b.v LIMIT 1_000_000) ab
                    JOIN c ON ab.ak = c.k AND ab.bk = c.k
                    ORDER BY 1, 2, 3
                    """;
            // the implied key pairs TIMESTAMP_NS with TIMESTAMP, which keys match by value, not as the keys of one
            // type: the LEFT join, whose master rows probe its table, reads no key table
            for (boolean isFullFat : new boolean[]{false, true}) {
                printSql(reference.formatted("LEFT"));
                assertRows(query.formatted("LEFT"), isFullFat, "impliedKey: true", "keyTable", sink.toString());
                printSql(reference.formatted("FULL"));
                assertRows(query.formatted("FULL"), isFullFat, "impliedKey: true", null, sink.toString());
            }
        });
    }

    @Test
    public void testKeyTableMatchesReference() throws Exception {
        assertMemoryLeak(() -> {
            final String[] cRows = {
                    "",
                    "(1, %1$s), (2, %1$s), (3, %2$s), (4, NULL)",
                    "(1, %3$s), (2, %4$s)",
                    "(1, NULL)"
            };
            for (String type : new String[]{"INT", "LONG", "SYMBOL", "VARCHAR"}) {
                for (int[] sizes : new int[][]{{40, 30}, {30, 40}}) {
                    createKeyRows(type, sizes[0], sizes[1]);
                    for (String rows : cRows) {
                        execute("TRUNCATE TABLE c");
                        if (!rows.isEmpty()) {
                            execute("INSERT INTO c VALUES " + rows.formatted(key(type, 1), key(type, 3), key(type, 7), key(type, 8)));
                        }
                        for (String[] shape : SHAPES) {
                            final String expected = referenceRows(shape[0], shape[1]);
                            for (boolean isFullFat : new boolean[]{false, true}) {
                                assertRows(QUERY.formatted(shape[0], shape[1]), isFullFat, "keyTable: c.k=" + shape[1] + ".k", null, expected);
                            }
                        }
                    }
                    execute("DROP TABLE a");
                    execute("DROP TABLE b");
                    execute("DROP TABLE c");
                }
            }
        });
    }

    @Test
    public void testKeyTablePlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sa (k BOOLEAN, v INT)");
            execute("CREATE TABLE sb (k BOOLEAN, v INT)");
            execute("CREATE TABLE c (k BOOLEAN)");
            assertQuery("SELECT a.v, b.v FROM sa a RIGHT JOIN sb b ON a.v < b.v JOIN c ON a.k = c.k WHERE a.k = b.k")
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: c.k=a.k
                                    Hash Right Outer Join Light
                                      condition: b.k=a.k
                                      impliedKey: true
                                      keyTable: c.k=a.k
                                      filter: a.v<b.v
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: sa
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sb
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: c
                            """);
        });
    }

    @Test
    public void testKeyTableRereadAfterInsert() throws Exception {
        assertMemoryLeak(() -> {
            createKeyRows("VARCHAR", 40, 30);
            execute("INSERT INTO c VALUES (1, 'k1')");
            for (String[] shape : SHAPES) {
                final String query = QUERY.formatted(shape[0], shape[1]);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                        compiler.setFullFatJoins(isFullFat);
                        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                            TestUtils.assertContains(planText(factory), "keyTable: c.k=" + shape[1] + ".k");
                            assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary()
                                    .returns(referenceRows(shape[0], shape[1]));
                            execute("INSERT INTO c VALUES (2, 'k3'), (3, NULL)");
                            assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary()
                                    .returns(referenceRows(shape[0], shape[1]));
                            execute("TRUNCATE TABLE c");
                            assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary()
                                    .returns("id\tid1\tid2\n");
                            execute("INSERT INTO c VALUES (1, 'k1')");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testKeyTableSkipsAbsentChains() throws Exception {
        assertMemoryLeak(() -> {
            // c holds key 1 alone: the chains of key 2, three rows, are absent and skipped; that of key 3, one row,
            // costs its evaluation no more than the lookup and is not; key 1 pairs 2 x 2 rows. 5 evaluations, where
            // pairing every chain takes 2 x 2 + 3 x 3 + 1 x 1 = 14.
            execute("CREATE TABLE a (k INT, v INT)");
            execute("CREATE TABLE b (k INT, v INT)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO a VALUES (1, 0), (1, 0), (2, 0), (2, 0), (2, 0), (3, 0)");
            execute("INSERT INTO b VALUES (1, 1), (1, 1), (2, 1), (2, 1), (2, 1), (3, 1)");
            execute("INSERT INTO c VALUES (1)");
            final String expected = """
                    v\tv1
                    0\t1
                    0\t1
                    0\t1
                    0\t1
                    """;
            for (String[] shape : SHAPES) {
                final String query = "SELECT a.v, b.v FROM a %s JOIN b ON test_latched_counter() AND a.v < b.v JOIN c ON %s.k = c.k WHERE a.k = b.k"
                        .formatted(shape[0], shape[1]);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                        compiler.setFullFatJoins(isFullFat);
                        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                            TestUtils.assertContains(planText(factory), "keyTable: c.k=" + shape[1] + ".k");
                            for (int run = 0; run < 2; run++) {
                                TestLatchedCounterFunctionFactory.reset(null);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                                }
                                Assert.assertEquals(query + ", fullFat=" + isFullFat, 5, TestLatchedCounterFunctionFactory.getCount());
                            }
                        }
                    }
                }
            }
        });
    }

    private static void createKeyRows(String type, int aRows, int bRows) throws Exception {
        execute("CREATE TABLE a (id INT, k " + type + ", v INT)");
        execute("CREATE TABLE b (id INT, k " + type + ", v INT)");
        execute("CREATE TABLE c (id INT, k " + type + ")");
        execute("INSERT INTO a SELECT x::INT, CASE WHEN x % 7 = 0 THEN NULL ELSE " + key(type, "x % 5") + " END, (x % 11)::INT FROM long_sequence(" + aRows + ")");
        execute("INSERT INTO b SELECT (100 + x)::INT, CASE WHEN x % 6 = 0 THEN NULL ELSE " + key(type, "x % 4") + " END, (x % 13)::INT FROM long_sequence(" + bRows + ")");
    }

    private static String key(String type, Object value) {
        return switch (type) {
            case "INT", "LONG" -> "(" + value + ")::" + type;
            default -> "('k' || (" + value + "))::" + type;
        };
    }

    private static String referenceRows(String joinType, String keyInput) throws Exception {
        printSql(REFERENCE.formatted(joinType, keyInput));
        return sink.toString();
    }

    private void assertRows(String sql, boolean isFullFat, String planFragment, String absentFragment, String expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                final String plan = planText(factory);
                TestUtils.assertContains(plan, planFragment);
                if (absentFragment != null) {
                    Assert.assertFalse(plan, plan.contains(absentFragment));
                }
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
            }
        }
    }
}
