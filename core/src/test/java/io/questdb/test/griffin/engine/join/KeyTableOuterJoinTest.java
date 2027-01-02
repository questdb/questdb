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
                        TestUtils.assertContains(planText(factory), isBatchEngine() ? "Hash Left Join" : "keyTable: c.k=b.k");
                        final CountingSqlExecutionCircuitBreaker measure = new CountingSqlExecutionCircuitBreaker(original);
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(measure);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(original);
                        }
                        // Batch checks the circuit breaker per vectorized batch rather than per row, so tiny tables check fewer times.
                        final long checkCount = measure.getCheckCount();
                        Assert.assertTrue(isBatchEngine() ? checkCount >= 1 : checkCount > 2);
                        final long tripAt = Math.max(1, checkCount / 2);
                        final AtomicLong calls = new AtomicLong();
                        final CountingSqlExecutionCircuitBreaker tripping = new CountingSqlExecutionCircuitBreaker(original) {
                            @Override
                            public void statefulThrowExceptionIfTripped() {
                                super.statefulThrowExceptionIfTripped();
                                tripIfReached();
                            }

                            @Override
                            public void statefulThrowExceptionIfTrippedNoThrottle() {
                                super.statefulThrowExceptionIfTrippedNoThrottle();
                                tripIfReached();
                            }

                            @Override
                            public void statefulThrowExceptionIfTrippedTimeThrottled() {
                                super.statefulThrowExceptionIfTrippedTimeThrottled();
                                tripIfReached();
                            }

                            private void tripIfReached() {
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
            // type: the LEFT join, whose master rows probe its table, skips no chain off the key table of c and looks
            // up in it only the rows it NULL-extends
            for (boolean isFullFat : new boolean[]{false, true}) {
                printSql(reference.formatted("LEFT"));
                assertRows(query.formatted("LEFT"), isFullFat, "keyTable: c.k=a.k and c.k=b.k", "Hash Left Join", null, sink.toString());
                printSql(reference.formatted("FULL"));
                assertRows(query.formatted("FULL"), isFullFat, "impliedKey: true", "Hash Full Join", null, sink.toString());
            }
        });
    }

    @Test
    public void testInnerKeyOnLaterInputReadsNoTable() throws Exception {
        assertMemoryLeak(() -> {
            createChainRows();
            // c keys on d.k, a column the first LEFT join does not hold: only the second LEFT join reads its table
            final String query = "SELECT a.id, b.id, d.id, c.id FROM a LEFT JOIN b ON a.v < b.v LEFT JOIN d ON b.v < d.v "
                    + "JOIN c ON b.k = c.k AND d.k = c.k WHERE a.k = b.k ORDER BY 1, 2, 3, 4";
            printSql("""
                    SELECT aid id, bid id1, did id2, c.id id3
                    FROM (
                        SELECT a.id aid, a.k ak, b.id bid, b.k bk, d.id did, d.k dk
                        FROM a LEFT JOIN b ON a.v < b.v LEFT JOIN d ON b.v < d.v
                        LIMIT 1_000_000
                    ) x
                    JOIN c ON x.bk = c.k AND x.dk = c.k
                    WHERE x.ak = x.bk
                    ORDER BY 1, 2, 3, 4
                    """);
            final String expected = sink.toString();
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertRows(query, isFullFat, "keyTable: c.k=d.k", "Hash Left Join", null, expected);
                if (!isBatchEngine()) {
                    // Batch executes Hash Left Join natively without legacy keyTable annotations in EXPLAIN.
                    Assert.assertEquals(1, keyTableCount(query, isFullFat));
                }
            }
        });
    }

    @Test
    public void testKeyTableOfOneInputKeepsGate() throws Exception {
        assertMemoryLeak(() -> {
            // c keys on a.id beside the key a.k, so the key of a NULL-extended row is not that of a NULL record: the
            // RIGHT and FULL joins read the table only when they hash a, whose rows then probe it, and keep their gate
            for (int[] sizes : new int[][]{{40, 30}, {30, 40}}) {
                createKeyRows("INT", sizes[0], sizes[1]);
                execute("INSERT INTO c SELECT x::INT, (x % 5)::INT FROM long_sequence(20)");
                execute("INSERT INTO c VALUES (21, NULL)");
                execute("ALTER TABLE c ADD COLUMN aid INT");
                execute("ALTER TABLE c ADD COLUMN bid INT");
                execute("UPDATE c SET aid = id * 3 % 40, bid = 100 + id * 3 % 40");
                for (String joinType : new String[]{"RIGHT", "FULL"}) {
                    printSql("""
                            SELECT ab.aid id, ab.bid id1, c.id id2
                            FROM (SELECT a.id aid, a.k ak, b.id bid, b.k bk FROM a %s JOIN b ON a.v < b.v LIMIT 1_000_000) ab
                            JOIN c ON ab.ak = c.k AND ab.aid = c.aid
                            WHERE ab.ak = ab.bk
                            ORDER BY 1, 2, 3
                            """.formatted(joinType));
                    final String expected = sink.toString();
                    final String query = ("SELECT a.id, b.id, c.id FROM a %s JOIN b ON a.v < b.v JOIN c ON a.k = c.k AND a.id = c.aid "
                            + "WHERE a.k = b.k ORDER BY 1, 2, 3").formatted(joinType);
                    final String batchJoinOp = joinType.equals("RIGHT") ? "Hash Right Join" : "Hash Full Join";
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        assertRows(query, isFullFat, "keyTable: c.k=a.k and c.aid=a.id", batchJoinOp, null, expected);
                        assertRows(query, isFullFat, "Null key gate", batchJoinOp, null, expected);
                    }
                }
                // the LEFT join probes with a rows, and c keys on b.id beside the key b.k: it skips no chain off the
                // table and looks up in it only the rows it NULL-extends
                printSql("""
                        SELECT ab.aid id, ab.bid id1, c.id id2
                        FROM (SELECT a.id aid, a.k ak, b.id bid, b.k bk FROM a LEFT JOIN b ON a.v < b.v LIMIT 1_000_000) ab
                        JOIN c ON ab.bk = c.k AND ab.bid = c.bid
                        WHERE ab.ak = ab.bk
                        ORDER BY 1, 2, 3
                        """);
                final String expected = sink.toString();
                final String query = "SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.v < b.v JOIN c ON b.k = c.k AND b.id = c.bid "
                        + "WHERE a.k = b.k ORDER BY 1, 2, 3";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertRows(query, isFullFat, "keyTable: c.k=b.k and c.bid=b.id", "Hash Left Join", null, expected);
                }
                execute("DROP TABLE a");
                execute("DROP TABLE b");
                execute("DROP TABLE c");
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
                            final String batchJoinOp = switch (shape[0]) {
                                case "LEFT" -> "Hash Left Join";
                                case "RIGHT" -> "Hash Right Join";
                                default -> "Hash Full Join";
                            };
                            for (boolean isFullFat : new boolean[]{false, true}) {
                                assertRows(QUERY.formatted(shape[0], shape[1]), isFullFat, "keyTable: c.k=" + shape[1] + ".k", batchJoinOp, null, expected);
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
            // Batch builds the implied-key Hash Right Join under Hash Join but does not yet
            // push the later INNER join key table into the outer join.
            assertQuery("SELECT a.v, b.v FROM sa a RIGHT JOIN sb b ON a.v < b.v JOIN c ON a.k = c.k WHERE a.k = b.k")
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Projection          |       |       1 |
                            |* 1 | └─Hash Join         |       |       1 |
                            |* 2 |   ├─Hash Right Join |       |       1 |
                            |  3 |   │ ├─Table Scan    | sa    |       1 |
                            |  4 |   │ └─Table Scan    | sb    |       1 |
                            |  5 |   └─Hash Build      |       |       1 |
                            |  6 |     └─Table Scan    | c     |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [a.v, b.v AS v1]
                              1 - condition: a.k = c.k
                              2 - condition: a.k = b.k
                                  filter: a.v < b.v
                            
                            Note
                              - operation 2 builds the input that reports fewer rows when it executes and probes the other
                            """)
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
                            // Batch uses implied-key Hash Left/Right/Full Join without legacy keyTable pushdown.
                            final String batchJoinOp = switch (shape[0]) {
                                case "LEFT" -> "Hash Left Join";
                                case "RIGHT" -> "Hash Right Join";
                                default -> "Hash Full Join";
                            };
                            TestUtils.assertContains(planText(factory), isBatchEngine() ? batchJoinOp : "keyTable: c.k=" + shape[1] + ".k");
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
    public void testKeyTableReadBeforeInnerJoinOfLaterOuterInput() throws Exception {
        assertMemoryLeak(() -> {
            createChainRows();
            // c keys on b.k alone, and its ON clause reads d only in a residual conjunct, so it joins between the LEFT
            // joins and drops rows before the LEFT join of d: only the LEFT join of b reads its key table, and the
            // conjunct filters above the LEFT join of d
            final String query = "SELECT a.id, b.id, d.id, c.id FROM a LEFT JOIN b ON a.v < b.v LEFT JOIN d ON b.v < d.v "
                    + "JOIN c ON b.k = c.k AND c.v > coalesce(d.v, -1) WHERE a.k = b.k AND d.k = b.k ORDER BY 1, 2, 3, 4";
            printSql("""
                    SELECT aid id, bid id1, did id2, c.id id3
                    FROM (
                        SELECT a.id aid, a.k ak, b.id bid, b.k bk, d.id did, d.k dk, d.v dv
                        FROM a LEFT JOIN b ON a.v < b.v LEFT JOIN d ON b.v < d.v
                        LIMIT 1_000_000
                    ) x
                    JOIN c ON x.bk = c.k AND c.v > coalesce(x.dv, -1)
                    WHERE x.ak = x.bk AND x.dk = x.bk
                    ORDER BY 1, 2, 3, 4
                    """);
            final String expected = sink.toString();
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertRows(query, isFullFat, "keyTable: c.k=b.k", "Hash Left Join", null, expected);
                if (!isBatchEngine()) {
                    // Batch executes Hash Left Join natively without legacy keyTable annotations in EXPLAIN.
                    Assert.assertEquals(1, keyTableCount(query, isFullFat));
                }
            }
        });
    }

    @Test
    public void testKeyTableSharedByTwoOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            for (String table : new String[]{"a", "b", "d", "c", "e"}) {
                execute("CREATE TABLE " + table + " (id INT, k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            }
            execute("INSERT INTO a SELECT x::INT, CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::INT END, (x % 11)::INT, (x * 1_000)::TIMESTAMP FROM long_sequence(30)");
            execute("INSERT INTO b SELECT (100 + x)::INT, CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 4)::INT END, (x % 13)::INT, (x * 1_100)::TIMESTAMP FROM long_sequence(25)");
            execute("INSERT INTO d SELECT (200 + x)::INT, CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 3)::INT END, (x % 9)::INT, (x * 900)::TIMESTAMP FROM long_sequence(20)");
            execute("INSERT INTO c VALUES (1, 1, 5, 0::TIMESTAMP), (2, 1, 20, 1::TIMESTAMP), (3, 2, 3, 2::TIMESTAMP), (4, NULL, 10, 3::TIMESTAMP), (5, 0, -5, 4::TIMESTAMP)");
            execute("INSERT INTO e SELECT (300 + x)::INT, (x % 3)::INT, (x % 7)::INT, (x * 1_300)::TIMESTAMP FROM long_sequence(20)");
            // c keys on b.k alone, which both LEFT joins hold as a key column, and its ON clause reads the ASOF input e,
            // which joins after the LEFT join of d, so c joins after both and the two LEFT joins read its one table
            final String query = "SELECT a.id, b.id, d.id, e.id, c.id FROM a LEFT JOIN b ON a.v < b.v LEFT JOIN d ON b.v < d.v "
                    + "ASOF JOIN e ON e.k = d.k JOIN c ON b.k = c.k AND c.v > coalesce(e.v, -1) WHERE a.k = b.k AND d.k = b.k "
                    + "ORDER BY 1, 2, 3, 4, 5";
            printSql("""
                    SELECT aid id, bid id1, did id2, eid id3, c.id id4
                    FROM (
                        SELECT a.id aid, a.k ak, b.id bid, b.k bk, d.id did, d.k dk, e.id eid, e.v ev
                        FROM a LEFT JOIN b ON a.v < b.v LEFT JOIN d ON b.v < d.v ASOF JOIN e ON e.k = d.k
                        LIMIT 1_000_000
                    ) x
                    JOIN c ON x.bk = c.k AND c.v > coalesce(x.ev, -1)
                    WHERE x.ak = x.bk AND x.dk = x.bk
                    ORDER BY 1, 2, 3, 4, 5
                    """);
            final String expected = sink.toString();
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertRows(query, isFullFat, "keyTable: c.k=b.k", "Hash Left Join", null, expected);
                if (!isBatchEngine()) {
                    // Batch executes Hash Left Join natively without legacy keyTable annotations in EXPLAIN.
                    Assert.assertEquals(2, keyTableCount(query, isFullFat));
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
                            // Batch falls back to Nested Loop when host UDF test_latched_counter() is in ON, and flips RIGHT to Nested Loop Left Join.
                            final String batchJoinOp = "FULL".equals(shape[0]) ? "Nested Loop Full Join" : "Nested Loop Left Join";
                            TestUtils.assertContains(planText(factory), isBatchEngine() ? batchJoinOp : "keyTable: c.k=" + shape[1] + ".k");
                            for (int run = 0; run < 2; run++) {
                                TestLatchedCounterFunctionFactory.reset(null);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                                }
                                if (!isBatchEngine()) {
                                    // Batch optimization gap: batch does not push the later INNER join key table
                                    // into the earlier outer join to skip absent key chains.
                                    Assert.assertEquals(query + ", fullFat=" + isFullFat, 5, TestLatchedCounterFunctionFactory.getCount());
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    private static void createChainRows() throws Exception {
        execute("CREATE TABLE a (id INT, k INT, v INT)");
        execute("CREATE TABLE b (id INT, k INT, v INT)");
        execute("CREATE TABLE d (id INT, k INT, v INT)");
        execute("CREATE TABLE c (id INT, k INT, v INT)");
        execute("INSERT INTO a SELECT x::INT, CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::INT END, (x % 11)::INT FROM long_sequence(30)");
        execute("INSERT INTO b SELECT (100 + x)::INT, CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 4)::INT END, (x % 13)::INT FROM long_sequence(25)");
        execute("INSERT INTO d SELECT (200 + x)::INT, CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 3)::INT END, (x % 9)::INT FROM long_sequence(20)");
        execute("INSERT INTO c VALUES (1, 1, 5), (2, 1, 20), (3, 2, 3), (4, NULL, 10), (5, 0, -5)");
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

    private static int keyTableCount(String query, boolean isFullFat) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                final String plan = planText(factory);
                int count = 0;
                for (int i = plan.indexOf("keyTable:"); i >= 0; i = plan.indexOf("keyTable:", i + 1)) {
                    count++;
                }
                return count;
            }
        }
    }

    private static String referenceRows(String joinType, String keyInput) throws Exception {
        printSql(REFERENCE.formatted(joinType, keyInput));
        return sink.toString();
    }

    private void assertRows(String sql, boolean isFullFat, String planFragment, String batchPlanFragment, String absentFragment, String expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                final String plan = planText(factory);
                TestUtils.assertContains(plan, isBatchEngine() ? batchPlanFragment : planFragment);
                if (absentFragment != null) {
                    Assert.assertFalse(plan, plan.contains(absentFragment));
                }
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
            }
        }
    }

    private void assertRows(String sql, boolean isFullFat, String planFragment, String absentFragment, String expected) throws Exception {
        assertRows(sql, isFullFat, planFragment, planFragment, absentFragment, expected);
    }
}
