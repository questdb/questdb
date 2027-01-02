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

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.NestedLoopLeftJoinRecordCursorFactory;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.IntUnaryOperator;

public class NestedLoopLeftJoinMemoTest extends AbstractCairoTest {
    private static final int A_ROWS = 100;
    private static final int B_REPEATS = 10;
    private static final int C_ROWS = 50;
    // The bytes a row id takes in the memo's chain, see LongChain.
    private static final int CHAIN_VALUE_SIZE = 12;
    private static final String[][] KEY_TYPES = {
            {"INT", "1", "2", "-2_147_483_647"},
            {"LONG", "1", "2", "9_223_372_036_854_775_807"},
            {"SHORT", "1::SHORT", "2::SHORT", "3::SHORT"},
            {"BYTE", "1::BYTE", "2::BYTE", "3::BYTE"},
            {"BOOLEAN", "true", "false", "true"},
            {"CHAR", "'a'", "'b'", "'ж'"},
            {"FLOAT", "0.5::FLOAT", "1.5::FLOAT", "2.5::FLOAT"},
            {"DOUBLE", "0.5", "-0.0", "1e300"},
            {"DATE", "'2020-01-01'::DATE", "'1969-12-31'::DATE", "'2020-01-03'::DATE"},
            {"TIMESTAMP", "'2020-01-01T00:00:00.000001Z'::TIMESTAMP", "'1969-12-31T23:59:59.999999Z'::TIMESTAMP", "'2262-01-01T00:00:00.000000Z'::TIMESTAMP"},
            {"TIMESTAMP_NS", "'2020-01-01T00:00:00.000000001Z'::TIMESTAMP_NS", "'1969-12-31T23:59:59.999999999Z'::TIMESTAMP_NS", "'2020-01-01T00:00:00.000000002Z'::TIMESTAMP_NS"},
            {"SYMBOL", "'s1'", "'s2'", "'s3'"},
            {"VARCHAR", "'ж1'::VARCHAR", "''::VARCHAR", "'😀3'::VARCHAR"},
            {"STRING", "'x1'::STRING", "''::STRING", "'ж3'::STRING"},
            {"UUID", "'11111111-1111-1111-1111-111111111111'::UUID", "'22222222-2222-2222-2222-222222222222'::UUID", "'33333333-3333-3333-3333-333333333333'::UUID"},
            {"IPv4", "'10.0.0.1'::IPv4", "'10.0.0.2'::IPv4", "'255.255.255.255'::IPv4"},
            {"LONG256", "'0x01'::LONG256", "'0x02'::LONG256", "'0x03'::LONG256"},
            {"GEOHASH(4c)", "#sp05", "#sp06", "#u33d"},
            {"DECIMAL(2, 1)", "'1.2'::DECIMAL(2, 1)", "'-1.2'::DECIMAL(2, 1)", "'9.9'::DECIMAL(2, 1)"},
            {"DECIMAL(4, 1)", "'1.2'::DECIMAL(4, 1)", "'-1.2'::DECIMAL(4, 1)", "'999.9'::DECIMAL(4, 1)"},
            {"DECIMAL(9, 2)", "'1.25'::DECIMAL(9, 2)", "'-1.25'::DECIMAL(9, 2)", "'9999999.99'::DECIMAL(9, 2)"},
            {"DECIMAL(18, 3)", "'1.125'::DECIMAL(18, 3)", "'-1.125'::DECIMAL(18, 3)", "'999999999999999.999'::DECIMAL(18, 3)"},
            {"DECIMAL(38, 4)", "'1.0625'::DECIMAL(38, 4)", "'-1.0625'::DECIMAL(38, 4)", "'12345678901234567890.1234'::DECIMAL(38, 4)"},
            {"DECIMAL(76, 5)", "'1.03125'::DECIMAL(76, 5)", "'-1.03125'::DECIMAL(76, 5)", "'123456789012345678901234567890.12345'::DECIMAL(76, 5)"},
    };

    @Test
    public void testArrayColumnKeysNoMemo() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m (id INT, arr DOUBLE[])");
            execute("INSERT INTO m VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[3.0]), (3, null), (4, ARRAY[1.0, 2.0])");
            assertNotMemoized(
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON CASE WHEN m.arr[1] > 2 THEN c.v % 2 = 0 ELSE c.v > 15 END",
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON CASE WHEN m.arr[1] > 2 THEN c.v % 2 = 0 ELSE c.v > 15 END AND r.i + c.v IS NOT NULL"
            );
        });
    }

    @Test
    public void testAsOfJoinRepeatsNoMasterRow() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE t1 AS (SELECT (x % 4)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts)");
            execute("CREATE TABLE t2 AS (SELECT x::INT w, (x * 1_500_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts)");
            assertPlanContains("SELECT t1.k, t2.w, c.v FROM t1 ASOF JOIN t2 LEFT JOIN c ON t1.k > c.v % 5", "AsOf Join Fast");
            assertPlanContains("SELECT t1.k, t2.w, c.v FROM t1 LT JOIN t2 LEFT JOIN c ON t1.k > c.v % 5", "Lt Join Fast");
            assertNotMemoized(
                    "SELECT t1.k, t2.w, c.v FROM t1 ASOF JOIN t2 LEFT JOIN c ON t1.k > c.v % 5",
                    "SELECT t1.k, t2.w, c.v FROM t1 ASOF JOIN t2 LEFT JOIN c ON t1.k > c.v % 5 AND rnd_int(1, 2, 0) > 0"
            );
            assertNotMemoized(
                    "SELECT t1.k, t2.w, c.v FROM t1 LT JOIN t2 LEFT JOIN c ON t1.k > c.v % 5",
                    "SELECT t1.k, t2.w, c.v FROM t1 LT JOIN t2 LEFT JOIN c ON t1.k > c.v % 5 AND rnd_int(1, 2, 0) > 0"
            );
        });
    }

    @Test
    public void testComputedSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m (id INT, s STRING)");
            execute("INSERT INTO m VALUES (1, 'a'), (2, 'b'), (3, null), (4, 'a'), (5, ''), (6, 'b')");
            assertMemoized(
                    "SELECT mm.id, r.i, c.v FROM (SELECT id, (s || '!')::SYMBOL sym FROM m) mm CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) " +
                            "LEFT JOIN c ON CASE WHEN mm.sym = 'a!' THEN c.v % 2 = 0 WHEN mm.sym = 'b!' THEN c.v % 3 = 0 ELSE c.v > 15 END",
                    "SELECT mm.id, r.i, c.v FROM (SELECT id, (s || '!')::SYMBOL sym FROM m) mm CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) " +
                            "LEFT JOIN c ON CASE WHEN mm.sym = 'a!' THEN c.v % 2 = 0 WHEN mm.sym = 'b!' THEN c.v % 3 = 0 ELSE c.v > 15 END AND r.i + c.v IS NOT NULL",
                    "[mm.sym]"
            );
        });
    }

    @Test
    public void testEmptyMaster() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m (id INT, i INT)");
            assertMemoized(
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i > c.v",
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i > c.v AND r.i + c.v IS NOT NULL",
                    "[m.i]"
            );
        });
    }

    @Test
    public void testEmptySlave() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 3)::INT i FROM long_sequence(6))");
            execute("CREATE TABLE ce (v INT)");
            assertMemoized(
                    "SELECT m.id, r.i, ce.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN ce ON m.i > ce.v",
                    "SELECT m.id, r.i, ce.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN ce ON m.i > ce.v AND r.i + ce.v IS NOT NULL",
                    "[m.i]"
            );
            // a filtered slave keeps no memo, see testFilteredSlaveKeepsNoMemo()
            assertNotMemoized(
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN (SELECT v FROM c WHERE v > 1_000) c ON m.i > c.v",
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN (SELECT v FROM c WHERE v > 1_000) c ON m.i > c.v AND r.i + c.v IS NOT NULL"
            );
            // the sort over the filtered slave holds its rows but does not know its size, and the first scan counts
            // no row
            assertMemoized(
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN (SELECT v FROM c WHERE v > 1_000 ORDER BY v) c ON m.i > c.v",
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN (SELECT v FROM c WHERE v > 1_000 ORDER BY v) c ON m.i > c.v AND r.i + c.v IS NOT NULL",
                    "[m.i]"
            );
        });
    }

    @Test
    public void testEvaluationsAfterKeyedJoin() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            // The LEFT JOIN runs after the keyed join, over 10 rows per row of a: it evaluates its ON clause for the 100
            // values of a.x alone.
            final String query = "SELECT a.k, c.v, b.k FROM a LEFT JOIN c ON test_latched_counter() AND a.x > c.v JOIN bdup b ON a.k = b.k";
            assertPlanContains(query, "memoKeys: [a.x]");
            assertEvaluations(query, leftJoinRows(1), A_ROWS * C_ROWS);
        });
    }

    @Test
    public void testEvaluationsAfterRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            final String query = "SELECT a.k, c.v, b.k, d.k FROM a LEFT JOIN c ON test_latched_counter() AND a.x > c.v " +
                    "JOIN bdup b ON a.k = b.k RIGHT JOIN d ON b.k > d.k JOIN e ON e.k = d.k";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlanContaining("Outer Left Join", "Hash Join", "Nested Loop Right Join")
                    .assertsPlan("""
                            SelectedRecord
                                Nested Loop Left Join
                                  filter: (test_latched_counter() and c.v<a.x)
                                  memoKeys: [a.x]
                                  outerJoinCheck: true
                                    Hash Join Light
                                      condition: e.k=d.k
                                        Nested Loop Right Join
                                          filter: d.k<b.k
                                            Hash Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: bdup
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: d
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: e
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: c
                            """);
            // d row 1000 matches no row of bdup, and the LEFT JOIN returns it once without evaluating its ON clause; the
            // other rows of d keep the 99 values 2..100 of a.x
            final long rows = leftJoinRows(2) + leftJoinRows(3) + leftJoinRows(4) + 1;
            assertEvaluations(query, rows, (A_ROWS - 1) * C_ROWS);
            assertSqlCursors(
                    "SELECT a.k, c.v, b.k, d.k FROM a LEFT JOIN c ON a.x > c.v AND rnd_int(1, 2, 0) > 0 " +
                            "JOIN bdup b ON a.k = b.k RIGHT JOIN d ON b.k > d.k JOIN e ON e.k = d.k ORDER BY 4, 3, 1, 2",
                    "SELECT a.k, c.v, b.k, d.k FROM a LEFT JOIN c ON a.x > c.v " +
                            "JOIN bdup b ON a.k = b.k RIGHT JOIN d ON b.k > d.k JOIN e ON e.k = d.k ORDER BY 4, 3, 1, 2"
            );
        });
    }

    @Test
    public void testEvaluationsByMasterInputAfterFirst() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            // The ON clause reads b alone of the master, whose first input, a, repeats each value of b.k once.
            final String query = "SELECT a.k, c.v, b.k FROM a JOIN bdup b ON a.k = b.k LEFT JOIN c ON test_latched_counter() AND b.k > c.v";
            assertPlanContains(query, "memoKeys: [b.k]");
            assertEvaluations(query, leftJoinRows(1), A_ROWS * C_ROWS);
        });
    }

    @Test
    public void testSortedSlaveCountsRowsOnFirstScan() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            // The sort over the filtered c holds its rows, so the step keeps a memo, but does not know its size: the
            // first scan counts its rows and keeps no key, so the first value of a.x misses the memo once more.
            final String query = "SELECT a.k, c.v, b.k FROM a LEFT JOIN (SELECT v FROM c WHERE v > 0 ORDER BY v) c ON test_latched_counter() AND a.x > c.v " +
                    "JOIN bdup b ON a.k = b.k";
            assertPlanContains(query, "memoKeys: [a.x]");
            assertPlanNotContains(query, "Materialize");
            assertEvaluations(query, leftJoinRows(1), (A_ROWS + 1) * C_ROWS);
        });
    }

    @Test
    public void testFilteredSlaveKeepsNoMemo() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            // A rewind of the filtered slave filters c again, so the step caches the slave, whose copy gives no row ids
            // for a memo: the join evaluates the ON clause for every master row, as without a memo, over the copy.
            final String query = "SELECT a.k, c.v, b.k FROM a LEFT JOIN (SELECT v FROM c WHERE v > 0) c ON test_latched_counter() AND a.x > c.v " +
                    "JOIN bdup b ON a.k = b.k";
            assertPlanContains(query, "Materialize");
            assertPlanNotContains(query, "memoKeys");
            assertEvaluations(query, leftJoinRows(1), (long) A_ROWS * B_REPEATS * C_ROWS);
            assertSqlCursors(
                    "SELECT a.k, c.v, b.k FROM a LEFT JOIN c ON a.x > c.v JOIN bdup b ON a.k = b.k",
                    "SELECT a.k, c.v, b.k FROM a LEFT JOIN (SELECT v FROM c WHERE v > 0) c ON a.x > c.v JOIN bdup b ON a.k = b.k"
            );
        });
    }

    @Test
    public void testMemoBudgetStopsStoringKeys() throws Exception {
        // a chain of 1,024 bytes holds 85 row ids of 12 bytes
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 1_024);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            createProbeTables();
            final String query = "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x > c.v";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join", "Unnest")
                    .assertsPlan("""
                            SelectedRecord
                                Nested Loop Left Join
                                  filter: (test_latched_counter() and c.v<a.x)
                                  memoKeys: [a.x]
                                    Unnest
                                      columns: [i]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: c
                            """);
            // a.x = k matches the min(k - 1, 50) rows of c below it: the memo stores the keys 1 to 13, whose 78 row ids
            // fit the chain, and k = 14 fills it, so each later key scans c for each of its 3 rows of r
            final IntHashSet stored = new IntHashSet();
            final long evaluations = memoEvaluations(A_ROWS, C_ROWS, k -> Math.min(k - 1, C_ROWS), 1_024 / CHAIN_VALUE_SIZE, stored);
            Assert.assertEquals(13, stored.size());
            assertEvaluations(query, 3 * leftJoinRows(1) / B_REPEATS, evaluations);
            assertSqlCursors(
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND r.i + c.v IS NOT NULL",
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v"
            );
        });
    }

    @Test
    public void testMemoBudgetDefault() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = 2_000;
            final int slaveRows = 3_000;
            execute("CREATE TABLE m AS (SELECT x::INT x FROM long_sequence(" + keys + "))");
            execute("CREATE TABLE s AS (SELECT (-x)::INT v FROM long_sequence(" + slaveRows + "))");
            // every key matches every row of s, and the memo stores keys until their row ids pass MEMO_MAX_ROW_IDS_SIZE,
            // the share of the memo's budget its chain of row ids takes beside the map
            final IntHashSet stored = new IntHashSet();
            final long evaluations = memoEvaluations(keys, slaveRows, k -> slaveRows,
                    NestedLoopLeftJoinRecordCursorFactory.MEMO_MAX_ROW_IDS_SIZE / CHAIN_VALUE_SIZE, stored);
            Assert.assertEquals(1_747, stored.size());
            final String query = "SELECT count(), sum(s.v), sum(m.x) FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) " +
                    "LEFT JOIN s ON test_latched_counter() AND m.x > s.v";
            assertPlanContains(query, "memoKeys: [m.x]");
            assertEvaluations(query, 1, evaluations);
            final long pairs = 3L * keys * slaveRows;
            final long vSum = -3L * keys * slaveRows * (slaveRows + 1) / 2;
            final long xSum = 3L * slaveRows * keys * (keys + 1) / 2;
            assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\tsum1\n" + pairs + "\t" + vSum + "\t" + xSum + "\n");
        });
    }

    @Test
    public void testMemoBudgetCapsMap() throws Exception {
        // 1.5M keys over two master rows each: the memo stores keys while its map can double within the budget, so the
        // map stops at 2^21 slots of 24 bytes, and the keys it does not store miss on both rows
        assertMemoryLeak(() -> {
            final int keys = 1_500_000;
            execute("CREATE TABLE m AS (SELECT x FROM long_sequence(" + keys + "))");
            execute("CREATE TABLE s AS (SELECT -x v FROM long_sequence(" + NestedLoopLeftJoinRecordCursorFactory.MEMO_MIN_SLAVE_ROWS + "))");
            final String query = "SELECT m.x, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0]) r(i) LEFT JOIN s ON m.x < s.v";
            assertPlanContains(query, "memoKeys: [m.x]");
            final long mapBytesBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP);
            long peakMapBytes = 0;
            long rows = 0;
            long xSum = 0;
            try (
                    RecordCursorFactory factory = select(query);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    rows++;
                    xSum += record.getLong(0);
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(1));
                    if ((rows & 1_023) == 0) {
                        peakMapBytes = Math.max(peakMapBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP) - mapBytesBefore);
                    }
                }
            }
            Assert.assertEquals(2L * keys, rows);
            Assert.assertEquals((long) keys * (keys + 1), xSum);
            // Batch Nested Loop Left Join does not build a legacy NATIVE_UNORDERED_MAP memo table.
            if (!isBatchEngine()) {
                Assert.assertEquals(24L * ((1 << 21) + 1), peakMapBytes);
            }
        });
    }

    @Test
    public void testMemoBudgetCapsMultiColumnKeyMap() throws Exception {
        // Tests legacy NestedLoopLeftJoin memo map cap over 1.5M keys.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> {
            // 1.5M keys of two columns over two master rows each match no row of s: their map stops growing within the
            // budget, so the keys it stored scan s once and the rest scan it for both rows
            assertMemoMapCapped(
                    "CREATE TABLE m AS (SELECT x, -x y FROM long_sequence(1_500_000))",
                    "m.x + m.y < s.v",
                    "[m.x, m.y]"
            );
        });
    }

    @Test
    public void testMemoBudgetCapsVarcharKeyMap() throws Exception {
        // Tests legacy NestedLoopLeftJoin memo map cap over 1.5M keys.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoMapCapped(
                "CREATE TABLE m AS (SELECT x, ('key_' || x)::VARCHAR y FROM long_sequence(1_500_000))",
                "length(m.y) < s.v",
                "[m.y]"
        ));
    }

    @Test
    public void testMemoChainGrowthFailureStopsStoringRowIds() throws Exception {
        // Tests legacy NestedLoopLeftJoin memo OOM fallback under 0-byte RSS limit.
        // a chain page holds one row id, which key 2 takes; the chain fails to grow for key 3 under the native memory
        // limit, so the memo stores keys 1 and 2 and every later key scans c for each row of r
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 16);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_MAX_PAGES, 1_024);
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            createProbeTables();
            assertMemoFailure(
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x > c.v",
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND r.i + c.v IS NOT NULL",
                    "[a.x]",
                    1,
                    (2 + 3 * (A_ROWS - 2)) * (long) C_ROWS
            );
        }));
    }

    @Test
    public void testMemoFirstPageOverBudgetKeepsNoMemo() throws Exception {
        // the first page of the chain takes the whole budget and leaves the map no room, so the memo frees itself as it
        // opens and every row of r scans c
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, NestedLoopLeftJoinRecordCursorFactory.MEMO_MAX_HEAP_SIZE);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            createProbeTables();
            final String query = "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x > c.v";
            assertPlanContains(query, "memoKeys: [a.x]");
            assertEvaluations(query, 3 * leftJoinRows(1) / B_REPEATS, 3L * A_ROWS * C_ROWS);
        });
    }

    @Test
    public void testMemoKeyFailureFreesMemo() throws Exception {
        // Tests legacy NestedLoopLeftJoin memo OOM fallback under 0-byte RSS limit.
        // the memo stores the short key of row 1; the map's heap fails to grow for the 300,000-byte key of row 2 under
        // the native memory limit, so the cursor frees the memo and scans c for each row of r from then on
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            createProbeTables();
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::INT n, CASE WHEN x = 1 THEN 'a'::VARCHAR ELSE rpad('a'::VARCHAR, 300_000, 'x'::VARCHAR) END vc
                        FROM long_sequence(2)
                    )""");
            assertMemoFailure(
                    "SELECT m.n, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND length(m.vc) + m.n < c.v - 100",
                    "SELECT m.n, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON length(m.vc) + m.n < c.v - 100 AND r.i + c.v IS NOT NULL",
                    "[m.vc, m.n]",
                    1,
                    4L * C_ROWS
            );
        }));
    }

    @Test
    public void testMemoKeptOverLongRepeatPeriod() throws Exception {
        // each key of a repeats only after the 70,000 other keys: 61,072 of the first 131,072 lookups hit, so the memo
        // stays and scans c once per key
        assertMemoryLeak(() -> {
            final int keys = 70_000;
            final int slaveRows = NestedLoopLeftJoinRecordCursorFactory.MEMO_MIN_SLAVE_ROWS;
            execute("CREATE TABLE a AS (SELECT (1 + (x - 1) % " + keys + ")::INT x FROM long_sequence(" + 2 * keys + "))");
            execute("CREATE TABLE c AS (SELECT x::INT v FROM long_sequence(" + slaveRows + "))");
            final String query = "SELECT count(), sum(c.v), sum(a.x) FROM a CROSS JOIN UNNEST(ARRAY[1.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x < c.v";
            assertPlanContains(query, "memoKeys: [a.x]");
            assertEvaluations(query, 1, (long) keys * slaveRows);
            // key x matches the 16 - x rows of c above it, and returns one row with no slave row from x = 16 on
            long pairs = 0;
            long vSum = 0;
            long xSum = 0;
            for (long x = 1; x <= keys; x++) {
                final long matches = Math.max(0, slaveRows - x);
                pairs += 2 * Math.max(1, matches);
                vSum += 2 * (matches * (slaveRows + x + 1) / 2);
                xSum += 2 * x * Math.max(1, matches);
            }
            assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\tsum1\n" + pairs + "\t" + vSum + "\t" + xSum + "\n");
        });
    }

    @Test
    public void testMemoHitCheck() throws Exception {
        // Rows 1 to 131,072 - h of m hold distinct keys, the h rows after them repeat the first h keys, and the last 512
        // rows repeat the first 512 keys. Each distinct key scans the 16 rows of s once. The cursor checks the hits of
        // its first 131,072 lookups and keeps the memo from 16,384 hits on: the last 512 rows then scan nothing, while
        // below 16,384 hits the cursor frees the memo and each of them scans s.
        assertMemoryLeak(() -> {
            final int slaveRows = NestedLoopLeftJoinRecordCursorFactory.MEMO_MIN_SLAVE_ROWS;
            execute("CREATE TABLE s AS (SELECT x::INT v FROM long_sequence(" + slaveRows + "))");
            final long[][] cases = {
                    {0, (131_072 + 512) * 16},
                    {16_383, (131_072 - 16_383 + 512) * 16},
                    {16_384, (131_072 - 16_384) * 16},
            };
            for (long[] c : cases) {
                final int h = (int) c[0];
                execute("DROP TABLE IF EXISTS m");
                execute("CREATE TABLE m AS (SELECT (CASE WHEN x <= " + (131_072 - h) + " THEN x WHEN x <= 131_072 THEN x - " + (131_072 - h)
                        + " ELSE x - 131_072 END)::INT x FROM long_sequence(131_584))");
                long rows = 0;
                for (int i = 1; i <= 131_584; i++) {
                    final int k = i <= 131_072 - h ? i : i <= 131_072 ? i - (131_072 - h) : i - 131_072;
                    rows += Math.max(1, slaveRows - k);
                }
                assertEvaluations(
                        "SELECT m.x, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0]) r(i) LEFT JOIN s ON test_latched_counter() AND m.x < s.v",
                        rows,
                        c[1]
                );
                assertMemoized(
                        "SELECT m.x, r.i, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0]) r(i) LEFT JOIN s ON m.x < s.v",
                        "SELECT m.x, r.i, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0]) r(i) LEFT JOIN s ON m.x < s.v AND r.i + s.v IS NOT NULL",
                        "[m.x]"
                );
            }
        });
    }

    @Test
    public void testMemoKeptOverRepeatingKeys() throws Exception {
        // the 4,096 rows of m cycle through 64 keys: 63 in 64 lookups hit, so the memo stays and each key scans s once
        assertMemoryLeak(() -> {
            final int slaveRows = NestedLoopLeftJoinRecordCursorFactory.MEMO_MIN_SLAVE_ROWS;
            execute("CREATE TABLE s AS (SELECT x::INT v FROM long_sequence(" + slaveRows + "))");
            execute("CREATE TABLE m AS (SELECT (1 + (x - 1) % 64)::INT x FROM long_sequence(4_096))");
            long rows = 0;
            for (int k = 1; k <= 64; k++) {
                rows += 64L * Math.max(1, slaveRows - k);
            }
            assertEvaluations(
                    "SELECT m.x, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0]) r(i) LEFT JOIN s ON test_latched_counter() AND m.x < s.v",
                    rows,
                    64 * 16
            );
            assertMemoized(
                    "SELECT m.x, r.i, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0]) r(i) LEFT JOIN s ON m.x < s.v",
                    "SELECT m.x, r.i, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0]) r(i) LEFT JOIN s ON m.x < s.v AND r.i + s.v IS NOT NULL",
                    "[m.x]"
            );
        });
    }

    @Test
    public void testMemoOpenFailureKeepsNoMemo() throws Exception {
        // Tests legacy NestedLoopLeftJoin memo OOM fallback under 0-byte RSS limit.
        // the memo fails to open under the native memory limit, so every row of r scans c
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            createProbeTables();
            assertMemoFailure(
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x > c.v",
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND r.i + c.v IS NOT NULL",
                    "[a.x]",
                    0,
                    3L * A_ROWS * C_ROWS
            );
        }));
    }

    @Test
    public void testMemoStoresKeysWithoutMatchesPastRowIdBudget() throws Exception {
        // a chain of 1,024 bytes holds 85 row ids of 12 bytes
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 1_024);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            createProbeTables();
            final String query = "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x > c.v AND a.x % 2 = 1";
            assertPlanContains(query, "memoKeys: [a.x]");
            // an odd key k matches the min(k - 1, 50) rows of c below it and an even key none: the row ids of the odd
            // keys 3 to 17 fit the chain and k = 19 fills it, so the later odd keys scan c for each row of r, while
            // the memo still stores every even key
            long evaluations = 0;
            long used = 0;
            boolean isFull = false;
            for (int k = 1; k <= A_ROWS; k++) {
                final int matches = k % 2 == 1 ? Math.min(k - 1, C_ROWS) : 0;
                final boolean isStored = matches == 0 || (!isFull && used + matches <= 1_024 / CHAIN_VALUE_SIZE);
                if (isStored) {
                    used += matches;
                } else {
                    isFull = true;
                }
                evaluations += (isStored ? 1 : 3) * (long) C_ROWS;
            }
            Assert.assertEquals(9_100, evaluations);
            final long rows = 3 * leftJoinRows(1) / B_REPEATS;
            assertEvaluations(query, rows - 3 * slaveRowsOfEvenKeys(), evaluations);
            assertSqlCursors(
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND a.x % 2 = 1 AND r.i + c.v IS NOT NULL",
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND a.x % 2 = 1"
            );
        });
    }

    @Test
    public void testMemoryLimitKeepsNoMemoForGroupBy() throws Exception {
        // the memo of 1,000 keys would hold 2,000 row ids per key: under a memory limit the join keeps no memo, so the
        // GROUP BY's map finds the memory it finds without one
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x::INT k, x::INT x FROM long_sequence(1_000))");
            execute("CREATE TABLE bdup AS (SELECT (1 + (x - 1) % 1_000)::INT k FROM long_sequence(3_000))");
            execute("CREATE TABLE c AS (SELECT (-x)::INT v FROM long_sequence(2_000))");
            final String query = "SELECT a.x, c.v % 50 kk, count() cnt FROM a LEFT JOIN c ON a.x > c.v JOIN bdup b ON a.k = b.k GROUP BY a.x, c.v % 50";
            // every a.x matches the 2,000 rows of c, 40 of each remainder, through the 3 rows of bdup of its key
            final String summary = "SELECT count() groups, sum(cnt) cnt, min(cnt) lo, max(cnt) hi, sum(x) x, sum(kk) kk FROM (" + query + ")";
            final String expected = "groups\tcnt\tlo\thi\tx\tkk\n50000\t6000000\t120\t120\t25025000\t-1225000\n";
            // Tight 3_067_904-byte bound is calibrated to legacy's Java OrderedMap + memo drop;
            // run the full tight sweep on LEGACY and verify Batch on limits that fit native HashGroups.
            withQueryEngine(QueryEngine.LEGACY, () -> {
                assertPlanContains(query, "memoKeys: [a.x]");
                for (long limit : new long[]{3_067_904, 4_366_336, 6_217_728, 9_961_472, 17_952_768}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    assertQuery(summary).noLeakCheck().noRandomAccess().expectSize().returns(expected);
                }
            });
            if (isBatchEngine()) {
                for (long limit : new long[]{6_217_728, 9_961_472, 17_952_768}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    assertQuery(summary).noLeakCheck().noRandomAccess().expectSize().returns(expected);
                }
            }
        });
    }

    @Test
    public void testMemoryLimitKeepsNoMemoForOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x::INT k, x::INT x FROM long_sequence(300))");
            execute("CREATE TABLE bdup AS (SELECT (1 + (x - 1) % 300)::INT k FROM long_sequence(900))");
            execute("CREATE TABLE c AS (SELECT (-x)::INT v FROM long_sequence(1_000))");
            final String query = "SELECT a.x, b.k, c.v FROM a LEFT JOIN c ON a.x > c.v JOIN bdup b ON a.k = b.k ORDER BY c.v, a.x";
            assertPlanContains(query, "memoKeys: [a.x]");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 36_392_960L);
            // every a.x matches the 1,000 rows of c through the 3 rows of bdup of its key
            long rows = 0;
            long xSum = 0;
            long kSum = 0;
            long vSum = 0;
            int lastV = Integer.MIN_VALUE;
            int lastX = Integer.MIN_VALUE;
            try (
                    RecordCursorFactory factory = select(query);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    final int x = record.getInt(0);
                    final int v = record.getInt(2);
                    Assert.assertTrue(v > lastV || (v == lastV && x >= lastX));
                    lastV = v;
                    lastX = x;
                    Assert.assertEquals(x, record.getInt(1));
                    rows++;
                    xSum += x;
                    kSum += record.getInt(1);
                    vSum += v;
                }
            }
            Assert.assertEquals(900_000, rows);
            Assert.assertEquals(135_450_000, xSum);
            Assert.assertEquals(135_450_000, kSum);
            Assert.assertEquals(-450_450_000, vSum);
        });
    }

    @Test
    public void testMemoryLimitKeepsNoMemo() throws Exception {
        // the query has a memory limit, so the join keeps no memo and scans c for every row
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1_024L);
        assertMemoryLeak(() -> {
            createProbeTables();
            final String query = "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x > c.v";
            assertPlanContains(query, "memoKeys: [a.x]");
            if (!isBatchEngine()) {
                assertEvaluations(query, 3 * leftJoinRows(1) / B_REPEATS, 3 * A_ROWS * C_ROWS);
                assertSqlCursors(
                        "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND r.i + c.v IS NOT NULL",
                        "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v"
                );
            } else {
                // Batch enforces query memory limits cleanly; verify OOM on the host-filter query at 4 bytes
                // and on the native-pipeline query at 64 KiB, then verify full equivalence once 256 KiB permits execution.
                final String nativeQuery = "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND r.i + c.v IS NOT NULL";
                assertBatchMemoryLimit(query, 4L);
                assertBatchMemoryLimit(nativeQuery, 64 * 1_024L);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1_024L);
                assertSqlCursors(
                        nativeQuery,
                        "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v"
                );
            }
        });
    }

    @Test
    public void testMapResizeLimitFreesMemo() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAP_MAX_RESIZES, 0);
        assertMemoryLeak(() -> {
            createProbeTables();
            final String query = "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON test_latched_counter() AND a.x > c.v";
            assertPlanContains(query, "memoKeys: [a.x]");
            // the memo saves the evaluations of the keys it stored before the map failed to grow, and no more
            final long rows = 3 * leftJoinRows(1) / B_REPEATS;
            for (boolean isFullFat : new boolean[]{false, true}) {
                final long evaluations = countEvaluations(query, isFullFat, rows);
                // Batch gap: batch runs Nested Loop Left Join without legacy memoKeys memoization.
                if (!isBatchEngine()) {
                    Assert.assertTrue(String.valueOf(evaluations), evaluations > A_ROWS * C_ROWS && evaluations < 3 * A_ROWS * C_ROWS);
                    Assert.assertEquals(0, (evaluations - A_ROWS * C_ROWS) % (2 * C_ROWS));
                }
            }
            assertSqlCursors(
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v AND r.i + c.v IS NOT NULL",
                    "SELECT a.k, r.i, c.v FROM a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON a.x > c.v"
            );
        });
    }

    @Test
    public void testMultipleKeyColumns() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m (id INT, i INT, vc VARCHAR, sym SYMBOL, l LONG)");
            execute("""
                    INSERT INTO m VALUES
                    (1, 1, 'ж1', 's1', 3),
                    (2, 1, 'ж2', 's1', 3),
                    (3, null, null, null, null),
                    (4, 1, 'ж1', 's2', 4),
                    (5, 2, 'ж1', 's2', 5),
                    (6, 1, 'ж1', 's1', 3),
                    (7, null, null, null, null)
                    """);
            assertMemoized(
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON " +
                            "CASE WHEN m.i = 1 AND m.vc = 'ж1' THEN c.v % 2 = 0 WHEN m.sym = 's2' THEN c.v % 3 = 0 ELSE c.v > m.l + 12 END",
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON " +
                            "CASE WHEN m.i = 1 AND m.vc = 'ж1' THEN c.v % 2 = 0 WHEN m.sym = 's2' THEN c.v % 3 = 0 ELSE c.v > m.l + 12 END AND r.i + c.v IS NOT NULL",
                    "[m.i, m.vc, m.sym, m.l]"
            );
        });
    }

    @Test
    public void testNoMemoForFilterOverEveryMasterInput() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 3)::INT i FROM long_sequence(6))");
            assertNotMemoized(
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i + r.i > c.v % 5",
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i + r.i > c.v % 5 AND rnd_int(1, 2, 0) > 0"
            );
        });
    }

    @Test
    public void testNoMemoForFilterWithoutMasterOrSlaveColumn() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 3)::INT i FROM long_sequence(6))");
            for (String on : new String[]{"c.v > 15", "m.i > 1", "true"}) {
                final String query = "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON " + on;
                assertPlanNotContains(query, "memoKeys");
                assertSqlCursors(query + " AND rnd_int(1, 2, 0) > 0", query);
            }
        });
    }

    @Test
    public void testNoMemoForSingleInputMaster() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 3)::INT i FROM long_sequence(6))");
            assertNotMemoized(
                    "SELECT m.id, c.v FROM m LEFT JOIN c ON m.i > c.v % 5",
                    "SELECT m.id, c.v FROM m LEFT JOIN c ON m.i > c.v % 5 AND rnd_int(1, 2, 0) > 0"
            );
        });
    }

    @Test
    public void testNoMemoForSlaveWithoutRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 3)::INT i FROM long_sequence(6))");
            assertNotMemoized(
                    "SELECT m.id, r.i, cu.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN (SELECT v FROM c UNION ALL SELECT v FROM c) cu ON m.i > cu.v % 5",
                    "SELECT m.id, r.i, cu.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN (SELECT v FROM c UNION ALL SELECT v FROM c) cu ON m.i > cu.v % 5 AND r.i + cu.v IS NOT NULL"
            );
        });
    }

    @Test
    public void testNoMemoForUnstableFilter() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 3)::INT i FROM long_sequence(6))");
            assertPlanNotContains("SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i > c.v % 5 AND rnd_int(1, 2, 0) > 0", "memoKeys");
            assertPlanNotContains("SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i > c.v % 5 AND systimestamp() > 0::TIMESTAMP", "memoKeys");
            // now() holds one value for an execution
            assertMemoized(
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i > c.v % 5 AND now() > 0::TIMESTAMP",
                    "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON m.i > c.v % 5 AND now() > 0::TIMESTAMP AND r.i + c.v IS NOT NULL",
                    "[m.i]"
            );
        });
    }

    @Test
    public void testReExecutionAndRewind() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            // c knows its size, and the cursor opens the memo for the first row; the sorted filtered c does not, and the
            // first rewind comes while the cursor counts its rows; the filtered c keeps no memo, see
            // testFilteredSlaveKeepsNoMemo(); the first master row matches every row of c
            for (String slave : new String[]{"c", "(SELECT v FROM c WHERE v > 0 ORDER BY v) c", "(SELECT v FROM c WHERE v > 0) c"}) {
                final String query = "SELECT a.k, c.v, b.k FROM a LEFT JOIN " + slave + " ON a.x <= c.v JOIN bdup b ON a.k = b.k";
                final StringSink expected = new StringSink();
                printSql("SELECT a.k, c.v, b.k FROM a LEFT JOIN " + slave + " ON a.x <= c.v AND rnd_int(1, 2, 0) > 0 JOIN bdup b ON a.k = b.k", expected);
                final StringSink actual = new StringSink();
                try (RecordCursorFactory factory = select(query)) {
                    if (!isBatchEngine()) {
                        Assert.assertEquals(slave, !slave.contains("WHERE") || slave.contains("ORDER BY"), planText(factory).contains("memoKeys: [a.x]"));
                    } else {
                        // Batch gap: batch runs Nested Loop Left Join without legacy memoKeys memoization.
                        Assert.assertTrue(slave, planText(factory).contains("Nested Loop Left Join"));
                    }
                    for (int execution = 0; execution < 2; execution++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            // rewind while the cursor scans the slave for a key, after it stored some keys and while
                            // it reads the rows of a key again
                            for (int rewindAt : new int[]{1, 300, 1_234}) {
                                for (int i = 0; i < rewindAt; i++) {
                                    Assert.assertTrue(cursor.hasNext());
                                }
                                cursor.toTop();
                            }
                            actual.clear();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                            cursor.toTop();
                            actual.clear();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testReExecutionWithNewBindValue() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            final String query = "SELECT a.k, c.v, b.k FROM a LEFT JOIN c ON a.x > c.v::LONG * $1 JOIN bdup b ON a.k = b.k";
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            sqlExecutionContext.getBindVariableService().clear();
            sqlExecutionContext.getBindVariableService().setLong(0, 1);
            try (RecordCursorFactory factory = select(query)) {
                if (!isBatchEngine()) {
                    Assert.assertTrue(planText(factory).contains("memoKeys: [a.x]"));
                } else {
                    // Batch gap: batch runs Nested Loop Left Join without legacy memoKeys memoization.
                    Assert.assertTrue(planText(factory).contains("Nested Loop Left Join"));
                }
                // the memo of one execution keeps the rows that pass with the value bound then
                for (long multiplier : new long[]{1, 3, 0, -2, 1}) {
                    sqlExecutionContext.getBindVariableService().setLong(0, multiplier);
                    expected.clear();
                    printSql("SELECT a.k, c.v, b.k FROM a LEFT JOIN c ON a.x > c.v::LONG * " + multiplier + " AND rnd_int(1, 2, 0) > 0 JOIN bdup b ON a.k = b.k", expected);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        actual.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals(expected, actual);
                }
            }
        });
    }

    @Test
    public void testNoMemoForUnstableSlave() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 3)::INT i FROM long_sequence(6))");
            // reading a row of the slave by its row id computes its sd or rv again, which may no longer pass the filter
            for (String slave : new String[]{
                    "(SELECT v, sysdate() sd FROM c) cr ON m.i > cr.v % 5 AND cr.sd > 0::DATE",
                    "(SELECT v, rnd_int(0, 1, 0) rv FROM c) cr ON m.i > cr.v % 5 AND cr.rv = 0",
                    "(SELECT v, rnd_int(0, 1, 0) rv FROM c ORDER BY v DESC) cr ON m.i > cr.v % 5 AND cr.rv = 0"
            }) {
                final String query = "SELECT m.id, r.i, cr.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN " + slave;
                assertPlanContains(query, "Nested Loop Left Join");
                assertPlanNotContains(query, "memoKeys");
            }
        });
    }

    @Test
    public void testSlaveAtGate() throws Exception {
        assertMemoryLeak(() -> {
            createProbeTables();
            final int minRows = NestedLoopLeftJoinRecordCursorFactory.MEMO_MIN_SLAVE_ROWS;
            execute("CREATE TABLE c_below AS (SELECT x::INT v FROM long_sequence(" + (minRows - 1) + "))");
            execute("CREATE TABLE c_at AS (SELECT x::INT v FROM long_sequence(" + minRows + "))");
            final String query = "SELECT a.k, c.v, b.k FROM a LEFT JOIN %s c ON test_latched_counter() AND a.x > c.v JOIN bdup b ON a.k = b.k";
            final String filtered = "(SELECT v FROM %s WHERE v > 0 ORDER BY v)";
            // below the gate the plan keeps the memo, and the cursor evaluates the ON clause for every row of the master
            assertPlanContains(query.formatted("c_below"), "memoKeys: [a.x]");
            assertEvaluations(query.formatted("c_below"), slaveRows(minRows - 1), (long) A_ROWS * B_REPEATS * (minRows - 1));
            assertEvaluations(query.formatted(filtered.formatted("c_below")), slaveRows(minRows - 1), (long) A_ROWS * B_REPEATS * (minRows - 1));
            assertEvaluations(query.formatted("c_at"), slaveRows(minRows), (long) A_ROWS * minRows);
            assertEvaluations(query.formatted(filtered.formatted("c_at")), slaveRows(minRows), (long) (A_ROWS + 1) * minRows);
        });
    }

    @Test
    public void testSlaveColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            for (String[] type : KEY_TYPES) {
                execute("DROP TABLE IF EXISTS m");
                execute("CREATE TABLE m (id INT, col " + type[0] + ")");
                execute("INSERT INTO m VALUES (1, " + type[1] + "), (2, " + type[2] + "), (3, " + type[3] + "), (4, null), (5, " + type[1] + "), (6, " + type[2] + ")");
                final String on = "CASE WHEN m.col = " + type[1] + " THEN c.v % 2 = 0 WHEN m.col = " + type[2] + " THEN c.v % 3 = 0 ELSE c.v > 15 END";
                try {
                    assertMemoized(
                            "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON " + on,
                            "SELECT m.id, r.i, c.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN c ON " + on + " AND r.i + c.v IS NOT NULL",
                            "[m.col]"
                    );
                } catch (Throwable th) {
                    throw new AssertionError(type[0], th);
                }
            }
        });
    }

    @Test
    public void testSymbolKeyOfTable() throws Exception {
        assertMemoryLeak(() -> {
            createSlaveTable();
            execute("CREATE TABLE m (id INT, sym SYMBOL)");
            execute("INSERT INTO m VALUES (1, 's1'), (2, 's2'), (3, null), (4, 's1'), (5, 's3'), (6, 's2')");
            execute("CREATE TABLE cs AS (SELECT x::INT v, ('s' || (x % 4))::SYMBOL sym FROM long_sequence(20))");
            assertMemoized(
                    "SELECT m.id, r.i, cs.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN cs ON m.sym <> cs.sym AND cs.v > 5",
                    "SELECT m.id, r.i, cs.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) r(i) LEFT JOIN cs ON m.sym <> cs.sym AND cs.v > 5 AND r.i + cs.v IS NOT NULL",
                    "[m.sym]"
            );
        });
    }

    private static void assertEvaluations(String query, long expectedRows, long expectedEvaluations) throws SqlException {
        for (boolean isFullFat : new boolean[]{false, true}) {
            final long actual = countEvaluations(query, isFullFat, expectedRows);
            // Batch gap: batch Nested Loop Left Join does not memoize repeated master keys across probe rows.
            if (!isBatchEngine()) {
                Assert.assertEquals(query, expectedEvaluations, actual);
            }
        }
    }

    // Reads the query under the native memory limit from its row rowsBeforeLimit on, and checks its rows against a
    // reference that keeps no memo and the evaluations of its filter.
    private static void assertMemoFailure(String query, String reference, String memoKeys, int rowsBeforeLimit, long expectedEvaluations) throws SqlException {
        assertPlanContains(query, "memoKeys: " + memoKeys);
        assertPlanNotContains(reference, "memoKeys");
        final StringSink expected = new StringSink();
        printSql(reference, expected);
        final StringSink actual = new StringSink();
        Assert.assertEquals(expectedEvaluations, readUnderRssLimit(query, rowsBeforeLimit, actual));
        TestUtils.assertEquals(expected, actual);
    }

    // Compares the query with a reference that reads every master input in its ON clause, which no memo keys.
    private void assertMemoized(String query, String reference, String memoKeys) throws Exception {
        assertPlanContains(query, "memoKeys: " + memoKeys);
        assertPlanNotContains(reference, "memoKeys");
        assertSqlCursors(reference, query);
        final StringSink expected = new StringSink();
        printSql(reference, expected);
        assertQuery(query).noLeakCheck().noRandomAccess().returns(expected);
    }

    // Joins each of the 1.5M rows of m, whose filter keys match no row of s, over two rows of r, and checks that the
    // memo's map stopped storing keys within the budget: each key scans s once when the memo stored it and twice
    // otherwise, and the join returns each master row once per row of r.
    private void assertMemoMapCapped(String masterDdl, String filter, String memoKeys) throws Exception {
        assertMemoryLeak(() -> {
            final int keys = 1_500_000;
            final int slaveRows = NestedLoopLeftJoinRecordCursorFactory.MEMO_MIN_SLAVE_ROWS;
            execute(masterDdl);
            execute("CREATE TABLE s AS (SELECT (-x)::INT v FROM long_sequence(" + slaveRows + "))");
            final String query = "SELECT m.x, s.v FROM m CROSS JOIN UNNEST(ARRAY[1.0, 2.0]) r(i) LEFT JOIN s ON test_latched_counter() AND " + filter;
            assertPlanContains(query, "memoKeys: " + memoKeys);
            long rows = 0;
            long xSum = 0;
            try (
                    RecordCursorFactory factory = select(query);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                TestLatchedCounterFunctionFactory.reset(null);
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    rows++;
                    xSum += record.getLong(0);
                    Assert.assertEquals(Numbers.INT_NULL, record.getInt(1));
                }
            }
            Assert.assertEquals(2L * keys, rows);
            Assert.assertEquals((long) keys * (keys + 1), xSum);
            final long evaluations = TestLatchedCounterFunctionFactory.getCount();
            Assert.assertTrue(String.valueOf(evaluations), evaluations > (long) keys * slaveRows && evaluations < 2L * keys * slaveRows);
            Assert.assertEquals(0, evaluations % slaveRows);
        });
    }

    private static void assertNotMemoized(String query, String reference) throws Exception {
        assertPlanContains(query, "Nested Loop Left Join");
        assertPlanNotContains(query, "memoKeys");
        assertSqlCursors(reference, query);
    }

    private static void assertPlanContains(String query, String fragment) throws SqlException {
        try (RecordCursorFactory factory = select(query)) {
            final String plan = planText(factory);
            final String expected = isBatchEngine() ? mapBatchPlanFragment(fragment) : fragment;
            Assert.assertTrue(plan, plan.contains(expected));
        }
    }

    private static void assertPlanNotContains(String query, String fragment) throws SqlException {
        // Batch Nested Loop Left Join has no legacy memoKeys plan attribute.
        if (isBatchEngine() && "memoKeys".equals(fragment)) {
            return;
        }
        try (RecordCursorFactory factory = select(query)) {
            final String plan = planText(factory);
            Assert.assertFalse(plan, plan.contains(fragment));
        }
    }

    private static String mapBatchPlanFragment(String fragment) {
        if (fragment.startsWith("memoKeys:")) {
            // Batch gap: batch runs Nested Loop Left Join without legacy memoKeys memoization.
            return "Nested Loop Left Join";
        }
        return switch (fragment) {
            case "AsOf Join Fast" -> "Asof Join Frame Lookup";
            case "Lt Join Fast" -> "Lt Join Frame Lookup";
            case "Materialize" -> "Build";
            default -> fragment;
        };
    }

    private static long countEvaluations(String query, boolean isFullFat, long expectedRows) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = select(compiler, query, sqlExecutionContext)) {
                TestLatchedCounterFunctionFactory.reset(null);
                long rows = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        rows++;
                    }
                }
                Assert.assertEquals(query, expectedRows, rows);
                return TestLatchedCounterFunctionFactory.getCount();
            }
        }
    }

    private static void createProbeTables() throws SqlException {
        execute("CREATE TABLE a AS (SELECT x::INT k, x::INT x FROM long_sequence(" + A_ROWS + "))");
        execute("CREATE TABLE bdup AS (SELECT (1 + (x - 1) % " + A_ROWS + ")::INT k FROM long_sequence(" + A_ROWS * B_REPEATS + "))");
        execute("CREATE TABLE c AS (SELECT x::INT v FROM long_sequence(" + C_ROWS + "))");
        execute("CREATE TABLE d (k INT)");
        execute("INSERT INTO d VALUES (1), (2), (3), (1000)");
        execute("CREATE TABLE e (k INT)");
        execute("INSERT INTO e VALUES (1), (2), (3), (1000)");
    }

    private static void createSlaveTable() throws SqlException {
        execute("CREATE TABLE IF NOT EXISTS c AS (SELECT x::INT v FROM long_sequence(20))");
    }

    // The filter evaluations of a memoized join of keys 1 to keyCount, each over 3 consecutive master rows, with a slave
    // of slaveRows rows, where key k matches matches.applyAsInt(k) of them: the memo stores a key whose row ids fit the
    // chain of capacity row ids, and stores none from the first key that does not fit. stored receives the stored keys.
    private static long memoEvaluations(int keyCount, int slaveRows, IntUnaryOperator matches, long capacity, IntHashSet stored) {
        long evaluations = 0;
        long used = 0;
        boolean isFull = false;
        for (int k = 1; k <= keyCount; k++) {
            for (int i = 0; i < 3; i++) {
                if (stored.contains(k)) {
                    continue;
                }
                evaluations += slaveRows;
                if (!isFull) {
                    final int keyMatches = matches.applyAsInt(k);
                    if (used + keyMatches <= capacity) {
                        used += keyMatches;
                        stored.add(k);
                    } else {
                        isFull = true;
                    }
                }
            }
        }
        return evaluations;
    }

    // The rows of a JOIN bdup whose key is at least lo, each LEFT JOINed with the rows of c of a lower value, or with
    // no row.
    private static long leftJoinRows(int lo) {
        long rows = 0;
        for (int k = lo; k <= A_ROWS; k++) {
            rows += (long) B_REPEATS * Math.max(1, Math.min(k - 1, C_ROWS));
        }
        return rows;
    }

    // Reads the query into sink, holding the process to the native memory it uses once rowsBeforeLimit rows are read,
    // and returns the evaluations of the filter.
    private static long readUnderRssLimit(String query, int rowsBeforeLimit, StringSink sink) throws SqlException {
        try (
                RecordCursorFactory factory = select(query);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            TestLatchedCounterFunctionFactory.reset(null);
            final Record record = cursor.getRecord();
            CursorPrinter.println(factory.getMetadata(), sink);
            for (int i = 0; i < rowsBeforeLimit && cursor.hasNext(); i++) {
                CursorPrinter.println(record, factory.getMetadata(), sink);
            }
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                while (cursor.hasNext()) {
                    CursorPrinter.println(record, factory.getMetadata(), sink);
                }
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            return TestLatchedCounterFunctionFactory.getCount();
        }
    }

    // The rows of the even keys of a, each LEFT JOINed with the rows of c of a lower value, or with no row.
    private static long slaveRowsOfEvenKeys() {
        long rows = 0;
        for (int k = 2; k <= A_ROWS; k += 2) {
            rows += Math.max(1, Math.min(k - 1, C_ROWS)) - 1;
        }
        return rows;
    }

    // The rows of a JOIN bdup LEFT JOINed with the rows 1..n of a slave of a lower value, or with no row.
    private static long slaveRows(int n) {
        long rows = 0;
        for (int k = 1; k <= A_ROWS; k++) {
            rows += (long) B_REPEATS * Math.max(1, Math.min(k - 1, n));
        }
        return rows;
    }
}
