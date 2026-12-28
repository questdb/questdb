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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StorageOrder;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Pattern;

/**
 * The order a table keeps its rows in, see {@link StorageOrder}, proves the order of the scans over it: a sort over
 * the stored keys, or over the keys after a prefix that equality filters pin, reads the stored order forward or
 * backward and sorts nothing. The tables here declare their stored order through
 * {@link io.questdb.cairo.CairoEngine#setStorageOrderOverride} and hold their rows in it; every query runs on both
 * engines, and the expected rows are the ones a sort of the rows gives.
 */
public class StorageOrderTest extends AbstractCairoTest {
    // the sort operators of both engines' plans: Sort, Sort light, Encode sort, Radix sort, Top K, Long Top K
    private static final Pattern SORT = Pattern.compile("(?i)\\b(sort|top k)\\b");
    // (a ASC, b DESC): the rows of s, in the order they are inserted
    private static final String STORED_ROWS = """
            a\tb\tc\td
            null\t8\tw\t0.0
            1\t3\tx\t0.5
            1\t2\ty\t1.5
            1\t1\tz\t2.5
            2\t9\tx\t1.0
            2\t5\ty\t1.0
            2\t4\tz\t3.0
            3\t7\tx\t4.0
            3\t6\ty\t4.0
            """;

    @After
    public void clearStorageOrder() {
        engine.setStorageOrderOverride(null);
    }

    @Test
    public void testDesignatedTimestampIsTheStoredOrder() {
        final StorageOrder order = new StorageOrder();
        order.ofDesignatedTimestamp(3);
        Assert.assertEquals(1, order.getKeyCount());
        Assert.assertEquals(3, order.getColumnIndex(0));
        Assert.assertFalse(order.isDescending(0));
        Assert.assertTrue(order.isGlobal());
        Assert.assertTrue(order.isTimeSeriesOrder(3));
        Assert.assertFalse(order.isTimeSeriesOrder(2));
        // a table without a designated timestamp keeps no order, and may keep any
        order.ofDesignatedTimestamp(-1);
        Assert.assertEquals(0, order.getKeyCount());
        Assert.assertTrue(order.isTimeSeriesOrder(-1));
        Assert.assertFalse(order.isTimeSeriesOrder(0));
        // the timestamp may order the rows first and other keys the rows of one timestamp, ascending, across the table
        order.add(3, false);
        order.add(1, true);
        Assert.assertTrue(order.isTimeSeriesOrder(3));
        Assert.assertEquals(1, order.indexOf(1));
        Assert.assertEquals(-1, order.indexOf(0));
        order.setGlobal(false);
        Assert.assertFalse(order.isTimeSeriesOrder(3));
        final StorageOrder copy = new StorageOrder();
        copy.copyFrom(order);
        Assert.assertEquals(2, copy.getKeyCount());
        Assert.assertTrue(copy.isDescending(1));
        Assert.assertFalse(copy.isGlobal());
        order.clear();
        order.add(3, true);
        Assert.assertFalse(order.isTimeSeriesOrder(3));
    }

    @Test
    public void testEqualityPinsTheKeyOfAnExactType() throws Exception {
        // an equality pins the key when it keeps a single value of it, as the sort compares them; the rows of the pinned
        // key come in the order of the next stored key
        final String[][] cases = {
                // type, the smaller value, the pinned value, the pinned value in the query, whether the equality pins
                {"BYTE", "1", "2", "2", "true"},
                {"SHORT", "1", "2", "2::SHORT", "true"},
                {"INT", "1", "2", "2::LONG", "true"},
                {"LONG", "1", "2", "2::BYTE", "true"},
                {"BOOLEAN", "false", "true", "true", "true"},
                {"CHAR", "'a'", "'b'", "'b'", "true"},
                {"DATE", "'2024-01-01'", "'2024-01-02'", "'2024-01-02'::DATE", "true"},
                {"TIMESTAMP", "'2024-01-01'", "'2024-01-02'", "'2024-01-02'::TIMESTAMP", "true"},
                {"UUID", "'00000000-0000-0000-0000-000000000001'", "'00000000-0000-0000-0000-000000000002'",
                        "'00000000-0000-0000-0000-000000000002'::UUID", "true"},
                {"IPv4", "'1.1.1.1'", "'1.1.1.2'", "'1.1.1.2'::IPv4", "true"},
                {"LONG256", "0x01", "0x02", "0x02", "true"},
                // a one-character literal is a CHAR
                {"SYMBOL", "'p'", "'q'", "'q'", "true"},
                {"SYMBOL", "'pp'", "'qq'", "'qq'", "true"},
                {"STRING", "'pp'", "'qq'", "'qq'::VARCHAR", "true"},
                {"VARCHAR", "'pp'", "'qq'", "'qq'::SYMBOL", "true"},
                {"VARCHAR", "'p'", "'q'", "'q'", "true"},
                // a timestamp equals the instant a text names, not the interval
                {"TIMESTAMP", "'2024-01-01'", "'2024-01-02'", "'2024-01-02'", "true"},
                // a constant that the comparison converts to the column's type
                {"VARCHAR", "'1.1.1.1'", "'1.1.1.2'", "'1.1.1.2'::IPv4", "true"},
                {"TIMESTAMP", "'2024-01-01'", "'2024-01-02'", "'2024-01-02'::DATE", "true"},
                // a value a sub-query computes once for the execution
                {"BOOLEAN", "false", "true", "(SELECT rnd_long(0, 1, 0) * 0 = 0)", "true"},
                // a value of another type
                {"LONG", "1", "2", "2.0", "false"},
                {"FLOAT", "1.5", "2.5", "2.5", "false"},
                {"DOUBLE", "1.5", "2.5", "2.5", "false"},
                {"GEOHASH(1c)", "#u", "#v", "#v", "false"},
                {"DECIMAL(10, 2)", "1.50m", "2.50m", "2.50m", "false"},
        };
        assertMemoryLeak(() -> {
            final StringBuilder failures = new StringBuilder();
            for (String[] c : cases) {
                execute("CREATE TABLE p (k " + c[0] + ", b INT)");
                execute("INSERT INTO p VALUES (" + c[1] + ", 2), (" + c[2] + ", 1), (" + c[2] + ", 3)");
                storeOrder("p", false, "k", "b");
                try {
                    assertSorted("SELECT b FROM p WHERE k = " + c[3] + " ORDER BY b", !Boolean.parseBoolean(c[4]), """
                            b
                            1
                            3
                            """);
                } catch (AssertionError e) {
                    failures.append(c[0]).append(" = ").append(c[3]).append(": ").append(e.getMessage()).append('\n');
                }
                execute("DROP TABLE p");
            }
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testFloatEqualityPinsNoKey() throws Exception {
        // a DOUBLE equality keeps the values within its tolerance of the constant, so it does not pin the key
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f (d DOUBLE, b INT)");
            execute("INSERT INTO f VALUES (0.5, 9), (1.0, 5), (1.000000000001, 3), (2.0, 1)");
            storeOrder("f", false, "d", "b");
            assertSorted("SELECT * FROM f WHERE d = 1.0 ORDER BY b", true, """
                    d\tb
                    1.000000000001\t3
                    1.0\t5
                    """);
            // the stored keys order the rows whatever their type
            assertSorted("SELECT * FROM f ORDER BY d, b", false, """
                    d\tb
                    0.5\t9
                    1.0\t5
                    1.000000000001\t3
                    2.0\t1
                    """);
        });
    }

    @Test
    public void testIndexReadsTheRowsOfEachKeyInTheStoredOrder() throws Exception {
        // the index keeps the rows of each key in the order the table keeps them in, (a ASC, b DESC)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ix (s SYMBOL INDEX, a LONG, b INT)");
            // x at a = 100, 200, .., 500, y at a = 50, 150, .., 450, z at a = 0, 100, .., 400, b falling all the way
            execute("""
                    INSERT INTO ix SELECT
                        CASE WHEN x % 200 = 0 THEN 'x' WHEN x % 200 = 101 THEN 'y' WHEN x % 200 = 1 THEN 'z' ELSE 'w' END,
                        x / 2,
                        1_000 - x
                    FROM long_sequence(1_000)
                    """);
            storeOrder("ix", false, "a", "-b");
            final String x = """
                    s\ta\tb
                    x\t100\t800
                    x\t200\t600
                    x\t300\t400
                    x\t400\t200
                    x\t500\t0
                    """;
            assertSorted("SELECT s, a, b FROM ix WHERE s = 'x' ORDER BY a", false, x);
            assertSorted("SELECT s, a, b FROM ix WHERE s = 'x' ORDER BY a DESC", false, """
                    s\ta\tb
                    x\t500\t0
                    x\t400\t200
                    x\t300\t400
                    x\t200\t600
                    x\t100\t800
                    """);
            // the rows of several keys merge in the stored order, read forward
            final String xy = """
                    s\ta\tb
                    y\t50\t899
                    x\t100\t800
                    y\t150\t699
                    x\t200\t600
                    y\t250\t499
                    x\t300\t400
                    y\t350\t299
                    x\t400\t200
                    y\t450\t99
                    x\t500\t0
                    """;
            assertSorted("SELECT s, a, b FROM ix WHERE s IN ('x', 'y') ORDER BY a", false, xy);
            assertSorted("SELECT s, a, b FROM ix WHERE s IN ('x', 'z') ORDER BY a, b DESC", false, """
                    s\ta\tb
                    z\t0\t999
                    x\t100\t800
                    z\t100\t799
                    x\t200\t600
                    z\t200\t599
                    x\t300\t400
                    z\t300\t399
                    x\t400\t200
                    z\t400\t199
                    x\t500\t0
                    """);
            final String xyDescending = """
                    s\ta\tb
                    x\t500\t0
                    y\t450\t99
                    x\t400\t200
                    y\t350\t299
                    x\t300\t400
                    y\t250\t499
                    x\t200\t600
                    y\t150\t699
                    x\t100\t800
                    y\t50\t899
                    """;
            // the batch engine merges the rows of several keys backward too, legacy sorts them
            assertSortedOnLegacyAlone("SELECT s, a, b FROM ix WHERE s IN ('x', 'y') ORDER BY a DESC", xyDescending);
            assertSortedOnLegacyAlone("SELECT s, a, b FROM ix WHERE s IN ('x', 'y') ORDER BY a DESC LIMIT 3", """
                    s\ta\tb
                    x\t500\t0
                    y\t450\t99
                    x\t400\t200
                    """);
            // the index reads its keys in order, and the rows of each in the stored order
            final String yRows = """
                    y\t50\t899
                    y\t150\t699
                    y\t250\t499
                    y\t350\t299
                    y\t450\t99
                    """;
            assertSorted("SELECT s, a, b FROM ix WHERE s IN ('x', 'y') ORDER BY s, a", false, x + yRows);
            assertSorted("SELECT s, a, b FROM ix WHERE s IN ('x', 'y') ORDER BY s, a DESC", false, """
                    s\ta\tb
                    x\t500\t0
                    x\t400\t200
                    x\t300\t400
                    x\t200\t600
                    x\t100\t800
                    y\t450\t99
                    y\t350\t299
                    y\t250\t499
                    y\t150\t699
                    y\t50\t899
                    """);
            // b orders the rows of one a only
            assertSorted("SELECT s, a, b FROM ix WHERE s IN ('x', 'z') ORDER BY s, b", true, """
                    s\ta\tb
                    x\t500\t0
                    x\t400\t200
                    x\t300\t400
                    x\t200\t600
                    x\t100\t800
                    z\t400\t199
                    z\t300\t399
                    z\t200\t599
                    z\t100\t799
                    z\t0\t999
                    """);
            // a symbol pattern reads the keys it matches in the stored order
            assertSorted("SELECT s, a, b FROM ix WHERE s LIKE 'x%' ORDER BY a LIMIT 3", false, """
                    s\ta\tb
                    x\t100\t800
                    x\t200\t600
                    x\t300\t400
                    """);
            // and leaves a backward read to a scan of the table
            assertSorted("SELECT s, a, b FROM ix WHERE s LIKE 'y%' ORDER BY a DESC", false, """
                    s\ta\tb
                    y\t450\t99
                    y\t350\t299
                    y\t250\t499
                    y\t150\t699
                    y\t50\t899
                    """);
            assertSorted("SELECT s, a, b FROM ix WHERE s LIKE 'x%' ORDER BY s, a LIMIT 2", true, """
                    s\ta\tb
                    x\t100\t800
                    x\t200\t600
                    """);
            // the merged rows of several keys come in no order of the keys against the stored order
            assertSorted("SELECT s, a, b FROM ix WHERE s IN ('x', 'y') ORDER BY b DESC, a", true, xy);
            // b falls among the rows of one a, which the batch engine reads backward
            assertSortedOnLegacyAlone("SELECT s, a, b FROM ix WHERE s IN ('x', 'z') AND a = 100 ORDER BY b", """
                    s\ta\tb
                    z\t100\t799
                    x\t100\t800
                    """);
            // an order that holds within each partition orders no index key's rows
            storeOrder("ix", true, "a", "-b");
            assertSorted("SELECT s, a, b FROM ix WHERE s IN ('x', 'y') ORDER BY s, a", true, x + yRows);
        });
    }

    @Test
    public void testKeysAgainstTheStoredOrderSort() throws Exception {
        assertMemoryLeak(() -> {
            createStored();
            // the second key against its stored direction
            assertSorted("SELECT * FROM s ORDER BY a, b", true, """
                    a\tb\tc\td
                    null\t8\tw\t0.0
                    1\t1\tz\t2.5
                    1\t2\ty\t1.5
                    1\t3\tx\t0.5
                    2\t4\tz\t3.0
                    2\t5\ty\t1.0
                    2\t9\tx\t1.0
                    3\t6\ty\t4.0
                    3\t7\tx\t4.0
                    """);
            // a key that is not the first stored key nor follows a pinned one
            assertSorted("SELECT * FROM s ORDER BY b DESC", true, """
                    a\tb\tc\td
                    2\t9\tx\t1.0
                    null\t8\tw\t0.0
                    3\t7\tx\t4.0
                    3\t6\ty\t4.0
                    2\t5\ty\t1.0
                    2\t4\tz\t3.0
                    1\t3\tx\t0.5
                    1\t2\ty\t1.5
                    1\t1\tz\t2.5
                    """);
            // a range pins no key
            assertSorted("SELECT * FROM s WHERE a > 1 ORDER BY b DESC", true, """
                    a\tb\tc\td
                    2\t9\tx\t1.0
                    3\t7\tx\t4.0
                    3\t6\ty\t4.0
                    2\t5\ty\t1.0
                    2\t4\tz\t3.0
                    """);
            // a computed key is not the stored column
            assertSorted("SELECT a + 0 k, b FROM s ORDER BY k, b DESC", true, """
                    k\tb
                    null\t8
                    1\t3
                    1\t2
                    1\t1
                    2\t9
                    2\t5
                    2\t4
                    3\t7
                    3\t6
                    """);
        });
    }

    @Test
    public void testLatestRowsComeInTheOrderOfTheTimestampAlone() throws Exception {
        assertMemoryLeak(() -> {
            createTimeSeries();
            storeOrder("t", false, "ts", "k");
            final String byTs = "SELECT ts FROM t LATEST ON ts PARTITION BY k ORDER BY ts";
            assertSorted(byTs, false, assertQuery(byTs).timestamp("ts"), """
                    ts
                    2024-01-01T00:00:00.000000Z
                    2024-01-02T00:00:00.000000Z
                    2024-01-02T00:00:00.000000Z
                    """);
            // the latest rows of a single timestamp come in no order of k
            assertSorted("SELECT k, v FROM t WHERE ts = '2024-01-02T00:00:00.000000Z'::TIMESTAMP LATEST ON ts PARTITION BY k ORDER BY k", true, """
                    k\tv
                    a\t2
                    c\t1
                    """);
            assertSorted("SELECT k, v FROM t LATEST ON ts PARTITION BY k ORDER BY k", true, """
                    k\tv
                    a\t2
                    b\t1
                    c\t1
                    """);
        });
    }

    @Test
    public void testPartitionLocalOrderProvesNoOrder() throws Exception {
        assertMemoryLeak(() -> {
            createStored();
            storeOrder("s", true, "a", "-b");
            assertSorted("SELECT a FROM s ORDER BY a", true, """
                    a
                    null
                    1
                    1
                    1
                    2
                    2
                    2
                    3
                    3
                    """);
            assertSorted("SELECT a, b FROM s ORDER BY a DESC, b", true, """
                    a\tb
                    3\t6
                    3\t7
                    2\t4
                    2\t5
                    2\t9
                    1\t1
                    1\t2
                    1\t3
                    null\t8
                    """);
        });
    }

    @Test
    public void testPinnedKeysLeaveTheNextKeyOrdered() throws Exception {
        // WHERE a = 2 ORDER BY b DESC on a table ordered by (a ASC, b DESC): the pinned a ties the rows, so b orders them
        assertMemoryLeak(() -> {
            createStored();
            final String rows = """
                    b\tc
                    9\tx
                    5\ty
                    4\tz
                    """;
            assertSorted("SELECT b, c FROM s WHERE a = 2 ORDER BY b DESC", false, rows);
            // the pinned key may come anywhere in the requested keys
            assertSorted("SELECT b, c FROM s WHERE a = 2 ORDER BY a, b DESC", false, rows);
            assertSorted("SELECT b, c FROM s WHERE a = 2 ORDER BY b DESC, a DESC", false, rows);
            // a backward read gives the reverse
            assertSorted("SELECT b, c FROM s WHERE a = 2 AND d > 0 ORDER BY b", false, """
                    b\tc
                    4\tz
                    5\ty
                    9\tx
                    """);
            // a value that is constant for the execution pins the key too
            bindVariableService.clear();
            bindVariableService.setLong(0, 1);
            assertSorted("SELECT b, c FROM s WHERE a = $1 ORDER BY b DESC LIMIT 2", false, """
                    b\tc
                    3\tx
                    2\ty
                    """);
            // a key pinned to no row orders no row
            assertSorted("SELECT b, c FROM s WHERE a = 7 ORDER BY b DESC", false, """
                    b\tc
                    """);
        });
    }

    @Test
    public void testPredicatesThatPinNoKeyLeaveTheSort() throws Exception {
        assertMemoryLeak(() -> {
            createStored();
            final String rows = """
                    b\tc
                    9\tx
                    5\ty
                    4\tz
                    """;
            // the value may come first, and the equality may come last in a conjunction
            assertSorted("SELECT b, c FROM s WHERE 2 = a ORDER BY b DESC", false, rows);
            assertSorted("SELECT b, c FROM s WHERE d >= 1.0 AND a = 2 ORDER BY b DESC", false, rows);
            // a computed value, a cast column, another column and a value that changes from row to row pin nothing
            assertSorted("SELECT b, c FROM s WHERE abs(a) = 2 ORDER BY b DESC", true, rows);
            assertSorted("SELECT b, c FROM s WHERE a::INT = 2 ORDER BY b DESC", true, rows);
            assertSorted("SELECT b, c FROM s WHERE a = 2 + rnd_long(0, 1, 0) * 0 ORDER BY b DESC", true, rows);
            assertSorted("SELECT b, c FROM s WHERE a::LONG = 2 ORDER BY b DESC", true, rows);
            assertSorted("SELECT b, c FROM s WHERE a = b - 7 ORDER BY b DESC", true, """
                    b\tc
                    9\tx
                    """);
            assertSorted("SELECT b, c FROM s WHERE a = 2 OR a = 3 ORDER BY b DESC", true, """
                    b\tc
                    9\tx
                    7\tx
                    6\ty
                    5\ty
                    4\tz
                    """);
            // every requested key pinned leaves no order to request
            assertSorted("SELECT b, c FROM s WHERE a = 2 AND b = 5 ORDER BY a, b", false, """
                    b\tc
                    5\ty
                    """);
        });
    }

    @Test
    public void testRedesignatedTimestampKeepsBothOrders() throws Exception {
        // a TIMESTAMP clause over another column asserts that it ascends as the scan reads; the table's own timestamp
        // keeps the order the storage keeps the rows in, and a sort by it designates it again
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a2 (a INT, s SYMBOL INDEX, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO a2 VALUES
                        (1, 'a', '2024-01-01T00:00:00.000000Z', '2024-02-01T00:00:00.000000Z'),
                        (2, 'b', '2024-01-02T00:00:00.000000Z', '2024-02-02T00:00:00.000000Z'),
                        (3, 'a', '2024-01-03T00:00:00.000000Z', '2024-02-03T00:00:00.000000Z')
                    """);
            final String descending = """
                    a\ts\tts\tts2
                    3\ta\t2024-01-03T00:00:00.000000Z\t2024-02-03T00:00:00.000000Z
                    2\tb\t2024-01-02T00:00:00.000000Z\t2024-02-02T00:00:00.000000Z
                    1\ta\t2024-01-01T00:00:00.000000Z\t2024-02-01T00:00:00.000000Z
                    """;
            final String byTs = "SELECT * FROM (SELECT * FROM a2 TIMESTAMP(ts2)) ORDER BY ts DESC";
            assertSorted(byTs, false, assertQuery(byTs).timestampDesc("ts"), descending);
            final String byTsLimit = "SELECT * FROM (SELECT * FROM a2 TIMESTAMP(ts2)) ORDER BY ts DESC LIMIT 2";
            assertSorted(byTsLimit, false, assertQuery(byTsLimit).timestampDesc("ts"), """
                    a\ts\tts\tts2
                    3\ta\t2024-01-03T00:00:00.000000Z\t2024-02-03T00:00:00.000000Z
                    2\tb\t2024-01-02T00:00:00.000000Z\t2024-02-02T00:00:00.000000Z
                    """);
            // the index reads the rows of the key backward, in the order the declaration asserts
            final String byTs2 = "SELECT * FROM (SELECT * FROM a2 TIMESTAMP(ts2)) WHERE s = 'a' ORDER BY ts2 DESC";
            assertSorted(byTs2, false, assertQuery(byTs2).timestampDesc("ts2"), """
                    a\ts\tts\tts2
                    3\ta\t2024-01-03T00:00:00.000000Z\t2024-02-03T00:00:00.000000Z
                    1\ta\t2024-01-01T00:00:00.000000Z\t2024-02-01T00:00:00.000000Z
                    """);
            assertQuery(byTs2)
                    .withBatchPlanContaining("Frame Scan", "order: ts desc", "output ordered by ts2 desc")
                    .withBatchPlanNotContaining("Sort", "Top K")
                    .assertsPlanContaining("Index backward scan on: s");
        });
    }

    @Test
    public void testSortedSymbolIndexReadsEachKeyInTheTimestampOrder() throws Exception {
        // the index of one partition reads its keys in order, and the rows of each in the order of (ts, x), where x
        // orders the rows of one timestamp only
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ti (s SYMBOL INDEX, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ti VALUES
                        ('b', 4, '2024-01-01T01:00:00.000000Z'),
                        ('a', 3, '2024-01-01T02:00:00.000000Z'),
                        ('b', 2, '2024-01-01T03:00:00.000000Z'),
                        ('a', 1, '2024-01-01T04:00:00.000000Z'),
                        ('a', 5, '2024-01-02T01:00:00.000000Z'),
                        ('b', 6, '2024-01-02T02:00:00.000000Z')
                    """);
            storeOrder("ti", false, "ts", "x");
            final String byTs = """
                    s\tx
                    a\t3
                    a\t1
                    b\t4
                    b\t2
                    """;
            assertSorted("SELECT s, x FROM ti WHERE ts IN '2024-01-01' ORDER BY s, ts", false, byTs);
            assertSorted("SELECT s, x FROM ti WHERE ts IN '2024-01-01' ORDER BY s, ts DESC", false, """
                    s\tx
                    a\t1
                    a\t3
                    b\t2
                    b\t4
                    """);
            assertSorted("SELECT s, x FROM ti WHERE ts IN '2024-01-01' ORDER BY s, x", true, """
                    s\tx
                    a\t1
                    a\t3
                    b\t2
                    b\t4
                    """);
            assertSorted("SELECT s, x FROM ti WHERE ts IN '2024-01-01' ORDER BY s, ts, x", true, byTs);
        });
    }

    @Test
    public void testBatchBackwardMultiKeyOnlyFlipsDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ks_nots (id INT, k INT, a INT)");
            execute("""
                    INSERT INTO ks_nots VALUES
                        (1, 1, 1),
                        (2, 1, 1),
                        (3, 1, 2),
                        (4, 2, 1),
                        (5, 2, 1),
                        (6, 2, 2)
                    """);
            execute("CREATE TABLE ks_ts (id INT, k INT, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ks_ts VALUES
                        (1, 1, 1, '2024-01-01T00:00:00.000000Z'),
                        (2, 1, 1, '2024-01-01T00:00:00.000000Z'),
                        (3, 2, 1, '2024-01-01T00:00:00.000000Z'),
                        (4, 2, 1, '2024-01-01T00:00:00.000000Z'),
                        (5, 1, 2, '2024-01-02T00:00:00.000000Z'),
                        (6, 1, 1, '2024-01-02T00:00:00.000000Z'),
                        (7, 1, 1, '2024-01-02T00:00:00.000000Z')
                    """);
            engine.setStorageOrderOverride((token, table, order) -> {
                if (token.getTableName().equals("ks_nots")) {
                    order.clear();
                    order.add(table.getColumnIndex("k"), false);
                    order.setGlobal(true);
                } else if (token.getTableName().equals("ks_ts")) {
                    order.clear();
                    order.add(table.getColumnIndex("ts"), false);
                    order.add(table.getColumnIndex("k"), false);
                    order.setGlobal(true);
                }
            });
            try {
                // Non-designated StorageOrder leading key k DESC, a MUST NOT flip backward on BATCH (preserving LEGACY ties).
                final String byNonDesignated = "SELECT id, k, a FROM ks_nots ORDER BY k DESC, a";
                final String nonDesignatedBatchPlan = plan(byNonDesignated, QueryEngine.BATCH);
                Assert.assertFalse(nonDesignatedBatchPlan, nonDesignatedBatchPlan.contains("order: k desc"));
                assertRows(assertQuery(byNonDesignated), """
                        id\tk\ta
                        4\t2\t1
                        5\t2\t1
                        6\t2\t2
                        1\t1\t1
                        2\t1\t1
                        3\t1\t2
                        """);

                // Pinning ts exposes non-designated stored key k: k DESC, a MUST NOT flip backward on BATCH either.
                final String byPinnedNonDesignated = "SELECT id, k, a, ts FROM ks_ts WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY k DESC, a";
                final String pinnedNonDesignatedBatchPlan = plan(byPinnedNonDesignated, QueryEngine.BATCH);
                Assert.assertFalse(pinnedNonDesignatedBatchPlan, pinnedNonDesignatedBatchPlan.contains("order: k desc"));
                Assert.assertFalse(pinnedNonDesignatedBatchPlan, pinnedNonDesignatedBatchPlan.contains("order: ts desc"));
                assertRows(assertQuery(byPinnedNonDesignated), """
                        id\tk\ta\tts
                        3\t2\t1\t2024-01-01T00:00:00.000000Z
                        4\t2\t1\t2024-01-01T00:00:00.000000Z
                        1\t1\t1\t2024-01-01T00:00:00.000000Z
                        2\t1\t1\t2024-01-01T00:00:00.000000Z
                        """);

                // Designated timestamp ts DESC, a flips backward on BATCH and matches LEGACY tie order on (ts, a).
                final String byDesignated = "SELECT id, k, a, ts FROM ks_ts ORDER BY ts DESC, a";
                final String designatedLegacyPlan = plan(byDesignated, QueryEngine.LEGACY);
                final String designatedBatchPlan = plan(byDesignated, QueryEngine.BATCH);
                Assert.assertTrue(designatedLegacyPlan, designatedLegacyPlan.contains("Frame forward scan"));
                Assert.assertTrue(designatedBatchPlan, designatedBatchPlan.contains("order: ts desc"));
                assertRows(assertQuery(byDesignated).timestampDesc("ts"), """
                        id\tk\ta\tts
                        6\t1\t1\t2024-01-02T00:00:00.000000Z
                        7\t1\t1\t2024-01-02T00:00:00.000000Z
                        5\t1\t2\t2024-01-02T00:00:00.000000Z
                        1\t1\t1\t2024-01-01T00:00:00.000000Z
                        2\t1\t1\t2024-01-01T00:00:00.000000Z
                        3\t2\t1\t2024-01-01T00:00:00.000000Z
                        4\t2\t1\t2024-01-01T00:00:00.000000Z
                        """);
            } finally {
                engine.setStorageOrderOverride(null);
            }
        });
    }

    @Test
    public void testSortsThatTheStoredOrderDoesNotServe() throws Exception {
        assertMemoryLeak(() -> {
            createStored();
            // the first rows of keys against the stored order: a top K over the first key, or the last rows
            assertSorted("SELECT a, b FROM s ORDER BY b, a LIMIT 3", true, """
                    a\tb
                    1\t1
                    1\t2
                    1\t3
                    """);
            assertSorted("SELECT a, b FROM s ORDER BY b, a LIMIT -3", true, """
                    a\tb
                    3\t7
                    null\t8
                    2\t9
                    """);
            assertSorted("SELECT a, b FROM s ORDER BY b, a LIMIT 1, 3", true, """
                    a\tb
                    1\t2
                    1\t3
                    """);
            // a GROUP BY emits its keys in no order
            assertSorted("SELECT a, count() n FROM s GROUP BY a ORDER BY a, n", true, """
                    a\tn
                    null\t1
                    1\t3
                    2\t3
                    3\t2
                    """);
            // NULLs moved from where the stored order keeps them
            assertSorted("SELECT a, b FROM s ORDER BY a NULLS LAST, b DESC", true, """
                    a\tb
                    1\t3
                    1\t2
                    1\t1
                    2\t9
                    2\t5
                    2\t4
                    3\t7
                    3\t6
                    null\t8
                    """);
            // a cast carries no stored key
            assertSorted("SELECT a::INT k, b FROM s ORDER BY k, b DESC LIMIT 3", true, """
                    k\tb
                    null\t8
                    1\t3
                    1\t2
                    """);
            // a computed key carries no stored key
            assertSorted("SELECT a + 0 k FROM s ORDER BY k DESC", true, """
                    k
                    3
                    3
                    2
                    2
                    2
                    1
                    1
                    1
                    null
                    """);
            // a LIMIT, and a sort over the stored order, keep it for the sort over them
            assertSorted("SELECT a, b FROM (SELECT * FROM s LIMIT 4) ORDER BY a, b DESC", false, """
                    a\tb
                    null\t8
                    1\t3
                    1\t2
                    1\t1
                    """);
            assertSorted("SELECT a, b FROM (SELECT * FROM s ORDER BY a, b DESC LIMIT 6) ORDER BY a, b DESC LIMIT 3", false, """
                    a\tb
                    null\t8
                    1\t3
                    1\t2
                    """);
        });
    }

    @Test
    public void testStoredKeysOrderTheRows() throws Exception {
        assertMemoryLeak(() -> {
            createStored();
            assertSorted("SELECT * FROM s ORDER BY a", false, STORED_ROWS);
            assertSorted("SELECT * FROM s ORDER BY a, b DESC", false, STORED_ROWS);
            // a backward read reverses every key
            assertSorted("SELECT * FROM s ORDER BY a DESC, b", false, """
                    a\tb\tc\td
                    3\t6\ty\t4.0
                    3\t7\tx\t4.0
                    2\t4\tz\t3.0
                    2\t5\ty\t1.0
                    2\t9\tx\t1.0
                    1\t1\tz\t2.5
                    1\t2\ty\t1.5
                    1\t3\tx\t0.5
                    null\t8\tw\t0.0
                    """);
            // through projections, sub-queries and a CTE that pass the stored columns on
            assertSorted("WITH q AS (SELECT b, a FROM s) SELECT * FROM (SELECT b, a FROM q) ORDER BY a, b DESC LIMIT 4", false, """
                    b\ta
                    8\tnull
                    3\t1
                    2\t1
                    1\t1
                    """);
            // the last rows of the reversed order
            assertSorted("SELECT a, b FROM s ORDER BY a DESC, b LIMIT -3", false, """
                    a\tb
                    1\t2
                    1\t3
                    null\t8
                    """);
        });
    }

    @Test
    public void testTimeSeriesTableKeepsItsTimestampFirst() throws Exception {
        assertMemoryLeak(() -> {
            createTimeSeries();
            // the rows of one timestamp in the order of k
            storeOrder("t", false, "ts", "k");
            final String descending = "SELECT ts, k, v FROM t ORDER BY ts DESC, k DESC";
            assertSorted(descending, false, assertQuery(descending).timestampDesc("ts"), """
                    ts\tk\tv
                    2024-01-02T00:00:00.000000Z\tc\t1
                    2024-01-02T00:00:00.000000Z\ta\t2
                    2024-01-01T00:00:00.000000Z\tb\t1
                    2024-01-01T00:00:00.000000Z\ta\t1
                    """);
            assertSorted("SELECT k, v FROM t WHERE ts = '2024-01-02T00:00:00.000000Z'::TIMESTAMP ORDER BY k", false, """
                    k\tv
                    a\t2
                    c\t1
                    """);
            // the time series operators read the direction of a scan as the direction of its timestamp
            storeOrder("t", false, "k", "ts");
            try (RecordCursorFactory ignored = select("SELECT * FROM t ORDER BY k")) {
                Assert.fail();
            } catch (IllegalStateException e) {
                TestUtils.assertContains(e.getMessage(), "a table with a designated timestamp keeps its rows ascending by it first [table=t]");
            }
            engine.setStorageOrderOverride(null);
            // an UPDATE reads the table in the order of its timestamp
            execute("UPDATE t SET v = v + 10 WHERE ts > '2024-01-01T00:00:00.000000Z'::TIMESTAMP AND k = 'a'");
            final String ascending = "SELECT ts, k, v FROM t ORDER BY ts, k";
            assertSorted(ascending, true, assertQuery(ascending).timestamp("ts"), """
                    ts\tk\tv
                    2024-01-01T00:00:00.000000Z\ta\t1
                    2024-01-01T00:00:00.000000Z\tb\t1
                    2024-01-02T00:00:00.000000Z\ta\t12
                    2024-01-02T00:00:00.000000Z\tc\t1
                    """);
            // the timestamp alone orders the rows of a pinned key, read backward for its descending order
            final String pinned = "SELECT ts, k, v FROM t WHERE k = 'a' ORDER BY ts DESC, k";
            assertSorted(pinned, false, assertQuery(pinned).timestampDesc("ts"), """
                    ts\tk\tv
                    2024-01-02T00:00:00.000000Z\ta\t12
                    2024-01-01T00:00:00.000000Z\ta\t1
                    """);
        });
    }

    private static void assertPlanSorts(String sql, QueryEngine queryEngine, boolean isSorted) throws SqlException {
        final String plan = plan(sql, queryEngine);
        Assert.assertEquals(queryEngine + ": " + sql + '\n' + plan, isSorted, SORT.matcher(plan).find());
    }

    private void assertSorted(String sql, boolean isSorted, String expected) throws Exception {
        assertSorted(sql, isSorted, assertQuery(sql), expected);
    }

    /**
     * Asserts that the plans of both engines sort the rows of {@code sql} or not, as {@code isSorted} says, and that
     * {@code query}, the assertion of {@code sql} with the designated timestamp it declares, returns the rows
     * {@code expected} on both engines.
     */
    private void assertSorted(String sql, boolean isSorted, QueryAssertion query, String expected) throws Exception {
        assertPlanSorts(sql, QueryEngine.LEGACY, isSorted);
        assertPlanSorts(sql, QueryEngine.BATCH, isSorted);
        assertRows(query, expected);
    }

    private void assertSortedOnLegacyAlone(String sql, String expected) throws Exception {
        assertPlanSorts(sql, QueryEngine.LEGACY, true);
        assertPlanSorts(sql, QueryEngine.BATCH, false);
        assertRows(assertQuery(sql), expected);
    }

    private static void assertRows(QueryAssertion query, String expected) throws Exception {
        // a sort the plan leaves out changes whether the cursor knows its size, which the test does not pin
        query.noLeakCheck().inferRandomAccess().sizeMayVary().returns(expected);
    }

    private static void createStored() throws SqlException {
        execute("CREATE TABLE s (a LONG, b INT, c SYMBOL, d DOUBLE)");
        execute("""
                INSERT INTO s VALUES
                    (NULL, 8, 'w', 0.0),
                    (1, 3, 'x', 0.5),
                    (1, 2, 'y', 1.5),
                    (1, 1, 'z', 2.5),
                    (2, 9, 'x', 1.0),
                    (2, 5, 'y', 1.0),
                    (2, 4, 'z', 3.0),
                    (3, 7, 'x', 4.0),
                    (3, 6, 'y', 4.0)
                """);
        storeOrder("s", false, "a", "-b");
    }

    private static void createTimeSeries() throws SqlException {
        execute("CREATE TABLE t (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    ('a', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 1, '2024-01-01T00:00:00.000000Z'),
                    ('a', 2, '2024-01-02T00:00:00.000000Z'),
                    ('c', 1, '2024-01-02T00:00:00.000000Z')
                """);
    }

    private static String plan(String sql, QueryEngine queryEngine) throws SqlException {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try {
            final StringSink plan = new StringSink();
            printSql("EXPLAIN " + sql, plan);
            return plan.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    /**
     * Declares that the table {@code name} keeps its rows in the order of {@code keys}, each a column name, descending
     * with a leading minus, across the table or, with {@code isPartitionLocal}, among the rows of each partition.
     */
    private static void storeOrder(String name, boolean isPartitionLocal, String... keys) {
        engine.setStorageOrderOverride((token, table, order) -> {
            if (token.getTableName().equals(name)) {
                order.clear();
                for (String key : keys) {
                    final boolean isDescending = key.charAt(0) == '-';
                    order.add(table.getColumnIndex(isDescending ? key.substring(1) : key), isDescending);
                }
                order.setGlobal(!isPartitionLocal);
            }
        });
    }
}
